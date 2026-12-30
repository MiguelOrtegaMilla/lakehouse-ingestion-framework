package lakehouse.ingestion.engine.silver

import java.util.Locale
import java.util.concurrent.atomic.AtomicReference

import scala.util.control.NonFatal

import io.circe.{Json, JsonObject}
import lakehouse.ingestion.core.config.{Deletes, EngineColumns, Load, Source, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, Layer, Quarantine, RunId, TxnAppId}
import lakehouse.ingestion.engine.bronze.BronzeWriter
import lakehouse.ingestion.core.Text
import lakehouse.ingestion.engine.connector.{
  BoundSource,
  KeptRows,
  KeyReader,
  PlanContext,
  Planned,
  PlanOfAnotherKindException,
  Progress,
  RangePlanner,
  ReadContext,
  ReadResult,
  SourceChangedException
}
import lakehouse.ingestion.engine.delta.{BatchWrite, DeltaTableTransactions, Lake, TableShape}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.functions.{broadcast, col, count, lit, to_json, when}
import org.apache.spark.sql.types.{LongType, StructType}
import org.apache.spark.sql.{DataFrame, Encoders, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.slf4j.LoggerFactory

/**
 * What the sequences of a source in Silver read: what Bronze has of the source (ADR-0028 §1,
 * §2). It is to a run into Silver what the connector of a source is to a run into Bronze: it
 * plans a batch, reads it, and says what its commit records.
 *
 * '''A plan reads up to a version of the table of Bronze''' (`SilverPlan`): the last that the
 * table has when the batch is planned, which is where the commit of the batch leaves the cursor
 * of its sequence. A sequence whose cursor is there has nothing new, and no batch. One behind it
 * plans the range of the versions after its cursor, read as change data (`BronzeRanges`), where
 * the range can be read so; where it cannot, and for the first plan of a sequence, the plan is a
 * rebuild, which reads the table whole, and one from a cursor says why it is one.
 *
 * '''A read is the changes of the batch''' (`SilverChanges`): the rows of the source that the
 * plan reads, each with the version of its commit, made into one change for each key, with the
 * rows that Silver cannot take set apart. A rebuild reads the table at the version of its plan,
 * and has the version of each row from its run (`BronzeVersions`); a range reads the rows that
 * its versions added, which the change data gives the version of. Either reads what it was
 * planned to read whatever the table has by then, so a batch that is run again reads what it
 * read. A range that can no longer be read, as Delta reads it, is given up with nothing of it
 * written, and the next plan is a rebuild (ADR-0018, ADR-0028 §2); unless its batch staged its
 * rows before, which is finished with them, with nothing of Bronze read, and the rebuild is the
 * plan of the batch after it.
 *
 * '''A file of Bronze that is not on disk''' (P11.8 g). A batch reads the files that the commits
 * of its range added, and a compaction of the table takes them away, written again: a `VACUUM`
 * may then delete them, sooner than the table keeps the files of a version for where a session
 * that turns the check of Delta off runs it. Such a file is of the table no more, and its rows
 * are in the table still: the plan is a rebuild that says why, a batch that was planned before
 * is given up before it is read, and the next plan is the rebuild (`BronzeRanges`, which asks
 * the disk only for what a commit took away). Where the file is deleted between that and the
 * read, the read fails at it, which is a conflict, and the read of the attempt after gives the
 * batch up. A file that the table has, as it is, and that is not on disk is another thing: the
 * table lost it, and a rebuild would read the same table. It fails the batch for good, which
 * stays planned, and says what whoever keeps the table can do (`failure`).
 *
 * '''A table that has every batch rebuilt is warned of''' at every read: one whose change data
 * an operator set off, or with a column under a name that change data takes. The engine changes
 * neither, and Silver reads Bronze whole while the table stays so.
 *
 * '''What is refused, for good and before a row is read''' (4): a table of Bronze whose
 * columns the configuration of the source does not make into Silver (`SilverSchema`), and a
 * key of `hmac` that is not the one that masked the rows, where the run would mask with it
 * (ADR-0028 §13): where it plans a batch, against the fingerprint of the state of the
 * sequence, and where it runs one, against that of its plan. What a commit records is said of
 * the plan alone, so a batch that its table has is committed whatever the key of the run, and
 * the state takes the fingerprint of its plan.
 *
 * @param key the key of `hmac` of the run, for a source with a column under it
 * @param bronze the table of Bronze of the source
 * @param tables what is asked of the table of Bronze when a batch is planned: its last version
 * @param versions where the rows of each run of Bronze were committed
 * @param changeData the ranges of the table of Bronze as change data: whether one can be read,
 *   and its read
 * @param itself the source itself, as its connector reads it, for the run of a reconciliation
 *   of its deletes, whose batch reads the keys that the source has (ADR-0028 §8); none, for a
 *   run into Silver, which reads nothing of it
 * @param staging where the rows of a batch are kept while it is written (`SilverStaging`); none,
 *   outside a deployment, where a read keeps them nowhere
 */
final class BronzeAsSource(
    of: Source,
    key: Option[MaskKey],
    bronze: TableLocation,
    tables: DeltaTableTransactions,
    versions: BronzeVersions,
    changeData: BronzeRanges,
    itself: Option[BoundSource] = None,
    staging: Option[BronzeAsSource.Staging] = None
) extends BoundSource(of) {
  import BronzeAsSource._

  require(of.targets.silver.nonEmpty, s"${of.id} has no table of Silver")
  require(
    !MaskKey.neededBy(of) || key.nonEmpty,
    s"${of.id} has a column under hmac, and its run was given no key"
  )

  private val sequence = TxnAppId.of(of.id, Layer.Silver)
  private val ofBronze = TxnAppId.of(of.id, Layer.Bronze)
  private val fingerprint: Option[String] = key.map(_.fingerprint)

  // The rows of the batch that this run keeps on its disks, where the plan of the batch says so:
  // those of its last read.
  private val onItsDisks = new AtomicReference[Option[(BatchId, DataFrame)]](None)

  // The oldest of the changes of the batch that this run counted last, as its pass said it.
  private val oldestOfItsRead =
    new AtomicReference[Option[(BatchId, SilverChanges.Oldest)]](None)

  // The files of Bronze that a read of this run did not find, and that the table has no more:
  // each is told once as a conflict (`failure`).
  private val toldGone = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

  /**
   * The next batch of the sequence: what is new in Bronze, for a run into Silver; and for a run
   * that is given the source itself, a reconciliation of its deletes (ADR-0028 §8).
   */
  override def plan(context: PlanContext): Option[Json] = planned(context).batch

  /**
   * Where nothing is new, the plan saw the version of Bronze that Silver has the changes of the
   * source up to (`cursor`, none before its first batch and after a reset), and the version
   * that the table of Bronze is at (`bronze_version`, none where it has no table).
   */
  override def planned(context: PlanContext): Planned = {
    val state = context.watermark.map { json =>
      SilverCursor
        .of(json)
        .fold(
          reason => throw new IllegalStateException(s"the state of $sequence $reason"),
          identity
        )
    }
    itself.fold(whatIsNew(state))(reconciliation(state, _))
  }

  /**
   * The plan of a reconciliation of the deletes of the source, for the run that reads its keys:
   * none, where Silver has no cursor of the source: before its first batch, and after a reset of
   * its state, until the rebuild that follows it.
   *
   * @throws RunFailedException a permanent failure, with nothing planned: a source whose deletes
   *   are not found so, one whose connector reads no keys, and a key of `hmac` that is not the
   *   one that masked the rows
   */
  private def reconciliation(state: Option[SilverCursor], source: BoundSource): Planned = {
    if (!of.deletes.contains(Deletes.KeyReconciliation))
      throw RunFailedException.permanent(
        s"the deletes of ${of.id} are not found by its keys: " +
          of.deletes.fold(
            s"the source says no way to find them, and its load is ${of.load.mode.name}"
          ) {
            case Deletes.DeletedFlag(column) =>
              s"a column of the source marks a row, ${column.value}"
            case Deletes.KeyReconciliation => "they are"
          } + ". A reconciliation holds the rows of Silver to the keys of a source that says so " +
          "(deletes.strategy: key_reconciliation), and to no other. Nothing was planned, read " +
          "or written"
      )
    readerOf(source): Unit
    SilverPlan.reconciliation(state, fingerprint) match {
      case Right(Some(plan)) => Planned.Batch(plan.json)
      case Right(None) =>
        log.info(
          s"Silver has no cursor of ${of.id}: no batch of $sequence was committed, or its " +
            "state was reset, and there is nothing to hold to the keys of the source until a " +
            "run of the source into Silver makes its rows: that run comes first"
        )
        Planned.NothingNew(JsonObject("cursor" -> Json.Null))
      case Left(SilverPlan.Refused.KeyIsAnother(ofTheState, ofTheRun)) =>
        throw keyIsAnother(
          s"the state of $sequence",
          ofTheState,
          Some(ofTheRun),
          "planned, read",
          planned = false
        )
      case Left(other) =>
        throw new IllegalStateException(s"a reconciliation of $sequence is refused as $other")
    }
  }

  /** What reads the keys of the source, by its connector. */
  private def readerOf(source: BoundSource): KeyReader =
    source.keyReader.getOrElse {
      throw RunFailedException.permanent(
        s"the connector of ${of.id} reads no keys of a source, or the source names none " +
          "(keys), and its deletes are not reconciled without them. Nothing was read"
      )
    }

  private def whatIsNew(state: Option[SilverCursor]): Planned = {
    val latest = tables.shapeOf(bronze)
    // One pass over the commits of a range says whether it is read as change data, and how many
    // rows it has: the plan is asked for the first, and its document says the second.
    val ranges = scala.collection.mutable.Map.empty[(Long, Long), Option[BronzeRanges.Read]]
    def range(from: Long, to: Long): Option[BronzeRanges.Read] =
      ranges.getOrElseUpdate((from, to), latest.map(changeData.read(bronze, of.id, from, to, _)))
    val unreadable = (from: Long, to: Long) => range(from, to).flatMap(_.unreadable)
    SilverPlan.next(state, latest.map(_.version), fingerprint, unreadable) match {
      case Right(None) =>
        Planned.NothingNew(
          JsonObject(
            "cursor" -> state.fold(Json.Null)(cursor => Json.fromLong(cursor.bronzeVersion)),
            "bronze_version" -> latest.fold(Json.Null)(shape => Json.fromLong(shape.version))
          )
        )
      case Right(Some(plan)) =>
        plan match {
          case whole: SilverPlan.Rebuild if whole.why.contains(SilverPlan.Unreadable.FilesGone) =>
            // Said as it is planned, with the file: a table that is compacted and then cleaned
            // up sooner than it says is one that whoever keeps it is to know of.
            val gone = ranges.values.flatten.flatMap(_.gone).headOption
            log.warn(
              s"the next batch of $sequence reads the table of Bronze of ${of.id} at " +
                s"${bronze.uri} whole, up to its version ${whole.to}, in place of the versions " +
                s"after its cursor as change data: ${SilverPlan.Unreadable.FilesGone.text}" +
                gone.fold("")(file => s": ${file.said}") + ". The rows that the file had are " +
                "in the table still, in the files that were written in its place"
            )
          case _ => ()
        }
        Planned.Batch {
          val rows = plan match {
            case read: SilverPlan.Range =>
              range(read.from, read.to).fold[Either[String, Long]](Left("it has no table"))(_.rows)
            case whole: SilverPlan.Rebuild => changeData.rowsAt(bronze, of.id, whole.to)
            case _: SilverPlan.Reconcile => Left("a reconciliation reads no row of Bronze")
          }
          rows.left.foreach { why =>
            log.info(
              s"the rows of Bronze that the next batch of $sequence reads are not counted " +
                s"before it reads them: $why"
            )
          }
          val document = SilverPlan.counted(plan, rows.toOption)
          // Where a batch has a staging, its plan says whether it is kept there: decided here,
          // once, so that a run that finishes the batch keeps its rows as the run that
          // planned it did.
          staging.fold(document) { where =>
            SilverPlan.kept(document, SilverPlan.Keeps.of(rows.toOption, where.fromRows))
          }
        }
      case Left(SilverPlan.Refused.KeyIsAnother(ofTheState, ofTheRun)) =>
        throw keyIsAnother(
          s"the state of $sequence",
          ofTheState,
          Some(ofTheRun),
          "planned, read",
          planned = false
        )
      case Left(SilverPlan.Refused.BronzeIsBehind(cursor, last)) =>
        throw RunFailedException.permanent(
          s"Silver has the changes of ${of.id} up to the version $cursor of its table of " +
            s"Bronze, and the table at ${bronze.uri} is at the version $last: it is not the " +
            "table that Silver was made of, or it was taken back to a version of before. " +
            "Where Silver is to follow the table as it is, it is made again from it: " +
            s"reset-state --source ${of.id} --layer silver --reason <text>, and then run " +
            s"--source ${of.id} --layer silver. Nothing was planned, read or written"
        )
    }
  }

  override def read(plan: Json, context: ReadContext): ReadResult = {
    val planned = planOf(plan)
    // A batch is run by the key that its plan has, or by none: its rows are masked here.
    if (planned.hmacKey != fingerprint)
      throw keyIsAnother(
        s"the plan of the batch of $sequence that is planned",
        planned.hmacKey.getOrElse("none"),
        fingerprint,
        "read",
        planned = true
      )
    planned match {
      case _: SilverPlan.Reconcile => keysOfTheSource(context)
      case _ =>
        stillMade(plan, planned)
        // The read of an attempt at the batch: its rows are made for it, whatever an attempt
        // before this one kept of them.
        val rows = rowsOf(plan, planned, context.spark, context.batch, anew = true)
        // The copy that the read made on the disks of its run, where its plan says so, which the
        // engine lets go once the attempt is over (`ReadResult.Kept.letGo`). Rows that are
        // staged, or made of Bronze each time they are gone over, are no copy of Spark's.
        val copy = Option.when(keptOnItsDisks(plan, context.batch))(rows)
        try
          kept(
            SilverChanges.from(rows, of.id),
            planned,
            plan,
            context.batch.map(_.id),
            () => copy.foreach(letGoOf)
          )
        catch {
          case NonFatal(failed) =>
            copy.foreach(KeptRows.letGoAfterItsReadFailed(_): Unit)
            throw failed
        }
    }
  }

  /** Whether a batch of a read keeps its rows on the disks of its run (`rowsOf`). */
  private def keptOnItsDisks(plan: Json, batch: Option[ReadContext.Batch]): Boolean =
    staging.nonEmpty && batch.nonEmpty && keepsOf(plan) == SilverPlan.Keeps.Local

  /** Lets go of the copy that a read made on the disks of its run: nothing reads it after. */
  private def letGoOf(copy: DataFrame): Unit = {
    onItsDisks.updateAndGet(held => held.filterNot(_._2 eq copy)): Unit
    KeptRows.letGo(copy): Unit
  }

  /**
   * Gives up a batch whose plan names a version of the table of Bronze that the log of the table
   * can no longer make, as a fact of its source (ADR-0018; ADR-0029 §4): a range or a rebuild,
   * whether it staged its rows or keeps them on the disks of its run. Its write asks the table at
   * that version for the keys of the source and what Silver is partitioned by, and a range reads
   * its versions there, so no run could finish it. Delta cleans the log of a table up after
   * `delta.logRetentionDuration`, thirty days by default, and a batch may stay planned for longer
   * (ADR-0028 §2). What it staged is emptied before the next batch is planned.
   *
   * @throws SourceChangedException for such a batch
   */
  private def stillMade(plan: Json, planned: SilverPlan): Unit = {
    val made = changeData.makes(bronze, planned.to)
    if (!made || !changeData.keepsFilesOf(bronze, planned.to)) {
      val staged = SilverPlan.keepsOf(plan).contains(SilverPlan.Keeps.Staged)
      val left =
        if (staged) ". What it staged is not used, and is emptied before the next is planned"
        else ""
      throw (planned, made) match {
        case (range: SilverPlan.Range, false) =>
          rangeGone(range, SilverPlan.Unreadable.LogCleaned.text, left)
        case (range: SilverPlan.Range, true) =>
          rangeGone(range, SilverPlan.Unreadable.BeyondRetention.text, left)
        case (_, false) =>
          wholeGone(
            planned.to,
            "the log of the table no longer keeps a checkpoint at that version or before it, " +
              "with every commit from there up to it",
            left
          )
        case (_, true) => wholeGone(planned.to, SilverPlan.Unreadable.BeyondRetention.text, left)
      }
    }
  }

  /**
   * What gives up the batch of a rebuild that can no longer read the table of Bronze at the
   * version of its plan, and why.
   *
   * @param more as for `rangeGone`
   */
  private def wholeGone(version: Long, why: String, more: String = ""): SourceChangedException =
    new SourceChangedException(
      s"the batch of $sequence was planned to read the table of Bronze at ${bronze.uri} " +
        s"whole, up to its version $version, and it can no longer be read so: $why. " +
        s"Nothing of the batch was read, and the next plan reads the table whole as it is$more",
      Seq(SourceChangedException.Changed(s"the version $version of ${bronze.uri}", why))
    )

  /**
   * The table of Bronze at the version that a rebuild reads, as Delta reads it. A version that
   * became older than what the table keeps the files of a version for while the batch was
   * planned gives the batch up before it is read (`stillMade`); one that Delta refuses so as it
   * reads it, the instant after, gives it up as well; and so does one with a file that the table
   * no longer has and that is not on disk (`BronzeRanges.goneAt`).
   *
   * @throws SourceChangedException for such a batch
   */
  private def imagesOf(rebuild: SilverPlan.Rebuild, spark: SparkSession): DataFrame = {
    // A file that the table had at that version, taken away since and deleted from the disk
    // sooner than the table says: nothing is asked of the disk for a rebuild at the last
    // version of the table, which is what a rebuild is planned at.
    changeData.goneAt(bronze, rebuild.to).foreach { gone =>
      throw wholeGone(rebuild.to, s"${SilverPlan.Unreadable.FilesGone.text}: ${gone.said}")
    }
    try imagesAt(rebuild.to, spark)
    catch {
      case e: Exception if BronzeRanges.pastItsRetention(e) =>
        throw wholeGone(rebuild.to, SilverPlan.Unreadable.BeyondRetention.text)
    }
  }

  /**
   * What the batch of a plan makes of its rows of Bronze (`SilverChanges.pass`): as it is staged,
   * for a batch of a run in a deployment, and else as it is made here, of Bronze, each time it is
   * gone over.
   *
   * A batch that is staged is not made again (`SilverStaging`): the table is asked before
   * anything of Bronze is, and where it has the batch, nothing of Bronze is read, not even
   * whether its range can still be read, but whether the log of Bronze still makes the version
   * of its plan, which its read asks first (`stillMade`). The run says so, and which run staged the rows: it
   * finishes the batch with them, whatever its own configuration would make of Bronze now.
   *
   * A batch whose plan says that it keeps its rows on the disks of its run stages nothing
   * (`SilverPlan.Keeps`): its rows are made of Bronze by each read of it, once, and what is asked
   * of them after that read is asked of its copy.
   *
   * @param anew whether the rows are made whatever the run kept of the batch: for its read
   * @throws SourceChangedException for a range that can no longer be read, of a batch that is
   *   not staged
   * @throws RunFailedException as `read`
   */
  private def rowsOf(
      plan: Json,
      planned: SilverPlan,
      spark: SparkSession,
      batch: Option[ReadContext.Batch],
      anew: Boolean = false
  ): DataFrame =
    (staging, batch) match {
      case (Some(_), Some(read)) if keptOnItsDisks(plan, batch) =>
        // Made once for each attempt at the batch, and kept by Spark on the disks of the run,
        // apart from Bronze: nothing is written to the staging of the source, and a run that
        // finishes the batch makes its rows again, of the same plan and of a configuration that
        // makes the same rows. What the write asks of the rows after its read is asked of the
        // copy of that read.
        onItsDisks.get.collect { case (id, rows) if id == read.id && !anew => rows }.getOrElse {
          val made =
            try KeptRows.of(madeOf(planned, spark))
            catch {
              case said @ (_: SourceChangedException | _: RunFailedException) => throw said
              case NonFatal(e) => throw failure(e).getOrElse(e)
            }
          // The copy of an attempt before this one, which no one reads any more, is let go,
          // where its attempt did not let it go once it was over: one whose read failed.
          onItsDisks.getAndSet(Some(read.id -> made)).foreach { case (_, before) =>
            KeptRows.letGo(before)
          }
          log.info(
            s"${read.id} keeps the rows that it makes of Bronze on the disks of its run, as " +
              "its plan says, and stages none"
          )
          made
        }
      case (Some(where), Some(read)) =>
        val kept = new SilverStaging(
          spark,
          where.lake,
          tables,
          read.commits,
          SilverStaging.By(read.run, of.id, sequence)
        )
        val staged =
          try
            kept.stage(where.table, BatchWrite.Batch(read.run, of.id, read.id), plan)(
              madeOf(planned, spark)
            )
          catch {
            // What is said of the batch, and what has its class, as it is.
            case said @ (_: SourceChangedException | _: RunFailedException) => throw said
            // The rows of Bronze are read here, as they are staged: what Delta fails with is
            // said as it is where they are written (`failure`).
            case NonFatal(e) => throw failure(e).getOrElse(e)
          }
        // Rows that another run staged under the number of the batch are the batch's only where
        // that run is one of its sequence in this control plane (ADR-0037 §8): another control
        // plane over the lake plans the same number, and stages other rows under it. Asked
        // before any of them is taken, by the read of an attempt, which every attempt starts
        // with; where its rows are asked for again, by its write, they are those of the commit
        // that this read asked of: a table has one commit for a batch.
        if (anew && !staged.byThisRun) read.heldToItsWriter(where.table)
        // Said by the read of an attempt, and not where its rows are asked for again, as for
        // the keys of the last snapshot of a full load (`lastSnapshot`).
        if (anew && !staged.byThisRun)
          log.info(
            s"${read.id} is finished with the rows that the run ${staged.by} staged at " +
              s"${where.table.uri}, at its version ${staged.version}: nothing of Bronze is " +
              "read, and they are as that run made them, by its configuration"
          )
        kept.rowsOf(where.table, staged)
      case _ => madeOf(planned, spark)
    }

  /** How the plan of a batch says that it keeps its rows: a plan that was read is one that says. */
  private def keepsOf(plan: Json): SilverPlan.Keeps =
    SilverPlan
      .keepsOf(plan)
      .fold(
        reason => throw new IllegalStateException(s"the plan of a batch of $sequence $reason"),
        identity
      )

  /** What the batch of a plan makes of its rows of Bronze, read from Bronze. */
  private def madeOf(planned: SilverPlan, spark: SparkSession): DataFrame =
    planned match {
      case rebuild: SilverPlan.Rebuild =>
        val images = imagesOf(rebuild, spark)
        rebuild.why.foreach(told(rebuild, _, images.schema))
        val schema = schemaOf(images)
        val byRun = versions.of(bronze, of.targets.bronze.table, of.id, rebuild.to)
        if (byRun.placed > 0)
          log.warn(
            s"${byRun.placed} batches of ${of.id} are in its table of Bronze at a version that " +
              "neither the log of the table nor their record has any more: their rows are " +
              "ordered where the number of each batch puts it in its sequence (ADR-0028 §3)"
          )
        val version = unused(VersionColumn, images.columns.toSeq)
        SilverChanges.pass(
          versioned(images, byRun.versions, version),
          version,
          of.id,
          schema,
          key,
          snapshotsIn(rebuild, byRun.batches)
        )

      case range: SilverPlan.Range =>
        val read = changesOf(range)
        val columns = read.columns.toSeq.filterNot(TableShape.ChangeDataColumns.contains)
        val version = unused(VersionColumn, columns)
        // The rows that the commits of the range added: the engine appends to Bronze, and takes
        // nothing of it away.
        val added = read.where(col(TableShape.ChangeTypeColumn) === Inserted)
        val images = added.select(columns.map(name => added(quoted(name))): _*)
        SilverChanges.pass(
          added.select(
            columns.map(name => added(quoted(name))) :+
              added(TableShape.CommitVersionColumn).as(version): _*
          ),
          version,
          of.id,
          schemaOf(images),
          key,
          snapshotsIn(range, Map.empty)
        )

      case _: SilverPlan.Reconcile =>
        throw new IllegalStateException(
          s"a reconciliation of $sequence reads the keys of its source, and nothing of Bronze"
        )
    }

  /**
   * Lets go of what a batch kept of its rows while it was written, once they are in the table
   * of Silver, as its plan says that it kept them (`SilverPlan.Keeps`).
   *
   * A batch that kept them on the disks of its run has nothing let go here: its read lets go of
   * its copy once the attempt is over (`ReadResult.Kept.letGo`), after its commit. Its staging
   * is not asked anything: the batch wrote nothing there, and what a batch before it left there
   * was emptied before it was planned. A batch that staged them has its staging emptied
   * (`emptied`).
   *
   * @param verify stops a run that has lost its lease, before anything is deleted of a staging
   * @throws lakehouse.ingestion.engine.control.LeaseLostException as `emptied`
   */
  def letGo(
      plan: Json,
      run: RunId,
      spark: SparkSession,
      commits: CommitContext,
      verify: () => Unit
  ): Unit =
    keepsOf(plan) match {
      case SilverPlan.Keeps.Local => ()
      case SilverPlan.Keeps.Staged =>
        emptied(run, spark, commits, verify).foreach { done =>
          log.info(s"the staging of $sequence was emptied once its batch was written: ${done.said}")
        }
    }

  /**
   * Empties the staging of the source, where a batch left something in it: once its rows are in
   * the table of Silver, and for what a batch that is no longer planned left. The run is asked
   * for its lease first, and only where there is something to empty (`SilverStaging.emptied`).
   *
   * @param verify stops a run that has lost its lease
   * @return what was emptied, where there was something to empty
   * @throws lakehouse.ingestion.engine.control.LeaseLostException for a run that lost its lease,
   *   with the staging as it was
   */
  def emptied(
      run: RunId,
      spark: SparkSession,
      commits: CommitContext,
      verify: () => Unit
  ): Option[SilverStaging.Emptied] =
    staging.flatMap { where =>
      new SilverStaging(spark, where.lake, tables, commits, SilverStaging.By(run, of.id, sequence))
        .emptied(where.table, verify)
    }

  /**
   * The keys that the source has, as Silver has those of its rows, for a reconciliation of its
   * deletes (ADR-0028 §8): the source is asked what time it is, and its keys are then read once,
   * typed, masked and named as the key of a row of Bronze is (`SilverChanges.keysOf`), and kept
   * by Spark apart from the source, on its local disk (`Dataset.localCheckpoint`,
   * `StorageLevel.DISK_ONLY`), as they are masked: every
   * attempt of the write compares the rows of the table with the same keys, however often Spark
   * or Delta goes over them, and the source is asked once. What is read says the time that the
   * source said (`ReadResult.Kept.asOf`).
   *
   * The rows that it gives are the keys that tell a row of Silver. One with nothing in a column
   * of it, or with a value that is no value of its type, is the key of no row there, whose row
   * Silver sets apart: it is left out, and counted.
   *
   * @throws PlanOfAnotherKindException for a run that was not given the source itself: a run
   *   into Silver, which reads what Bronze has of it
   * @throws RunFailedException with its class, for a source whose connector reads no keys, and
   *   for what the source fails with, as its connector says it
   */
  private def keysOfTheSource(context: ReadContext): ReadResult.Kept = {
    val source = itself.getOrElse {
      throw new PlanOfAnotherKindException(
        s"the batch of $sequence that is planned is a reconciliation of the deletes of " +
          s"${of.id}, which reads the keys that the source has, and this run reads what Bronze " +
          "has of the source and nothing of the source itself: a reconciliation reads them " +
          "anew (reconcile-deletes)"
      )
    }
    val said = readerOf(source).read(context)
    val table = context.spark.read.format("delta").load(bronze.uri)
    val keys =
      try
        SilverChanges
          .keysOf(said.rows, of.id, schemaOf(table), table.schema, key)
          .localCheckpoint(eager = true, storageLevel = StorageLevel.DISK_ONLY)
      catch {
        // The source is read here, as the keys are gone over: what it fails with is its
        // connector's to say.
        case NonFatal(e) => throw source.failure(e).getOrElse(e)
      }
    ReadResult.Kept(
      rows = keys.where(col(SilverChanges.Told)).drop(SilverChanges.Told),
      unparsed = None,
      // Once the attempt at the reconciliation is over: an attempt after it reads them anew.
      letGo = () => KeptRows.letGo(keys): Unit,
      counts = Some { () =>
        val counted = keys
          .agg(count(lit(1)).as("read"), count(when(col(SilverChanges.Told), lit(1))).as("told"))
          .head()
        val (read, told) = (counted.getAs[Long]("read"), counted.getAs[Long]("told"))
        log.info(
          s"the batch of $sequence read $read keys of ${of.id}, as the source had them when " +
            s"it said that the time was ${said.asOf}: ${read - told} have nothing in a column " +
            "of the key or a value that is no value of its type, and are the key of no row " +
            "of Silver"
        )
        ReadResult.Counted(read = read, rows = told, setApart = Map.empty)
      },
      asOf = Some(said.asOf)
    )
  }

  /**
   * The snapshots of a full load that a batch reads, with the keys that their rows have as Silver
   * has them (`SilverChanges.seenOf`): what the write of the batch marks the rows that the table
   * has of the source by, where they are not among the changes (ADR-0028 §8). None, for a source
   * that is no full load, and for a range in which no batch of the source was committed. The keys
   * are those of what the batch made of its rows (`rowsOf`): of the rows that it staged, which
   * are read when they are asked for, and nothing of Bronze again.
   *
   * @param batch the batch that is written, as its read was given it
   * @throws RunFailedException as `read`, for a table that the configuration does not make
   *   into Silver
   */
  def lastSnapshot(
      plan: Json,
      spark: SparkSession,
      batch: Option[ReadContext.Batch]
  ): Option[BronzeAsSource.LastSnapshot] = {
    val planned = planOf(plan)
    snapshotsIn(
      planned,
      versions.of(bronze, of.targets.bronze.table, of.id, planned.to).batches
    ).map { snapshots =>
      BronzeAsSource.LastSnapshot(
        snapshots,
        SilverChanges.seenOf(rowsOf(plan, planned, spark, batch), keys(plan, spark), snapshots)
      )
    }
  }

  /**
   * The oldest of the changes of a batch (`SilverChanges.Oldest`), for the write of a range,
   * which bounds by it its read of the rows that a change may not be after
   * (`SilverWriter.merge`): as the pass that counted the changes of the batch said it, which a
   * run makes before it writes, of rows that a run before it staged too. No pass is made for it.
   *
   * None, with a warning, where this run did not count the batch. The merge needs no bound: the
   * batch is written as ever, and how many of its changes came late is not known. A count for
   * the audit trail ends no run.
   *
   * @param batch the batch that is written, as its read was given it
   */
  def oldest(batch: Option[ReadContext.Batch]): Option[SilverChanges.Oldest] = {
    val said = oldestOfItsRead.get.collect {
      case (counted, oldest) if batch.exists(_.id == counted) => oldest
    }
    if (said.isEmpty)
      log.warn(
        s"the batch ${batch.fold(s"of $sequence")(_.id.toString)} is written by a run that did " +
          "not count its changes first: those that came late are not counted before its merge, " +
          "which is as right without it, and how many they are is recorded as not known"
      )
    said
  }

  /**
   * The snapshots of a full load that a plan reads (ADR-0028 §8), each a batch of the sequence of
   * the source in Bronze with the version of its commit, a batch of no rows among them.
   *
   *  - '''A range''' has those whose commits are among its versions, read from the log, where
   *    Delta recorded the transaction of each with its commit. Where it has none, every commit of
   *    the range is of another writer, as another source of the same table, and no key of the
   *    source is a delete for it.
   *  - '''A rebuild''' has every batch of the sequence up to the last that the table has at the
   *    version of the plan, as Delta keeps it, each where the rows of its runs are
   *    (`BronzeVersions`): by the log, by its record, or where its number puts it. A last batch
   *    that nothing records is as of the version of the plan, which is at it or after it.
   *
   * @param batches where each batch of the source in the table is: asked only for a rebuild
   */
  private def snapshotsIn(
      planned: SilverPlan,
      batches: => Map[BatchId, Long]
  ): Option[SilverChanges.Snapshots] =
    Option.when(of.load == Load.Full)(planned).flatMap {
      case range: SilverPlan.Range =>
        SilverChanges.Snapshots.of(
          tables.batchesWithin(bronze, ofBronze, range.from + 1, range.to).map {
            case (seq, version) => SilverChanges.Snapshot(seq, version)
          }
        )
      case rebuild: SilverPlan.Rebuild =>
        tables.lastBatchAt(bronze, ofBronze, rebuild.to).flatMap { last =>
          val known = batches.collect {
            case (batch, version) if batch.app == ofBronze && batch.seq.value < last =>
              SilverChanges.Snapshot(batch.seq.value, version)
          }
          val ofTheLast = BatchSeq
            .of(last)
            .toOption
            .flatMap(seq => batches.get(BatchId(ofBronze, seq)))
            .getOrElse(rebuild.to)
          SilverChanges.Snapshots.of(known.toVector :+ SilverChanges.Snapshot(last, ofTheLast))
        }
      // It reads no snapshot of Bronze: its keys are those that the source has.
      case _: SilverPlan.Reconcile => None
    }

  /**
   * @param planned the plan of the batch, whose document says how many rows of the source in
   *   Bronze the log of the table has for it (ADR-0032 §1), which its read is held to
   * @param batch the batch that is read, where its read was given it
   * @param letGo lets go of what the read kept of the batch on the disks of its run (`read`)
   */
  private def kept(
      changes: SilverChanges,
      planned: SilverPlan,
      plan: Json,
      batch: Option[BatchId],
      letGo: () => Unit
  ): ReadResult.Kept =
    ReadResult.Kept(
      rows = changes.changes,
      unparsed = Some(asRecords(changes.setApart)),
      letGo = letGo,
      counts = Some(() => heldToItsPlan(counted(changes, planned, batch), planned, plan))
    )

  /**
   * What a batch read of Bronze, held to what the log of the table said of it when it was
   * planned (ADR-0032 §1): the rows of the source that the commits of a range added, exactly;
   * those that the table has at the version of a rebuild, at the most, as the files of a table
   * of several sources with no statistics of the column of the source count whole (§20). A read
   * that has others is a mistake of the application, found before anything of the batch is
   * written. A plan that says no count, which the log did not say, holds it to nothing.
   *
   * @throws RunFailedException internal, for a read that has other rows
   */
  private def heldToItsPlan(
      read: ReadResult.Counted,
      planned: SilverPlan,
      plan: Json
  ): ReadResult.Counted = {
    val said = SilverPlan.bronzeRowsOf(plan).toOption.flatten
    val (agrees, what) = planned match {
      case range: SilverPlan.Range =>
        (said.forall(_ == read.read), s"the versions ${range.from + 1} to ${range.to}")
      case rebuild: SilverPlan.Rebuild =>
        (said.forall(_ >= read.read), s"the table at its version ${rebuild.to}, at the most,")
      case _: SilverPlan.Reconcile => (true, "")
    }
    if (!agrees)
      throw RunFailedException.internal(
        s"the batch of $sequence read ${read.read} rows of ${of.id} of its table of Bronze at " +
          s"${bronze.uri}, and the log of the table says that $what have ${said.getOrElse(0L)}: " +
          "nothing of the batch was written, and it stays planned: the next run reads it " +
          "again, and meets the same difference until the application is mended or the batch " +
          "is given up (abandon-batch --layer silver) (ADR-0032)"
      )
    read
  }

  /**
   * The changes of a range, as Delta reads them, where it reads them as the batch is run: the
   * table may have changed since the batch was planned.
   *
   * @throws SourceChangedException for a range that can no longer be read
   */
  private def changesOf(range: SilverPlan.Range): DataFrame = {
    def changed(why: String): SourceChangedException = rangeGone(range, why)
    val latest = tables.shapeOf(bronze).getOrElse(throw changed("the table is not there"))
    changeData.unreadable(bronze, range.from, range.to, latest).foreach { case (why, gone) =>
      throw changed(why.text + gone.fold("")(file => s": ${file.said}"))
    }
    try changeData.changesOf(bronze, range.from, range.to)
    catch {
      case e: Exception if BronzeRanges.refused(e) => throw changed(firstLine(e.getMessage))
    }
  }

  /**
   * What gives up the batch of a range that can no longer be read as change data, and why.
   *
   * @param more what else is said of the batch: a sentence more, starting with the stop of the
   *   one before
   */
  private def rangeGone(
      range: SilverPlan.Range,
      why: String,
      more: String = ""
  ): SourceChangedException = {
    val versions = s"the versions ${range.from + 1} to ${range.to}"
    new SourceChangedException(
      s"the batch of $sequence was planned to read $versions of the table of Bronze at " +
        s"${bronze.uri} as change data, and they can no longer be read so: $why. Nothing of " +
        s"the batch was read, and the next plan reads the table whole$more",
      Seq(SourceChangedException.Changed(s"$versions of ${bronze.uri}", why))
    )
  }

  /**
   * Says why a rebuild from a cursor reads the table whole: warned of where every batch of the
   * sequence will, until an operator changes the table.
   *
   * @param schema the schema of the table as the rebuild reads it
   */
  private def told(
      rebuild: SilverPlan.Rebuild,
      why: SilverPlan.Unreadable,
      schema: StructType
  ): Unit = {
    val range =
      rebuild.from.fold("")(from => s" in place of the versions ${from + 1} to ${rebuild.to}")
    val what =
      s"the batch of $sequence reads the table of Bronze of ${of.id} at ${bronze.uri} whole, up " +
        s"to its version ${rebuild.to},$range as change data: ${why.text}"
    why match {
      case SilverPlan.Unreadable.NamedColumn =>
        val named = TableShape.changeDataColumnsIn(schema).map(Text.printable)
        log.warn(
          s"$what (${if (named.size == 1) "the column " else "the columns "}" +
            s"${named.mkString(", ")}). Every batch of Silver of the source reads the table " +
            "whole while it has such a column"
        )
      case SilverPlan.Unreadable.ChangeDataOff =>
        log.warn(
          s"$what. Every batch of Silver of the source reads the table whole until change data " +
            s"is set on for it ('${TableShape.ChangeDataProperty}' = 'true')"
        )
      case SilverPlan.Unreadable.FilesGone =>
        log.warn(
          s"$what. The rows that the file had are in the table still, in the files that were " +
            "written in its place, and the batches after it read ranges"
        )
      case _ => log.info(s"$what. The batches after it read ranges")
    }
  }

  /**
   * The columns that the table of Silver is partitioned by, as Silver names them, for the batch
   * of a plan: of the configuration of the source and of the table of Bronze at the version of
   * the plan, as its read has them (`SilverSchema`).
   *
   * @throws RunFailedException as `read`, for a table that the configuration does not make
   *   into Silver
   */
  def partitionBy(plan: Json, spark: SparkSession): Seq[String] =
    schemaOf(imagesAt(planOf(plan).to, spark)).partitionBy

  /**
   * The columns of the key of the source, as Silver names them, for the batch of a plan: what
   * says which row of the table of Silver a change is of, with its source (ADR-0028 §3).
   *
   * @throws RunFailedException as `read`, for a table that the configuration does not make
   *   into Silver
   */
  def keys(plan: Json, spark: SparkSession): Seq[String] =
    schemaOf(imagesAt(planOf(plan).to, spark)).keyNames

  /** The table of Bronze as it was at a version: its rows are read when they are asked for. */
  private def imagesAt(version: Long, spark: SparkSession): DataFrame =
    spark.read.format("delta").option("versionAsOf", version).load(bronze.uri)

  private def schemaOf(images: DataFrame): SilverSchema =
    SilverSchema.of(of, images.schema).fold(reasons => throw unmade(reasons), identity)

  override def progress(plan: Json): Progress = {
    val planned = planOf(plan)
    val first = planned match {
      // A rebuild reads the table whole, as it is at its last version.
      case _: SilverPlan.Rebuild => Some(0L)
      // A range, the versions after its cursor.
      case range: SilverPlan.Range => Some(range.from + 1)
      // A reconciliation reads no version of Bronze, and leaves the cursor where it was.
      case _: SilverPlan.Reconcile => None
    }
    Progress(
      watermark = Some(planned.cursor.json),
      files = None,
      inputs = first.map { from =>
        Json.obj("from" -> Json.fromLong(from), "to" -> Json.fromLong(planned.to))
      }
    )
  }

  /** A plan is the table up to a version: there is none after it within what it was told. */
  override def more(plan: Json): Option[Json] = None

  override def again(plan: Json): Json = plan

  /**
   * A table of Bronze may have a version more by the time a batch of another run is run. A
   * reconciliation is the keys of its source as they are when it is read: one that a run before
   * left, and that this run has read, is all that a plan made anew would read.
   */
  override def wholeWhenRead(plan: Json): Boolean = planOf(plan) match {
    case _: SilverPlan.Reconcile => true
    case _ => false
  }

  /**
   * What Delta says of a range that it no longer reads as change data, where it says it as the
   * rows are written: the table of Bronze was changed after the read looked at it. It is a
   * conflict, which the run tries again within its budget, from the batch, whose read then gives
   * it up (ADR-0022 §4).
   */
  override def failure(error: Throwable): Option[RunFailedException] =
    // Its write asks the table at the version of its plan for the keys of the source and what
    // Silver is partitioned by, after its read: a version that Delta then no longer reads, for
    // what the table keeps of the files of a version, gives the batch up at the read of the
    // attempt after this one (`stillMade`).
    if (BronzeRanges.pastItsRetention(error))
      Some(
        RunFailedException.conflict(
          s"Delta no longer reads the table of Bronze at ${bronze.uri} at the version that a " +
            s"batch of $sequence was planned at: ${firstLine(error.getMessage)}. The batch is " +
            "read again, and given up",
          error
        )
      )
    else if (BronzeRanges.changedUnderTheRead(error))
      Some(
        RunFailedException.conflict(
          s"the table of Bronze at ${bronze.uri} was changed while a batch of $sequence read a " +
            s"range of its versions as change data, which can no longer be read so: " +
            s"${firstLine(error.getMessage)}. The batch is read again, and given up",
          error
        )
      )
    else
      // A file of rows of the table of Bronze that is not on disk, which is another thing than
      // a copy that the run kept of its rows: by whether the table has the file, as it is.
      BronzeRanges
        .missing(error)
        .flatMap(path => changeData.has(bronze, path).map(path -> _)) match {
        case Some((path, true)) => Some(RunFailedException.permanent(lostToTheTable(path), error))
        // Told once to a run: the read of the attempt after it finds the file gone before it
        // reads, and gives the batch up. A read that fails at that file again is no such
        // attempt, and is nothing that this knows the class of.
        case Some((path, false)) =>
          Option.when(toldGone.add(path))(
            RunFailedException.conflict(
              s"a batch of $sequence read a file of the table of Bronze at ${bronze.uri} that " +
                s"is not on disk, $path, and that the table has no more: a commit took it " +
                "away, as a compaction takes away what it writes again, and a VACUUM deleted " +
                "it sooner than the table keeps the files of a version for. Its rows are in " +
                "the table still. The batch is read again, and given up",
              error
            )
          )
        // The rows that a batch keeps on the disks of its run are gone with the executor that
        // had them. Nothing of the batch is lost with them: it is planned, and its rows are
        // made of Bronze again by the attempt after this one.
        case None =>
          Option.when(KeptRows.lost(error))(
            RunFailedException.transient(
              s"the rows that a batch of $sequence kept on the disks of its run while it wrote " +
                "them are no longer there, as when an executor that had them is gone: " +
                s"${firstLine(error.getMessage)}. The batch stays planned, and its rows are made " +
                "again of Bronze when it is run again",
              error
            )
          )
      }

  /**
   * What is said of a file that the table of Bronze has, as it is, and that is not on disk: the
   * table lost it, no read of its rows goes past it, and a rebuild of Silver would read the same
   * table. With what whoever keeps the table can do, as Delta and Spark have it
   * (`DeltaVacuumContractSpec`): put the file back; or, with no copy of it, take it out of the
   * table, which no statement of Delta does, and which an `OPTIMIZE` or an overwrite of the table
   * does in a session that ignores the files that are missing.
   */
  private def lostToTheTable(path: String): String =
    s"the table of Bronze of ${of.id} at ${bronze.uri} has lost a file that it has: $path is " +
      "of the table as it is, and is not on disk. A batch of " + s"$sequence reads it, and so " +
      "does every read of the rows of the table, a rebuild of Silver among them: the batch " +
      "stays planned, and nothing of the engine makes the file again. Restore the file at that " +
      "path, from a copy, and run again. Where there is no copy, the rows of the file are lost " +
      "to the table, and what is left is to take the file out of it, which no statement of " +
      "Delta does: in a session of Spark that ignores the files that are missing " +
      "(spark.sql.files.ignoreMissingFiles=true), an OPTIMIZE of the table takes it out where " +
      "it puts it together with other files, and writing the table over with what that session " +
      "reads of it does wherever it does not. The next run then gives this batch up and reads " +
      "the table whole, as it is; and what the source still has of those rows is taken again " +
      "(reprocess, or a backfill)"

  /** Silver follows Bronze by its versions: a backfill of a source is into Bronze. */
  override def ranges: Option[RangePlanner] = None

  /** The keys that a source has are read from the source, by its connector, and not from Bronze. */
  override def keyReader: Option[KeyReader] = None

  private def planOf(plan: Json): SilverPlan =
    SilverPlan
      .of(plan)
      .fold(
        reason => throw new IllegalStateException(s"the plan of a batch of $sequence $reason"),
        identity
      )

  /**
   * The images, each with the version of Bronze of its run in a column of its own, and with
   * nothing there where its run is not known.
   */
  private def versioned(images: DataFrame, byRun: Map[String, Long], version: String): DataFrame = {
    val run = unused(RunColumn, images.columns.toSeq :+ version)
    val known = images.sparkSession
      .createDataset(byRun.toSeq)(Encoders.tuple(Encoders.STRING, Encoders.scalaLong))
      .toDF(run, version)
    images
      .join(broadcast(known), images(quoted(EngineColumns.RunId)) === known(run), "left")
      .select(
        // Nothing, for a row of a run that neither the log nor the control plane knows.
        images.columns.toSeq.map(name => images(quoted(name))) :+
          known(version).cast(LongType).as(version): _*
      )
  }

  /**
   * What a quarantine is written from: the row of Bronze as text, as the engine writes a row
   * as text (`BronzeWriter.RescuedAsJson`), with its file, why, and the version that brought it.
   */
  private def asRecords(setApart: DataFrame): DataFrame =
    setApart.select(
      col(EngineColumns.SourceFile),
      col(EngineColumns.BronzeVersion),
      col(ReadResult.ErrorType),
      col(ReadResult.ErrorDetail),
      to_json(col(ReadResult.Record), BronzeWriter.RescuedAsJson).as(ReadResult.Record)
    )

  /**
   * What the batch counted of itself: a pass over the rows of the source in Bronze. A range,
   * whose changes are merged into the rows that the table has, asks in the same pass for the
   * oldest of them (`SilverChanges.Oldest`); a rebuild writes every change that it is given, and
   * asks for the counts alone. The oldest is kept for the write of the batch (`oldest`).
   */
  private def counted(
      made: SilverChanges,
      planned: SilverPlan,
      batch: Option[BatchId]
  ): ReadResult.Counted = {
    val row = planned match {
      case _: SilverPlan.Range =>
        val both = made.countsWithTheOldest.head()
        // A value of the source, and so said to whoever asks for more than a run says
        // (D-118): the least order of the changes is that of one of their rows.
        val oldest = SilverChanges.Oldest.of(both)
        oldestOfItsRead.set(batch.map(_ -> oldest))
        log.debug(
          s"of the changes of the batch of $sequence, the least order of the source is " +
            s"${oldest.order.fold("none: no change has one")(_.toString)}, and the least " +
            "version of Bronze of those with no order is " +
            oldest.versionWithNoOrder.fold("none: every change has an order")(_.toString)
        )
        both
      case _ => made.counts.head()
    }
    def of(name: String): Long = row.getAs[Long](name)
    val images = of(SilverChanges.Counts.Images)
    val failedCast = of(SilverChanges.Counts.FailedCast)
    val missingKey = of(SilverChanges.Counts.MissingKey)
    val changes = of(SilverChanges.Counts.Changes)
    val withNoVersion = of(SilverChanges.Counts.WithNoVersion)
    val notInTheSnapshot = of(SilverChanges.Counts.NotInTheSnapshot)
    if (withNoVersion > 0)
      log.warn(
        s"$withNoVersion rows of ${source.id} in its table of Bronze were written by a run " +
          "that neither the log of the table nor the control plane knows: they are taken as " +
          s"of the version before any (${BronzeVersions.BeforeAny}), so every other image of " +
          "their key is after them (ADR-0028 §3)"
      )
    log.info(
      s"the batch of $sequence read $images rows of Bronze, which are $changes changes: " +
        s"$failedCast set apart for a value that is no value of its type, $missingKey for a " +
        s"key with nothing in it, ${of(SilverChanges.Counts.WithNoOrder)} taken with nothing " +
        s"in the watermark column, $withNoVersion with no version of Bronze that is known, " +
        s"and ${of(SilverChanges.Counts.ChosenFor)} keys whose last change has the order of " +
        "another" + (if (notInTheSnapshot == 0) ""
                     else
                       s"; $notInTheSnapshot changes are deletes of keys that the last snapshot " +
                         "of the source does not have")
    )
    ReadResult.Counted(
      read = images,
      rows = changes,
      setApart = Map(
        Quarantine.ErrorType.FailedCast -> failedCast,
        Quarantine.ErrorType.MissingKey -> missingKey
      ).filter(_._2 > 0)
    )
  }

  private def unmade(reasons: Vector[String]): RunFailedException =
    RunFailedException.permanent(
      s"Silver is not made of what Bronze has of ${of.id}, at ${bronze.uri}, as the " +
        s"configuration of the source says: ${reasons.mkString("; ")}. Nothing was read or " +
        "written, and the batch stays planned"
    )

  /**
   * The refusal of a run that would mask with a key that is not the one that masked the rows
   * (ADR-0028 §13). The fingerprints say which is which, and nothing of either key.
   *
   * @param where what has the fingerprint of the key that masked them
   * @param done what the run did not do
   * @param planned whether a batch of the sequence is planned, which is given up before the state
   *   is reset
   */
  private def keyIsAnother(
      where: String,
      had: String,
      has: Option[String],
      done: String,
      planned: Boolean
  ): RunFailedException =
    RunFailedException.permanent(
      s"the key of hmac of this run (masks.hmac_key of the profile) is not the one that " +
        s"masked the rows that Silver has of ${of.id}: " +
        has.fold("the run has no key")(mine => s"its fingerprint starts with ${shown(mine)}") +
        s", and $where has ${shown(had)}. With another key every value would have another " +
        s"text, and what joins would no longer join. Nothing was $done or written. Give the " +
        "profile the key that it had, and run again. Or, to mask every row of the source with " +
        "the key of now, " +
        (if (planned)
           "give up the batch that is planned (abandon-batch --layer silver, with its number) " +
             "and then reset "
         else "reset ") +
        "the state of the source in Silver (reset-state --layer silver): the next run makes " +
        "its rows again from Bronze with the key that it is given"
    )
}

object BronzeAsSource {

  private val log = LoggerFactory.getLogger(classOf[BronzeAsSource])

  /**
   * Where the rows of a batch of the source are kept while it is written.
   *
   * @param lake where every table written to must be
   * @param table the staging of the source in Silver (`Staging.table`)
   * @param fromRows from how many rows of Bronze a batch stages its rows there, as the profile
   *   says (`silver.staging.from_rows`): a batch that its plan counted fewer for keeps them on
   *   the disks of its run (`SilverPlan.Keeps`)
   */
  final case class Staging(lake: Lake, table: TableLocation, fromRows: Long)

  /**
   * The snapshots of a full load that a batch has (ADR-0028 §8).
   *
   * @param seen the keys that their rows have, as Silver has them, with what the last says of
   *   each (`SilverChanges.seenOf`)
   */
  final case class LastSnapshot(snapshots: SilverChanges.Snapshots, seen: DataFrame) {
    def of: SilverChanges.Snapshot = snapshots.last
  }

  /** The columns that a read adds to the rows of Bronze, under names that the table has not. */
  private val VersionColumn = "__version_of_bronze"
  private val RunColumn = "__run_of_bronze"

  /** How much of a fingerprint a message has: enough to tell two apart. */
  private val Shown = 12

  private def shown(fingerprint: String): String = fingerprint.take(Shown)

  /** `name`, or it with what makes it the name of none of `columns`, case aside. */
  private def unused(name: String, columns: Seq[String]): String = {
    val taken = columns.map(_.toLowerCase(Locale.ROOT)).toSet
    Iterator.iterate(name)(_ + "_").find(candidate => !taken(candidate)).get
  }

  private def quoted(name: String): String = s"`${name.replace("`", "``")}`"

  /** The kind of change of a row that a commit added, as the change data has it. */
  private val Inserted = "insert"

  private def firstLine(message: String): String =
    Option(message)
      .flatMap(_.linesIterator.map(_.trim).find(_.nonEmpty))
      .fold("no message")(Text.printable)
}
