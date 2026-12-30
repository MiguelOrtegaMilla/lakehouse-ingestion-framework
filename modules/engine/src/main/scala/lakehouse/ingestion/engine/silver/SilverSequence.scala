package lakehouse.ingestion.engine.silver

import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import io.circe.Json
import lakehouse.ingestion.core.config.{
  Deletes,
  Load,
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  Source,
  SourceId,
  StatisticsColumns
}
import lakehouse.ingestion.core.control.{Layer, PlannedBatch, RunKind, Staging}
import lakehouse.ingestion.engine.connector.{BoundSource, ReadContext, ReadResult}
import lakehouse.ingestion.engine.control.ControlDatabase
import lakehouse.ingestion.engine.delta.{BatchWrite, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.{FaultPoint, LayerSequence}
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.LoggerFactory

/**
 * The sequences of a source in Silver (ADR-0028 §1): read from what Bronze has of the source
 * (`BronzeAsSource`), and written as their plan says (`SilverWriter`). A rebuild puts the
 * changes of a batch in place of the rows that the table has of the source (§9), and a range
 * of the versions of Bronze merges them into those rows (§4). The protocol that runs them is
 * the one that runs those of Bronze (`IngestionService`).
 *
 * Every batch is a commit of its table, one with no changes too (§6): the cursor of the
 * sequence moves by a commit that is made once.
 *
 * @param others the other sources of the configuration that name the table of Silver of the
 *   source, disabled ones among them: none, for a table that the source alone writes, which a
 *   rebuild overwrites whole (§9)
 */
final class SilverSequence private (
    bronze: BronzeAsSource,
    override val kind: RunKind,
    others: Seq[SourceId]
) extends LayerSequence(Layer.Silver, bronze) {
  import SilverSequence._

  override def writeNoRows(rows: LayerSequence.Rows): Option[BatchWrite.Result] = Some(write(rows))

  override val afterItsCommit: FaultPoint = FaultPoint.AfterSilverCommit

  // What a range read is what the log of Bronze said of it, which the guard held its read to
  // (ADR-0032 §1). What a rebuild read is not known of its commits nor of its plan, whose count
  // is a bound, nor what a reconciliation read, which is keys.
  override def readOf(plan: Json, written: Option[Long], rejected: Option[Long]): Option[Long] =
    SilverPlan.of(plan).toOption.collect { case _: SilverPlan.Range => plan }.flatMap { range =>
      SilverPlan.bronzeRowsOf(range).toOption.flatten
    }

  // Of a range and of a rebuild, whose pass makes one change of the images of each key: each
  // image is set apart, or is the change of its key, or was taken the place of by it. A
  // reconciliation reads keys, and takes none of them the place of another.
  override def supersededOf(plan: Json, read: ReadResult.Counted): Option[Long] =
    ofImages(plan).map(_ => read.read - read.unparsed - read.rows)

  // The guard of a `MERGE` leaves out a change that is not after the row of its key, which is
  // given and not applied (ADR-0028 §4), and so does its comparison one that is its row already
  // (P12.0). The commit says the two as one count, and those that came late are counted before it
  // (`SilverWriter.merge`). A rebuild writes every change that it is given. What a reconciliation
  // marks is not of changes.
  override def notAppliedOf(
      plan: Json,
      written: Option[Long],
      rowsGiven: Option[Long],
      late: Option[Long]
  ): LayerSequence.NotApplied =
    ofImages(plan).fold(LayerSequence.NotApplied.Unsaid) {
      case _: SilverPlan.Range =>
        LayerSequence.NotApplied.of(for (in <- written; all <- rowsGiven) yield all - in, late)
      case _ => LayerSequence.NotApplied.of(Some(0L), None)
    }

  private def ofImages(plan: Json): Option[SilverPlan] =
    SilverPlan.of(plan).toOption.filter {
      case _: SilverPlan.Range | _: SilverPlan.Rebuild => true
      case _ => false
    }

  override val setApartAs: String =
    "as rows of Bronze with a value that is no value of the type that its column declares, " +
      "or with nothing in a column of its key"

  override val otherWayOn: String =
    ". To go on under the new one, an operator resets the state of the source in Silver with " +
      "reset-state --layer silver and a reason, after giving up a batch that is planned " +
      "(abandon-batch --layer silver): the next run makes the rows of the source again from " +
      "all that Bronze has, under the new configuration, which later runs are compared with"

  /**
   * The rows of a batch are let go once they are in its table, as its plan says that it kept
   * them: its staging is emptied, by a run that has its lease. A batch that kept them on the
   * disks of its run has nothing let go here, and nothing asked of its staging: its read lets go
   * of its copy once the attempt is over (`ReadResult.Kept.letGo`).
   */
  override def afterItsRows(by: LayerSequence.Run, batch: PlannedBatch): Unit =
    bronze.letGo(batch.plan, by.run, by.spark, by.commits, by.verify)

  /**
   * A batch of Silver that its table has is the sequence's only where its commit says so
   * (ADR-0037 §8, §10): in the table of Silver, in the quarantine of Silver of the source, and
   * in its staging.
   */
  override val ownedByItsCommit: Boolean = true

  /** The staging of the source, which a batch is staged in under its number (ADR-0029). */
  override def keepsItsRowsIn: Option[RelativePath] =
    Some(Staging.table(source.id, Layer.Silver))

  /** And what a batch that is no longer planned left in the staging, before the next is planned. */
  override def beforeItsPlan(by: LayerSequence.Run): Unit =
    bronze.emptied(by.run, by.spark, by.commits, by.verify).foreach { done =>
      log.info(
        s"the staging of ${source.id} in Silver had what a batch that is no longer planned " +
          s"left in it, and was emptied: ${done.said}"
      )
    }

  /**
   * The batch that is written, as its read was given it: its rows are those that it staged.
   * Whose the rows of a staging are was asked by the read of this attempt, before any of them
   * was taken (`BronzeAsSource.rowsOf`). The rows that are written are those of that read, at
   * the version of the commit that it asked of, and a table has one commit for a batch: so a
   * write asks it of nothing, and one that did would be a mistake of the engine.
   */
  private def ofTheBatch(rows: LayerSequence.Rows): Option[ReadContext.Batch] =
    Some(
      ReadContext.Batch(
        rows.run,
        rows.batch.id,
        rows.commits,
        asked =>
          throw new IllegalStateException(
            s"the write of ${rows.batch.id} asks whose the commit of ${asked.uri} is, which " +
              "its read asked before it took a row of it"
          )
      )
    )

  /**
   * What the commit of the rows of a batch of Silver says of them is what the run counted of
   * their changes (ADR-0032 §3): the rows that a rebuild writes, one for each key; and the rows
   * that a `MERGE` is given, exactly those changes, and the rows that the last snapshot of a
   * full load does not have where it is given them besides, counted before it (`marking`). A
   * reconciliation is held to no count: what it counts is keys, and what it writes is not of
   * them.
   *
   * And every one of them says the state of the sequence after the batch (ADR-0037 §1), or it
   * gets no version: the commit of a rebuild, of a merge and of a reconciliation alike.
   */
  private def heldTo(
      rows: LayerSequence.Rows,
      count: Long => CommitContext.Expected
  ): BatchWrite.Held =
    BatchWrite.Held(
      rows.counted match {
        case LayerSequence.Counted.Before(changes) => Some(count(changes))
        case _: LayerSequence.Counted.AsWritten => None
      },
      rows.given,
      Some(rows.state)
    )

  private def writerHeldTo(rows: LayerSequence.Rows, held: BatchWrite.Held): SilverWriter =
    new SilverWriter(
      rows.lake,
      rows.tables,
      rows.commits,
      rows.afterShape,
      held,
      rows.warnings,
      StatisticsColumns.ofSilver(source),
      StatisticsColumns.notOfSilver(source)
    )

  override def write(rows: LayerSequence.Rows): BatchWrite.Result = {
    // What is asked of the table before a batch is written, and the write of a reconciliation:
    // held to no count, and to the state that its commit says.
    val writer = writerHeldTo(rows, BatchWrite.Held(None, state = Some(rows.state)))
    val batch = SilverBatch(rows.run, source.id, rows.batch.id, rows.readAt, rows.state)
    val session = rows.read.rows.sparkSession
    SilverPlan.of(rows.batch.plan) match {
      case Right(rebuild: SilverPlan.Rebuild) =>
        bronze.lastSnapshot(rows.batch.plan, session, ofTheBatch(rows)).foreach { last =>
          marking(rows, bronze.keys(rows.batch.plan, session), last, None): Unit
        }
        // What a reconciliation marked is not in Bronze. A rebuild from a cursor keeps it:
        // nobody asked for it, and nothing of the configuration by which Silver is made has
        // changed. One with no cursor, the first of a source or the one after a reset, keeps
        // nothing of the rows that it takes the place of (ADR-0028 §9).
        val marks = Option.when(
          rebuild.from.nonEmpty && source.deletes.contains(Deletes.KeyReconciliation)
        )(bronze.keys(rows.batch.plan, session))
        marks.flatMap(_ => writer.marked(rows.to, batch, session)).filter(_ > 0).foreach { kept =>
          log.info(
            s"${rows.to.uri} has $kept rows of ${source.id} that a reconciliation marked, " +
              s"which Bronze does not say: ${rows.batch.id}, a rebuild from the version " +
              s"${rebuild.from.getOrElse(0L)} of Bronze, keeps each marked where Bronze has no " +
              "image of its key after its mark"
          )
        }
        // One with no cursor brings them back: the source is to be reconciled again. Said where
        // there are rows that it brings back, and not by the first run of a source.
        if (rebuild.from.isEmpty && source.deletes.contains(Deletes.KeyReconciliation))
          writer.marked(rows.to, batch, session).filter(_ > 0).foreach { back =>
            log.warn(
              s"${rows.to.uri} has ${counted(back, "row", "rows")} of ${source.id} marked " +
                s"deleted, which Bronze does not say, and ${rows.batch.id}, a rebuild with no " +
                "cursor, as after a reset of the state of the source in Silver, keeps none of " +
                "them: they are back as Bronze has them, until a reconciliation marks them " +
                s"again. Run reconcile-deletes for ${source.id}"
            )
          }
        writerHeldTo(
          rows,
          heldTo(rows, CommitContext.Expected.exactly(DeltaTableTransactions.RowsWritten, _))
        ).rebuild(
          rows.to,
          batch,
          rows.read.rows,
          bronze.partitionBy(rows.batch.plan, session),
          others,
          marks
        )
      case Right(_: SilverPlan.Range) =>
        val keys = bronze.keys(rows.batch.plan, session)
        val last = bronze.lastSnapshot(rows.batch.plan, session, ofTheBatch(rows))
        val marks = last.fold(0L)(marking(rows, keys, _, Some(rows.read.rows)))
        writerHeldTo(
          rows,
          heldTo(
            rows,
            changes =>
              CommitContext.Expected.exactly(DeltaTableTransactions.RowsGiven, changes + marks)
          )
        ).merge(
          rows.to,
          batch,
          rows.read.rows,
          keys,
          last.map(snapshots =>
            SilverWriter.Missing(snapshots.seen, snapshots.snapshots.first.version)
          ),
          // As the pass that counted the changes said it, with no pass of its own.
          bronze.oldest(ofTheBatch(rows))
        )
      case Right(_: SilverPlan.Reconcile) =>
        val keys = bronze.keys(rows.batch.plan, session)
        val (said, within) = (asOf(rows), margin(rows))
        writer
          .reconciling(rows.to, batch, rows.read.rows, keys, said, within)
          .foreach(told(rows, said, within, _))
        writer.reconcile(rows.to, batch, rows.read.rows, keys, said, within)
      case Left(reason) =>
        throw new IllegalStateException(s"the plan of ${rows.batch.id} $reason")
    }
  }

  /**
   * Says what a reconciliation finds before it is written, and warns where it marks more than
   * half of the rows that the table has of the source as there: what a table of the source that
   * was emptied by mistake looks like, or one read from another place than the load reads. There
   * is no bound that keeps the batch from being written (discovery §20): every delete is soft,
   * and the next reconciliation that finds a key brings its row back. Counts alone: no key is
   * said.
   */
  private def told(
      rows: LayerSequence.Rows,
      said: Instant,
      within: FiniteDuration,
      found: SilverWriter.Reconciling
  ): Unit = {
    val before = said.minusNanos(within.toNanos)
    log.info(
      s"${rows.batch.id} holds the ${found.there} rows that ${rows.to.uri} has of ${source.id} " +
        s"as there to the keys that the source had when it said that the time was $said: it " +
        s"marks ${found.marked} deleted, as of $before, and brings back ${found.back} that " +
        "were marked"
    )
    if (2 * found.marked > found.there)
      log.warn(
        s"the keys that ${source.id} had when it said that the time was $said do not have " +
          s"${found.marked} of the ${found.there} rows that ${rows.to.uri} has of the source " +
          s"as there, and ${rows.batch.id} marks them deleted: more than half, as a table of " +
          "the source that was emptied by mistake leaves them. The batch is written. Every " +
          "delete of Silver is soft: the next reconciliation that finds the key of a row " +
          "brings it back"
      )
  }

  /** What the source said the time was before the keys of a reconciliation were read. */
  private def asOf(rows: LayerSequence.Rows): Instant =
    (rows.read match {
      case kept: ReadResult.Kept => kept.asOf
      case _ => None
    }).getOrElse {
      throw new IllegalStateException(
        s"the keys of ${rows.batch.id} do not say what time the source said it was"
      )
    }

  /**
   * How long a transaction of the source that has taken its timestamp may take to commit, as the
   * load of the source says it: a source whose deletes are reconciled is loaded by a watermark.
   */
  private def margin(rows: LayerSequence.Rows): FiniteDuration = source.load match {
    case incremental: Load.Incremental => incremental.watermark.safetyMargin
    case other =>
      throw new IllegalStateException(
        s"${rows.batch.id} reconciles the deletes of ${source.id}, whose load is " +
          s"${other.mode.name}: only those of a load by a watermark are reconciled"
      )
  }

  /**
   * What a batch with snapshots of a full load marks of the rows that the table has of the
   * source as there, counted before it is written, in one read of the table (`SilverWriter.marking`):
   * the merge of a range is held to it (ADR-0032 §3). The rows are counted again at each write of
   * the batch, and are those that it marks: no other writer writes the rows of a source, under
   * its lease.
   *
   * Warns, of the same read, where the last snapshot does not have more than half of those rows:
   * the batch marks them deleted, and a table that was emptied by mistake looks so. Only the keys
   * that the snapshot does not have are counted, and not those that a column marks. A table with
   * no such row, as before the first batch of a source, is warned of nothing. There is no bound
   * that keeps such a batch from being written (discovery §20): every delete is soft, and the
   * next snapshot that has the rows brings them back.
   *
   * @param keys the columns of the key of the source, as Silver names them
   * @param changes the changes of a range, which it does not mark; none, for a rebuild
   * @return how many rows the merge of a range marks: none, in a table that is not there
   */
  private def marking(
      rows: LayerSequence.Rows,
      keys: Seq[String],
      last: BronzeAsSource.LastSnapshot,
      changes: Option[DataFrame]
  ): Long =
    if (rows.tables.shapeOf(rows.to).isEmpty) 0L
    else {
      val found = SilverWriter.marking(
        last.seen.sparkSession,
        rows.to,
        source.id,
        keys,
        last.seen,
        changes
      )
      if (2 * found.gone > found.there)
        log.warn(
          s"the last snapshot of ${source.id} in its table of Bronze, its batch " +
            s"${last.of.batch} at version ${last.of.version}, does not have ${found.gone} of the " +
            s"${found.there} rows that ${rows.to.uri} has of the source as there, and " +
            s"${rows.batch.id} marks them deleted: more than half, as a table of the source " +
            "that was emptied by mistake leaves them. The batch is written. Every delete of " +
            "Silver is soft: the next snapshot of the source that has a row brings it back"
        )
      found.marked
    }
}

object SilverSequence {

  private val log = LoggerFactory.getLogger(classOf[SilverSequence])

  private def counted(count: Long, one: String, many: String): String =
    s"$count ${if (count == 1) one else many}"

  /**
   * The sequences of `source` in Silver, in a lake.
   *
   * @param others the other sources of the configuration that name the table of Silver of
   *   `source`, disabled ones among them (`Configuration.writingTheSilverOf`)
   * @param key the key of `hmac` of the run, read before anything else was (ADR-0028 §11): for
   *   a source with a column under it, and for no other
   * @param spark the session of the run, whose configuration names the LogStore
   * @param lake the root of the lake of the profile: the tables of the source are under it
   * @param database the control plane, which knows where the batches of Bronze were committed
   * @param silver what the profile says of the batches of Silver: from how many rows a batch
   *   stages them
   * @throws IllegalArgumentException for a source with no table of Silver, or with a column
   *   under `hmac` and no key: what a command refuses before it comes here
   */
  def of(
      source: Source,
      others: Seq[SourceId],
      key: Option[MaskKey],
      spark: SparkSession,
      lake: RootUri,
      database: ControlDatabase,
      silver: Profile.Silver
  ): SilverSequence = made(source, others, key, spark, lake, database, silver, itself = None)

  /**
   * The sequence of `source` in Silver, for the run of a reconciliation of its deletes (ADR-0028
   * §8): it plans a batch that holds the rows that Silver has of the source to the keys that the
   * source has, which it reads by `itself`; and it finishes a batch of the sequence that a run
   * into Silver left, as that run would.
   *
   * @param itself the source itself, as its connector reads it
   */
  def reconciling(
      source: Source,
      others: Seq[SourceId],
      key: Option[MaskKey],
      spark: SparkSession,
      lake: RootUri,
      database: ControlDatabase,
      silver: Profile.Silver,
      itself: BoundSource
  ): SilverSequence = made(source, others, key, spark, lake, database, silver, Some(itself))

  private def made(
      source: Source,
      others: Seq[SourceId],
      key: Option[MaskKey],
      spark: SparkSession,
      lake: RootUri,
      database: ControlDatabase,
      silver: Profile.Silver,
      itself: Option[BoundSource]
  ): SilverSequence =
    new SilverSequence(
      new BronzeAsSource(
        source,
        key,
        new PathTableLocator(lake).locate(source.targets.bronze.table),
        new DeltaTableTransactions(spark),
        new BronzeVersions(spark, database),
        new BronzeRanges(spark),
        itself,
        Some(
          BronzeAsSource.Staging(
            new Lake(lake, spark.sessionState.newHadoopConf()),
            new PathTableLocator(lake).locate(Staging.table(source.id, Layer.Silver)),
            silver.stagingFromRows
          )
        )
      ),
      itself.fold[RunKind](RunKind.Regular)(_ => RunKind.Reconcile),
      others
    )
}
