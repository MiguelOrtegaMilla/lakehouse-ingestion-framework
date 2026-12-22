package lakehouse.ingestion.engine.delta

import java.time.Instant

import scala.util.Try

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{
  BatchId,
  BatchSeq,
  Compaction,
  RunId,
  RunKind,
  TableChange,
  TxnAppId
}
import lakehouse.ingestion.engine.control.StoredJson

/**
 * What a commit of the engine says of itself, in the `userMetadata` of the commit (ADR-0005 §3,
 * step 5): the batch that it is the write of, and the run that made it. It is what
 * `DESCRIBE HISTORY` shows next to each version, for whoever reads the history of a table.
 *
 * It describes a commit, and decides nothing of the rows of a table. Any writer of a table sets
 * the `userMetadata` of its commits as it likes: whether a batch is in a table, and at which
 * version, is asked of the transaction that Delta records with the write
 * (`DeltaTableTransactions`). What is read back is for the record of a batch, and of the commit
 * that holds its transaction, which a run of its sequence wrote.
 *
 * '''Whoever reads a commit asks for what it says by its name, and passes over the rest:''' a
 * version of the engine says more than the one before, whose runs may meet its commits.
 *
 * The batch is said whole, by the name of its sequence and its number. ADR-0005 lists the
 * number and the source, which do not tell a batch from the chunk of a backfill with the same
 * number: a backfill has a sequence of its own on the same table (ADR-0005 §2).
 *
 * The commit of rows that change their table, or that leave part of a read out of it, says what
 * (ADR-0025 §11): atomic with the rows, and exact even where the run dies before its state is
 * committed. Names and types alone, and never a value.
 *
 * '''A commit that changes a table and not its rows''' says the same of itself, and what it
 * changes (`tableChange`): one that turns change data or type widening on, or gives the table
 * another partitioning, for a batch that needs it; and those that empty a staging
 * (`emptiedStaging`). It holds no transaction, which only the commit of the rows of a batch
 * does: whatever asks the log for the commit of a batch, by its transaction, never takes one of
 * these for it. The run that commits the batch finds those of the table of the batch in its log,
 * by what they say (`tableChangeOf`), and records them with the batch
 * (`ingestion_batch.table_changes`, discovery §17, P11.4).
 *
 * @param run the attempt that wrote the commit, which need not be the run that commits the
 *   batch in the control plane
 * @param schema what the rows change of the schema of the table; said only where there is
 *   something to say
 * @param sourceClock what the source said the time was when it was asked for what the rows of
 *   the commit are made of, for the commit of a reconciliation (ADR-0028 §8): what it marks is
 *   true of the source at that moment. Said only by a commit that has one
 * @param tableChange what the commit changes of its table, for one that changes no row of it
 * @param late how many of the changes of a range of Silver came late, and the version of the
 *   table that they were counted against, for the merge that counted them (P12.0): so that the
 *   run that finds the batch written, and reads none of it, records what its commits say of it
 *   (ADR-0032 §5). Numbers alone
 */
final case class CommitMetadata(
    run: RunId,
    source: SourceId,
    batch: BatchId,
    schema: SchemaChange = SchemaChange.Unchanged,
    sourceClock: Option[Instant] = None,
    plan: Option[String] = None,
    tableChange: Option[TableChange] = None,
    late: Option[CommitMetadata.Late] = None
) {

  /** As it is written in a commit: one line of JSON, with these names, in this order. */
  def text: String =
    CommitMetadata.said(
      run,
      source,
      batch.app,
      Some(batch.seq),
      tableChange.map(CommitMetadata.changed).toSeq ++
        Option.when(!schema.isEmpty)("schema" -> schema.json) ++
        sourceClock.map(at => "source_clock" -> Json.fromString(at.toString)) ++
        plan.map(of => "plan" -> Json.fromString(of)) ++
        late.map(CommitMetadata.cameLate)
    )
}

object CommitMetadata {

  /**
   * The changes of a batch that came late, as the attempt that committed it counted them.
   *
   * @param rows how many of them are not after the row that the table had of their key
   * @param asOfVersion the version of the table that had those rows. Delta may have committed
   *   the merge over a later one, and then whether the count is still true is asked of the
   *   commits between the two (`BatchWrite.stillSo`)
   */
  final case class Late(rows: Long, asOfVersion: Long)

  /** The option of a write to Delta that sets the `userMetadata` of its commit, and of no other. */
  val WriteOption = "userMetadata"

  /**
   * What the commits that empty the staging of a sequence say of themselves, each of them: the
   * run that empties it, the source and the sequence whose staging it is, and the last batch of
   * the sequence that it has the transaction of, which is the batch whose rows it holds, where it
   * holds any. A staging that the engine made has one, as the commit that makes it is that of
   * the rows of a batch, and a table keeps the transactions of its batches when it is emptied
   * (`DeltaStagingContractSpec`); where it has none, no batch is said.
   */
  def emptiedStaging(
      run: RunId,
      source: SourceId,
      sequence: TxnAppId,
      lastStaged: Option[BatchSeq]
  ): String = said(run, source, sequence, lastStaged, Seq(changed(TableChange.StagingEmptied)))

  /**
   * What the commit of a compaction says of itself (ADR-0031 §1): the run that compacts, the
   * source that asked for it and the regular sequence of that source in its layer, beside whose
   * runs the compaction is seen, and that it is a compaction. It says no batch, as it is of
   * none: whatever asks the log for what was changed for a batch, by what a commit says
   * (`tableChangeOf`), never takes it for one of those.
   *
   * And it says how it compacted, as its run says it with its end: so that all that a run says
   * of what it compacted is in the log of its table, with what the commit counts, for whoever
   * looks for the commit of a run that ended halfway (`DeltaTableTransactions.compactionBy`).
   *
   * @param whole whether it is of the table whole, and not of the partition of its source
   * @param underLeases whether it is made under the leases of the sources that write what it
   *   compacts (ADR-0033)
   */
  def compaction(
      run: RunId,
      source: SourceId,
      sequence: TxnAppId,
      whole: Boolean,
      underLeases: Boolean
  ): String =
    said(
      run,
      source,
      sequence,
      None,
      Seq(
        changed(TableChange.Compaction),
        "whole" -> Json.fromBoolean(whole),
        "under_leases" -> Json.fromBoolean(underLeases)
      )
    )

  /**
   * How a commit says that it compacted, if it says that it is a compaction of `run`, as the
   * engine writes it: of the table whole or not, and under the leases of its writers or not. It
   * is asked of the commits that a run made under its own lease, to find its own among them.
   * What the commit took away and added is the commit's own to count, and is not here.
   *
   * @param text the `userMetadata` of a commit
   * @return none, for a commit that does not say all of it
   */
  def compactionOf(text: String, run: RunId): Option[Compaction] =
    StoredJson.parse(text, Said).toOption.map(_.hcursor).flatMap { said =>
      for {
        by <- said.get[String]("run_id").toOption if by == run.toString
        change <- said.get[String]("table_change").toOption
        if change == TableChange.Compaction.name
        whole <- said.get[Boolean]("whole").toOption
        underLeases <- said.get[Boolean]("under_leases").toOption
      } yield Compaction(whole, underLeases, commit = None)
    }

  /**
   * What the two commits of a vacuum say of themselves (ADR-0034), each of them: the run that
   * vacuums, the source that asked for it and the regular sequence of that source in its layer,
   * beside whose runs the vacuum is seen, and that it is a vacuum. They say no batch, as they are
   * of none. What the vacuum was to delete and deleted is theirs to count, and is not here.
   */
  def vacuum(run: RunId, source: SourceId, sequence: TxnAppId): String =
    said(run, source, sequence, None, Seq(changed(TableChange.Vacuum)))

  /**
   * Whether a commit says that it is of a vacuum of `run`, as the engine writes it. It is asked
   * of the commits that a run made under its own lease, to find its own among them.
   *
   * @param text the `userMetadata` of a commit
   */
  def ofTheVacuum(text: String, run: RunId): Boolean =
    StoredJson.parse(text, Said).toOption.map(_.hcursor).exists { said =>
      said.get[String]("run_id").toOption.contains(run.toString) &&
      said.get[String]("table_change").toOption.contains(TableChange.Vacuum.name)
    }

  /**
   * What a commit of a run that deletes rows says of itself (ADR-0035), each of them, that
   * which deletes the rows and that which writes again the files that a deletion vector hid
   * them in: the run, its source, the regular sequence of that source in its layer, beside
   * whose runs it is seen, and what it is, the expiry of a quarantine or the erasure of a
   * person. They say no batch, as they are of none; and nothing of what they delete, which is
   * theirs to count.
   *
   * @param kind `RunKind.Expire` or `RunKind.Erase`
   */
  def deletion(run: RunId, source: SourceId, sequence: TxnAppId, kind: RunKind): String =
    said(run, source, sequence, None, Seq(Deletes -> Json.fromString(kind.name)))

  /**
   * Whether a commit says that it is of `run`, and of a run that deletes rows, as the engine
   * writes it. It is asked of the commits that a run made under its own lease, to find its own
   * among them.
   *
   * @param text the `userMetadata` of a commit
   */
  def ofTheDeletion(text: String, run: RunId): Boolean =
    StoredJson.parse(text, Said).toOption.map(_.hcursor).exists { said =>
      said.get[String]("run_id").toOption.contains(run.toString) &&
      said.get[String](Deletes).isRight
    }

  /**
   * Whether a commit says that it is of a run that deletes rows, as the engine writes it,
   * whichever run: an erasure, or the expiry of a quarantine. Such a commit takes rows away and
   * adds none that a batch wrote.
   *
   * @param text the `userMetadata` of a commit
   */
  def ofADeletion(text: String): Boolean =
    StoredJson.parse(text, Said).toOption.map(_.hcursor).exists { said =>
      said.get[String]("run_id").isRight && said.get[String](Deletes).isRight
    }

  private val Deletes = "deletes"

  /** What a commit of the engine says, whatever it is: these names, in this order. */
  private def said(
      run: RunId,
      source: SourceId,
      sequence: TxnAppId,
      seq: Option[BatchSeq],
      rest: Seq[(String, Json)]
  ): String = Json
    .fromFields(
      Seq(
        "run_id" -> Json.fromString(run.toString),
        "source_id" -> Json.fromString(source.value),
        "txn_app_id" -> Json.fromString(sequence.value)
      ) ++ seq.map(number => "batch_seq" -> Json.fromLong(number.value)) ++ rest
    )
    .noSpaces

  private def changed(change: TableChange): (String, Json) =
    "table_change" -> Json.fromString(change.name)

  /**
   * What a commit says that its source said the time was (`sourceClock`), where it says it as
   * the engine writes it. It is asked of the commit that holds the transaction of a batch alone,
   * which a run of its sequence wrote under its lease: any other commit of a table says of
   * itself what its writer likes, and is not asked.
   *
   * @param text the `userMetadata` of a commit
   */
  def sourceClockOf(text: String): Option[Instant] =
    StoredJson
      .parse(text, Said)
      .toOption
      .flatMap(_.hcursor.get[String]("source_clock").toOption)
      .flatMap(said => Try(Instant.parse(said)).toOption)

  private def cameLate(late: Late): (String, Json) =
    "late" -> Json.obj(
      "rows" -> Json.fromLong(late.rows),
      "as_of_version" -> Json.fromLong(late.asOfVersion)
    )

  /**
   * What a commit says of the changes that came late (`late`), where it says both numbers as
   * the engine writes them. It is asked, as `sourceClockOf`, of the commit that holds the
   * transaction of a batch alone.
   *
   * @param text the `userMetadata` of a commit
   */
  def lateOf(text: String): Option[Late] =
    StoredJson.parse(text, Said).toOption.map(_.hcursor.downField("late")).flatMap { said =>
      for {
        rows <- said.get[Long]("rows").toOption if rows >= 0
        asOf <- said.get[Long]("as_of_version").toOption if asOf >= 0
      } yield Late(rows, asOf)
    }

  /** What a commit says its rows were made of: the fingerprint of the plan of its batch. */
  def planOf(text: String): Option[String] =
    StoredJson.parse(text, Said).toOption.flatMap(_.hcursor.get[String]("plan").toOption)

  /** The run that a commit says wrote it. */
  def runOf(text: String): Option[RunId] =
    StoredJson
      .parse(text, Said)
      .toOption
      .flatMap(_.hcursor.get[String]("run_id").toOption)
      .flatMap(said => Try(java.util.UUID.fromString(said)).toOption)
      .flatMap(RunId.of(_).toOption)

  /**
   * What a commit says that it changed of its table for `batch`, where it says so as the engine
   * writes it: none, for the commit of the rows of a batch, for one that says another batch, and
   * for any commit of another writer, which says what it likes and is asked for nothing more.
   *
   * @param text the `userMetadata` of a commit
   */
  def tableChangeOf(text: String, batch: BatchId): Option[TableChange] =
    StoredJson.parse(text, Said).toOption.map(_.hcursor).flatMap { said =>
      for {
        app <- said.get[String]("txn_app_id").toOption if app == batch.app.value
        seq <- said.get[Long]("batch_seq").toOption if seq == batch.seq.value
        name <- said.get[String]("table_change").toOption
        change <- TableChange.parse(name).toOption
      } yield change
    }

  // What a commit says of itself is a line of a few fields.
  private val Said = StoredJson.Limits.copy(maxCodePoints = 64 * 1024, maxDepth = 8)
}
