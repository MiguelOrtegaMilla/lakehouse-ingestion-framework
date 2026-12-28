package lakehouse.ingestion.core.control

import java.time.Instant

import io.circe.Json
import lakehouse.ingestion.core.config.{RelativePath, SourceId, TableLocation}

/**
 * The identity of a batch: its place in the sequence of its source and layer (ADR-0005 §1). It
 * is what a write to Delta is made idempotent by: the name is the `txnAppId` of the write, and
 * the number its `txnVersion`.
 */
final case class BatchId(app: TxnAppId, seq: BatchSeq) {
  override def toString: String = s"$app#$seq"
}

/**
 * A batch whose plan is written down, and whose state is not committed: what a run finds of the
 * run before it that did not get to the end, or what it has just planned itself.
 *
 * @param plan what is to be read, as its connector wrote it: a range of a watermark, a set of
 *   files. The control plane does not read it, and nothing ever changes it
 * @param plannedBy the run that planned it, which need not be the one that commits it
 * @param target where the batch was planned to write its data: the location of the table, as
 *   the run that planned it had it from its configuration. It is written down with the plan,
 *   and nothing ever changes it: the run that recovers the batch asks that table whether it has
 *   the batch, and no other. None, for a batch that was planned before the control plane kept
 *   it (schema version 3)
 * @param reprocessOf the batch of the sequence whose files it reads again, for a batch that an
 *   operator's reprocess planned (ADR-0021 §4); none, for any other. Its commit records no file
 *   as taken: they were taken by that batch
 * @param plannedAtVersion the version that its table had when its plan was written, read just
 *   before it: every commit of a write of the batch is after it (discovery §17, P11.4). None,
 *   where there was no table yet, and for a batch planned before the control plane kept it
 *   (schema version 12)
 */
final case class PlannedBatch(
    id: BatchId,
    plan: Json,
    plannedBy: RunId,
    plannedAt: Instant,
    target: Option[String] = None,
    reprocessOf: Option[BatchSeq] = None,
    plannedAtVersion: Option[Long] = None
)

/**
 * What a batch wrote: a table, by the name its source gives it, and the version of the table
 * at which the batch was committed to it.
 *
 * @param version none, if the batch is known to be in the table and at which version is not: a
 *   run that finds a batch written by a run before it reads the version from the log of the
 *   table, which keeps its commits for a time and no longer (`delta.logRetentionDuration`). A
 *   version that is not known is said so, and never made up
 */
final case class BatchOutput(table: RelativePath, version: Option[Long]) {
  require(version.forall(_ >= 0), s"a table has no version ${version.getOrElse(0L)}")
}

object BatchOutput {

  /** A batch at a version of a table that is known: the one that whoever wrote it was told. */
  def apply(table: RelativePath, version: Long): BatchOutput = BatchOutput(table, Some(version))
}

/**
 * What a commit that changes a table and not its rows changes, as the commit names it in what it
 * says of itself (discovery §17, P11.4).
 *
 * @param name as the commit says it
 */
sealed abstract class TableChange(val name: String) {
  override def toString: String = name
}

object TableChange {

  /**
   * The table made, with no row: by the first batch of it that has one, before that batch
   * writes anything else to the lake, so that the state of its sequence has a table to be said
   * to (ADR-0037 §4).
   */
  case object Made extends TableChange("made")

  /** Change data turned on, for a layer that follows the table by its versions. */
  case object ChangeData extends TableChange("change_data")

  /** Type widening turned on, for rows that widen a column of the table. */
  case object TypeWidening extends TableChange("type_widening")

  /**
   * The columns that the table keeps statistics of said, or more of them said, for the source
   * of a batch (ADR-0035): those whose least and greatest value each file written after it has
   * in the log of the table.
   */
  case object Statistics extends TableChange("statistics")

  /** Every row of the table written again, under the partitioning of a batch of it whole. */
  case object Partitioning extends TableChange("partitioning")

  /** The rows of a staging taken away, and its files deleted. */
  case object StagingEmptied extends TableChange("staging_emptied")

  /**
   * The files of a table, or of the partition of a source in it, written again as fewer, by a
   * compaction (ADR-0031 §1): a commit of a run of its own, and of no batch.
   */
  case object Compaction extends TableChange("compaction")

  /**
   * The files that a table has no longer, and those that no commit of it names, deleted by a
   * vacuum once they are older than the table keeps them (ADR-0034): two commits of a run of
   * its own, before it deletes and after, and of no batch.
   */
  case object Vacuum extends TableChange("vacuum")

  val All: Seq[TableChange] =
    Seq(
      Made,
      ChangeData,
      TypeWidening,
      Statistics,
      Partitioning,
      StagingEmptied,
      Compaction,
      Vacuum
    )

  def parse(name: String): Either[String, TableChange] =
    All.find(_.name == name).toRight(s"'$name' is no change of a table")
}

/**
 * A commit that changed the table of a batch for the batch, and not its rows: one of the commits
 * before the commit of its rows, made by the run that wrote the batch or by one of the batch
 * before it that died (discovery §17, P11.4).
 *
 * @param table the table, by the name its source gives it, as the outputs of the batch name it
 * @param version the version of the table that the commit made
 */
final case class BatchTableChange(table: RelativePath, version: Long, change: TableChange) {
  require(version >= 0, s"a table has no version $version")
}

/**
 * Who gave a batch up, when and why (ADR-0018): what an abandoned batch says of itself, next to
 * the plan that was never run.
 *
 * @param by the run that gave it up, under the lease of its source. None, if it was not a run's
 *   doing: an operator's, to reset a source or to reprocess it (P7)
 * @param reason why, for a person to read
 * @param detail what of the plan could not be run, as the engine wrote it: the control plane
 *   does not read it
 */
final case class BatchAbandonment(
    by: Option[RunId],
    at: Instant,
    reason: String,
    detail: Option[Json]
)

/**
 * A batch as the control plane has it.
 *
 * @param abandoned who gave it up and why, for a batch that is `ABANDONED`, and for no other
 * @param target where it was planned to write its data (`PlannedBatch.target`)
 * @param reprocessOf the batch whose files it reads again (`PlannedBatch.reprocessOf`)
 * @param inputs the versions of Bronze that it read, for a batch of Silver that is committed
 *   (discovery §6.4, ADR-0028 §2); none, for any other
 * @param sourceClock what the source said the time was before its keys were read, for a
 *   reconciliation that is committed (ADR-0028 §8); none, for any other, and for one whose
 *   commit a run found written, in a log that no longer says it
 * @param plannedAtVersion the version that its table had when its plan was written
 *   (`PlannedBatch.plannedAtVersion`)
 * @param tableChanges the commits that changed the table of the batch for it and not its rows,
 *   in the order of the log, for a batch that is committed and had any (discovery §17, P11.4);
 *   none, for any other, and for one committed before the control plane kept them (schema
 *   version 12)
 */
final case class BatchRecord(
    id: BatchId,
    source: SourceId,
    layer: Layer,
    kind: RunKind,
    plan: Json,
    target: Option[String],
    status: BatchStatus,
    plannedBy: RunId,
    plannedAt: Instant,
    committedBy: Option[RunId],
    committedAt: Option[Instant],
    outputs: Option[Vector[BatchOutput]],
    abandoned: Option[BatchAbandonment],
    reprocessOf: Option[BatchSeq] = None,
    inputs: Option[Json] = None,
    sourceClock: Option[Instant] = None,
    plannedAtVersion: Option[Long] = None,
    tableChanges: Option[Vector[BatchTableChange]] = None
)

/**
 * How far a source has been ingested in a layer.
 *
 * @param watermark where the next batch starts from, as the connector of the source wrote it.
 *   None for a source that has none, as one that is loaded in full
 * @param lastCommitted the last batch whose data is in the table and accounted for here
 * @param updatedBy the run that committed it
 */
final case class SourceState(
    source: SourceId,
    layer: Layer,
    watermark: Option[Json],
    lastCommitted: BatchSeq,
    updatedBy: RunId,
    updatedAt: Instant
)

/**
 * What the engine asks a table about the batches that were written to it (ADR-0005 §3).
 *
 * Delta keeps, in the log of each table, the last `txnVersion` that was committed to it under
 * each `txnAppId`. That is all the control plane needs to know of Delta to tell a batch whose
 * data is in its table from one whose data is not, and it is asked through this, so that the
 * decision is the same whatever reads the log.
 *
 * The table is asked, and not the process that wrote to it: a batch may have been written by a
 * run that died before it said so, and the answer is then the table's alone.
 */
trait TableTransactions {

  /**
   * The last `txnVersion` that `table` has committed under `app`: what recovery decides by
   * (step 2).
   *
   * @return none, if it has committed nothing under it, or is not there yet
   */
  def lastVersion(table: TableLocation, app: TxnAppId): Option[Long]

  /**
   * The version of `table` at which `batch` was committed to it: where its rows are, which is
   * what a batch records of what it wrote (step 7, `BatchOutput`). A run asks it for a batch
   * that it wrote itself, and for one that it found written by a run before it.
   *
   * @return none, if the batch is not in the table, or its commit is no longer in the log that
   *   the table keeps
   */
  def committedAt(table: TableLocation, batch: BatchId): Option[Long]
}

/**
 * What a run does with what the run before it left (ADR-0005 §3, step 2).
 *
 * A run that died left one of three things, and the batch says which. Nothing: there is no
 * planned batch, and the run plans one. A plan and no data: the plan is run again, exactly as
 * it was written down. A plan and its data: the data is not written again, and only what the
 * dead run did not get to say is said, that the state has moved.
 */
sealed trait Recovery

object Recovery {

  /** No batch is planned: the run before this one ended, or there was none. */
  case object NothingPlanned extends Recovery

  /**
   * The data of the batch is in its table. The state is committed for it (step 7), and nothing
   * is read or written again.
   */
  final case class RollForward(batch: PlannedBatch) extends Recovery

  /**
   * The data of the batch is not in its table, or not all of it. Its plan is run again as it
   * is (step 4): what of it had been written is skipped by Delta, which knows the batch.
   */
  final case class Replay(batch: PlannedBatch) extends Recovery

  /**
   * @param planned the planned batch of the sequence, if there is one
   * @param lastWritten the table that a batch writes last. A batch that writes several, as
   *   its quarantine and then its data, has written them all once this one has it
   * @param tables what reads the last `txnVersion` of a table. It is asked only if there is a
   *   planned batch
   */
  def of(
      planned: Option[PlannedBatch],
      lastWritten: TableLocation,
      tables: TableTransactions
  ): Recovery =
    planned match {
      case None => NothingPlanned
      case Some(batch) =>
        // At or beyond: Delta skips a write that is not beyond what it has (step 6).
        val written = tables.lastVersion(lastWritten, batch.id.app).exists(_ >= batch.id.seq.value)
        if (written) RollForward(batch) else Replay(batch)
    }
}
