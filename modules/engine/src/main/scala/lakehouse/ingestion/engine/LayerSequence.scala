package lakehouse.ingestion.engine

import java.time.Instant

import io.circe.Json
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  RelativePath,
  Source,
  StatisticsColumns,
  TableLocation
}
import lakehouse.ingestion.core.control.{Layer, PlannedBatch, RunId, RunKind, SourceLayer}
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.connector.{BoundSource, ReadResult}
import lakehouse.ingestion.engine.delta.{BatchWrite, DeltaTableTransactions, Lake, TableWarnings}
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * What the sequences of a source in a layer bring to the engine that runs them (ADR-0028 §1):
 * what they read, and how they write. All else of a run is the protocol of ADR-0005 §3, which
 * is one for every layer and is held in one place (`IngestionService`): the lease, the plan
 * that is written down, recovery, the quarantine before the data, the commit of the state, the
 * retries, and how a run ends.
 *
 * The regular sequence of a source and that of each of its backfills are of one layer, and are
 * read and written the same way: what tells them apart is the run (`RunStart`), and not this.
 *
 * @param layer the layer, which names the sequences, their lease, their state and their
 *   quarantine
 * @param reads what plans a batch and reads it, and says what its commit records
 */
abstract class LayerSequence private[engine] (val layer: Layer, val reads: BoundSource) {

  /** The source that the sequences are of. */
  final def source: Source = reads.source

  /**
   * The table that a batch writes its rows to, relative to the lake: the one that says whether
   * a batch is written (`Recovery.of`).
   */
  final val table: RelativePath = SourceLayer.table(source, layer).getOrElse {
    throw new IllegalArgumentException(s"${source.id} has no table of $layer")
  }

  /**
   * Whether a change of the configuration is one that what the layer has of the source cannot
   * follow: a run is refused for these, and for no other (ADR-0007).
   */
  final def cannotFollow(change: ConfigVersion.BreakingChange): Boolean =
    SourceLayer.cannotFollow(change, layer)

  /** The field of the configuration of a source that names the table, as a message says it. */
  final def tableField: String = s"targets.${layer.name}.table"

  /** The layer, as a sentence names it. */
  final def named: String = layer.name.capitalize

  /**
   * The kind of the runs that plan the batches of what this reads: regular ones, but for what
   * plans a reconciliation of the deletes of its source (ADR-0028 §8). A run of another kind
   * finishes a batch that one of these left, and plans none of its own by it.
   */
  def kind: RunKind = RunKind.Regular

  /**
   * Whether a batch of a plan is written when it has no rows. In Silver every batch is a commit
   * of its table, which the cursor of its sequence moves by (ADR-0028 §6). In Bronze, a plan
   * that is its source whole when it is read (`BoundSource.wholeWhenRead`), a snapshot of a
   * table: that the source had no row then is what Silver marks the rows of the source by
   * (ADR-0028 §8). Any other batch of Bronze with no rows leaves its table as it is.
   */
  def writesNoRows(plan: Json): Boolean

  /**
   * Leaves a batch with no rows in the table, where `writesNoRows` says that it is written, once,
   * as `write` does.
   *
   * @return how the batch came to be in the table, as its commit says; none, where it leaves
   *   nothing there
   * @throws lakehouse.ingestion.engine.failure.RunFailedException what the write of the layer
   *   fails with
   */
  def writeNoRows(rows: LayerSequence.Rows): Option[BatchWrite.Result]

  /**
   * The point of a run that is just after the rows of a batch are in the table, and before the
   * control plane knows (`FaultHooks`).
   */
  def afterItsCommit: FaultPoint

  /** Why a record of a batch is set apart, as the refusal of a batch with too many says it. */
  def setApartAs: String

  /**
   * What the refusal of a configuration that the layer cannot follow says after the way on
   * that every layer has, the configuration of before: the other way on, or that there is none.
   */
  def otherWayOn: String

  /**
   * Leaves the rows of a batch in the table, once: under the number of the batch in its
   * sequence, which the table takes one time (ADR-0005 §3, step 5). It is the last table that
   * a batch writes.
   *
   * @return how the batch came to be in the table, as its commit says
   * @throws lakehouse.ingestion.engine.failure.RunFailedException what the write of the layer
   *   fails with
   */
  def write(rows: LayerSequence.Rows): BatchWrite.Result

  /**
   * Makes the table of the sequence where it is not there, for a batch that has rows, before
   * the batch writes anything else to the lake (ADR-0037 §4): the state of the sequence is said
   * to its table first, and needs one. Nothing, for a sequence whose table is made by the write
   * of its rows.
   *
   * @return whether the table was made here
   * @throws lakehouse.ingestion.engine.failure.RunFailedException what the write of the layer
   *   fails with before it writes a row
   */
  def makeItsTable(rows: LayerSequence.Rows): Boolean = false

  /**
   * What a batch read, of what its commits say that it wrote and set apart, and of what its plan
   * said, where the guard of its counts held them to it (ADR-0032 §5): for a batch that a run
   * commits with nothing read, as one that it rolls forward. None, where they do not say it.
   */
  def readOf(plan: Json, written: Option[Long], rejected: Option[Long]): Option[Long]

  /**
   * The rows that the read of a batch kept, and that its pass took the place of with a later
   * row of the same key: what was read and is neither given to the write nor set apart (ADR-0032
   * §6). None, for a sequence whose write is given every row that it keeps.
   */
  def supersededOf(plan: Json, read: ReadResult.Counted): Option[Long]

  /**
   * The rows that the write of a batch was given and did not apply, as its commit says them, and
   * how many of them came late: those whose key had a row after them, and not one that was them
   * already (ADR-0032 §6). Neither, for a sequence whose write writes every row that it is given.
   *
   * @param written the rows that the commit says that it wrote
   * @param rowsGiven the rows that the commit says that it was given, where it says it
   * @param late the rows that were counted before the commit as late, where they were, and are
   *   known to be of the table that it was made to
   */
  def notAppliedOf(
      plan: Json,
      written: Option[Long],
      rowsGiven: Option[Long],
      late: Option[Long]
  ): LayerSequence.NotApplied

  /**
   * What a sequence does once the rows of a batch are in its table, before the batch is
   * committed, and for a batch that a run before wrote and this one commits: nothing, but for a
   * sequence that keeps the rows of a batch in the lake while it is written, which lets them go
   * then, under the lease of its run. A batch that is left planned after it has its rows in its
   * table, and is committed with nothing read. What a read keeps apart from its source is not of
   * this: the read lets it go once the attempt is over (`ReadResult.Kept.letGo`).
   *
   * A sequence that deletes what it kept asks the run for its lease first (`Run.verify`), and
   * only where there is something to delete: a run that lost its lease deletes nothing, and its
   * batch is left planned for the run that has it. A sequence that keeps nothing asks nothing: a
   * run whose count ran out with its rows written goes on to the commit of its batch, which is
   * the control plane's to refuse (ADR-0006).
   *
   * @param batch the batch whose rows are in the table: its plan says how it kept them, where a
   *   sequence keeps them one way or another
   * @throws lakehouse.ingestion.engine.control.LeaseLostException for a run that lost its lease
   *   and has something to let go
   */
  def afterItsRows(by: LayerSequence.Run, batch: PlannedBatch): Unit = ()

  /**
   * What a sequence does before a batch of it is planned, where none is: nothing, but for a
   * sequence that keeps the rows of a batch somewhere, which lets go of what a batch that is no
   * longer planned left there, once the run is asked for its lease, as for `afterItsRows`.
   */
  def beforeItsPlan(by: LayerSequence.Run): Unit = ()

  /**
   * Where the sequence keeps the rows of a batch while it writes them, if that is a table of
   * the lake, relative to it: a table that it writes under the number of the batch, as it does
   * its own and the quarantine of its source. None, for a sequence that keeps them in no table.
   */
  def keepsItsRowsIn: Option[RelativePath] = None
}

object LayerSequence {

  /**
   * The rows of a batch, as the run that read them gives them to be written.
   *
   * @param to the table of the sequence, where the lake of the run has it
   * @param run the attempt that writes them, which need not be the run that planned the batch
   * @param batch the batch, with its plan
   * @param readAt when the run read them, by the clock of its instance
   * @param read what was read for the batch. Its rows are computed by the write, and again if
   *   the write is tried again
   * @param lake where every table that is written to must be
   * @param tables what is asked of a table about its batches, before a write and after it
   * @param commits the context of the run, in which every write of it is made
   * @param afterShape what a test does once the rows of an attempt of the write are shaped
   *   (`FaultHooks.afterShape`): nothing, outside tests
   * @param counted what the run counted of the rows (ADR-0032 §3), which the commit of the write
   *   is held to as its sequence says
   * @param given what a test does to the rows that the write is given, after they were counted
   *   (`FaultHooks.given`): nothing, outside tests
   * @param warnings where a write says what whoever started the run is to look at in its table
   */
  /**
   * The run that a sequence is run by, for what it does of its own beside its batches.
   *
   * @param run the run, as what it commits says it
   * @param commits the context of the run, in which it commits to a table
   * @param verify stops a run that has lost its lease (`LeasedRun.verify`): what a sequence asks
   *   before it deletes anything
   */
  final case class Run(
      run: RunId,
      spark: SparkSession,
      commits: CommitContext,
      verify: () => Unit
  )

  final case class Rows(
      to: TableLocation,
      run: RunId,
      batch: PlannedBatch,
      readAt: Instant,
      read: ReadResult,
      lake: Lake,
      tables: DeltaTableTransactions,
      commits: CommitContext,
      afterShape: () => Unit,
      counted: Counted,
      given: DataFrame => DataFrame,
      warnings: TableWarnings
  )

  /**
   * The rows that the write of a batch was given and did not apply (`notAppliedOf`).
   *
   * @param rows how many, as the commit says
   * @param late how many of them came late; none, where it is not known. Never more than `rows`,
   *   and never known where `rows` is not: the control plane refuses the end of a run that says
   *   more of them than there are (control V14)
   */
  final case class NotApplied private (rows: Option[Long], late: Option[Long])

  object NotApplied {

    /** Of a write that applies every row that it is given, or that says nothing of them. */
    val Unsaid: NotApplied = new NotApplied(None, None)

    /** Where every row was applied none came late, whether or not anybody counted them. */
    def of(rows: Option[Long], late: Option[Long]): NotApplied =
      new NotApplied(
        rows,
        rows.flatMap(all => if (all == 0) Some(0L) else late.filter(_ <= all))
      )
  }

  /** What a run counted of the rows of a batch that it gives to be written (ADR-0032 §3). */
  sealed trait Counted

  object Counted {

    /** As many rows, counted before they were given. */
    final case class Before(rows: Long) extends Counted

    /** As many as the write reads, counted as it reads them, and whole at its commit. */
    final case class AsWritten(rows: () => Long) extends Counted
  }

  /**
   * The sequences of a source in Bronze: read by the connector of the source, and appended to
   * its table of Bronze as the schema policy of the source has them (`BronzeWriter`).
   */
  def bronze(reads: BoundSource): LayerSequence = new Bronze(reads)

  final private class Bronze(reads: BoundSource) extends LayerSequence(Layer.Bronze, reads) {

    override def writesNoRows(plan: Json): Boolean = reads.wholeWhenRead(plan)

    // A whole snapshot with no rows is a commit of its transaction alone, to a table that is
    // there: no table is made of no row, and nothing of one is changed by none.
    override def writeNoRows(rows: Rows): Option[BatchWrite.Result] =
      Option
        .when(writesNoRows(rows.batch.plan)) {
          new BronzeWriter(
            rows.lake,
            rows.tables,
            rows.commits,
            rows.afterShape,
            held(rows),
            rows.warnings
          )
            .transactionAlone(
              rows.to,
              BronzeBatch(rows.run, source.id, rows.batch.id, rows.readAt),
              rows.read.rows.sparkSession
            )
        }
        .flatten

    override val afterItsCommit: FaultPoint = FaultPoint.AfterBronzeCommit

    // Each row that a batch read is in its table or in its quarantine, as the guard holds it.
    override def readOf(plan: Json, written: Option[Long], rejected: Option[Long]): Option[Long] =
      for (in <- written; apart <- rejected) yield in + apart

    // A row that Bronze reads is written, or set apart.
    override def supersededOf(plan: Json, read: ReadResult.Counted): Option[Long] = None

    override def notAppliedOf(
        plan: Json,
        written: Option[Long],
        rowsGiven: Option[Long],
        late: Option[Long]
    ): NotApplied =
      NotApplied.Unsaid

    /**
     * What the commit of the rows of a batch of Bronze says that it wrote is what the run read
     * of its source (ADR-0032 §3): counted before the write, of what the read keeps apart from
     * its source, or as the write reads them, of a source that is read as it is written.
     */
    private def held(rows: Rows): BatchWrite.Held =
      BatchWrite.Held(
        Some(rows.counted match {
          case Counted.Before(count) =>
            CommitContext.Expected.exactly(DeltaTableTransactions.RowsWritten, count)
          case Counted.AsWritten(count) =>
            CommitContext.Expected.askedAtCommit(DeltaTableTransactions.RowsWritten, count)
        }),
        rows.given
      )

    override val setApartAs: String =
      "as records that could " +
        "not be parsed or that are not as their source writes them"

    override val otherWayOn: String =
      ". To go on under the new one, an operator resets the " +
        "state of the source with reset-state and a reason, setting its watermark " +
        "(--watermark), forgetting it (--forget-watermark) or keeping it " +
        "(--keep-watermark); its configuration is then the one that later runs are " +
        "compared with"

    // A writer for each write: what a test does after the shape of its rows is of its batch.
    private def writer(rows: Rows): BronzeWriter =
      new BronzeWriter(
        rows.lake,
        rows.tables,
        rows.commits,
        rows.afterShape,
        held(rows),
        rows.warnings,
        // The columns that the table of the source keeps statistics of (ADR-0035), and those
        // that it keeps none of, whatever it said.
        StatisticsColumns.ofBronze(source),
        StatisticsColumns.notOfBronze(source)
      )

    override def write(rows: Rows): BatchWrite.Result =
      writer(rows).write(
        rows.to,
        BronzeBatch(rows.run, source.id, rows.batch.id, rows.readAt),
        rows.read.rows,
        source.schema,
        source.columns,
        rows.read.parts,
        // Silver reads Bronze by the versions of its commits (ADR-0028 §2).
        changeData = source.targets.silver.nonEmpty
      )

    // The table as the write of the rows would make it, and none of the rows.
    override def makeItsTable(rows: Rows): Boolean =
      writer(rows).make(
        rows.to,
        BronzeBatch(rows.run, source.id, rows.batch.id, rows.readAt),
        rows.read.rows,
        source.schema,
        source.columns,
        rows.read.parts,
        changeData = source.targets.silver.nonEmpty
      )
  }
}
