package lakehouse.ingestion.engine

import java.time.Instant

import lakehouse.ingestion.core.config.{ConfigVersion, RelativePath, Source, TableLocation}
import lakehouse.ingestion.core.control.{Layer, PlannedBatch, RunId, SourceLayer}
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.connector.{BoundSource, ReadResult}
import lakehouse.ingestion.engine.delta.{BatchAppend, DeltaTableTransactions, Lake}
import lakehouse.ingestion.logstore.CommitContext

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

  /**
   * Leaves the rows of a batch in the table, once: under the number of the batch in its
   * sequence, which the table takes one time (ADR-0005 §3, step 5). It is the last table that
   * a batch writes.
   *
   * @return how the batch came to be in the table, as its commit says
   * @throws lakehouse.ingestion.engine.failure.RunFailedException what the write of the layer
   *   fails with
   */
  def write(rows: LayerSequence.Rows): BatchAppend.Result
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
   */
  final case class Rows(
      to: TableLocation,
      run: RunId,
      batch: PlannedBatch,
      readAt: Instant,
      read: ReadResult,
      lake: Lake,
      tables: DeltaTableTransactions,
      commits: CommitContext,
      afterShape: () => Unit
  )

  /**
   * The sequences of a source in Bronze: read by the connector of the source, and appended to
   * its table of Bronze as the schema policy of the source has them (`BronzeWriter`).
   */
  def bronze(reads: BoundSource): LayerSequence = new Bronze(reads)

  final private class Bronze(reads: BoundSource) extends LayerSequence(Layer.Bronze, reads) {

    // A writer for each write: what a test does after the shape of its rows is of its batch.
    override def write(rows: Rows): BatchAppend.Result =
      new BronzeWriter(rows.lake, rows.tables, rows.commits, rows.afterShape)
        .write(
          rows.to,
          BronzeBatch(rows.run, source.id, rows.batch.id, rows.readAt),
          rows.read.rows,
          source.schema,
          source.columns,
          rows.read.parts
        )
  }
}
