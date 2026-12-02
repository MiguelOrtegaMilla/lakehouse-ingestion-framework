package lakehouse.ingestion.engine.silver

import java.sql.Timestamp
import java.time.Instant

import lakehouse.ingestion.core.config.{EngineColumns, SourceId, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, RunId}
import lakehouse.ingestion.engine.delta.{BatchAppend, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, lit, when}
import org.apache.spark.sql.types.TimestampType

/**
 * A batch that is to be written to Silver.
 *
 * @param run the attempt that writes it, which need not be the run that planned it
 * @param writtenAt when the run made the changes of the batch, by the clock of its instance:
 *   the moment that a row which the batch marks deleted is marked at
 */
final case class SilverBatch(run: RunId, source: SourceId, id: BatchId, writtenAt: Instant)

/**
 * Writes the changes of a batch to a table of Silver, once (ADR-0005 §3, step 5; ADR-0028 §9).
 *
 * '''A rebuild puts the changes in place of the rows that the table has of their source''',
 * under the transaction of the batch, in one commit (`BatchAppend.inPlaceOfItsSource`): what
 * the table has of the source after it is what the batch made of Bronze, and nothing of
 * before. It is a commit whatever the changes are, none among them, and it makes the table
 * that is not there, partitioned as its source says.
 *
 * '''Every row says the batch of Silver that wrote it''' (`_run_id`, `_batch_seq`), beside what
 * its change says: its source, the order of its last change, and whether it is deleted. A row
 * that is marked deleted has the moment that its batch marked it at (`_deleted_at`).
 *
 * '''The rows are held to the table as it is when each attempt starts''' (`SilverTableChange`,
 * ADR-0028 §12): a column that Bronze took is added, one that the rows do not have has nothing in
 * them, a narrower type is cast to that of the table and a wider one widens it. A column of
 * another type, which no widening gives, is refused, for good and with nothing written. What the
 * rows change of the table is recorded in their commit, and is the one change that the write
 * merges into its schema.
 *
 * @param lake where every table written to must be
 * @param tables what is asked of a table about its batches, before the write and after it
 * @param context the context of the run that every batch given here is written by
 * @param afterShape what a test does once the rows of an attempt are held to their table,
 *   before the write starts (`FaultHooks.afterShape`): nothing, outside tests
 */
final class SilverWriter(
    lake: Lake,
    tables: DeltaTableTransactions,
    context: CommitContext,
    afterShape: () => Unit = () => ()
) {
  import SilverWriter._

  private val writes = new BatchAppend(lake, tables, context, afterShape)

  /**
   * @param changes one change for each key of the source (`SilverChanges.changes`): the columns
   *   that Silver takes, and `_source_id`, `_source_order`, `_bronze_version` and `_is_deleted`.
   *   They are computed by the write, and again if the write is tried again
   * @param partitionBy the columns that the table is partitioned by, as Silver names them, if
   *   this write makes it
   * @throws RunFailedException a permanent failure: a table outside the lake, or one that
   *   forgets its transactions; a table that has a column of another type than the changes,
   *   which no widening gives, or that is partitioned another way; a batch that another writer
   *   of the same sequence got ahead of without writing it. A conflict: a table that others kept
   *   changing
   */
  def rebuild(
      table: TableLocation,
      batch: SilverBatch,
      changes: DataFrame,
      partitionBy: Seq[String]
  ): BatchAppend.Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    val absent = OfAChange.filterNot(changes.columns.contains)
    require(
      absent.isEmpty,
      s"the changes of ${batch.id} say nothing of ${absent.mkString(", ")}"
    )
    lake.confine(table)
    val rows = withEngineColumns(changes, batch)
    writes.inPlaceOfItsSource(
      table,
      BatchAppend.Written(batch.run, batch.source, batch.id),
      partitionBy
    ) {
      case None => BatchAppend.Shaped(rows)
      case Some(schema) =>
        SilverTableChange.decide(schema, rows.schema) match {
          case Left(reasons) => throw refused(table, batch, reasons)
          case Right(shape) => BatchAppend.Shaped(shape.of(rows), shape.change)
        }
    }
  }
}

object SilverWriter {

  /** The columns of the engine that a change says, which the write adds none of. */
  private val OfAChange: Seq[String] = Seq(
    EngineColumns.SourceId,
    EngineColumns.SourceOrder,
    EngineColumns.BronzeVersion,
    EngineColumns.IsDeleted
  )

  private def withEngineColumns(changes: DataFrame, batch: SilverBatch): DataFrame =
    changes.select(
      col("*"),
      when(col(EngineColumns.IsDeleted), lit(Timestamp.from(batch.writtenAt)))
        .otherwise(lit(null).cast(TimestampType))
        .as(EngineColumns.DeletedAt),
      lit(batch.run.toString).as(EngineColumns.RunId),
      lit(batch.id.seq.value).as(EngineColumns.BatchSeq)
    )

  private def refused(
      table: TableLocation,
      batch: SilverBatch,
      reasons: Vector[String]
  ): RunFailedException =
    RunFailedException.permanent(
      s"the table at ${table.uri} does not take the rows of ${batch.id}, and nothing was " +
        s"written: ${reasons.mkString("; ")}. The batch stays planned. The engine gives a column " +
        "of Silver no type that is no widening of the one it has. A column that Bronze took " +
        "under another type is left out where Silver takes the columns that are declared, and " +
        "that one is not (targets.silver.columns: declared)"
    )
}
