package lakehouse.ingestion.engine.silver

import java.sql.Timestamp
import java.time.Instant

import lakehouse.ingestion.core.config.{EngineColumns, SourceId, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, RunId}
import lakehouse.ingestion.engine.delta.{BatchAppend, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.functions.{col, lit, when}
import org.apache.spark.sql.types.{StructType, TimestampType}
import org.apache.spark.sql.{Column, DataFrame}

/**
 * A batch that is to be written to Silver.
 *
 * @param run the attempt that writes it, which need not be the run that planned it
 * @param writtenAt when the run made the changes of the batch, by the clock of its instance:
 *   the moment that a row which the batch marks deleted is marked at
 */
final case class SilverBatch(run: RunId, source: SourceId, id: BatchId, writtenAt: Instant)

/**
 * Writes the changes of a batch to a table of Silver, once (ADR-0005 §3, step 5; ADR-0028 §4,
 * §9).
 *
 * '''A rebuild puts the changes in place of the rows that the table has of their source''',
 * under the transaction of the batch, in one commit (`BatchAppend.inPlaceOfItsSource`): what
 * the table has of the source after it is what the batch made of Bronze, and nothing of
 * before. It is a commit whatever the changes are, none among them, and it makes the table
 * that is not there, partitioned as its source says.
 *
 * '''A merge applies each change to the row that the table has of its key''', under the
 * transaction of the batch, in one commit (`BatchAppend.merged`, ADR-0028 §4). A change whose
 * key the table does not have is a row more. One that is after the row of its key takes its
 * place, whole: by the order of its source, where none is before any, and then by the version
 * of Bronze that brought it. One that is not changes nothing, so that what came late leaves
 * what is newer as it is, and a change is applied once. A change that says that its row is
 * deleted is the row, marked. It is a commit whatever the changes are, none among them, and
 * none that is applied (§6). It makes no table: the changes of a range are for a table that a
 * rebuild made, and one that is not there has lost the rows of every batch before.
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
      case Some(schema) => heldTo(schema, table, batch, rows)
    }
  }

  /**
   * @param changes as for `rebuild`: one change for each key of the source, and no two of one
   * @param keys the columns of the key of the source, as Silver names them: with the source,
   *   they say which row of the table a change is of
   * @return `BatchAppend.Merged`, for a batch that this write committed: with the rows that it
   *   added or changed, which are not the changes where one is not after the row of its key
   * @throws RunFailedException a permanent failure: as `rebuild`, and a table that is not
   *   there. A conflict: a table that others kept changing
   * @throws IllegalStateException for changes that widen a column of the table, which a range
   *   of Bronze that is read as change data never has (ADR-0028 §2)
   */
  def merge(
      table: TableLocation,
      batch: SilverBatch,
      changes: DataFrame,
      keys: Seq[String]
  ): BatchAppend.Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    val absent = (OfAChange ++ keys).filterNot(changes.columns.contains)
    require(
      absent.isEmpty,
      s"the changes of ${batch.id} say nothing of ${absent.mkString(", ")}"
    )
    lake.confine(table)
    val rows = withEngineColumns(changes, batch)
    writes.merged(
      table,
      BatchAppend.Written(batch.run, batch.source, batch.id),
      BatchAppend.Merge(keys, After)
    ) {
      case None => throw notThere(table, batch)
      case Some(schema) => heldTo(schema, table, batch, rows)
    }
  }

  /** The rows of an attempt, held to the table as it is, and what they change of it. */
  private def heldTo(
      schema: StructType,
      table: TableLocation,
      batch: SilverBatch,
      rows: DataFrame
  ): BatchAppend.Shaped =
    SilverTableChange.decide(schema, rows.schema) match {
      case Left(reasons) => throw refused(table, batch, reasons)
      case Right(shape) => BatchAppend.Shaped(shape.of(rows), shape.change)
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

  /**
   * Whether a change is after the row that the table has of its key (ADR-0028 §4): by the order
   * of the source, where one that has none is before any that has one, on either side, and
   * between two of one order, or of none, by the version of Bronze. It is strict: a change of
   * the order of its row is the change that the row has, and is not applied again.
   */
  private val After: Column = {
    def ofTheChange(name: String): Column = col(s"${BatchAppend.Merge.Given}.$name")
    def ofTheRow(name: String): Column = col(s"${BatchAppend.Merge.Table}.$name")
    val (order, version) = (EngineColumns.SourceOrder, EngineColumns.BronzeVersion)
    val later = ofTheChange(order).isNotNull &&
      (ofTheRow(order).isNull || ofTheChange(order) > ofTheRow(order))
    val sameOrder = ofTheChange(order) <=> ofTheRow(order)
    later || (sameOrder && ofTheChange(version) > ofTheRow(version))
  }

  private def withEngineColumns(changes: DataFrame, batch: SilverBatch): DataFrame =
    changes.select(
      col("*"),
      when(col(EngineColumns.IsDeleted), lit(Timestamp.from(batch.writtenAt)))
        .otherwise(lit(null).cast(TimestampType))
        .as(EngineColumns.DeletedAt),
      lit(batch.run.toString).as(EngineColumns.RunId),
      lit(batch.id.seq.value).as(EngineColumns.BatchSeq)
    )

  private def notThere(table: TableLocation, batch: SilverBatch): RunFailedException =
    RunFailedException.permanent(
      s"the table at ${table.uri} is not there, and ${batch.id} merges the changes of a range " +
        s"of the versions of Bronze into the rows that it has of ${batch.source}: the table " +
        "that Silver made of the source is gone, and with it the rows of every batch before " +
        "this one. Nothing was written, and the batch stays planned. No command resets what " +
        "Silver has of a source"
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
