package lakehouse.ingestion.engine.silver

import java.sql.Timestamp
import java.time.Instant

import scala.concurrent.duration.FiniteDuration

import lakehouse.ingestion.core.config.{EngineColumns, SourceId, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, RunId}
import lakehouse.ingestion.engine.connector.KeptRows
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  Lake,
  TableShape,
  TableWarnings
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.functions.{coalesce, col, count, lit, when}
import org.apache.spark.sql.types.{StructType, TimestampType}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.slf4j.LoggerFactory

/**
 * A batch that is to be written to Silver.
 *
 * @param run the attempt that writes it, which need not be the run that planned it
 * @param writtenAt when the run made the changes of the batch, by the clock of its instance:
 *   the moment that a row which the batch marks deleted is marked at
 * @param state the state of the sequence once the batch is committed, which the commit that
 *   holds its transaction says (ADR-0037 §1): the version of Bronze that the sequence has read
 *   to, and the fingerprint of the key of its masks
 */
final case class SilverBatch(
    run: RunId,
    source: SourceId,
    id: BatchId,
    writtenAt: Instant,
    state: CommitMetadata.State
) {

  /** The batch as a write to the table of its sequence is of it: with its state. */
  private[silver] def ofItsWrite: BatchWrite.Batch = BatchWrite.Batch(run, source, id, Some(state))
}

/**
 * Writes the changes of a batch to a table of Silver, once (ADR-0005 §3, step 5; ADR-0028 §4,
 * §9).
 *
 * '''A rebuild puts the changes in place of the rows that the table has of their source''',
 * under the transaction of the batch, in one commit: what the table has of the source after it
 * is what the batch made of Bronze, and nothing of before. It is a commit whatever the changes
 * are, none among them, and it makes the table that is not there, partitioned as its source
 * says. In a table that other sources of the configuration write as well, it overwrites the
 * rows of its source (`BatchWrite.inPlaceOfItsSource`), and a column of another type than the
 * table has, which no widening gives, or another partitioning, is refused: the way on is another
 * table for those sources. '''In a table that the configuration gives to its source alone, it
 * overwrites the whole table''' (`BatchWrite.inPlaceOfTheTable`, ADR-0028 §9): a column of
 * another type is written as the rows have it, with the schema of the rows, and another
 * partitioning is given to the table first; and it is refused where the table has a row of
 * another source, which it would take away.
 *
 * '''A merge applies each change to the row that the table has of its key''', under the
 * transaction of the batch, in one commit (`BatchWrite.merged`, ADR-0028 §4). A change whose
 * key the table does not have is a row more. One that is after the row of its key takes its
 * place, whole: by the order of its source, where none is before any, and then by the version
 * of Bronze that brought it. One that is not changes nothing, so that what came late leaves
 * what is newer as it is, and a change is applied once. '''Nor does one whose values are those
 * of its row''' (P12.0), so that an image that a `lookback` or a backfill reads again writes
 * nothing, and the row says the batch that last changed it: every column is compared but the
 * key, the source and those that say what its writer did, the version of Bronze, the moment of
 * a mark, the run and the batch (`SameRow`). A change that says that its row is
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
 * them, a narrower type is cast to that of the table and a wider one widens it; and the same of a
 * field within a struct, an array or a map, as Bronze holds one (ADR-0027). A column of another
 * type, which no widening gives, is refused, for good and with nothing written. What the rows
 * change of the table is recorded in their commit, and is the one change that the write merges
 * into its schema.
 *
 * @param lake where every table written to must be
 * @param tables what is asked of a table about its batches, before the write and after it
 * @param context the context of the run that every batch given here is written by
 * @param afterShape what a test does once the rows of an attempt are held to their table,
 *   before the write starts (`FaultHooks.afterShape`): nothing, outside tests
 * @param warnings where a write says what whoever started its run is to look at in its table
 */
final class SilverWriter(
    lake: Lake,
    tables: DeltaTableTransactions,
    context: CommitContext,
    afterShape: () => Unit = () => (),
    held: BatchWrite.Held = BatchWrite.Held.Nothing,
    warnings: TableWarnings = TableWarnings.InTheLogAlone,
    statistics: Seq[String] = Nil,
    noStatistics: Seq[String] = Nil
) {
  import SilverWriter._

  private val writes =
    new BatchWrite(lake, tables, context, afterShape, held, warnings, inParts = MadeAnew)

  /**
   * @param changes one change for each key of the source (`SilverChanges.changes`): the columns
   *   that Silver takes, and `_source_id`, `_source_order`, `_bronze_version` and `_is_deleted`.
   *   They are computed by the write, and again if the write is tried again
   * @param partitionBy the columns that the table is partitioned by, as Silver names them
   * @param others the other sources of the configuration that name the table, disabled ones
   *   among them; none, for a table that the configuration gives to the source of the batch
   *   alone, which the rebuild overwrites whole
   * @param marks the columns of the key of the source, as Silver names them, for a rebuild that
   *   keeps what a reconciliation marked (`keeping`); none, for one that keeps nothing of the
   *   rows that it takes the place of
   * @throws RunFailedException a permanent failure: a table outside the lake, or one that
   *   forgets its transactions; a table that other sources write and that has a column of
   *   another type than the changes, which no widening gives, or that is partitioned another
   *   way; a table that the source alone writes and that has a row of another source; a batch
   *   that another writer of the same sequence got ahead of without writing it. A conflict: a
   *   table that others kept changing
   */
  def rebuild(
      table: TableLocation,
      batch: SilverBatch,
      changes: DataFrame,
      partitionBy: Seq[String],
      others: Seq[SourceId],
      marks: Option[Seq[String]] = None
  ): BatchWrite.Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    val absent = (OfAChange ++ marks.toSeq.flatten).filterNot(changes.columns.contains)
    require(
      absent.isEmpty,
      s"the changes of ${batch.id} say nothing of ${absent.mkString(", ")}"
    )
    lake.confine(table)
    val rows = withEngineColumns(changes, batch)
    val written = batch.ofItsWrite
    val shape: Option[TableShape] => BatchWrite.Shaped = {
      // A table that is not there has no row that anything marked.
      case None =>
        BatchWrite.Shaped(rows, statistics = statistics, noStatistics = noStatistics)
      case Some(there) =>
        val kept = marks.fold(rows)(keeping(table, batch, rows, _))
        if (others.isEmpty) heldTo(there.schema, table, batch, kept, retypes = true)
        else if (!TableShape.samePartitioning(there.partitionColumns, partitionBy))
          throw refused(
            table,
            batch,
            Vector(
              s"the table is partitioned by ${TableShape.partitioning(there.partitionColumns)}, and the " +
                s"source says ${TableShape.partitioning(partitionBy)}"
            ),
            others
          )
        else heldTo(there.schema, table, batch, kept, shared = others)
    }
    // A table of Silver is made by a rebuild, and by nothing else: with the feature that the
    // saved state of its sequences needs (ADR-0037 §5), as a table of Bronze is.
    val made = KernelSequenceStates.OfItsTable
    if (others.isEmpty)
      writes.inPlaceOfTheTable(table, written, partitionBy, ofAnother(table, batch), made)(shape)
    else writes.inPlaceOfItsSource(table, written, partitionBy, made)(shape)
  }

  /**
   * '''The rows of a rebuild, with what a reconciliation marked kept''' (ADR-0028 §9): for a
   * rebuild from a cursor of a source whose deletes are found by its keys. Bronze does not have
   * what a reconciliation marked, so a rebuild of what Bronze has would bring every such row
   * back; and nobody asked for this rebuild, whose range could not be read.
   *
   * Every row that the table has of the source and that is marked was marked by a
   * reconciliation, and is a delete of the rebuild, with the order that its row has, by the
   * source and by Bronze. By the guard of §4 it marks the row that Bronze gives for its key,
   * which keeps then that order and the moment at which it was marked, where the image of
   * Bronze is not after it; an image that is, as one that the source wrote when the key came
   * back, is the row. A marked row has the values of the last image that Bronze has of it, and a
   * key that Bronze has no row of is of no row.
   *
   * The rows that are marked are read from the rows that the rebuild takes the place of, by
   * what it writes: when it is run, and by its transaction (`DeltaReplaceWhereContractSpec`).
   *
   * @param rows the rows of the rebuild, as it would write them with nothing kept
   * @param keys the columns of the key of the source, as Silver names them
   */
  private def keeping(
      table: TableLocation,
      batch: SilverBatch,
      rows: DataFrame,
      keys: Seq[String]
  ): DataFrame = {
    val ofTheKeys = keys.map(quoted)
    val (order, version) = (EngineColumns.SourceOrder, EngineColumns.BronzeVersion)
    val marked = rows.sparkSession.read
      .format("delta")
      .load(table.uri)
      .where(
        col(EngineColumns.SourceId) === lit(batch.source.value) && col(EngineColumns.IsDeleted)
      )
      .select(
        ofTheKeys.map(col) ++ Seq(
          col(order).as(Kept.Order),
          col(version).as(Kept.Version),
          col(EngineColumns.DeletedAt).as(Kept.At),
          lit(true).as(Kept.Marked)
        ): _*
      )
    // Whether the image of Bronze is after the mark, as a change is after a row (`After`).
    val later = rows(order).isNotNull &&
      (marked(Kept.Order).isNull || rows(order) > marked(Kept.Order))
    val after = later ||
      ((rows(order) <=> marked(Kept.Order)) && rows(version) > marked(Kept.Version))
    val kept = coalesce(marked(Kept.Marked) && !after, lit(false))
    val left = Map(
      order -> when(kept, marked(Kept.Order)).otherwise(rows(order)),
      version -> when(kept, marked(Kept.Version)).otherwise(rows(version)),
      EngineColumns.IsDeleted -> (kept || rows(EngineColumns.IsDeleted)),
      EngineColumns.DeletedAt ->
        when(kept, marked(Kept.At)).otherwise(rows(EngineColumns.DeletedAt))
    )
    rows
      .join(marked, ofTheKeys.map(key => rows(key) === marked(key)).reduce(_ && _), "left")
      .select(rows.columns.toSeq.map(name => left.getOrElse(name, rows(quoted(name))).as(name)): _*)
  }

  /**
   * How many rows the table has of the source of a batch that are marked: those that a rebuild
   * that keeps what a reconciliation marked reads, before it is written. None, for a table that
   * is not there.
   */
  def marked(table: TableLocation, batch: SilverBatch, session: SparkSession): Option[Long] =
    tables.shapeOf(table).map { _ =>
      session.read
        .format("delta")
        .load(table.uri)
        .where(
          col(EngineColumns.SourceId) === lit(batch.source.value) && col(EngineColumns.IsDeleted)
        )
        .count()
    }

  /**
   * '''The rows that the last snapshot of a full load does not have''' (ADR-0028 §8), where the
   * batch has one: the rows that the table has of the source, that are not marked, and whose key
   * is neither among the changes nor among the keys of the snapshot. They are given to the merge
   * with the changes, each marked with its values, as of the first snapshot after the last that
   * had its key, and are
   * read from the table by what the merge is given: the merge reads them, in its transaction and
   * from the partition of its source alone, and a write to that partition fails it
   * (`DeltaMergeContractSpec`). No clause of the merge is for the rows that it was not given.
   * They are counted before it by the same definition (`SilverWriter.marking`), and its commit is
   * held to them and to the changes, exactly (ADR-0032 §3).
   *
   * @param changes as for `rebuild`: one change for each key of the source, and no two of one
   * @param keys the columns of the key of the source, as Silver names them: with the source,
   *   they say which row of the table a change is of
   * @param missing the snapshots of a full load that the batch has
   * @param oldest the oldest of the changes, as the pass that made them said it
   *   (`SilverChanges.Oldest`): where given, each attempt of the merge counts before it the
   *   changes that are not after the row of their key, which came late (`lateAmong`), in a read
   *   of the table that the oldest of them bounds. The rows that the batch marks are none of
   *   them: each is of a snapshot after the batch that wrote its row
   * @return `BatchWrite.Merged`, for a batch that this write committed: with the rows that it
   *   added or changed, which are not the changes where one is not after the row of its key or
   *   has its values already (P12.0), the rows that it was given, those that it read from the
   *   table among them, and how many of the changes came late, where it counted them
   * @throws RunFailedException a permanent failure: as `rebuild`, and a table that is not
   *   there. A conflict: a table that others kept changing
   * @throws IllegalStateException for changes that widen a column of the table, which a range
   *   of Bronze that is read as change data never has (ADR-0028 §2)
   */
  def merge(
      table: TableLocation,
      batch: SilverBatch,
      changes: DataFrame,
      keys: Seq[String],
      missing: Option[SilverWriter.Missing] = None,
      oldest: Option[SilverChanges.Oldest] = None
  ): BatchWrite.Result = {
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
    // Changes that are the copy that the run keeps of its batch (`KeptRows`) are the same at each
    // read of them, and so is what this adds to them: Delta need not copy them again. Not with
    // the rows that a snapshot does not have, which are read of the table and of the keys of the
    // changes: Delta copies them once, where a merge that copied nothing would make them at each
    // of its two reads (`DeltaMergeContractSpec`).
    writes.merged(
      table,
      batch.ofItsWrite,
      BatchWrite.Merge(
        keys,
        After,
        fixed = missing.isEmpty && KeptRows.fixed(changes),
        unlessTheSame = Some(SameRow)
      )
    ) {
      case None => throw notThere(table, batch)
      case Some(shape) =>
        val held = heldTo(shape.schema, table, batch, rows)
        // Of the changes as the merge is given them, against the table as this attempt found it.
        val late = oldest.map(lateAmong(table, batch, keys, held.rows, shape.version, _))
        missing
          .fold(held) { snapshot =>
            held.copy(rows =
              held.rows.unionByName(marked(table, batch, keys, snapshot, held.rows), true)
            )
          }
          .copy(notAfter = late)
    }
  }

  /**
   * The rows that the table has of the source of a batch, that are not marked, and whose key is
   * neither among `changes` nor among those that the last snapshot has: each marked as the batch
   * marks a row, as of the first snapshot after the last that had its key, with its values and no
   * order of the source, which a full load has none of. A key that no snapshot of the batch has
   * is deleted as of the first of them. They are read when the merge reads what it is given, by
   * the definition by which they were counted before it (`SilverWriter.marking`).
   */
  private def marked(
      table: TableLocation,
      batch: SilverBatch,
      keys: Seq[String],
      missing: SilverWriter.Missing,
      changes: DataFrame
  ): DataFrame = {
    val there = SilverWriter.againstTheSnapshot(
      changes.sparkSession,
      table,
      batch.source,
      keys,
      missing.seen,
      Some(changes)
    )
    val marks = Map(
      EngineColumns.SourceOrder -> lit(null).cast(TimestampType),
      EngineColumns.BronzeVersion ->
        coalesce(col(quoted(SilverChanges.Seen.GoneAt)), lit(missing.first)),
      EngineColumns.IsDeleted -> lit(true),
      EngineColumns.DeletedAt -> lit(Timestamp.from(batch.writtenAt)),
      EngineColumns.RunId -> lit(batch.run.toString),
      EngineColumns.BatchSeq -> lit(batch.id.seq.value)
    )
    there
      .where(SilverWriter.Marked)
      .select(SilverWriter.ofTheTable(there).map { name =>
        marks.getOrElse(name, col(quoted(name))).as(name)
      }: _*)
  }

  /**
   * '''A reconciliation of the deletes of a source''' (ADR-0028 §8): the rows that the table has
   * of the source are held to the keys that the source has, by one merge.
   *
   *  - '''A row that is not marked, whose order of the source is before the clock of the source
   *    less `margin` or is none, and whose key is not among `keys`, is marked:''' with that
   *    moment as its order from then on, with when the batch is written as when it was marked,
   *    and with its values. A row with a later order is left: a transaction of the source that
   *    took its timestamp within the margin may not have been seen by the read of the keys
   *    (ADR-0020 §3).
   *  - '''A row that is marked, and whose key is among them, is back, with the order that it
   *    has,''' which is that of its mark: the image that the source wrote when the key came back
   *    is after it, and is applied when it reaches Silver.
   *
   * Neither is an image of Bronze, and the version of Bronze of a row stays as it is in both:
   * between two images of one order it is still Bronze that says which is the later.
   *
   * The rows are read from the table by what the merge is given, as those that a snapshot does
   * not have are (`merge`): the merge reads them in its transaction, from the partition of its
   * source alone, and a write to that partition fails it. A row given changes its row only
   * where it says of it the contrary of what the row says, and no row given is of a key that the
   * table does not have. A reconciliation that finds nothing is a commit of its transaction
   * alone (§6). The commit says what the source said the time was (`CommitMetadata`).
   *
   * @param keys the keys that the source has, as Silver has those of its rows
   *   (`SilverChanges.keysOf`), held apart from the source: they are gone over at each attempt
   *   of the write, and are the same at each
   * @param names the columns of the key of the source, as Silver names them
   * @param asOf what the source said the time was before the keys were read
   * @param margin how long a transaction of the source that has taken its timestamp may take to
   *   commit (`load.watermark.safety_margin`)
   * @return `BatchWrite.Merged`, for a batch that this write committed, with the rows that it
   *   marked or brought back
   * @throws RunFailedException a permanent failure: a table outside the lake, one that forgets
   *   its transactions, or one that is not there. A conflict: a table that others kept changing
   */
  def reconcile(
      table: TableLocation,
      batch: SilverBatch,
      keys: DataFrame,
      names: Seq[String],
      asOf: Instant,
      margin: FiniteDuration
  ): BatchWrite.Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    val absent = names.filterNot(keys.columns.contains)
    require(absent.isEmpty, s"the keys of ${batch.id} say nothing of ${absent.mkString(", ")}")
    lake.confine(table)
    val before = asOf.minusNanos(margin.toNanos)
    writes.merged(table, batch.ofItsWrite, BatchWrite.Merge(names, SaysTheContrary)) {
      case None =>
        throw RunFailedException.permanent(
          s"the table at ${table.uri} is not there, and ${batch.id} holds the rows that it has " +
            s"of ${batch.source} to the keys that the source has: the table that Silver made " +
            "of the source is gone, and with it the rows of every batch before this one. " +
            s"Nothing was written, and the batch stays planned. $WayOnWhereTheTableIsGone"
        )
      case Some(_) =>
        BatchWrite.Shaped(reconciled(table, batch, keys, names, before), sourceClock = Some(asOf))
    } match {
      case BatchWrite.Merged(version, conflicts, rows, _, _, _) =>
        BatchWrite.Reconciled(version, conflicts, rows)
      case other => other
    }
  }

  /**
   * What a reconciliation finds in the table as it is, before it is written: how many rows the
   * table has of the source as there, how many of them it marks, and how many of those that are
   * marked it brings back. The same rows as `reconcile` gives its merge, which no other writer
   * changes under the lease of the source.
   *
   * @return none, for a table that is not there
   */
  def reconciling(
      table: TableLocation,
      batch: SilverBatch,
      keys: DataFrame,
      names: Seq[String],
      asOf: Instant,
      margin: FiniteDuration
  ): Option[SilverWriter.Reconciling] =
    tables.shapeOf(table).map { _ =>
      val changes = reconciled(table, batch, keys, names, asOf.minusNanos(margin.toNanos))
        .groupBy(col(EngineColumns.IsDeleted))
        .count()
        .collect()
        .map(row => row.getBoolean(0) -> row.getLong(1))
        .toMap
      val there = keys.sparkSession.read
        .format("delta")
        .load(table.uri)
        .where(
          col(EngineColumns.SourceId) === lit(batch.source.value) && !col(EngineColumns.IsDeleted)
        )
        .count()
      SilverWriter.Reconciling(there, changes.getOrElse(true, 0L), changes.getOrElse(false, 0L))
    }

  /**
   * The rows that a reconciliation changes, each as it leaves it: those that it marks, and those
   * that it brings back. They are read when the merge reads what it is given.
   *
   * @param before the moment that a mark has as its order, and that a row is marked only where
   *   its own order is before
   */
  private def reconciled(
      table: TableLocation,
      batch: SilverBatch,
      keys: DataFrame,
      names: Seq[String],
      before: Instant
  ): DataFrame = {
    val ofTheKeys = names.map(quoted)
    val has = keys.select(ofTheKeys.map(col): _*)
    val ofTheSource = keys.sparkSession.read
      .format("delta")
      .load(table.uri)
      .where(col(EngineColumns.SourceId) === lit(batch.source.value))
    def ofOneKey(rows: DataFrame): Column =
      ofTheKeys.map(key => rows(key) === has(key)).reduce(_ && _)
    def left(rows: DataFrame, values: Map[String, Column]): DataFrame =
      rows.select(ofTheSource.columns.toSeq.map { name =>
        values.getOrElse(name, rows(quoted(name))).as(name)
      }: _*)

    val moment = lit(Timestamp.from(before))
    val order = col(EngineColumns.SourceOrder)
    val ofTheBatch = Map(
      EngineColumns.RunId -> lit(batch.run.toString),
      EngineColumns.BatchSeq -> lit(batch.id.seq.value)
    )
    val there =
      ofTheSource.where(!col(EngineColumns.IsDeleted) && (order.isNull || order < moment))
    val gone = left(
      there.join(has, ofOneKey(there), "left_anti"),
      ofTheBatch ++ Map(
        EngineColumns.SourceOrder -> moment,
        EngineColumns.IsDeleted -> lit(true),
        EngineColumns.DeletedAt -> lit(Timestamp.from(batch.writtenAt))
      )
    )
    val marked = ofTheSource.where(col(EngineColumns.IsDeleted))
    val back = left(
      marked.join(has, ofOneKey(marked), "left_semi"),
      ofTheBatch ++ Map(
        EngineColumns.IsDeleted -> lit(false),
        EngineColumns.DeletedAt -> lit(null).cast(TimestampType)
      )
    )
    gone.unionByName(back)
  }

  /**
   * The rows of an attempt, held to the table as it is, and what they change of it.
   *
   * @param retypes whether a column of another type is written as the rows have it: in the
   *   rebuild of a table that the source alone writes
   * @param shared the other sources that write the table, in a rebuild of a table that they
   *   share, for the way on of a refusal
   */
  private def heldTo(
      schema: StructType,
      table: TableLocation,
      batch: SilverBatch,
      rows: DataFrame,
      retypes: Boolean = false,
      shared: Seq[SourceId] = Nil
  ): BatchWrite.Shaped =
    SilverTableChange.decide(schema, rows.schema, retypes) match {
      case Left(reasons) => throw refused(table, batch, reasons, shared)
      case Right(shape) =>
        BatchWrite.Shaped(
          shape.of(rows),
          shape.change,
          statistics = statistics,
          noStatistics = noStatistics
        )
    }
}

object SilverWriter {

  /**
   * The way on for a batch that changes more of its table than its commit can say (ADR-0037
   * §3). A batch of Silver takes at once what its range of Bronze brings, and nothing gives it
   * less of it; a rebuild into the table that is there changes as much; and a column of the
   * table that the rows of the source lack, as those of another source of the table, is said
   * by every batch. A table that a rebuild makes says no change, as its rows are what it is:
   * so the source is given another, of its own, where every column is one of its rows.
   */
  private[silver] val MadeAnew: String =
    "A batch of Silver says at once every column that its range of Bronze adds or widens, " +
      "and every column of its table that its rows lack, as those of another source of the " +
      "table are, and a table says no change as it is made: the way on is a table of Silver " +
      "made anew, of this source alone. Give up the batch (abandon-batch --layer silver, " +
      "with its number), name a table of its own in targets.silver.table, reset the state of " +
      "the source in Silver (reset-state --layer silver) and run it again: its rows are made " +
      "from Bronze into the new table, and the old one is left as it was, with the rows that " +
      "it had of the source"

  private val log = LoggerFactory.getLogger(classOf[SilverWriter])

  /**
   * The snapshots of a full load that a batch has, as a merge marks by them the rows whose keys
   * the last does not have (ADR-0028 §8).
   *
   * @param seen the keys that their rows have, as Silver has them, with what the last says of
   *   each (`SilverChanges.seenOf`)
   * @param first the version of the first of them: as of which a key that none has is deleted
   */
  final case class Missing(seen: DataFrame, first: Long)

  /**
   * What the rows that a table has of a source as there are to a batch with snapshots of a full
   * load (`marking`).
   *
   * @param there how many rows the table has of the source that are not marked
   * @param gone how many of them the last snapshot does not have
   * @param marked how many of those the merge of a range marks: those whose key is not among its
   *   changes either
   */
  final case class Marking(there: Long, gone: Long, marked: Long)

  /** Whether the key of a row is among the changes of a batch (`againstTheSnapshot`). */
  private val Changed = "__changed"

  /** What a merge marks, of the rows of `againstTheSnapshot`. */
  private val Marked: Column =
    !col(quoted(SilverChanges.Seen.InTheLast)) && !col(quoted(Changed))

  /** The columns of the table, of the rows of `againstTheSnapshot`. */
  private def ofTheTable(rows: DataFrame): Seq[String] =
    rows.columns.toSeq.filterNot(
      Set(SilverChanges.Seen.InTheLast, SilverChanges.Seen.GoneAt, Changed)
    )

  /**
   * '''What a batch with snapshots of a full load finds of the rows that a table has of its
   * source as there''', before it is written, in one read of the table, of the columns of the key
   * alone. What a range marks is counted by the definition by which its merge reads them
   * (`merge`): its commit is held to its changes and to them, exactly (ADR-0032 §3), and a row
   * lost of either is refused, where a count of the changes alone, taken as the least, would let
   * it by.
   *
   * @param seen the keys of the snapshots, with what the last says of each (`Missing.seen`)
   * @param changes the changes of a range, whose keys are not marked; none, for a rebuild, which
   *   marks by the snapshots alone, and of which `marked` is the rows that are `gone`
   */
  def marking(
      spark: SparkSession,
      table: TableLocation,
      source: SourceId,
      keys: Seq[String],
      seen: DataFrame,
      changes: Option[DataFrame]
  ): Marking = {
    val counted = againstTheSnapshot(spark, table, source, keys, seen, changes)
      .agg(
        count(lit(1)).as("there"),
        count(when(!col(quoted(SilverChanges.Seen.InTheLast)), lit(1))).as("gone"),
        count(when(Marked, lit(1))).as("marked")
      )
      .head()
    Marking(
      counted.getAs[Long]("there"),
      counted.getAs[Long]("gone"),
      counted.getAs[Long]("marked")
    )
  }

  /**
   * The rows that `table` has of `source` and that are not marked, each with what the last
   * snapshot of a full load says of its key (`SilverChanges.Seen`: whether it has it, and as of
   * which version it is gone where it does not), and with whether its key is among `changes`.
   * Those whose key is in neither are what the merge of a range marks (`merge`), and what is
   * counted of them before it (`marking`): one definition for both.
   */
  private def againstTheSnapshot(
      spark: SparkSession,
      table: TableLocation,
      source: SourceId,
      keys: Seq[String],
      seen: DataFrame,
      changes: Option[DataFrame]
  ): DataFrame = {
    val ofTheKeys = keys.map(quoted)
    val there = spark.read
      .format("delta")
      .load(table.uri)
      .where(col(EngineColumns.SourceId) === lit(source.value) && !col(EngineColumns.IsDeleted))
    val withSeen = there
      .join(seen, ofTheKeys.map(key => there(key) === seen(key)).reduce(_ && _), "left")
      .select(
        there.columns.toSeq.map(name => there(quoted(name))) ++ Seq(
          coalesce(seen(quoted(SilverChanges.Seen.InTheLast)), lit(false))
            .as(SilverChanges.Seen.InTheLast),
          seen(quoted(SilverChanges.Seen.GoneAt)).as(SilverChanges.Seen.GoneAt)
        ): _*
      )
    changes.fold(withSeen.withColumn(Changed, lit(false))) { rows =>
      val changed = rows.select(ofTheKeys.map(col) :+ lit(true).as(Changed): _*)
      withSeen
        .join(changed, ofTheKeys.map(key => withSeen(key) === changed(key)).reduce(_ && _), "left")
        .select(
          withSeen.columns.toSeq.map(name => withSeen(quoted(name))) :+
            coalesce(changed(quoted(Changed)), lit(false)).as(Changed): _*
        )
    }
  }

  /** The columns of a row that is marked, as a rebuild that keeps its mark reads them. */
  private object Kept {
    val Order = "__kept_order"
    val Version = "__kept_version"
    val At = "__kept_at"
    val Marked = "__kept"
  }

  /**
   * What a reconciliation finds in a table before it writes to it.
   *
   * @param there the rows that the table has of the source that are not marked
   * @param marked how many of them it marks
   * @param back how many rows that are marked it brings back
   */
  final case class Reconciling(there: Long, marked: Long, back: Long)

  private def quoted(name: String): String = s"`${name.replace("`", "``")}`"

  /** The columns of the engine that a change says, which the write adds none of. */
  private val OfAChange: Seq[String] = Seq(
    EngineColumns.SourceId,
    EngineColumns.SourceOrder,
    EngineColumns.BronzeVersion,
    EngineColumns.IsDeleted
  )

  /**
   * What a change is compared with the row of its key by, where it is after it (P12.0): every
   * column but those that say what the writer of the row did. The order of the source is
   * compared: a change of a later order with the same values is the row from then on, so that an
   * image of an order between the two, which comes late, is not after it. So is the mark of a
   * row: a change that marks it, or brings it back, is another. The moment of a mark is not: an
   * image read again of a row that is marked leaves the mark with the moment that it was made.
   */
  private val SameRow = BatchWrite.Merge.Same(
    Set(
      EngineColumns.BronzeVersion,
      EngineColumns.DeletedAt,
      EngineColumns.RunId,
      EngineColumns.BatchSeq
    )
  )

  /**
   * Whether a change is after the row that the table has of its key (ADR-0028 §4): by the order
   * of the source, where one that has none is before any that has one, on either side, and
   * between two of one order, or of none, by the version of Bronze. It is strict: a change of
   * the order of its row is the change that the row has, and is not applied again.
   */
  private val After: Column = {
    def ofTheChange(name: String): Column = col(s"${BatchWrite.Merge.Given}.$name")
    def ofTheRow(name: String): Column = col(s"${BatchWrite.Merge.Table}.$name")
    val (order, version) = (EngineColumns.SourceOrder, EngineColumns.BronzeVersion)
    val later = ofTheChange(order).isNotNull &&
      (ofTheRow(order).isNull || ofTheChange(order) > ofTheRow(order))
    val sameOrder = ofTheChange(order) <=> ofTheRow(order)
    later || (sameOrder && ofTheChange(version) > ofTheRow(version))
  }

  /**
   * How many of the changes of a batch are not after the row that the table has of their key
   * (`After`), at a version of the table: those that came late, which the merge is given and
   * does not apply (ADR-0028 §4). With them, the changes that the merge did not apply are told
   * apart: the others have the values of their row already (P12.0).
   *
   * '''One read of the table, before the merge:''' of the rows of the source that a change may
   * not be after, those that are marked among them, by their key, their order and their version
   * of Bronze alone.
   *
   * '''The oldest of the changes bounds it''' (`notBefore`), as literals. Delta leaves out the
   * files none of whose rows could be such, by what it keeps of the values of each file
   * (`DeltaDataSkippingContractSpec`), and nothing here reads what it keeps: Delta alone knows
   * how it wrote them. It is asked first which files are left. Where none is, no change came
   * late, and nothing is read: the batch of a source whose changes are all newer than its rows,
   * as most are.
   *
   * '''A change came late by the definition by which the merge leaves it out:''' the row of its
   * key as the merge finds it (`BatchWrite.Merge.sameKey`), and not after it by `After`. What
   * is not known to be after is not, as for the clause of a merge.
   *
   * @param changes the changes as the merge is given them, with the names that the table has
   * @param version the version of the table that the attempt shaped its rows against, which
   *   its commit names as its base: the count is of the table as it was then
   */
  private def lateAmong(
      table: TableLocation,
      batch: SilverBatch,
      keys: Seq[String],
      changes: DataFrame,
      version: Long,
      oldest: SilverChanges.Oldest
  ): BatchWrite.NotAfter = {
    val read = keys ++ Seq(
      EngineColumns.SourceId,
      EngineColumns.SourceOrder,
      EngineColumns.BronzeVersion
    )
    val there = changes.sparkSession.read
      .format("delta")
      .option("versionAsOf", version)
      .load(table.uri)
      .where(col(EngineColumns.SourceId) === lit(batch.source.value) && notBefore(oldest))
      .select(read.map(name => col(quoted(name))): _*)
    val files = there.inputFiles.length
    val late =
      if (files == 0) 0L
      else
        changes
          .as(BatchWrite.Merge.Given)
          .join(
            there.as(BatchWrite.Merge.Table),
            BatchWrite.Merge.sameKey(batch.source, keys) && !coalesce(After, lit(false)),
            "left_semi"
          )
          .count()
    log.info(
      s"$late of the changes of ${batch.id} are not after the row that ${table.uri} has of " +
        s"their key at its version $version, and came late. " +
        (if (files == 0)
           "No file of the table could hold a row that one of them is not after, by what " +
             "Delta keeps of the values of each file, and none was read"
         else s"$files files of the table were read for it") +
        s": those that may hold a row of the source ${bounding(oldest)}"
    )
    BatchWrite.NotAfter(late, files, version)
  }

  /**
   * The rows of the table that a change of a batch may not be after (`After`), by the oldest of
   * its changes:
   *
   *  - a change with an order is not after a row of that order or of a later one, so no row of
   *    an order before the least of the changes is such;
   *  - a change with no order is not after any row that has one, nor after a row with none of
   *    its version of Bronze or of a later one.
   *
   * A batch with no change is after every row.
   */
  private def notBefore(oldest: SilverChanges.Oldest): Column = {
    val (order, version) = (col(EngineColumns.SourceOrder), col(EngineColumns.BronzeVersion))
    val ordered = oldest.order.map(least => order >= lit(Timestamp.from(least)))
    val unordered = oldest.versionWithNoOrder.map(least => order.isNotNull || version >= lit(least))
    (ordered.toSeq ++ unordered).reduceOption(_ || _).getOrElse(lit(false))
  }

  /** What `notBefore` bounds a read by, as a line says it: with no value of the source. */
  private def bounding(oldest: SilverChanges.Oldest): String =
    (oldest.order, oldest.versionWithNoOrder) match {
      case (Some(_), None) => "with an order that is not before the least of the changes"
      case (_, Some(_)) =>
        "with an order, or with a version of Bronze that is not before the least of the " +
          "changes that have no order"
      case (None, None) => "that a change is not after, and the batch has no change"
    }

  /**
   * Whether a row that a reconciliation gives says of the row of its key the contrary of what
   * the row says (ADR-0028 §8): marked, of one that is not, or back, of one that is marked. It
   * is no change of the source, and is not held to the order of one (`After`): a row that is
   * back keeps the order of its mark, which is no later than its own.
   */
  private val SaysTheContrary: Column =
    col(s"${BatchWrite.Merge.Given}.${EngineColumns.IsDeleted}") =!=
      col(s"${BatchWrite.Merge.Table}.${EngineColumns.IsDeleted}")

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
        s"this one. Nothing was written, and the batch stays planned. $WayOnWhereTheTableIsGone"
    )

  /**
   * What an operator does where the table that a batch of a sequence is planned for is gone:
   * no run makes the rows of the batches before it again, but a rebuild with no cursor.
   */
  private val WayOnWhereTheTableIsGone =
    "The way on is to give it up (abandon-batch --layer silver) and to reset the state of the " +
      "source in Silver (reset-state --layer silver): the next run makes the table again from " +
      "all that Bronze has of the source"

  /**
   * @param shared the other sources that write the table, where the refusal is of the rebuild of
   *   a table that they share: none, for a merge
   */
  private def refused(
      table: TableLocation,
      batch: SilverBatch,
      reasons: Vector[String],
      shared: Seq[SourceId]
  ): RunFailedException =
    RunFailedException.permanent(
      s"the table at ${table.uri} does not take the rows of ${batch.id}, and nothing was " +
        s"written: ${reasons.mkString("; ")}. The batch stays planned. " +
        (if (shared.isEmpty)
           "The engine gives a column of Silver no type that is no widening of the one it has. " +
             "A column that Bronze took under another type is left out where Silver takes the " +
             "columns that are declared, and that one is not (targets.silver.columns: declared)"
         else
           s"The table is written by ${shared.map(_.value).sorted.mkString(", ")} as well " +
             "(targets.silver.table, disabled sources among them), and the rebuild of one source " +
             "gives it no other type of a column, which no widening gives, and no other " +
             "partitioning: only the rebuild of a table that one source writes overwrites the " +
             "table whole. The way on is the type or the partitioning that the configuration " +
             "had, or another table of Silver for these sources (targets.silver.table). A " +
             "column that Bronze took under another type is left out where Silver takes the " +
             "columns that are declared, and that one is not (targets.silver.columns: declared)")
    )

  /**
   * What the rebuild of a table that the configuration gives to its source alone is refused
   * with, where the table has a row of another source: it would take that row away.
   */
  private def ofAnother(table: TableLocation, batch: SilverBatch): String =
    s"the table at ${table.uri} has a row of another source than ${batch.source}, and " +
      s"${batch.id}, the rebuild of a table that no other source of the configuration names " +
      "(targets.silver.table, disabled sources among them), overwrites the whole table: it " +
      "would take that row away. Nothing was written, and the batch stays planned. The rows " +
      "of a source that the configuration no longer has, or whose table of Silver is now " +
      "another, are left in the table by no rebuild of another source. The way on is to name " +
      "the table again in the configuration of the source whose rows it has, disabled where it " +
      "is not to run: the rebuild then overwrites the rows of its own source alone"

}
