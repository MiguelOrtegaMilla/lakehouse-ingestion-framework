package lakehouse.ingestion.engine.bronze

import java.sql.Timestamp
import java.time.Instant
import java.util.Locale

import lakehouse.ingestion.core.config.{
  ColumnSpec,
  EngineColumns,
  SchemaPolicy,
  SourceId,
  TableLocation
}
import lakehouse.ingestion.core.control.{BatchId, RunId, TxnAppId}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  DeltaTableTransactions,
  KernelSequenceStates,
  Lake,
  TableWarnings
}
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.{Column => SparkColumn, DataFrame, Row, SparkSession}
import lakehouse.ingestion.engine.connector.ReadResult.Part
import org.apache.spark.sql.functions.{
  coalesce,
  col,
  forall,
  lit,
  map_filter,
  size,
  struct,
  to_json,
  transform,
  transform_values,
  when
}
import org.apache.spark.sql.types.{
  ArrayType,
  DataType,
  MapType,
  StringType,
  StructField,
  StructType
}
import org.slf4j.LoggerFactory

/**
 * A batch that is to be written to Bronze.
 *
 * @param run the attempt that writes it, which need not be the run that planned it
 * @param ingestedAt when the run read the rows of the batch, by the clock of its instance
 */
final case class BronzeBatch(run: RunId, source: SourceId, id: BatchId, ingestedAt: Instant)

/**
 * Writes the rows of a batch to a table of Bronze, once (ADR-0005 §3, step 5; ADR-0008).
 *
 * '''Every row says where it came from.''' The engine adds the run, the number of the batch,
 * when it was read and its source (`EngineColumns`) to what was read. The file of a row is the
 * read's to give, under its name, and is written as it comes.
 *
 * '''The rows are held to their table by the schema policy of their source''' (ADR-0025), at each
 * attempt of the write and against the table as it is then (`SchemaDecision`): renamed, cast to
 * the types of the table or to the wider types that the policy widens them to, with the columns
 * that the policy adds, and nothing in those that the read lacks. The values of the columns
 * that the policy rescues are in `_rescued_data`, which the policy alone fills. What they change
 * of the table is merged into its schema in the commit of the rows, and recorded there. Rows that
 * the policy refuses are a permanent failure that names each reason and the ways on, with nothing
 * written.
 *
 * '''The write is an append that Delta makes idempotent''', inside the context of the run
 * (`BatchWrite`).
 *
 * '''The table of a source that has a table of Silver keeps the data of its changes'''
 * (ADR-0028 §2), turned on by the write that makes the table, or before the rows of the next
 * batch for a table that is there and says nothing of it.
 *
 * '''A snapshot of a source with no rows is a commit of its transaction alone''' (ADR-0028 §8),
 * to a table that is there (`transactionAlone`).
 *
 * @param lake where every table written to must be
 * @param tables what is asked of a table about its batches, before the write and after it
 * @param context the context of the run that every batch given here is written by
 * @param afterShape what a test does once the rows of an attempt are shaped, before the write
 *   starts (`FaultHooks.afterShape`): nothing, outside tests
 * @param warnings where a write says what whoever started its run is to look at in its table
 */
final class BronzeWriter(
    lake: Lake,
    tables: DeltaTableTransactions,
    context: CommitContext,
    afterShape: () => Unit = () => (),
    held: BatchWrite.Held = BatchWrite.Held.Nothing,
    warnings: TableWarnings = TableWarnings.InTheLogAlone,
    statistics: Seq[String] = Nil,
    noStatistics: Seq[String] = Nil
) {
  import BronzeWriter._

  private val writes = new BatchWrite(lake, tables, context, afterShape, held, warnings)

  /**
   * @param rows what was read for the batch: the columns of the source, and those of the
   *   engine that a read gives (`_source_file`, `_rescued_data`) if it has them. It is computed
   *   by the write, and again if the write is tried again
   * @param policy the schema policy of the source, of the configuration of the run that writes
   *   the batch (ADR-0025 §9)
   * @param declared what the configuration of the source says of single columns (`columns`):
   *   one that holds personal data, or that Silver masks, is never rescued
   * @param parts what the rows were read from (`ReadResult.parts`); none, for rows that are one
   *   part, the read of the batch
   * @param changeData whether the table is to keep the data of its changes, which it is for a
   *   source that has a table of Silver: Silver reads Bronze by the versions of its commits
   *   (ADR-0028 §2). A table whose source has none pays nothing, and is left as it is
   * @throws RunFailedException a permanent failure: a table outside the lake, or one that
   *   forgets its transactions; rows that the policy of the source refuses, or that the table
   *   does not take as they are; a batch that another writer of the same sequence got ahead of
   *   without writing it. A conflict: a table that others kept changing
   */
  def write(
      table: TableLocation,
      batch: BronzeBatch,
      rows: DataFrame,
      policy: SchemaPolicy,
      declared: Map[String, ColumnSpec],
      parts: Vector[Part],
      changeData: Boolean = false
  ): BatchWrite.Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    lake.confine(table)
    writes.appendShaped(
      table,
      BatchWrite.Batch(batch.run, batch.source, batch.id),
      OfItsTable,
      changeData
    )(shaped(table, batch, rows, policy, declared, parts))
  }

  /**
   * Makes the table of a batch that has rows, where it is not there, before the batch writes
   * anything else to the lake (ADR-0037 §4; `BatchWrite.made`): with the columns that the
   * policy of the source gives its rows against no table, and none of the rows. The write of
   * the rows then finds a table, and shapes them against it, as it does against any other.
   *
   * Arguments as for `write`, which is given the same.
   *
   * Rows that the policy of the source refuses whatever their table make none, and nothing is
   * said of it here: the batch goes on as one whose table is there does, with its quarantine
   * first (ADR-0005 §3), and the write of its rows refuses them, with nothing written.
   *
   * @return whether this made the table: not so where it was there, where another writer made
   *   it first, or where the policy refuses the rows
   * @throws RunFailedException a permanent failure: a table outside the lake
   */
  def make(
      table: TableLocation,
      batch: BronzeBatch,
      rows: DataFrame,
      policy: SchemaPolicy,
      declared: Map[String, ColumnSpec],
      parts: Vector[Part],
      changeData: Boolean = false
  ): Boolean = {
    require(
      context.runId == batch.run.uuid,
      s"the table is made by run ${batch.run}, and the context is of ${context.runId}"
    )
    lake.confine(table)
    SchemaDecision.decide(readOf(batch, rows, parts), None, policy, declared).isRight &&
    writes.made(
      table,
      BatchWrite.Batch(batch.run, batch.source, batch.id),
      OfItsTable,
      changeData
    )(shaped(table, batch, rows, policy, declared, parts))
  }

  /** What a batch read, part by part, or whole where its connector says no parts. */
  private def readOf(batch: BronzeBatch, rows: DataFrame, parts: Vector[Part]): Vector[Part] =
    if (parts.nonEmpty) parts
    else
      Vector(
        Part.Whole(s"the read of ${batch.id}", StructType(ofTheSource(rows.schema.fields.toSeq)))
      )

  /** The rows of a batch as the policy of their source has them against a table, or refuses. */
  private def shaped(
      table: TableLocation,
      batch: BronzeBatch,
      rows: DataFrame,
      policy: SchemaPolicy,
      declared: Map[String, ColumnSpec],
      parts: Vector[Part]
  )(schema: Option[StructType]): BatchWrite.Shaped = {
    SchemaDecision.decide(readOf(batch, rows, parts), schema, policy, declared) match {
      case Left(refusal) =>
        throw refused(table, batch, refusal, schema.map(_ => tables.emptyOf(table)))
      case Right(adjustment) =>
        BatchWrite.Shaped(
          withEngineColumns(adjusted(rows, adjustment), batch),
          adjustment.change,
          statistics = statistics,
          noStatistics = noStatistics
        )
    }
  }

  /**
   * Leaves in a table of Bronze a batch that has no row for it: a commit of its transaction
   * alone, with no file, which is where the table says that the batch is committed (ADR-0037
   * §3): what recovers the state of the sequence from its table finds each batch there, and a
   * run that finds the batch planned rolls it forward.
   *
   * For a batch that read its source whole, it says besides that the source had no row when it
   * was read (ADR-0028 §8). The snapshots before it stay as they were, and the last snapshot of
   * the source in the table is this one, of no row: Silver marks as deleted the rows that it
   * does not have.
   *
   * It changes nothing of the table, whatever the source has: the rows of the write are none,
   * with the columns of the table as it is at each attempt, and a column that the source has
   * and the table does not is added by the next batch with rows, as its policy says. Nor is
   * change data turned on, nor type widening: a commit of no row needs neither, and the next
   * batch with rows turns on what it needs. Its commit names the version that it looked at, as
   * a commit of rows does (ADR-0026), and a table changed after it is looked at again.
   *
   * @param session what makes the rows of the write, which are none
   * @return none, for a table that is not there: no table is made of no row, since a table made
   *   so would have the columns of the engine alone, and the next batch could not be appended
   *   to it
   * @throws RunFailedException as `write`, but for rows that the policy refuses: there are none
   */
  def transactionAlone(
      table: TableLocation,
      batch: BronzeBatch,
      session: SparkSession
  ): Option[BatchWrite.Result] = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    lake.confine(table)
    Option.when(tables.shapeOf(table).nonEmpty) {
      val written = writes.appendShaped(
        table,
        BatchWrite.Batch(batch.run, batch.source, batch.id),
        Map.empty
      ) { schema =>
        val columns = schema.getOrElse {
          throw new IllegalStateException(
            s"the table at ${table.uri} was there when ${batch.id} looked at it, and is gone"
          )
        }
        BatchWrite.Shaped(session.createDataFrame(java.util.List.of[Row](), columns))
      }
      written match {
        case appended: BatchWrite.Written =>
          log.info(
            s"${batch.id} has no row for its table: its commit at version ${appended.version} " +
              s"of ${table.uri} has its transaction alone, which says that it is committed"
          )
        case _ => ()
      }
      written
    }
  }
}

object BronzeWriter {

  private val log = LoggerFactory.getLogger(classOf[BronzeWriter])

  /**
   * What a table of Bronze is made with, whichever write makes it: the feature of Delta that
   * keeps the state of the sequences that write it (ADR-0037 §4). A run makes the table before
   * its batch writes anything (`make`); a write of rows that finds no table, as that of a
   * writer that no run is behind, makes it the same.
   */
  private[engine] val OfItsTable: Map[String, String] =
    Map(KernelSequenceStates.FeatureProperty -> "supported")

  /**
   * The columns of the engine that a read gives. `_source_file` is written as it comes.
   * `_rescued_data` is given by a read of text, with nothing in it, so that its table has it from
   * its first batch (ADR-0008); what is in it is the policy's alone (ADR-0025 §2), and what the
   * read has in it is not written.
   */
  private val OfTheRead = Set(EngineColumns.SourceFile, EngineColumns.RescuedData)

  /**
   * How the values rescued are written, whatever the session says: each value as the JSON of
   * Spark has it, with a time to the microsecond and in UTC, and a value with nothing in it left
   * out. The JSON of Spark writes the numbers that are no number (`NaN`, `Infinity`) as texts,
   * which a strict reader of JSON takes. It is how the engine writes a row as text wherever it
   * does: a row of Bronze that Silver sets apart is kept so too.
   */
  private[engine] val RescuedAsJson: Map[String, String] = Map(
    "timeZone" -> "UTC",
    "timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timestampNTZFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSS",
    "dateFormat" -> "yyyy-MM-dd",
    "ignoreNullFields" -> "true",
    "writeNonAsciiCharacterAsCodePoint" -> "false",
    "pretty" -> "false"
  )

  /**
   * The columns of a read that are the source's: all but those of the engine that a read gives,
   * under their exact names. Under any other casing a name of the engine's is a column of the
   * source, which the policy refuses, as it refuses the other names of the engine's: Spark and
   * Delta resolve names without regard to case.
   */
  def ofTheSource(columns: Seq[StructField]): Seq[StructField] =
    columns.filterNot(field => OfTheRead(field.name))

  /**
   * The rows as the table is to take them, with the file of a row after them, and what was
   * rescued of it where the read gives `_rescued_data` or the policy rescues a column.
   */
  private def adjusted(rows: DataFrame, adjustment: SchemaDecision.Adjustment): DataFrame = {
    val ofTheRows = rows.schema.fields.map(f => keyOf(f.name) -> f.dataType).toMap
    val columns = adjustment.columns.map(column => valueOf(column, ofTheRows).as(column.name))
    val file =
      rows.columns.toSeq.filter(_ == EngineColumns.SourceFile).map(name => col(quoted(name)))
    val ofTheTable = adjustment.columns.map(c => keyOf(c.name)).toSet
    val rescued = Option.when(
      adjustment.rescued.nonEmpty || rows.columns.contains(EngineColumns.RescuedData)
    )(rescuedData(adjustment.rescued, ofTheTable, ofTheRows).as(EngineColumns.RescuedData))
    rows.select(columns ++ file ++ rescued: _*)
  }

  /**
   * The value of a column as the rows are written: from its names in the read, each given the
   * type of the column field by field (`shaped`), and the first that has a value.
   */
  private def valueOf(
      column: SchemaDecision.Column,
      ofTheRows: Map[String, DataType]
  ): SparkColumn = {
    def of(name: String): SparkColumn =
      ofTheRows.get(keyOf(name)).fold(col(quoted(name)).cast(column.dataType)) { read =>
        Shapes.byName(col(quoted(name)), read, column.dataType)
      }
    column.read match {
      case Vector() => lit(null).cast(column.dataType)
      case Vector(name) => of(name)
      case names => coalesce(names.map(of): _*)
    }
  }

  /**
   * What of a row the table does not take: an object of JSON whose fields are the columns
   * rescued, by their names in Bronze and in the order of the read, each with its value in the
   * type of the read (ADR-0025 §2). A column of the table with leaves that the table does not
   * have is there with those leaves alone, by their path (ADR-0027 §5). A row with nothing in
   * them has nothing in `_rescued_data`, and not an object with no field: a value there says that
   * something did not fit the table.
   *
   * @param ofTheTable the keys of the columns of the table, of which only leaves are rescued
   */
  private def rescuedData(
      rescued: Vector[SchemaDecision.Column],
      ofTheTable: Set[String],
      ofTheRows: Map[String, DataType]
  ): SparkColumn =
    if (rescued.isEmpty) lit(null).cast(StringType)
    else {
      val values = rescued.map { column =>
        val value =
          if (!ofTheTable(keyOf(column.name))) valueOf(column, ofTheRows)
          else
            column.read
              .map(name => leavesOf(col(quoted(name)), ofTheRows(keyOf(name)), column.dataType))
              .reduce((a, b) => coalesce(a, b))
        value.as(column.name)
      }
      val json = to_json(struct(values: _*), RescuedAsJson)
      when(json =!= lit("{}"), json)
    }

  /**
   * The leaves of a value that are rescued, by the type that has them and no other (ADR-0027 §5):
   * a struct with its fields of them, an array of the same length with each element by its
   * place, a map by key with the keys that have some. What has none of them is null, so that a
   * row with nothing rescued has nothing, and never an object or a list with nothing in it.
   */
  private def leavesOf(value: SparkColumn, read: DataType, rescued: DataType): SparkColumn =
    (read, rescued) match {
      case (r: StructType, t: StructType) =>
        val ofTheRead = r.fields.map(f => keyOf(f.name) -> f).toMap
        val fields = t.fields.toSeq.map { field =>
          val of = ofTheRead(keyOf(field.name))
          leavesOf(value.getField(of.name), of.dataType, field.dataType).as(field.name)
        }
        when(fields.map(_.isNull).reduce(_ && _), lit(null).cast(t)).otherwise(struct(fields: _*))
      case (ArrayType(re, _), ArrayType(te, _)) =>
        val elements = transform(value, leavesOf(_, re, te))
        when(forall(elements, _.isNull), lit(null).cast(rescued)).otherwise(elements)
      case (MapType(_, rv, _), MapType(_, tv, _)) =>
        val byKey =
          map_filter(transform_values(value, (_, v) => leavesOf(v, rv, tv)), (_, v) => v.isNotNull)
        when(size(byKey) === 0, lit(null).cast(rescued)).otherwise(byKey)
      case _ => value
    }

  private def keyOf(name: String): String = name.toLowerCase(Locale.ROOT)

  /**
   * A name as Spark is to take it: the name of a column, and never an expression. A dot would
   * be read as a field of a struct, and a grave accent as a quote, which is doubled here.
   */
  private def quoted(name: String): String = "`" + name.replace("`", "``") + "`"

  /**
   * @param empty for a table that is there: the sequences that keep their state in it, where
   *   it has no batch and no file of data of any sequence (`DeltaTableTransactions.emptyOf`)
   */
  private def refused(
      table: TableLocation,
      batch: BronzeBatch,
      refusal: SchemaDecision.Refusal,
      empty: Option[Option[Vector[TxnAppId]]]
  ): RunFailedException =
    RunFailedException.permanent(
      s"the table at ${table.uri} does not take the rows of ${batch.id} under the schema " +
        s"policy of ${batch.source}, and nothing was written: ${refusal.message}. The batch " +
        "stays planned, and is written once the policy of the source takes it (schema), a " +
        "rename gives a column another name (schema.renames), or, for a source of files, the " +
        "file is taken out of its landing zone, which gives the batch up" +
        empty.flatten.fold("")(emptyTable(table, _))
    )

  /**
   * What the refusal of a table that nothing was ever written to says besides (ADR-0037 §4):
   * that it is empty, and how it is taken out of the way. The engine made it for a batch that
   * was never committed, with the columns of a read that nobody kept, and does not make it
   * again by itself.
   *
   * @param sequences those that keep their state in the table: one of them may be on its way
   *   to its rows
   */
  private[bronze] def emptyTable(table: TableLocation, sequences: Vector[TxnAppId]): String = {
    val running =
      if (sequences.isEmpty) "No sequence keeps its state in it"
      else
        s"These sequences keep their state in it, and none of them may be running when it is " +
          s"taken away: ${sequences.map(_.value).mkString(", ")}"
    s". Or the table is taken away: it is empty, with no batch and no file of data of any " +
      "sequence, as a table that was made for a batch that was never committed is, and the " +
      "next run makes it again with the columns of its batch. Delete its directory, and reset " +
      s"its registry (lakehouse-ingestion maintain-table reset --table ${table.uri} " +
      s"--profile <file> --password <reference> --reason <text>). $running"
  }

  private def withEngineColumns(rows: DataFrame, batch: BronzeBatch): DataFrame =
    rows.select(
      col("*"),
      lit(batch.run.toString).as(EngineColumns.RunId),
      lit(batch.id.seq.value).as(EngineColumns.BatchSeq),
      lit(Timestamp.from(batch.ingestedAt)).as(EngineColumns.IngestedAt),
      lit(batch.source.value).as(EngineColumns.SourceId)
    )
}
