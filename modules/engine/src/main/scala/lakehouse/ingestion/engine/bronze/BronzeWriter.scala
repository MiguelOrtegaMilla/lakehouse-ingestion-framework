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
import lakehouse.ingestion.core.control.{BatchId, RunId}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.delta.{BatchAppend, DeltaTableTransactions, Lake}
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.{Column => SparkColumn, DataFrame}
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
 * (`BatchAppend`).
 *
 * @param lake where every table written to must be
 * @param tables what is asked of a table about its batches, before the write and after it
 * @param context the context of the run that every batch given here is written by
 * @param afterShape what a test does once the rows of an attempt are shaped, before the write
 *   starts (`FaultHooks.afterShape`): nothing, outside tests
 */
final class BronzeWriter(
    lake: Lake,
    tables: DeltaTableTransactions,
    context: CommitContext,
    afterShape: () => Unit = () => ()
) {
  import BronzeWriter._

  private val appends = new BatchAppend(lake, tables, context, afterShape)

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
      parts: Vector[Part]
  ): BatchAppend.Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    lake.confine(table)
    val read =
      if (parts.nonEmpty) parts
      else
        Vector(
          Part.Whole(s"the read of ${batch.id}", StructType(ofTheSource(rows.schema.fields.toSeq)))
        )
    appends.appendShaped(table, BatchAppend.Written(batch.run, batch.source, batch.id), Map.empty) {
      schema =>
        SchemaDecision.decide(read, schema, policy, declared) match {
          case Left(refusal) => throw refused(table, batch, refusal)
          case Right(adjustment) =>
            BatchAppend.Shaped(
              withEngineColumns(adjusted(rows, adjustment), batch),
              adjustment.change
            )
        }
    }
  }
}

object BronzeWriter {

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
   * which a strict reader of JSON takes.
   */
  private val RescuedAsJson: Map[String, String] = Map(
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
        shaped(col(quoted(name)), read, column.dataType)
      }
    column.read match {
      case Vector() => lit(null).cast(column.dataType)
      case Vector(name) => of(name)
      case names => coalesce(names.map(of): _*)
    }
  }

  /**
   * A value of the read, given a type of the table by the names of its fields (ADR-0027 §3): a
   * struct made again with the fields of the type, in its order, each from the field of its name
   * in the read, or with nothing in it; an array element by element; a map value by value, its
   * keys cast. Never a cast from a struct of other fields or of the same fields in another order:
   * Spark casts a struct by the place of its fields, and would give each value to another field
   * (`SparkNestedTypesContractSpec`). A null stays null. A value that a cast gives the type with
   * each value in its field is cast, and nothing else (`SchemaDecision.castsByPlace`).
   */
  private def shaped(value: SparkColumn, read: DataType, to: DataType): SparkColumn =
    if (SchemaDecision.castsByPlace(read, to)) value.cast(to)
    else
      (read, to) match {
        case (r: StructType, t: StructType) =>
          val ofTheRead = r.fields.map(f => keyOf(f.name) -> f).toMap
          val fields = t.fields.toSeq.map { field =>
            ofTheRead
              .get(keyOf(field.name))
              .fold(lit(null).cast(field.dataType)) { of =>
                shaped(value.getField(of.name), of.dataType, field.dataType)
              }
              .as(field.name)
          }
          when(value.isNull, lit(null).cast(t)).otherwise(struct(fields: _*))
        case (ArrayType(re, _), ArrayType(te, _)) => transform(value, shaped(_, re, te))
        case (MapType(_, rv, _), MapType(_, tv, _)) =>
          transform_values(value, (_, v) => shaped(v, rv, tv)).cast(to)
        case _ => value.cast(to)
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

  private def refused(
      table: TableLocation,
      batch: BronzeBatch,
      refusal: SchemaDecision.Refusal
  ): RunFailedException =
    RunFailedException.permanent(
      s"the table at ${table.uri} does not take the rows of ${batch.id} under the schema " +
        s"policy of ${batch.source}, and nothing was written: ${refusal.message}. The batch " +
        "stays planned, and is written once the policy of the source takes it (schema), a " +
        "rename gives a column another name (schema.renames), or, for a source of files, the " +
        "file is taken out of its landing zone, which gives the batch up"
    )

  private def withEngineColumns(rows: DataFrame, batch: BronzeBatch): DataFrame =
    rows.select(
      col("*"),
      lit(batch.run.toString).as(EngineColumns.RunId),
      lit(batch.id.seq.value).as(EngineColumns.BatchSeq),
      lit(Timestamp.from(batch.ingestedAt)).as(EngineColumns.IngestedAt),
      lit(batch.source.value).as(EngineColumns.SourceId)
    )
}
