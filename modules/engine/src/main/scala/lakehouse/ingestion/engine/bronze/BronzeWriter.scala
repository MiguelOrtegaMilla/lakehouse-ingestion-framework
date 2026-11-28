package lakehouse.ingestion.engine.bronze

import java.sql.Timestamp
import java.time.Instant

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
import lakehouse.ingestion.engine.bronze.SchemaDecision.Part
import org.apache.spark.sql.functions.{coalesce, col, lit, struct, to_json, when}
import org.apache.spark.sql.types.{StringType, StructField, StructType}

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
 * the types of the table, with the columns that the policy adds, and nothing in those that the
 * read lacks. The values of the columns that the policy rescues are in `_rescued_data`, which
 * the policy alone fills. What they change of the table is merged into its schema in the commit
 * of the rows, and recorded there. Rows that the policy refuses are a permanent failure that
 * names each reason and the ways on, with nothing written.
 *
 * '''The write is an append that Delta makes idempotent''', inside the context of the run
 * (`BatchAppend`).
 *
 * @param lake where every table written to must be
 * @param tables what is asked of a table about its batches, before the write and after it
 * @param context the context of the run that every batch given here is written by
 */
final class BronzeWriter(lake: Lake, tables: DeltaTableTransactions, context: CommitContext) {
  import BronzeWriter._

  private val appends = new BatchAppend(lake, tables, context)

  /**
   * @param rows what was read for the batch: the columns of the source, and those of the
   *   engine that a read gives (`_source_file`, `_rescued_data`) if it has them. It is computed
   *   by the write, and again if the write is tried again
   * @param policy the schema policy of the source, of the configuration of the run that writes
   *   the batch (ADR-0025 §9)
   * @param declared what the configuration of the source says of single columns (`columns`):
   *   one that holds personal data, or that Silver masks, is never rescued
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
      declared: Map[String, ColumnSpec]
  ): BatchAppend.Result = {
    require(
      context.runId == batch.run.uuid,
      s"the batch is written by run ${batch.run}, and the context is of ${context.runId}"
    )
    lake.confine(table)
    val read =
      Part.Whole(s"the read of ${batch.id}", StructType(ofTheSource(rows.schema.fields.toSeq)))
    appends.appendShaped(table, BatchAppend.Written(batch.run, batch.source, batch.id), Map.empty) {
      schema =>
        SchemaDecision.decide(Seq(read), schema, policy, declared) match {
          case Left(refusal) => throw refused(table, batch, refusal)
          case Right(adjustment) =>
            notYetMade(table, batch, adjustment).foreach(throw _)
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
    val columns = adjustment.columns.map(column => valueOf(column).as(column.name))
    val file =
      rows.columns.toSeq.filter(_ == EngineColumns.SourceFile).map(name => col(quoted(name)))
    val rescued = Option.when(
      adjustment.rescued.nonEmpty || rows.columns.contains(EngineColumns.RescuedData)
    )(rescuedData(adjustment.rescued).as(EngineColumns.RescuedData))
    rows.select(columns ++ file ++ rescued: _*)
  }

  /** The value of a column as the rows are written: from its names in the read, cast. */
  private def valueOf(column: SchemaDecision.Column): SparkColumn = {
    val value = column.read match {
      case Vector() => lit(null)
      case Vector(name) => col(quoted(name))
      case names => coalesce(names.map(name => col(quoted(name))): _*)
    }
    value.cast(column.dataType)
  }

  /**
   * What of a row the table does not take: an object of JSON whose fields are the columns
   * rescued, by their names in Bronze and in the order of the read, each with its value in the
   * type of the read (ADR-0025 §2). A row with nothing in them has nothing in `_rescued_data`,
   * and not an object with no field: a value there says that something did not fit the table.
   */
  private def rescuedData(rescued: Vector[SchemaDecision.Column]): SparkColumn =
    if (rescued.isEmpty) lit(null).cast(StringType)
    else {
      val json = to_json(
        struct(rescued.map(column => valueOf(column).as(column.name)): _*),
        RescuedAsJson
      )
      when(json =!= lit("{}"), json)
    }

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

  /**
   * What the policy decides and this version of the engine does not do yet: a widening of a type
   * (P9.7). Refused, as every change was before, so that no type is widened without a word.
   */
  private def notYetMade(
      table: TableLocation,
      batch: BronzeBatch,
      adjustment: SchemaDecision.Adjustment
  ): Option[RunFailedException] = {
    val change = adjustment.change
    val pending =
      change.widened.map(w =>
        s"the column ${w.column} is ${w.from.sql} in the table and ${w.to.sql} in the read, " +
          "which the policy of the source widens (schema.on_type_change: widen)"
      )
    Option.when(pending.nonEmpty)(
      RunFailedException.permanent(
        s"the table at ${table.uri} does not take the rows of ${batch.id}, and nothing was " +
          s"written: ${pending.mkString("; ")}. This version of the engine does not do so yet"
      )
    )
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
