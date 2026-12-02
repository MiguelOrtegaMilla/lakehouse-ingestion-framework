package lakehouse.ingestion.engine.silver

import java.util.Locale

import lakehouse.ingestion.core.config.SchemaPolicy.Renamed
import lakehouse.ingestion.core.config.Targets.Silver.Columns
import lakehouse.ingestion.core.config.{
  ColumnSpec,
  Deletes,
  EngineColumns,
  Load,
  SchemaPolicy,
  SilverName,
  SilverType,
  Source,
  Targets
}
import org.apache.spark.sql.types._

/**
 * What the columns that a source has in Bronze are in Silver (ADR-0028 §3, §8, §10, §11), as a
 * function with no I/O: of the configuration of the source and of the schema of its table of
 * Bronze, and the same for the same two. It is made before a row is read, and what it refuses
 * is refused then (`SilverSchema.of`).
 *
 * @param columns the columns that Silver takes, in the order of Bronze
 * @param keys the columns of the key, by their names in Bronze: each is one of `columns`
 * @param order the column whose value is the order that the source gives a row, read as a
 *   moment; none for a source with no watermark, whose rows the version of Bronze orders alone
 * @param deleted the column that marks a row deleted, read as the boolean, the date or the
 *   timestamp that it is in Silver; none for a source with no such column
 * @param partitionBy the columns that the table of Silver is partitioned by, as Silver names
 *   them, in their order: each is one of `columns`, or `_source_id`
 */
final case class SilverSchema(
    columns: Vector[SilverSchema.Column],
    keys: Vector[String],
    order: Option[SilverSchema.Read],
    deleted: Option[SilverSchema.Read],
    partitionBy: Vector[String]
) {

  /** The columns of the key, as Silver names them, in the order of `keys`. */
  def keyNames: Vector[String] = keys.map { key =>
    columns.collectFirst { case column if column.bronze == key => column.name }.getOrElse {
      throw new IllegalStateException(s"the key $key is none of the columns that Silver takes")
    }
  }

  /** Every read of a column that may give nothing for a value: the columns, and then the two. */
  def reads: Vector[SilverSchema.Read] =
    (columns.map(_.read) ++ order ++ deleted).distinct
}

object SilverSchema {

  /**
   * A column of Bronze read as a type.
   *
   * @param column its name in Bronze
   * @param from the type that it has in Bronze
   * @param cast what gives a value its type
   * @param to the type that a value has after it
   * @param declared the type as a file writes it, with its format if it has one, where a value
   *   may be no value of it; none where every value is one, as it is in Bronze
   */
  final case class Read(
      column: String,
      from: DataType,
      cast: SilverCast,
      to: DataType,
      declared: Option[String]
  )

  /**
   * A column that Silver takes.
   *
   * @param name its name in Silver (`SilverName`)
   * @param mask what hides its values, after they are typed
   */
  final case class Column(name: String, read: Read, mask: Option[ColumnSpec.Mask]) {

    /** Its name in Bronze. */
    def bronze: String = read.column

    /** The type that it has in the table: text under `hmac`, whatever it was. */
    def kind: DataType = if (mask.contains(ColumnSpec.Mask.Hmac)) StringType else read.to
  }

  private def caseAside(name: String): String = name.toLowerCase(Locale.ROOT)

  private def written(kind: SilverType): String =
    SilverType.formatOf(kind).fold(kind.name)(format => s"${kind.name} ($format)")

  /**
   * @param bronze the schema of the table of Bronze of the source, the columns of the engine
   *   among it
   * @return the columns, or every reason why Silver does not take them: a failure that running
   *   again does not mend, each said with its way on
   */
  def of(source: Source, bronze: StructType): Either[Vector[String], SilverSchema] =
    source.targets.silver match {
      case None =>
        Left(Vector(s"${source.id} has no table of Silver (targets.silver)"))
      case Some(silver) =>
        val decision = new Decision(source, silver, bronze)
        if (decision.refused.nonEmpty) Left(decision.refused)
        else Right(decision.schema)
    }

  /** The decision of one source against one schema. */
  final private class Decision(source: Source, silver: Targets.Silver, bronze: StructType) {

    private val takes: Columns = silver.columns

    // The columns of the source in Bronze: those of the engine are not the source's, and
    // `_rescued_data` among them never reaches Silver (ADR-0028 §10).
    private val ofTheSource: Vector[StructField] =
      bronze.fields.toVector.filter(field => EngineColumns.ofBronze(field.name).isEmpty)

    private def inBronze(name: String): Option[StructField] =
      ofTheSource.find(field => caseAside(field.name) == caseAside(name))

    private def specOf(column: String): Option[(String, ColumnSpec)] =
      source.columns.find { case (key, _) => caseAside(key) == caseAside(column) }

    private val noKey: Option[String] = Option.when(source.keys.isEmpty)(
      "keys: the source names none, and Silver keeps one row for each key"
    )

    private val keyFields: Vector[Either[String, StructField]] =
      source.keys.map { key =>
        inBronze(key.value).toRight(
          s"keys: ${key.value} is no column that the table of Bronze has of its source, and " +
            "a row of Silver is told from another by it"
        )
      }

    // ---- The columns that Silver takes -------------------------------------------------------

    private val taken: Vector[StructField] = takes match {
      case Columns.All => ofTheSource
      case Columns.Declared =>
        val named = (source.keys.map(_.value) ++ source.columns.keys).map(caseAside).toSet
        ofTheSource.filter(field => named(caseAside(field.name)))
    }

    /** The read of a column by the type that its source declares for it, or as it is. */
    private def readOf(field: StructField): Either[String, Read] =
      specOf(field.name).flatMap { case (key, spec) => spec.silverType.map(key -> _) } match {
        case None => Right(Read(field.name, field.dataType, SilverCast.kept, field.dataType, None))
        case Some((key, kind)) =>
          SilverCast.between(field.dataType, kind) match {
            case Some(cast) =>
              val to = SilverCast.sparkType(kind)
              // A cast from the type itself has no value that it gives nothing for.
              val declared = Option.when(cast != SilverCast.kept)(written(kind))
              Right(Read(field.name, field.dataType, cast, to, declared))
            case None if field.dataType != StringType && SilverType.formatOf(kind).nonEmpty =>
              Left(
                s"columns.$key.silver.format: ${field.name} is ${said(field.dataType)} in " +
                  "Bronze, and a format says how a text is read: it is of a column that is " +
                  "text in Bronze"
              )
            case None =>
              Left(
                s"columns.$key.silver.type is ${kind.name}, and ${field.name} is " +
                  s"${said(field.dataType)} in Bronze: no value of that is ${aOrAn(kind.name)} " +
                  s"${kind.name} as Silver types a column. The type that the column has is kept " +
                  "where none is declared"
              )
          }
      }

    private val columns: Vector[Either[String, Column]] = taken.map { field =>
      readOf(field).flatMap { read =>
        val mask = specOf(field.name).flatMap { case (key, spec) => spec.mask.map(key -> _) }
        mask match {
          case Some((key, ColumnSpec.Mask.Hmac)) if !SilverCast.writtenOneWay(read.to) =>
            Left(
              s"columns.$key.silver.mask is hmac, and ${field.name} is ${said(read.to)}: hmac " +
                "is of a value that is written as text one way, which a text, a whole number, " +
                "a decimal, a boolean and a date are. redact hides a column of any type"
            )
          case _ => Right(Column(SilverName.of(field.name), read, mask.map(_._2)))
        }
      }
    }

    // ---- Their names -------------------------------------------------------------------------

    private val names: Vector[String] = {
      val named = taken.map(field => field.name -> SilverName.of(field.name))
      val engines = named.flatMap { case (column, name) =>
        EngineColumns.reserved(name).map { engine =>
          s"$column is $engine in Silver, which is a name of the engine's: a column of every " +
            "row, which no column of a source may be. " + wayOn
        }
      }
      val one = named
        .groupBy(_._2)
        .toVector
        .sortBy(_._1)
        .collect {
          case (name, same) if same.size > 1 =>
            s"${same.map(_._1).mkString(", ")} are one name in Silver, $name, and a table " +
              "has one column of a name. " + wayOn
        }
      engines ++ one
    }

    private def wayOn: String =
      "A source that Bronze has not read yet gives the column another name there " +
        "(schema.renames). A table of Bronze that has the column already keeps it under the " +
        "name that it has: Silver leaves it out where it takes the columns that are declared " +
        "(targets.silver.columns: declared) and this one is not"

    // ---- The order of a row ------------------------------------------------------------------

    private val order: Either[String, Option[Read]] = source.load match {
      case Load.Incremental(watermark, _) =>
        // The configuration names the column as its source has it, which is what the
        // statement of a batch is written with; Bronze has it under the name of its rename.
        val name = watermark.column.value
        val inTheTable = SchemaPolicy.renameOf(
          source.schema.renames,
          name,
          part = Set(name),
          oneColumnCaseAside = false
        ) match {
          case Renamed.To(to, _) => to.value
          case _ => name
        }
        inBronze(inTheTable) match {
          case None =>
            Left(
              s"load.watermark.column: $inTheTable is no column that the table of Bronze has " +
                "of its source, and its value is the order of a row. A table that was loaded " +
                "with no watermark has it from its first batch with one"
            )
          case Some(field) =>
            val masked = specOf(field.name).flatMap { case (key, spec) => spec.mask.map(key -> _) }
            // As a moment, by the format of its text where its source declares one for it.
            val format = specOf(field.name)
              .flatMap(_._2.silverType)
              .collect { case SilverType.Timestamp(Some(format)) => format }
            val moment = SilverType.Timestamp(format.filter(_ => field.dataType == StringType))
            (masked, SilverCast.between(field.dataType, moment)) match {
              case (Some((key, mask)), _) =>
                Left(
                  s"columns.$key.silver.mask is ${mask.name}, and ${field.name} is the " +
                    "watermark column (load.watermark.column), under the name that Bronze has " +
                    "it by: its value is the order of a row, which Silver keeps as it is"
                )
              case (None, None) =>
                Left(
                  s"load.watermark.column: ${field.name} is ${said(field.dataType)} in Bronze, " +
                    "which is no moment, and the order of a row is the moment that the column " +
                    "says"
                )
              case (None, Some(cast)) =>
                val declared = Option.when(cast != SilverCast.kept)(written(moment))
                Right(Some(Read(field.name, field.dataType, cast, TimestampType, declared)))
            }
        }
      case _ => Right(None)
    }

    // ---- The column that marks a row deleted -------------------------------------------------

    private val deleted: Either[String, Option[Read]] = source.deletes match {
      case Some(Deletes.DeletedFlag(column)) =>
        inBronze(column.value) match {
          case None =>
            Left(
              s"deletes.column: ${column.value} is no column that the table of Bronze has of " +
                "its source"
            )
          case Some(field) =>
            // Whether Silver takes the column or not, it is read as Silver types it.
            readOf(field).flatMap { read =>
              read.to match {
                case BooleanType | DateType | TimestampType | TimestampNTZType =>
                  Right(Some(read))
                case other =>
                  Left(
                    s"deletes.column: ${field.name} is ${said(other)} in Silver, and a column " +
                      "that marks a deleted row is a boolean, which says so by true, or a " +
                      "date or a timestamp, which says so by having a value. A column that is " +
                      s"text in Bronze declares which (columns.${field.name}.silver.type)"
                  )
              }
            }
        }
      case _ => Right(None)
    }

    // ---- What the table is partitioned by -----------------------------------------------------

    // The configuration names a column as Bronze has it; the table has it by its name in
    // Silver. `_source_id` is the engine's, and is in every row.
    private val partitions: Vector[Either[String, String]] =
      silver.partitionBy.zipWithIndex.map {
        case (column, _) if column.value == EngineColumns.SourceId =>
          Right(EngineColumns.SourceId)
        case (column, index) =>
          taken
            .find(field => caseAside(field.name) == caseAside(column.value))
            .map(field => SilverName.of(field.name))
            .toRight(
              s"targets.silver.partition_by[$index]: ${column.value} is no column that Silver " +
                "takes of the table of Bronze of its source, and a table is partitioned by " +
                "columns that its rows have"
            )
      }

    val refused: Vector[String] =
      noKey.toVector ++
        keyFields.collect { case Left(reason) => reason } ++
        columns.collect { case Left(reason) => reason } ++
        names ++
        partitions.collect { case Left(reason) => reason } ++
        order.left.toSeq ++
        // A flag whose type has no cast is said once, by its column, where Silver takes it.
        deleted.left.toSeq.filterNot(columns.collect { case Left(reason) => reason }.contains)

    /** The decision, where nothing is refused. */
    def schema: SilverSchema = SilverSchema(
      columns.collect { case Right(column) => column },
      keyFields.collect { case Right(field) => field.name },
      order.toOption.flatten,
      deleted.toOption.flatten,
      partitions.collect { case Right(name) => name }
    )
  }

  /** A type of Bronze as a message says it, with its article. */
  private def said(kind: DataType): String = {
    val name = kind match {
      case StringType => "text"
      case other => other.simpleString
    }
    if (name == "text") name else s"${aOrAn(name)} $name"
  }

  private def aOrAn(word: String): String = if ("aeiou".contains(word.head)) "an" else "a"
}
