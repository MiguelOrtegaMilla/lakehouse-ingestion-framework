package lakehouse.ingestion.engine.delta

import lakehouse.ingestion.core.Text
import org.apache.spark.sql.types.{
  DataType,
  DateType,
  NumericType,
  StringType,
  StructType,
  TimestampNTZType,
  TimestampType
}

/**
 * What a write is shaped against: the schema of a table, with the columns of the engine and its
 * metadata, whether the table widens types (ADR-0025 §4), and whether it keeps the data of its
 * changes (ADR-0028 §2), as of one snapshot.
 *
 * @param version the version of the snapshot: what the commit of the write names as its base,
 *   and is refused for where a commit after it may have changed the table (ADR-0026)
 * @param changeData what the table says of `delta.enableChangeDataFeed`
 * @param partitionColumns the columns that the table is partitioned by, in their order
 * @param asksToBeCompacted whether the table asks Delta to compact it after each write to it
 *   (`delta.autoOptimize.autoCompact`), which no run of the engine does (ADR-0031 §3)
 * @param statistics the columns that the table says it keeps statistics of
 *   (`delta.dataSkippingStatsColumns`), each as the table writes it; none, for a table that does
 *   not say, which keeps them of its first columns, whatever they hold
 * @param keepsStates whether the table keeps the state of the sequences that write it: whether
 *   its protocol has the feature by which a table of Delta keeps a domain of its metadata
 *   (ADR-0037 §5). A table of the engine is made with it; one without it was made by a version
 *   of the engine before that, or by another writer
 */
final case class TableShape(
    schema: StructType,
    typeWidening: TableShape.TypeWidening,
    version: Long,
    changeData: TableShape.Setting,
    partitionColumns: Seq[String],
    asksToBeCompacted: Boolean,
    statistics: Option[Seq[String]] = None,
    keepsStates: Boolean = false
)

object TableShape {

  /** The feature of a table of Delta by which it keeps the domains of its metadata. */
  val KeepsStates = "domainMetadata"

  /** The base that a write names where there was no table: the version before the first. */
  val NoTable: Long = -1L

  /** Whether a table is partitioned by these columns, in this order, case aside. */
  def samePartitioning(there: Seq[String], written: Seq[String]): Boolean =
    there.size == written.size && there.zip(written).forall { case (a, b) => a.equalsIgnoreCase(b) }

  /** Columns that a table is partitioned by, as a line says them: none, or each by its name. */
  def partitioning(columns: Seq[String]): String =
    if (columns.isEmpty) "nothing" else columns.map(Text.printable).mkString("(", ", ", ")")

  /** The property of a table of Delta that lets a write widen the type of a column. */
  val TypeWideningProperty = "delta.enableTypeWidening"

  /**
   * The property of a table of Delta that has a read of a range of its versions give the rows
   * that their commits changed, each with the version of its commit (change data feed).
   */
  val ChangeDataProperty = "delta.enableChangeDataFeed"

  /**
   * The property of a table of Delta that has Delta compact a partition after a write to it. A
   * session that says whether Delta does is obeyed whatever the table says
   * (`DeltaOptimizeContractSpec`), and every session of the engine says that it does not.
   */
  val AutoCompactProperty = "delta.autoOptimize.autoCompact"

  /**
   * Whether the properties of a table ask Delta to compact it after a write: the property set
   * to anything but `false`.
   */
  def asksToBeCompacted(properties: Map[String, String]): Boolean =
    properties.get(AutoCompactProperty).exists(value => !value.trim.equalsIgnoreCase("false"))

  /**
   * The columns that a read of the change data of a table gives besides those of the table: the
   * kind of change, and the version and the moment of its commit. Delta does not turn change data
   * on for a table that has a column of one of these names, nor write rows that bring one to a
   * table that keeps it; and a column of one of them under another case would be given twice by a
   * read of the change data, which no reader can tell apart.
   */
  val ChangeDataColumns: Seq[String] = Seq("_change_type", "_commit_version", "_commit_timestamp")

  /** The kind of change of a row, as a read of change data gives it: `insert` for a row added. */
  val ChangeTypeColumn: String = ChangeDataColumns.head

  /** The version of the commit that changed a row, as a read of change data gives it. */
  val CommitVersionColumn: String = ChangeDataColumns(1)

  /**
   * The columns of a schema that have the name of a column of change data, with case aside. A
   * field within a column is not one: a read of change data gives its columns beside those of the
   * table.
   */
  def changeDataColumnsIn(schema: StructType): Seq[String] =
    schema.fieldNames.toSeq.filter(name => ChangeDataColumns.exists(_.equalsIgnoreCase(name)))

  /**
   * The property of a table of Delta that names the columns whose least and greatest value, and
   * how many of its rows have none, the table writes in its log for each file that is written
   * from then on. A table that does not say keeps them of its first thirty-two columns.
   */
  val StatisticsProperty = "delta.dataSkippingStatsColumns"

  /**
   * The columns that a table says it keeps statistics of, each as the table writes it: a name,
   * in grave accents or not, or a field within a column, which an operator may have said. Names
   * are parted by commas, and a comma within grave accents is of a name.
   */
  def statisticsIn(properties: Map[String, String]): Option[Seq[String]] =
    properties.get(StatisticsProperty).map { said =>
      val (entries, last, _) = said.foldLeft((Vector.empty[String], "", false)) {
        case ((done, entry, quoted), ',') if !quoted => (done :+ entry, "", quoted)
        case ((done, entry, quoted), '`') => (done, entry + '`', !quoted)
        case ((done, entry, quoted), char) => (done, entry + char, quoted)
      }
      (entries :+ last).map(_.trim).filter(_.nonEmpty)
    }

  /** Whether an entry of the property is the column `column`, or a field within it, case aside. */
  def statisticsWithin(entry: String, column: String): Boolean =
    statisticsPath(entry).headOption.exists(_.equalsIgnoreCase(column))

  /** A name of a column as the property takes it, whatever it has in it: in grave accents. */
  def statisticsName(column: String): String = "`" + column.replace("`", "``") + "`"

  /**
   * What an entry of the property names: a column, and each field within it down to the one
   * that it means, parted by dots. A part within grave accents is a name as it is, with a grave
   * accent of its own written twice.
   */
  def statisticsPath(entry: String): Seq[String] = {
    val (parts, last, _) = entry.foldLeft((Vector.empty[String], "", false)) {
      case ((done, part, quoted), '.') if !quoted => (done :+ part, "", quoted)
      case ((done, part, quoted), '`') => (done, part + '`', !quoted)
      case ((done, part, quoted), char) => (done, part + char, quoted)
    }
    (parts :+ last).map(_.trim).map { part =>
      if (part.length >= 2 && part.startsWith("`") && part.endsWith("`"))
        part.substring(1, part.length - 1).replace("``", "`")
      else part
    }
  }

  /** Whether an entry of the property is the column `column`, case aside. */
  private def names(entry: String, column: String): Boolean =
    statisticsPath(entry) match {
      case Seq(name) => name.equalsIgnoreCase(column)
      case _ => false
    }

  /**
   * Whether a table of this schema, partitioned so, can say an entry of the property: it has
   * what the entry names, a column or a field within one, of a type that Delta keeps statistics
   * of, or with fields of its own, and is not partitioned by it. Delta refuses a write that
   * leaves a table saying any other (`DeltaErasureContractSpec`): one that gives the table
   * another schema, or another partitioning.
   */
  def canSayStatisticsOf(entry: String, schema: StructType, partitionedBy: Seq[String]): Boolean = {
    val path = statisticsPath(entry)
    val named = path.foldLeft(Option[DataType](schema)) {
      case (Some(within: StructType), name) =>
        within.fields.find(_.name.equalsIgnoreCase(name)).map(_.dataType)
      case _ => None
    }
    named.exists(kind => kind.isInstanceOf[StructType] || keepsStatisticsOf(kind)) &&
    !(path.size == 1 && partitionedBy.exists(_.equalsIgnoreCase(path.head)))
  }

  /**
   * Whether Delta keeps statistics of a column of this type: a number, a date, a moment or a
   * text. Told to keep them of another, of a boolean, of bytes, of a list or of a map, it
   * refuses the table (`DeltaErasureContractSpec`).
   */
  def keepsStatisticsOf(dataType: DataType): Boolean = dataType match {
    case _: NumericType | DateType | TimestampType | TimestampNTZType | StringType => true
    case _ => false
  }

  /**
   * Of the columns that a source wants statistics of, those that a table of this schema can
   * keep them of, by the names that the schema has them under: the ones that it has, case
   * aside, of a type that Delta keeps statistics of, and that it is not partitioned by, since
   * Delta refuses a table that names any other.
   */
  def statisticsOf(
      wanted: Seq[String],
      schema: StructType,
      partitionedBy: Seq[String]
  ): Seq[String] =
    wanted.flatMap { name =>
      schema.fields
        .find(_.name.equalsIgnoreCase(name))
        .filter(field => keepsStatisticsOf(field.dataType))
        .filterNot(field => partitionedBy.exists(_.equalsIgnoreCase(field.name)))
        .map(_.name)
    }.distinct

  /** Of `columns`, those that the table does not say yet that it keeps statistics of. */
  def statisticsNotSaid(said: Option[Seq[String]], columns: Seq[String]): Seq[String] =
    columns.filterNot(column => said.exists(_.exists(names(_, column))))

  /** The property as a table is given it: what it keeps of what it said, and the columns added. */
  def statisticsWith(kept: Option[Seq[String]], added: Seq[String]): String =
    (kept.getOrElse(Nil) ++ added.map(statisticsName)).mkString(",")

  /** What a table says of a property that is on or off. */
  sealed trait Setting

  object Setting {

    /** Nothing: the engine turns it on where a write needs it. */
    case object Unset extends Setting

    /** On. */
    case object On extends Setting

    /** Set to anything but true, which an operator does: the engine never turns it on again. */
    case object Off extends Setting

    /** What the properties of a table say of `property`. */
    def of(properties: Map[String, String], property: String): Setting =
      properties.get(property) match {
        case None => Unset
        case Some(value) if value.trim.equalsIgnoreCase("true") => On
        case Some(_) => Off
      }
  }

  /** What the table says of `delta.enableTypeWidening`. */
  sealed trait TypeWidening

  object TypeWidening {

    /** Nothing: a table that never widened, which the first widening turns it on for. */
    case object Unset extends TypeWidening

    /** On: a write widens a column by `mergeSchema`. */
    case object On extends TypeWidening

    /**
     * Set to anything but true, which an operator does: the engine never turns it on again. Delta
     * does not set it when the feature is taken off a table (`DROP FEATURE`): it takes the
     * property away, and the table is then as one that never widened (P9.1).
     */
    case object Off extends TypeWidening
  }
}
