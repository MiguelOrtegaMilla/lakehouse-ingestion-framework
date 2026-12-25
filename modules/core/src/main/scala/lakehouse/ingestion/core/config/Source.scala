package lakehouse.ingestion.core.config

import java.time.Instant
import java.util.Locale

import scala.collection.immutable.SortedMap
import scala.concurrent.duration._

import cats.data.{Chain, NonEmptyChain}
import cats.syntax.all._
import io.circe.Json
import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.Read.{Node, Obj, Problem, Result}

/**
 * What is ingested from one place, and into what: one file of `conf/sources/` (ADR-0007,
 * discovery §13.1). Adding a source is writing one of these, not code.
 *
 * @param keys the columns that tell one row from another: what Silver merges by
 * @param deletes how rows that the source deleted are found, when the load does not find them
 *   by itself (ADR-0009)
 * @param columns what is said of single columns, by their name: which hold personal data
 * @param freshnessSla how old the data of the source may get before it is late
 */
final case class Source(
    id: SourceId,
    enabled: Boolean,
    owner: Option[String],
    connector: ConnectorConfig,
    load: Load,
    keys: Vector[SqlIdentifier],
    deletes: Option[Deletes],
    schema: SchemaPolicy,
    columns: SortedMap[String, ColumnSpec],
    quality: Quality,
    targets: Targets,
    freshnessSla: Option[FiniteDuration],
    quarantine: QuarantinePolicy = QuarantinePolicy.Default
)

/**
 * The name of a source: words of lower-case letters, digits and underscores, joined by dots, as
 * `sales.orders`. It becomes part of file names, of table paths and of the keys of leases, so
 * it is written one way: no upper case, nothing that a path or a shell reads otherwise.
 */
final class SourceId private (val value: String) extends AnyVal {
  override def toString: String = value
}

object SourceId {

  val MaxBytes = 100

  private val Written = """[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*""".r

  def parse(text: String): Either[String, SourceId] =
    if (text.isEmpty) Left("is empty")
    else if (text.length > MaxBytes)
      Left(s"is ${text.length} bytes long, and an id is $MaxBytes at most")
    else if (Written.matches(text)) Right(new SourceId(text))
    else
      Left(
        "must be words of lower-case letters, digits and underscores, each starting with a " +
          "letter and joined by dots, as sales.orders"
      )
}

/** How the rows of a source are taken. */
sealed trait Load {
  def mode: Load.Mode
}

object Load {

  sealed abstract class Mode(val name: String)

  object Mode {
    case object Full extends Mode("full")
    case object Incremental extends Mode("incremental")
    case object NewFiles extends Mode("new_files")

    val All: Seq[Mode] = Seq(Full, Incremental, NewFiles)
  }

  /** Everything, every time. */
  case object Full extends Load {
    override def mode: Mode = Mode.Full
  }

  /**
   * What changed since the last time, by a column that only grows.
   *
   * @param maxBatchRange the widest stretch of the watermark that one batch takes, counted from
   *   the watermark. The first batch of a source without `start` has no watermark to count from
   */
  final case class Incremental(watermark: Watermark, maxBatchRange: Option[FiniteDuration])
      extends Load {
    override def mode: Mode = Mode.Incremental
  }

  /** The files that have not been taken yet. */
  case object NewFiles extends Load {
    override def mode: Mode = Mode.NewFiles
  }

  /**
   * @param column a column of a timestamp: what a margin can be said in (discovery §17, P6)
   * @param lookback how far before the last watermark a load starts again, for rows that
   *   arrived late. It reaches no further back than `start`
   * @param safetyMargin how far behind the present a load stops, for transactions that are
   *   still open
   * @param start where the first batch of the source starts: the rows at or before it are not
   *   the source's to ingest. Without it, the first batch reads the whole table. Once the source
   *   has a watermark, it bounds only how far back `lookback` reads again, and moves no window
   *   forward (ADR-0020)
   */
  final case class Watermark(
      column: SqlIdentifier,
      lookback: FiniteDuration,
      safetyMargin: FiniteDuration,
      start: Option[Instant]
  )

  /**
   * What is worth a second look in a load that is valid, by the path of the field: a watermark
   * that loses rows of transactions still open when their window is read, and a cut of batches
   * that the first batch does not have.
   */
  def warnings(load: Load): Seq[Problem] = load match {
    case Incremental(watermark, range) =>
      Seq(
        Option.when(watermark.safetyMargin == Duration.Zero && watermark.lookback == Duration.Zero)(
          Problem(
            "load.watermark",
            "has safety_margin and lookback both at 0s: a row whose transaction commits after " +
              "the window that holds its time was read is never ingested. safety_margin longer " +
              "than the longest transaction that writes the table loses none"
          )
        ),
        Option.when(range.nonEmpty && watermark.start.isEmpty)(
          Problem(
            "load.max_batch_range",
            "is set, and load.watermark.start is not: the first batch reads the whole table up " +
              "to the present in one statement, however long its history is. max_batch_range " +
              "cuts the batches after it, counted from the watermark"
          )
        )
      ).flatten
    case _ => Nil
  }
}

/** How deletes of the source are found when the load does not find them by itself (ADR-0009). */
sealed trait Deletes

object Deletes {

  /** A run of its own compares the keys of the source with those of Silver. */
  case object KeyReconciliation extends Deletes

  /** The source marks a deleted row in a column of its own. */
  final case class DeletedFlag(column: SqlIdentifier) extends Deletes
}

/**
 * What is done when the source does not look as it did (discovery §10; ADR-0025).
 *
 * @param renames columns of the source under another name in Bronze, from the name as the source
 *   writes it to the name in Bronze (ADR-0025 §5): a column that the source renamed, one under a
 *   name of the engine's, or one under a name that a table of Delta cannot have. A rename cannot
 *   be told from a column that went and another that came, unless somebody says so
 */
final case class SchemaPolicy(
    onNewColumn: SchemaPolicy.OnNewColumn,
    onMissingColumn: SchemaPolicy.OnMissingColumn,
    onTypeChange: SchemaPolicy.OnTypeChange,
    renames: SortedMap[String, SqlIdentifier]
)

object SchemaPolicy {

  sealed abstract class OnNewColumn(val name: String)

  object OnNewColumn {
    case object Add extends OnNewColumn("add")
    case object Rescue extends OnNewColumn("rescue")
    case object Fail extends OnNewColumn("fail")
    val All: Seq[OnNewColumn] = Seq(Add, Rescue, Fail)
  }

  sealed abstract class OnMissingColumn(val name: String)

  object OnMissingColumn {
    case object Null extends OnMissingColumn("null")
    case object Fail extends OnMissingColumn("fail")
    val All: Seq[OnMissingColumn] = Seq(Null, Fail)
  }

  sealed abstract class OnTypeChange(val name: String)

  object OnTypeChange {
    case object Widen extends OnTypeChange("widen")
    case object Fail extends OnTypeChange("fail")
    val All: Seq[OnTypeChange] = Seq(Widen, Fail)
  }

  /**
   * The longest name of a column of the source that a rename takes, in characters: more than any
   * database gives a column, for a header of a file.
   */
  val MaxNameOfTheSource = 255

  /** What discovery §13.1 shows: a new column is taken, a missing one is null, a type stays. */
  val Default: SchemaPolicy =
    SchemaPolicy(OnNewColumn.Add, OnMissingColumn.Null, OnTypeChange.Fail, SortedMap.empty)

  /** What `renames` does with a column of a read (`renameOf`). */
  sealed trait Renamed

  object Renamed {

    /** No rename takes the column: it keeps its name. */
    case object Kept extends Renamed

    /**
     * @param name the name in Bronze
     * @param by the old names of the renames that give it, as `renames` has them
     */
    final case class To(name: SqlIdentifier, by: Vector[String]) extends Renamed

    /** Renames that would give the column more than one name, by their old names. */
    final case class Unclear(by: Vector[String]) extends Renamed
  }

  /**
   * What `renames` gives a column of a read (ADR-0025 §5, §6; as built P9.11). A rename of the
   * column as the source writes it, first. Else a rename of its name case aside, as Spark and
   * Delta compare names, whose old name no other column of its part has as it is written: that
   * one is the other column's, as in a table of a database with both `Email` and `email`.
   *
   * One rule, for the decision of a write and for the names that a read gives
   * (`ReadNames`), so that a column is renamed once, and the same way, wherever it is.
   *
   * @param name the column, as the source writes it
   * @param part the names of the columns of its part, as written
   * @param oneColumnCaseAside whether the names of the part that differ only in their case are
   *   this one column, as the fields of the records of JSON are over a read (§6), and not columns
   *   of one row
   */
  def renameOf(
      renames: Map[String, SqlIdentifier],
      name: String,
      part: Set[String],
      oneColumnCaseAside: Boolean
  ): Renamed = {
    val key = caseAside(name)
    val spellings = if (oneColumnCaseAside) part.filter(caseAside(_) == key) + name else Set(name)
    val exact = renames.keys.filter(spellings).toVector.sorted
    val by =
      if (exact.nonEmpty) exact
      else renames.keys.filter(old => caseAside(old) == key && !part(old)).toVector.sorted
    by.map(renames).distinct match {
      case Vector() => Renamed.Kept
      case Vector(one) => Renamed.To(one, by)
      case _ => Renamed.Unclear(by)
    }
  }

  /**
   * The name in Bronze of one column of the source, as the configuration names it: that of the
   * rename that takes it, or its own. The watermark column is named so (ADR-0030 §3): by Silver,
   * whose order of a row is its value, and by the comparison of two configurations of a source.
   */
  def nameInBronze(renames: Map[String, SqlIdentifier], column: String): String =
    renameOf(renames, column, part = Set(column), oneColumnCaseAside = false) match {
      case Renamed.To(to, _) => to.value
      case _ => column
    }

  /** A name as Spark and Delta compare names: case aside. */
  private[config] def caseAside(name: String): String = name.toLowerCase(Locale.ROOT)
}

/**
 * @param pii what kind of personal data the column holds, as a word of the team's own: `email`,
 *   `phone`, `national_id`
 * @param mask how Silver hides it
 * @param silverType the type that Silver gives it, with the format of its text where it has
 *   one; none, and the column keeps the type that it has in Bronze (ADR-0028 §10)
 * @param statistics whether the tables of the source keep the least and greatest value of the
 *   column in each of their files, which is what lets a query that filters by it skip the
 *   files that cannot have its rows, and what leaves two of its values in the log of the table
 *   for each file, as they are (ADR-0035). Said by whoever owns the source, of a column that is
 *   not of a person: a date, an amount, a category
 */
final case class ColumnSpec(
    pii: Option[String],
    mask: Option[ColumnSpec.Mask],
    silverType: Option[SilverType] = None,
    statistics: Boolean = false
) {

  /**
   * Whether the source says that the column is of a person, or hides it in Silver: no table
   * keeps the least and greatest value of such a column.
   */
  def personal: Boolean = pii.nonEmpty || mask.nonEmpty

  /** Whether it says anything of the column in Silver. */
  def ofSilver: Boolean = mask.nonEmpty || silverType.nonEmpty

  /**
   * The type that the column has in a table of Silver, as far as its source says it: text
   * under `hmac`, whatever it was, and otherwise the type that it declares. None says that the
   * type is that of Bronze, which no configuration knows.
   */
  def inTheTable: Option[SilverType] =
    if (mask.contains(ColumnSpec.Mask.Hmac)) Some(SilverType.Text)
    else silverType.map(SilverType.ofTheTable)
}

object ColumnSpec {

  sealed abstract class Mask(val name: String)

  object Mask {

    /** A keyed hash: the same value gives the same token, and the token does not give the value. */
    case object Hmac extends Mask("hmac")

    /** The value is left out. */
    case object Redact extends Mask("redact")

    val All: Seq[Mask] = Seq(Hmac, Redact)
  }

  private val Tag = """[a-z][a-z0-9_]{0,39}""".r

  def tag(text: String): Either[String, String] =
    if (Tag.matches(text)) Right(text)
    else
      Left("must be a word of lower-case letters, digits and underscores, as email or national_id")
}

/** @param maxRejectedRatio the share of rows of a batch that may be rejected before it is not committed */
final case class Quality(maxRejectedRatio: Double) {

  /**
   * Whether `rejected` of the `read` rows of a batch are more than the source allows. The share
   * that it allows is allowed whole: one row of a hundred is not beyond `0.01`.
   *
   * It is counted in decimals, as the ratio was written, and not in the doubles that it is kept
   * in: a batch at its limit would be over it, or not, by the rounding of a product.
   */
  def exceededBy(rejected: Long, read: Long): Boolean = {
    require(rejected >= 0 && rejected <= read, s"$rejected rows of $read were rejected")
    BigDecimal(rejected) > BigDecimal(maxRejectedRatio) * BigDecimal(read)
  }
}

object Quality {

  /** Nothing is rejected unless a source says how much may be. */
  val Default: Quality = Quality(maxRejectedRatio = 0.0)
}

/**
 * What a source does with the records that it rejected, once they are in its quarantines
 * (ADR-0035).
 *
 * @param retention for how long a quarantine of the source keeps a record: `expire-quarantine`
 *   deletes those that were rejected longer ago. A record that was rejected is kept whole, as it
 *   came, with whatever it has of a person, and nothing of the engine reads it by a key: it goes
 *   by its age, so a source keeps none for ever
 */
final case class QuarantinePolicy(retention: FiniteDuration) {
  require(retention >= 1.second, s"a quarantine keeps a record for some time: $retention")
}

object QuarantinePolicy {

  /** A week, unless a source says otherwise: what a table keeps a file for that it has no longer. */
  val Default: QuarantinePolicy = QuarantinePolicy(retention = 7.days)
}

/** Where a source goes: always to Bronze, and to Silver if it says so. */
final case class Targets(bronze: Targets.Bronze, silver: Option[Targets.Silver])

object Targets {

  /** @param table relative to the profile's `lake.uri` (ADR-0011) */
  final case class Bronze(table: RelativePath)

  /** @param columns which columns of Bronze it takes */
  final case class Silver(
      table: RelativePath,
      partitionBy: Vector[SqlIdentifier],
      columns: Silver.Columns
  )

  object Silver {

    /** Which columns of its source Silver takes (ADR-0028 §11). */
    sealed abstract class Columns(val name: String)

    object Columns {

      /** Every column that Bronze has of the source: one that it adds reaches Silver. */
      case object All extends Columns("all")

      /** The keys, and the columns that the source names under `columns`. */
      case object Declared extends Columns("declared")

      val Values: Seq[Columns] = Seq(All, Declared)
    }
  }
}

object Source {

  /**
   * Reads a source from the text of its file.
   *
   * @param file the name of the file, for the errors
   * @param kinds the kinds of connector that the application has
   * @return the source with its warnings, or everything that is wrong in the file
   */
  def load(
      file: String,
      text: String,
      kinds: Seq[ConnectorKind] = ConnectorKind.BuiltIn
  ): Either[NonEmptyChain[ConfigError], Loaded[Source]] = {
    def located(problem: Problem): ConfigError =
      ConfigError(file, Option(problem.field).filter(_ != "the file"), problem.problem)

    SafeYaml.parse(text) match {
      case Left(refusal) => Left(NonEmptyChain.one(ConfigError(file, None, refusal.message)))
      case Right(json) =>
        read(json, kinds).toEither.leftMap(_.map(located)).flatMap { case (source, kind) =>
          NonEmptyChain
            .fromChain(rules(source, kind).map(located))
            .toLeft(Loaded(source, warnings(source).map(located).toVector))
        }
    }
  }

  /** What is worth a second look in a source that is valid: its connector's, and its load's. */
  def warnings(source: Source): Seq[Problem] =
    source.connector.warnings ++ Load.warnings(source.load)

  // -------------------------------------------------------------------------------------------
  // The file, field by field
  // -------------------------------------------------------------------------------------------

  private def read(json: Json, kinds: Seq[ConnectorKind]): Result[(Source, ConnectorKind)] =
    Read.document(json) { top =>
      (
        top.required("id")(_.text(SourceId.parse)),
        top.orElse("enabled", true)(_.boolean),
        top.optional("owner")(_.text(owner)),
        top.required("connector")(_.obj(connector(kinds))),
        top.required("load")(_.obj(load)),
        top.orElse("keys", Vector.empty[SqlIdentifier])(_.list(_.text(SqlIdentifier.parse))),
        top.optional("deletes")(_.obj(deletes)),
        top.orElse("schema", SchemaPolicy.Default)(_.obj(schema)),
        top.orElse("columns", Vector.empty[(String, ColumnSpec)])(_.entries(column)),
        top.orElse("quality", Quality.Default)(
          _.obj(
            _.orElse("max_rejected_ratio", Quality.Default.maxRejectedRatio)(_.ratio)
              .map(Quality.apply)
          )
        ),
        top.required("targets")(_.obj(targets)),
        top.optional("freshness_sla")(_.duration(1.second, Durations.Max)),
        top.orElse("quarantine", QuarantinePolicy.Default)(
          _.obj(
            _.orElse("retention", QuarantinePolicy.Default.retention)(
              _.duration(1.second, Durations.Max)
            ).map(QuarantinePolicy.apply)
          )
        )
      ).mapN {
        (
            id,
            enabled,
            owner,
            connector,
            load,
            keys,
            deletes,
            schema,
            columns,
            quality,
            targets,
            sla,
            quarantine
        ) =>
          val (config, kind) = connector
          (
            Source(
              id,
              enabled,
              owner,
              config,
              load,
              keys,
              deletes,
              schema,
              SortedMap.from(columns),
              quality,
              targets,
              sla,
              quarantine
            ),
            kind
          )
      }
    }

  private def owner(text: String): Either[String, String] =
    if (text.isEmpty || text.length > 100) Left("must be 1 to 100 characters")
    else
      Unwritten
        .firstOutside(text, c => c >= 0x20 && c < 0x7f)
        .fold[Either[String, String]](Right(text)) { case (codePoint, position) =>
          Left(s"has ${Unwritten.describe(codePoint)} at position $position: it is printable ASCII")
        }

  private def connector(
      kinds: Seq[ConnectorKind]
  )(section: Obj): Result[(ConnectorConfig, ConnectorKind)] =
    section
      .required("type")(_.oneOf(kinds.map(kind => kind.name -> kind): _*))
      // Without its kind the other fields of the section cannot be told from mistakes.
      .leftMap { problems => section.restUnjudged(); problems }
      .andThen(kind => kind.read(section).map(_ -> kind))

  private def load(fields: Obj): Result[Load] = {
    val watermark = fields.optional("watermark")(_.obj { w =>
      (
        w.required("column")(_.text(SqlIdentifier.parse)),
        w.orElse("lookback", Duration.Zero)(_.duration(Duration.Zero, Durations.Max)),
        w.orElse("safety_margin", Duration.Zero)(_.duration(Duration.Zero, Durations.Max)),
        w.optional("start")(_.text(Timestamps.parse))
      ).mapN(Load.Watermark.apply)
    })
    val range = fields.optional("max_batch_range")(_.duration(1.second, Durations.Max))
    val mode = fields.required("mode")(_.oneOf(Load.Mode.All.map(mode => mode.name -> mode): _*))

    (mode, watermark, range).tupled.andThen {
      case (Load.Mode.Incremental, Some(watermark), range) =>
        Read.valid(Load.Incremental(watermark, range))
      case (Load.Mode.Incremental, None, _) =>
        Read.invalid(
          fields.path("watermark"),
          "is missing: an incremental load goes by a column that only grows"
        )
      case (other, watermark, range) =>
        val whole: Load = if (other == Load.Mode.Full) Load.Full else Load.NewFiles
        val misplaced = Chain.fromSeq(
          Seq(watermark.map(_ => "watermark"), range.map(_ => "max_batch_range")).flatten.map {
            name =>
              Problem(
                fields.path(name),
                s"is for mode incremental alone, and mode is ${other.name}"
              )
          }
        )
        NonEmptyChain.fromChain(misplaced).fold(Read.valid(whole))(_.invalid)
    }
  }

  private def deletes(fields: Obj): Result[Deletes] = {
    val column = fields.optional("column")(_.text(SqlIdentifier.parse))
    val strategy =
      fields.required("strategy")(_.oneOf("key_reconciliation" -> false, "deleted_flag" -> true))
    (strategy, column).tupled.andThen {
      case (true, Some(column)) => Read.valid(Deletes.DeletedFlag(column))
      case (true, None) =>
        Read.invalid(
          fields.path("column"),
          "is missing: deleted_flag needs the column that marks a deleted row"
        )
      case (false, Some(_)) =>
        Read.invalid(fields.path("column"), "is for the strategy deleted_flag alone")
      case (false, None) => Read.valid(Deletes.KeyReconciliation)
    }
  }

  private def schema(fields: Obj): Result[SchemaPolicy] = {
    import SchemaPolicy._
    (
      fields.orElse("on_new_column", Default.onNewColumn)(
        _.oneOf(OnNewColumn.All.map(v => v.name -> v): _*)
      ),
      fields.orElse("on_missing_column", Default.onMissingColumn)(
        _.oneOf(OnMissingColumn.All.map(v => v.name -> v): _*)
      ),
      fields.orElse("on_type_change", Default.onTypeChange)(
        _.oneOf(OnTypeChange.All.map(v => v.name -> v): _*)
      ),
      fields.orElse("renames", Vector.empty[(String, SqlIdentifier)])(_.entries(rename))
    ).mapN((added, missing, changed, renames) =>
      SchemaPolicy(added, missing, changed, SortedMap.from(renames))
    )
  }

  private def rename(old: String, to: Node): Result[(String, SqlIdentifier)] =
    (ofTheSource(old, to), to.text(SqlIdentifier.parse)).mapN((old, to) => old -> to)

  /**
   * The name of a column as its source writes it, as the old name of a rename takes it (ADR-0025,
   * as built P9.8): any text, as a header of a file or a database may name a column, with a tab,
   * a line feed or a carriage return, which a table of Delta cannot have and a rename is the way
   * out of. No other character that is not written: nothing that a person reading it would not
   * see, nor a NUL, which the snapshot of a configuration cannot keep.
   */
  private def ofTheSource(name: String, at: Node): Result[String] = {
    def taken(codePoint: Int): Boolean =
      Text.isWritten(codePoint) || codePoint == '\t' || codePoint == '\n' || codePoint == '\r'
    val characters = name.codePointCount(0, name.length)
    if (name.isEmpty) at.fail("is under a name that is empty")
    else
      Unwritten.firstOutside(name, taken) match {
        case Some((codePoint, position)) =>
          at.fail(
            s"is under a name that has ${Unwritten.describe(codePoint)} at position $position: " +
              "a name of a column of the source may have a tab, a line feed or a carriage " +
              "return, and no other character that is not written"
          )
        case None if characters > SchemaPolicy.MaxNameOfTheSource =>
          at.fail(
            s"is under a name of $characters characters, and a name of a column of the source " +
              s"is ${SchemaPolicy.MaxNameOfTheSource} at most"
          )
        case None => Read.valid(name)
      }
  }

  private def column(name: String, spec: Node): Result[(String, ColumnSpec)] =
    (
      named(name, spec),
      spec.obj { fields =>
        (
          fields.optional("pii")(_.text(ColumnSpec.tag)),
          fields.orElse("silver", (Option.empty[ColumnSpec.Mask], Option.empty[SilverType]))(
            _.obj(inSilver)
          ),
          fields.orElse("statistics", false)(_.boolean)
        ).mapN { case (pii, (mask, kind), statistics) => ColumnSpec(pii, mask, kind, statistics) }
      }
    ).mapN((name, spec) => name.value -> spec)

  /** What a source says of a column in Silver: its mask, and its type with its format. */
  private def inSilver(silver: Obj): Result[(Option[ColumnSpec.Mask], Option[SilverType])] = {
    val mask = silver.optional("mask")(_.oneOf(ColumnSpec.Mask.All.map(m => m.name -> m): _*))
    val kind = silver.optional("type")(_.text(SilverType.parse))
    val format = silver.optional("format")(_.text(TemporalFormat.parse))
    (mask, kind, format).tupled.andThen {
      case (mask, kind, None) => Read.valid(mask -> kind)
      case (mask, Some(kind), Some(format)) =>
        SilverType
          .formatted(kind, format)
          .fold[Result[(Option[ColumnSpec.Mask], Option[SilverType])]](
            Read.invalid(
              silver.path("format"),
              s"is for the types date and timestamp alone, and ${silver.path("type")} is $kind"
            )
          )(formatted => Read.valid(mask -> Some(formatted)))
      case (_, None, Some(_)) =>
        Read.invalid(
          silver.path("format"),
          s"is set, and ${silver.path("type")} is not: a format says how the text of a date " +
            "or of a timestamp is read"
        )
    }
  }

  /** A key of a mapping that is the name of a column. */
  private def named(name: String, at: Node): Result[SqlIdentifier] =
    SqlIdentifier.parse(name).fold(reason => at.fail(s"is under a name that $reason"), Read.valid)

  private def targets(fields: Obj): Result[Targets] =
    (
      fields.required("bronze")(
        _.obj(_.required("table")(_.text(RelativePath.parse)).map(Targets.Bronze))
      ),
      fields.optional("silver")(_.obj { silver =>
        (
          silver.required("table")(_.text(RelativePath.parse)),
          silver.orElse("partition_by", Vector.empty[SqlIdentifier])(
            _.list(_.text(SqlIdentifier.parse))
          ),
          silver.orElse("columns", Targets.Silver.Columns.All: Targets.Silver.Columns)(
            _.oneOf(Targets.Silver.Columns.Values.map(v => v.name -> v): _*)
          )
        ).mapN(Targets.Silver.apply)
      })
    ).mapN(Targets.apply)

  // -------------------------------------------------------------------------------------------
  // What is about more than one field of a source
  // -------------------------------------------------------------------------------------------

  private def rules(source: Source, kind: ConnectorKind): Chain[Problem] = {
    val silver = source.targets.silver
    val bronze = source.targets.bronze.table.segments

    def repeated(field: String, names: Vector[SqlIdentifier]): Seq[Problem] =
      names.zipWithIndex.collect {
        case (name, index) if names.indexOf(name) < index =>
          Problem(
            s"$field[$index]",
            s"is $name again: it is $field[${names.indexOf(name)}] already"
          )
      }

    Chain.fromSeq(
      Seq(
        Option.when(!kind.loads(source.load.mode))(
          Problem(
            "load.mode",
            s"is ${source.load.mode.name}, and a connector of type ${kind.name} loads by " +
              kind.loads.toSeq.map(_.name).sorted.mkString(" or ")
          )
        ),
        Option.when(silver.nonEmpty && source.keys.isEmpty)(
          Problem(
            "keys",
            "is empty, and targets.silver needs the columns that tell one row from another to merge by"
          )
        ),
        silver
          .filter(s => s.table.segments.startsWith(bronze) || bronze.startsWith(s.table.segments))
          .map { _ =>
            Problem(
              "targets.silver.table",
              "is the Bronze table, or inside it, or around it: each layer has a table of its own"
            )
          },
        source.deletes.collect {
          case Deletes.KeyReconciliation if source.load.mode != Load.Mode.Incremental =>
            Problem(
              "deletes.strategy",
              s"is key_reconciliation, which is for incremental loads, and load.mode is ${source.load.mode.name}"
            )
        },
        source.deletes.filter(_ => silver.isEmpty).map { _ =>
          Problem(
            "deletes",
            "is set, and there is no targets.silver: deletes are marked in Silver (ADR-0009)"
          )
        }
      ).flatten ++
        // Every column that is masked, not the first alone: a file's mistakes are all said.
        source.columns.toSeq.flatMap { case (name, spec) =>
          spec.mask.filter(_ => silver.isEmpty).map { _ =>
            Problem(
              s"columns.$name.silver.mask",
              "is set, and there is no targets.silver to mask it in"
            )
          } ++ spec.silverType.filter(_ => silver.isEmpty).map { _ =>
            Problem(
              s"columns.$name.silver.type",
              "is set, and there is no targets.silver for the column to have it in"
            )
          }
        } ++ repeated("keys", source.keys) ++
        silver.toSeq.flatMap(s => repeated("targets.silver.partition_by", s.partitionBy)) ++
        engineColumns(source) ++
        statisticsOf(source) ++
        watermarkOf(source) ++
        silver.toSeq.flatMap(inSilver(source, _)) ++
        renamesOf(source) ++
        source.connector.rules(source.load)
    )
  }

  /**
   * A column that keeps statistics is none that the source says is of a person, or hides
   * (ADR-0035): the least and greatest value of a column in a file are two values of it, written
   * in the log of the table as they are, in Bronze and in Silver, where no mask reaches them.
   */
  private def statisticsOf(source: Source): Seq[Problem] =
    source.columns.toSeq.sortBy(_._1).collect {
      case (name, spec) if spec.statistics && spec.personal =>
        val why = spec.pii
          .map(kind => s"the column holds personal data (columns.$name.pii is $kind)")
          .getOrElse(s"Silver hides the column (columns.$name.silver.mask)")
        Problem(
          s"columns.$name.statistics",
          s"is true, and $why: a table writes the least and greatest value of a column that " +
            "keeps statistics in its log, for each of its files, as they are"
        )
    }

  /**
   * The watermark column is none that the source says is of a person (ADR-0035). Its value is
   * the order of a row, which the engine keeps as it is in a column of its own, in Bronze and
   * in Silver, whatever is said of the column that it came in: with the statistics of a column
   * of the engine, and under no mask. A column said to be of a person would be there all the
   * same, and an erasure of a row would leave it in the log of its tables.
   *
   * A mask of the column is refused apart: by what Silver needs of it (`inSilver`), and where
   * there is no Silver by there being none.
   */
  private def watermarkOf(source: Source): Seq[Problem] = source.load match {
    case Load.Incremental(watermark, _) =>
      val column = watermark.column
      // As the source names it, and as Bronze does under a rename, which `columns` goes by.
      val names = Set(column.value, SchemaPolicy.nameInBronze(source.schema.renames, column.value))
        .map(SchemaPolicy.caseAside)
      for {
        (name, spec) <- source.columns.toSeq.sortBy(_._1)
        if names(SchemaPolicy.caseAside(name))
        kind <- spec.pii
      } yield Problem(
        s"columns.$name.pii",
        s"is $kind, and $column is the watermark column (load.watermark.column): the engine " +
          "keeps its value as it is in a column of its own, the order of a row " +
          s"(${EngineColumns.SourceOrder}), with its least and its greatest in the log of the " +
          "table for each file, in Bronze and in Silver. The mark would hide nothing of it: " +
          "take it from the column, or give the source another watermark column"
      )
    case _ => Nil
  }

  /**
   * The columns of the engine where a column of the source goes (`EngineColumns`): a key that
   * is the engine's column says nothing of the row, and a column of the source by one of those
   * names would be two columns of one name in a table. `_source_id` is what a table that
   * several sources merge into is partitioned by, and is right there, written as the engine
   * writes it.
   *
   * The old name of a rename is the source's, and may be one of them: renaming is the way out
   * for a source that has such a column (P9).
   */
  private def engineColumns(source: Source): Seq[Problem] = {
    def engines(field: String, name: String): Option[Problem] =
      EngineColumns.refused(field, name)

    def named(field: String, names: Vector[SqlIdentifier]): Seq[Problem] =
      names.zipWithIndex.flatMap { case (name, index) => engines(s"$field[$index]", name.value) }

    val partitions = source.targets.silver.toVector.flatMap(_.partitionBy.zipWithIndex).flatMap {
      case (name, _) if name.value == EngineColumns.SourceId => None
      case (name, index) if EngineColumns.reserved(name.value).contains(EngineColumns.SourceId) =>
        Some(
          Problem(
            s"targets.silver.partition_by[$index]",
            s"is ${name.value}, which is the engine's ${EngineColumns.SourceId}: it is written " +
              "as the engine writes it"
          )
        )
      case (name, index) => engines(s"targets.silver.partition_by[$index]", name.value)
    }

    named("keys", source.keys) ++
      (source.load match {
        case Load.Incremental(watermark, _) =>
          engines("load.watermark.column", watermark.column.value)
        case _ => None
      }) ++
      source.deletes.collect { case Deletes.DeletedFlag(column) => column }.flatMap { column =>
        engines("deletes.column", column.value)
      } ++
      source.columns.keys.flatMap(name => engines(s"columns.$name", name)) ++
      source.schema.renames.toSeq.flatMap { case (old, to) =>
        engines(Read.pathOf("schema.renames", old), to.value)
      } ++ partitions
  }

  /**
   * What Silver needs of the columns that a source names (ADR-0028 §8, §10, §11).
   *
   *  - '''A key has something in it, and the watermark column is as its source wrote it.'''
   *    `redact` leaves nothing in a column, and a key with nothing tells no row from another;
   *    the value of the watermark column is the order of a row, which Silver keeps as it is.
   *    A key under `hmac` is a key still.
   *  - '''The column that marks a deleted row is a boolean, a date or a timestamp in Silver.'''
   *    Only what a source declares is known here: a column that declares no type has that of
   *    Bronze, which a run sees.
   *  - '''Two columns do not come to one name, nor to a name of the engine's''' (`SilverName`).
   *    Of the columns that the file names, as the rules above: the rest are seen by a run.
   *  - '''A table has the columns that it is partitioned by''': where Silver takes the columns
   *    that are declared, those are among them.
   *
   * A name of the configuration is matched with another case aside, as Spark and Delta tell
   * columns apart.
   */
  private def inSilver(source: Source, silver: Targets.Silver): Seq[Problem] = {
    import SchemaPolicy.caseAside
    def is(one: String, other: SqlIdentifier): Boolean = caseAside(one) == caseAside(other.value)

    val watermark = source.load match {
      case Load.Incremental(watermark, _) => Some(watermark.column)
      case _ => None
    }
    val flag = source.deletes.collect { case Deletes.DeletedFlag(column) => column }

    val masks = source.columns.toSeq.flatMap { case (name, spec) =>
      val at = s"columns.$name.silver.mask"
      spec.mask.toSeq.flatMap { mask =>
        source.keys.zipWithIndex.collectFirst {
          case (key, index) if is(name, key) && mask == ColumnSpec.Mask.Redact =>
            Problem(
              at,
              s"is redact, and $key is a key (keys[$index]): a key with nothing in it tells " +
                "no row from another. A key may be under hmac, which gives the same text for " +
                "the same value"
            )
        } ++ watermark.filter(is(name, _)).map { column =>
          Problem(
            at,
            s"is ${mask.name}, and $column is the watermark column (load.watermark.column): " +
              "its value is the order of a row in Silver, which is kept as it is"
          )
        }
      }
    }

    val marks = for {
      column <- flag.toSeq
      (name, spec) <- source.columns.toSeq
      if is(name, column)
      kind <- spec.silverType
      if !(kind == SilverType.Bool || SilverType.ofTheTable(kind) == SilverType.Date(None) ||
        SilverType.ofTheTable(kind) == SilverType.Timestamp(None))
    } yield Problem(
      s"columns.$name.silver.type",
      s"is $kind, and $column is the column that marks a deleted row (deletes.column): in " +
        "Silver it is a boolean, which marks by true, or a date or a timestamp, which marks " +
        "by having a value"
    )

    // Every column of Bronze that the file names, with where it names it.
    val named: Seq[(String, String)] =
      source.keys.zipWithIndex.map { case (key, index) => s"keys[$index]" -> key.value } ++
        watermark.map(column => "load.watermark.column" -> column.value) ++
        flag.map(column => "deletes.column" -> column.value) ++
        source.columns.keys.map(name => s"columns.$name" -> name) ++
        source.schema.renames.toSeq.map { case (old, to) =>
          Read.pathOf("schema.renames", old) -> to.value
        } ++
        silver.partitionBy.zipWithIndex.collect {
          case (column, index) if column.value != EngineColumns.SourceId =>
            s"targets.silver.partition_by[$index]" -> column.value
        }

    val names = named.flatMap { case (field, name) =>
      val inSilver = SilverName.of(name)
      // A name that is the engine's as it is written is said already, with the columns of Bronze.
      val engines = EngineColumns
        .reserved(inSilver)
        .filter(_ => EngineColumns.reserved(name).isEmpty)
        .map { column =>
          Problem(
            field,
            s"is $name, which is $column in Silver: a column that the engine adds to every " +
              "row, and not one of the source. A source that has a column of that name " +
              "renames it (schema.renames)"
          )
        }
      val another = named.collectFirst {
        case (where, other)
            if caseAside(other) != caseAside(name) && SilverName.of(other) == inSilver =>
          Problem(
            field,
            s"is $name, which is $inSilver in Silver, and so is $other ($where): two columns " +
              "of one name. One of them is given another name in Bronze (schema.renames)"
          )
      }
      engines.toSeq ++ another
    }.distinct

    val taken =
      if (silver.columns != Targets.Silver.Columns.Declared) Nil
      else
        silver.partitionBy.zipWithIndex.collect {
          case (column, index)
              if column.value != EngineColumns.SourceId &&
                !source.keys.exists(key => is(column.value, key)) &&
                !source.columns.keys.exists(is(_, column)) =>
            Problem(
              s"targets.silver.partition_by[$index]",
              s"is $column, which is neither a key nor a column under columns, and " +
                "targets.silver.columns is declared: Silver would not take the column that " +
                "its table is partitioned by"
            )
        }

    // A value of a column that partitions a table is in the name of a directory of the table
    // and in every commit of its log that adds or removes a file there: a mask of the column
    // hides the values of before from neither, and no erasure takes one from them
    // (ADR-0035). By the name of the column case aside, as Delta tells columns apart.
    val personal = silver.partitionBy.zipWithIndex.flatMap { case (column, index) =>
      source.columns.collectFirst {
        case (name, spec) if is(name, column) && (spec.pii.nonEmpty || spec.mask.nonEmpty) =>
          val why = spec.pii
            .map(kind => s"holds personal data (columns.$name.pii is $kind)")
            .getOrElse(s"is masked in Silver (columns.$name.silver.mask)")
          Problem(
            s"targets.silver.partition_by[$index]",
            s"is $column, which $why: the values of a column that partitions a table are in " +
              "the names of its directories and in its log, which a mask does not hide and " +
              "an erasure does not reach. Partition by a column that says nothing of a " +
              "person. A table that is partitioned so already is written again, and until it " +
              "is no command takes this configuration, erase among them: give " +
              "targets.silver.partition_by its new columns, reset the source in Silver and " +
              s"run it there (reset-state --source ${source.id} --layer silver, run --source " +
              s"${source.id} --layer silver), and erase the rows of a person from then on; " +
              "the directories of before are gone with the vacuums of the table after the " +
              "time that it keeps its files for, the first of which deletes their files, and " +
              "each one after it the directories that it finds with nothing in them: two, " +
              "and one more for each column more that the table was partitioned by (vacuum " +
              s"--source ${source.id} --layer silver)"
          )
      }
    }

    masks ++ marks ++ names ++ taken ++ personal
  }

  /**
   * What a rename may give (ADR-0025, as built P9.8).
   *
   *  - '''A name in Bronze that is no old name of another rename''', case aside, as a rename is
   *    matched (`SchemaPolicy.renameOf`), and not the name that the column has. A column is
   *    renamed once, wherever it is renamed: a connector gives some columns their names in Bronze
   *    as it reads them, and the decision renames what it is given again, which renames nothing
   *    twice. A swap of two names is two renames to new ones.
   *  - '''For a column that `columns` says holds personal data or is masked, a new name that
   *    `columns` says so of too''': its values go to the new name, where a mask of a column by its
   *    name would not reach them. Both are looked for in `columns` case aside, as the decision
   *    looks for them and as Delta tells columns apart: `columns.email` says it of a column
   *    `Email` that a rename gives a new name.
   */
  private def renamesOf(source: Source): Seq[Problem] = {
    val renames = source.schema.renames
    // The key of `columns` that says that a column holds personal data or is masked, if one does.
    def personal(name: String): Option[String] =
      source.columns.collectFirst {
        case (key, spec)
            if SchemaPolicy.caseAside(key) == SchemaPolicy.caseAside(name) &&
              (spec.pii.nonEmpty || spec.mask.nonEmpty) =>
          key
      }
    renames.toSeq.flatMap { case (old, to) =>
      val at = Read.pathOf("schema.renames", old)
      val again =
        if (to.value == old)
          Some(Problem(at, "gives the column the name that it has"))
        else
          // Case aside, as a rename is matched (SchemaPolicy.renameOf): a name that a read
          // gives under its rename would be renamed again by the other.
          renames.keys
            .find { other =>
              other != old && SchemaPolicy.caseAside(other) == SchemaPolicy.caseAside(to.value)
            }
            .map { other =>
              Problem(
                at,
                s"gives the name $to, which is${if (other == to.value) "" else ", case aside,"} " +
                  s"the old name of another rename (${Read.pathOf("schema.renames", other)}): a " +
                  "column is renamed once, and a name that a rename gives is not renamed again"
              )
            }
      val unmasked = personal(old).filter(_ => personal(to.value).isEmpty).map { declared =>
        Problem(
          at,
          s"gives $to to a column that columns.$declared says holds personal data or is " +
            s"masked, and columns does not say so of $to: its values would be where no mask " +
            s"of a column reaches them. columns.$to says what columns.$declared says"
        )
      }
      again.toSeq ++ unmasked
    }
  }
}
