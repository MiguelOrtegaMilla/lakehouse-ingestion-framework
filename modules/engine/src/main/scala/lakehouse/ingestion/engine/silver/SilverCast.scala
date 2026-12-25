package lakehouse.ingestion.engine.silver

import lakehouse.ingestion.core.config.SilverType
import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{lit, trim, try_to_timestamp, when}
import org.apache.spark.sql.types._

/**
 * How a value of a column of Bronze is given the type that its source declares for it in Silver
 * (`columns.<name>.silver.type`, ADR-0028 §10): a closed table, by the type that the column has
 * in Bronze and the type declared, and no cast of Spark's as it is.
 *
 * '''A value that is there and is no value of the type has nothing after the cast''', which is
 * what sets its row apart (`failed`). Never an error, whatever `spark.sql.ansi.enabled` says, and
 * never another value: a cast of Spark's takes a year alone for its first day, `1.5d` for a
 * number, a number too large for infinity and 12.7 for 12 (`SparkSilverTypesContractSpec`).
 *
 *   - '''From text''', a value is one that is written as its type is: a shape, of ASCII, with
 *     any spaces around it left out, and then the cast of Spark, which gives the value or, out
 *     of the range of the type, nothing.
 *     - A whole number is digits, with a sign or none.
 *     - A decimal and a double are digits with a point or none, and an exponent or none
 *       (`1.5`, `-.5`, `1E+3`). A decimal is rounded to the digits that its type has after the
 *       point, half up, as a database does when it takes one. A double is the nearest that
 *       there is, and never infinity nor what is no number.
 *     - A boolean is `true`, `t`, `yes`, `y` or `1`, or `false`, `f`, `no`, `n` or `0`, in any
 *       case.
 *     - A date is `2026-03-05`, and a timestamp `2026-03-05T10:20:30` or with a space in place
 *       of the `T`, with a fraction of its seconds or none, and `Z` or an offset (`+02`,
 *       `+0200`, `+02:00`) or none, which is UTC; or with no seconds, `2026-03-05T10:20`, and
 *       then with no offset, which Spark reads none of there. Any other way to write one is
 *       said by a format (`TemporalFormat`), which is read as it is written, and by nothing
 *       else.
 *   - '''From a number''', a whole number is one that the type holds, and a number with a
 *     point is a whole number where nothing is after its point (12.0, and not 12.7). A decimal
 *     is rounded to its scale. Nothing is a boolean, a date or a timestamp but what is one or
 *     is written as one: no number is a moment.
 *   - '''A date is the first moment of its day in UTC''', and a timestamp the day that it is
 *     of in UTC. A timestamp with no zone is taken as UTC, as its connector takes it
 *     (ADR-0020).
 *   - '''As text''', a value is written one way: a whole number, a decimal, a boolean, a date.
 *     Not a double nor a timestamp, which are written in more ways than one, nor bytes, nor a
 *     struct, an array or a map.
 *
 * A pair that is not in the table has no cast, and the run of its source is refused before it
 * reads a row (`SilverSchema`).
 */
sealed trait SilverCast {

  /**
   * The value with its type. Nothing where the value is nothing, and where it is no value of
   * the type.
   */
  def of(value: Column): Column

  /**
   * Whether a text that the cast gives a value says that value and no other (`ExactText`). A
   * decimal is rounded to its scale and a double is the nearest that there is: a row is the
   * value that it was given, and a text that names a row, as the key of an erasure does, is to
   * say its value whole. It is asked of a cast from text: any other has no text to be asked of.
   */
  def exactly(text: String): Boolean = true
}

object SilverCast {

  /** The value as it is: Bronze has the type already. */
  private case object Kept extends SilverCast {
    override def of(value: Column): Column = value
  }

  /** A cast that every value of the type has a value after. */
  final private case class Always(to: DataType) extends SilverCast {
    override def of(value: Column): Column = value.cast(to)
  }

  /**
   * A value that is written one way, as text. By `try_cast`, which writes a decimal with no
   * exponent whatever the session says: a cast writes a small one with an exponent where
   * `spark.sql.ansi.enabled` is off (`SparkSilverTypesContractSpec`), and the same value would
   * then have two texts, and two tokens under `hmac`.
   */
  private case object AsText extends SilverCast {
    override def of(value: Column): Column = value.try_cast(StringType)
  }

  /** A cast that gives nothing for a value out of the range of the type. */
  final private case class InRange(to: DataType) extends SilverCast {
    override def of(value: Column): Column = value.try_cast(to)
  }

  /** A number with a point as a whole number: one with nothing after its point, in range. */
  final private case class Whole(from: DataType, to: DataType) extends SilverCast {
    override def of(value: Column): Column = {
      val whole = value.try_cast(to)
      when(whole.try_cast(from) === value, whole)
    }
  }

  /** A text of a shape, by the cast of Spark. */
  final private case class Written(shape: String, to: DataType) extends SilverCast {
    override def of(value: Column): Column = when(value.rlike(shape), value.try_cast(to))
    override def exactly(text: String): Boolean = ExactText.of(to, text)
  }

  /** A text of the shape of a number, as a double that is one. */
  private case object WrittenDouble extends SilverCast {
    override def of(value: Column): Column = {
      val number = value.try_cast(DoubleType)
      // Out of the range of a double, the cast of Spark gives infinity.
      val finite = number =!= lit(Double.PositiveInfinity) &&
        number =!= lit(Double.NegativeInfinity)
      when(value.rlike(Texts.Number) && finite, number)
    }
    override def exactly(text: String): Boolean = ExactText.of(DoubleType, text)
  }

  /** A text read by a format, as a moment and then as the type. */
  final private case class Formatted(pattern: String, to: DataType) extends SilverCast {
    override def of(value: Column): Column =
      try_to_timestamp(trim(value), lit(pattern)).cast(TimestampType).cast(to)
  }

  /**
   * The shapes of a value as text, as `rlike` reads them: ASCII alone, the whole of the text
   * (`\A` to `\z`: a `$` would pass over a line break at its end), any spaces around it.
   */
  private[silver] object Texts {
    private def whole(shape: String): String = s"""\\A *(?:$shape) *\\z"""

    val WholeNumber: String = whole("""[+-]?[0-9]+""")

    // An exponent of three digits at most: no text is a number that takes a day to write out.
    val Number: String = whole("""[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]{1,3})?""")

    val Bool: String = whole("""(?i:true|t|yes|y|1|false|f|no|n|0)""")

    private val Day = """[0-9]{4}-[0-9]{2}-[0-9]{2}"""

    val Date: String = whole(Day)

    // An offset after the seconds alone: Spark reads none after the minutes.
    val Timestamp: String = whole(
      Day + """[T ][0-9]{2}:[0-9]{2}""" +
        """(?::[0-9]{2}(?:\.[0-9]{1,9})?(?:Z|[+-][0-9]{2}(?::?[0-9]{2})?)?)?"""
    )
  }

  /** The cast of a column that Bronze has with its type already: the value as it is. */
  val kept: SilverCast = Kept

  /** The type of Spark that a type of Silver is. */
  def sparkType(kind: SilverType): DataType = kind match {
    case SilverType.Text => StringType
    case SilverType.Bool => BooleanType
    case SilverType.Int32 => IntegerType
    case SilverType.Int64 => LongType
    case SilverType.Float64 => DoubleType
    case SilverType.Decimal(precision, scale) => DecimalType(precision, scale)
    case SilverType.Date(_) => DateType
    case SilverType.Timestamp(_) => TimestampType
  }

  private def isWhole(kind: DataType): Boolean = kind match {
    case ByteType | ShortType | IntegerType | LongType => true
    case _ => false
  }

  private def hasPoint(kind: DataType): Boolean = kind match {
    case FloatType | DoubleType | _: DecimalType => true
    case _ => false
  }

  /**
   * The cast of a column that is of `from` in Bronze to the type that its source declares.
   *
   * @return none where no value of `from` is a value of the type, as this table has it
   */
  def between(from: DataType, to: SilverType): Option[SilverCast] = {
    val target = sparkType(to)
    (from, to) match {
      case (StringType, kind) => Some(written(kind))
      // What follows is of a column that is no text, which no format reads.
      case _ if SilverType.formatOf(to).nonEmpty => None
      case _ if from == target => Some(Kept)
      case (_, SilverType.Text) => Option.when(writtenOneWay(from))(AsText)
      case (_, SilverType.Int32 | SilverType.Int64) if isWhole(from) => Some(InRange(target))
      case (_, SilverType.Int32 | SilverType.Int64) if hasPoint(from) => Some(Whole(from, target))
      case (_, SilverType.Float64) if isWhole(from) || hasPoint(from) => Some(Always(target))
      case (_, _: SilverType.Decimal) if isWhole(from) || hasPoint(from) => Some(InRange(target))
      case (DateType, _: SilverType.Timestamp) => Some(Always(target))
      case (TimestampType | TimestampNTZType, _: SilverType.Timestamp) => Some(Always(target))
      case (TimestampType | TimestampNTZType, _: SilverType.Date) => Some(Always(target))
      case _ => None
    }
  }

  private def written(kind: SilverType): SilverCast = kind match {
    case SilverType.Text => Kept
    case SilverType.Bool => Written(Texts.Bool, BooleanType)
    case SilverType.Int32 => Written(Texts.WholeNumber, IntegerType)
    case SilverType.Int64 => Written(Texts.WholeNumber, LongType)
    case SilverType.Float64 => WrittenDouble
    case SilverType.Decimal(precision, scale) =>
      Written(Texts.Number, DecimalType(precision, scale))
    case SilverType.Date(None) => Written(Texts.Date, DateType)
    case SilverType.Date(Some(format)) => Formatted(format.pattern, DateType)
    case SilverType.Timestamp(None) => Written(Texts.Timestamp, TimestampType)
    case SilverType.Timestamp(Some(format)) => Formatted(format.pattern, TimestampType)
  }

  /**
   * Whether a value of the type is written as text one way, whatever writes it: what `hmac`
   * hashes, and what a column declared `string` is given. A double is `1.0E8` or `100000000.0`
   * by who writes it, and a timestamp is written in the zone of whoever reads it.
   */
  def writtenOneWay(kind: DataType): Boolean = kind match {
    case StringType | BooleanType | DateType | _: DecimalType => true
    case other => isWhole(other)
  }

  /** The text of a value of a type that is written one way (`writtenOneWay`). */
  def asText(value: Column): Column = AsText.of(value)

  /** Whether a value is there and has nothing after its cast: what sets its row apart. */
  def failed(value: Column, typed: Column): Column = value.isNotNull && typed.isNull
}
