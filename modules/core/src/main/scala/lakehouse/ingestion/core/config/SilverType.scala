package lakehouse.ingestion.core.config

import java.time.format.DateTimeFormatter

import scala.annotation.tailrec
import scala.util.Try

import lakehouse.ingestion.core.Text

/**
 * The type that Silver gives a column of its source (`columns.<name>.silver.type`, ADR-0028
 * §10). A column that declares none keeps the type that it has in Bronze.
 *
 * The list is closed, and written in words of its own: not a type as Spark writes it, which
 * would be a language in the configuration, and no expression. What a value needs beyond a type
 * and a format is a rule of whoever uses the data.
 *
 * @param name as a file writes it
 */
sealed abstract class SilverType(val name: String) {
  override def toString: String = name
}

object SilverType {

  case object Text extends SilverType("string")

  case object Bool extends SilverType("boolean")

  /** A whole number of 32 bits. */
  case object Int32 extends SilverType("int")

  /** A whole number of 64 bits. */
  case object Int64 extends SilverType("long")

  case object Float64 extends SilverType("double")

  /**
   * @param precision how many digits a value has, 1 to 38
   * @param scale how many of them are after the point
   */
  final case class Decimal(precision: Int, scale: Int)
      extends SilverType(s"decimal($precision,$scale)")

  /** @param format how its text is written, where it is not written as ISO 8601 writes a date */
  final case class Date(format: Option[TemporalFormat]) extends SilverType("date")

  /** @param format how its text is written, where it is not written as ISO 8601 writes a moment */
  final case class Timestamp(format: Option[TemporalFormat]) extends SilverType("timestamp")

  val MaxPrecision = 38

  /** The types as an error lists them. */
  val Written: Seq[String] =
    Seq("string", "boolean", "int", "long", "double", "decimal(p,s)", "date", "timestamp")

  private val Plain: Map[String, SilverType] =
    Seq(Text, Bool, Int32, Int64, Float64, Date(None), Timestamp(None))
      .map(kind => kind.name -> kind)
      .toMap

  private val OfDecimal = """decimal\(\s*(\d{1,9})\s*,\s*(\d{1,9})\s*\)""".r

  /** `Left` says what is wrong, to follow the name of the field. */
  def parse(text: String): Either[String, SilverType] = text match {
    case OfDecimal(precision, scale) =>
      val (p, s) = (precision.toInt, scale.toInt)
      if (p < 1 || p > MaxPrecision)
        Left(s"has a precision of $p, and a decimal has 1 to $MaxPrecision digits")
      else if (s > p)
        Left(s"has a scale of $s, which is more than its $p digits")
      else Right(Decimal(p, s))
    case "decimal" =>
      Left("is decimal with no precision and no scale: it says both, as decimal(12,2)")
    case other => Plain.get(other).toRight(s"must be one of ${Written.mkString(", ")}")
  }

  /**
   * The type with the format of its text, for the two that have one.
   *
   * @return `None` for a type whose text has no format
   */
  def formatted(kind: SilverType, format: TemporalFormat): Option[SilverType] = kind match {
    case Date(_) => Some(Date(Some(format)))
    case Timestamp(_) => Some(Timestamp(Some(format)))
    case _ => None
  }

  /** The format that a type has, if it is one that may have one and does. */
  def formatOf(kind: SilverType): Option[TemporalFormat] = kind match {
    case Date(format) => format
    case Timestamp(format) => format
    case _ => None
  }

  /**
   * The type as a table has it: the format is of how the text of a source is read, and two
   * sources that write their dates in two ways give one column of dates.
   */
  def ofTheTable(kind: SilverType): SilverType = kind match {
    case Date(_) => Date(None)
    case Timestamp(_) => Timestamp(None)
    case other => other
  }
}

/**
 * How the text of a date or of a timestamp is written (`columns.<name>.silver.format`), as
 * `dd/MM/yyyy` or `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`.
 *
 * A pattern of numbers, and of nothing else: the year, the month, the day, the hour, the
 * minute, the second and its fraction, `AM` or `PM`, and an offset from UTC. No name of a
 * month and no name of a zone, which are text of a language: a source that writes those is read
 * as text. The letters are those of `java.time`, which Spark reads a pattern with, and fewer of
 * them, so that a pattern is refused here, with no data, and not when a run reads its first
 * row.
 *
 *  - `yyyy` or `yy` (a year of two digits is of this century), `M` or `MM`, `d` or `dd`;
 *  - `H` or `HH` for the hour of a day, or `h` or `hh` with `a`, for `AM` and `PM`;
 *  - `m` or `mm`, `s` or `ss`, and `S` to `SSSSSSSSS` for the fraction of a second;
 *  - `X` to `XXXXX` or `x` to `xxxxx` for the offset, as `java.time` reads them (`X` takes `Z`);
 *  - anything that is no letter of ASCII is read as it is written, and a letter that is to be
 *    read as it is written goes between single quotes, as `'T'`. A quote is written twice.
 *
 * A format has a year, a month and a day, each once.
 */
final class TemporalFormat private (val pattern: String) extends AnyVal {
  override def toString: String = pattern
}

object TemporalFormat {

  val MaxLength = 64

  /**
   * @param what what the field is, for an error
   * @param counts how many of its letter a field may be
   * @param written those, as an error says them
   */
  final private case class Field(what: String, counts: Set[Int], written: String)

  private val Fields: Map[Char, Field] = Map(
    'y' -> Field("the year", Set(2, 4), "yy or yyyy"),
    'M' -> Field("the month", Set(1, 2), "M or MM"),
    'd' -> Field("the day", Set(1, 2), "d or dd"),
    'H' -> Field("the hour of the day", Set(1, 2), "H or HH"),
    'h' -> Field("the hour up to 12", Set(1, 2), "h or hh"),
    'm' -> Field("the minute", Set(1, 2), "m or mm"),
    's' -> Field("the second", Set(1, 2), "s or ss"),
    'S' -> Field("the fraction of a second", (1 to 9).toSet, "S to SSSSSSSSS"),
    'a' -> Field("AM or PM", Set(1), "a"),
    'X' -> Field("the offset from UTC", (1 to 5).toSet, "X to XXXXX"),
    'x' -> Field("the offset from UTC", (1 to 5).toSet, "x to xxxxx")
  )

  /** What `java.time` keeps for itself in a pattern, and reads otherwise than as it is written. */
  private val Kept = Set('[', ']', '{', '}', '#')

  private def isAsciiLetter(c: Char): Boolean = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')

  /** `Left` says what is wrong, to follow the name of the field. */
  def parse(text: String): Either[String, TemporalFormat] =
    if (text.isEmpty) Left("is empty")
    else if (text.length > MaxLength)
      Left(s"is ${text.length} characters long, and a format is $MaxLength at most")
    else
      Unwritten.firstOutside(text, Text.isWritten) match {
        case Some((codePoint, position)) =>
          Left(s"has ${Unwritten.describe(codePoint)} at position $position")
        case None => fields(text).flatMap(whole(text, _))
      }

  /**
   * The letters of the fields of a pattern, in their order, or the first thing that is none,
   * with its position counted from one, as every error of the configuration counts.
   */
  private def fields(text: String): Either[String, Vector[Char]] = {
    @tailrec
    def from(index: Int, found: Vector[Char]): Either[String, Vector[Char]] =
      if (index >= text.length) Right(found)
      else
        text.charAt(index) match {
          // A quote written twice is a quote.
          case '\'' if text.startsWith("''", index) => from(index + 2, found)
          case '\'' =>
            closingQuote(text, index + 1) match {
              case -1 => Left(s"has a quote at position ${index + 1} that is not closed")
              case closing => from(closing + 1, found)
            }
          case c if isAsciiLetter(c) =>
            val end = text.indexWhere(_ != c, index) match {
              case -1 => text.length
              case other => other
            }
            Fields.get(c) match {
              case None =>
                Left(
                  s"has the letter $c at position ${index + 1}, which is no field of a date or of " +
                    "a time here: a letter that is read as it is written goes between " +
                    s"quotes, as '$c'"
                )
              case Some(field) if !field.counts(end - index) =>
                Left(
                  s"has ${c.toString * (end - index)} at position ${index + 1}, and ${field.what} " +
                    s"is written ${field.written}"
                )
              case Some(_) => from(end, found :+ c)
            }
          case c if Kept(c) =>
            Left(
              s"has $c at position ${index + 1}, which a pattern does not read as it is written: " +
                s"it goes between quotes, as '$c'"
            )
          case _ => from(index + 1, found)
        }
    from(0, Vector.empty)
  }

  /** Where the quote that closes a quoted text is: one that is not written twice. */
  @tailrec
  private def closingQuote(text: String, from: Int): Int =
    text.indexOf('\'', from) match {
      case -1 => -1
      case at if text.startsWith("''", at) => closingQuote(text, at + 2)
      case at => at
    }

  /** What is about more than one field of a pattern. */
  private def whole(text: String, fields: Vector[Char]): Either[String, TemporalFormat] = {
    def what(c: Char): String = Fields(c).what
    val twice = fields.diff(fields.distinct).headOption
    val missing = Seq('y', 'M', 'd').find(!fields.contains(_))
    val (ofDay, upTo12, marker) =
      (fields.contains('H'), fields.contains('h'), fields.contains('a'))

    if (twice.nonEmpty) Left(s"has ${what(twice.get)} twice")
    else if (fields.contains('X') && fields.contains('x')) Left("has the offset from UTC twice")
    else if (missing.nonEmpty)
      Left(s"has no ${missing.get}: a format has ${what(missing.get)}, as yyyy-MM-dd has")
    else if (ofDay && upTo12) Left("has H and h: the hour is written one way")
    else if (upTo12 && !marker) Left("has h and no a: an hour up to 12 needs AM or PM beside it")
    else if (marker && !upTo12) Left("has a and no h: AM and PM go with an hour up to 12")
    else if (Try(DateTimeFormatter.ofPattern(text)).isFailure)
      Left("is no pattern of a date or of a time")
    else Right(new TemporalFormat(text))
  }
}
