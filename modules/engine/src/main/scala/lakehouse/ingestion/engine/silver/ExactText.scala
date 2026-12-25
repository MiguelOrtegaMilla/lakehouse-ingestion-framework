package lakehouse.ingestion.engine.silver

import scala.util.Try

import org.apache.spark.sql.types._

/**
 * Whether a text says a value of a type and no other: what a cast of Spark does not tell.
 *
 * A cast of a text takes more than a value written whole (`SparkSilverTypesContractSpec`): a
 * number with more digits than a decimal keeps is rounded to its scale, a year alone is the
 * first day of that year, a day with anything after it is that day, and a double is the nearest
 * one to whatever was written. For a value of a row that is what a type is: the row is that
 * value from then on. For a text that '''names''' a row it is not: the key of an erasure that
 * is read as another value names the row of another key (ADR-0035), and nothing says so.
 *
 * So a text is exact, for a type, where the value that the cast gives it is the one that it
 * says, written whole:
 *
 *  - '''a whole number''': digits, with a sign or none;
 *  - '''a decimal''': a number with no digit after those that the type keeps, but zeros. `12.5`
 *    and `12.500` are 12.50 of a scale of two, and `12.345` is not;
 *  - '''a float or a double''': a number that is the one that Java writes that value as, to the
 *    last digit. No infinity, and nothing that is not a number;
 *  - '''a date''': `yyyy-MM-dd`, and no more;
 *  - '''a moment''': its day, its hour and its minutes at the least, with its seconds, a
 *    fraction of six digits at most, and an offset after the seconds or none. A moment with no
 *    zone of its own (`timestamp_ntz`) has no offset;
 *  - '''of any other type''', whatever the cast takes: a text is itself, and a boolean is one
 *    of two.
 *
 * It says nothing of the range of a type, nor of a day that no month has: the cast gives
 * nothing for those, and whoever asks looks at that as well. It errs towards "not exact": a
 * number that Spark reads and Java's decimal does not (`1.5d`, `0x1p3`) is not one here.
 *
 * Spaces around a value are passed over, as a cast passes over them. It is a function of the
 * text alone, with no session.
 */
object ExactText {

  private val Whole = """[+-]?[0-9]+""".r

  private val Day = """[0-9]{4}-[0-9]{2}-[0-9]{2}"""

  private val Date = Day.r

  // To the microsecond, which is what a moment keeps: digits after it are zeros.
  private val Hour = """[T ][0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\.[0-9]{1,6}0{0,3})?"""

  // An offset after the seconds alone, as Spark reads it.
  private val Moment = (Day + Hour + """(?:Z|[+-][0-9]{2}(?::?[0-9]{2})?)?)?""").r

  private val MomentOfNoZone = (Day + Hour + ")?").r

  /**
   * @param kind the type that the text is cast to
   * @param text the text, as it was given
   */
  def of(kind: DataType, text: String): Boolean = {
    // What a cast of Spark passes over at each end: spaces, and what is before them in ASCII.
    val written = text.trim
    kind match {
      case ByteType | ShortType | IntegerType | LongType => Whole.matches(written)
      case decimal: DecimalType =>
        number(written).exists(said =>
          said.signum == 0 || digitsAfterThePoint(said) <= decimal.scale
        )
      case DoubleType =>
        number(written).exists { said =>
          val read = java.lang.Double.parseDouble(written)
          !read.isInfinite && same(said, java.lang.Double.toString(read))
        }
      case FloatType =>
        number(written).exists { said =>
          val read = java.lang.Float.parseFloat(written)
          !read.isInfinite && same(said, java.lang.Float.toString(read))
        }
      case DateType => Date.matches(written)
      case TimestampType => Moment.matches(written)
      case TimestampNTZType => MomentOfNoZone.matches(written)
      case _ => true
    }
  }

  /** The number that a text says, as a decimal of whatever digits: none, for any other text. */
  private def number(written: String): Option[java.math.BigDecimal] =
    Try(new java.math.BigDecimal(written)).toOption

  // Of the number, and not of how it was written: `12.500` has one.
  private def digitsAfterThePoint(said: java.math.BigDecimal): Int = said.stripTrailingZeros.scale

  private def same(said: java.math.BigDecimal, written: String): Boolean =
    number(written).exists(_.compareTo(said) == 0)
}
