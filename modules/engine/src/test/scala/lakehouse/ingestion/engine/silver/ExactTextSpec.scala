package lakehouse.ingestion.engine.silver

import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Whether a text says a value of a type and no other (`ExactText`), by tables of texts, with no
 * session. The texts are those that a cast of Spark takes for a value, as
 * `SparkSilverTypesContractSpec` has them: the ones that it reads as another value than the one
 * written are not exact, and the ones that it gives nothing for are the cast's to refuse.
 */
final class ExactTextSpec extends AnyFunSuite with Matchers {

  private def exact(kind: DataType)(texts: String*): Unit =
    texts.foreach(text =>
      withClue(s"'$text' as ${kind.simpleString}: ")(ExactText.of(kind, text) shouldBe true)
    )

  private def notExact(kind: DataType)(texts: String*): Unit =
    texts.foreach(text =>
      withClue(s"'$text' as ${kind.simpleString}: ")(ExactText.of(kind, text) shouldBe false)
    )

  test("a whole number is digits and a sign, and no number with a point") {
    Seq(ByteType, ShortType, IntegerType, LongType).foreach { kind =>
      exact(kind)("12", "-12", "+5", "0012", " 12 ", "\t12\n")
      notExact(kind)("12.7", "12.0", "12.", "1e3", "0x1A", "1_000", "1,000", "12L", "-", "")
    }
  }

  test("a decimal has no digit after those that its type keeps, but zeros") {
    val money = DecimalType(12, 2)
    exact(money)("12.35", "12.5", "12", "12.350", "12.3500000", " 12.5 ", ".5", "-0.50", "+7")
    // The same number, written with an exponent.
    exact(money)("1e3", "1E+3", "1.2345e2", "1235e-2")
    // What a cast rounds to another value: half up, to the scale.
    notExact(money)("12.345", "12.344", "-12.345", "12.3549", "0.001", "1.2345e1", "1e-3")
    // Zero, however it is written.
    exact(money)("0", "0.000", "0e-9", "-0.0000")
    // What is no number of digits.
    notExact(money)("12,5", "NaN", "1.5d", "abc", "")
    // A scale of none: a whole number, and one with zeros after its point.
    exact(DecimalType(10, 0))("12", "12.0", "1.2e1")
    notExact(DecimalType(10, 0))("12.5")
  }

  test("a double or a float is the number that Java writes its value as, to the last digit") {
    exact(DoubleType)("1.5", "-.5", "1.", "1e3", "1E-3", " 1.5 ", "0.1", "100", "1.0E8", "-0")
    // The nearest double to it is another number.
    notExact(DoubleType)("0.10000000000000001", "9007199254740993", "1e-400")
    // Infinity, what is no number, and what Java reads and a decimal does not.
    notExact(DoubleType)("1e400", "-1e400", "NaN", "Infinity", "inf", "1.5d", "1.5f", "0x1p3", "")
    exact(FloatType)("1.5", "0.1", "16777216", "100")
    // A float keeps seven digits or so: the nearest to these is another number.
    notExact(FloatType)("0.100000001", "16777217", "1e39", "NaN")
  }

  test("a date is a year, a month and a day, and no more") {
    exact(DateType)("2020-03-05", " 2020-03-05 ")
    notExact(DateType)(
      "2020",
      "2020-03",
      "2020-3-5",
      "2020-03-05 and more",
      "2020-03-05T10:00:00",
      "+2020-03-05",
      "20200305",
      ""
    )
  }

  test("a moment has its day, its hour and its minutes at the least, to the microsecond") {
    exact(TimestampType)(
      "2020-03-05 10:00:00",
      "2020-03-05T10:00:00",
      "2020-03-05 10:00",
      "2020-03-05T10:00:00Z",
      "2020-03-05T10:00:00+02",
      "2020-03-05T10:00:00+0200",
      "2020-03-05T10:00:00+02:00",
      "2020-03-05T10:00:00-05:30",
      "2020-03-05 10:00:00.1",
      "2020-03-05 10:00:00.123456",
      "2020-03-05 10:00:00.123456000",
      "2020-03-05T10:00:00.5+02:00",
      " 2020-03-05 10:00:00 "
    )
    notExact(TimestampType)(
      // A cast takes each as a moment that it does not say whole.
      "2020",
      "2020-03",
      "2020-03-05",
      "10:00:00",
      "T10:00:00",
      "2020-03-05 10:00:00.123456789",
      // The name of a zone is read by the rules of that zone, on the day of the moment.
      "2020-03-05 10:00:00 Europe/Madrid",
      "2020-03-05T10:00:00 UTC",
      // An offset is read after the seconds alone.
      "2020-03-05T10:00Z",
      "2020-03-05 10:00:00 and more",
      ""
    )
  }

  test("a moment with no zone of its own has no offset") {
    exact(TimestampNTZType)("2020-03-05 10:00:00", "2020-03-05T10:00", "2020-03-05 10:00:00.5")
    notExact(TimestampNTZType)("2020-03-05T10:00:00Z", "2020-03-05T10:00:00+02:00", "2020-03-05")
  }

  test("a text is itself, and so is whatever a cast takes of any other type") {
    exact(StringType)("", " x ", "12.345", "2020")
    exact(BooleanType)("yes", "T", "0")
    exact(BinaryType)("abc")
  }
}
