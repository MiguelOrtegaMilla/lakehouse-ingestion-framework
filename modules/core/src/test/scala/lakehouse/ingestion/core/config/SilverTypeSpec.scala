package lakehouse.ingestion.core.config

import java.time.format.DateTimeFormatter

import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The type that Silver gives a column, and the format of the text of a date or of a timestamp
 * (ADR-0028 §10): two closed lists, each refused here with what is wrong in it, with no data.
 */
final class SilverTypeSpec extends AnyFunSuite with Matchers with EitherValues {

  import SilverType._

  test("a type is one of eight, as a file writes it") {
    Seq(
      "string" -> Text,
      "boolean" -> Bool,
      "int" -> Int32,
      "long" -> Int64,
      "double" -> Float64,
      "decimal(12,2)" -> Decimal(12, 2),
      "date" -> Date(None),
      "timestamp" -> Timestamp(None)
    ).foreach { case (written, kind) =>
      withClue(written) {
        SilverType.parse(written).value shouldBe kind
        kind.name shouldBe written
        kind.toString shouldBe written
      }
    }
  }

  test("a type is no type as Spark or a database writes it, and no expression") {
    val refused = "must be one of string, boolean, int, long, double, decimal(p,s), date, timestamp"
    Seq(
      "String",
      "INT",
      "integer",
      "bigint",
      "float",
      "varchar(10)",
      "timestamp_ntz",
      "array<int>",
      "struct<a:int>",
      "cast(x as int)",
      "decimal(12)",
      "decimal(12,2,1)",
      "decimal(-1,0)",
      "numeric(12,2)",
      " int",
      ""
    ).foreach(written => withClue(written)(SilverType.parse(written).left.value shouldBe refused))
  }

  test("a decimal says how many digits it has, 1 to 38, and how many are after the point") {
    SilverType.parse("decimal(38,38)").value shouldBe Decimal(38, 38)
    SilverType.parse("decimal(1,0)").value shouldBe Decimal(1, 0)
    // Written with spaces, it is the same type, and is written back one way.
    SilverType.parse("decimal( 12 , 2 )").value shouldBe Decimal(12, 2)
    Decimal(12, 2).name shouldBe "decimal(12,2)"

    SilverType.parse("decimal").left.value shouldBe
      "is decimal with no precision and no scale: it says both, as decimal(12,2)"
    SilverType.parse("decimal(0,0)").left.value shouldBe
      "has a precision of 0, and a decimal has 1 to 38 digits"
    SilverType.parse("decimal(39,2)").left.value shouldBe
      "has a precision of 39, and a decimal has 1 to 38 digits"
    SilverType.parse("decimal(5,6)").left.value shouldBe
      "has a scale of 6, which is more than its 5 digits"
  }

  test("a format is of a date or of a timestamp, and of no other type") {
    val format = TemporalFormat.parse("dd/MM/yyyy").value

    SilverType.formatted(Date(None), format) shouldBe Some(Date(Some(format)))
    SilverType.formatted(Timestamp(None), format) shouldBe Some(Timestamp(Some(format)))
    Seq(Text, Bool, Int32, Int64, Float64, Decimal(12, 2)).foreach { kind =>
      withClue(kind)(SilverType.formatted(kind, format) shouldBe None)
    }
    SilverType.formatOf(Date(Some(format))) shouldBe Some(format)
    SilverType.formatOf(Date(None)) shouldBe None
    SilverType.formatOf(Int32) shouldBe None
    // The name of a type is its type: the format is said beside it.
    Date(Some(format)).name shouldBe "date"
  }

  test("the type of a column of a table is its type, whatever the format of its text") {
    val spanish = TemporalFormat.parse("dd/MM/yyyy").value
    val american = TemporalFormat.parse("MM/dd/yyyy").value

    SilverType.ofTheTable(Date(Some(spanish))) shouldBe SilverType.ofTheTable(Date(Some(american)))
    SilverType.ofTheTable(Date(Some(spanish))) shouldBe Date(None)
    SilverType.ofTheTable(Timestamp(Some(spanish))) shouldBe Timestamp(None)
    SilverType.ofTheTable(Decimal(12, 2)) shouldBe Decimal(12, 2)
    SilverType.ofTheTable(Decimal(12, 2)) should not be SilverType.ofTheTable(Decimal(12, 3))
  }

  private val Formats = Seq(
    "yyyy-MM-dd",
    "dd/MM/yyyy",
    "d/M/yy",
    "yyyyMMdd",
    "dd.MM.yyyy",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd H:m:s",
    "yyyyMMddHHmmss",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
    "yyyy-MM-dd HH:mm:ssX",
    "yyyy-MM-dd HH:mm:ss xxxxx",
    "MM/dd/yyyy hh:mm:ss a",
    "dd/MM/yyyy 'at' HH'h'mm",
    "yyyy年MM月dd日",
    "dd 'o''clock' MM yyyy"
  )

  test("a format is the fields of a date and of a time, as numbers, and what is between them") {
    Formats.foreach { written =>
      withClue(written) {
        val format = TemporalFormat.parse(written).value
        format.pattern shouldBe written
        format.toString shouldBe written
      }
    }
  }

  test("every format that is taken is a pattern of java.time, which Spark reads one with") {
    Formats.foreach(written => withClue(written)(DateTimeFormatter.ofPattern(written)))
  }

  test("a letter that is no field of numbers is refused, with where it is") {
    def letter(c: Char, at: Int): String =
      s"has the letter $c at position $at, which is no field of a date or of a time here: a " +
        s"letter that is read as it is written goes between quotes, as '$c'"

    TemporalFormat.parse("yyyy-MM-ddTHH:mm:ss").left.value shouldBe letter('T', 11)
    // The names of months and of zones, the day of the week, the week of the year, the era:
    // text of a language, or what a date of numbers does not have.
    Seq(
      "EEE dd/MM/yyyy" -> Some(letter('E', 1)),
      "yyyy-MM-dd z" -> Some(letter('z', 12)),
      "yyyy-MM-dd VV" -> Some(letter('V', 12)),
      "yyyy-MM-dd O" -> Some(letter('O', 12)),
      "yyyy-MM-dd Z" -> Some(letter('Z', 12)),
      "YYYY-MM-dd" -> Some(letter('Y', 1)),
      "yyyy-ww-dd" -> Some(letter('w', 6)),
      "yyyy-DDD" -> Some(letter('D', 6)),
      "G yyyy-MM-dd" -> Some(letter('G', 1)),
      "uuuu-MM-dd" -> Some(letter('u', 1)),
      "yyyy-MM-dd n" -> Some(letter('n', 12))
    ).foreach { case (written, problem) =>
      withClue(written)(problem.foreach(TemporalFormat.parse(written).left.value shouldBe _))
    }
  }

  test("a field is written with as many letters as it has ways to be read") {
    TemporalFormat.parse("dd MMM yyyy").left.value shouldBe
      "has MMM at position 4, and the month is written M or MM"
    TemporalFormat.parse("dd/MM/y").left.value shouldBe
      "has y at position 7, and the year is written yy or yyyy"
    TemporalFormat.parse("dd/MM/yyy").left.value shouldBe
      "has yyy at position 7, and the year is written yy or yyyy"
    TemporalFormat.parse("ddd/MM/yyyy").left.value shouldBe
      "has ddd at position 1, and the day is written d or dd"
    TemporalFormat.parse("yyyy-MM-dd HHH:mm").left.value shouldBe
      "has HHH at position 12, and the hour of the day is written H or HH"
    TemporalFormat.parse("yyyy-MM-dd HH:mm:ss.SSSSSSSSSS").left.value shouldBe
      "has SSSSSSSSSS at position 21, and the fraction of a second is written S to SSSSSSSSS"
    TemporalFormat.parse("yyyy-MM-dd hh:mm aa").left.value shouldBe
      "has aa at position 18, and AM or PM is written a"
    TemporalFormat.parse("yyyy-MM-dd HH:mm XXXXXX").left.value shouldBe
      "has XXXXXX at position 18, and the offset from UTC is written X to XXXXX"
  }

  test("a format has a year, a month and a day, each once, and one way to write the hour") {
    TemporalFormat.parse("MM/dd").left.value shouldBe
      "has no y: a format has the year, as yyyy-MM-dd has"
    TemporalFormat.parse("yyyy-dd").left.value shouldBe
      "has no M: a format has the month, as yyyy-MM-dd has"
    TemporalFormat.parse("yyyy-MM").left.value shouldBe
      "has no d: a format has the day, as yyyy-MM-dd has"
    TemporalFormat.parse("HH:mm:ss").left.value should startWith("has no y")
    TemporalFormat.parse("yyyy-MM-dd yyyy").left.value shouldBe "has the year twice"
    TemporalFormat.parse("yyyy-MM-dd MM").left.value shouldBe "has the month twice"
    TemporalFormat.parse("yyyy-MM-dd HH:mm X x").left.value shouldBe
      "has the offset from UTC twice"
    TemporalFormat.parse("yyyy-MM-dd HH hh a").left.value shouldBe
      "has H and h: the hour is written one way"
    TemporalFormat.parse("yyyy-MM-dd hh:mm").left.value shouldBe
      "has h and no a: an hour up to 12 needs AM or PM beside it"
    TemporalFormat.parse("yyyy-MM-dd HH:mm a").left.value shouldBe
      "has a and no h: AM and PM go with an hour up to 12"
    // The minutes are not the month: mm is one field and MM another.
    TemporalFormat.parse("yyyy-mm-dd").left.value should startWith("has no M")
  }

  test("what java.time keeps for itself, and a quote that is not closed, are refused") {
    Seq('[', ']', '{', '}', '#').foreach { kept =>
      withClue(kept)(
        TemporalFormat.parse(s"yyyy-MM-dd${kept}HH").left.value shouldBe
          s"has $kept at position 11, which a pattern does not read as it is written: it goes " +
          s"between quotes, as '$kept'"
      )
    }
    TemporalFormat.parse("yyyy-MM-dd'['HH']'").value.pattern shouldBe "yyyy-MM-dd'['HH']'"
    TemporalFormat.parse("yyyy-MM-dd'T").left.value shouldBe
      "has a quote at position 11 that is not closed"
    TemporalFormat.parse("yyyy-MM-dd'o''clock").left.value shouldBe
      "has a quote at position 11 that is not closed"
    // A quote written twice is a quote, between quotes and outside them.
    TemporalFormat.parse("yyyy''MM''dd").value.pattern shouldBe "yyyy''MM''dd"
    // What is between quotes is no field: no letter of it is counted.
    TemporalFormat.parse("yyyy-MM-dd'yyyy MMM'").value.pattern shouldBe "yyyy-MM-dd'yyyy MMM'"
  }

  test("a format is not empty, not long, and has nothing that is not written") {
    TemporalFormat.parse("").left.value shouldBe "is empty"
    TemporalFormat.parse("yyyy-MM-dd" + " " * 55).left.value shouldBe
      "is 65 characters long, and a format is 64 at most"
    TemporalFormat.parse("yyyy-MM-dd" + " " * 54).isRight shouldBe true
    TemporalFormat.parse("yyyy-MM-dd\tHH").left.value should startWith("has ")
    TemporalFormat.parse("yyyy-MM-dd\tHH").left.value should include("at position 11")
    TemporalFormat.parse("yyyy-MM-dd\u0000").left.value should include("at position 11")
  }
}
