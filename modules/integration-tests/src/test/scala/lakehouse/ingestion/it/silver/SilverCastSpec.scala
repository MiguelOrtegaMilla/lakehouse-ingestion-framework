package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{SilverType, TemporalFormat}
import lakehouse.ingestion.engine.silver.SilverCast
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The type that Silver gives a value (`SilverCast`, ADR-0028 §10), by a table of values: what
 * is a value of each type, from text and from a value that has a type already, and what is
 * none, which has nothing after its cast and sets its row apart. Each with
 * `spark.sql.ansi.enabled` on and off, on rows in memory.
 *
 * What a cast of Spark's would have made of the values that are refused here is in
 * `SparkSilverTypesContractSpec`.
 */
final class SilverCastSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with LocalSparkSuite {

  import SilverType._

  private def underBoth(facts: => Any): Unit =
    Seq("true", "false").foreach { ansi =>
      spark.conf.set("spark.sql.ansi.enabled", ansi)
      withClue(s"spark.sql.ansi.enabled = $ansi: ")(facts)
    }

  private def shown(value: Any): String = value match {
    case null => "nothing"
    case moment: java.sql.Timestamp => moment.toInstant.toString
    case day: java.sql.Date => day.toString
    case other => other.toString
  }

  private def format(pattern: String): Option[TemporalFormat] =
    Some(TemporalFormat.parse(pattern).value)

  /** Each text as the type, by the cast of a column that is text in Bronze. */
  private def fromText(to: SilverType)(cases: (String, String)*): Unit = {
    val cast = SilverCast.between(StringType, to).getOrElse(fail(s"no cast from text to $to"))
    underBoth {
      val typed = spark
        .createDataset(cases.map(_._1))(Encoders.STRING)
        .toDF("v")
        .select(
          col("v"),
          cast.of(col("v")).as("typed"),
          SilverCast.failed(col("v"), cast.of(col("v")))
        )
      typed.schema("typed").dataType shouldBe SilverCast.sparkType(to)
      val given =
        typed.collect().map(row => (row.getString(0), shown(row.get(1)), row.getBoolean(2)))

      given.map(row => row._1 -> row._2).toSeq shouldBe cases
      // A value that is there fails where it has nothing after, and nowhere else.
      given.foreach { case (text, value, failed) =>
        withClue(s"'$text': ")(failed shouldBe (value == "nothing"))
      }
    }
  }

  /** The value that a literal of SQL says, of a type of Bronze, as the type declared. */
  private def fromValue(to: SilverType)(cases: (String, String)*): Unit =
    underBoth {
      cases.foreach { case (literal, value) =>
        val bronze = spark.range(1).selectExpr(s"$literal AS v").localCheckpoint()
        val from = bronze.schema("v").dataType
        withClue(s"$literal, ${from.simpleString}, as $to: ") {
          val cast = SilverCast.between(from, to).getOrElse(fail("no cast"))
          val typed = bronze.select(cast.of(col("v")).as("typed"))
          typed.schema("typed").dataType shouldBe SilverCast.sparkType(to)
          shown(typed.collect().head.get(0)) shouldBe value
        }
      }
    }

  // ---------------------------------------------------------------------------------------------
  // From text
  // ---------------------------------------------------------------------------------------------

  test("a text that is declared a string is kept as it is, spaces and all") {
    fromText(Text)("abc" -> "abc", " a b " -> " a b ", "" -> "", "12" -> "12")
    SilverCast.between(StringType, Text) shouldBe Some(SilverCast.kept)
  }

  test("a whole number is digits and a sign, in the range of its type") {
    fromText(Int32)(
      "12" -> "12",
      "-12" -> "-12",
      "+5" -> "5",
      "0012" -> "12",
      " 12 " -> "12",
      "2147483647" -> "2147483647",
      "-2147483648" -> "-2147483648",
      "2147483648" -> "nothing",
      "12.0" -> "nothing",
      "12." -> "nothing",
      "1e3" -> "nothing",
      "0x1A" -> "nothing",
      "1,000" -> "nothing",
      "1 000" -> "nothing",
      "٣" -> "nothing",
      "-" -> "nothing",
      // Spaces around a value are left out, and nothing else that is not written.
      "\t12" -> "nothing",
      "12\n" -> "nothing",
      " " -> "nothing",
      "" -> "nothing"
    )
    fromText(Int64)(
      "2147483648" -> "2147483648",
      "9223372036854775807" -> "9223372036854775807",
      "-9223372036854775808" -> "-9223372036854775808",
      "9223372036854775808" -> "nothing",
      "12L" -> "nothing"
    )
  }

  test("a double is a number as it is written, and never infinity nor what is no number") {
    fromText(Float64)(
      "1.5" -> "1.5",
      "-.5" -> "-0.5",
      "1." -> "1.0",
      "12" -> "12.0",
      "1e3" -> "1000.0",
      "1E-3" -> "0.001",
      "+1.5e+2" -> "150.0",
      " 1.5 " -> "1.5",
      // Too small for a double is the nearest that there is, which is zero.
      "1e-400" -> "0.0",
      // Too large is none: the cast of Spark gives infinity.
      "1e400" -> "nothing",
      "-1e400" -> "nothing",
      "1e999" -> "nothing",
      "1e1000" -> "nothing",
      // What a cast of Spark takes, and is no number written.
      "1.5d" -> "nothing",
      "1.5f" -> "nothing",
      "0x1p3" -> "nothing",
      "NaN" -> "nothing",
      "Infinity" -> "nothing",
      "-inf" -> "nothing",
      "1,5" -> "nothing",
      "1.5.2" -> "nothing",
      "." -> "nothing",
      "e3" -> "nothing",
      "٣.٥" -> "nothing",
      "" -> "nothing"
    )
  }

  test("a decimal is a number rounded half up to its scale, within its digits") {
    fromText(Decimal(12, 2))(
      "12.5" -> "12.50",
      "12" -> "12.00",
      "-0.5" -> "-0.50",
      ".5" -> "0.50",
      "12.344" -> "12.34",
      "12.345" -> "12.35",
      "-12.345" -> "-12.35",
      "1E+3" -> "1000.00",
      "1.2345e2" -> "123.45",
      " 12.5 " -> "12.50",
      "9999999999.99" -> "9999999999.99",
      "9999999999.995" -> "nothing",
      "12345678901" -> "nothing",
      "1e400" -> "nothing",
      // The digits of another alphabet, which a cast of Spark takes.
      "٣" -> "nothing",
      "12,5" -> "nothing",
      "1.5d" -> "nothing",
      "NaN" -> "nothing",
      "" -> "nothing"
    )
    fromText(Decimal(38, 0))(
      "99999999999999999999999999999999999999" -> "99999999999999999999999999999999999999",
      "999999999999999999999999999999999999990" -> "nothing",
      "0.4" -> "0",
      "0.5" -> "1"
    )
  }

  test("a boolean is one of ten words, in any case") {
    fromText(Bool)(
      "true" -> "true",
      "TRUE" -> "true",
      "t" -> "true",
      "Yes" -> "true",
      "y" -> "true",
      "1" -> "true",
      "false" -> "false",
      "False" -> "false",
      "F" -> "false",
      "no" -> "false",
      "n" -> "false",
      "0" -> "false",
      " true " -> "true",
      "true\n" -> "nothing",
      "on" -> "nothing",
      "2" -> "nothing",
      "01" -> "nothing",
      "si" -> "nothing",
      "" -> "nothing"
    )
  }

  test("a date with no format is a day as ISO 8601 writes it, and nothing more") {
    fromText(Date(None))(
      "2020-03-05" -> "2020-03-05",
      "2020-02-29" -> "2020-02-29",
      " 2020-03-05 " -> "2020-03-05",
      "0001-01-01" -> "0001-01-01",
      // A day that no month has.
      "2020-02-30" -> "nothing",
      "2021-02-29" -> "nothing",
      "2020-13-01" -> "nothing",
      // What a cast of Spark takes for a date.
      "2020" -> "nothing",
      "2020-03" -> "nothing",
      "2020-3-5" -> "nothing",
      "+2020-03-05" -> "nothing",
      "2020-03-05T10:00:00" -> "nothing",
      "2020-03-05 and more" -> "nothing",
      "today" -> "nothing",
      "epoch" -> "nothing",
      "20200305" -> "nothing",
      "05/03/2020" -> "nothing",
      "" -> "nothing"
    )
  }

  test(
    "a timestamp with no format is a moment as ISO 8601 writes it, in UTC where it says no zone"
  ) {
    fromText(Timestamp(None))(
      "2020-03-05T10:20:30" -> "2020-03-05T10:20:30Z",
      "2020-03-05 10:20:30" -> "2020-03-05T10:20:30Z",
      "2020-03-05T10:20" -> "2020-03-05T10:20:00Z",
      "2020-03-05T10:20:30.5" -> "2020-03-05T10:20:30.500Z",
      "2020-03-05T10:20:30.123456" -> "2020-03-05T10:20:30.123456Z",
      // To the microsecond: what is after it is left out.
      "2020-03-05T10:20:30.123456789" -> "2020-03-05T10:20:30.123456Z",
      "2020-03-05T10:20:30Z" -> "2020-03-05T10:20:30Z",
      "2020-03-05T10:20:30+02" -> "2020-03-05T08:20:30Z",
      "2020-03-05T10:20:30+0200" -> "2020-03-05T08:20:30Z",
      "2020-03-05T10:20:30+02:00" -> "2020-03-05T08:20:30Z",
      "2020-03-05T10:20:30.5-05:30" -> "2020-03-05T15:50:30.500Z",
      "2020-03-05T00:30:00+02:00" -> "2020-03-04T22:30:00Z",
      " 2020-03-05T10:20:30 " -> "2020-03-05T10:20:30Z",
      // An hour that no day has, a day that no month has.
      "2020-03-05T24:00:00" -> "nothing",
      "2020-03-05T10:60:00" -> "nothing",
      "2020-02-30T10:20:30" -> "nothing",
      // What a cast of Spark takes for a moment: a part of one, a zone by its name, an hour
      // of the day of the run.
      "2020-03-05" -> "nothing",
      "2020" -> "nothing",
      "10:20:30" -> "nothing",
      "T10:20:30" -> "nothing",
      "now" -> "nothing",
      "2020-03-05T10:20:30 UTC" -> "nothing",
      "2020-03-05 10:20:30 Europe/Madrid" -> "nothing",
      "2020-03-05T10:20:30.1234567890" -> "nothing",
      // With no seconds there is no offset: Spark reads none after the minutes.
      "2020-03-05T10:20Z" -> "nothing",
      "2020-03-05T10:20+02:00" -> "nothing",
      "2020-03-05T10" -> "nothing",
      "2020-3-5 10:20:30" -> "nothing",
      "" -> "nothing"
    )
  }

  test("a date and a timestamp with a format are read by it, and by nothing else") {
    fromText(Date(format("dd/MM/yyyy")))(
      "05/03/2020" -> "2020-03-05",
      " 05/03/2020 " -> "2020-03-05",
      "5/3/2020" -> "nothing",
      "30/02/2020" -> "nothing",
      // As ISO 8601 writes it, it is not as the format says.
      "2020-03-05" -> "nothing",
      "05/03/2020 10:00" -> "nothing",
      "" -> "nothing"
    )
    fromText(Timestamp(format("dd/MM/yyyy HH:mm:ssXXX")))(
      "05/03/2020 10:20:30+02:00" -> "2020-03-05T08:20:30Z",
      "05/03/2020 10:20:30Z" -> "2020-03-05T10:20:30Z",
      "05/03/2020 10:20:30" -> "nothing",
      "2020-03-05T10:20:30Z" -> "nothing"
    )
    fromText(Timestamp(format("yyyyMMddHHmmss")))(
      "20200305102030" -> "2020-03-05T10:20:30Z",
      "2020030510203" -> "nothing"
    )
    // A date by a format with an hour is the day of its moment, in UTC.
    fromText(Date(format("yyyy-MM-dd HH:mm:ssXXX")))(
      "2020-03-05 23:59:59Z" -> "2020-03-05",
      "2020-03-05 01:00:00+02:00" -> "2020-03-04"
    )
  }

  // ---------------------------------------------------------------------------------------------
  // From a value that has a type
  // ---------------------------------------------------------------------------------------------

  test("a column that has the type declared is kept as it is") {
    Seq(
      StringType -> Text,
      BooleanType -> Bool,
      IntegerType -> Int32,
      LongType -> Int64,
      DoubleType -> Float64,
      DecimalType(12, 2) -> Decimal(12, 2),
      DateType -> Date(None),
      TimestampType -> Timestamp(None)
    ).foreach { case (from, to) =>
      withClue(to)(SilverCast.between(from, to) shouldBe Some(SilverCast.kept))
    }
    SilverCast.between(DecimalType(12, 2), Decimal(12, 3)) should not be Some(SilverCast.kept)
  }

  test("a whole number is a whole number of another size where it is in its range") {
    fromValue(Int64)("12" -> "12", "CAST(7 AS smallint)" -> "7", "CAST(-7 AS tinyint)" -> "-7")
    fromValue(Int32)(
      "2147483647L" -> "2147483647",
      "3000000000L" -> "nothing",
      "CAST(7 AS smallint)" -> "7"
    )
  }

  test("a number with a point is a whole number where nothing is after its point") {
    fromValue(Int64)(
      "12.0D" -> "12",
      "-3.0D" -> "-3",
      "12.7D" -> "nothing",
      "0.5D" -> "nothing",
      "1e20D" -> "nothing",
      "CAST('NaN' AS double)" -> "nothing",
      "CAST('Infinity' AS double)" -> "nothing",
      "CAST(12.0 AS float)" -> "12",
      "CAST(12.5 AS float)" -> "nothing",
      "12.00BD" -> "12",
      "12.50BD" -> "nothing",
      "CAST(1e19 AS decimal(20,0))" -> "nothing",
      "CAST(123456789012345678 AS decimal(20,0))" -> "123456789012345678"
    )
    fromValue(Int32)("12.0D" -> "12", "3e9D" -> "nothing", "12.50BD" -> "nothing")
  }

  test("a number is a double, and a decimal rounded to its scale, or nothing out of its digits") {
    fromValue(Float64)(
      "12" -> "12.0",
      "12L" -> "12.0",
      "12.50BD" -> "12.5",
      "CAST(0.5 AS float)" -> "0.5"
    )
    fromValue(Decimal(4, 2))(
      "12" -> "12.00",
      "123" -> "nothing",
      "12.345BD" -> "12.35",
      "123.45BD" -> "nothing",
      "1.005D" -> "1.01",
      "CAST('NaN' AS double)" -> "nothing",
      "CAST('Infinity' AS double)" -> "nothing"
    )
  }

  test("a date is the first moment of its day in UTC, and a moment the day that it is of") {
    fromValue(Timestamp(None))(
      "DATE'2020-03-05'" -> "2020-03-05T00:00:00Z",
      "TIMESTAMP_NTZ'2020-03-05 23:30:00'" -> "2020-03-05T23:30:00Z"
    )
    fromValue(Date(None))(
      "TIMESTAMP'2020-03-05 23:30:00'" -> "2020-03-05",
      "TIMESTAMP_NTZ'2020-03-05 23:30:00'" -> "2020-03-05"
    )
  }

  test("a value that is written one way is text as it is written") {
    fromValue(Text)(
      "12" -> "12",
      "-9223372036854775808L" -> "-9223372036854775808",
      "CAST(7 AS smallint)" -> "7",
      "true" -> "true",
      "DATE'2020-03-05'" -> "2020-03-05",
      "12.50BD" -> "12.50",
      // With no exponent, whatever the session says of ANSI.
      "CAST(0.0000001 AS decimal(38,18))" -> "0.000000100000000000"
    )
  }

  test("nothing stays nothing, and is no failure of a cast") {
    underBoth {
      val bronze = spark.sql("SELECT CAST(NULL AS string) AS text, CAST(NULL AS double) AS number")
      Seq("text" -> Int32, "text" -> Date(format("dd/MM/yyyy")), "number" -> Int64).foreach {
        case (column, to) =>
          val cast = SilverCast.between(bronze.schema(column).dataType, to).get
          val row = bronze
            .select(cast.of(col(column)), SilverCast.failed(col(column), cast.of(col(column))))
            .collect()
            .head
          withClue(s"$column as $to: ")((row.get(0), row.getBoolean(1)) shouldBe ((null, false)))
      }
    }
  }

  test("what is no value of a type, whatever it holds, has no cast") {
    val struct = StructType(Seq(StructField("a", StringType)))
    Seq[(DataType, SilverType)](
      // No number is a boolean, a date or a moment, and none of those a number.
      IntegerType -> Bool,
      BooleanType -> Int32,
      LongType -> Timestamp(None),
      LongType -> Date(None),
      DoubleType -> Timestamp(None),
      TimestampType -> Int64,
      DateType -> Int32,
      DateType -> Bool,
      TimestampType -> Bool,
      BooleanType -> Date(None),
      // What is written as text in more ways than one.
      DoubleType -> Text,
      FloatType -> Text,
      TimestampType -> Text,
      TimestampNTZType -> Text,
      BinaryType -> Text,
      ArrayType(StringType) -> Text,
      MapType(StringType, StringType) -> Text,
      struct -> Text,
      // Nor is a struct, an array, a map or bytes anything else.
      struct -> Int32,
      ArrayType(IntegerType) -> Int32,
      BinaryType -> Int64,
      // A format is of how a text is read.
      DateType -> Date(format("dd/MM/yyyy")),
      TimestampType -> Timestamp(format("yyyy-MM-dd HH:mm:ss")),
      TimestampType -> Date(format("dd/MM/yyyy"))
    ).foreach { case (from, to) =>
      withClue(s"${from.simpleString} as $to: ")(SilverCast.between(from, to) shouldBe None)
    }
  }

  test("a value is written as text one way, or its type is not") {
    Seq(
      StringType,
      BooleanType,
      DateType,
      ByteType,
      ShortType,
      IntegerType,
      LongType,
      DecimalType(38, 18)
    )
      .foreach(kind => withClue(kind)(SilverCast.writtenOneWay(kind) shouldBe true))
    Seq[DataType](
      FloatType,
      DoubleType,
      TimestampType,
      TimestampNTZType,
      BinaryType,
      ArrayType(StringType),
      MapType(StringType, StringType),
      StructType(Seq(StructField("a", StringType)))
    ).foreach(kind => withClue(kind)(SilverCast.writtenOneWay(kind) shouldBe false))
  }
}
