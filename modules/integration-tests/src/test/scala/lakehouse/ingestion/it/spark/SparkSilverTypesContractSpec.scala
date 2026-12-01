package lakehouse.ingestion.it.spark

import java.sql.{Date, Timestamp}

import lakehouse.ingestion.core.config.TemporalFormat
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.{AnalysisException, Encoders}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Spark 4.1 does when a value is given a type: with the format of a date or of a time,
 * with a cast from text, and with a cast from a number. The facts that the types of Silver are
 * built on (discovery §17, P10.4; ADR-0028 §10): that Spark reads every format that the
 * configuration takes, that what cannot be read gives nothing and no error, and that a cast of
 * Spark's, as it is, takes for a value much that is none, which is why Silver asks a text for
 * the shape of its type first (`SilverCast`).
 *
 * Every fact is held with `spark.sql.ansi.enabled` on and off, and on values of a column: a
 * literal is folded by the optimizer, which reads `today` in one.
 *
 * Characterisation tests, as those of `SparkNestedTypesContractSpec` are, with no code of the
 * engine in them. An upgrade that changes one of these facts fails here, with the name of the
 * assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class SparkSilverTypesContractSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with LocalSparkSuite {

  /** Each fact, with ANSI on and then off. */
  private def underBoth(facts: => Any): Unit =
    Seq("true", "false").foreach { ansi =>
      spark.conf.set("spark.sql.ansi.enabled", ansi)
      withClue(s"spark.sql.ansi.enabled = $ansi: ")(facts)
    }

  /** A value as a test writes it: a moment as ISO 8601 writes it in UTC, a date as its day. */
  private def shown(value: Any): String = value match {
    case null => "nothing"
    case moment: Timestamp => moment.toInstant.toString
    case day: Date => day.toString
    case other => other.toString
  }

  /** What an expression gives for a text that is the value of a column, `v`. */
  private def ofText(text: String, expression: String): String =
    shown(
      spark
        .createDataset(Seq(text))(Encoders.STRING)
        .toDF("v")
        .selectExpr(expression)
        .collect()
        .head
        .get(0)
    )

  /** What an expression gives for the value of a column `v` that a literal of SQL says. */
  private def ofValue(literal: String, expression: String): String =
    shown(
      spark
        .range(1)
        .selectExpr(s"$literal AS v")
        .localCheckpoint()
        .selectExpr(expression)
        .collect()
        .head
        .get(0)
    )

  private def read(text: String, format: String): String =
    ofText(text, s"try_to_timestamp(v, '${format.replace("'", "\\'")}')")

  private def held(expression: String)(cases: (String, String)*): Unit =
    underBoth {
      cases.foreach { case (text, value) =>
        withClue(s"$expression of '$text': ")(ofText(text, expression) shouldBe value)
      }
    }

  // ---------------------------------------------------------------------------------------------
  // The format of a date or of a time
  // ---------------------------------------------------------------------------------------------

  private val Read = Seq(
    // The year, the month and the day, by each count of their letters.
    ("yyyy-MM-dd", "2020-03-05", "2020-03-05T00:00:00Z"),
    ("yy-MM-dd", "20-03-05", "2020-03-05T00:00:00Z"),
    ("d/M/yyyy", "5/3/2020", "2020-03-05T00:00:00Z"),
    ("d/M/yyyy", "05/03/2020", "2020-03-05T00:00:00Z"),
    ("dd/MM/yyyy", "05/03/2020", "2020-03-05T00:00:00Z"),
    ("yyyyMMdd", "20200305", "2020-03-05T00:00:00Z"),
    // The hour of a day, the minute and the second.
    ("yyyy-MM-dd H:m:s", "2020-03-05 1:2:3", "2020-03-05T01:02:03Z"),
    ("yyyy-MM-dd H:m:s", "2020-03-05 11:22:33", "2020-03-05T11:22:33Z"),
    ("yyyy-MM-dd HH:mm:ss", "2020-03-05 01:02:03", "2020-03-05T01:02:03Z"),
    ("yyyyMMddHHmmss", "20200305102030", "2020-03-05T10:20:30Z"),
    ("yyyy-MM-dd HH", "2020-03-05 10", "2020-03-05T10:00:00Z"),
    // The hour up to 12, with AM or PM.
    ("yyyy-MM-dd h:mm a", "2020-03-05 1:20 PM", "2020-03-05T13:20:00Z"),
    ("yyyy-MM-dd hh:mm a", "2020-03-05 01:20 PM", "2020-03-05T13:20:00Z"),
    ("yyyy-MM-dd hh:mm a", "2020-03-05 12:00 AM", "2020-03-05T00:00:00Z"),
    ("yyyy-MM-dd hh:mm a", "2020-03-05 10:20 pm", "2020-03-05T22:20:00Z"),
    // The fraction of a second, from one letter to nine: to the microsecond.
    ("yyyy-MM-dd HH:mm:ss.S", "2020-03-05 10:20:30.1", "2020-03-05T10:20:30.100Z"),
    ("yyyy-MM-dd HH:mm:ss.SS", "2020-03-05 10:20:30.12", "2020-03-05T10:20:30.120Z"),
    ("yyyy-MM-dd HH:mm:ss.SSS", "2020-03-05 10:20:30.123", "2020-03-05T10:20:30.123Z"),
    ("yyyy-MM-dd HH:mm:ss.SSSS", "2020-03-05 10:20:30.1234", "2020-03-05T10:20:30.123400Z"),
    ("yyyy-MM-dd HH:mm:ss.SSSSS", "2020-03-05 10:20:30.12345", "2020-03-05T10:20:30.123450Z"),
    ("yyyy-MM-dd HH:mm:ss.SSSSSS", "2020-03-05 10:20:30.123456", "2020-03-05T10:20:30.123456Z"),
    ("yyyy-MM-dd HH:mm:ss.SSSSSSS", "2020-03-05 10:20:30.1234567", "2020-03-05T10:20:30.123456Z"),
    (
      "yyyy-MM-dd HH:mm:ss.SSSSSSSS",
      "2020-03-05 10:20:30.12345678",
      "2020-03-05T10:20:30.123456Z"
    ),
    (
      "yyyy-MM-dd HH:mm:ss.SSSSSSSSS",
      "2020-03-05 10:20:30.123456789",
      "2020-03-05T10:20:30.123456Z"
    ),
    // The offset from UTC, by each count of X and of x.
    ("yyyy-MM-dd HH:mm:ssX", "2020-03-05 10:20:30+02", "2020-03-05T08:20:30Z"),
    ("yyyy-MM-dd HH:mm:ssXX", "2020-03-05 10:20:30+0200", "2020-03-05T08:20:30Z"),
    ("yyyy-MM-dd HH:mm:ssXXX", "2020-03-05 10:20:30+02:00", "2020-03-05T08:20:30Z"),
    ("yyyy-MM-dd HH:mm:ssXXXX", "2020-03-05 10:20:30+0200", "2020-03-05T08:20:30Z"),
    ("yyyy-MM-dd HH:mm:ssXXXXX", "2020-03-05 10:20:30+02:00", "2020-03-05T08:20:30Z"),
    ("yyyy-MM-dd HH:mm:ssx", "2020-03-05 10:20:30-05", "2020-03-05T15:20:30Z"),
    ("yyyy-MM-dd HH:mm:ssxx", "2020-03-05 10:20:30-0530", "2020-03-05T15:50:30Z"),
    ("yyyy-MM-dd HH:mm:ssxxx", "2020-03-05 10:20:30-05:30", "2020-03-05T15:50:30Z"),
    ("yyyy-MM-dd HH:mm:ssxxxx", "2020-03-05 10:20:30-0530", "2020-03-05T15:50:30Z"),
    ("yyyy-MM-dd HH:mm:ss xxxxx", "2020-03-05 10:20:30 -05:30", "2020-03-05T15:50:30Z"),
    // What is read as it is written: between quotes, a quote, and what is no letter of ASCII.
    ("yyyy-MM-dd'T'HH:mm:ss", "2020-03-05T10:20:30", "2020-03-05T10:20:30Z"),
    ("dd/MM/yyyy 'at' HH'h'mm", "05/03/2020 at 10h20", "2020-03-05T10:20:00Z"),
    ("dd 'o''clock' MM yyyy", "05 o'clock 03 2020", "2020-03-05T00:00:00Z"),
    ("yyyy''MM''dd", "2020'03'05", "2020-03-05T00:00:00Z"),
    ("yyyy-MM-dd'['HH']'", "2020-03-05[10]", "2020-03-05T10:00:00Z"),
    ("yyyy年MM月dd日", "2020年03月05日", "2020-03-05T00:00:00Z"),
    ("yyyy.MM.dd", "2020.03.05", "2020-03-05T00:00:00Z")
  )

  test("Spark reads every letter, and every count of it, that a format of a source may have") {
    underBoth {
      Read.foreach { case (format, text, moment) =>
        withClue(s"'$text' by $format: ") {
          // The format is one that the configuration takes, as it is written here.
          TemporalFormat.parse(format).value.pattern shouldBe format
          read(text, format) shouldBe moment
        }
      }
    }
    // Every letter that a format may have is in one of them, by every count that it may be.
    val counts = Read
      .flatMap { case (format, _, _) =>
        """([A-Za-z])\1*""".r.findAllIn(format.replaceAll("'[^']*'", "")).map(run => run)
      }
      .map(run => run.head -> run.length)
      .toSet
    val each = Map(
      'y' -> Set(2, 4),
      'M' -> Set(1, 2),
      'd' -> Set(1, 2),
      'H' -> Set(1, 2),
      'h' -> Set(1, 2),
      'm' -> Set(1, 2),
      's' -> Set(1, 2),
      'a' -> Set(1),
      'S' -> (1 to 9).toSet,
      'X' -> (1 to 5).toSet,
      'x' -> (1 to 5).toSet
    )
    each.foreach { case (letter, of) =>
      withClue(letter)(counts.collect { case (`letter`, count) => count } shouldBe of)
    }
  }

  test("a text that is not of its format gives nothing, and no error") {
    underBoth {
      Seq(
        ("yyyy-MM-dd", "2020-3-5"),
        ("yyyy-MM-dd", "20-03-05"),
        ("yyyy-MM-dd", "12020-03-05"),
        ("yyyy-MM-dd", "2020-03-05x"),
        ("yyyy-MM-dd", "2020-03-05 "),
        ("yyyy-MM-dd", " 2020-03-05"),
        ("yyyy-MM-dd", ""),
        ("yyyy-MM-dd", "today"),
        // A day that no month has, an hour that no day has.
        ("yyyy-MM-dd", "2020-02-30"),
        ("yyyy-MM-dd", "2021-02-29"),
        ("yyyy-MM-dd HH:mm:ss", "2020-03-05 24:00:00"),
        ("yyyy-MM-dd HH:mm:ss", "2020-03-05 10:20:60"),
        ("yyyy-MM-dd hh:mm a", "2020-03-05 13:00 PM"),
        ("yyyy-MM-dd hh:mm a", "2020-03-05 00:00 AM"),
        // A field that is not there, and more of the text than the format has.
        ("yyyy-MM-dd HH:mm:ss", "2020-03-05 10:20"),
        ("yyyy-MM-dd HH:mm:ss", "2020-03-05 10:20:30.5"),
        ("yyyy-MM-dd HH:mm:ssX", "2020-03-05 10:20:30"),
        ("yyyyMMdd", "2020035"),
        ("dd/MM/yyyy", "5/3/2020"),
        ("d/M/yy", "5/3/2020"),
        // The digits of another alphabet are no digits of a format.
        ("yyyy-MM-dd", "٢٠٢٠-٠٣-٠٥")
      ).foreach { case (format, text) =>
        withClue(s"'$text' by $format: ")(read(text, format) shouldBe "nothing")
      }
    }
  }

  test("a field of one letter takes two digits, a fraction fewer than its letters and no more") {
    underBoth {
      read("05/03/20", "d/M/yy") shouldBe "2020-03-05T00:00:00Z"
      read("2020-03-05 10:20:30.1", "yyyy-MM-dd HH:mm:ss.SSS") shouldBe "2020-03-05T10:20:30.100Z"
      read("2020-03-05 10:20:30.1234", "yyyy-MM-dd HH:mm:ss.SSS") shouldBe "nothing"
      read("2020-03-05 10:20:30", "yyyy-MM-dd HH:mm:ss.SSS") shouldBe "nothing"
    }
  }

  test("a year of two digits is of this century, and X reads Z where x does not") {
    underBoth {
      read("5/3/99", "d/M/yy") shouldBe "2099-03-05T00:00:00Z"
      read("31/12/00", "d/M/yy") shouldBe "2000-12-31T00:00:00Z"
      read("2020-03-05 10:20:30Z", "yyyy-MM-dd HH:mm:ssX") shouldBe "2020-03-05T10:20:30Z"
      read("2020-03-05 10:20:30Z", "yyyy-MM-dd HH:mm:ssXXX") shouldBe "2020-03-05T10:20:30Z"
      read("2020-03-05 10:20:30Z", "yyyy-MM-dd HH:mm:ssx") shouldBe "nothing"
      read("2020-03-05 10:20:30+00", "yyyy-MM-dd HH:mm:ssx") shouldBe "2020-03-05T10:20:30Z"
      // An offset is written as its letters say, and no other way.
      read("2020-03-05 10:20:30+02", "yyyy-MM-dd HH:mm:ssXX") shouldBe "nothing"
      read("2020-03-05 10:20:30+0200", "yyyy-MM-dd HH:mm:ssXXX") shouldBe "nothing"
    }
  }

  test("a moment that a format read is a date by its day in UTC") {
    underBoth {
      def day(text: String, format: String): String =
        ofText(text, s"CAST(try_to_timestamp(v, '$format') AS date)")

      day("05/03/2020", "dd/MM/yyyy") shouldBe "2020-03-05"
      day("2020-03-05 23:59:59", "yyyy-MM-dd HH:mm:ss") shouldBe "2020-03-05"
      // One written at an offset is of the day that it is in UTC.
      day("2020-03-05 01:00:00+02:00", "yyyy-MM-dd HH:mm:ssXXX") shouldBe "2020-03-04"
      day("5/3/2020", "dd/MM/yyyy") shouldBe "nothing"
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A cast of Spark's from text, as it is: more than a value of the type
  // ---------------------------------------------------------------------------------------------

  test("a cast to a date takes a year alone, a month alone, and anything after a day") {
    held("try_cast(v AS date)")(
      "2020-03-05" -> "2020-03-05",
      "2020" -> "2020-01-01",
      "2020-03" -> "2020-03-01",
      "2020-3-5" -> "2020-03-05",
      "2020-03-05 and more" -> "2020-03-05",
      "2020-03-05T10:00:00" -> "2020-03-05",
      "+2020-03-05" -> "2020-03-05",
      " 2020-03-05 " -> "2020-03-05",
      // What it does not: a day that no month has, digits alone.
      "2020-02-30" -> "nothing",
      "20200305" -> "nothing",
      "" -> "nothing"
    )
  }

  test("a cast to a timestamp takes a date, a year, the name of a zone, and an hour of today") {
    held("try_cast(v AS timestamp)")(
      "2020-03-05 10:00:00" -> "2020-03-05T10:00:00Z",
      "2020-03-05T10:00:00" -> "2020-03-05T10:00:00Z",
      "2020-03-05 10:00" -> "2020-03-05T10:00:00Z",
      "2020-03-05T10:00:00Z" -> "2020-03-05T10:00:00Z",
      "2020-03-05T10:00:00+02" -> "2020-03-05T08:00:00Z",
      "2020-03-05T10:00:00+0200" -> "2020-03-05T08:00:00Z",
      "2020-03-05T10:00:00+02:00" -> "2020-03-05T08:00:00Z",
      "2020-03-05T10:00:00-05:30" -> "2020-03-05T15:30:00Z",
      "2020-03-05 10:00:00.1" -> "2020-03-05T10:00:00.100Z",
      "2020-03-05 10:00:00.123456789" -> "2020-03-05T10:00:00.123456Z",
      " 2020-03-05 10:00:00 " -> "2020-03-05T10:00:00Z",
      // With no seconds, it reads no offset after the minutes.
      "2020-03-05T10:00Z" -> "nothing",
      "2020-03-05T10:00+02:00" -> "nothing",
      "2020-03-05T10:00+02" -> "nothing",
      "2020-03-05T10:00:00.5+02:00" -> "2020-03-05T08:00:00.500Z",
      // More than a moment written whole.
      "2020" -> "2020-01-01T00:00:00Z",
      "2020-03-05" -> "2020-03-05T00:00:00Z",
      "2020-03-05 10:00:00 Europe/Madrid" -> "2020-03-05T09:00:00Z",
      "2020-03-05T10:00:00 UTC" -> "2020-03-05T10:00:00Z",
      // What it does not.
      "2020-03-05 25:00:00" -> "nothing",
      "2020-03-05 10:60:00" -> "nothing",
      "2020-02-30 10:00:00" -> "nothing",
      "2020-03-05 10:00:00 and more" -> "nothing",
      "" -> "nothing"
    )
    // An hour alone is that hour of the day of the run: another value on another day.
    underBoth {
      ofText("10:00:00", "try_cast(v AS timestamp) IS NOT NULL") shouldBe "true"
      ofText("T10:00:00", "try_cast(v AS timestamp) IS NOT NULL") shouldBe "true"
    }
  }

  test("the words that a literal is a date by are no date in a column") {
    held("try_cast(v AS date)")("today" -> "nothing", "epoch" -> "nothing", "now" -> "nothing")
    held("try_cast(v AS timestamp)")("now" -> "nothing", "epoch" -> "nothing")
  }

  test("a cast to a whole number takes digits and a sign, in the range of its type") {
    held("try_cast(v AS int)")(
      "12" -> "12",
      "-12" -> "-12",
      "+5" -> "5",
      "0012" -> "12",
      " 12 " -> "12",
      "\t12\n" -> "12",
      "2147483647" -> "2147483647",
      "2147483648" -> "nothing",
      "12.7" -> "nothing",
      "12.0" -> "nothing",
      "12." -> "nothing",
      "1e3" -> "nothing",
      "0x1A" -> "nothing",
      "1_000" -> "nothing",
      "1,000" -> "nothing",
      "٣" -> "nothing",
      "-" -> "nothing",
      "" -> "nothing"
    )
    held("try_cast(v AS bigint)")(
      "9223372036854775807" -> "9223372036854775807",
      "-9223372036854775808" -> "-9223372036854775808",
      "9223372036854775808" -> "nothing",
      "12L" -> "nothing"
    )
  }

  test("a cast to a double takes the letters of Java, and what is too large as infinity") {
    held("try_cast(v AS double)")(
      "1.5" -> "1.5",
      "-.5" -> "-0.5",
      "1." -> "1.0",
      "1e3" -> "1000.0",
      "1E-3" -> "0.001",
      " 1.5 " -> "1.5",
      // More than a number.
      "1.5d" -> "1.5",
      "1.5f" -> "1.5",
      "0x1p3" -> "8.0",
      "NaN" -> "NaN",
      "Infinity" -> "Infinity",
      "inf" -> "Infinity",
      "-INF" -> "-Infinity",
      // Out of the range of a double: infinity, and nothing; too small: zero.
      "1e400" -> "Infinity",
      "-1e400" -> "-Infinity",
      "1e-400" -> "0.0",
      // What it does not.
      "1,5" -> "nothing",
      "٣.٥" -> "nothing",
      "" -> "nothing"
    )
  }

  test("a cast to a decimal rounds half up to its scale, and takes the digits of any alphabet") {
    held("try_cast(v AS decimal(12,2))")(
      "12.5" -> "12.50",
      "12" -> "12.00",
      "12.344" -> "12.34",
      "12.345" -> "12.35",
      "-12.345" -> "-12.35",
      "1e3" -> "1000.00",
      "1E+3" -> "1000.00",
      "1.2345e2" -> "123.45",
      " 12.5 " -> "12.50",
      ".5" -> "0.50",
      "9999999999.99" -> "9999999999.99",
      // Out of its digits: nothing.
      "9999999999.995" -> "nothing",
      "12345678901.5" -> "nothing",
      "1e400" -> "nothing",
      // More than a number.
      "٣" -> "3.00",
      // What it does not.
      "12,5" -> "nothing",
      "NaN" -> "nothing",
      "1.5d" -> "nothing",
      "" -> "nothing"
    )
  }

  test("a cast to a boolean takes ten words, in any case") {
    held("try_cast(v AS boolean)")(
      "true" -> "true",
      "TRUE" -> "true",
      "t" -> "true",
      "yes" -> "true",
      "Y" -> "true",
      "1" -> "true",
      "false" -> "false",
      "False" -> "false",
      "f" -> "false",
      "no" -> "false",
      "N" -> "false",
      "0" -> "false",
      " true " -> "true",
      "on" -> "nothing",
      "2" -> "nothing",
      "si" -> "nothing",
      "" -> "nothing"
    )
  }

  // ---------------------------------------------------------------------------------------------
  // A cast from a value that has a type
  // ---------------------------------------------------------------------------------------------

  test("a number out of the range of a type gives nothing, and one with a point loses it") {
    underBoth {
      ofValue("3000000000L", "try_cast(v AS int)") shouldBe "nothing"
      ofValue("2147483647L", "try_cast(v AS int)") shouldBe "2147483647"
      ofValue("1e20D", "try_cast(v AS bigint)") shouldBe "nothing"
      ofValue("CAST('NaN' AS double)", "try_cast(v AS int)") shouldBe "nothing"
      ofValue("CAST('Infinity' AS double)", "try_cast(v AS bigint)") shouldBe "nothing"
      // What is after the point is dropped without a word: 12.7 is 12.
      ofValue("12.7D", "try_cast(v AS int)") shouldBe "12"
      ofValue("-12.7D", "try_cast(v AS int)") shouldBe "-12"
      ofValue("12.50BD", "try_cast(v AS bigint)") shouldBe "12"
      // And back, the whole number is another number, which tells the two apart.
      ofValue("12.7D", "try_cast(try_cast(v AS int) AS double) = v") shouldBe "false"
      ofValue("12.0D", "try_cast(try_cast(v AS int) AS double) = v") shouldBe "true"
      ofValue("12.50BD", "try_cast(try_cast(v AS bigint) AS decimal(4,2)) = v") shouldBe "false"
      ofValue("12.00BD", "try_cast(try_cast(v AS bigint) AS decimal(4,2)) = v") shouldBe "true"
    }
  }

  test("a number is a decimal rounded half up to its scale, or nothing out of its digits") {
    underBoth {
      ofValue("12.345BD", "try_cast(v AS decimal(4,2))") shouldBe "12.35"
      ofValue("123.45BD", "try_cast(v AS decimal(4,2))") shouldBe "nothing"
      ofValue("1.005D", "try_cast(v AS decimal(12,2))") shouldBe "1.01"
      ofValue("12L", "try_cast(v AS decimal(12,2))") shouldBe "12.00"
      ofValue("12345678901L", "try_cast(v AS decimal(12,2))") shouldBe "nothing"
      ofValue("CAST('NaN' AS double)", "try_cast(v AS decimal(12,2))") shouldBe "nothing"
      ofValue("CAST('Infinity' AS double)", "try_cast(v AS decimal(12,2))") shouldBe "nothing"
    }
  }

  test("a date is the first moment of its day, and a moment the day that it is of, in UTC") {
    underBoth {
      ofValue("DATE'2020-03-05'", "CAST(v AS timestamp)") shouldBe "2020-03-05T00:00:00Z"
      ofValue("TIMESTAMP'2020-03-05 23:30:00'", "CAST(v AS date)") shouldBe "2020-03-05"
      ofValue("TIMESTAMP_NTZ'2020-03-05 23:30:00'", "CAST(v AS timestamp)") shouldBe
        "2020-03-05T23:30:00Z"
      ofValue("TIMESTAMP_NTZ'2020-03-05 23:30:00'", "CAST(v AS date)") shouldBe "2020-03-05"
    }
  }

  test("a whole number, a decimal, a boolean and a date are written as text one way") {
    underBoth {
      ofValue("12", "CAST(v AS string)") shouldBe "12"
      ofValue("-9223372036854775808L", "CAST(v AS string)") shouldBe "-9223372036854775808"
      ofValue("CAST(7 AS smallint)", "CAST(v AS string)") shouldBe "7"
      ofValue("true", "CAST(v AS string)") shouldBe "true"
      ofValue("DATE'2020-03-05'", "CAST(v AS string)") shouldBe "2020-03-05"
      // A decimal by `try_cast`, which writes it with no exponent, however small or large.
      ofValue("12.50BD", "try_cast(v AS string)") shouldBe "12.50"
      ofValue("-0.50BD", "try_cast(v AS string)") shouldBe "-0.50"
      ofValue("CAST(0.0000001 AS decimal(38,18))", "try_cast(v AS string)") shouldBe
        "0.000000100000000000"
      ofValue("CAST(1e19 AS decimal(38,0))", "try_cast(v AS string)") shouldBe
        "10000000000000000000"
      // And the rest by it as by a cast.
      ofValue("12", "try_cast(v AS string)") shouldBe "12"
      ofValue("true", "try_cast(v AS string)") shouldBe "true"
      ofValue("DATE'2020-03-05'", "try_cast(v AS string)") shouldBe "2020-03-05"
    }
  }

  test("a cast writes a small decimal with an exponent where ANSI is off, and with none on") {
    val small = "CAST(0.0000001 AS decimal(38,18))"
    spark.conf.set("spark.sql.ansi.enabled", "true")
    ofValue(small, "CAST(v AS string)") shouldBe "0.000000100000000000"
    spark.conf.set("spark.sql.ansi.enabled", "false")
    ofValue(small, "CAST(v AS string)") shouldBe "1.00000000000E-7"
  }

  test("a double and a timestamp are written as text in more ways than one") {
    underBoth {
      // As Java writes a double: with an exponent from ten million on.
      ofValue("1234567.0D", "CAST(v AS string)") shouldBe "1234567.0"
      ofValue("100000000.0D", "CAST(v AS string)") shouldBe "1.0E8"
      // The fraction of a timestamp with no zeros at its end, in the zone of the session.
      ofValue("TIMESTAMP'2020-03-05 23:30:00.120'", "CAST(v AS string)") shouldBe
        "2020-03-05 23:30:00.12"
    }
  }

  test("a number is a moment, and a moment a number, to a cast: by the seconds since 1970") {
    underBoth {
      ofValue("12", "try_cast(v AS timestamp)") shouldBe "1970-01-01T00:00:12Z"
      ofValue("TIMESTAMP'2020-03-05 23:30:00'", "try_cast(v AS bigint)") shouldBe "1583451000"
      ofValue("12", "try_cast(v AS boolean)") shouldBe "true"
      ofValue("true", "try_cast(v AS int)") shouldBe "1"
    }
  }

  test("a cast between types that have none is refused before a row is read") {
    underBoth {
      Seq(
        "DATE'2020-03-05'" -> "int",
        "12" -> "date",
        "true" -> "date",
        "TIMESTAMP'2020-03-05 23:30:00'" -> "boolean",
        "named_struct('a', 1)" -> "int",
        "X'CAFE'" -> "int"
      ).foreach { case (literal, kind) =>
        withClue(s"$literal as $kind: ") {
          intercept[AnalysisException](
            ofValue(literal, s"try_cast(v AS $kind)")
          ).getCondition should startWith("DATATYPE_MISMATCH.CAST_WITH")
        }
      }
    }
  }
}
