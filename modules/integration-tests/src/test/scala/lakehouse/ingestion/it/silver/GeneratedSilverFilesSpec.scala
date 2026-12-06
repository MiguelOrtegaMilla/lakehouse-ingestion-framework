package lakehouse.ingestion.it.silver

import java.math.{BigDecimal => JavaDecimal}
import java.net.URI
import java.nio.file.{Files, Paths}
import java.sql.Timestamp
import java.time.Instant

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{EngineColumns, Profile, Source, TableLocation}
import lakehouse.ingestion.core.control.{Layer, Quarantine, Staging}
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.it.ingestion.GeneratedDeliveries
import lakehouse.ingestion.it.support.FileGenerator._
import org.apache.spark.sql.functions.{col, get_json_object}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Files as a producer leaves them, made from a seed (`FileGenerator`), taken to Silver: files
 * with a column more and a column less, of JSON with an amount that is a text, records that
 * cannot be parsed, empty files and files sent twice, in one batch; and a later delivery, which
 * Silver merges as a range. Every batch stages its rows (`silver.staging.from_rows: 0`), and the
 * staging is empty once a run has ended.
 *
 * What Silver is to have is said by the generator, and not read back from Bronze: one row for
 * each key of a record that parses, typed as the configuration says, with nothing where its file
 * lacked the column; a file sent twice is in Bronze twice and in Silver once. The column that
 * the producer added, `channel`, is declared a number in Silver, and the producer writes words
 * in it: each row of a file that has it is set apart into the quarantine of Silver
 * (`failed_cast`), once for each row of Bronze, and has no row in Silver. A record that cannot be
 * parsed never reaches Silver: it is in the quarantine of Bronze.
 */
final class GeneratedSilverFilesSpec
    extends AnyFunSuite
    with Matchers
    with GeneratedDeliveries
    with SilverRunsSuite {

  // Every batch of the suite stages its rows, however few.
  override protected def stagesFrom: Profile.Silver = Profile.Silver(stagingFromRows = 0L)

  /** The types that Silver gives the columns of the files: `channel` a number, which it is not. */
  private val Typed =
    """amount: { silver: { type: "decimal(6,2)" } }, placed_at: { silver: { type: timestamp } }, """ +
      "channel: { silver: { type: int } }"

  private def source(format: String): Source =
    orders(format = format, columns = Typed, rejected = "0.5")

  /** A row of Silver: its key, and its values, typed. */
  private type Kept = (String, Option[String], Option[BigDecimal], Option[Instant], Option[String])

  /** Whether the records of a file have the column that the producer added. */
  private def withChannel(file: Generated): Boolean = file.columns.contains(Added)

  /** What Silver is to have of deliveries: one row for each key, but for those set apart. */
  private def expectedIn(deliveries: Delivery*): Vector[Kept] =
    deliveries
      .flatMap(_.files)
      .filterNot(withChannel)
      .flatMap(_.records)
      .groupBy(_("id"))
      .values
      .map { records =>
        val record = records.last
        (
          record("id"),
          record.get("customer"),
          record.get("amount").map(BigDecimal(_)),
          record.get("placed_at").map(Instant.parse),
          record.get("note")
        )
      }
      .toVector
      .sortBy(_._1)

  /** What the quarantine of Silver is to have: each row of a file with a channel, by its key. */
  private def setApartIn(deliveries: Delivery*): Vector[(String, String, String)] =
    deliveries
      .flatMap(_.files)
      .filter(withChannel)
      .flatMap(file => file.records.map(record => (file.name, "failed_cast", record("id"))))
      .toVector
      .sorted

  private def silverOf(of: Source): Vector[Kept] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select("id", "customer", "amount", "placed_at", "note", "channel")
      .collect()
      .toVector
      .map { row =>
        row.isNullAt(5) shouldBe true
        (
          row.getString(0),
          Option(row.getString(1)),
          Option(row.getAs[JavaDecimal](2)).map(BigDecimal(_)),
          Option(row.getAs[Timestamp](3)).map(_.toInstant),
          Option(row.getString(4))
        )
      }
      .sortBy(_._1)

  private def setApartOf(of: Source): Vector[(String, String, String)] =
    spark.read
      .format("delta")
      .load(silverQuarantine(of).uri)
      .select(
        col(Quarantine.SourceFile),
        col(Quarantine.ErrorTypeColumn),
        get_json_object(col(Quarantine.RawRecord), "$.id")
      )
      .collect()
      .toVector
      .map(row => (row.getString(0).split('/').last, row.getString(1), row.getString(2)))
      .sorted

  /**
   * What the oracle compares is not nothing: rows set apart, rows with a column that their file
   * lacked, the rows of a file of JSON whose amount is a text in Silver, and a file sent twice
   * in Bronze twice and in Silver once.
   */
  private def somethingOfEach(of: Source, delivery: Delivery): Unit = {
    setApartOf(of) should not be empty
    silverOf(of).exists(row =>
      row._2.isEmpty || row._3.isEmpty || row._4.isEmpty || row._5.isEmpty
    ) shouldBe true
    val inSilver = silverOf(of).map(_._1).toSet
    delivery.of(_ == Kind.AmountAsText).flatMap(_.records).map(_("id")).foreach { id =>
      inSilver should contain(id)
    }
    val again = delivery.files.collectFirst {
      case file @ Generated(_, _, _, records, _, Kind.Again(_))
          if records.nonEmpty && !withChannel(file) =>
        records.head("id")
    }
    again.foreach { id =>
      spark.read.format("delta").load(bronze(of).uri).where(col("id") === id).count() shouldBe 2L
      silverOf(of).count(_._1 == id) shouldBe 1
    }
  }

  private def staging(of: Source): TableLocation =
    locator.locate(Staging.table(of.id, Layer.Silver))

  /** One run into Silver, which stages its rows, and leaves its staging empty and with no file. */
  private def intoSilver(of: Source): Unit = {
    ingested(toSilver(of))
    val last = statuses(of).last._1
    SilverPlan.keepsOf(batch(of, last).plan) shouldBe Right(SilverPlan.Keeps.Staged)
    spark.read.format("delta").load(staging(of).uri).count() shouldBe 0L
    Using.resource(Files.list(Paths.get(URI.create(staging(of).uri)))) {
      _.iterator.asScala.map(_.getFileName.toString).filterNot(_.startsWith("_")).toVector
    } shouldBe empty: Unit
  }

  test("JSON: a delivery with a file of every kind, and a later one, are in Silver as written") {
    val orders = source("json")
    val first = deliver(
      51,
      Format.Json,
      Mix(files = 4, added = 2, missing = 2, retyped = 2, corrupt = 4, empty = 2, repeated = 2)
    )
    first.of(_ == Kind.AmountAsText) should not be empty
    first.of(_.isInstanceOf[Kind.Again]) should not be empty
    leave(orders, first)
    ingested(launch(orders))

    intoSilver(orders)

    silverOf(orders) shouldBe expectedIn(first)
    setApartOf(orders) shouldBe setApartIn(first)
    somethingOfEach(orders, first)

    // A later delivery, merged as a range of the versions of Bronze after the first.
    val second = deliver(
      51,
      Format.Json,
      Mix(files = 2, added = 1, missing = 1, corrupt = 1, empty = 1, repeated = 1),
      number = 2
    )
    leave(orders, second)
    ingested(launch(orders))

    intoSilver(orders)

    planOf(orders, 2) shouldBe a[SilverPlan.Range]
    silverOf(orders) shouldBe expectedIn(first, second)
    setApartOf(orders) shouldBe setApartIn(first, second)
    assertLedger(orders)
  }

  test("CSV: a delivery with a column more and one less, and a later one, are in Silver") {
    val orders = source("csv")
    val first =
      deliver(
        52,
        Format.Csv,
        Mix(files = 4, added = 2, missing = 2, corrupt = 4, empty = 2, repeated = 2)
      )
    leave(orders, first)
    ingested(launch(orders))

    intoSilver(orders)

    silverOf(orders) shouldBe expectedIn(first)
    setApartOf(orders) shouldBe setApartIn(first)
    somethingOfEach(orders, first)

    // The producer stops writing one of its columns, and sends a file twice again.
    val second =
      deliver(52, Format.Csv, Mix(files = 0, missing = 3, corrupt = 2, repeated = 1), number = 2)
    leave(orders, second)
    ingested(launch(orders))

    intoSilver(orders)

    silverOf(orders) shouldBe expectedIn(first, second)
    setApartOf(orders) shouldBe setApartIn(first, second)
    assertLedger(orders)
  }
}
