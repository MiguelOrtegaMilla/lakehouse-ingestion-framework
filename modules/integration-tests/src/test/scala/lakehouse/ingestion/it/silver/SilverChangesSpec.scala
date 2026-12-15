package lakehouse.ingestion.it.silver

import java.sql.Timestamp
import java.time.Instant

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.core.config.{EngineColumns, Secret, Source}
import lakehouse.ingestion.core.control.{FailureClass, Quarantine}
import lakehouse.ingestion.engine.connector.ReadResult
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.{MaskKey, SilverChanges, SilverSchema}
import lakehouse.ingestion.it.support.{CapturedLogs, LocalSparkSuite}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a batch of Silver applies to its table, made of rows of Bronze (`SilverChanges`,
 * ADR-0028 §3, §8, §10, §11), by a table of cases: on rows in memory, with no table and no
 * database. The names, the types and the rows that are set apart, the masks and the key that
 * is in no plan, the order of a change, one change for each key, and its kind.
 *
 * The values that `hmac` gives are those of another implementation of HMAC-SHA256
 * (`MaskKeySpec`).
 */
final class SilverChangesSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues
    with LocalSparkSuite {

  import SilverChangesSpec.Image

  private val KeyText = "k" * 32
  private val masks = MaskKey.of(new Secret(KeyText)).value

  /** The column of the rows of a case that says the version of Bronze of each. */
  private val Version = "_commit_version"

  private def underBoth(facts: => Any): Unit =
    Seq("true", "false").foreach { ansi =>
      spark.conf.set("spark.sql.ansi.enabled", ansi)
      withClue(s"spark.sql.ansi.enabled = $ansi: ")(facts)
    }

  private def source(
      keys: String = "order_id",
      load: String = "{ mode: full }",
      deletes: String = "",
      columns: String = "",
      takes: String = ""
  ): Source =
    Source
      .load(
        "shop.orders.yaml",
        s"""id: shop.orders
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "jdbc:postgresql://localhost:5432/shop"
           |    user: shop_ro
           |    password: { secretRef: "env:SHOP_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.orders
           |load: $load
           |keys: [$keys]
           |${if (deletes.isEmpty) "" else s"deletes: { strategy: deleted_flag, column: $deletes }"}
           |${if (columns.isEmpty) "" else s"columns: { $columns }"}
           |targets:
           |  bronze: { table: bronze/shop/orders }
           |  silver: { table: silver/shop/orders${if (takes.isEmpty) ""
          else s", columns: $takes"} }
           |""".stripMargin
      )
      .value
      .value

  private val ByWatermark =
    """{ mode: incremental, watermark: { column: updated_at, safety_margin: 1m } }"""

  private def at(values: Any*)(version: Long): Image = Image(values, version)

  /** A row that whoever read it found no version of Bronze for: of a run that nothing knows. */
  private def unversioned(values: Any*): Image = Image(values, version = null)

  private def moment(text: String): Timestamp = Timestamp.from(Instant.parse(text))

  /** Rows of a table of Bronze, as whoever reads them gives them: with their version. */
  private def bronze(columns: (String, DataType)*)(
      images: Image*
  )(implicit session: SparkSession = spark): DataFrame = {
    val schema = StructType(
      columns.map { case (name, kind) => StructField(name, kind) } ++ Seq(
        StructField(EngineColumns.SourceId, StringType),
        StructField(EngineColumns.SourceFile, StringType),
        StructField(EngineColumns.RunId, StringType),
        StructField(EngineColumns.RescuedData, StringType),
        StructField(Version, LongType)
      )
    )
    val rows = images.map { image =>
      Row.fromSeq(image.values ++ Seq(image.of, image.file, "run-1", null, image.version))
    }
    session.createDataFrame(rows.asJava, schema)
  }

  private def changesOf(
      source: Source,
      images: DataFrame,
      key: Option[MaskKey] = Some(masks),
      snapshots: Option[SilverChanges.Snapshots] = None
  ): SilverChanges = {
    val schema = SilverSchema.of(source, ofBronze(images)).value
    SilverChanges.of(images, Version, source.id, schema, key, snapshots)
  }

  private def ofBronze(images: DataFrame): StructType =
    StructType(images.schema.filterNot(_.name == Version))

  /** Rows as JSON, one a line, in an order of their own: a column with nothing is left out. */
  private def json(rows: DataFrame): Seq[String] = rows.toJSON.collect().toSeq.sorted

  private def counted(changes: SilverChanges): Map[String, Long] = {
    val row = changes.counts.collect().head
    changes.counts.columns.map(name => name -> row.getAs[Long](name)).toMap
  }

  // ---------------------------------------------------------------------------------------------
  // Names, types and masks
  // ---------------------------------------------------------------------------------------------

  test("a row of Bronze is a change with the names, the types and the masks of Silver") {
    val orders = source(
      keys = "OrderId",
      columns = "OrderId: { silver: { type: long } }, " +
        "customerEmail: { pii: email, silver: { mask: hmac } }, " +
        "Amount: { silver: { type: \"decimal(12,2)\" } }, " +
        "placedOn: { silver: { type: date, format: dd/MM/yyyy } }, " +
        "Note: { silver: { mask: redact } }"
    )
    underBoth {
      val images = bronze(
        "OrderId" -> StringType,
        "customerEmail" -> StringType,
        "Amount" -> StringType,
        "placedOn" -> StringType,
        "Note" -> StringType,
        "Units" -> IntegerType,
        "lines.sku" -> ArrayType(StringType)
      )(
        Image(Seq("7", "ana@example.com", "12.345", "05/03/2020", "call back", 3, Seq("a", "b")), 4)
      )
      val changes = changesOf(orders, images).changes

      changes.schema.map(field => field.name -> field.dataType.simpleString) shouldBe Seq(
        "order_id" -> "bigint",
        "customer_email" -> "string",
        "amount" -> "decimal(12,2)",
        "placed_on" -> "date",
        "note" -> "string",
        "units" -> "int",
        // A dot is of the name of a column of Bronze, and no way into a struct.
        "lines_sku" -> "array<string>",
        "_source_id" -> "string",
        "_source_order" -> "timestamp",
        "_bronze_version" -> "bigint",
        "_is_deleted" -> "boolean"
      )
      json(changes) shouldBe Seq(
        """{"order_id":7,""" +
          """"customer_email":"ee715d102aea93a80cf5b2e572a1c65774ea931a0111fe909c21fabc42908c08",""" +
          """"amount":12.35,"placed_on":"2020-03-05","units":3,"lines_sku":["a","b"],""" +
          """"_source_id":"shop.orders","_bronze_version":4,"_is_deleted":false}"""
      )
    }
  }

  test("hmac is of the value as its type writes it, so that a value has one text") {
    // The same customer, as two sources would write it, and the same decimal, date and boolean.
    val images = bronze(
      "order_id" -> LongType,
      "customer" -> StringType,
      "amount" -> StringType,
      "born" -> StringType,
      "vip" -> StringType,
      "nobody" -> StringType
    )(
      at(1L, "42", "12.5", "2020-03-05", "true", null)(1),
      at(2L, " 0042 ", "12.499999", " 2020-03-05", "T", null)(1)
    )
    val changes = changesOf(
      source(columns =
        "customer: { silver: { type: long, mask: hmac } }, " +
          "amount: { silver: { type: \"decimal(12,2)\", mask: hmac } }, " +
          "born: { silver: { type: date, mask: hmac } }, " +
          "vip: { silver: { type: boolean, mask: hmac } }, " +
          "nobody: { silver: { mask: hmac } }"
      ),
      images
    ).changes

    val rows = changes.orderBy("order_id").collect()
    rows.map(_.getAs[String]("customer")).toSeq shouldBe
      Seq.fill(2)("09b9733fee8d8c0058bb9267ee6883b71d107741f7dce72efc707782121c7a49")
    rows.map(_.getAs[String]("amount")).toSeq shouldBe
      Seq.fill(2)("d330fd0e92d510616b592232a6a4c83de2e3032c1156b6a7ac677afce71a4186")
    rows.map(_.getAs[String]("born")).toSeq shouldBe
      Seq.fill(2)("b8ec68726a32e81c968ac3c9defa709a4da070d7733ea6dd2a7764c8042a1f71")
    rows.map(_.getAs[String]("vip")).toSeq shouldBe
      Seq.fill(2)("9eda61121cec7449b4392c3d4772c2bb0f26d0af9c85566385d046727c75c770")
    // Nothing has no text: it stays nothing, and is not the text of nothing.
    rows.map(_.getAs[String]("nobody")).toSeq shouldBe Seq(null, null)
  }

  test("a key under hmac is a key: one row for each, by the value that it hides") {
    val changes = changesOf(
      source(keys = "email", columns = "email: { pii: email, silver: { mask: hmac } }"),
      bronze("email" -> StringType, "plan" -> StringType)(
        at("ana@example.com", "free")(1),
        at("ana@example.com", "paid")(2),
        at("luis@example.com", "free")(2)
      )
    ).changes

    json(changes.select("email", "plan", "_bronze_version")) shouldBe Seq(
      """{"email":"d7730311d486672f76a07fe152fca847ba1401e6b178ced39a3f1644bf83c55a",""" +
        """"plan":"free","_bronze_version":2}""",
      """{"email":"ee715d102aea93a80cf5b2e572a1c65774ea931a0111fe909c21fabc42908c08",""" +
        """"plan":"paid","_bronze_version":2}"""
    )
  }

  test("Silver takes the rows of its source alone, and no column of the engine in Bronze") {
    val changes = changesOf(
      source(),
      bronze("order_id" -> LongType, "note" -> StringType)(
        Image(Seq(1L, "ours"), 1),
        Image(Seq(1L, "theirs"), 2, of = "shop.returns"),
        Image(Seq(2L, "theirs"), 2, of = "shop.returns")
      )
    )

    json(changes.changes) shouldBe Seq(
      """{"order_id":1,"note":"ours","_source_id":"shop.orders","_bronze_version":1,"_is_deleted":false}"""
    )
    counted(changes)(SilverChanges.Counts.Images) shouldBe 1
  }

  test("where Silver takes the columns that are declared, a change has those and the keys") {
    val changes = changesOf(
      source(takes = "declared", columns = "email: { pii: email, silver: { mask: hmac } }"),
      bronze("order_id" -> LongType, "email" -> StringType, "added_by_the_source" -> StringType)(
        at(1L, "ana@example.com", "a national id")(1)
      )
    ).changes

    changes.columns.toSeq shouldBe
      Seq("order_id", "email", "_source_id", "_source_order", "_bronze_version", "_is_deleted")
  }

  // ---------------------------------------------------------------------------------------------
  // The rows that are set apart
  // ---------------------------------------------------------------------------------------------

  test("a row with a value that is no value of its type is set apart, whole, with why") {
    val orders = source(columns =
      "amount: { silver: { type: \"decimal(12,2)\" } }, " +
        "day: { silver: { type: date, format: dd/MM/yyyy } }, " +
        "email: { pii: email, silver: { mask: hmac } }"
    )
    underBoth {
      val images = bronze(
        "order_id" -> LongType,
        "amount" -> StringType,
        "day" -> StringType,
        "email" -> StringType
      )(
        Image(Seq(1L, "12.5", "05/03/2020", "ana@example.com"), 3, "orders-1.csv"),
        Image(Seq(2L, "12,5", "05/03/2020", "luis@example.com"), 3, "orders-1.csv"),
        Image(Seq(3L, "doce", "2020-03-05", "eva@example.com"), 4, "orders-2.csv"),
        // Nothing in a column is no failure of its cast.
        Image(Seq(4L, null, null, null), 4, "orders-2.csv")
      )
      val changes = changesOf(orders, images)

      json(changes.changes.select("order_id")) shouldBe Seq(
        """{"order_id":1}""",
        """{"order_id":4}"""
      )
      changes.setApart.columns.toSeq shouldBe Seq(
        EngineColumns.SourceFile,
        EngineColumns.BronzeVersion,
        ReadResult.ErrorType,
        ReadResult.ErrorDetail,
        ReadResult.Record
      )
      // The row of Bronze whole, with no mask, as Bronze has it; and no value in why.
      json(changes.setApart) shouldBe Seq(
        """{"_source_file":"orders-1.csv","_bronze_version":3,"_error_type":"failed_cast",""" +
          """"_error_detail":"amount as decimal(12,2)","_record":{"order_id":2,"amount":"12,5",""" +
          """"day":"05/03/2020","email":"luis@example.com","_source_id":"shop.orders",""" +
          """"_source_file":"orders-1.csv","_run_id":"run-1"}}""",
        """{"_source_file":"orders-2.csv","_bronze_version":4,"_error_type":"failed_cast",""" +
          """"_error_detail":"amount as decimal(12,2); day as date (dd/MM/yyyy)","_record":""" +
          """{"order_id":3,"amount":"doce","day":"2020-03-05","email":"eva@example.com",""" +
          """"_source_id":"shop.orders","_source_file":"orders-2.csv","_run_id":"run-1"}}"""
      )
      Quarantine.ErrorType.OfSilver should contain(Quarantine.ErrorType.FailedCast)
      counted(changes) shouldBe Map(
        SilverChanges.Counts.Images -> 4,
        SilverChanges.Counts.FailedCast -> 2,
        SilverChanges.Counts.MissingKey -> 0,
        SilverChanges.Counts.WithNoVersion -> 0,
        SilverChanges.Counts.WithNoOrder -> 0,
        SilverChanges.Counts.Changes -> 2,
        SilverChanges.Counts.ChosenFor -> 0,
        SilverChanges.Counts.NotInTheSnapshot -> 0
      )
    }
  }

  test("a row with nothing in a column of its key is set apart, and one whose key fails its cast") {
    val changes = changesOf(
      source(keys = "order_id, line", columns = "line: { silver: { type: int } }"),
      bronze("order_id" -> LongType, "line" -> StringType, "note" -> StringType)(
        at(1L, "1", "a")(1),
        at(null, "1", "no order")(1),
        at(2L, null, "no line")(1),
        at(null, null, "neither")(1),
        // A key that is there and is no value of its type is a failed cast, and no missing key.
        at(3L, "first", "not a line")(1),
        // The two at once are said by the cast, which is what is mended first.
        at(null, "first", "both")(1)
      )
    )

    json(changes.changes.select("order_id", "line")) shouldBe Seq("""{"order_id":1,"line":1}""")
    json(
      changes.setApart.selectExpr("_record.note AS note", "_error_type", "_error_detail")
    ) shouldBe Seq(
      """{"note":"both","_error_type":"failed_cast","_error_detail":"line as int"}""",
      """{"note":"neither","_error_type":"missing_key","_error_detail":"order_id, line"}""",
      """{"note":"no line","_error_type":"missing_key","_error_detail":"line"}""",
      """{"note":"no order","_error_type":"missing_key","_error_detail":"order_id"}""",
      """{"note":"not a line","_error_type":"failed_cast","_error_detail":"line as int"}"""
    )
    counted(changes)(SilverChanges.Counts.FailedCast) shouldBe 2
    counted(changes)(SilverChanges.Counts.MissingKey) shouldBe 3
  }

  test("a row that is set apart is no change of its key: the last that could be taken is") {
    val changes = changesOf(
      source(columns = "amount: { silver: { type: \"decimal(12,2)\" } }"),
      bronze("order_id" -> LongType, "amount" -> StringType)(
        at(1L, "10.00")(5),
        at(1L, "ten")(7)
      )
    )

    json(changes.changes.select("order_id", "amount", "_bronze_version")) shouldBe
      Seq("""{"order_id":1,"amount":10.00,"_bronze_version":5}""")
    json(changes.setApart.select("_bronze_version", "_error_detail")) shouldBe
      Seq("""{"_bronze_version":7,"_error_detail":"amount as decimal(12,2)"}""")
  }

  // ---------------------------------------------------------------------------------------------
  // The order of a change, and one change for each key
  // ---------------------------------------------------------------------------------------------

  private def ordered(images: Image*): SilverChanges =
    changesOf(
      source(load = ByWatermark),
      bronze("order_id" -> LongType, "updated_at" -> TimestampType, "status" -> StringType)(
        images: _*
      )
    )

  private def last(changes: SilverChanges): Seq[String] =
    json(changes.changes.select("order_id", "status", "_source_order", "_bronze_version"))

  test("the change of a key is its last image: by the order of its source, then by the version") {
    val t1 = moment("2026-03-05T10:00:00Z")
    val t2 = moment("2026-03-05T11:00:00.123456Z")
    val changes = ordered(
      // Late data: read after, and older by the clock of its source.
      at(1L, t2, "shipped")(3),
      at(1L, t1, "placed")(8),
      // The same moment, read again: the later version is the later change.
      at(2L, t1, "placed")(3),
      at(2L, t1, "placed, read again")(5),
      // One image.
      at(3L, t1, "placed")(4)
    )

    last(changes) shouldBe Seq(
      """{"order_id":1,"status":"shipped","_source_order":"2026-03-05T11:00:00.123Z","_bronze_version":3}""",
      """{"order_id":2,"status":"placed, read again","_source_order":"2026-03-05T10:00:00.000Z","_bronze_version":5}""",
      """{"order_id":3,"status":"placed","_source_order":"2026-03-05T10:00:00.000Z","_bronze_version":4}"""
    )
    // To the microsecond, as the source has it.
    changes.changes
      .where("order_id = 1")
      .collect()
      .head
      .getAs[Timestamp]("_source_order") shouldBe t2
    counted(changes)(SilverChanges.Counts.Changes) shouldBe 3
    counted(changes)(SilverChanges.Counts.ChosenFor) shouldBe 0
    counted(changes)(SilverChanges.Counts.WithNoOrder) shouldBe 0
  }

  test("an image with nothing in the watermark column is the oldest of its key, and is counted") {
    val t1 = moment("2026-03-05T10:00:00Z")
    val changes = ordered(
      // Before any that has an order, whatever their versions.
      at(1L, null, "of a load of before")(9),
      at(1L, t1, "placed")(2),
      // Among those that have none, the version of Bronze says.
      at(2L, null, "first snapshot")(1),
      at(2L, null, "second snapshot")(2),
      // And it is no row set apart: a key with no other image has this one.
      at(3L, null, "never updated")(1)
    )

    last(changes) shouldBe Seq(
      """{"order_id":1,"status":"placed","_source_order":"2026-03-05T10:00:00.000Z","_bronze_version":2}""",
      """{"order_id":2,"status":"second snapshot","_bronze_version":2}""",
      """{"order_id":3,"status":"never updated","_bronze_version":1}"""
    )
    changes.setApart.count() shouldBe 0
    counted(changes)(SilverChanges.Counts.WithNoOrder) shouldBe 4
  }

  test("a row given no version of Bronze is before any, is written as of the first, and counted") {
    val t1 = moment("2026-03-05T10:00:00Z")
    val t2 = moment("2026-03-05T11:00:00Z")
    val changes = ordered(
      // Before an image of the first version of its table, of the same moment of its source.
      unversioned(1L, t1, "of a run that nothing knows"),
      at(1L, t1, "placed")(0),
      // The order of its source comes first, as for any image.
      unversioned(2L, t2, "later by its source"),
      at(2L, t1, "placed")(7),
      // A key with no other image has this one.
      unversioned(3L, t1, "alone"),
      // And of two of one key and one order, one is taken, the same always.
      unversioned(4L, t1, "one"),
      unversioned(4L, t1, "another")
    )

    // Each is written as of the version before any: a row of Silver always has one.
    last(changes) shouldBe Seq(
      """{"order_id":1,"status":"placed","_source_order":"2026-03-05T10:00:00.000Z","_bronze_version":0}""",
      """{"order_id":2,"status":"later by its source","_source_order":"2026-03-05T11:00:00.000Z","_bronze_version":0}""",
      """{"order_id":3,"status":"alone","_source_order":"2026-03-05T10:00:00.000Z","_bronze_version":0}""",
      """{"order_id":4,"status":"one","_source_order":"2026-03-05T10:00:00.000Z","_bronze_version":0}"""
    )
    counted(changes)(SilverChanges.Counts.WithNoVersion) shouldBe 5
    counted(changes)(SilverChanges.Counts.Images) shouldBe 7
    counted(changes)(SilverChanges.Counts.ChosenFor) shouldBe 1
    // A batch whose rows all have a version counts none.
    counted(ordered(at(1L, t1, "placed")(0)))(SilverChanges.Counts.WithNoVersion) shouldBe 0
  }

  test("a row that is set apart with no version of Bronze is counted too, as of the first") {
    val changes = changesOf(
      source(columns = "amount: { silver: { type: int } }"),
      bronze("order_id" -> LongType, "amount" -> StringType)(
        unversioned(1L, "ten"),
        unversioned(null, "10"),
        at(2L, "20")(4)
      )
    )

    json(changes.setApart.select("_error_type", "_bronze_version")) shouldBe Seq(
      """{"_error_type":"failed_cast","_bronze_version":0}""",
      """{"_error_type":"missing_key","_bronze_version":0}"""
    )
    counted(changes)(SilverChanges.Counts.WithNoVersion) shouldBe 2
    counted(changes)(SilverChanges.Counts.Changes) shouldBe 1
  }

  test("a source with no watermark orders its rows by the version of Bronze alone") {
    val changes = changesOf(
      source(),
      bronze("order_id" -> LongType, "updated_at" -> TimestampType, "status" -> StringType)(
        // The column is one more column: it orders nothing.
        at(1L, moment("2026-03-05T11:00:00Z"), "of the first snapshot")(3),
        at(1L, moment("2026-03-05T10:00:00Z"), "of the second")(8)
      )
    )

    json(changes.changes.select("status", "_source_order", "_bronze_version")) shouldBe
      Seq("""{"status":"of the second","_bronze_version":8}""")
    // None of them is counted as with no order: the source has none to give.
    counted(changes)(SilverChanges.Counts.WithNoOrder) shouldBe 0
  }

  private def oldest(changes: SilverChanges): SilverChanges.Oldest =
    SilverChanges.Oldest.of(changes.countsWithTheOldest.collect().head)

  test("a pass says with its counts the oldest of its changes: by their order, and by none") {
    val t0 = moment("2026-03-05T09:00:00Z")
    val t1 = moment("2026-03-05T10:00:00Z")
    val t2 = moment("2026-03-05T11:00:00.123456Z")
    val t3 = moment("2026-03-05T12:00:00Z")
    val changes = ordered(
      // Of the changes, and not of the images: the older image of a key is no change of it.
      at(1L, t2, "shipped")(3),
      at(1L, t1, "placed")(8),
      at(2L, t3, "placed")(5),
      // With no order: the least of their versions, and not that of an image that is no change.
      at(3L, null, "never updated")(7),
      at(4L, null, "first snapshot")(2),
      at(4L, null, "second snapshot")(4),
      // A row that is set apart is no change: neither its order nor its version is said.
      at(null, t0, "with no key")(1)
    )

    // To the microsecond, as the source has it.
    oldest(changes) shouldBe SilverChanges.Oldest(Some(t2.toInstant), Some(4L))
    // And the counts beside them are the counts.
    val both = changes.countsWithTheOldest.collect().head
    counted(changes).foreach { case (name, count) =>
      withClue(s"$name: ")(both.getAs[Long](name) shouldBe count)
    }
    counted(changes)(SilverChanges.Counts.MissingKey) shouldBe 1
  }

  test("the oldest of the changes has no order where none has one, and no version where all do") {
    val t1 = moment("2026-03-05T10:00:00Z")
    // Every change has an order: none is before a row for having none.
    oldest(ordered(at(1L, t1, "placed")(3), at(2L, t1, "placed")(2))) shouldBe
      SilverChanges.Oldest(Some(t1.toInstant), None)
    // A full load gives none an order: the version of Bronze alone says which is the oldest.
    val ofAFullLoad = changesOf(
      source(),
      bronze("order_id" -> LongType, "updated_at" -> TimestampType, "status" -> StringType)(
        at(1L, t1, "of the first snapshot")(3),
        at(1L, t1, "of the second")(8),
        at(2L, t1, "of the second")(6)
      )
    )
    oldest(ofAFullLoad) shouldBe SilverChanges.Oldest(None, Some(6L))
    // And a batch with no change has no oldest.
    oldest(ordered(at(null, t1, "with no key")(1))) shouldBe SilverChanges.Oldest(None, None)
    oldest(ordered()) shouldBe SilverChanges.Oldest(None, None)
  }

  test("of two changes of a key with one order, one is taken, the same always, and counted") {
    val t1 = moment("2026-03-05T10:00:00Z")
    val images = Seq(
      // By the file of the row.
      Image(Seq(1L, t1, "in a"), 3, "a.csv"),
      Image(Seq(1L, t1, "in b"), 3, "b.csv"),
      // And then by the row itself.
      Image(Seq(2L, t1, "x"), 3, "a.csv"),
      Image(Seq(2L, t1, "y"), 3, "a.csv"),
      // A row with no file, as that of a database, is after one that has a file.
      Image(Seq(3L, t1, "of a table"), 3),
      Image(Seq(3L, t1, "of a file"), 3, "a.csv"),
      // With no order of the source, in one commit.
      Image(Seq(4L, null, "m"), 3),
      Image(Seq(4L, null, "n"), 3),
      // Two rows that are the same row are one change, which is either.
      Image(Seq(5L, t1, "twice"), 3, "a.csv"),
      Image(Seq(5L, t1, "twice"), 3, "a.csv"),
      // And these are not of one order.
      Image(Seq(6L, t1, "older"), 3),
      Image(Seq(6L, t1, "newer"), 4)
    )
    val expected = Seq(
      """{"order_id":1,"status":"in b"}""",
      """{"order_id":2,"status":"y"}""",
      """{"order_id":3,"status":"of a file"}""",
      """{"order_id":4,"status":"n"}""",
      """{"order_id":5,"status":"twice"}""",
      """{"order_id":6,"status":"newer"}"""
    )

    // Whatever the order in which the rows are read, and however they are split.
    Seq(images, images.reverse).foreach { read =>
      val changes = ordered(read: _*)
      json(changes.changes.select("order_id", "status")) shouldBe expected
      counted(changes)(SilverChanges.Counts.ChosenFor) shouldBe 5
    }
    val split = changesOf(
      source(load = ByWatermark),
      bronze("order_id" -> LongType, "updated_at" -> TimestampType, "status" -> StringType)(
        images: _*
      ).repartition(5)
    )
    json(split.changes.select("order_id", "status")) shouldBe expected
  }

  test("the order of a row is the moment of its column, whatever Silver makes of the column") {
    val changes = changesOf(
      source(load = ByWatermark, columns = "updated_at: { silver: { type: date } }"),
      bronze("order_id" -> LongType, "updated_at" -> TimestampType, "status" -> StringType)(
        at(1L, moment("2026-03-05T10:00:00Z"), "placed")(1),
        at(1L, moment("2026-03-05T18:00:00Z"), "shipped")(2),
        at(1L, moment("2026-03-05T12:00:00Z"), "paid")(3)
      )
    ).changes

    // One day for the three, and the last of them by its hour.
    json(changes.select("status", "updated_at", "_source_order")) shouldBe
      Seq(
        """{"status":"shipped","updated_at":"2026-03-05","_source_order":"2026-03-05T18:00:00.000Z"}"""
      )
  }

  test("a watermark column that is text in Bronze is read as a moment, or its row set apart") {
    val changes = changesOf(
      source(load = ByWatermark),
      bronze("order_id" -> LongType, "updated_at" -> StringType)(
        at(1L, "2026-03-05T10:00:00Z")(1),
        at(1L, "2026-03-05T12:00:00+03:00")(2),
        at(2L, "yesterday")(2),
        at(3L, null)(2)
      )
    )

    json(changes.changes.select("order_id", "updated_at", "_source_order")) shouldBe Seq(
      // The column is text still, since nothing declares its type: the order is its moment.
      """{"order_id":1,"updated_at":"2026-03-05T10:00:00Z","_source_order":"2026-03-05T10:00:00.000Z"}""",
      """{"order_id":3}"""
    )
    json(changes.setApart.select("_error_type", "_error_detail")) shouldBe
      Seq("""{"_error_type":"failed_cast","_error_detail":"updated_at as timestamp"}""")
    counted(changes)(SilverChanges.Counts.WithNoOrder) shouldBe 1
  }

  // ---------------------------------------------------------------------------------------------
  // The kind of a change
  // ---------------------------------------------------------------------------------------------

  test("a row that the column of its source marks is a delete, with the order of its image") {
    val t1 = moment("2026-03-05T10:00:00Z")
    val t2 = moment("2026-03-05T11:00:00Z")
    val changes = changesOf(
      source(load = ByWatermark, deletes = "removed"),
      bronze(
        "order_id" -> LongType,
        "updated_at" -> TimestampType,
        "removed" -> BooleanType
      )(
        at(1L, t1, false)(1),
        at(1L, t2, true)(2),
        // Deleted, and written again after: the last image says.
        at(2L, t1, true)(1),
        at(2L, t2, false)(2),
        // Nothing in the column marks nothing.
        at(3L, t1, null)(1)
      )
    ).changes

    json(changes.select("order_id", "removed", "_source_order", "_is_deleted")) shouldBe Seq(
      // The values of the image stay: a delete marks its row, and takes nothing from it.
      """{"order_id":1,"removed":true,"_source_order":"2026-03-05T11:00:00.000Z","_is_deleted":true}""",
      """{"order_id":2,"removed":false,"_source_order":"2026-03-05T11:00:00.000Z","_is_deleted":false}""",
      """{"order_id":3,"_source_order":"2026-03-05T10:00:00.000Z","_is_deleted":false}"""
    )
  }

  // ---------------------------------------------------------------------------------------------
  // The snapshots of a full load
  // ---------------------------------------------------------------------------------------------

  /** Rows of the snapshots of a full load: the key, the batch of Bronze, and a status. */
  private def snapshots(images: Image*): DataFrame =
    bronze("order_id" -> LongType, EngineColumns.BatchSeq -> LongType, "status" -> StringType)(
      images: _*
    )

  /** Snapshots of a full load, each by its number in its sequence and the version of it. */
  private def taken(batches: (Long, Long)*): Option[SilverChanges.Snapshots] =
    SilverChanges.Snapshots.of(batches.map { case (batch, version) =>
      SilverChanges.Snapshot(batch, version)
    })

  private def marks(changes: SilverChanges): Seq[String] =
    json(changes.changes.select("order_id", "status", "_bronze_version", "_is_deleted"))

  test("a key that the last snapshot does not have is a delete of its last image, as of it") {
    val images = snapshots(
      // The first snapshot, at the version 3, and the second, at 5.
      at(1L, 1L, "placed")(3),
      at(2L, 1L, "placed")(3),
      at(1L, 2L, "shipped")(5),
      at(3L, 2L, "placed")(5)
    )

    val changes = changesOf(source(), images, snapshots = taken(1L -> 3L, 2L -> 5L))

    marks(changes) shouldBe Seq(
      """{"order_id":1,"status":"shipped","_bronze_version":5,"_is_deleted":false}""",
      // The row that it was, marked, as of the snapshot that does not have it.
      """{"order_id":2,"status":"placed","_bronze_version":5,"_is_deleted":true}""",
      """{"order_id":3,"status":"placed","_bronze_version":5,"_is_deleted":false}"""
    )
    // A full load has no order of the source, and a delete of it has none either.
    changes.changes.where("_source_order IS NOT NULL").count() shouldBe 0
    counted(changes)(SilverChanges.Counts.Changes) shouldBe 3
    counted(changes)(SilverChanges.Counts.NotInTheSnapshot) shouldBe 1

    // Given no snapshot, no key is a delete for one.
    val unmarked = changesOf(source(), images)
    marks(unmarked)(1) shouldBe
      """{"order_id":2,"status":"placed","_bronze_version":3,"_is_deleted":false}"""
    counted(unmarked)(SilverChanges.Counts.NotInTheSnapshot) shouldBe 0
  }

  test("a delete is as of the first snapshot after the last that had the key, whatever reads it") {
    // Four snapshots: the key 2 is gone from the second on, the key 3 from the fourth.
    val all = Seq(
      at(1L, 1L, "a")(10),
      at(2L, 1L, "b")(10),
      at(3L, 1L, "c")(10),
      at(1L, 2L, "a")(12),
      at(3L, 2L, "c")(12),
      at(1L, 3L, "a")(15),
      at(3L, 3L, "c")(15),
      at(1L, 4L, "a")(17)
    )

    // Read whole, as a rebuild reads them.
    marks(
      changesOf(
        source(),
        snapshots(all: _*),
        snapshots = taken(1L -> 10L, 2L -> 12L, 3L -> 15L, 4L -> 17L)
      )
    ) shouldBe Seq(
      """{"order_id":1,"status":"a","_bronze_version":17,"_is_deleted":false}""",
      """{"order_id":2,"status":"b","_bronze_version":12,"_is_deleted":true}""",
      """{"order_id":3,"status":"c","_bronze_version":17,"_is_deleted":true}"""
    )
    // Read as a range of the last two, the same deletes of what it has: the key 2 is in none of
    // them, and the merge marks it, as of the first of them.
    marks(
      changesOf(
        source(),
        snapshots(all.filter(_.values(1) == 3L) ++ all.filter(_.values(1) == 4L): _*),
        snapshots = taken(3L -> 15L, 4L -> 17L)
      )
    ) shouldBe Seq(
      """{"order_id":1,"status":"a","_bronze_version":17,"_is_deleted":false}""",
      """{"order_id":3,"status":"c","_bronze_version":17,"_is_deleted":true}"""
    )
  }

  test("a snapshot of no rows marks every key, and the next that has a key brings it back") {
    val images = Seq(at(1L, 1L, "placed")(1), at(2L, 1L, "placed")(1))

    // The source had no row at the batch 2, a commit of its transaction alone at the version 2.
    marks(
      changesOf(source(), snapshots(images: _*), snapshots = taken(1L -> 1L, 2L -> 2L))
    ) shouldBe Seq(
      """{"order_id":1,"status":"placed","_bronze_version":2,"_is_deleted":true}""",
      """{"order_id":2,"status":"placed","_bronze_version":2,"_is_deleted":true}"""
    )
    // And the key 1 again at the batch 3, at the version 4: the key 2 is gone since the batch 2.
    marks(
      changesOf(
        source(),
        snapshots(images :+ at(1L, 3L, "back")(4): _*),
        snapshots = taken(1L -> 1L, 2L -> 2L, 3L -> 4L)
      )
    ) shouldBe Seq(
      """{"order_id":1,"status":"back","_bronze_version":4,"_is_deleted":false}""",
      """{"order_id":2,"status":"placed","_bronze_version":2,"_is_deleted":true}"""
    )
  }

  test("a key of the last snapshot whose row is set apart for another column is no delete") {
    val amounts = source(columns = "amount: { silver: { type: \"decimal(12,2)\" } }")
    val changes = changesOf(
      amounts,
      bronze("order_id" -> LongType, EngineColumns.BatchSeq -> LongType, "amount" -> StringType)(
        at(1L, 1L, "10.00")(3),
        at(2L, 1L, "20.00")(3),
        at(3L, 1L, "30.00")(3),
        // The source has the key 1, with a value that Silver cannot take.
        at(1L, 2L, "ten")(5),
        // And the key 3, which is gone from the last.
        at(3L, 2L, "thirty")(5),
        // A row of no key says nothing of any.
        at(null, 3L, "30.00")(7),
        at(1L, 3L, "eleven")(7),
        // Nor does a row of another source of the table, of the same number.
        Image(Seq(2L, 3L, "20.00"), 7L, of = "shop.returns")
      ),
      snapshots = taken(1L -> 3L, 2L -> 5L, 3L -> 7L)
    )

    json(changes.changes.select("order_id", "amount", "_bronze_version", "_is_deleted")) shouldBe
      Seq(
        // Its last change is the last image that Silver could take, and is no delete.
        """{"order_id":1,"amount":10.00,"_bronze_version":3,"_is_deleted":false}""",
        """{"order_id":2,"amount":20.00,"_bronze_version":5,"_is_deleted":true}""",
        // Gone after the last snapshot that had it, whether Silver took its row there or not.
        """{"order_id":3,"amount":30.00,"_bronze_version":7,"_is_deleted":true}"""
      )
    changes.setApart.count() shouldBe 4
    counted(changes)(SilverChanges.Counts.NotInTheSnapshot) shouldBe 2
  }

  test("a key that the last snapshot has, and that its column marks, is a delete by the column") {
    val changes = changesOf(
      source(deletes = "removed"),
      bronze("order_id" -> LongType, EngineColumns.BatchSeq -> LongType, "removed" -> BooleanType)(
        at(1L, 1L, false)(3),
        at(2L, 1L, false)(3),
        at(1L, 2L, true)(5)
      ),
      snapshots = taken(1L -> 3L, 2L -> 5L)
    )

    json(changes.changes.select("order_id", "removed", "_bronze_version", "_is_deleted")) shouldBe
      Seq(
        """{"order_id":1,"removed":true,"_bronze_version":5,"_is_deleted":true}""",
        // Not marked by its column, and gone from the last snapshot.
        """{"order_id":2,"removed":false,"_bronze_version":5,"_is_deleted":true}"""
      )
    counted(changes)(SilverChanges.Counts.NotInTheSnapshot) shouldBe 1
  }

  test("the keys of snapshots are those of Silver, of every row that has its key, with the last") {
    val hidden = source(
      columns = "order_id: { silver: { mask: hmac } }, " +
        "amount: { silver: { type: \"decimal(12,2)\" } }"
    )
    val images =
      bronze("order_id" -> StringType, EngineColumns.BatchSeq -> LongType, "amount" -> StringType)(
        at("a", 2L, "1.00")(5),
        at("a", 2L, "2.00")(5),
        // Set apart for its amount, and of the last snapshot by its key.
        at("b", 2L, "ten")(5),
        // Of no key.
        at(null, 2L, "1.00")(5),
        // Of the snapshot before, alone, and of another source.
        at("c", 1L, "1.00")(3),
        Image(Seq("d", 2L, "1.00"), 5L, of = "shop.returns")
      )
    val schema = SilverSchema.of(hidden, ofBronze(images)).value

    val snapshots = taken(1L -> 3L, 2L -> 5L)
    val seen = SilverChanges.seenOf(
      SilverChanges.pass(images, Version, hidden.id, schema, Some(masks), snapshots),
      schema.keyNames,
      snapshots.value
    )

    seen.columns.toSeq shouldBe
      Seq("order_id", SilverChanges.Seen.InTheLast, SilverChanges.Seen.GoneAt)
    seen
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getBoolean(1), Option(row.get(2))))
      .sortBy(_._1) shouldBe Seq(
      (masks.token("a"), true, None),
      (masks.token("b"), true, None),
      (masks.token("c"), false, Some(5L))
    ).sortBy(_._1)
    // As the changes have them.
    changesOf(hidden, images).changes.where(s"order_id = '${masks.token("a")}'").count() shouldBe 1
  }

  test("the keys that a source has are those of its rows of Silver: typed, masked and named") {
    // Bronze has the number as text, and Silver types it and hides the mail.
    val hidden = source(
      keys = "order_id, email",
      columns = "order_id: { silver: { type: long } }, email: { silver: { mask: hmac } }"
    )
    val images = bronze("order_id" -> StringType, "email" -> StringType)(
      at("7", "ana@example.com")(1),
      at("8", "luis@example.com")(1)
    )
    val schema = SilverSchema.of(hidden, ofBronze(images)).value
    // As a read of the source gives them: the type that the source has, a name in another case,
    // a key that Silver has not, one with nothing in a column of it, and another.
    def read(kind: DataType, ids: Any*): DataFrame = spark.createDataFrame(
      ids
        .zip(Seq("ana@example.com", "eva@example.com", "x@example.com", null))
        .map { case (id, email) => Row(id, email) }
        .asJava,
      StructType(Seq(StructField("ORDER_ID", kind), StructField("email", StringType)))
    )

    val keys =
      SilverChanges.keysOf(
        read(IntegerType, 7, 9, null, 10),
        hidden.id,
        schema,
        ofBronze(images),
        Some(masks)
      )

    keys.columns.toSeq shouldBe Seq("order_id", "email", SilverChanges.Told)
    keys.schema("order_id").dataType shouldBe LongType
    def rowsOf(keys: DataFrame): Seq[(Option[Long], Option[String], Boolean)] =
      keys
        .collect()
        .toSeq
        .map(row =>
          (Option(row.get(0)).map(_ => row.getLong(0)), Option(row.getString(1)), row.getBoolean(2))
        )
        .sortBy(_._1)
    rowsOf(keys) shouldBe Seq(
      (None, Some(masks.token("x@example.com")), false),
      (Some(7L), Some(masks.token("ana@example.com")), true),
      (Some(9L), Some(masks.token("eva@example.com")), true),
      (Some(10L), None, false)
    )
    // One value with the key of the row of Silver that came of the same row of the source.
    val ofSilver = changesOf(hidden, images).changes.select("order_id", "email")
    keys
      .where(col(SilverChanges.Told))
      .drop(SilverChanges.Told)
      .intersect(ofSilver)
      .count() shouldBe 1

    // A key that is no value of its type is the key of no row of Silver, which sets its row
    // apart: as the text that Bronze has it as.
    rowsOf(
      SilverChanges.keysOf(
        read(StringType, "7", "x9", "8"),
        hidden.id,
        schema,
        ofBronze(images),
        Some(masks)
      )
    ).map(row => (row._1, row._3)) shouldBe Seq((None, false), (Some(7L), true), (Some(8L), true))

    // Rows that lack a column of the key are no keys of the source.
    an[IllegalArgumentException] should be thrownBy
      SilverChanges.keysOf(
        read(IntegerType, 7).drop("email"),
        hidden.id,
        schema,
        ofBronze(images),
        Some(masks)
      )
  }

  test("a date or a timestamp marks its row by having a value, and a text as its type says") {
    def deleted(kind: DataType, columns: String, takes: String)(values: Any*): Seq[String] =
      json(
        changesOf(
          source(deletes = "removed_at", columns = columns, takes = takes),
          bronze("order_id" -> LongType, "removed_at" -> kind)(
            values.zipWithIndex.map { case (value, index) => at(index.toLong, value)(1) }: _*
          )
        ).changes.select("order_id", "_is_deleted")
      )

    val marked =
      Seq("""{"order_id":0,"_is_deleted":true}""", """{"order_id":1,"_is_deleted":false}""")
    deleted(TimestampType, "", "")(moment("2026-03-05T10:00:00Z"), null) shouldBe marked
    deleted(DateType, "", "")(java.sql.Date.valueOf("2026-03-05"), null) shouldBe marked
    deleted(StringType, "removed_at: { silver: { type: date } }", "")("2026-03-05", null) shouldBe
      marked
    deleted(StringType, "removed_at: { silver: { type: boolean } }", "")("T", "no") shouldBe marked
    // Read before any mask, and where Silver does not take the column.
    deleted(TimestampType, "removed_at: { silver: { mask: redact } }", "")(
      moment("2026-03-05T10:00:00Z"),
      null
    ) shouldBe marked
    deleted(TimestampType, "", "declared")(moment("2026-03-05T10:00:00Z"), null) shouldBe marked
  }

  test("a mark that is no value of its type sets its row apart, and marks nothing") {
    val changes = changesOf(
      source(deletes = "removed", columns = "removed: { silver: { type: boolean } }"),
      bronze("order_id" -> LongType, "removed" -> StringType)(at(1L, "maybe")(1), at(2L, "yes")(1))
    )

    json(changes.changes.select("order_id", "_is_deleted")) shouldBe
      Seq("""{"order_id":2,"_is_deleted":true}""")
    json(changes.setApart.select("_error_detail")) shouldBe
      Seq("""{"_error_detail":"removed as boolean"}""")
  }

  // ---------------------------------------------------------------------------------------------
  // The key of hmac
  // ---------------------------------------------------------------------------------------------

  private def masked: SilverChanges =
    changesOf(
      source(columns = "email: { pii: email, silver: { mask: hmac } }"),
      bronze("order_id" -> LongType, "email" -> StringType)(
        at(1L, "ana@example.com")(1),
        at(2L, "luis@example.com")(1)
      )
    )

  test("the key is in no plan of Spark, and in none of the code that it generates") {
    val changes = masked.changes
    val plans = changes.queryExecution.toString
    val code = changes.queryExecution.debug.codegenToSeq().map(_._2).mkString("\n")

    // The function that masks is in the plan, by its name, and the key is not.
    plans should include("hmac(")
    Seq(
      plans,
      code,
      changes.queryExecution.explainString(org.apache.spark.sql.execution.ExtendedMode)
    )
      .foreach { text =>
        text should not include KeyText
        text should not include KeyText.take(8)
        text should not include masks.fingerprint
      }
  }

  test("nor in anything that is logged while it masks, at the level that logs the most") {
    val (rows, heard) = CapturedLogs.everything(Level.ALL)(_.contains(KeyText.take(8))) {
      masked.changes.collect()
    }

    rows.map(_.getAs[String]("email")).toSet shouldBe Set(
      "ee715d102aea93a80cf5b2e572a1c65774ea931a0111fe909c21fabc42908c08",
      "d7730311d486672f76a07fe152fca847ba1401e6b178ced39a3f1644bf83c55a"
    )
    heard.events should be > 0L
    heard.kept shouldBe empty
  }

  test("a source with a column under hmac that is given no key masks nothing, and fails") {
    val failure = intercept[IllegalArgumentException] {
      changesOf(
        source(columns = "email: { pii: email, silver: { mask: hmac } }"),
        bronze("order_id" -> LongType, "email" -> StringType)(at(1L, "ana@example.com")(1)),
        key = None
      )
    }

    failure.getMessage should include(
      "shop.orders has columns under hmac (email) and was given no key"
    )
  }

  test("a source with no column under hmac needs no key") {
    json(
      changesOf(
        source(columns = "email: { pii: email, silver: { mask: redact } }"),
        bronze("order_id" -> LongType, "email" -> StringType)(at(1L, "ana@example.com")(1)),
        key = None
      ).changes.select("order_id", "email")
    ) shouldBe Seq("""{"order_id":1}""")
  }

  // ---------------------------------------------------------------------------------------------
  // The session that it is made in
  // ---------------------------------------------------------------------------------------------

  test("a session that would read a text otherwise is refused, before a row is read") {
    Seq(
      (
        "spark.sql.session.timeZone",
        "Europe/Madrid",
        "a moment written with no zone is read as of UTC"
      ),
      ("spark.sql.legacy.timeParserPolicy", "LEGACY", "a format is read as CORRECTED reads it"),
      ("spark.sql.timestampType", "TIMESTAMP_NTZ", "a timestamp of Silver is a moment")
    ).foreach { case (setting, value, why) =>
      val other = spark.newSession()
      other.conf.set(setting, value)
      val images =
        bronze("order_id" -> LongType, "note" -> StringType)(at(1L, "a")(1))(other)

      val failure = intercept[RunFailedException](changesOf(source(), images))
      withClue(setting) {
        failure.failure shouldBe FailureClass.Permanent
        failure.getMessage should include(s"$setting is $value")
        failure.getMessage should include(why)
        failure.getMessage should include("Nothing was read")
      }
    }
    // And UTC by another of its names is UTC.
    val etc = spark.newSession()
    etc.conf.set("spark.sql.session.timeZone", "Etc/UTC")
    changesOf(source(), bronze("order_id" -> LongType)(at(1L)(1))(etc)).changes.count() shouldBe 1
  }
}

object SilverChangesSpec {

  /**
   * A row of Bronze of a case: the values of the columns of its source, the version of Bronze
   * that it was committed at, or nothing where nobody knows it, the file that it was read
   * from, and its source.
   */
  final case class Image(
      values: Seq[Any],
      version: java.lang.Long,
      file: String = null,
      of: String = "shop.orders"
  )
}
