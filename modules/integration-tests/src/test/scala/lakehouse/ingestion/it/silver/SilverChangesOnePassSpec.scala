package lakehouse.ingestion.it.silver

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.sql.Timestamp
import java.time.Instant

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.core.config.{EngineColumns, Secret, Source}
import lakehouse.ingestion.engine.silver.{MaskKey, SilverChanges, SilverSchema}
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row}
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The changes of a batch of Silver are made in one pass over its rows of Bronze
 * (`SilverChanges`): the rows are sent once to where the rows of their key are, and what the
 * batch writes, what it sets apart and what it counts are of that one pass. And the pass gives
 * what the engine gave before it: the same change for each key, the same rows set apart, the
 * same counts.
 *
 * `SilverChangesSpec` has the cases, one by one. Here are the ones that a pass could get wrong
 * without failing any of them: many rows of one order and one version, rows with no key by the
 * hundred, and both in rows that the seed of a generator decides, by the thousand, whose changes
 * are held to what the engine made of the same rows before it made them in one pass.
 */
final class SilverChangesOnePassSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues
    with LocalSparkSuite {

  import SilverChangesOnePassSpec._

  private val masks = MaskKey.of(new Secret("k" * 32)).value
  private val Version = "_commit_version"

  private def source(load: String, more: String): Source =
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
           |keys: [order_id]
           |$more
           |targets:
           |  bronze: { table: bronze/shop/orders }
           |  silver: { table: silver/shop/orders }
           |""".stripMargin
      )
      .value
      .value

  private val ByWatermark =
    """{ mode: incremental, watermark: { column: updated_at, safety_margin: 1m } }"""

  private def bronze(columns: (String, DataType)*)(images: Seq[Image]): DataFrame = {
    val schema = StructType(
      columns.map { case (name, kind) => StructField(name, kind) } ++ Seq(
        StructField(EngineColumns.SourceId, StringType),
        StructField(EngineColumns.SourceFile, StringType),
        StructField(EngineColumns.RunId, StringType),
        StructField(Version, LongType)
      )
    )
    val rows = images.map { image =>
      Row.fromSeq(image.values ++ Seq("shop.orders", image.file, "run-1", image.version))
    }
    spark.createDataFrame(rows.asJava, schema)
  }

  private def changesOf(
      source: Source,
      images: DataFrame,
      snapshots: Option[SilverChanges.Snapshots] = None
  ): SilverChanges = {
    val schema =
      SilverSchema.of(source, StructType(images.schema.filterNot(_.name == Version))).value
    SilverChanges.of(images, Version, source.id, schema, Some(masks), snapshots)
  }

  private def json(rows: DataFrame): Seq[String] = rows.toJSON.collect().toSeq.sorted

  private def counted(changes: SilverChanges): Seq[(String, Long)] = {
    val row = changes.counts.collect().head
    changes.counts.columns.toSeq.map(name => name -> row.getAs[Long](name)).sorted
  }

  /** What a batch makes of its rows, as one text: its changes, what it sets apart, its counts. */
  private def digest(changes: SilverChanges): String = {
    val all = json(changes.changes) ++ Seq("--") ++ json(changes.setApart) ++ Seq("--") ++
      counted(changes).map { case (name, count) => s"$name=$count" }
    MessageDigest
      .getInstance("SHA-256")
      .digest(all.mkString("\n").getBytes(UTF_8))
      .map(byte => f"$byte%02x")
      .mkString
  }

  private def moment(text: String): Timestamp = Timestamp.from(Instant.parse(text))

  // ---------------------------------------------------------------------------------------------
  // The rows of a source that changes, by the thousand
  // ---------------------------------------------------------------------------------------------

  private val changing = source(
    ByWatermark,
    """deletes: { strategy: deleted_flag, column: removed }
      |columns:
      |  amount: { silver: { type: "decimal(12,2)" } }
      |  status: { silver: { mask: hmac } }""".stripMargin
  )

  /** Rows of few keys, few moments, few versions and few files: most are of an order of another. */
  private def changes(seed: Long, rows: Int): Seq[Image] = {
    val random = new java.util.Random(seed)
    def oneOf[A](values: A*): A = values(random.nextInt(values.size))
    val moments = (0 until 5).map(hour => moment(f"2026-03-05T1$hour%d:00:00Z"))
    Seq.fill(rows) {
      val key: java.lang.Long = if (random.nextInt(100) < 3) null else random.nextInt(200).toLong
      val at: Timestamp = if (random.nextInt(100) < 10) null else moments(random.nextInt(5))
      val amount = if (random.nextInt(100) < 5) "none" else s"${random.nextInt(1000)}.50"
      val removed: java.lang.Boolean = oneOf[java.lang.Boolean](true, false, false, false, null)
      val version: java.lang.Long =
        if (random.nextInt(100) < 2) null else (1 + random.nextInt(4)).toLong
      Image(
        Seq(key, at, oneOf("placed", "paid", "shipped", "cancelled"), amount, removed),
        version,
        oneOf("a.csv", "b.csv", null)
      )
    }
  }

  private def ofASourceThatChanges(images: Seq[Image]): DataFrame =
    bronze(
      "order_id" -> LongType,
      "updated_at" -> TimestampType,
      "status" -> StringType,
      "amount" -> StringType,
      "removed" -> BooleanType
    )(images)

  test("thousands of rows of a source that changes give what they gave before the pass") {
    val images = changes(seed = 20261204L, rows = 4000)
    val made = changesOf(changing, ofASourceThatChanges(images))
    digest(made) shouldBe OfASourceThatChanges
    // And however the rows are read, and split.
    digest(changesOf(changing, ofASourceThatChanges(images.reverse).repartition(7))) shouldBe
      OfASourceThatChanges
  }

  // ---------------------------------------------------------------------------------------------
  // The snapshots of a full load, by the thousand
  // ---------------------------------------------------------------------------------------------

  private val whole = source(
    "{ mode: full }",
    """columns:
      |  qty: { silver: { type: int } }""".stripMargin
  )

  private val Batches = Seq(1L -> 10L, 2L -> 20L, 3L -> 30L, 4L -> 40L, 5L -> 50L)

  private def snapshots(seed: Long, rows: Int): Seq[Image] = {
    val random = new java.util.Random(seed)
    Seq.fill(rows) {
      val key: java.lang.Long = if (random.nextInt(100) < 3) null else random.nextInt(150).toLong
      val (batch, at) = Batches(random.nextInt(Batches.size))
      val qty = if (random.nextInt(100) < 5) "many" else random.nextInt(10).toString
      val version: java.lang.Long = if (random.nextInt(100) < 1) null else at
      Image(Seq(key, batch, Seq("a", "b", "c")(random.nextInt(3)), qty), version, null)
    }
  }

  private def ofSnapshots(images: Seq[Image]): DataFrame =
    bronze(
      "order_id" -> LongType,
      EngineColumns.BatchSeq -> LongType,
      "status" -> StringType,
      "qty" -> StringType
    )(images)

  private val taken = SilverChanges.Snapshots.of(Batches.map { case (batch, version) =>
    SilverChanges.Snapshot(batch, version)
  })

  test("thousands of rows of the snapshots of a full load give what they gave before the pass") {
    val images = snapshots(seed = 4L, rows = 3000)
    digest(changesOf(whole, ofSnapshots(images), taken)) shouldBe OfSnapshots
    digest(changesOf(whole, ofSnapshots(images.reverse).repartition(7), taken)) shouldBe OfSnapshots
  }

  // ---------------------------------------------------------------------------------------------
  // Rows of one order, and rows of no key
  // ---------------------------------------------------------------------------------------------

  test("of three changes of a key with one order and one version, one is taken, and counted once") {
    val t1 = moment("2026-03-05T10:00:00Z")
    val t2 = moment("2026-03-05T11:00:00Z")
    val images = Seq(
      // Three of one order and one version: by the file, and then by the row.
      Image(Seq(1L, t1, "in a", "1.00", false), 3L, "a.csv"),
      Image(Seq(1L, t1, "in c", "1.00", false), 3L, "c.csv"),
      Image(Seq(1L, t1, "in b", "1.00", false), 3L, "b.csv"),
      // Three of one order and one version, and one before them all: it is none of them.
      Image(Seq(2L, t2, "x", "1.00", false), 3L, "a.csv"),
      Image(Seq(2L, t2, "z", "1.00", false), 3L, "a.csv"),
      Image(Seq(2L, t2, "y", "1.00", false), 3L, "a.csv"),
      Image(Seq(2L, t1, "zz", "1.00", false), 4L, "z.csv"),
      // Of one order, and of two versions: the later is the last, and no other is of its order.
      Image(Seq(3L, t1, "older", "1.00", false), 3L, "z.csv"),
      Image(Seq(3L, t1, "newer", "1.00", false), 4L, "a.csv"),
      // The last of its key is set apart: the two before it are of one order.
      Image(Seq(4L, t2, "bad", "none", false), 4L, "z.csv"),
      Image(Seq(4L, t1, "m", "1.00", false), 3L, "a.csv"),
      Image(Seq(4L, t1, "n", "1.00", false), 3L, "a.csv")
    )
    val expected = Seq(
      """{"order_id":1,"status":"in c"}""",
      """{"order_id":2,"status":"z"}""",
      """{"order_id":3,"status":"newer"}""",
      """{"order_id":4,"status":"n"}"""
    )
    val plain = source(ByWatermark, "columns:\n  amount: { silver: { type: \"decimal(12,2)\" } }")
    Seq(images, images.reverse).foreach { read =>
      val made = changesOf(plain, ofASourceThatChanges(read).repartition(3))
      json(made.changes.select("order_id", "status")) shouldBe expected
      counted(made).toMap.apply(SilverChanges.Counts.ChosenFor) shouldBe 3
      counted(made).toMap.apply(SilverChanges.Counts.FailedCast) shouldBe 1
    }
  }

  test("rows with nothing in their key, by the hundred, are set apart, and of no key") {
    val t1 = moment("2026-03-05T10:00:00Z")
    val keyed = (1L to 20L).map(key => Image(Seq(key, t1, "ok", "1.00", false), 3L, "a.csv"))
    val none = (1 to 300).map { i =>
      Image(Seq(null, t1, s"no key $i", "1.00", false), (1 + i % 3).toLong, "a.csv")
    }
    val plain = source(ByWatermark, "")
    val made = changesOf(plain, ofASourceThatChanges(keyed ++ none).repartition(4))
    json(made.changes.select("order_id")) shouldBe keyed
      .map(i => s"""{"order_id":${i.values.head}}""")
      .sorted
    made.setApart.count() shouldBe 300L
    json(made.setApart.select("_error_type", "_error_detail")).distinct shouldBe
      Seq("""{"_error_type":"missing_key","_error_detail":"order_id"}""")
    val counts = counted(made).toMap
    counts(SilverChanges.Counts.Images) shouldBe 320
    counts(SilverChanges.Counts.MissingKey) shouldBe 300
    counts(SilverChanges.Counts.Changes) shouldBe 20
    counts(SilverChanges.Counts.ChosenFor) shouldBe 0
  }

  // ---------------------------------------------------------------------------------------------
  // One pass
  // ---------------------------------------------------------------------------------------------

  /** How many times a query sends its rows to where the rows of their key are. */
  private def exchangesByKey(rows: DataFrame): Int = {
    val plan = rows.queryExecution.executedPlan match {
      case adaptive: AdaptiveSparkPlanExec => adaptive.initialPlan
      case other => other
    }
    plan.collect {
      case exchange: ShuffleExchangeExec
          if exchange.outputPartitioning.isInstanceOf[HashPartitioning] =>
        exchange
    }.size
  }

  test("the rows of a batch are sent once to where the rows of their key are") {
    val made = changesOf(changing, ofASourceThatChanges(changes(seed = 1L, rows = 100)))
    exchangesByKey(made.changes) shouldBe 1
    exchangesByKey(made.counts) shouldBe 1
    val ofSnapshotsMade = changesOf(whole, ofSnapshots(snapshots(seed = 1L, rows = 100)), taken)
    exchangesByKey(ofSnapshotsMade.changes) shouldBe 1
    exchangesByKey(ofSnapshotsMade.counts) shouldBe 1
  }
}

object SilverChangesOnePassSpec {

  /** A row of Bronze: the values of its columns, its version of Bronze, and its file. */
  final case class Image(values: Seq[Any], version: java.lang.Long, file: String)

  /**
   * What the engine made of the rows of each generator before it made the changes of a batch in
   * one pass (P10.12): the digest of its changes, of what it set apart and of its counts.
   */
  private val OfASourceThatChanges =
    "77edccb7e2e17903373f7f0783dbad9462f732b8622fd1be16f7bff4e2ee5e77"
  private val OfSnapshots = "89d669d6449abfc6abec0c40dbc410cf99a626e35d84b99248d7b8809660e0ea"
}
