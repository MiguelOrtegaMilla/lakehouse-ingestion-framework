package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.time.Instant

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog}
import org.apache.spark.sql.functions.{col, expr, lit}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 keeps of the values of the columns of each file of a table, and which files a
 * read leaves out by it: the facts that a read of Silver before its `MERGE` is built on, which
 * counts the changes of a batch that are not after the row of their key and is bounded by the
 * least order of the batch (discovery §17, P12.0). The read asks Delta for the rows from that
 * order on, and it is Delta that leaves out the files that have none: no code of the engine reads
 * what a file says of its values.
 *
 * What is pinned: of which columns a table that was made with no property keeps the least and
 * the greatest value, which is by their place, so that the order of the source of a row and the
 * version of Bronze that brought it, which Silver has after the columns of its source, have them
 * in a table of few columns and not in one of many; that every write of Silver leaves them; that
 * they are, of a timestamp, its millisecond, and that a read is not misled by it, as a comparison
 * of the bound with what the file says would be; that a file with none is read; what a read that
 * asks for the rows with something in a column, and one that asks for either of two things,
 * leaves out; that a bound on the version of Bronze leaves out every file of a table of a full
 * load, whose rows have no order; and that a bound leaves files out only where it is a value.
 *
 * These are characterisation tests, as those of `DeltaMergeContractSpec` are: they test Delta,
 * and no code of the engine is in them. Each table has the columns of one of Silver, in the
 * order that Silver has them: those of its source, and after them what the engine says of a
 * row. The files that a read reads are asked of the read itself (`Dataset.inputFiles`), which
 * says those that Delta left it after it looked at what each says of its values; and one test
 * takes such a file away from the disk. An upgrade that changes one of these facts fails here,
 * with the name of the assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class DeltaDataSkippingContractSpec extends AnyFunSuite with Matchers with LocalSparkSuite {

  import DeltaDataSkippingContractSpec._

  // ---------------------------------------------------------------------------------------------
  // Of which columns a file says its least and its greatest value
  // ---------------------------------------------------------------------------------------------

  test("a table made with no property keeps the values of its first 32 columns, and of no other") {
    DeltaConfigs.DATA_SKIPPING_NUM_INDEXED_COLS.defaultValue shouldBe "32"

    // The column that a table is partitioned by is in no file, and is not counted: the order of
    // a row is the column after those of the source, and the version of Bronze the one after it.
    def ofATableBySource(columns: Int): (Boolean, Boolean) = {
      val path = made(s"by-source-$columns", layout(columns - 2), bySource = true, Jan1.copy())
      val said = statsOf(path).head._2
      said.least(Source) shouldBe None
      (said.least(Order).nonEmpty, said.least(Version).nonEmpty)
    }
    ofATableBySource(30) shouldBe (true, true)
    ofATableBySource(31) shouldBe (true, false)
    ofATableBySource(32) shouldBe (false, false)

    // In a table that is not partitioned the source of a row is a column of its files, before
    // the two.
    def ofATableOfOneSource(columns: Int): (Boolean, Boolean) = {
      val path = made(s"of-one-$columns", layout(columns - 2), bySource = false, Jan1.copy())
      val said = statsOf(path).head._2
      said.least(Source) shouldBe Some("a")
      (said.least(Order).nonEmpty, said.least(Version).nonEmpty)
    }
    ofATableOfOneSource(29) shouldBe (true, true)
    ofATableOfOneSource(30) shouldBe (true, false)
    ofATableOfOneSource(31) shouldBe (false, false)

    // Of a column after them a file says nothing, how many of its rows have nothing in it either.
    val wide = statsOf(made("wide", layout(38), bySource = true, Jan1.copy())).head._2
    wide.records shouldBe 1L
    wide.nulls(Order) shouldBe None
    wide.nulls("c30") shouldBe Some(0L)
  }

  test("the fields of a struct are counted among them, each as a column") {
    def struct(fields: Int): StructType = StructType(
      Seq(StructField("id", LongType), StructField("v", StringType)) ++
        Seq(
          StructField(
            "s",
            StructType((1 to fields).map(i => StructField(s"f$i", IntegerType)))
          )
        ) ++ OfTheEngine
    )
    def orderOf(fields: Int): Option[String] = {
      val schema = struct(fields)
      val path = tablePath(s"struct-$fields")
      val row = Row.fromSeq(
        Seq[Any](1L, "v1", Row.fromSeq(Seq.fill[Any](fields)(1))) ++ Jan1.ofTheEngine
      )
      written(spark.createDataFrame(Seq(row).asJava, schema), path, bySource = true)
      statsOf(path).head._2.least(Order)
    }
    // Two columns and the fields of the struct, and then the order: the 32nd, and the 33rd.
    orderOf(29) shouldBe Some("2026-01-01T10:00:00.000Z")
    orderOf(30) shouldBe None
  }

  test("a column that is added to a table is its last, and takes the place of none") {
    // The order of a row is the last column that the files say the values of.
    val schema = layout(29)
    val path = made("added", schema, bySource = true, Jan1.copy())
    spark.sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (extra INT)").collect()
    val wider = StructType(schema.fields :+ StructField("extra", IntegerType))
    val row = Row.fromSeq(Jan2.copy(id = 2L).of(schema).toSeq :+ 7)
    val added = addedBy(path) {
      written(spark.createDataFrame(Seq(row).asJava, wider), path, bySource = true)
    }
    spark.read.format("delta").load(path).columns.last shouldBe "extra"
    added should have size 1
    added.head._2.least(Order) shouldBe Some("2026-01-02T10:00:00.000Z")
    added.head._2.least("extra") shouldBe None
  }

  test("the files that an append, an overwrite of a source, a MERGE and an OPTIMIZE write say it") {
    val path = tablePath("writers")
    def said(files: Seq[(String, Stats)]): Seq[(Long, Option[String], Option[String])] =
      files.map { case (_, stats) => (stats.records, stats.least(Order), stats.greatest(Order)) }

    val appended = addedBy(path) {
      written(rows(Few, Jan1.copy(id = 1L), Jan2.copy(id = 2L)), path, bySource = true)
    }
    said(appended) shouldBe Seq(
      (2L, Some("2026-01-01T10:00:00.000Z"), Some("2026-01-02T10:00:00.000Z"))
    )

    // A MERGE writes again the file of a row that it changes, with the rows that it adds: what
    // the new file says is of all its rows, the one that it copied among them.
    val merged = addedBy(path) {
      DeltaTable
        .forPath(spark, path)
        .as("t")
        .merge(
          rows(Few, Jan3.copy(id = 2L), Jan3.copy(id = 3L)).coalesce(1).as("s"),
          s"t.$Source = 'a' AND t.id = s.id"
        )
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .execute()
    }
    said(merged) shouldBe Seq(
      (3L, Some("2026-01-01T10:00:00.000Z"), Some("2026-01-03T10:00:00.000Z"))
    )

    // A compaction, of that file and one more.
    written(
      rows(Few, Jan2.copy(id = 4L, order = Some("2026-01-04T10:00:00Z"))),
      path,
      bySource = true
    )
    val compacted = addedBy(path)(DeltaTable.forPath(spark, path).optimize().executeCompaction())
    said(compacted) shouldBe Seq(
      (4L, Some("2026-01-01T10:00:00.000Z"), Some("2026-01-04T10:00:00.000Z"))
    )

    val overwritten = addedBy(path) {
      rows(Few, Jan2.copy(id = 9L))
        .coalesce(1)
        .write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", s"$Source = 'a'")
        .save(path)
    }
    said(overwritten) shouldBe Seq(
      (1L, Some("2026-01-02T10:00:00.000Z"), Some("2026-01-02T10:00:00.000Z"))
    )
  }

  // ---------------------------------------------------------------------------------------------
  // The millisecond of a timestamp
  // ---------------------------------------------------------------------------------------------

  test("of a timestamp a file says the millisecond, and a read is not misled by it") {
    // One row, 900 microseconds into its millisecond.
    val path =
      made("ms", Few, bySource = true, Jan1.copy(order = Some("2026-01-01T10:00:00.000900Z")))
    val said = statsOf(path).head._2
    // The least and the greatest are the same text: the greatest is not the millisecond after.
    said.least(Order) shouldBe Some("2026-01-01T10:00:00.000Z")
    said.greatest(Order) shouldBe Some("2026-01-01T10:00:00.000Z")

    // (the files that a read from a bound on reads, the rows that it gives)
    def from(bound: String): (Int, Long) = {
      val read = table(path).where(col(Order) >= lit(at(bound)))
      (filesOf(read).size, read.count())
    }
    // A bound within the millisecond, after what the file says and not after its row: a
    // comparison with what the file says would leave the file out, and its row with it.
    from("2026-01-01T10:00:00.000500Z") shouldBe (1, 1L)
    from("2026-01-01T10:00:00.000900Z") shouldBe (1, 1L)
    // The file is read for any bound up to the end of the millisecond after, row or no row.
    from("2026-01-01T10:00:00.000901Z") shouldBe (1, 0L)
    from("2026-01-01T10:00:00.001000Z") shouldBe (1, 0L)
    // And left out from there on.
    from("2026-01-01T10:00:00.001001Z") shouldBe (0, 0L)

    // The same of a bound from above: read where the bound is in the millisecond that it says.
    def until(bound: String): (Int, Long) = {
      val read = table(path).where(col(Order) <= lit(at(bound)))
      (filesOf(read).size, read.count())
    }
    until("2026-01-01T10:00:00.000900Z") shouldBe (1, 1L)
    until("2026-01-01T10:00:00.000000Z") shouldBe (1, 0L)
    until("2026-01-01T09:59:59.999999Z") shouldBe (0, 0L)
  }

  // ---------------------------------------------------------------------------------------------
  // Which files a read leaves out
  // ---------------------------------------------------------------------------------------------

  test("a file that says nothing of a column is read whatever is asked of the column") {
    // A file of a table of many columns, which says nothing of its last ones.
    val wide = made("wide-read", layout(38), bySource = true, Jan1.copy())
    statsOf(wide).head._2.least(Order) shouldBe None
    filesOf(table(wide).where(col(Order) >= lit(at("2027-01-01T00:00:00Z")))) should have size 1
    filesOf(table(wide).where(col(Version) >= 1000L)) should have size 1
    filesOf(table(wide).where(col(Order).isNotNull)) should have size 1

    // And a file that a session which keeps no such values wrote, which says nothing at all.
    val path = tablePath("none")
    val session = spark.newSession()
    session.conf.set(CollectStats, "false")
    written(rowsIn(session, Few, Jan1.copy()), path, bySource = true)
    allFiles(path).map(_.stats) shouldBe Seq(null)
    filesOf(table(path).where(col(Order) >= lit(at("2027-01-01T00:00:00Z")))) should have size 1
    filesOf(table(path).where(col(Version) >= 1000L)) should have size 1
    filesOf(table(path).where(col(Order).isNotNull)) should have size 1
  }

  test("a file whose rows have nothing in a column is not read for those that have something") {
    val forms = new Forms("not-null")
    import forms._
    statsOf(path).toMap.apply(noOrder).nulls(Order) shouldBe Some(2L)
    statsOf(path).toMap.apply(noOrder).least(Order) shouldBe None
    statsOf(path).toMap.apply(mixed).nulls(Order) shouldBe Some(1L)

    filesOf(ofA.where(col(Order).isNotNull)) shouldBe Set(mixed, ordered)
    // A bound says as much, of the rows that it asks for, and leaves out the files before it.
    filesOf(ofA.where(col(Order) >= lit(at("2026-01-01T00:00:00Z")))) shouldBe Set(mixed, ordered)
    filesOf(ofA.where(col(Order) >= lit(at("2026-01-02T00:00:00Z")))) shouldBe Set(ordered)
    filesOf(ofA.where(col(Order) >= lit(at("2026-01-03T00:00:00Z")))) shouldBe empty
  }

  test("a read that asks for either of two things leaves a file out only where both do") {
    val forms = new Forms("either")
    import forms._
    def either(order: String, version: Long): Set[String] =
      filesOf(ofA.where(col(Order) >= lit(at(order)) || col(Version) >= version))

    // (noOrder: versions 1 and 2; mixed: Jan 1, versions 7 and 8; ordered: Jan 2, version 9)
    either("2026-01-03T00:00:00Z", 100L) shouldBe empty
    either("2026-01-02T00:00:00Z", 100L) shouldBe Set(ordered)
    either("2026-01-03T00:00:00Z", 8L) shouldBe Set(mixed, ordered)
    either("2026-01-03T00:00:00Z", 2L) shouldBe Set(noOrder, mixed, ordered)

    // And where a file says nothing of one of the two, it is read: the version of Bronze of a
    // table of 31 columns of its source, of which the files say the order and not the version.
    val wide = made("either-wide", layout(29), bySource = true, Jan1.copy())
    val said = statsOf(wide).head._2
    (said.least(Order).nonEmpty, said.least(Version).nonEmpty) shouldBe (true, false)
    val read = table(wide).where(col(Source) === "a")
    filesOf(read.where(col(Order) >= lit(at("2027-01-01T00:00:00Z")))) shouldBe empty
    filesOf(
      read.where(col(Order) >= lit(at("2027-01-01T00:00:00Z")) || col(Version) >= 1000L)
    ) should have size 1
  }

  test("a bound on the version of Bronze leaves out every file of rows of no order before it") {
    // A table of a full load: no row has an order of its source, and the version of Bronze that
    // brought each is what one is after another by.
    val path = tablePath("full-load")
    val first =
      added(path, Few)(NoOrder.copy(id = 1L, version = 3L), NoOrder.copy(id = 2L, version = 3L))
    val second =
      added(path, Few)(NoOrder.copy(id = 2L, version = 5L), NoOrder.copy(id = 3L, version = 5L))
    val ofA = table(path).where(col(Source) === "a")
    // What a row that a change of no order is not after is asked by: one with an order, or one of
    // its version or a later one.
    def from(version: Long): Set[String] =
      filesOf(ofA.where(col(Order).isNotNull || col(Version) >= version))

    // A batch whose changes are all of versions after those of the table reads no file.
    from(6L) shouldBe empty
    // And one with a change of a version that the table has reads the files from it on.
    from(5L) shouldBe Set(second)
    from(3L) shouldBe Set(first, second)
    // What a file says of the version is exact, and it is of a column of 64 bits.
    statsOf(path).toMap.apply(second).greatest(Version) shouldBe Some("5")
  }

  test("the files of another source are read by no read of one source") {
    val forms = new Forms("sources")
    import forms._
    // The file of the other source has rows that every bound here asks for.
    val all = table(path)
    filesOf(all.where(col(Order) >= lit(at("2026-01-02T00:00:00Z")))) shouldBe Set(ordered, other)
    filesOf(ofA.where(col(Order) >= lit(at("2026-01-02T00:00:00Z")))) shouldBe Set(ordered)
    filesOf(ofA.where(col(Order).isNotNull || col(Version) >= 9L)) shouldBe Set(mixed, ordered)
    filesOf(ofA) shouldBe Set(noOrder, mixed, ordered)
  }

  test("a bound leaves files out only as a value, and not as what a query or a join says") {
    val forms = new Forms("value")
    import forms._
    val session = spark
    import session.implicits._
    // The changes of a batch: the least order among them is Jan 2.
    val changes = Seq((5L, at("2026-01-02T10:00:00Z"), 20L), (9L, at("2026-01-05T00:00:00Z"), 21L))
      .toDF("id", Order, Version)
    changes.createOrReplaceTempView("changes_of_the_batch")

    // As a query within the read, the bound leaves out nothing: only the file whose rows have no
    // order, which no row that is compared with anything is of.
    val asked = ofA.where(col(Order) >= expr(s"(SELECT min($Order) FROM changes_of_the_batch)"))
    filesOf(asked) shouldBe Set(mixed, ordered)

    // Nor as the condition of a join with the changes.
    val notAfter = expr(s"t.$Order >= s.$Order")
    def joined(rows: DataFrame): DataFrame =
      changes.as("s").join(rows.as("t"), col("s.id") === col("t.id") && notAfter, "left_semi")
    filesOf(joined(ofA)) shouldBe Set(mixed, ordered)

    // As a value, read from the changes before the read of the table is made, it does.
    val least = changes.agg(org.apache.spark.sql.functions.min(col(Order))).head().getTimestamp(0)
    val bounded = joined(ofA.where(col(Order) >= lit(least)))
    filesOf(bounded) shouldBe Set(ordered)
    bounded.count() shouldBe 1L
    joined(ofA).count() shouldBe 1L
  }

  test("a file that a read leaves out is not opened") {
    val forms = new Forms("opened")
    import forms._
    // The files that the bound leaves out are taken away from the disk.
    Seq(noOrder, mixed).foreach { file =>
      val there = onDisk(path, file)
      Files.move(there, there.resolveSibling(s"${there.getFileName}.away"))
    }
    val read = ofA.where(col(Order) >= lit(at("2026-01-02T00:00:00Z"))).select("id", Order)
    read.collect().map(_.getLong(0)).toSeq shouldBe Seq(5L)
    // A read with no bound opens them, and fails.
    an[Exception] should be thrownBy ofA.select("id", Order).collect()
  }

  test("a read of a version before leaves files out as one of the last, of the files of its own") {
    val forms = new Forms("version")
    import forms._
    val version = DeltaLog.forTable(spark, path).update().version
    val later = added(path, Few)(Jan3.copy(id = 7L, version = 10L))
    val bound = col(Source) === "a" && col(Order) >= lit(at("2026-01-02T00:00:00Z"))

    val before = spark.read.format("delta").option("versionAsOf", version).load(path)
    filesOf(before.where(bound)) shouldBe Set(ordered)
    filesOf(table(path).where(bound)) shouldBe Set(ordered, later)
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  /**
   * A table of two sources, partitioned by its source, with three files of one of them: one of
   * rows with no order, one with a row of no order and one of an order, and one whose rows have
   * an order; and a file of the other source, of a later order than any.
   */
  final private class Forms(name: String) {
    val path: String = tablePath(name)
    val noOrder: String =
      added(path, Few)(NoOrder.copy(id = 1L, version = 1L), NoOrder.copy(id = 2L, version = 2L))
    val mixed: String =
      added(path, Few)(NoOrder.copy(id = 3L, version = 7L), Jan1.copy(id = 4L, version = 8L))
    val ordered: String = added(path, Few)(Jan2.copy(id = 5L, version = 9L))
    val other: String = added(path, Few)(Jan3.copy(source = "b", id = 6L, version = 99L))
    val ofA: DataFrame = table(path).where(col(Source) === "a")
  }

  private def table(path: String): DataFrame = spark.read.format("delta").load(path)

  private def rows(schema: StructType, images: Image*): DataFrame =
    rowsIn(spark, schema, images: _*)

  private def rowsIn(session: SparkSession, schema: StructType, images: Image*): DataFrame =
    session.createDataFrame(images.map(_.of(schema)).asJava, schema)

  /** Rows written to a table in one file, appended to those that it has. */
  private def written(rows: DataFrame, path: String, bySource: Boolean): Unit = {
    val writer = rows.coalesce(1).write.format("delta").mode("append")
    (if (bySource) writer.partitionBy(Source) else writer).save(path)
  }

  /** A table of its own with one file of the rows given. */
  private def made(name: String, schema: StructType, bySource: Boolean, images: Image*): String = {
    val path = tablePath(name)
    written(rows(schema, images: _*), path, bySource)
    path
  }

  /** One file more of a table that is partitioned by its source: the file. */
  private def added(path: String, schema: StructType)(images: Image*): String = {
    val files = addedBy(path)(written(rows(schema, images: _*), path, bySource = true))
    files should have size 1
    files.head._1
  }

  private def allFiles(path: String): Seq[AddFile] =
    DeltaLog.forTable(spark, path).update().allFiles.collect().toSeq

  /** What each file of a table says of its rows. */
  private def statsOf(path: String): Seq[(String, Stats)] =
    allFiles(path).map(file => file.path -> Stats(file.stats))

  /** The files that a table has after `work` and did not have before it. */
  private def addedBy(path: String)(work: => Any): Seq[(String, Stats)] = {
    val before =
      if (DeltaLog.forTable(spark, path).update().version < 0) Set.empty[String]
      else allFiles(path).map(_.path).toSet
    work
    statsOf(path).filterNot { case (file, _) => before(file) }
  }

  /** The files that a read reads, as their table names them. */
  private def filesOf(read: DataFrame): Set[String] =
    read.inputFiles.toSet.map((file: String) => file.replaceFirst("^.*/tables/[^/]+/", ""))

  private def onDisk(path: String, file: String): Path = Paths.get(new URI(path)).resolve(file)
}

object DeltaDataSkippingContractSpec {

  private val Source = "_source_id"
  private val Order = "_source_order"
  private val Version = "_bronze_version"

  /** The setting of a session that says whether its writes keep the values of their files. */
  private val CollectStats = "spark.databricks.delta.stats.collect"

  /** What the engine says of a row of Silver, in the order that a table of Silver has it. */
  private val OfTheEngine: Seq[StructField] = Seq(
    StructField(Source, StringType),
    StructField(Order, TimestampType),
    StructField(Version, LongType),
    StructField("_is_deleted", BooleanType),
    StructField("_deleted_at", TimestampType),
    StructField("_run_id", StringType),
    StructField("_batch_seq", LongType)
  )

  /**
   * The columns of a table of Silver: the key and a value of its source, as many columns more
   * of it as `more`, and what the engine says of a row.
   */
  private def layout(more: Int): StructType = StructType(
    Seq(StructField("id", LongType), StructField("v", StringType)) ++
      (1 to more).map(i => StructField(s"c$i", IntegerType)) ++ OfTheEngine
  )

  /** A table of two columns of its source. */
  private val Few: StructType = layout(0)

  private def at(moment: String): Timestamp = Timestamp.from(Instant.parse(moment))

  /** A row: its source, its key, the order that its source gives it and its version of Bronze. */
  final private case class Image(source: String, id: Long, order: Option[String], version: Long) {

    def ofTheEngine: Seq[Any] =
      Seq[Any](source, order.map(at).orNull, version, false, null, "run", 1L)

    /** As a row of a table of `schema`, which is a `layout`. */
    def of(schema: StructType): Row =
      Row.fromSeq(
        Seq[Any](id, s"v$id") ++ Seq.fill[Any](schema.size - 2 - OfTheEngine.size)(1) ++ ofTheEngine
      )
  }

  private val Jan1 = Image("a", 1L, Some("2026-01-01T10:00:00Z"), 5L)
  private val Jan2 = Image("a", 1L, Some("2026-01-02T10:00:00Z"), 5L)
  private val Jan3 = Image("a", 1L, Some("2026-01-03T10:00:00Z"), 5L)
  private val NoOrder = Image("a", 1L, None, 5L)

  /** What a file says of its rows, as its table has it. */
  final private case class Stats(json: JsonNode) {
    def records: Long = json.path("numRecords").asLong(-1L)
    def least(column: String): Option[String] = valueOf("minValues", column)
    def greatest(column: String): Option[String] = valueOf("maxValues", column)
    def nulls(column: String): Option[Long] =
      Option(json.path("nullCount").get(column)).map(_.asLong())

    private def valueOf(of: String, column: String): Option[String] =
      Option(json.path(of).get(column)).map(_.asText())
  }

  private object Stats {
    private val mapper = new ObjectMapper()

    def apply(text: String): Stats =
      new Stats(Option(text).fold[JsonNode](mapper.createObjectNode())(mapper.readTree))
  }
}
