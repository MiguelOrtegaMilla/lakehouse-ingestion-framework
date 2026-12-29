package lakehouse.ingestion.it.ingestion

import java.nio.charset.Charset

import io.circe.Json
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{EngineColumns, Source}
import lakehouse.ingestion.core.control.{BatchStatus, FailureClass}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.{CommitMetadata, SchemaChange}
import lakehouse.ingestion.it.support.FileGenerator._
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{StringType, StructField}
import org.scalatest.Assertion
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Files as a producer leaves them, made from a seed (`FileGenerator`), through a run of their
 * source: files with a column more and a column less, records that cannot be parsed, empty
 * files and files sent twice, all in one delivery.
 *
 * What a run is to leave is said by the generator, record by record, and not read back from
 * the lake: every record that parses is in Bronze once for each file that has it, as it was
 * written and with the name of its file; every record that does not is in the quarantine of
 * the source, as it was written; and the control plane counts both.
 *
 * The first batch of a source makes its table, with the columns of all its files that have a
 * record, whatever the policy of its schema says; a file that lacks a column of its table is
 * taken, with nothing in it. A later delivery with a column more meets the policy (ADR-0025): under `add` the column is
 * added, under `rescue` its values are in `_rescued_data`, and under `fail` the batch waits
 * planned until the policy takes it. What is set apart is the same under each, and set apart
 * once.
 */
final class GeneratedFilesSpec extends AnyFunSuite with Matchers with GeneratedDeliveries {

  /** One run of a delivery that is all new: what it counted is what the delivery has. */
  private def take(of: Source, delivery: Delivery): Outcome.Ingested = {
    val done = ingested(launch(of))
    done.counts.rowsRead shouldBe Some(delivery.parsed + delivery.unparsed)
    done.counts.rowsWritten shouldBe Some(delivery.parsed)
    done.counts.rowsRejected shouldBe Some(delivery.unparsed)
    done.counts.bytesRead shouldBe Some(bytes(delivery))
    done
  }

  private val Everything =
    Mix(files = 4, added = 2, missing = 2, corrupt = 5, empty = 2, repeated = 2)

  test("JSON: a delivery with a file of every kind is in Bronze and in the quarantine as written") {
    for (seed <- Seq(11L, 12L, 13L)) withClue(s"seed $seed: ") {
      val orders = fileSource(format = "json", rejected = Some("0.5"))
      val delivery = deliver(seed, Format.Json, Everything)
      leave(orders, delivery)

      take(orders, delivery)

      // The columns of every file of the batch, and a file without one has nothing in it.
      columnsOf(orders) shouldBe (Columns :+ Added).toSet ++ EngineColumns.All
      written(orders, delivery.columns) shouldBe expected(delivery.columns, delivery)
      quarantinedOf(orders) shouldBe setApart(1, delivery)
      // Every file is taken, those with no record among them, and none is taken again.
      takenOf(orders).map(_._1) shouldBe delivery.files.map(_.name).sorted
      val version = tableVersion(orders)
      launch(orders) shouldBe a[Outcome.NothingNew]
      tableVersion(orders) shouldBe version
      assertLedger(orders)
    }
  }

  test("CSV: a delivery is in Bronze as written, and a later one without a column is taken") {
    val orders = fileSource(rejected = Some("0.5"))
    val first =
      deliver(21, Format.Csv, Mix(files = 5, corrupt = 5, empty = 3, repeated = 2), number = 1)
    // The delivery has both kinds of empty file: of no bytes, and of a header alone.
    first.of(_ == Kind.Empty).map(_.text.isEmpty).distinct should have size 2
    leave(orders, first)

    take(orders, first)

    columnsOf(orders) shouldBe Columns.toSet ++ EngineColumns.All
    written(orders, Columns) shouldBe expected(Columns, first)
    quarantinedOf(orders) shouldBe setApart(1, first)
    takenOf(orders).map(_._1) shouldBe first.files.map(_.name).sorted

    // The producer stops writing one of its columns.
    val second = deliver(21, Format.Csv, Mix(files = 0, missing = 3, corrupt = 2), number = 2)
    val Kind.Without(gone) = second.files.head.kind: @unchecked
    leave(orders, second)

    take(orders, second)

    columnsOf(orders) shouldBe Columns.toSet ++ EngineColumns.All
    val all = written(orders, Columns)
    all shouldBe expected(Columns, first, second)
    // The rows of the second delivery have nothing under the column, and those of the first do.
    val at = Columns.indexOf(gone)
    all.filter(_._1.contains("-d02-")).map(_._2(at)).distinct shouldBe Seq(None)
    all.filter(_._1.contains("-d01-")).map(_._2(at)) should contain noneOf (None, Some(""))
    quarantinedOf(orders) shouldBe (setApart(1, first) ++ setApart(2, second)).sorted
    launch(orders) shouldBe a[Outcome.NothingNew]
    assertLedger(orders)
  }

  test("CSV in a dialect of its own: a delivery is in Bronze and in the quarantine as written") {
    Seq(
      Dialect(';', '"', '\\', Charset.forName("windows-1252")) ->
        """delimiter: ";", escape: "\\", encoding: windows-1252""",
      Dialect('\t', '\'', '\'', Charset.forName("ISO-8859-1")) ->
        """delimiter: "\t", quote: "'", escape: "'", encoding: ISO-8859-1"""
    ).foreach { case (dialect, said) =>
      withClue(s"$dialect: ") {
        val orders = fileSource(options = s", csv: { $said }", rejected = Some("0.5"))
        val delivery =
          deliver(41, Format.Csv, Everything.copy(added = 0, missing = 0), dialect = dialect)
        leave(orders, delivery)

        take(orders, delivery)

        written(orders, Columns) shouldBe expected(Columns, delivery)
        quarantinedOf(orders) shouldBe setApart(1, delivery)
        assertLedger(orders)
      }
    }
  }

  test("a file sent twice is in Bronze twice, each time under its own name") {
    val orders = fileSource(format = "json")
    val delivery = deliver(31, Format.Json, Mix(files = 2, repeated = 1))
    val again = delivery.of(_.isInstanceOf[Kind.Again]).head
    val Kind.Again(original) = again.kind: @unchecked
    leave(orders, delivery)

    take(orders, delivery)

    // Bronze is what was received: telling the two apart, and keeping one, is Silver's (P10).
    val rows = written(orders, Seq("id"))
    rows.filter(_._1 == again.name).map(_._2) shouldBe rows.filter(_._1 == original).map(_._2)
    rows.filter(_._1 == again.name) should have size again.records.size.toLong
    assertLedger(orders)
  }

  // ---------------------------------------------------------------------------------------------
  // A delivery with a column more, under each policy of the schema (ADR-0025)
  // ---------------------------------------------------------------------------------------------

  /**
   * A source of CSV whose table a first delivery made, with the columns of the delivery, and a
   * second delivery with a file of every kind left for it: files with a column more and a
   * column less, records that cannot be parsed, empty files and files sent twice.
   */
  private def madeThenEverything(seed: Long, schema: String): (Source, Delivery, Delivery) = {
    val orders = fileSource(rejected = Some("0.5"), schema = Some(schema))
    val first = deliver(seed, Format.Csv, Mix(files = 3, corrupt = 2), number = 1)
    leave(orders, first)
    take(orders, first)
    columnsOf(orders) shouldBe Columns.toSet ++ EngineColumns.All
    val second = deliver(seed, Format.Csv, Everything, number = 2)
    leave(orders, second)
    (orders, first, second)
  }

  /** What the commit of the last batch of a source says of itself, as it is to say it. */
  private def lastCommitIs(of: Source, seq: Long, change: SchemaChange): Assertion = {
    val batch = batchOf(batchId(of, seq))
    DeltaTable
      .forPath(spark, bronze(of).uri)
      .history(1)
      .select("userMetadata")
      .head()
      .getString(0) shouldBe CommitMetadata(
      batch.committedBy.value,
      of.id,
      batch.id,
      change,
      state = Some(saidAfter(of, batch.id))
    ).text
  }

  private val ChannelAdded =
    SchemaChange.Unchanged.copy(added = Vector(StructField(Added, StringType)))

  test("CSV under add: a delivery with a column more adds it, and is in Bronze as written") {
    val (orders, first, second) = madeThenEverything(51, "on_new_column: add")

    take(orders, second).changed shouldBe
      Outcome.TableChanged(ChannelAdded, typeWideningTurnedOn = false)

    // The column at the end of the table; the rows of every file without it have nothing in it.
    columnsOf(orders) shouldBe (Columns :+ Added).toSet ++ EngineColumns.All
    written(orders, Columns :+ Added) shouldBe expected(Columns :+ Added, first, second)
    lastCommitIs(orders, 2, ChannelAdded)
    quarantinedOf(orders) shouldBe (setApart(1, first) ++ setApart(2, second)).sorted
    takenOf(orders).map(_._1) shouldBe (first.files ++ second.files).map(_.name).sorted
    launch(orders) shouldBe a[Outcome.NothingNew]
    assertLedger(orders)
  }

  test("CSV under rescue: the values of a column more are in _rescued_data, as written") {
    val (orders, first, second) = madeThenEverything(52, "on_new_column: rescue")

    take(orders, second)

    // The table takes no column of the source: each value of the column more is in the object
    // of its row, by its name, and the rows of the files without it have no object.
    columnsOf(orders) shouldBe Columns.toSet ++ EngineColumns.All
    written(orders, Columns) shouldBe expected(Columns, first, second)
    val rescued = spark.read
      .format("delta")
      .load(bronze(orders).uri)
      .select(col(EngineColumns.SourceFile), col("id"), col(EngineColumns.RescuedData))
      .collect()
      .map(row => (row.getString(0).split('/').last, row.getString(1), Option(row.getString(2))))
      .toSeq
      .sorted
    rescued shouldBe (first.files ++ second.files).flatMap { file =>
      file.records.map { record =>
        val value = record.get(Added).map(v => Json.obj(Added -> Json.fromString(v)).noSpaces)
        (file.name, record("id"), value)
      }
    }.sorted
    rescued.flatMap(_._3) should not be empty
    lastCommitIs(orders, 2, SchemaChange.Unchanged.copy(rescued = Vector(Added)))
    quarantinedOf(orders) shouldBe (setApart(1, first) ++ setApart(2, second)).sorted
    launch(orders) shouldBe a[Outcome.NothingNew]
    assertLedger(orders)
  }

  test("CSV under fail: a delivery with a column more waits planned, and is taken under add") {
    val (orders, first, second) = madeThenEverything(53, "on_new_column: fail")
    val version = tableVersion(orders)

    // Refused for good, by the column and the files that have it: one part of the read, whose
    // files share a header (ADR-0025 §7), each by its path in the landing zone.
    val directory = orders.id.value.replace('.', '_')
    val withTheColumn =
      second.files.filter(_.columns.contains(Added)).map(file => s"$directory/${file.name}")
    launch(orders) match {
      case refused: Outcome.Failed =>
        refused.failure shouldBe FailureClass.Permanent
        refused.message should include(
          s"the column $Added (STRING) of the files ${withTheColumn.sorted.mkString(", ")} is " +
            "not in the table"
        )
        refused.message should include("schema.on_new_column: fail")
      case other => fail(s"the column more was let through: $other")
    }
    batchOf(batchId(orders, 2)).status shouldBe BatchStatus.Planned
    tableVersion(orders) shouldBe version

    // The policy is the run's: under add the batch that waits is taken whole, and what it set
    // apart is set apart once, however many runs read it.
    val adding = fileSource(rejected = Some("0.5"), id = orders.id.value, schema = None)
    take(adding, second).batch shouldBe batchId(orders, 2)
    written(adding, Columns :+ Added) shouldBe expected(Columns :+ Added, first, second)
    lastCommitIs(adding, 2, ChannelAdded)
    quarantinedOf(adding) shouldBe (setApart(1, first) ++ setApart(2, second)).sorted
    launch(adding) shouldBe a[Outcome.NothingNew]
    assertLedger(adding, orders)
  }
}
