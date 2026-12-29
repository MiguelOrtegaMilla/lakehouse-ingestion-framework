package lakehouse.ingestion.it.ingestion

import java.sql.Timestamp
import java.time.temporal.ChronoUnit
import java.time.Instant

import scala.concurrent.duration._
import scala.util.Using

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{EngineColumns, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.watermark.WatermarkPlan
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.{CommitMetadata, SchemaChange}
import lakehouse.ingestion.it.support.TableGenerator
import lakehouse.ingestion.it.support.TableGenerator._
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{DecimalType, StringType, StructField}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A table of a database changed by its applications, made from a seed (`TableGenerator`), and
 * read by a run of its source after each round of changes: rows inserted, updated and deleted,
 * rows that share a moment, rows changed twice before they are read, and transactions left
 * open while a batch is read.
 *
 * What each batch is to have is said by the generator, and not read back from the lake: the
 * rows that a reader sees when the batch is read, those of its window for a load by a
 * watermark, all of them for a full load. Each batch is compared with that, row by row and
 * value by value; and each thing that a load is to get right, or is known to get wrong, is
 * said of the rows that the generator made for it, so that a failure names it.
 *
 * The windows are decided by the configuration alone, a `start` and a range that are months
 * behind any clock, so nothing here depends on the time: the moment of every row is the
 * generator's. What the margin of a load does against the clock of a source is in
 * `JdbcIngestionSpec`.
 *
 * Between two rounds the owner may alter the table (P9, ADR-0025): each batch is then what the
 * policy of the source makes of the table as it is when the batch is read, and its commit says
 * what it changed, against the table as the batch before left it.
 */
final class GeneratedTableSpec extends AnyFunSuite with Matchers with JdbcIngestionSuite {

  import GeneratedTableSpec._

  private val Start = Instant.parse("2026-01-01T00:00:00Z")

  /** The window of the `n`th batch of a source of `IncrementalLoad`: the `n`th day of 2026. */
  private def day(n: Int): Window =
    Window(Start.plus((n - 1).toLong, ChronoUnit.DAYS), Start.plus(n.toLong, ChronoUnit.DAYS))

  private val IncrementalLoad =
    s"""load:
       |  mode: incremental
       |  watermark: { column: updated_at, safety_margin: 1m, start: "$Start" }
       |  max_batch_range: 1d""".stripMargin

  private val Everything =
    Mix(
      inserts = 6,
      updates = 3,
      deletes = 2,
      ties = 3,
      replaced = 2,
      moved = 2,
      lost = 2,
      early = 2
    )

  /** The rounds of each seed: a batch is read after each, and one more after the last. */
  private val Rounds = 4

  // ---------------------------------------------------------------------------------------------
  // The source, and what a run left
  // ---------------------------------------------------------------------------------------------

  /** A source of a table of orders, as the generator makes one, read as `sales_ro`. */
  private def ordersSource(table: String, load: String): Source =
    jdbcSource(s"public.$table", load)

  /** A run that commits a batch of `expected` rows, and the count of the batch as it said. */
  private def readBy(of: Source, expected: Vector[Row]): Outcome.Ingested = {
    val done = ingested(launch(of, reading()))
    val count = Some(expected.size.toLong)
    (done.counts.rowsRead, done.counts.rowsWritten, done.counts.rowsRejected) shouldBe
      ((count, count, Some(0L)))
    // A batch with no row writes nothing.
    done.outputs.isEmpty shouldBe expected.isEmpty
    done
  }

  /** Each row of Bronze, as the source had it, with the batch that wrote it. */
  private def images(of: Source): Vector[(Long, Row)] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select(
        col("order_id"),
        col("customer_email"),
        col("amount"),
        col("status"),
        col("updated_at"),
        col(EngineColumns.BatchSeq)
      )
      .collect()
      .map { row =>
        row.getLong(5) -> Row(
          row.getLong(0),
          Option(row.getString(1)),
          BigDecimal(row.getDecimal(2)),
          row.getString(3),
          momentOf(row.get(4))
        )
      }
      .toVector
      .sortBy { case (batch, row) => (batch, row.orderId) }

  /** A moment of `updated_at`, as Spark reads it back. */
  private def momentOf(value: Any): Instant = value match {
    case at: Timestamp => at.toInstant
    case at: Instant => at
    case other => fail(s"updated_at read as $other")
  }

  /** The rows of Bronze by the batch that wrote them, each batch by key. */
  private def batches(of: Source): Map[Long, Vector[Row]] =
    images(of).groupBy(_._1).map { case (batch, rows) => batch -> rows.map(_._2) }

  /** The batches of a row, by its key and its moment: one image of it. */
  private def batchesOfImage(of: Vector[(Long, Row)], row: Row): Vector[Long] =
    of.collect {
      case (batch, image) if image.orderId == row.orderId && image.updatedAt == row.updatedAt =>
        batch
    }

  // ---------------------------------------------------------------------------------------------
  // The generator, against a database
  // ---------------------------------------------------------------------------------------------

  test("the generator writes what it says, and what it holds is seen once it is committed") {
    asOwner(TableGenerator.create(_, "generated_itself"))
    val first = round(5, 1, day(1), Table.Empty, Everything.copy(updates = 0, deletes = 0))

    val held = write(first, "generated_itself", ownersConnection)
    try {
      // Another connection, as a reader: what is held is not there yet.
      asOwner(readBack(_, "generated_itself")) shouldBe
        first.whenRead(Table.Empty).rows.values.toVector
      held.commit()
    } finally held.close()
    val table = first.afterwards(Table.Empty)
    asOwner(readBack(_, "generated_itself")) shouldBe table.rows.values.toVector

    val second = round(5, 2, day(2), table, Everything)
    write(second, "generated_itself", ownersConnection).close()
    // The held transaction was never committed: it is as if it had not been.
    asOwner(readBack(_, "generated_itself")) shouldBe
      second.whenRead(table).rows.values.toVector
  }

  /** The columns of a table of the database, in their order, with their types. */
  private def shapeOf(table: String): Shape =
    asOwner { c =>
      Using.resource(c.createStatement()) { statement =>
        val columns = statement.executeQuery(
          "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute " +
            s"WHERE attrelid = 'public.$table'::regclass AND attnum > 0 AND NOT attisdropped " +
            "ORDER BY attnum"
        )
        Shape(
          Iterator
            .continually(columns.next())
            .takeWhile(identity)
            .map(_ => columns.getString(1) -> columns.getString(2))
            .toVector
        )
      }
    }

  test("the generator alters the table as it says, and no alteration waits on a held one") {
    val name = "generated_altered"
    asOwner(TableGenerator.create(_, name))
    shapeOf(name) shouldBe Shape.Created

    // An alteration while a transaction is held fails, and does not hang: the table is as it was.
    val first = round(6, 1, day(1), Table.Empty, Everything.copy(updates = 0, deletes = 0))
    val held = write(first, name, ownersConnection)
    try {
      val refused = the[IllegalStateException] thrownBy
        alter(Alteration.AddChannel, name, ownersConnection, lockTimeout = 200.millis)
      refused.getMessage shouldBe
        s"$name is held by a transaction that is open: commit or close it before an alteration"
      shapeOf(name) shouldBe Shape.Created
      held.commit()
    } finally held.close()

    // Each alteration, and a round after it, made for the table as it is then.
    Seq(
      Alteration.AddChannel,
      Alteration.DropEmail,
      Alteration.WidenAmount,
      Alteration.AmountAsText
    ).zipWithIndex.foldLeft(first.afterwards(Table.Empty)) { case (table, (alteration, i)) =>
      withClue(s"$alteration: ") {
        alter(alteration, name, ownersConnection)
        val before = table.altered(alteration)
        shapeOf(name) shouldBe before.shape
        asOwner(readBack(_, name)) shouldBe before.rows.values.toVector

        val made = round(6, i + 2, day(i + 2), before, Everything)
        val held = write(made, name, ownersConnection)
        try {
          asOwner(readBack(_, name)) shouldBe made.whenRead(before).rows.values.toVector
          held.commit()
        } finally held.close()
        val after = made.afterwards(before)
        asOwner(readBack(_, name)) shouldBe after.rows.values.toVector
        after
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A load by a watermark
  // ---------------------------------------------------------------------------------------------

  test("a watermark: each batch has the rows of its window committed when it was read") {
    for (seed <- Seq(21L, 22L, 23L)) withClue(s"seed $seed: ") {
      val name = s"generated_by_window_$seed"
      asOwner(TableGenerator.create(_, name))
      val orders = ordersSource(name, IncrementalLoad)

      // Round by round: the changes, the batch of their window, and then what was held.
      val (table, rounds, expected) =
        (1 to Rounds + 1).foldLeft(
          (Table.Empty, Vector.empty[Round], Map.empty[Long, Vector[Row]])
        ) { case ((before, done, expected), n) =>
          val made =
            if (n > Rounds) None
            else {
              val mix = if (n == 1) Everything.copy(updates = 0, deletes = 0) else Everything
              Some(round(seed, n, day(n), before, mix))
            }
          val held = made.map(write(_, name, ownersConnection))
          try {
            val read = made.fold(before)(_.whenRead(before))
            val rows = read.visibleIn(day(n))

            val batch = readBy(orders, rows)

            // The window is the one that the configuration says, and the watermark its end.
            val window = WatermarkPlan.fromJson(batchOf(batch.batch).plan).value
            (window.lower, window.upper) shouldBe (Some(day(n).lower) -> day(n).upper)
            watermarkOf(orders) shouldBe Some(day(n).upper)
            held.foreach(_.commit())
            (made.fold(before)(_.afterwards(before)), done ++ made, expected + (n.toLong -> rows))
          } finally held.foreach(_.close())
        }

      // Each batch is what the source had committed in its window when it was read, and Bronze
      // has nothing else.
      batches(orders) shouldBe expected.filter(_._2.nonEmpty)
      val all = images(orders)

      rounds.foreach { made =>
        val k = made.number.toLong
        withClue(s"round $k: ") {
          // Rows that share a moment are in one batch, those at a bound as well: at the upper
          // bound of a window, in its batch; a microsecond after its lower bound, in its batch,
          // and not in the one before.
          made.ties.foreach { case (at, keys) =>
            all.filter(_._2.updatedAt == at).map(_._1).distinct shouldBe Vector(k)
            all.filter(_._2.updatedAt == at).map(_._2.orderId) should contain allElementsOf keys
          }
          // A row replaced before its window was read is there in its second image alone.
          made.replaced.foreach { case (first, second) =>
            batchesOfImage(all, first) shouldBe empty
            batchesOfImage(all, second) shouldBe Vector(k)
          }
          // A row moved to the next window is read once, in the batch of that window.
          made.moved.foreach { case (first, second) =>
            batchesOfImage(all, first) shouldBe empty
            batchesOfImage(all, second) shouldBe Vector(k + 1)
          }
          // A row whose transaction was open while its window was read is lost: the source has
          // it, behind the watermark, and no batch read it. It is the known limit of a load by
          // a column (ADR-0020), pinned here.
          made.lost.foreach { row =>
            all.filter(_._2.orderId == row.orderId) shouldBe empty
            table.rows.get(row.orderId) shouldBe Some(row)
            watermarkOf(orders).value.isAfter(row.updatedAt) shouldBe true
          }
          // A row whose transaction committed before its window was read is in its batch.
          made.early.foreach(row => batchesOfImage(all, row) shouldBe Vector(k + 1))
          // A row that was deleted is still in Bronze, as it was last read, and nothing says
          // that it is gone: a load by a watermark sees no delete (ADR-0009).
          made.deleted.foreach { row =>
            all.filter(_._2.orderId == row.orderId).map(_._2).lastOption shouldBe Some(row)
            table.rows.contains(row.orderId) shouldBe false
          }
        }
      }
      // What the source has and Bronze does not is what was lost.
      val inBronze = all.map(_._2).toSet
      table.rows.values.filterNot(inBronze).toSet shouldBe rounds.flatMap(_.lost).toSet
      assertLedger(orders)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A full load
  // ---------------------------------------------------------------------------------------------

  test("a full load: each batch is the table as it was committed when it was read") {
    val name = "generated_whole"
    asOwner(TableGenerator.create(_, name))
    val orders = ordersSource(name, FullLoad)

    val (table, rounds, expected) =
      (1 until Rounds).foldLeft((Table.Empty, Vector.empty[Round], Map.empty[Long, Vector[Row]])) {
        case ((before, done, expected), n) =>
          val mix = if (n == 1) Everything.copy(updates = 0, deletes = 0) else Everything
          val made = round(31, n, day(n), before, mix)
          val held = write(made, name, ownersConnection)
          try {
            val rows = made.whenRead(before).rows.values.toVector
            readBy(orders, rows).batch shouldBe batchId(orders, n.toLong)
            held.commit()
            (made.afterwards(before), done :+ made, expected + (n.toLong -> rows))
          } finally held.close()
      }

    // Each batch is the whole table as it was committed when it was read: what a transaction
    // held then is not in it.
    val snapshots = batches(orders)
    snapshots shouldBe expected
    rounds.foreach { made =>
      val k = made.number.toLong
      withClue(s"round $k: ") {
        // What a transaction held while the table was read is in the snapshot after.
        (made.lost ++ made.early).foreach { row =>
          snapshots(k).map(_.orderId) should not contain row.orderId
          if (k + 1 < Rounds) snapshots(k + 1) should contain(row)
        }
        // A row that was deleted is in the snapshot before, and missing from its own.
        made.deleted.foreach { row =>
          snapshots(k - 1).map(_.orderId) should contain(row.orderId)
          snapshots(k).map(_.orderId) should not contain row.orderId
        }
      }
    }

    // The table is emptied. Its batch is the table whole, with no row: a commit of its
    // transaction alone, with no file, which says to Silver that the rows of the source are gone
    // (ADR-0028 §8). The snapshots before it are as they were.
    val emptied = emptying(Rounds, day(Rounds), table)
    write(emptied, name, ownersConnection).close()
    asOwner(readBack(_, name)) shouldBe empty
    val before = DeltaTable.forPath(spark, bronze(orders).uri).history(1).head().getLong(0)

    val last = ingested(launch(orders, reading()))

    last.batch shouldBe batchId(orders, Rounds.toLong)
    (last.counts.rowsRead, last.counts.rowsWritten, last.counts.rowsRejected) shouldBe
      ((Some(0L), Some(0L), Some(0L)))
    last.outputs shouldBe Seq(BatchOutput(orders.targets.bronze.table, before + 1))
    batchOf(last.batch).status shouldBe BatchStatus.Committed
    batches(orders) shouldBe expected
    assertLedger(orders)
  }

  // ---------------------------------------------------------------------------------------------
  // A table that its owner alters (ADR-0025)
  // ---------------------------------------------------------------------------------------------

  private def imageOf(row: Row, amountAsText: Boolean): Image =
    Image(
      row.orderId,
      row.customerEmail,
      Option.when(!amountAsText)(row.amount),
      Option.when(amountAsText)(row.amount.bigDecimal.toPlainString),
      row.status,
      row.updatedAt,
      row.channel
    )

  /** Each row of Bronze of a table that its owner altered, by the batch that wrote it, by key. */
  private def alteredImages(of: Source): Map[Long, Vector[Image]] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select(
        col("order_id"),
        col("customer_email"),
        col("amount"),
        col("amount_text"),
        col("status"),
        col("updated_at"),
        col("channel"),
        col(EngineColumns.BatchSeq)
      )
      .collect()
      .toVector
      .map { row =>
        row.getLong(7) -> Image(
          row.getLong(0),
          Option(row.getString(1)),
          Option(row.getDecimal(2)).map(BigDecimal(_)),
          Option(row.getString(3)),
          row.getString(4),
          momentOf(row.get(5)),
          Option(row.getString(6))
        )
      }
      .groupBy(_._1)
      .map { case (batch, rows) => batch -> rows.map(_._2).sortBy(_.orderId) }

  /** What the commit of the rows of a batch of a source says of itself. */
  private def commitOf(of: Source, seq: Long): String = {
    val batch = batchOf(batchId(of, seq))
    val version = batch.outputs.value.find(_.table == of.targets.bronze.table).value.version.value
    DeltaTable
      .forPath(spark, bronze(of).uri)
      .history()
      .where(col("version") === version)
      .select("userMetadata")
      .head()
      .getString(0)
  }

  test("a watermark over a table that its owner alters: each batch is as its policy makes it") {
    val name = "generated_altered_by_window"
    asOwner(TableGenerator.create(_, name))
    val policy = """on_new_column: add, on_missing_column: "null", on_type_change: widen"""
    val orders = jdbcSource(s"public.$name", IncrementalLoad, schema = Some(policy))
    // Once the amount is text, which is no widening, its way on: a column of Bronze of its own.
    val renamed = jdbcSource(
      s"public.$name",
      IncrementalLoad,
      id = orders.id.value,
      schema = Some(s"$policy, renames: { amount: amount_text }")
    )
    val alterations = Map(
      2 -> Alteration.AddChannel,
      3 -> Alteration.DropEmail,
      4 -> Alteration.WidenAmount,
      5 -> Alteration.AmountAsText
    )
    val asText = 5
    val last = 5

    // Round by round: the alteration before it, its changes, the batch of their window, and then
    // what was held. A batch after the last round reads what the last held.
    val (_, expected) = (1 to last + 1).foldLeft((Table.Empty, Map.empty[Long, Vector[Image]])) {
      case ((table, expected), n) =>
        val before = alterations.get(n).fold(table) { alteration =>
          alter(alteration, name, ownersConnection)
          table.altered(alteration)
        }
        val made = Option.when(n <= last) {
          val mix = if (n == 1) Everything.copy(updates = 0, deletes = 0) else Everything
          round(43, n, day(n), before, mix)
        }
        val held = made.map(write(_, name, ownersConnection))
        try {
          val rows = made.fold(before)(_.whenRead(before)).visibleIn(day(n))
          if (n == asText) {
            // No widening: the batch is refused for good, and waits planned for a way on.
            launch(orders, reading()) match {
              case refused: Outcome.Failed =>
                refused.failure shouldBe FailureClass.Permanent
                refused.message should include(
                  s"the column amount is DECIMAL(16,2) in the table and STRING in the table " +
                    s"public.$name"
                )
                refused.message should include("schema.renames")
              case other => fail(s"the run did not fail: $other")
            }
            batchesOf(orders).last shouldBe ((asText.toLong, "PLANNED"))
          }
          val batch = readBy(if (n >= asText) renamed else orders, rows)
          batch.batch shouldBe batchId(orders, n.toLong)
          held.foreach(_.commit())
          val images = rows.map(imageOf(_, amountAsText = n >= asText))
          (made.fold(before)(_.afterwards(before)), expected + (n.toLong -> images))
        } finally held.foreach(_.close())
    }

    // Each batch is what the source had committed in its window when it was read, as the table
    // was then: nothing in a column before it was added, or after it was dropped.
    alteredImages(orders) shouldBe expected.filter(_._2.nonEmpty)
    typesOf(orders) shouldBe Seq(
      "order_id" -> "BIGINT",
      "customer_email" -> "STRING",
      "amount" -> "DECIMAL(16,2)",
      "status" -> "STRING",
      "updated_at" -> "TIMESTAMP",
      "channel" -> "STRING",
      "amount_text" -> "STRING"
    )
    typeWideningOf(orders) shouldBe Some("true")

    // The commit of each batch says what it changed of the table as the batch before left it,
    // and the first, which made the table, nothing.
    val unchanged = SchemaChange.Unchanged
    val noEmail = Vector("customer_email")
    Map(
      1L -> unchanged,
      2L -> unchanged.copy(added = Vector(StructField("channel", StringType))),
      3L -> unchanged.copy(missing = noEmail),
      4L -> unchanged.copy(
        widened = Vector(SchemaChange.Widening("amount", DecimalType(12, 2), DecimalType(16, 2))),
        missing = noEmail
      ),
      5L -> unchanged.copy(
        added = Vector(StructField("amount_text", StringType)),
        missing = noEmail :+ "amount"
      ),
      6L -> unchanged.copy(missing = noEmail :+ "amount")
    ).foreach { case (seq, change) =>
      withClue(s"batch $seq: ") {
        val batch = batchOf(batchId(orders, seq))
        commitOf(orders, seq) shouldBe CommitMetadata(
          batch.committedBy.value,
          orders.id,
          batch.id,
          change,
          state = Some(saidAfter(orders, batch.id))
        ).text
      }
    }
    assertLedger(orders)
  }
}

object GeneratedTableSpec {

  /**
   * A row of Bronze of a table that its owner altered: the amount of the source in the column
   * of its type, `amount` while it is a number and `amount_text` once it is text.
   */
  final private case class Image(
      orderId: Long,
      email: Option[String],
      amount: Option[BigDecimal],
      amountText: Option[String],
      status: String,
      updatedAt: Instant,
      channel: Option[String]
  )
}
