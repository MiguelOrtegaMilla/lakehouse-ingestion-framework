package lakehouse.ingestion.it.silver

import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.sql.Timestamp
import java.time.temporal.ChronoUnit
import java.time.Instant

import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Source}
import lakehouse.ingestion.core.control.{FailureClass, OperatorRequest}
import lakehouse.ingestion.engine.IngestionService
import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.SilverCursor
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Unreadable}
import lakehouse.ingestion.it.support.CapturedLogs
import lakehouse.ingestion.it.support.TableGenerator
import lakehouse.ingestion.it.support.TableGenerator._
import org.apache.logging.log4j.Level
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the ranges of a source leave in Silver is what a rebuild of the same Bronze leaves
 * (ADR-0028 §9), end to end: by the service, on real tables through the coordinated LogStore,
 * with a real control plane, for a table of a database read by a watermark with a lookback.
 *
 * It is the load whose images have an order of the source, so that the guard of the `MERGE`
 * compares two parts of an order (ADR-0028 §3, §4), and whose last stretch every batch reads
 * again, so that an image comes to Silver once more at a later version, where it has the values
 * of its row and is not written again (P12.0). The table is changed by
 * its applications (`TableGenerator`): rows inserted, updated and deleted, rows that share a
 * moment, rows changed twice before they are read, and transactions left open while a batch is
 * read. And by hand, for what the generator does not make: a column that marks a row deleted,
 * and an image stamped before the one that Silver has of its key.
 *
 * Each source runs into Silver as Bronze takes its batches, by ranges after its first batch,
 * some of one batch of Bronze and some of two. The table that they leave is compared with what
 * Bronze has, last image by key, and then with what a rebuild of the same Bronze leaves in its
 * place: the rebuild that the engine plans once an operator sets change data off for the table
 * of Bronze, which adds no row to it. Every column is compared but those of the write that left
 * the values of a row (`_run_id`, `_batch_seq`, `_bronze_version`), and of `_deleted_at` whether
 * it has a moment: the moment is that of the batch that marked the row. A rebuild writes every
 * row, with the version of the last image of its key; the ranges leave the version of the first
 * that they wrote, since an image with the values of its row is not written (P12.0). Each case
 * says the versions of both.
 *
 * The windows are decided by the configuration alone, a `start` and a range that are months
 * behind any clock, as in `GeneratedTableSpec`: nothing here depends on the time.
 *
 * And a rename of the watermark column in Bronze, after which the ranges would not leave what
 * Bronze has: it is refused in Silver, until its state is reset (ADR-0030 §3; P10.12).
 */
final class SilverEquivalenceSpec extends AnyFunSuite with Matchers with WatermarkedSources {

  import SilverEquivalenceSpec._

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the source changed in Silver").value

  /** The window of the `n`th round of the generator: the `n`th day of 2026. */
  private def day(n: Int): Window =
    Window(Start.plus((n - 1).toLong, ChronoUnit.DAYS), Start.plus(n.toLong, ChronoUnit.DAYS))

  /** An operator sets change data off for the table of Bronze of a source: a version more. */
  private def changeDataOff(of: Source): Long = {
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(of).uri}` " +
          "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
      )
      .collect(): Unit
    versionAt(bronze(of))
  }

  /**
   * What Silver has of a source: every column, by its name, and every row, by its key; of the
   * columns of the write that left the values of a row, none, and of `_deleted_at` whether it has
   * a moment.
   */
  private def silverTable(of: Source): SilverTable = {
    val read = spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
    val rows = read
      .drop(EngineColumns.RunId, EngineColumns.BatchSeq, EngineColumns.BronzeVersion)
      .withColumn(EngineColumns.DeletedAt, col(EngineColumns.DeletedAt).isNotNull)
    val columns = rows.columns.toSeq.sorted
    SilverTable(
      columns,
      rows
        .select(columns.map(name => col(name)): _*)
        .orderBy("order_id")
        .collect()
        .toSeq
        .map(_.toSeq)
    )
  }

  private def momentOf(value: Any): Instant = value match {
    case at: Timestamp => at.toInstant
    case at: Instant => at
    case other => fail(s"a moment read as $other")
  }

  // ---------------------------------------------------------------------------------------------
  // A table that its applications change
  // ---------------------------------------------------------------------------------------------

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

  /** The rounds of each seed: a batch of Bronze is read after each, and one more after the last. */
  private val Rounds = 4

  /**
   * The batches of Bronze after which the source runs into Silver: the first is a rebuild, and
   * the range after the third has two batches of Bronze.
   */
  private val SilverAfter = Set(1, 2, 4, 5)

  /** Each image of Bronze of the source: its row, and the batch of Bronze that read it. */
  private def imagesOf(of: Source): Vector[(Long, Image)] =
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
      .toVector
      .map { row =>
        row.getLong(5) -> Image(
          row.getLong(0),
          Option(row.getString(1)),
          BigDecimal(row.getDecimal(2)),
          row.getString(3),
          momentOf(row.get(4))
        )
      }

  /** What Silver has of a source of the generator, as its rows say it. */
  private def ordersIn(of: Source): Vector[OrderInSilver] =
    rowsIn(
      of,
      "order_id",
      "customer_email",
      "amount",
      "status",
      "updated_at",
      EngineColumns.SourceOrder,
      EngineColumns.BronzeVersion,
      EngineColumns.IsDeleted
    ).map { row =>
      OrderInSilver(
        Image(
          row.getLong(0),
          Option(row.getString(1)),
          BigDecimal(row.getDecimal(2)),
          row.getString(3),
          momentOf(row.get(4))
        ),
        momentOf(row.get(5)),
        row.getLong(6),
        row.getBoolean(7)
      )
    }

  private def rowsIn(of: Source, columns: String*): Vector[org.apache.spark.sql.Row] = {
    val read: DataFrame = spark.read.format("delta").load(silver(of).uri)
    read
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select(columns.map(name => col(name)): _*)
      .orderBy("order_id")
      .collect()
      .toVector
  }

  test("a watermark with a lookback: the ranges leave in Silver what a rebuild of Bronze leaves") {
    for (seed <- Seq(41L, 42L, 43L)) withClue(s"seed $seed: ") {
      val name = s"silver_generated_$seed"
      asOwner(TableGenerator.create(_, name))
      val orders = watermarked(name)

      // Round by round: the changes, the batch of Bronze of their window, what was held, and
      // then, after some batches, a run into Silver.
      val (versions, cursor) =
        (1 to Rounds + 1).foldLeft((Map.empty[Long, Long], Option.empty[Long], Table.Empty)) {
          case ((versions, cursor, before), n) =>
            val made =
              if (n > Rounds) None
              else {
                val mix = if (n == 1) Everything.copy(updates = 0, deletes = 0) else Everything
                Some(round(seed, n, day(n), before, mix))
              }
            val held = made.map(write(_, name, ownersConnection))
            val version =
              try {
                val version = bronzeBatch(orders)
                held.foreach(_.commit())
                version
              } finally held.foreach(_.close())
            val after = versions + (n.toLong -> version)
            val moved =
              if (!SilverAfter(n)) cursor
              else
                withClue(s"the run into Silver after the batch $n of Bronze: ") {
                  // What Silver has of each key before a range.
                  val had = cursor.map(_ => ordersIn(orders).map(row => row.image.orderId -> row))
                  val done = ingested(toSilver(orders))
                  val seq = done.batch.seq.value
                  (cursor, had) match {
                    case (Some(from), Some(had)) =>
                      planOf(orders, seq) shouldBe Range(from, version, None)
                      // The images of the batches of Bronze of the range, and the last of each
                      // key, by its moment and then by its version: it is after the row of its
                      // key, an image that the lookback read again among them, since it came at
                      // a later version (ADR-0028 §4). It is written where it is not what
                      // Silver has of its key, its version aside: one that the lookback read
                      // again of a row that did not change is not (P12.0).
                      val read = imagesOf(orders).filter { case (batch, _) =>
                        after(batch) > from
                      }
                      val changes = read
                        .groupBy(_._2.orderId)
                        .values
                        .map(_.maxBy { case (batch, image) => (image.updatedAt, after(batch)) })
                        .map { case (batch, image) =>
                          OrderInSilver(image, image.updatedAt, after(batch), deleted = false)
                        }
                      val before = had.toMap
                      val written = changes.filterNot { is =>
                        before.get(is.image.orderId).exists(_.copy(version = is.version) == is)
                      }
                      info(
                        s"seed $seed, the range after the batch $n of Bronze: ${changes.size} " +
                          s"keys, ${written.size} written, ${changes.size - written.size} as " +
                          "Silver had them"
                      )
                      (done.counts.rowsRead, done.counts.rowsWritten) shouldBe
                        ((Some(read.size.toLong), Some(written.size.toLong)))
                      ordersIn(orders) shouldBe
                        (before ++ written.map(is => is.image.orderId -> is)).values.toVector
                          .sortBy(_.image.orderId)
                    case _ => planOf(orders, seq) shouldBe Rebuild(version, None, None)
                  }
                  Some(version)
                }
            (after, moved, made.fold(before)(_.afterwards(before)))
        } match { case (versions, cursor, _) => (versions, cursor.value) }

      // What Silver has is the last image of each key that Bronze has, by its moment and then
      // by the version that brought it: a row that the source deleted is there as it was last
      // read, since a load by a watermark sees no delete, and nothing marks it. Its version is
      // that of the first such image that a range wrote, which each range said above (P12.0):
      // a rebuild has that of the last, below.
      val images = imagesOf(orders)
      val last = images
        .groupBy(_._2.orderId)
        .values
        .map(_.maxBy { case (batch, image) => (image.updatedAt, versions(batch)) })
        .map { case (batch, image) =>
          OrderInSilver(image, image.updatedAt, versions(batch), deleted = false)
        }
        .toVector
        .sortBy(_.image.orderId)
      ordersIn(orders).map(_.copy(version = 0L)) shouldBe last.map(_.copy(version = 0L))
      // The lookback read images again: the rows that share the last moment of a day among
      // them, which the range of the batches 3 and 4 of Bronze has twice.
      images.size should be > images.map(_._2).distinct.size
      cursorOf(orders).value shouldBe SilverCursor(cursor, None)

      // A rebuild of the same Bronze leaves the same table.
      val byRanges = silverTable(orders)
      val head = changeDataOff(orders)
      val rebuilt = ingested(toSilver(orders))
      planOf(orders, rebuilt.batch.seq.value) shouldBe
        Rebuild(head, Some(cursor), None, Some(Unreadable.ChangeDataOff))
      (rebuilt.counts.rowsRead, rebuilt.counts.rowsWritten) shouldBe
        ((Some(images.size.toLong), Some(last.size.toLong)))
      silverTable(orders) shouldBe byRanges
      ordersIn(orders) shouldBe last
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A table read whole at every batch
  // ---------------------------------------------------------------------------------------------

  /**
   * A source of a table of `sales` with a table of Silver, read whole at every batch.
   *
   * @param more what else the file says, whole lines
   */
  private def whole(table: String, more: String = ""): Source = {
    val id = newSourceId().value
    val path = id.replace('.', '/')
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "${pg.jdbcUrl("sales")}"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.$table
           |load: { mode: full }
           |keys: [order_id]
           |$more
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  /** What Silver has of a source of a table read whole: each row, its version, and its mark. */
  private def wholeIn(of: Source): Vector[(Image, Long, Boolean)] =
    rowsIn(
      of,
      "order_id",
      "customer_email",
      "amount",
      "status",
      "updated_at",
      EngineColumns.BronzeVersion,
      EngineColumns.IsDeleted
    ).map { row =>
      (
        Image(
          row.getLong(0),
          Option(row.getString(1)),
          BigDecimal(row.getDecimal(2)),
          row.getString(3),
          momentOf(row.get(4))
        ),
        row.getLong(5),
        row.getBoolean(6)
      )
    }

  /**
   * What Silver is to have of the snapshots of a full load up to the `k`th, made of its images
   * alone (ADR-0028 §8), as a rebuild has it: each key as its last snapshot had it; there, as of
   * the `k`th, where the `k`th has it, and deleted where it does not, as of the first snapshot
   * after the last that had it. A range keeps the version of a row that it does not write
   * (`keeping`).
   *
   * @param versions the version of Bronze of each snapshot, by its number
   */
  private def snapshotsUpTo(
      images: Vector[(Long, Image)],
      versions: Map[Long, Long],
      k: Long
  ): Vector[(Image, Long, Boolean)] =
    images
      .filter(_._1 <= k)
      .groupBy(_._2.orderId)
      .values
      .map(_.maxBy(_._1))
      .map { case (seen, image) =>
        if (seen == k) (image, versions(k), false) else (image, versions(seen + 1), true)
      }
      .toVector
      .sortBy(_._1.orderId)

  /**
   * What a range leaves where Silver had `had`, and is to have `is` by the snapshots alone: a row
   * whose image and mark are those that Silver had keeps the version that it had, since its
   * change has the values of its row and is not written (P12.0).
   */
  private def keeping(
      had: Vector[(Image, Long, Boolean)],
      is: Vector[(Image, Long, Boolean)]
  ): Vector[(Image, Long, Boolean)] = {
    val before = had.map(row => row._1.orderId -> row).toMap
    is.map { case row @ (image, _, deleted) =>
      before.get(image.orderId).filter(was => was._1 == image && was._3 == deleted).getOrElse(row)
    }
  }

  test(
    "a full load: the ranges leave in Silver what a rebuild of Bronze leaves, to an empty table"
  ) {
    for (seed <- Seq(51L, 52L, 53L)) withClue(s"seed $seed: ") {
      val name = s"silver_whole_$seed"
      asOwner(TableGenerator.create(_, name))
      val orders = whole(name)

      // Round by round, each a snapshot of the table as it is committed when it is read, with
      // what a transaction held then in the next; and a last round that deletes every row, whose
      // snapshot has none. After some, a run into Silver: a rebuild, a range of one snapshot, one
      // of two, and the one of no rows.
      val (versions, last) =
        (1 to Rounds + 1).foldLeft(
          (Map.empty[Long, Long], Option.empty[(Long, Long)], Table.Empty)
        ) { case ((versions, read, before), n) =>
          val made =
            if (n > Rounds) emptying(n, day(n), before)
            else {
              val mix = if (n == 1) Everything.copy(updates = 0, deletes = 0) else Everything
              round(seed, n, day(n), before, mix)
            }
          val held = write(made, name, ownersConnection)
          val version =
            try {
              val version = bronzeBatch(orders)
              held.commit()
              version
            } finally held.close()
          val after = versions + (n.toLong -> version)
          val moved =
            if (!SilverAfter(n)) read
            else
              withClue(s"the run into Silver after the snapshot $n: ") {
                // What Silver has of each key before a range.
                val had = read.map(_ => wholeIn(orders))
                val done = ingested(toSilver(orders))
                val images = imagesOf(orders)
                val is = snapshotsUpTo(images, after, n.toLong)
                (read, had) match {
                  case (Some((previous, from)), Some(had)) =>
                    planOf(orders, done.batch.seq.value) shouldBe Range(from, version, None)
                    // Every key of the snapshots of the range is a change, and the merge marks
                    // the rows of the table whose keys none of them has. Each is written where
                    // it is not what Silver has of its key, its version aside: the image of a
                    // row that did not change since the snapshot that Silver has is not
                    // (P12.0). The rows that it wrote are those that Silver did not have.
                    val inRange = images.filter(_._1 > previous)
                    val changed = inRange.map(_._2.orderId).toSet
                    val there = images.filter(_._1 == previous).map(_._2.orderId).toSet
                    val left = keeping(had, is)
                    val written = left.count(row => !had.contains(row))
                    val keys = (changed ++ there).size
                    info(
                      s"seed $seed, the range after the snapshot $n: $keys keys, $written " +
                        s"written, ${keys - written} as Silver had them"
                    )
                    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe
                      ((Some(inRange.size.toLong), Some(written.toLong)))
                    wholeIn(orders) shouldBe left
                  case _ =>
                    planOf(orders, done.batch.seq.value) shouldBe Rebuild(version, None, None)
                    wholeIn(orders) shouldBe is
                }
                Some(n.toLong -> version)
              }
          (after, moved, made.afterwards(before))
        } match { case (versions, read, _) => (versions, read.value) }

      // The last snapshot has no row: every key is marked, each as of its own snapshot.
      val images = imagesOf(orders)
      wholeIn(orders).map(_._3).distinct shouldBe Vector(true)
      wholeIn(orders).map(_._2).distinct.size should be > 1
      cursorOf(orders).value shouldBe SilverCursor(last._2, None)

      // A rebuild of the same Bronze leaves the same table.
      val byRanges = silverTable(orders)
      val head = changeDataOff(orders)
      val rebuilt = ingested(toSilver(orders))
      planOf(orders, rebuilt.batch.seq.value) shouldBe
        Rebuild(head, Some(last._2), None, Some(Unreadable.ChangeDataOff))
      (rebuilt.counts.rowsRead, rebuilt.counts.rowsWritten) shouldBe
        ((Some(images.size.toLong), Some(images.map(_._2.orderId).distinct.size.toLong)))
      silverTable(orders) shouldBe byRanges
      wholeIn(orders) shouldBe snapshotsUpTo(images, versions, (Rounds + 1).toLong)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A table with a column that marks a row deleted
  // ---------------------------------------------------------------------------------------------

  /** What Silver has of a source of such a table, as its rows say it. */
  private def markedIn(of: Source): Vector[MarkedInSilver] =
    rowsIn(
      of,
      "order_id",
      "amount",
      "deleted",
      EngineColumns.SourceOrder,
      EngineColumns.BronzeVersion,
      EngineColumns.IsDeleted
    ).map { row =>
      MarkedInSilver(
        row.getLong(0),
        BigDecimal(row.getDecimal(1)).toInt,
        row.getBoolean(2),
        momentOf(row.get(3)),
        row.getLong(4),
        row.getBoolean(5)
      )
    }

  test("a column that marks a row, and an image stamped before the row: as a rebuild has them") {
    markedTable("marked_orders")
    val marked =
      watermarked("marked_orders", more = "deletes: { strategy: deleted_flag, column: deleted }")

    // Day 1. The order 4 is in the last six hours of its window: the next batch reads it again.
    stamp("marked_orders", 1, 10, deleted = false, on(1, 10))
    stamp("marked_orders", 2, 20, deleted = false, on(1, 11))
    stamp("marked_orders", 3, 30, deleted = false, on(1, 12))
    stamp("marked_orders", 4, 40, deleted = false, on(1, 20))
    val first = bronzeBatch(marked)
    ingested(toSilver(marked))

    // Day 2: an order changed, one marked deleted, and one changed late in the day.
    stamp("marked_orders", 1, 11, deleted = false, on(2, 10))
    stamp("marked_orders", 2, 20, deleted = true, on(2, 11))
    stamp("marked_orders", 3, 31, deleted = false, on(2, 22))
    val second = bronzeBatch(marked)
    val two = ingested(toSilver(marked))
    planOf(marked, 2) shouldBe Range(first, second, None)
    // The order 4, read again, is a later change of the same values: it is after its row, and
    // has its values, and is given and not written (P12.0).
    (two.counts.rowsRead, two.counts.rowsWritten) shouldBe ((Some(4L), Some(3L)))
    (two.counts.rowsSuperseded, two.counts.rowsNotApplied) shouldBe ((Some(0L), Some(1L)))
    two.counts.rowsLate shouldBe Some(0L)

    // Day 3: the order 3 is written with a moment before the one that Silver has of it, as a
    // transaction that took its moment and committed hours later leaves it, which the lookback
    // reads; the order 2 is back; and a new one.
    stamp("marked_orders", 3, 32, deleted = false, on(2, 20))
    stamp("marked_orders", 2, 21, deleted = false, on(3, 5))
    stamp("marked_orders", 5, 50, deleted = false, on(3, 8))
    val third = bronzeBatch(marked)
    val (three, logged) = CapturedLogs.under(classOf[IngestionService].getName, Level.INFO)(
      ingested(toSilver(marked))
    )
    planOf(marked, 3) shouldBe Range(second, third, None)
    // The image of the order 3 is not after its row, and changes nothing: the run says it.
    (three.counts.rowsRead, three.counts.rowsWritten) shouldBe ((Some(3L), Some(2L)))
    // And records it, as a change that it did not apply (ADR-0032 §6).
    (three.counts.rowsSuperseded, three.counts.rowsNotApplied) shouldBe ((Some(0L), Some(1L)))
    three.counts.rowsLate shouldBe Some(1L)
    logged
      .filter(_.level == Level.INFO)
      .map(_.message)
      .filter(_.startsWith(s"of the 3 changes of ${three.batch}")) should have size 1

    // Days 4 and 5, one batch of Bronze each, and one range of Silver for both.
    stamp("marked_orders", 5, 50, deleted = true, on(4, 1))
    stamp("marked_orders", 1, 12, deleted = false, on(4, 2))
    val fourth = bronzeBatch(marked)
    stamp("marked_orders", 1, 13, deleted = false, on(5, 3))
    val fifth = bronzeBatch(marked)
    val four = ingested(toSilver(marked))
    planOf(marked, 4) shouldBe Range(third, fifth, None)
    (four.counts.rowsRead, four.counts.rowsWritten) shouldBe ((Some(3L), Some(2L)))
    fourth should be < fifth

    // The last change of each key, by its moment and then by its version. The order 3 keeps the
    // image of the second day, which the source no longer has: what came late changes nothing
    // that is newer (ADR-0028 §4). The order 4 keeps the version that wrote it first: its image
    // read again was not written (P12.0).
    val ranged = Vector(
      MarkedInSilver(1, 13, deleted = false, on(5, 3), fifth, isDeleted = false),
      MarkedInSilver(2, 21, deleted = false, on(3, 5), third, isDeleted = false),
      MarkedInSilver(3, 31, deleted = false, on(2, 22), second, isDeleted = false),
      MarkedInSilver(4, 40, deleted = false, on(1, 20), first, isDeleted = false),
      MarkedInSilver(5, 50, deleted = true, on(4, 1), fourth, isDeleted = true)
    )
    markedIn(marked) shouldBe ranged
    // The row that is marked has the moment of the batch that marked it.
    val byRanges = silverTable(marked)
    byRanges.rows.map(_(byRanges.columns.indexOf(EngineColumns.DeletedAt))) shouldBe
      Seq(false, false, false, false, true)

    // A rebuild of the same Bronze leaves the same table: it reads the fourteen images of the
    // five batches of Bronze.
    val head = changeDataOff(marked)
    val rebuilt = ingested(toSilver(marked))
    planOf(marked, 5) shouldBe Rebuild(head, Some(fifth), None, Some(Unreadable.ChangeDataOff))
    (rebuilt.counts.rowsRead, rebuilt.counts.rowsWritten) shouldBe ((Some(14L), Some(5L)))
    silverTable(marked) shouldBe byRanges
    // It writes every row, with the version of its last image: the order 4 as of the second
    // batch, which read it again (P12.0).
    markedIn(marked) shouldBe ranged.updated(3, ranged(3).copy(version = second))
  }

  test(
    "a rename of the watermark column in Bronze is refused in Silver, until its state is reset"
  ) {
    markedTable("renamed_orders")
    val before = watermarked("renamed_orders")
    stamp("renamed_orders", 1, 10, deleted = false, on(1, 10))
    bronzeBatch(before)
    ingested(toSilver(before))
    // Day 2: the order 1 changes, and Bronze reads it; Silver does not, yet.
    stamp("renamed_orders", 1, 11, deleted = false, on(2, 10))
    bronzeBatch(before)

    // From the next batch on, Bronze has the watermark column under another name, and its rows
    // of before have nothing under it: Silver would take the change of the day 2 for older than
    // the row that it has, keep the order 1 of the day 1, and say nothing.
    val renamed = watermarked(
      "renamed_orders",
      more = "schema: { renames: { updated_at: modified } }",
      id = before.id.value
    )
    stamp("renamed_orders", 2, 20, deleted = false, on(3, 10))
    bronzeBatch(renamed)
    val refused = failed(toSilver(renamed))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(
      "schema.renames.updated_at of the source was not renamed and is modified: the watermark " +
        "column is under another name in Bronze"
    )
    refused.message should include("reset-state --layer silver")
    statuses(renamed) shouldBe Seq((1L, "COMMITTED"))

    // Reset, the rows of the source are made again from all that Bronze has: those of before
    // the rename have no order, and are ordered by the version that brought them.
    actions.resetSilver(renamed, versionOf(renamed), asked) shouldBe
      a[OperatorActions.Outcome.Done]
    ingested(toSilver(renamed))
    rowsIn(renamed, "order_id", "amount").map { row =>
      row.getLong(0) -> BigDecimal(row.getDecimal(1)).toInt
    } shouldBe Vector(1L -> 11, 2L -> 20)
  }

  /** What Silver has of a source of a marked table read whole, as its rows say it. */
  private def wholeMarkedIn(of: Source): Vector[(Long, Int, Boolean, Long, Boolean)] =
    rowsIn(
      of,
      "order_id",
      "amount",
      "deleted",
      EngineColumns.BronzeVersion,
      EngineColumns.IsDeleted
    ).map { row =>
      (
        row.getLong(0),
        BigDecimal(row.getDecimal(1)).toInt,
        row.getBoolean(2),
        row.getLong(3),
        row.getBoolean(4)
      )
    }

  private def remove(table: String, ids: Long*): Unit =
    asOwner(execute(_, s"DELETE FROM $table WHERE order_id IN (${ids.mkString(", ")})"))

  test("a full load whose rows a column marks: by the column or by the snapshot, as a rebuild") {
    markedTable("marked_whole")
    val marked =
      whole("marked_whole", more = "deletes: { strategy: deleted_flag, column: deleted }")
    // The moments say nothing to a full load: each row is stamped the same.
    def put(id: Long, amount: Int, deleted: Boolean): Unit =
      stamp("marked_whole", id, amount, deleted, on(1, 1))

    (1L to 4L).foreach(id => put(id, id.toInt * 10, deleted = false))
    val first = bronzeBatch(marked)
    ingested(toSilver(marked))

    // The order 2 marked by its column, the order 3 gone, and a new one.
    put(2, 20, deleted = true)
    remove("marked_whole", 3)
    put(5, 50, deleted = false)
    val second = bronzeBatch(marked)
    val two = ingested(toSilver(marked))
    planOf(marked, 2) shouldBe Range(first, second, None)
    // Four images, and the row that the snapshot does not have. The images of the orders 1 and 4
    // have the values of their rows, and are not written (P12.0).
    (two.counts.rowsRead, two.counts.rowsWritten) shouldBe ((Some(4L), Some(3L)))

    // Two snapshots for one range: the order 2 back, the order 5 marked by its column and then
    // gone, and the order 1 changed.
    put(2, 21, deleted = false)
    put(5, 50, deleted = true)
    val third = bronzeBatch(marked)
    remove("marked_whole", 5)
    put(1, 11, deleted = false)
    val fourth = bronzeBatch(marked)
    ingested(toSilver(marked))
    planOf(marked, 3) shouldBe Range(second, fourth, None)

    // The order 3 back, and the order 4 marked by its column.
    put(3, 31, deleted = false)
    put(4, 40, deleted = true)
    val fifth = bronzeBatch(marked)
    ingested(toSilver(marked))

    // The orders 1 and 2 as of the fourth snapshot: the fifth has them as they are, and does not
    // write them again (P12.0).
    val ranged = Vector(
      (1L, 11, false, fourth, false),
      (2L, 21, false, fourth, false),
      (3L, 31, false, fifth, false),
      (4L, 40, true, fifth, true),
      // Marked by its column in the third snapshot, and gone from the fourth: its last image, as
      // of the first snapshot that does not have it.
      (5L, 50, true, fourth, true)
    )
    wholeMarkedIn(marked) shouldBe ranged
    third should be < fourth

    // A rebuild of the same Bronze leaves the same table: it reads the nineteen images of the
    // five snapshots.
    val byRanges = silverTable(marked)
    val head = changeDataOff(marked)
    val rebuilt = ingested(toSilver(marked))
    planOf(marked, 5) shouldBe Rebuild(head, Some(fifth), None, Some(Unreadable.ChangeDataOff))
    (rebuilt.counts.rowsRead, rebuilt.counts.rowsWritten) shouldBe ((Some(19L), Some(5L)))
    silverTable(marked) shouldBe byRanges
    // It writes every row, with the version of its last image: the orders 1 and 2 as of the
    // fifth snapshot (P12.0).
    wholeMarkedIn(marked) shouldBe ranged.map { row =>
      if (row._1 <= 2L) row.copy(_4 = fifth) else row
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A table of Bronze that another source gives columns of the engine
  // ---------------------------------------------------------------------------------------------

  test("a range of Silver is read across the version at which files gave Bronze their columns") {
    // The table of Bronze of a table of a database has no file of a row, until a source of
    // files that writes it too brings its first batch (ADR-0008): a version in the middle of
    // what the Silver of the first source reads next, which changes the schema of the table
    // and none of its rows.
    val name = "silver_beside_files"
    markedTable(name)
    val orders = watermarked(name)
    val files = fileSource(
      format = "parquet",
      table = Some(orders.targets.bronze.table.value),
      schema = Some("on_new_column: fail, on_missing_column: fail")
    )
    def order(id: Long, amount: Int, at: Instant): Unit =
      stamp(name, id, amount, deleted = false, at)
    def columnsOfBronze: Seq[String] =
      spark.read.format("delta").load(bronze(orders).uri).columns.toSeq

    order(1, 10, on(1, 10))
    order(2, 20, on(1, 11))
    val first = bronzeBatch(orders)
    ingested(toSilver(orders)): Unit
    cursorOf(orders).value shouldBe SilverCursor(first, None)
    columnsOfBronze should not contain EngineColumns.SourceFile

    order(1, 11, on(2, 10))
    bronzeBatch(orders): Unit
    // The file has the columns of the table, with its types: nothing of the table changes but
    // the column that the read gives its rows.
    val written = workDir.resolve("orders-of-a-file")
    spark
      .sql(
        "SELECT CAST(900 AS BIGINT) AS order_id, CAST(9 AS DECIMAL(12,2)) AS amount, " +
          "false AS deleted, TIMESTAMP'2026-01-02 12:00:00' AS updated_at"
      )
      .coalesce(1)
      .write
      .parquet(written.toString)
    val part = Files.list(written).filter(_.toString.endsWith(".parquet")).findFirst().get
    val landed = directoryOf(files).resolve("a.parquet")
    Files.copy(part, landed)
    Files.setLastModifiedTime(landed, FileTime.from(anHourAgo))
    val gained = ingested(launch(files))
    gained.changed.schema shouldBe
      SchemaChange.Unchanged.copy(ofTheRead = EngineColumns.OfTheFile.toVector)
    val added = gained.outputs.find(_.table == orders.targets.bronze.table).value.version.value
    columnsOfBronze should contain(EngineColumns.SourceFile)

    order(3, 30, on(3, 10))
    val last = bronzeBatch(orders)
    added should (be > first and be < last)

    val done = ingested(toSilver(orders))
    planOf(orders, done.batch.seq.value) shouldBe Range(first, last, None)
    // The rows of its own source, of the versions before the columns and after them; and none
    // of the source of files, which has no Silver.
    rowsIn(orders, "order_id", "amount").map { row =>
      row.getLong(0) -> row.getDecimal(1).intValueExact()
    } shouldBe Vector(1L -> 11, 2L -> 20, 3L -> 30)
    spark.read.format("delta").load(silver(orders).uri).count() shouldBe 3
    cursorOf(orders).value shouldBe SilverCursor(last, None)
    assertLedger(orders)
    assertLedger(files)
  }
}

object SilverEquivalenceSpec {

  /** The values of a row of a table of the generator, as the source had them. */
  final private case class Image(
      orderId: Long,
      email: Option[String],
      amount: BigDecimal,
      status: String,
      updatedAt: Instant
  )

  /** A row of Silver of such a table: its image, and what its last change says. */
  final private case class OrderInSilver(
      image: Image,
      order: Instant,
      version: Long,
      deleted: Boolean
  )

  /** A row of Silver of a table whose rows are marked deleted. */
  final private case class MarkedInSilver(
      orderId: Long,
      amount: Int,
      deleted: Boolean,
      order: Instant,
      version: Long,
      isDeleted: Boolean
  )

  /** A table of Silver, as the specs compare two: its columns, and its rows by key. */
  final private case class SilverTable(columns: Seq[String], rows: Seq[Seq[Any]])
}
