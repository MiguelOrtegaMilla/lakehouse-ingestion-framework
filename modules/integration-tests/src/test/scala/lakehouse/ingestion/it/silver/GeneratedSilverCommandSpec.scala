package lakehouse.ingestion.it.silver

import java.sql.Timestamp
import java.time.temporal.ChronoUnit

import scala.util.matching.Regex

import lakehouse.ingestion.core.config.{EngineColumns, Source}
import lakehouse.ingestion.it.control.ReadsTheViews
import lakehouse.ingestion.it.support.TableGenerator._
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A table of a database changed by its applications (`TableGenerator`), taken to Silver by the
 * commands of a deployment, each in a process of its own, as an orchestrator starts them: `run`
 * of the source into Bronze after each round of changes, `run --layer silver` after it, and
 * `backfill` of a stretch already read. What Silver has after each command is compared with
 * what the generator says that it is to have, and not with what Bronze has: the last image of
 * each key that the batches of Bronze were to read. A full load is `GeneratedSilverFullLoadCommandSpec`.
 *
 * Each case is run in a deployment of each way that a batch of Silver keeps its rows
 * (ADR-0029): as a profile has it by default, where batches of a few rows keep them on the disks
 * of their run; and with every batch staging its rows (`silver.staging.from_rows: 0`), where the
 * staging of the source is empty, and has no file, after each command, and each batch has its
 * commit there. It is the run of the staging from end to end.
 *
 * The rounds have what `GeneratedTableSpec` reads into Bronze: rows inserted, updated and
 * deleted, rows that share a moment, rows changed twice before they are read, and transactions
 * left open while a batch is read; and between two of them the owner adds a column and widens
 * another, which Bronze and then Silver follow. A load by a watermark sees no delete, and keeps
 * the last image that it read of a key that is gone. A row that a transaction kept from its
 * window is lost to the regular sequence, and a backfill of that stretch reads it, with the rows
 * that Bronze has already, which Silver has once. Those have the values of their rows, and the
 * run into Silver after the backfill does not write them again (P12.0): it writes the lost rows
 * alone, says so on its line and in the view of the runs, and every other row is as the change
 * that last wrote it left it. Before the backfill the owner corrects two orders and stamps them
 * back in its stretch: their images come late, after the rows that Silver has of them, and the
 * view tells them from those that are their rows.
 *
 * The windows are decided by the configuration alone, months behind any clock, as in
 * `GeneratedTableSpec`: nothing here depends on the time.
 */
final class GeneratedSilverCommandSpec
    extends AnyFunSuite
    with Matchers
    with GeneratedSilverCommands
    with ReadsTheViews {

  /** What Silver says of the change that last wrote each row of a source: its run, batch and version of Bronze. */
  private def writesOf(of: Source): Map[Long, (String, Long, Long)] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select(
        col("order_id"),
        col(EngineColumns.RunId),
        col(EngineColumns.BatchSeq),
        col(EngineColumns.BronzeVersion)
      )
      .collect()
      .map(row => row.getLong(0) -> ((row.getString(1), row.getLong(2), row.getLong(3))))
      .toMap

  /** The number of the batch of Silver that the line of a run into Silver says it committed. */
  private def batchOf(of: Source, said: String): Long =
    s"committed the batch ${Regex.quote(app(of).toString)}#(\\d+)".r
      .findFirstMatchIn(said)
      .fold(fail(s"no batch of Silver committed in: $said"))(_.group(1).toLong)

  /** What the view of the runs says that a batch of Silver of a source read, wrote and did not. */
  private def countsOf(of: Source, seq: Long): Seq[Seq[String]] =
    read(
      "SELECT rows_read::text, rows_written::text, rows_rejected::text, " +
        "rows_superseded::text, rows_not_applied::text, rows_late::text, " +
        "rows_unchanged::text FROM observability.runs " +
        "WHERE source_id = ? AND layer = 'silver' AND batch_seq = ? AND status = 'SUCCEEDED'",
      of.id.value,
      java.lang.Long.valueOf(seq)
    )

  // ---------------------------------------------------------------------------------------------
  // A table read by its watermark, altered, and a stretch of it read again by a backfill
  // ---------------------------------------------------------------------------------------------

  /** The rounds of a source by its watermark: a batch after each, and one more after the last. */
  private val Rounds = 4

  /** What the owner does to the table before a round: a column added, and another widened. */
  private val Alterations = Map(2 -> Alteration.AddChannel, 3 -> Alteration.WidenAmount)

  for ((way, staged) <- Ways)
    test(s"a table read by its watermark and altered, to Silver by command, $way") {
      val name = s"to_silver_by_window_${if (staged) "staged" else "kept"}"
      asOwner(create(_, name))
      val policy = """schema: { on_new_column: add, on_type_change: widen }"""
      val orders = ordersSource(name, ByItsWatermark, policy)
      val seed = if (staged) 61L else 62L

      // Round by round: the alteration before it, its changes, the batch of its window into
      // Bronze, then what was held, and the batch of Silver after it.
      val (table, rounds, read) =
        (1 to Rounds + 1).foldLeft((Table.Empty, Vector.empty[Round], Vector.empty[Row])) {
          case ((was, done, read), n) =>
            val before = Alterations.get(n).fold(was) { alteration =>
              alter(alteration, name, ownersConnection)
              was.altered(alteration)
            }
            val made =
              Option.when(n <= Rounds)(
                round(seed, n, day(n), before, if (n == 1) First else Everything)
              )
            val held = made.map(write(_, name, ownersConnection))
            val rows =
              try {
                val rows = made.fold(before)(_.whenRead(before)).visibleIn(day(n))
                intoBronze(staged, orders)
                held.foreach(_.commit())
                rows
              } finally held.foreach(_.close())
            intoSilver(staged, orders)
            withClue(s"round $n: ")(silverOf(orders) shouldBe lastOf(read ++ rows))
            (made.fold(before)(_.afterwards(before)), done ++ made, read ++ rows)
        }

      // A load by a watermark sees no delete: a row that is gone is in Silver as it was last
      // read. And a row that a transaction kept from its window is not.
      val deleted = rounds.flatMap(_.deleted).map(_.orderId).toSet
      silverOf(orders).map(_._1.orderId).toSet should contain allElementsOf deleted
      rounds.flatMap(_.lost).foreach { row =>
        silverOf(orders).map(_._1.orderId) should not contain row.orderId
      }
      typesOf(orders) should contain("amount" -> "DECIMAL(16,2)")

      // Two orders whose last change is of a later day are corrected, and stamped back in the
      // second: no window of the regular sequence holds them again, and Silver has a later image
      // of each.
      val stampedBack = table.rows.values.toVector
        .filterNot(row => table.spared(row.orderId))
        .filter(row => day(3).holds(row.updatedAt) || day(4).holds(row.updatedAt))
        .take(2)
        .zipWithIndex
        .map { case (row, i) =>
          row.copy(
            amount = row.amount + 1,
            updatedAt = day(2).lower.plus(12L + i, ChronoUnit.HOURS)
          )
        }
      stampedBack should have size 2
      asOwner { c =>
        stampedBack.foreach { row =>
          execute(
            c,
            s"UPDATE $name SET amount = ${row.amount}, updated_at = '${row.updatedAt}' " +
              s"WHERE order_id = ${row.orderId}"
          )
        }
      }

      // A backfill of the first two days reads them as the table has them now: the rows that
      // Bronze has already, again, those that the transactions kept from their windows, and the
      // two that were stamped back.
      val again = table
        .after(stampedBack.map(Change.Update(_)))
        .rows
        .values
        .toVector
        .filter(row => day(1).holds(row.updatedAt) || day(2).holds(row.updatedAt))
      val lost = rounds.filter(_.number <= 2).flatMap(_.lost)
      lost should not be empty
      again should contain allElementsOf lost
      again should contain allElementsOf stampedBack
      val wroteBefore = writesOf(orders)
      command(staged)(
        on(
          orders,
          "backfill",
          "--backfill",
          "two-days",
          "--from",
          day(1).lower.toString,
          "--to",
          day(2).upper.toString,
          "--reason",
          "what the open transactions kept from the first two windows"
        )
      )
      val said = intoSilver(staged, orders)

      // Bronze has the rows that it had twice, and Silver once, with the lost rows besides. The
      // images of the orders that were stamped back are in Bronze, and in Silver the later ones.
      val images = spark.read.format("delta").load(bronze(orders).uri)
      again.filterNot(lost.contains).foreach { row =>
        images
          .where(
            col("order_id") === row.orderId && col("updated_at") === Timestamp.from(row.updatedAt)
          )
          .count() shouldBe (if (stampedBack.contains(row)) 1L else 2L)
      }
      silverOf(orders) shouldBe lastOf(read ++ again)
      stampedBack.foreach(row => silverOf(orders).map(_._1) should not contain row)
      lost.foreach(row => silverOf(orders).map(_._1) should contain(row))

      // The run into Silver read every image of the backfill and wrote the lost rows alone: the
      // others were given to its merge and not applied (P12.0), two because they came late, and
      // the rest because they have the values of their rows. Its line says what it wrote, and the
      // view of the runs tells the two apart, as whoever reads it reads it.
      val lostKeys = lost.map(_.orderId).toSet
      val notApplied = again.size - lostKeys.size
      val unchanged = notApplied - stampedBack.size
      unchanged should be > 0
      said should include(s"${again.size} rows read, ${lostKeys.size} written, 0 rejected")
      val seq = batchOf(orders, said)
      countsOf(orders, seq) shouldBe Seq(
        Seq(again.size, lostKeys.size, 0, 0, notApplied, stampedBack.size, unchanged)
          .map(_.toString)
      )
      // Each row read again is as the change that last wrote it left it: its run, its batch
      // and its version of Bronze. A lost row is of the batch of the run.
      val wroteAfter = writesOf(orders)
      again.map(_.orderId).filterNot(lostKeys).foreach { key =>
        withClue(s"the order $key: ")(wroteAfter(key) shouldBe wroteBefore(key))
      }
      lostKeys.foreach(key => wroteAfter(key)._2 shouldBe seq)
      assertLedger(orders)
    }
}
