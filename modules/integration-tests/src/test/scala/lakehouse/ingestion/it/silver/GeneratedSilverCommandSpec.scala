package lakehouse.ingestion.it.silver

import java.sql.Timestamp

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
 * that Bronze has already, which Silver has once.
 *
 * The windows are decided by the configuration alone, months behind any clock, as in
 * `GeneratedTableSpec`: nothing here depends on the time.
 */
final class GeneratedSilverCommandSpec
    extends AnyFunSuite
    with Matchers
    with GeneratedSilverCommands {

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

      // A backfill of the first two days reads them as the table has them now: the rows that
      // Bronze has already, again, and those that the transactions kept from their windows.
      val again = table.rows.values.toVector
        .filter(row => day(1).holds(row.updatedAt) || day(2).holds(row.updatedAt))
      val lost = rounds.filter(_.number <= 2).flatMap(_.lost)
      lost should not be empty
      again should contain allElementsOf lost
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
      intoSilver(staged, orders)

      // Bronze has the rows that it had twice, and Silver once, with the lost rows besides.
      val images = spark.read.format("delta").load(bronze(orders).uri)
      again.filterNot(lost.contains).foreach { row =>
        images
          .where(
            col("order_id") === row.orderId && col("updated_at") === Timestamp.from(row.updatedAt)
          )
          .count() shouldBe 2L
      }
      silverOf(orders) shouldBe lastOf(read ++ again)
      lost.foreach(row => silverOf(orders).map(_._1) should contain(row))
      assertLedger(orders)
    }
}
