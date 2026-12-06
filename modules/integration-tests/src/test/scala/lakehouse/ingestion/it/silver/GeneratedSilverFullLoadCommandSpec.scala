package lakehouse.ingestion.it.silver

import lakehouse.ingestion.it.support.TableGenerator._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A table of a database loaded whole, changed by its applications (`TableGenerator`), taken to
 * Silver by the commands of a deployment, each in a process of its own: `run` of the source into
 * Bronze after each round of changes, and `run --layer silver` after it. Each batch of Bronze is
 * a snapshot of the table, and Silver has after it the last image of each key that a snapshot
 * had, marked deleted where the last snapshot no longer has it (ADR-0028 §8). It is compared
 * with what the generator says, and not with what Bronze has.
 *
 * Each case is run in a deployment of each way that a batch of Silver keeps its rows
 * (ADR-0029), as `GeneratedSilverCommandSpec` is: by default, on the disks of their run, and
 * with every batch staging its rows.
 */
final class GeneratedSilverFullLoadCommandSpec
    extends AnyFunSuite
    with Matchers
    with GeneratedSilverCommands {

  // ---------------------------------------------------------------------------------------------
  // A full load, whose rows that are gone Silver marks deleted
  // ---------------------------------------------------------------------------------------------

  for ((way, staged) <- Ways)
    test(s"a table loaded whole, its deletes marked by its last snapshot, by command, $way") {
      val name = s"to_silver_whole_${if (staged) "staged" else "kept"}"
      asOwner(create(_, name))
      val orders = ordersSource(name, "{ mode: full }")
      val seed = if (staged) 71L else 72L

      // Each snapshot, and what Silver had of each key: the last image that a snapshot had,
      // marked where the last snapshot no longer has it.
      (1 to 3).foldLeft((Table.Empty, Map.empty[Long, Row])) { case ((before, seen), n) =>
        val made = round(seed, n, day(n), before, if (n == 1) First else Everything)
        val held = write(made, name, ownersConnection)
        val snapshot =
          try {
            val snapshot = made.whenRead(before).rows
            intoBronze(staged, orders)
            held.commit()
            snapshot
          } finally held.close()
        intoSilver(staged, orders)
        val now = seen ++ snapshot
        val expected = now.values.toVector
          .map(row => row -> !snapshot.contains(row.orderId))
          .sortBy(_._1.orderId)
        withClue(s"snapshot $n: ")(silverOf(orders) shouldBe expected)
        if (n > 1) silverOf(orders).count(_._2) should be > 0
        (made.afterwards(before), now)
      }
      assertLedger(orders)
    }
}
