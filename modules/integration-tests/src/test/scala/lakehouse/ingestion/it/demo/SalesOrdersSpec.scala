package lakehouse.ingestion.it.demo

import java.time.Instant

import lakehouse.ingestion.it.demo.SalesOrders.{InSilver, Lake}
import lakehouse.ingestion.it.support.TableGenerator.Row
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the demo of the example source holds its lake to (`SalesOrders --verify`), and the rounds
 * that its table is filled in: no database and no session, the comparison alone. A verdict of
 * the demo is worth what this says that it refuses.
 */
final class SalesOrdersSpec extends AnyFunSuite with Matchers {

  private val At = Instant.parse("2026-06-01T10:00:00Z")

  private def row(key: Long, email: Option[String] = Some("a@example.org")): Row =
    Row(
      key,
      email.map(_.replace("a@", s"a$key@")),
      BigDecimal("10.50"),
      "paid",
      At.plusSeconds(key)
    )

  private def silver(of: Row, deleted: Boolean = false): InSilver =
    InSilver(
      of.orderId,
      of.customerEmail.map(_ => s"token-${of.orderId}"),
      of.amount,
      of.status,
      of.updatedAt,
      deleted
    )

  private def lake(source: Seq[Row], more: Seq[InSilver] = Nil): Lake =
    Lake(source.map(silver(_)) ++ more, source.map(r => r.orderId -> r.updatedAt).toSet)

  private val Source = Seq(row(1), row(2, email = None), row(3))

  test("a lake with a row of Silver and an image of Bronze for each row of the source holds") {
    SalesOrders.compare(Source, lake(Source), erased = Set.empty) shouldBe empty
  }

  test(
    "a key that the source no longer has holds where Silver marks it deleted, and not otherwise"
  ) {
    val left = silver(row(9), deleted = true)
    SalesOrders.compare(Source, lake(Source, Seq(left)), Set.empty) shouldBe empty

    val problems =
      SalesOrders.compare(Source, lake(Source, Seq(left.copy(deleted = false))), Set.empty)
    problems should have size 1
    problems.head should (include("no longer has") and include("9"))
  }

  test("a key of the source that Silver lacks, or has marked deleted, does not hold") {
    val found = lake(Source)
    val without = found.copy(silver = found.silver.filterNot(_.orderId == 2))
    SalesOrders.compare(Source, without, Set.empty).head should include("Silver lacks")

    val marked = found.copy(silver = found.silver.map(r => r.copy(deleted = r.orderId == 2)))
    SalesOrders.compare(Source, marked, Set.empty).head should include("Silver lacks")
  }

  test("two rows of Silver for a key do not hold") {
    val found = lake(Source)
    val twice = found.copy(silver = found.silver :+ found.silver.head)
    SalesOrders.compare(Source, twice, Set.empty).head should include("more than one row")
  }

  test("a value of Silver that is not the source's does not hold: amount, status or moment") {
    val found = lake(Source)
    def changed(change: InSilver => InSilver) =
      found.copy(silver = found.silver.map(r => if (r.orderId == 3) change(r) else r))

    Seq[InSilver => InSilver](
      _.copy(amount = BigDecimal("10.51")),
      _.copy(status = "sent"),
      r => r.copy(updatedAt = r.updatedAt.plusMillis(1))
    ).foreach { change =>
      val problems = SalesOrders.compare(Source, changed(change), Set.empty)
      problems should have size 1
      problems.head should (include("other values") and include("3"))
    }
    // The same amount with another scale is the same amount.
    SalesOrders.compare(
      Source,
      changed(_.copy(amount = BigDecimal("10.5"))),
      Set.empty
    ) shouldBe empty
  }

  test("an email of the source in a row of Silver does not hold, whichever row has it") {
    val found = lake(Source)
    val clear = found.copy(silver = found.silver.map { r =>
      if (r.orderId == 1) r.copy(customerEmail = Source(2).customerEmail) else r
    })
    SalesOrders.compare(Source, clear, Set.empty).head should include("in clear")
  }

  test("an email where the source has none, and none where it has one, do not hold") {
    val found = lake(Source)
    def emailOf(key: Long, email: Option[String]) =
      found.copy(silver =
        found.silver.map(r => if (r.orderId == key) r.copy(customerEmail = email) else r)
      )

    SalesOrders.compare(Source, emailOf(2, Some("token")), Set.empty).head should include(
      "where the source has none"
    )
    SalesOrders.compare(Source, emailOf(1, None), Set.empty).head should include(
      "where the source has none"
    )
  }

  test("a row of the source whose image Bronze lacks does not hold") {
    val found = lake(Source)
    val older = found.copy(bronze = found.bronze - (3L -> Source(2).updatedAt) + (3L -> At))
    SalesOrders.compare(Source, older, Set.empty).head should (include("Bronze lacks") and include(
      "3"
    ))
  }

  test("an erased key holds only where neither table nor the source has a row of it") {
    val rest = Source.filterNot(_.orderId == 3)
    SalesOrders.compare(rest, lake(rest), erased = Set(3L)) shouldBe empty

    val marked = lake(rest, Seq(silver(row(3), deleted = true)))
    SalesOrders.compare(rest, marked, Set(3L)).head should include(
      "Silver has rows of keys that were erased"
    )

    val inBronze = lake(rest).copy(bronze = lake(rest).bronze + (3L -> At))
    SalesOrders.compare(rest, inBronze, Set(3L)).head should include(
      "Bronze has rows of keys that were erased"
    )

    SalesOrders.compare(Source, lake(Source), Set(3L)).map(_.takeWhile(_ != ':')) shouldBe Seq(
      "Silver has rows of keys that were erased",
      "Bronze has rows of keys that were erased",
      "the source still has keys that were erased, and a run brings them back"
    )
  }

  test("a table is filled a round a week from its start, the last one cut where it ends") {
    val from = Instant.parse("2026-07-01T00:00:00Z")
    val rounds = SalesOrders.rounds(from, from.plusSeconds(16L * 24 * 3600))

    rounds.map(_.lower) shouldBe Seq(0L, 7L, 14L).map(days => from.plusSeconds(days * 24 * 3600))
    rounds.map(_.upper) shouldBe Seq(7L, 14L, 16L).map(days => from.plusSeconds(days * 24 * 3600))
    SalesOrders.rounds(from, from) shouldBe empty
  }
}
