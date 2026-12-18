package lakehouse.ingestion.it.control

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{LeasedRun, Runs, VacuumGuard}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What keeps a vacuum from deleting (ADR-0034), asked of a real PostgreSQL: the runs in flight
 * that write a table, by the sources that write it and its layer, and since when. What a vacuum
 * does with the answer is `VacuumSpec`'s.
 *
 * A run starts when the test opens it, so a run that started before the horizon is one of a
 * table that keeps its files for a second, with a margin of an hour, and a run that started
 * after it, of one that keeps them for an hour: no test waits for a time to pass.
 */
final class VacuumGuardSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {

  private val timing = LeaseTiming(2.minutes)
  private val History = BackfillId.parse("history-2024").value
  private val Asked = OperatorRequest.of("ops", "load the history before start").value

  private def newSource(): Source = source(newSourceId().value)

  private def opened(start: RunStart, of: Source): LeasedRun =
    LeasedRun.open(database, start, versionOf(of), timing, TakenAtItsWord).value

  private def regular(of: Source, layer: Layer = Layer.Bronze): LeasedRun =
    opened(starting(of, layer), of)

  private def backfill(of: Source): LeasedRun = opened(
    starting(of).copy(kind = RunKind.Backfill, request = Some(Asked), backfill = Some(History)),
    of
  )

  /** A run of `of` that holds the lease of the compaction of a table: of the kind given. */
  private def ofATable(of: Source, kind: RunKind): LeasedRun = {
    val lease = LeaseKey.compaction(s"file:/srv/lake/bronze/${of.id}").value
    val table = of.targets.bronze.table
    val start = starting(of).copy(
      kind = kind,
      compacts = Option.when(kind == RunKind.Compact)(CompactedTable(table, lease)),
      vacuums = Option.when(kind == RunKind.Vacuum)(VacuumedTable(table, lease))
    )
    opened(start, of)
  }

  /** What a vacuum of a table that `sources` write is told, where every run in flight counts. */
  private def old(sources: Seq[Source], layer: Layer = Layer.Bronze): Option[VacuumGuard.InFlight] =
    database
      .run(VacuumGuard.look(_, sources.map(_.id), layer, retention = 1.second, margin = 1.hour))
      .inFlight

  test(
    "a run in flight of a source that writes the table, in its layer, keeps a vacuum from " +
      "deleting, of whatever sequence it is: the first that started is said"
  ) {
    val (ours, theirs, another) = (newSource(), newSource(), newSource())
    val first = regular(ours)
    val second = backfill(theirs)
    val third = backfill(ours)
    val elsewhere = regular(another)
    val inSilver = regular(ours, Layer.Silver)

    old(Seq(ours, theirs)) shouldBe Some(
      VacuumGuard.InFlight(
        first.start.id,
        ours.id,
        RunKind.Regular,
        database.run(Runs.find(_, first.start.id)).value.startedAt,
        LeaseKey.of(ours.id, Layer.Bronze),
        leaseRanOut = false
      )
    )
    // A backfill is a sequence of its own, with a lease of its own.
    val ofTheirs = old(Seq(theirs)).value
    (ofTheirs.run, ofTheirs.kind, ofTheirs.lease) shouldBe
      ((second.start.id, RunKind.Backfill, LeaseKey.backfill(theirs.id, Layer.Bronze, History)))
    // By the layer of the table: a run into Silver writes no table of Bronze, and that of a
    // source that the table is not given to writes neither.
    old(Seq(ours), Layer.Silver).map(_.run) shouldBe Some(inSilver.start.id)
    old(Seq(theirs), Layer.Silver) shouldBe None
    old(Seq(another)).map(_.run) shouldBe Some(elsewhere.start.id)

    // Once the first has ended, the next that started; and none once they all have.
    first.finish(RunEnd.Succeeded()) shouldBe true
    old(Seq(ours, theirs)).map(_.run) shouldBe Some(second.start.id)
    second.finish(RunEnd.Failed(FailureClass.Permanent, "it failed")) shouldBe true
    old(Seq(ours, theirs)).map(_.run) shouldBe Some(third.start.id)
    third.finish(RunEnd.Succeeded()) shouldBe true
    old(Seq(ours, theirs)) shouldBe None
    Seq(elsewhere, inSilver).foreach(_.finish(RunEnd.Succeeded()) shouldBe true)
  }

  test("a run that started after the table keeps its files from, and the margin, does not") {
    val ours = newSource()
    val running = regular(ours)
    def looked(retention: FiniteDuration, margin: FiniteDuration) =
      database.run(VacuumGuard.look(_, Seq(ours.id), Layer.Bronze, retention, margin))

    // A table that keeps its files for an hour: the run started long after its horizon.
    val before = databaseNow()
    val young = looked(retention = 1.hour, margin = 1.second)
    young.inFlight shouldBe None
    // The horizon is the time of the control plane, less what the table keeps a file for, to
    // the millisecond.
    young.horizon should (
      be >= before.minusSeconds(3600).minusMillis(1) and be <= databaseNow().minusSeconds(3600)
    )
    young.horizon.getNano % 1000000 shouldBe 0
    // The margin is added to the horizon: with one as long as the table keeps its files, every
    // run in flight counts.
    looked(retention = 1.hour, margin = 1.hour + 1.minute).inFlight.map(_.run) shouldBe
      Some(running.start.id)
    running.finish(RunEnd.Succeeded()) shouldBe true
  }

  test(
    "a run whose lease ran out counts for as long as it is running, and one that another " +
      "took over does not"
  ) {
    val ours = newSource()
    val frozen = regular(ours)
    frozen.close()
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(ours.id, Layer.Bronze).value
      ) shouldBe 1
    }

    // Nothing took its lease over: no later epoch is announced, and it may commit yet.
    val found = old(Seq(ours)).value
    (found.run, found.leaseRanOut) shouldBe ((frozen.start.id, true))

    // The next run of the source takes it over, and ends it: that one is in flight, and it not.
    val next = regular(ours)
    val now = old(Seq(ours)).value
    (now.run, now.leaseRanOut) shouldBe ((next.start.id, false))
    next.finish(RunEnd.Succeeded()) shouldBe true
    old(Seq(ours)) shouldBe None
  }

  test("neither a compaction nor a vacuum of a table is a run that writes it") {
    val (ours, theirs) = (newSource(), newSource())
    val compaction = ofATable(ours, RunKind.Compact)
    val vacuum = ofATable(theirs, RunKind.Vacuum)

    // Each holds the lease of its table, which the vacuum that asks would hold.
    old(Seq(ours, theirs)) shouldBe None
    compaction.finish(RunEnd.Succeeded()) shouldBe true
    vacuum.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a table is written by one source at the least") {
    intercept[IllegalArgumentException] {
      database.run(VacuumGuard.look(_, Nil, Layer.Bronze, 1.hour, 1.second))
    }
  }
}
