package lakehouse.ingestion.it.control

import scala.concurrent.duration._

import io.circe.Json
import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{LeasedRun, Runs, VacuumGuard}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What keeps a vacuum from deleting (ADR-0034), asked of a real PostgreSQL: the runs in flight
 * that write a table, by the sources that write it and its layer, or by the batch that is
 * planned for it, and since when. What a vacuum does with the answer is `VacuumSpec`'s.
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
  private def old(
      sources: Seq[Source],
      layer: Layer = Layer.Bronze,
      table: Option[TableLocation] = None,
      inTurn: Seq[VacuumGuard.InTurn] = Nil
  ): Option[VacuumGuard.InFlight] =
    database.run {
      VacuumGuard
        .look(_, sources.map(_.id), layer, table.map(_.uri), 1.second, margin = 1.hour, inTurn)
    }.inFlight

  private def runsOut(key: LeaseKey): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
        "WHERE lease_key = ?",
      key.value
    ) shouldBe 1: Unit
  }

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
      database.run(VacuumGuard.look(_, Seq(ours.id), Layer.Bronze, None, retention, margin, Nil))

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
    runsOut(LeaseKey.of(ours.id, Layer.Bronze))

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

  test(
    "a run that another ended counts while the store has it in turn: of its source or with a " +
      "batch planned for the table, in its layer, and no run of a table"
  ) {
    val (ours, theirs) = (newSource(), newSource())
    val key = LeaseKey.of(ours.id, Layer.Bronze)
    def turnOf(run: LeasedRun, lease: LeaseKey = key, epoch: Long = 1L) =
      VacuumGuard.InTurn(run.start.id.uuid, lease.value, epoch)
    // It stalled, its lease ran out, and the run that took it over ended it and ended.
    val stalled = regular(ours)
    stalled.close()
    runsOut(key)
    val relief = regular(ours)
    relief.finish(RunEnd.Failed(FailureClass.Permanent, "its configuration was refused")) shouldBe
      true

    // Nothing is in flight, and the control plane alone says nothing of who commits yet.
    old(Seq(ours)) shouldBe None
    // The store has it in turn: it announced the epoch in force, and nothing a later one.
    val found = old(Seq(ours), inTurn = Seq(turnOf(stalled, epoch = 7L))).value
    (found.run, found.source, found.kind, found.lease) shouldBe
      ((stalled.start.id, ours.id, RunKind.Regular, key))
    (found.abandonedInTurn, found.leaseRanOut, found.planned) shouldBe ((Some(7L), false, None))
    found.state shouldBe "is in turn, though another run ended it"
    found.wayOn shouldBe
      s"Another run took its lease, of $key, and ended it, and announced no epoch of its own: " +
      "the epoch that it announced, 7, is in force still, and a process of it that goes on " +
      "commits what it wrote. It is put out of turn by a run of its sequence " +
      s"(run --source ${ours.id}), which announces a later epoch. Where ${ours.id} is " +
      "disabled (enabled: false), it is enabled first: a run of it does nothing while it is"
    // A run that ended by itself writes no more, whatever epoch is in force: the one that took
    // the lease over, which ended as failed, and any that ended well.
    old(Seq(ours), inTurn = Seq(turnOf(relief))) shouldBe None
    // Of another layer, of another source, or one that the store does not have in turn: none.
    old(Seq(ours), layer = Layer.Silver, inTurn = Seq(turnOf(stalled))) shouldBe None
    old(Seq(theirs), inTurn = Seq(turnOf(stalled))) shouldBe None
    val unknown = VacuumGuard.InTurn(java.util.UUID.randomUUID(), key.value, 1L)
    old(Seq(ours), inTurn = Seq(unknown)) shouldBe None

    // With a batch planned for the table, which is said, with how it is given up; and for that
    // batch alone where the table is not given to its source now.
    val table = targetOf(ours.id)
    val next = regular(ours)
    val batch = next.plan(Json.obj("from" -> Json.fromInt(0)), table).id
    next.close()
    runsOut(key)
    regular(ours).finish(RunEnd.Failed(FailureClass.Transient, "the store was down")) shouldBe true
    val planned = old(Seq(ours), inTurn = Seq(turnOf(next, epoch = 9L))).value
    (planned.run, planned.planned, planned.byItsBatchAlone) shouldBe
      ((next.start.id, Some(batch.seq), false))
    planned.wayOn should endWith(
      s"It is put out of turn by a run of its sequence (run --source ${ours.id}), which " +
        s"announces a later epoch and finishes its batch ${batch.seq}, or by giving that " +
        s"batch up (abandon-batch --source ${ours.id} --batch ${batch.seq} " +
        s"--reason <text>), which announces one as well. Where ${ours.id} is disabled " +
        "(enabled: false), it is enabled first: a run of it does nothing while it is"
    )
    val byItsBatch =
      old(Seq(theirs), table = Some(table), inTurn = Seq(turnOf(next, epoch = 9L))).value
    (byItsBatch.run, byItsBatch.byItsBatchAlone) shouldBe ((next.start.id, true))
    // The first that started is said, of the two that are in turn; and one in flight that
    // started before either would be.
    old(Seq(ours), inTurn = Seq(turnOf(next), turnOf(stalled))).value.run shouldBe
      stalled.start.id

    // A compaction that announced the epoch of a writer, and was ended: the lease of its table
    // is the vacuum's by now, and it commits nothing.
    val compaction = ofATable(ours, RunKind.Compact)
    compaction.close()
    runsOut(compaction.start.leaseKey)
    ofATable(ours, RunKind.Vacuum).finish(RunEnd.Succeeded()) shouldBe true
    old(Seq(ours), inTurn = Seq(turnOf(compaction))) shouldBe None
  }

  test(
    "a run of a source that the table is not given to counts while the sequence whose lease " +
      "it holds has a batch planned for the table, whichever run planned it"
  ) {
    val (ours, theirs) = (newSource(), newSource())
    val (table, elsewhere) = (targetOf(ours.id), targetOf(theirs.id))
    val plan = Json.obj("from" -> Json.fromInt(0), "to" -> Json.fromInt(10))
    val gaveUp = RunEnd.Failed(FailureClass.Transient, "its files changed")
    def ofTheTable(at: TableLocation = table) = old(Seq(ours), table = Some(at))

    // In flight with no batch: it has written no file, there or anywhere.
    val first = regular(theirs)
    ofTheTable() shouldBe None
    // Its batch is planned for the table: the configuration that it runs with gives it to it,
    // whatever that of the vacuum says.
    val planned = first.plan(plan, table).id
    val found = ofTheTable().value
    (found.run, found.source, found.lease) shouldBe
      ((first.start.id, theirs.id, LeaseKey.of(theirs.id, Layer.Bronze)))
    (found.planned, found.byItsBatchAlone) shouldBe ((Some(planned.seq), true))
    // For that table and no other; and a table that no batch is planned for, a quarantine, is
    // written by the runs of its sources alone.
    ofTheTable(elsewhere) shouldBe None
    old(Seq(ours)) shouldBe None
    // Its batch is said of a run that counts by its source, too.
    val byItsSource = old(Seq(ours, theirs), table = Some(table)).value
    (byItsSource.run, byItsSource.planned, byItsSource.byItsBatchAlone) shouldBe
      ((first.start.id, Some(planned.seq), false))
    old(Seq(theirs)).value.planned shouldBe Some(planned.seq)

    // It dies, and its lease runs out: it counts still. The run that takes the lease over
    // finds the batch planned, and is the one that writes the table from then on.
    first.close()
    runsOut(LeaseKey.of(theirs.id, Layer.Bronze))
    val dead = ofTheTable().value
    (dead.run, dead.leaseRanOut, dead.planned) shouldBe
      ((first.start.id, true, Some(planned.seq)))
    val next = regular(theirs)
    val taken = ofTheTable().value
    (taken.run, taken.leaseRanOut, taken.planned, taken.byItsBatchAlone) shouldBe
      ((next.start.id, false, Some(planned.seq), true))

    // The batch is given up, and its run ends with it. A run of the source after that has no
    // batch planned for the table: the one that was given up is none.
    next.abandon(planned, "its files changed", None, gaveUp) shouldBe true
    ofTheTable() shouldBe None
    val last = regular(theirs)
    ofTheTable() shouldBe None
    old(Seq(theirs), table = Some(table)).value.planned shouldBe None
    last.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a run in flight says how it is ended if it has died, by the sequence that it holds") {
    val (ours, theirs) = (newSource(), newSource())
    val bronze = regular(ours)
    val silver = regular(ours, Layer.Silver)
    val history = backfill(theirs)
    val batch = bronze.plan(Json.obj("from" -> Json.fromInt(0)), targetOf(ours.id)).id.seq

    val ofBronze = old(Seq(ours)).value
    ofBronze.writes shouldBe "writes the table"
    ofBronze.wayOn shouldBe
      s"It holds the lease of ${ours.id}/bronze. If it has died, its lease runs out, and it " +
      s"is ended then by a run of its sequence (run --source ${ours.id}), which takes the " +
      s"lease over, ends it and finishes its batch $batch, or by giving that batch up " +
      s"(abandon-batch --source ${ours.id} --batch $batch --reason <text>). Where ${ours.id} " +
      "is disabled (enabled: false), it is enabled first: a run of it does nothing while it is"
    ofBronze.copy(leaseRanOut = true, planned = None).wayOn shouldBe
      s"Its lease, of ${ours.id}/bronze, ran out, and no run has taken it over: it may have " +
      s"died. It is ended by a run of its sequence (run --source ${ours.id}), which takes " +
      s"the lease over and ends it. Where ${ours.id} is disabled (enabled: false), it is " +
      "enabled first: a run of it does nothing while it is"
    ofBronze.copy(byItsBatchAlone = true).writes shouldBe
      s"writes the table, which its batch $batch was planned for, though the configuration " +
      s"does not give the table to ${ours.id} now"

    // Each by the command of its sequence, and its batch by the option that names it.
    val ofSilver = old(Seq(ours), Layer.Silver).value
    ofSilver.wayOn should include(s"(run --source ${ours.id} --layer silver), which")
    ofSilver.copy(planned = Some(BatchSeq.First)).wayOn should include(
      s"(abandon-batch --source ${ours.id} --batch 1 --reason <text> --layer silver)"
    )
    ofSilver.wayOn should endWith(
      s"Where ${ours.id} is disabled (enabled: false), it is enabled first: a run of it does " +
        "nothing while it is"
    )
    // A backfill is asked for by an operator, and goes on for a source that is disabled.
    val ofTheBackfill = old(Seq(theirs)).value
    ofTheBackfill.wayOn should not include "disabled"
    ofTheBackfill.wayOn should include(
      s"(backfill --source ${theirs.id} --backfill $History, with the range that it was " +
        "created with), which"
    )
    ofTheBackfill.copy(planned = Some(BatchSeq.First)).wayOn should include(
      s"(abandon-batch --source ${theirs.id} --batch 1 --reason <text> --backfill $History)"
    )
    Seq(silver, history).foreach(_.finish(RunEnd.Succeeded()) shouldBe true)
    bronze.close()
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

  test("an erasure of a source is no run that reads a version of its tables") {
    val ours = newSource()
    // It holds the lease of the sequence of its source into Bronze, as a run that writes does,
    // and reads the table as it is: the file that it takes away is no file that it needs.
    val erasure = opened(
      starting(ours).copy(
        kind = RunKind.Erase,
        request = OperatorRequest.of("dpo", "a request").toOption,
        erases = Some(Erasure(keys = 1, keepsRejectedMillis = 1000L))
      ),
      ours
    )

    old(Seq(ours)) shouldBe None
    old(Seq(ours), Layer.Silver) shouldBe None
    erasure.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a table is written by one source at the least") {
    intercept[IllegalArgumentException] {
      database.run(VacuumGuard.look(_, Nil, Layer.Bronze, None, 1.hour, 1.second, Nil))
    }
  }
}
