package lakehouse.ingestion.it.control

import java.sql.SQLException
import java.time.Instant

import scala.concurrent.duration._
import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.{PathTableLocator, RelativePath, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control._
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The write-ahead log of batches and the commit of the state, on a real PostgreSQL, with the
 * protocol of ADR-0005 §3 played out step by step: a plan is written down, its data is written
 * to a table, and the state is committed. Runs die between any two of them, and the run that
 * comes after finds what was left and finishes it, once.
 *
 * The tables are a Delta that is simulated (`SimulatedDelta`): what recovery asks of a table is
 * one number, and the simulation keeps it as Delta does. The control plane is the real one.
 *
 * A run dies here by having its heartbeat stopped and its lease expired at once in the
 * database: that a lease expires by itself, and when, is `LeasesSpec`'s to show.
 */
final class BatchesSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {

  private val timing = LeaseTiming(2.minutes)
  private lazy val locator = new PathTableLocator(profile.lake.uri)

  private def newSource(): Source = source(newSourceId().value)

  private def open(
      of: Source,
      layer: Layer = Layer.Bronze,
      on: ControlDatabase = database
  ): LeasedRun =
    LeasedRun.open(on, starting(of, layer), versionOf(of), timing, TakenAtItsWord).value

  /** The process of a run dies: nothing renews its lease, and the lease runs out. */
  private def dies(leased: LeasedRun): Unit = {
    leased.close()
    expires(leased)
  }

  /** The lease of a run runs out in the database, whatever the run believes of it. */
  private def expires(leased: LeasedRun): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
      leased.start.leaseKey.value
    ) shouldBe 1: Unit
  }

  private def bronze(of: Source): TableLocation = locator.locate(of.targets.bronze.table)
  private def quarantineOf(of: Source): RelativePath =
    RelativePath.parse(s"quarantine/${of.id.value.replace('.', '/')}").value

  // What a connector would write as its plan: a range of a watermark, and what it reads by.
  private def range(from: Int, to: Int): Json = Json.obj(
    "from" -> Json.fromInt(from),
    "to" -> Json.fromInt(to),
    "predicate" -> Json.fromString("updated_at > ? AND updated_at <= ?"),
    "lookback" -> Json.fromString("10m")
  )

  /** What reading a plan gives: the same rows however often it is read. */
  private def read(plan: Json): Seq[String] = {
    val bounds = plan.hcursor
    (bounds.get[Int]("from").value until bounds.get[Int]("to").value).map(i => s"row-$i")
  }

  /** Where the batch after this one starts from. */
  private def watermarkAfter(plan: Json): Json =
    Json.obj("updated_at" -> plan.hcursor.get[Json]("to").value)

  private def batch(id: BatchId): BatchRecord = database.run(Batches.find(_, id)).value
  private def run(id: RunId): RunRecord = database.run(Runs.find(_, id)).value
  private def state(of: Source, layer: Layer = Layer.Bronze): Option[SourceState] =
    database.run(SourceStates.find(_, of.id, layer))
  private def lease(of: Source): Leases.Lease =
    database.run(Leases.find(_, LeaseKey.of(of.id, Layer.Bronze))).value

  /** Steps 4 to 8 for a batch: reads its plan, writes its data, and commits its state. */
  private def finish(
      leased: LeasedRun,
      of: Source,
      delta: SimulatedDelta,
      planned: PlannedBatch
  ): Boolean = {
    val version = delta.write(bronze(of), planned.id, read(planned.plan))
    leased.commit(
      planned.id,
      Some(watermarkAfter(planned.plan)),
      Seq(
        BatchOutput(
          of.targets.bronze.table,
          version.orElse(delta.committedAt(bronze(of), planned.id)).value
        )
      ),
      RunCounts(rowsRead = Some(read(planned.plan).size.toLong))
    )
  }

  test(
    "the plan of a batch is written down before anything is read, as the first of its sequence"
  ) {
    val orders = newSource()
    val leased = open(orders)
    leased.planned() shouldBe None
    state(orders) shouldBe None

    val planned = leased.plan(range(0, 10))

    planned.id shouldBe BatchId(leased.start.txnAppId, BatchSeq.First)
    planned.plannedBy shouldBe leased.start.id
    val record = batch(planned.id)
    record.status shouldBe BatchStatus.Planned
    record.plan shouldBe range(0, 10)
    record.source shouldBe orders.id
    record.plannedBy shouldBe leased.start.id
    record.plannedAt shouldBe planned.plannedAt
    record.committedBy shouldBe None
    record.outputs shouldBe None
    // The run says which batch it is on, and nothing has moved yet.
    run(leased.start.id).batch shouldBe Some(BatchSeq.First)
    state(orders) shouldBe None
    // It is found again as it was written, by whoever looks.
    leased.planned() shouldBe Some(planned)

    leased.finish(RunEnd.Failed(FailureClass.Transient, "the source did not answer")) shouldBe true
  }

  test(
    "the commit of a batch moves the state, ends the batch and the run, and gives the lease up"
  ) {
    val orders = newSource()
    val delta = new SimulatedDelta
    val leased = open(orders)
    val planned = leased.plan(range(0, 10))
    val version = delta.write(bronze(orders), planned.id, read(planned.plan)).value
    val before = databaseNow()

    leased.commit(
      planned.id,
      Some(watermarkAfter(planned.plan)),
      Seq(BatchOutput(orders.targets.bronze.table, version)),
      RunCounts(rowsRead = Some(10), rowsWritten = Some(10), rowsRejected = Some(0))
    ) shouldBe true

    val moved = state(orders).value
    moved.watermark shouldBe Some(Json.obj("updated_at" -> Json.fromInt(10)))
    moved.lastCommitted shouldBe BatchSeq.First
    moved.updatedBy shouldBe leased.start.id
    moved.updatedAt should (be >= before and be <= databaseNow())

    val committed = batch(planned.id)
    committed.status shouldBe BatchStatus.Committed
    committed.committedBy shouldBe Some(leased.start.id)
    committed.outputs shouldBe Some(Vector(BatchOutput(orders.targets.bronze.table, 0L)))
    committed.plan shouldBe planned.plan

    val ended = run(leased.start.id)
    ended.status shouldBe RunStatus.Succeeded
    ended.counts shouldBe RunCounts(
      rowsRead = Some(10),
      rowsWritten = Some(10),
      rowsRejected = Some(0)
    )
    ended.batch shouldBe Some(BatchSeq.First)
    // One moment for all of it: the batch, the state and the run were committed together.
    committed.committedAt shouldBe Some(moved.updatedAt)
    ended.finishedAt shouldBe Some(moved.updatedAt)

    lease(orders).holder shouldBe None
    // What is committed is committed once.
    leased.commit(planned.id, None, Nil) shouldBe false
    state(orders).value shouldBe moved
  }

  test("a batch says where it was planned to write, to whichever run finishes it") {
    val orders = newSource()
    val dead = open(orders)
    // The table of the source, as the run that plans the batch has it from its configuration.
    val planned = dead.plan(range(0, 10), bronze(orders))
    planned.target shouldBe Some(bronze(orders).uri)
    dies(dead)

    // The run after it is told the table with the plan, whatever its own configuration says.
    val after = open(orders)
    val found = after.planned().value
    after.close()
    found shouldBe planned
    found.target shouldBe Some(bronze(orders).uri)
    batch(planned.id).target shouldBe Some(bronze(orders).uri)
    // And it is not the engine's to change, as the plan is not.
    val refused = intercept[SQLException] {
      database.run { c =>
        update(
          c,
          "UPDATE control.ingestion_batch SET target_table = 'file:///lake/elsewhere' " +
            "WHERE txn_app_id = ?",
          planned.id.app.value
        )
      }
    }
    refused.getSQLState shouldBe "42501"
  }

  test("the runs that took a batch that was given up are named, in every sequence of a source") {
    val orders = newSource()
    val other = newSource()
    val delta = new SimulatedDelta
    def leftOut(of: Source, layer: Layer = Layer.Bronze): Vector[RunId] =
      database.run(Batches.abandonedBy(_, of.id, layer))
    def givenUp(leased: LeasedRun): RunId = {
      val planned = leased.plan(range(0, 10))
      leased.abandon(planned.id, Reason, None, GivenUp) shouldBe true
      leased.start.id
    }
    def committed(leased: LeasedRun): Unit =
      finish(leased, orders, delta, leased.plan(range(0, 10))) shouldBe true: Unit
    val history = BackfillId.parse("history").value
    def openBackfill(): LeasedRun = LeasedRun
      .open(
        database,
        starting(orders).copy(
          kind = RunKind.Backfill,
          request = Some(OperatorRequest.of("ops", "the history").value),
          backfill = Some(history)
        ),
        versionOf(orders),
        timing,
        TakenAtItsWord
      )
      .value
    leftOut(orders) shouldBe empty

    // The batch 1 of the regular sequence is planned by a run that dies, and given up by the run
    // after it: both took it.
    val dead = open(orders)
    val first = dead.plan(range(0, 10))
    dies(dead)
    val next = open(orders)
    next.planned().value.id shouldBe first.id
    next.abandon(first.id, Reason, None, GivenUp) shouldBe true
    // The batch 2 is committed, and the batch 3 is given up by the run that planned it.
    committed(open(orders))
    val third = givenUp(open(orders))

    // A backfill of the source numbers its chunks from 1: its chunk 1 is committed, though the
    // batch 1 of the source was given up, and its chunk 2 is given up, though the batch 2 was
    // committed.
    val creating = openBackfill()
    creating.backfill(
      Instant.parse("2024-01-01T00:00:00Z"),
      Instant.parse("2024-02-01T00:00:00Z"),
      1.day
    ) shouldBe a[LeasedRun.Backfill.Created]
    committed(creating)
    val chunk = givenUp(openBackfill())

    // Nor is a run named whose batch is planned, whatever becomes of it, nor one of another
    // source, nor one of another layer of the source.
    val last = open(orders)
    last.plan(range(10, 20)).id.seq.value shouldBe 4L
    last.close()
    val elsewhere = givenUp(open(other))
    val silver = givenUp(open(orders, Layer.Silver))

    leftOut(orders) should contain theSameElementsAs Seq(dead.start.id, next.start.id, third, chunk)
    leftOut(other) shouldBe Vector(elsewhere)
    leftOut(orders, Layer.Silver) shouldBe Vector(silver)

    // The runs that took a batch, in the order they started: a number says a batch with its
    // sequence, and the batch 2 and the chunk 2 are two. None, for a batch that there is not.
    def tookIt(batch: BatchId): Vector[RunId] = database.run(Batches.takenBy(_, batch))
    def regular(seq: Long): BatchId = BatchId(first.id.app, BatchSeq.of(seq).value)
    val chunkTwo =
      BatchId(TxnAppId.backfill(orders.id, Layer.Bronze, history), BatchSeq.of(2).value)
    tookIt(first.id) shouldBe Vector(dead.start.id, next.start.id)
    tookIt(regular(3)) shouldBe Vector(third)
    tookIt(chunkTwo) shouldBe Vector(chunk)
    tookIt(regular(2)) should have size 1
    tookIt(regular(9)) shouldBe empty

    // The batch of each of some runs, and how it stands: not that of a run of another source,
    // nor of another layer of the source.
    def batchesOf(runs: RunId*): Map[RunId, (BatchId, BatchStatus)] =
      database.run(Batches.takenOf(_, orders.id, Layer.Bronze, runs))
    val committing = tookIt(regular(2)).head
    batchesOf(
      dead.start.id,
      next.start.id,
      committing,
      third,
      chunk,
      last.start.id,
      elsewhere,
      silver,
      RunId.generate()
    ) shouldBe Map(
      dead.start.id -> (first.id -> BatchStatus.Abandoned),
      next.start.id -> (first.id -> BatchStatus.Abandoned),
      committing -> (regular(2) -> BatchStatus.Committed),
      third -> (regular(3) -> BatchStatus.Abandoned),
      chunk -> (chunkTwo -> BatchStatus.Abandoned),
      last.start.id -> (regular(4) -> BatchStatus.Planned)
    )
    batchesOf(committing) shouldBe Map(committing -> (regular(2) -> BatchStatus.Committed))
    batchesOf() shouldBe empty
  }

  test("the next batch has the next number, and starts from where the state is") {
    val orders = newSource()
    val delta = new SimulatedDelta
    (1 to 3).foreach { number =>
      val leased = open(orders)
      leased.planned() shouldBe None
      val from =
        state(orders).flatMap(_.watermark).map(_.hcursor.get[Int]("updated_at").value).getOrElse(0)
      val planned = leased.plan(range(from, from + 10))

      planned.id.seq.value shouldBe number.toLong
      finish(leased, orders, delta, planned) shouldBe true
      state(orders).value.lastCommitted.value shouldBe number.toLong
    }

    delta.rows(bronze(orders)) shouldBe (0 until 30).map(i => s"row-$i")
    delta.lastVersion(bronze(orders), TxnAppId.of(orders.id, Layer.Bronze)) shouldBe Some(3L)
    state(orders).value.watermark shouldBe Some(Json.obj("updated_at" -> Json.fromInt(30)))
  }

  test(
    "the batch that the table of a sequence is held to is the last committed with an output " +
      "there, and what a reset of the state saw of the table is kept with it"
  ) {
    val orders = newSource()
    val app = TxnAppId.of(orders.id, Layer.Bronze)
    val table = orders.targets.bronze.table
    def lastWritten = database.run(Batches.lastWrittenTo(_, app, table)).map(_.value)
    def lastSeen = database.run(StateChanges.lastTable(_, orders.id, Layer.Bronze))
    val watermark = Some(Json.obj("updated_at" -> Json.fromInt(10)))

    /** The next batch of the source, committed with `outputs`. */
    def committed(outputs: BatchOutput*): Unit = {
      val leased = open(orders)
      val planned = leased.plan(range(0, 10))
      // One that is planned is not written, for all that the control plane knows.
      database.run(Batches.lastWrittenTo(_, app, table)).map(_.value) should not be
        Some(planned.id.seq.value)
      leased.commit(planned.id, watermark, outputs) shouldBe true: Unit
    }
    lastWritten shouldBe None
    lastSeen shouldBe None

    // With rows in its table, at a version that is not known: it is there.
    committed(BatchOutput(quarantineOf(orders), 0L), BatchOutput(table, None))
    lastWritten shouldBe Some(1L)
    // With no row, and no table to leave its number in (ADR-0037 §4).
    committed()
    lastWritten shouldBe Some(1L)
    // With records set apart alone.
    committed(BatchOutput(quarantineOf(orders), 1L))
    lastWritten shouldBe Some(1L)
    // Given up: it wrote nothing to its table.
    val leased = open(orders)
    val givenUp = leased.plan(range(0, 10))
    leased.abandon(
      givenUp.id,
      "its files changed",
      None,
      RunEnd.Failed(FailureClass.Transient, "its files changed")
    ) shouldBe true
    lastWritten shouldBe Some(1L)
    committed(BatchOutput(table, 7L))
    lastWritten shouldBe Some(5L)
    // Of its sequence and its table alone.
    database.run(Batches.lastWrittenTo(_, TxnAppId.of(orders.id, Layer.Silver), table)) shouldBe
      None
    database.run(Batches.lastWrittenTo(_, app, quarantineOf(orders))).map(_.value) shouldBe
      Some(3L)
    database.run(
      Batches.lastWrittenTo(_, TxnAppId.of(newSource().id, Layer.Bronze), table)
    ) shouldBe
      None

    // A reset of the state says what the table had of the sequence: the last counts.
    def reset(seen: Option[StateChanges.TableSeen]): Unit =
      open(orders).reset(state(orders).value, None, table = seen) shouldBe true: Unit
    val there = StateChanges.TableSeen(bronze(orders).uri, Some(5L))
    reset(Some(there))
    lastSeen shouldBe Some((there, BatchSeq.of(5).value))
    val notThere = StateChanges.TableSeen(bronze(orders).uri, None)
    reset(Some(notThere))
    lastSeen shouldBe Some((notThere, BatchSeq.of(5).value))
    // One that says nothing of its table holds it to nothing, as those of before this did.
    reset(None)
    lastSeen shouldBe None
    database.run(StateChanges.lastTable(_, orders.id, Layer.Silver)) shouldBe None
    an[IllegalArgumentException] shouldBe thrownBy(StateChanges.TableSeen("file:/t", Some(0L)))
  }

  test(
    "a run that died after it planned leaves a plan that the next run finds unchanged, and replays"
  ) {
    val orders = newSource()
    val delta = new SimulatedDelta
    // A plan with every kind of thing in it: it is the connector's, and comes back as it went.
    val plan = range(0, 10).deepMerge(
      Json.obj(
        "files" -> Json
          .arr(Json.fromString("landing/a b.csv"), Json.fromString("landing/ñ-😀.csv")),
        "ratio" -> Json.fromBigDecimal(BigDecimal("0.010")),
        "nothing" -> Json.Null,
        "nested" -> Json.obj("deep" -> Json.arr(Json.True, Json.obj()))
      )
    )
    val dead = open(orders)
    val written = dead.plan(plan)
    dies(dead)

    // Another process, with nothing of the first but the database.
    Using.resource(anotherInstance()) { other =>
      val next = open(orders, on = other)
      next.tookOver shouldBe Some(dead.start.id)

      val found = next.planned().value
      found shouldBe written
      found.plan shouldBe plan
      found.plannedBy shouldBe dead.start.id
      // The table has never heard of the batch: its plan is run again, as it is.
      Recovery.of(Some(found), bronze(orders), delta) shouldBe Recovery.Replay(found)
      finish(next, orders, delta, found) shouldBe true

      delta.rows(bronze(orders)) shouldBe (0 until 10).map(i => s"row-$i")
      val committed = batch(found.id)
      committed.status shouldBe BatchStatus.Committed
      committed.plannedBy shouldBe dead.start.id
      committed.committedBy shouldBe Some(next.start.id)
      // One batch, and two runs of it: the one that died halfway and the one that finished it.
      run(dead.start.id).status shouldBe RunStatus.Abandoned
      run(dead.start.id).batch shouldBe Some(BatchSeq.First)
      run(next.start.id).status shouldBe RunStatus.Succeeded
      run(next.start.id).batch shouldBe Some(BatchSeq.First)
      state(orders).value.updatedBy shouldBe next.start.id
    }
  }

  test(
    "a run that died after it wrote is rolled forward: its data is accounted for, and not written again"
  ) {
    val orders = newSource()
    val delta = new SimulatedDelta
    val dead = open(orders)
    val planned = dead.plan(range(0, 10))
    delta.write(bronze(orders), planned.id, read(planned.plan)) shouldBe Some(0L)
    // The data is in the table, and the state does not know.
    dies(dead)
    state(orders) shouldBe None

    val next = open(orders)
    val found = next.planned().value
    val recovery = Recovery.of(Some(found), bronze(orders), delta)

    recovery shouldBe Recovery.RollForward(found)
    // Nothing is read and nothing is written: what the dead run did not get to say is said.
    next.commit(
      found.id,
      Some(watermarkAfter(found.plan)),
      Seq(
        BatchOutput(orders.targets.bronze.table, delta.committedAt(bronze(orders), found.id).value)
      )
    ) shouldBe true

    delta.rows(bronze(orders)) shouldBe (0 until 10).map(i => s"row-$i")
    state(orders).value.watermark shouldBe Some(Json.obj("updated_at" -> Json.fromInt(10)))
    batch(found.id).outputs shouldBe Some(Vector(BatchOutput(orders.targets.bronze.table, 0L)))
    batch(found.id).committedBy shouldBe Some(next.start.id)

    // And the batch after it goes on from there.
    val after = open(orders)
    after.planned() shouldBe None
    after.plan(range(10, 20)).id.seq.value shouldBe 2L
    after.finish(RunEnd.Failed(FailureClass.Transient, "enough")) shouldBe true
  }

  test("a batch of two tables that died between them is replayed, and each table has it once") {
    val orders = newSource()
    val delta = new SimulatedDelta
    val quarantine = locator.locate(quarantineOf(orders))
    val dead = open(orders)
    val planned = dead.plan(range(0, 10))
    // The quarantine first, then the data (step 5). It died in between.
    delta.write(quarantine, planned.id, Seq("rejected-3")) shouldBe Some(0L)
    dies(dead)

    val next = open(orders)
    val found = next.planned().value
    // The table that is written last has not got the batch: it is not all there.
    Recovery.of(Some(found), bronze(orders), delta) shouldBe Recovery.Replay(found)
    // Replayed whole. The table that had it skips it, and the other takes it.
    delta.write(quarantine, found.id, Seq("rejected-3")) shouldBe None
    val version = delta.write(bronze(orders), found.id, read(found.plan)).value
    next.commit(
      found.id,
      Some(watermarkAfter(found.plan)),
      Seq(
        BatchOutput(quarantineOf(orders), delta.committedAt(quarantine, found.id).value),
        BatchOutput(orders.targets.bronze.table, version)
      )
    ) shouldBe true

    delta.rows(quarantine) shouldBe Vector("rejected-3")
    delta.rows(bronze(orders)) should have size 10
    batch(found.id).outputs.value.map(_.table) shouldBe Vector(
      quarantineOf(orders),
      orders.targets.bronze.table
    )
  }

  test("a zombie advances nothing: not the state, not a plan, and its data is in the table once") {
    val orders = newSource()
    val delta = new SimulatedDelta
    // It planned, wrote, and was frozen before it committed.
    val zombie = open(orders)
    val planned = zombie.plan(range(0, 10))
    delta.write(bronze(orders), planned.id, read(planned.plan)) shouldBe Some(0L)
    dies(zombie)
    // The run that takes over finishes the batch, and goes on to the next.
    val next = open(orders)
    finish(next, orders, delta, next.planned().value) shouldBe true
    val further = open(orders)
    val second = further.plan(range(10, 20))
    val moved = state(orders).value

    // The zombie wakes up, with a state of its own to commit.
    zombie.commit(
      planned.id,
      Some(Json.obj("updated_at" -> Json.fromInt(999))),
      Seq(BatchOutput(orders.targets.bronze.table, 0L))
    ) shouldBe false
    state(orders).value shouldBe moved
    batch(planned.id).committedBy shouldBe Some(next.start.id)
    run(zombie.start.id).status shouldBe RunStatus.Abandoned

    // It cannot plan, nor take the batch that is planned as its own.
    a[LeaseLostException] should be thrownBy zombie.plan(range(500, 600))
    a[LeaseLostException] should be thrownBy zombie.planned()
    further.planned() shouldBe Some(second)
    batch(second.id).plan shouldBe range(10, 20)
    run(zombie.start.id).batch shouldBe Some(BatchSeq.First)

    // And what it writes late, of a batch that the table has, is skipped by the table.
    delta.write(bronze(orders), planned.id, read(planned.plan)) shouldBe None
    delta.rows(bronze(orders)) shouldBe (0 until 10).map(i => s"row-$i")

    finish(further, orders, delta, second) shouldBe true
    delta.rows(bronze(orders)) shouldBe (0 until 20).map(i => s"row-$i")
  }

  test("a run that is told that its lease is another's knows it from then on") {
    val orders = newSource()
    // Frozen, and not dead: its heartbeat is there, and its next renewal is 40 s away.
    val zombie = open(orders)
    expires(zombie)
    val next = open(orders)
    try {
      next.tookOver shouldBe Some(zombie.start.id)
      zombie.lost shouldBe None

      // It is told by the first thing it asks of the control plane, and not at its next renewal.
      val stopped = the[LeaseLostException] thrownBy zombie.plan(range(0, 10))

      stopped.loss shouldBe LeaseLoss.TakenOver
      zombie.lost shouldBe Some(LeaseLoss.TakenOver)
      a[LeaseLostException] should be thrownBy zombie.verify()
      database.run(Batches.planned(_, zombie.start.txnAppId)) shouldBe None
    } finally zombie.close()
    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("while a batch is planned no other is, and its plan is the one that was written first") {
    val orders = newSource()
    val leased = open(orders)
    val planned = leased.plan(range(0, 10))

    // The same run, with another plan of the same thing: a number has one plan, for ever.
    val refused = intercept[SQLException](leased.plan(range(0, 99)))

    refused.getSQLState shouldBe "23505"
    leased.planned() shouldBe Some(planned)
    batch(planned.id).plan shouldBe range(0, 10)
    database.run(Batches.find(_, BatchId(planned.id.app, planned.id.seq.next))) shouldBe None
    leased.finish(RunEnd.Failed(FailureClass.Permanent, "why")) shouldBe true

    // The run after it does not plan either: the batch is still there to be finished.
    val next = open(orders)
    next.planned() shouldBe Some(planned)
    intercept[SQLException](next.plan(range(10, 20))).getSQLState shouldBe "23505"
    next.finish(RunEnd.Failed(FailureClass.Permanent, "why")) shouldBe true
  }

  test("the commit of a batch is all of it or none: what cannot be committed changes nothing") {
    val orders = newSource()
    val delta = new SimulatedDelta
    val first = open(orders)
    finish(first, orders, delta, first.plan(range(0, 10))) shouldBe true
    val moved = state(orders).value

    // A batch that is not the planned one: the state would move, and the batch could not follow.
    val leased = open(orders)
    val planned = leased.plan(range(10, 20))
    val notPlanned = BatchId(planned.id.app, planned.id.seq.next)
    val refused = intercept[IllegalStateException] {
      leased.commit(notPlanned, Some(Json.obj("updated_at" -> Json.fromInt(999))), Nil)
    }
    refused.getMessage shouldBe s"the batch $notPlanned was not committed: it is not a planned batch"
    state(orders).value shouldBe moved
    batch(planned.id).status shouldBe BatchStatus.Planned
    run(leased.start.id).status shouldBe RunStatus.Running
    lease(orders).holder.value.run shouldBe leased.start.id
    leased.finish(RunEnd.Failed(FailureClass.Permanent, refused.getMessage)) shouldBe true

    // A run that somebody ended while it still held its lease: the batch and the state would
    // be committed by a run that is not there to have committed them.
    val ended = open(orders)
    val found = ended.planned().value
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.ingestion_run SET status = 'ABANDONED', finished_at = now() WHERE run_id = ?",
        ended.start.id.uuid
      ) shouldBe 1
    }
    val again = intercept[IllegalStateException](finish(ended, orders, delta, found))
    again.getMessage should endWith(s"the run ${ended.start.id} is not running")
    state(orders).value shouldBe moved
    batch(found.id).status shouldBe BatchStatus.Planned
    batch(found.id).committedBy shouldBe None
    lease(orders).holder.value.run shouldBe ended.start.id
  }

  test("a compaction ends as succeeded beside a batch that a run of its source has planned") {
    val orders = newSource()
    val leased = open(orders)
    val planned = leased.plan(range(0, 10))
    val name = s"bronze/${orders.id.value.replace('.', '/')}"
    val table = CompactedTable(
      RelativePath.parse(name).value,
      LeaseKey.compaction(s"file:/srv/lake/$name").value
    )
    val compacting = LeasedRun
      .open(
        database,
        starting(orders).copy(kind = RunKind.Compact, compacts = Some(table)),
        versionOf(orders),
        timing,
        TakenAtItsWord
      )
      .value

    // ADR-0031 §1: it is seen beside the runs of the sequence of its source, and holds the lease
    // of its table, not theirs. The batch is of the run that planned it, and is in its way no
    // more than that run is.
    val did = Compaction(whole = true, underLeases = false, commit = None)
    compacting.finish(RunEnd.Succeeded(compaction = Some(did))) shouldBe true
    run(compacting.start.id).status shouldBe RunStatus.Succeeded
    run(compacting.start.id).compaction shouldBe Some(did)
    batch(planned.id).status shouldBe BatchStatus.Planned
    lease(orders).holder.value.run shouldBe leased.start.id
    // And the run of the source is held to its batch as before.
    intercept[IllegalStateException](leased.finish(RunEnd.Succeeded())).getMessage should
      include(s"the batch ${planned.id} is planned and not committed")
  }

  test(
    "a run does not end as succeeded past a batch that is planned: the way past it is to commit it"
  ) {
    val orders = newSource()
    val delta = new SimulatedDelta
    val leased = open(orders)
    val planned = leased.plan(range(0, 10))

    val refused = intercept[IllegalStateException](leased.finish(RunEnd.Succeeded()))

    refused.getMessage shouldBe
      s"the run ${leased.start.id} cannot end as succeeded: the batch ${planned.id} is planned " +
      "and not committed. A run succeeds past a batch by committing it"
    run(leased.start.id).status shouldBe RunStatus.Running
    batch(planned.id).status shouldBe BatchStatus.Planned
    lease(orders).holder.value.run shouldBe leased.start.id
    // It may say that it failed, and it may commit the batch.
    finish(leased, orders, delta, planned) shouldBe true
    run(leased.start.id).status shouldBe RunStatus.Succeeded

    // With nothing planned, a run that found nothing to do ends as succeeded.
    val idle = open(orders)
    idle.planned() shouldBe None
    idle.finish(RunEnd.Succeeded()) shouldBe true
    run(idle.start.id).batch shouldBe None
  }

  // Why a batch is given up, as the engine would say it: the source no longer has its plan.
  private val Reason = "2 files of the batch changed after it was planned"
  private val Detail = Json.obj(
    "changed" -> Json.arr(
      Json.obj("item" -> Json.fromString("a b.csv"), "change" -> Json.fromString("is gone")),
      Json.obj("item" -> Json.fromString("ñ-😀.csv"), "change" -> Json.fromString("is of 12 bytes"))
    )
  )
  private val GivenUp =
    RunEnd.Failed(FailureClass.Transient, Reason, RunCounts(bytesRead = Some(0)))

  test(
    "a batch that is given up says who gave it up, when and why, and its run and its lease end with it"
  ) {
    val orders = newSource()
    val leased = open(orders)
    val planned = leased.plan(range(0, 10))
    val before = databaseNow()

    leased.abandon(planned.id, Reason, Some(Detail), GivenUp) shouldBe true

    val abandoned = batch(planned.id)
    abandoned.status shouldBe BatchStatus.Abandoned
    val said = abandoned.abandoned.value
    said.by shouldBe Some(leased.start.id)
    said.reason shouldBe Reason
    said.detail shouldBe Some(Detail)
    said.at should (be >= before and be <= databaseNow())
    // The plan that was never run is still what the log says was to be read.
    abandoned.plan shouldBe range(0, 10)
    abandoned.committedBy shouldBe None
    abandoned.outputs shouldBe None

    val ended = run(leased.start.id)
    ended.status shouldBe RunStatus.Failed
    ended.failure shouldBe Some(RunFailure(FailureClass.Transient, Reason))
    ended.counts shouldBe RunCounts(bytesRead = Some(0))
    ended.batch shouldBe Some(BatchSeq.First)
    // One moment for all of it: the batch and the run ended together.
    ended.finishedAt shouldBe Some(said.at)
    lease(orders).holder shouldBe None
    // Nothing of the batch is accounted for.
    state(orders) shouldBe None

    // What is given up is given up once, and is not committed after.
    leased.abandon(planned.id, "again", None, GivenUp) shouldBe false
    leased.commit(planned.id, None, Nil) shouldBe false
    batch(planned.id) shouldBe abandoned
  }

  test("the run after a batch that was given up plans anew, under the next number") {
    val orders = newSource()
    val delta = new SimulatedDelta
    val first = open(orders)
    finish(first, orders, delta, first.plan(range(0, 10))) shouldBe true
    val stopped = open(orders)
    val givenUp = stopped.plan(range(10, 20))
    stopped.abandon(givenUp.id, Reason, None, GivenUp) shouldBe true
    batch(givenUp.id).abandoned.value.detail shouldBe None

    // Nothing is planned: there is nothing to recover, and the state is where it was.
    val next = open(orders)
    next.tookOver shouldBe None
    next.planned() shouldBe None
    Recovery.of(next.planned(), bronze(orders), delta) shouldBe Recovery.NothingPlanned
    state(orders).value.lastCommitted shouldBe BatchSeq.First
    val again = next.plan(range(10, 25))

    // The number of the batch that was given up is passed over, and its plan is its own.
    again.id.seq.value shouldBe 3L
    batch(givenUp.id).plan shouldBe range(10, 20)
    finish(next, orders, delta, again) shouldBe true

    // The table and the state go from the first batch to the third.
    delta.rows(bronze(orders)) shouldBe (0 until 25).map(i => s"row-$i")
    delta.lastVersion(bronze(orders), again.id.app) shouldBe Some(3L)
    state(orders).value.lastCommitted.value shouldBe 3L
    batch(givenUp.id).status shouldBe BatchStatus.Abandoned
    batch(again.id).status shouldBe BatchStatus.Committed
  }

  test(
    "a batch is planned with the version of its table, and records the commits that changed it"
  ) {
    val orders = newSource()
    val table = orders.targets.bronze.table
    val changes = Vector(
      BatchTableChange(table, 2L, TableChange.ChangeData),
      BatchTableChange(table, 3L, TableChange.TypeWidening),
      BatchTableChange(table, 4L, TableChange.Statistics)
    )

    // The first batch of a source, whose table is not there yet: no version.
    val first = open(orders)
    val one = first.plan(range(0, 4), bronze(orders))
    one.plannedAtVersion shouldBe None
    batch(one.id).plannedAtVersion shouldBe None
    first.commit(
      one.id,
      Some(watermarkAfter(one.plan)),
      Seq(BatchOutput(quarantineOf(orders), None), BatchOutput(table, 5L)),
      tableChanges = changes
    ) shouldBe true
    // Read back as they were written, in their order (discovery §17, P11.4).
    batch(one.id).tableChanges shouldBe Some(changes)

    // The next, at the version that its table had, which the run that finishes it finds with
    // its plan. One that changed nothing of its table records nothing.
    val second = open(orders)
    val two = second.plan(range(4, 8), bronze(orders), tableAt = Some(5L))
    two.plannedAtVersion shouldBe Some(5L)
    second.planned().value.plannedAtVersion shouldBe Some(5L)
    batch(two.id).plannedAtVersion shouldBe Some(5L)
    second.commit(
      two.id,
      Some(watermarkAfter(two.plan)),
      Seq(BatchOutput(table, 6L))
    ) shouldBe true
    batch(two.id).tableChanges shouldBe None
    batch(two.id).plannedAtVersion shouldBe Some(5L)

    // A version that no table has is refused, and nothing is planned.
    val third = open(orders)
    an[IllegalArgumentException] should be thrownBy
      third.plan(range(8, 12), bronze(orders), tableAt = Some(-1L))
    third.planned() shouldBe None
    third.finish(RunEnd.Failed(FailureClass.Transient, "the source did not answer")) shouldBe true
  }

  test("a reconciliation plans a batch of its kind in the sequence of its source in Silver") {
    val orders = newSource()
    def reconciling(): LeasedRun = {
      val start = starting(orders, Layer.Silver).copy(kind = RunKind.Reconcile)
      LeasedRun.open(database, start, versionOf(orders), timing, TakenAtItsWord).value
    }
    val silver = locator.locate(RelativePath.parse(s"silver/${orders.id.value}").value)
    val delta = new SimulatedDelta
    val cursor = Some(Json.obj("bronze_version" -> Json.fromLong(4)))
    def committed(
        leased: LeasedRun,
        batch: PlannedBatch,
        said: Option[Instant] = None
    ): Boolean = {
      val version = delta.write(silver, batch.id, Seq(s"of ${batch.id}")).value
      leased.commit(
        batch.id,
        cursor,
        Seq(BatchOutput(orders.targets.bronze.table, version)),
        sourceClock = said
      )
    }
    val saidAt = Instant.parse("2026-12-02T12:00:00.123456Z")

    // After a batch of a run of the source into Silver: the next number of the same sequence,
    // under the same lease (ADR-0028 §8).
    val regular = open(orders, Layer.Silver)
    committed(regular, regular.plan(range(0, 4))) shouldBe true
    val first = reconciling()
    first.start.leaseKey shouldBe regular.start.leaseKey
    val reconciliation = first.plan(Json.obj("kind" -> Json.fromString("reconcile")))
    reconciliation.id shouldBe BatchId(regular.start.txnAppId, BatchSeq.First.next)
    batch(reconciliation.id).kind shouldBe RunKind.Reconcile
    database.run(Runs.find(_, first.start.id)).value.start.kind shouldBe RunKind.Reconcile
    database.run(Runs.find(_, first.start.id)).value.start.request shouldBe None

    // Its commit leaves the state of the sequence where it was, with its batch as the last,
    // and records what the source said the time was, which no other batch has.
    committed(first, reconciliation, Some(saidAt)) shouldBe true
    batch(reconciliation.id).status shouldBe BatchStatus.Committed
    batch(reconciliation.id).sourceClock shouldBe Some(saidAt)
    batch(BatchId(regular.start.txnAppId, BatchSeq.First)).sourceClock shouldBe None
    state(orders, Layer.Silver).value.watermark shouldBe cursor
    state(orders, Layer.Silver).value.lastCommitted shouldBe reconciliation.id.seq

    // One that a run left planned is found by the run of the source after it, of any kind,
    // which may give it up: the next batch of the sequence has the number after it.
    val died = reconciling()
    val left = died.plan(Json.obj("kind" -> Json.fromString("reconcile")))
    dies(died)
    val next = open(orders, Layer.Silver)
    next.planned().value.id shouldBe left.id
    next.abandon(left.id, Reason, None, GivenUp) shouldBe true
    batch(left.id).status shouldBe BatchStatus.Abandoned
    val after = open(orders, Layer.Silver)
    after.planned() shouldBe None
    after.plan(range(4, 9)).id.seq.value shouldBe 4L
    batch(BatchId(regular.start.txnAppId, BatchSeq.of(4).value)).kind shouldBe RunKind.Regular
  }

  test("a zombie gives no batch up: it is the run that took over's, to finish or to give up") {
    val orders = newSource()
    val delta = new SimulatedDelta
    val zombie = open(orders)
    val planned = zombie.plan(range(0, 10))
    dies(zombie)
    val next = open(orders)

    zombie.abandon(planned.id, Reason, Some(Detail), GivenUp) shouldBe false

    batch(planned.id).status shouldBe BatchStatus.Planned
    batch(planned.id).abandoned shouldBe None
    run(zombie.start.id).status shouldBe RunStatus.Abandoned
    run(zombie.start.id).failure shouldBe None
    lease(orders).holder.value.run shouldBe next.start.id
    // The run that took over finds the batch as it was planned, and finishes it.
    val found = next.planned().value
    found shouldBe planned
    finish(next, orders, delta, found) shouldBe true
    batch(planned.id).status shouldBe BatchStatus.Committed
  }

  test("what is given up is the planned batch, with a reason, or nothing is changed") {
    val orders = newSource()
    val delta = new SimulatedDelta
    val first = open(orders)
    val committed = first.plan(range(0, 10))
    finish(first, orders, delta, committed) shouldBe true
    val leased = open(orders)
    val planned = leased.plan(range(10, 20))
    def unchanged(): Unit = {
      batch(planned.id).status shouldBe BatchStatus.Planned
      batch(committed.id).status shouldBe BatchStatus.Committed
      batch(committed.id).abandoned shouldBe None
      run(leased.start.id).status shouldBe RunStatus.Running
      lease(orders).holder.value.run shouldBe leased.start.id: Unit
    }

    // What could not be stored is refused before the lease is let go: the run goes on.
    intercept[IllegalArgumentException] {
      leased.abandon(planned.id, " \n", None, GivenUp)
    }.getMessage should endWith("a batch is not given up without a reason")
    intercept[IllegalArgumentException] {
      leased.abandon(planned.id, Reason, Some(Json.obj(("k" * 2000) -> Json.Null)), GivenUp)
    }.getMessage should startWith(
      "the detail of why a batch is given up cannot be stored, since it could not be read back: "
    )
    unchanged()
    leased.verify()

    // A batch that is committed is not given up, nor one that was never planned.
    Seq(committed.id, BatchId(planned.id.app, planned.id.seq.next)).foreach { other =>
      val refused = intercept[IllegalStateException] {
        leased.abandon(other, Reason, Some(Detail), GivenUp)
      }
      refused.getMessage shouldBe s"the batch $other was not given up: it is not a planned batch"
      unchanged()
    }

    // A reason longer than a person reads is kept by its start.
    leased.abandon(planned.id, "why " * 1000, None, GivenUp) shouldBe true
    batch(planned.id).abandoned.value.reason shouldBe ("why " * 1000).trim.take(
      Runs.MaxMessageLength
    )
  }

  /** A character outside the first plane: two units of UTF-16, a pair of surrogates. */
  private val Pair = new String(Character.toChars(0x1f600))

  test("a reason is cut by its characters, and never inside one") {
    val orders = newSource()
    val leased = open(orders)
    val planned = leased.plan(range(0, 10))
    // Its 2000th character is outside the first plane, a pair of surrogates, as a summary of
    // a batch given up may name a file with one.
    val kept = "x" * (Runs.MaxMessageLength - 1) + Pair
    leased.abandon(planned.id, kept + " and more", None, GivenUp) shouldBe true
    batch(planned.id).abandoned.value.reason shouldBe kept
  }

  test("the state of a source only moves forward") {
    val orders = newSource()
    val delta = new SimulatedDelta
    (1 to 2).foreach { _ =>
      val leased = open(orders)
      finish(leased, orders, delta, leased.plan(range(0, 10))) shouldBe true: Unit
    }
    val moved = state(orders).value
    moved.lastCommitted.value shouldBe 2L

    // Whoever asks, and with whatever watermark: a batch that the state is past moves nothing.
    Seq(1L, 2L).foreach { seq =>
      database.run { c =>
        SourceStates.advance(
          c,
          orders.id,
          Layer.Bronze,
          None,
          BatchSeq.of(seq).value,
          moved.updatedBy
        )
      } shouldBe false
    }
    state(orders).value shouldBe moved
  }

  test("each source, and each layer of a source, has a sequence and a state of its own") {
    val delta = new SimulatedDelta
    val (orders, returns) = (newSource(), newSource())
    val runs = Seq(open(orders), open(returns), open(orders, Layer.Silver))

    val planned = runs.map(_.plan(range(0, 5)))

    planned.map(_.id.seq) shouldBe Seq.fill(3)(BatchSeq.First)
    planned.map(_.id.app.value) shouldBe
      Seq(s"${orders.id}/bronze", s"${returns.id}/bronze", s"${orders.id}/silver")
    runs.zip(planned).foreach { case (leased, batch) =>
      val table = locator.locate(
        RelativePath
          .parse(s"${leased.start.layer}/${leased.start.source.value.replace('.', '/')}")
          .value
      )
      val version = delta.write(table, batch.id, read(batch.plan)).value
      leased.commit(
        batch.id,
        None,
        Seq(BatchOutput(orders.targets.bronze.table, version))
      ) shouldBe true
    }

    state(orders, Layer.Bronze).value.lastCommitted shouldBe BatchSeq.First
    state(orders, Layer.Silver).value.lastCommitted shouldBe BatchSeq.First
    state(returns, Layer.Bronze).value.lastCommitted shouldBe BatchSeq.First
    state(returns, Layer.Silver) shouldBe None
    // A source with no watermark has none: it is loaded in full.
    state(orders).value.watermark shouldBe None
  }

  test("a plan or a watermark that could not be read back is not written down") {
    val orders = newSource()
    val leased = open(orders)
    val unreadable = Json.obj(("k" * 2000) -> Json.Null)

    val noPlan = intercept[IllegalArgumentException](leased.plan(unreadable))
    noPlan.getMessage should startWith(
      "the plan cannot be stored, since it could not be read back: "
    )
    leased.planned() shouldBe None

    val planned = leased.plan(range(0, 10))
    val noWatermark = intercept[IllegalArgumentException] {
      leased.commit(planned.id, Some(unreadable), Nil)
    }
    noWatermark.getMessage should startWith(
      "the watermark cannot be stored, since it could not be read back: "
    )
    state(orders) shouldBe None
    batch(planned.id).status shouldBe BatchStatus.Planned
    leased.finish(RunEnd.Failed(FailureClass.Permanent, noWatermark.getMessage)) shouldBe true
  }
}
