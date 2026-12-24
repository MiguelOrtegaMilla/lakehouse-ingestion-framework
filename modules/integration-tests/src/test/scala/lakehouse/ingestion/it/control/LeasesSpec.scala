package lakehouse.ingestion.it.control

import scala.concurrent.duration._
import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.{RelativePath, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{
  ControlDatabase,
  LeasedRun,
  LeaseLostException,
  Leases,
  Runs,
  WriterLeases
}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import lakehouse.ingestion.logstore.Concurrently
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The leases of sources on a real PostgreSQL (ADR-0006): one run at a time on a source, however
 * many ask and whenever; a run that died is taken over when its lease expires, by the clock of
 * the database; and a run whose lease was taken changes nothing, and is told so.
 *
 * Every instance is a pool of its own to the database, as the role of the engine. Where a test
 * waits for a lease to expire, it waits for real: the leases here last two seconds.
 */
final class LeasesSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {

  /** Renewed every 667 ms, and taken as good by its run for 1.67 s. */
  private val Short = LeaseTiming(2.seconds)

  /** A lease as a deployment has it: nothing here waits for it to expire. */
  private val Long = LeaseTiming(2.minutes)

  private def newSource(): Source = source(newSourceId().value)

  private def open(
      of: Source,
      layer: Layer = Layer.Bronze,
      timing: LeaseTiming = Long,
      on: ControlDatabase = database
  ): Either[LeasedRun.Skipped, LeasedRun] =
    LeasedRun.open(on, starting(of, layer), versionOf(of), timing, TakenAtItsWord)

  private def lease(of: Source, layer: Layer = Layer.Bronze): Leases.Lease =
    database.run(Leases.find(_, LeaseKey.of(of.id, layer))).value

  private def run(id: RunId): RunRecord = database.run(Runs.find(_, id)).value

  test("a run takes the lease of its source, and is running under its first epoch") {
    val orders = newSource()
    val before = databaseNow()

    val leased = open(orders).value

    leased.epoch shouldBe epoch(1)
    leased.tookOver shouldBe None
    leased.lost shouldBe None
    leased.verify()
    val record = run(leased.start.id)
    record.status shouldBe RunStatus.Running
    record.epoch shouldBe Some(epoch(1))

    val held = lease(orders)
    held.epoch shouldBe 1L
    val holder = held.holder.value
    holder.run shouldBe leased.start.id
    holder.instance shouldBe leased.start.instance
    // For its time to live, counted by the database from when it was taken.
    holder.acquiredAt should (be >= before and be <= databaseNow())
    holder.expiresAt shouldBe holder.acquiredAt.plusSeconds(120)

    leased.finish(RunEnd.Succeeded(RunCounts(rowsWritten = Some(7)))) shouldBe true
    run(leased.start.id).status shouldBe RunStatus.Succeeded
    run(leased.start.id).counts.rowsWritten shouldBe Some(7L)
    // Given up, for the next run to take at once; the epoch stays, to be counted from.
    lease(orders) shouldBe Leases.Lease(LeaseKey.of(orders.id, Layer.Bronze), 1L, None)
  }

  test("a run that finds the lease taken is skipped: recorded, and nothing else is changed") {
    val orders = newSource()
    val first = open(orders).value
    val held = lease(orders)

    val skipped = open(orders).left.value

    skipped.holder shouldBe first.start.id
    skipped.instance shouldBe first.start.instance
    skipped.until shouldBe held.holder.value.expiresAt
    val record = run(skipped.start.id)
    record.status shouldBe RunStatus.SkippedLocked
    record.epoch shouldBe None
    record.finishedAt should not be empty
    // And it says which run it found the lease taken by.
    record.skippedFor shouldBe Some(first.start.id)
    // The lease is as it was, to the moment at which it expires.
    lease(orders) shouldBe held
    run(first.start.id).status shouldBe RunStatus.Running

    first.finish(RunEnd.Succeeded()) shouldBe true
    // And the next run has the next epoch.
    val next = open(orders).value
    next.epoch shouldBe epoch(2)
    next.tookOver shouldBe None
    next.finish(RunEnd.Failed(FailureClass.Transient, "the source did not answer")) shouldBe true
    lease(orders).holder shouldBe None
  }

  test(
    "of the instances that ask for a source at the same moment, one runs and the others are skipped"
  ) {
    // RNF-03. Twelve instances, each with connections of its own, three rounds on one source.
    val orders = newSource()
    val instances = Seq.fill(12)(anotherInstance())
    try
      (1 to 3).foreach { round =>
        val answers = Concurrently.atOnce(instances)(instance => open(orders, on = instance))

        val running = answers.collect { case Right(leased) => leased }
        val skipped = answers.collect { case Left(skip) => skip }
        withClue(s"round $round: ") {
          running should have size 1
          skipped should have size 11
          val winner = running.head
          winner.epoch shouldBe epoch(round.toLong)
          // Every one that was skipped was skipped by the one that runs.
          skipped.map(_.holder).distinct shouldBe Seq(winner.start.id)
          lease(orders).holder.value.run shouldBe winner.start.id
          lease(orders).epoch shouldBe round.toLong

          // The audit trail has them all, and tells them apart.
          run(winner.start.id).status shouldBe RunStatus.Running
          skipped.map(skip => run(skip.start.id).status).distinct shouldBe Seq(
            RunStatus.SkippedLocked
          )
          (skipped.map(_.start.id) :+ winner.start.id).distinct should have size 12

          winner.finish(RunEnd.Succeeded()) shouldBe true
        }
      }
    finally instances.foreach(_.close())

    asSuperuser { c =>
      query(
        c,
        "SELECT status, count(*) FROM control.ingestion_run WHERE source_id = ? GROUP BY status ORDER BY status",
        orders.id.value
      ) shouldBe Seq(Seq("SKIPPED_LOCKED", "33"), Seq("SUCCEEDED", "3"))
    }
  }

  test("runs of other sources, and of the other layer of a source, do not wait for each other") {
    val sources = Seq.fill(8)(newSource())
    val instances = Seq.fill(8)(anotherInstance())
    try {
      val together = Concurrently.atOnce(sources.zip(instances)) { case (one, instance) =>
        open(one, on = instance)
      }
      together.foreach(_.isRight shouldBe true)
      together.map(_.value.epoch).distinct shouldBe Seq(epoch(1))

      // Bronze and Silver of one source are two leases: the two are ingested apart.
      val silver = open(sources.head, Layer.Silver).value
      silver.epoch shouldBe epoch(1)
      lease(sources.head, Layer.Silver).holder.value.run shouldBe silver.start.id
      lease(sources.head, Layer.Bronze).holder.value.run shouldBe together.head.value.start.id

      (together.map(_.value) :+ silver).foreach(_.finish(RunEnd.Succeeded()) shouldBe true)
    } finally instances.foreach(_.close())
  }

  test(
    "a compaction takes the lease of its table, whichever source asks, and that of no sequence"
  ) {
    // ADR-0031 §1: two sources of one table of Silver, and its compaction.
    val (orders, returns) = (newSource(), newSource())
    val table = CompactedTable(
      RelativePath.parse(s"silver/${orders.id.value.replace('.', '/')}").value,
      LeaseKey.compaction(s"file:/srv/lake/silver/${orders.id.value.replace('.', '/')}").value
    )
    def compact(of: Source): Either[LeasedRun.Skipped, LeasedRun] =
      LeasedRun.open(
        database,
        starting(of, Layer.Silver).copy(kind = RunKind.Compact, compacts = Some(table)),
        versionOf(of),
        Long,
        TakenAtItsWord
      )
    def held: Leases.Lease = database.run(Leases.find(_, table.lease)).value

    val first = compact(orders).value
    first.epoch shouldBe epoch(1)
    held.key shouldBe table.lease
    held.holder.value.run shouldBe first.start.id
    val record = run(first.start.id)
    record.start.kind shouldBe RunKind.Compact
    record.start.compacts shouldBe Some(table)
    record.txnAppId.value shouldBe s"${orders.id}/silver"

    // One compaction of a table at a time: that of another of its sources is skipped, and says
    // which table it was for.
    val skipped = compact(returns).left.value
    skipped.holder shouldBe first.start.id
    run(skipped.start.id).status shouldBe RunStatus.SkippedLocked
    run(skipped.start.id).start.compacts shouldBe Some(table)
    // The runs of its sources into Silver are not kept out: the lease of a sequence is another.
    database.run(Leases.find(_, LeaseKey.of(orders.id, Layer.Silver))) shouldBe None
    val ingesting = open(orders, Layer.Silver).value
    ingesting.epoch shouldBe epoch(1)
    ingesting.finish(RunEnd.Succeeded()) shouldBe true

    // It ends with what it did, and gives the lease of the table up, for the next to take.
    val did = Compaction(whole = true, underLeases = false, commit = None)
    first.finish(RunEnd.Succeeded(compaction = Some(did))) shouldBe true
    run(first.start.id).compaction shouldBe Some(did)
    held shouldBe Leases.Lease(table.lease, 1L, None)
    val next = compact(returns).value
    next.epoch shouldBe epoch(2)
    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a lease that is renewed outlives its time to live, for as long as its run works") {
    val orders = newSource()
    val leased = open(orders, timing = Short).value
    val first = lease(orders).holder.value

    // Two and a half times its time to live.
    Thread.sleep(5000)

    leased.lost shouldBe None
    leased.verify()
    val now = lease(orders).holder.value
    now.run shouldBe leased.start.id
    now.acquiredAt shouldBe first.acquiredAt
    now.expiresAt should be > first.expiresAt.plusSeconds(3)
    now.expiresAt should be > databaseNow()
    lease(orders).epoch shouldBe 1L
    // And nobody else had it in the meantime.
    open(orders).left.value.holder shouldBe leased.start.id

    leased.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a run that died is taken over when its lease expires, and not a moment before") {
    val orders = newSource()
    val dead = open(orders, timing = Short).value
    // What is left of a process that died: nothing renews its lease, and nothing was said.
    dead.close()

    // Not yet: the lease is its own until the database says that it expired.
    open(orders, timing = Short).left.value.holder shouldBe dead.start.id
    run(dead.start.id).status shouldBe RunStatus.Running

    awaitExpiry(dead.start.leaseKey)
    val next = open(orders, timing = Short).value

    next.epoch shouldBe epoch(2)
    next.tookOver shouldBe Some(dead.start.id)
    lease(orders).holder.value.run shouldBe next.start.id
    // The run that held it ended halfway, and the audit trail says so.
    val abandoned = run(dead.start.id)
    abandoned.status shouldBe RunStatus.Abandoned
    abandoned.finishedAt should not be empty
    abandoned.epoch shouldBe Some(epoch(1))
    run(next.start.id).status shouldBe RunStatus.Running

    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  test(
    "a zombie changes nothing: it is told that its run was ended, and its lease is not its own"
  ) {
    val orders = newSource()
    val key = LeaseKey.of(orders.id, Layer.Bronze)
    // A process that was frozen: it holds a lease, renews nothing, and does not know.
    val zombie = open(orders, timing = Short).value
    zombie.close()
    awaitExpiry(key)
    val next = open(orders).value
    val held = lease(orders)

    // It wakes up, finishes its work, and reports.
    zombie.finish(RunEnd.Succeeded(RunCounts(rowsWritten = Some(99)))) shouldBe false

    val abandoned = run(zombie.start.id)
    abandoned.status shouldBe RunStatus.Abandoned
    abandoned.counts shouldBe RunCounts.Nothing
    // Its epoch is the one before: nothing it asks on condition of it is done.
    database.run(Leases.renew(_, key, zombie.start.id, zombie.epoch, Short.ttl)) shouldBe false
    database.run(Leases.release(_, key, zombie.start.id, zombie.epoch)) shouldBe false
    // Nor with its run and the epoch of the other.
    database.run(Leases.release(_, key, zombie.start.id, next.epoch)) shouldBe false
    database.run(Leases.renew(_, key, next.start.id, zombie.epoch, Short.ttl)) shouldBe false
    lease(orders) shouldBe held
    run(next.start.id).status shouldBe RunStatus.Running

    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a run that ends as failed over a row that is ended learns what the row says") {
    // Found in review (P11.10 c): a run that its end did not end took its row for one that the
    // run that took its lease had ended, without reading it, and its log then said ABANDONED of
    // a row that its own commit had ended, with its answer lost and never settled.
    import LeasedRun.Learned
    val orders = newSource()
    val leased = open(orders).value
    database.transaction(Runs.end(_, leased.start.id, RunEnd.Succeeded())) shouldBe true
    leased.finish(RunEnd.Failed(FailureClass.Transient, "it lost its lease")) shouldBe false
    run(leased.start.id).status shouldBe RunStatus.Succeeded
    leased.learned shouldBe Learned.Ended(RunStatus.Succeeded)
  }

  test("a run that ended and left its lease behind is not ended again by the one that takes it") {
    val orders = newSource()
    val first = open(orders, timing = Short).value
    // It said how it ended, and died before it gave its lease up.
    first.close()
    database.run(
      Runs.end(_, first.start.id, RunEnd.Failed(FailureClass.Permanent, "why"))
    ) shouldBe true

    awaitExpiry(first.start.leaseKey)
    val next = open(orders).value

    next.tookOver shouldBe Some(first.start.id)
    next.epoch shouldBe epoch(2)
    // What ended stays as it ended.
    run(first.start.id).status shouldBe RunStatus.Failed
    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a run learns how its row ended from the transaction that ends it, and only so") {
    import LeasedRun.Learned
    // As it asked: the row is ended so.
    val orders = newSource()
    val failed = open(orders).value
    failed.learned shouldBe Learned.NoneMade
    failed.finish(RunEnd.Failed(FailureClass.Permanent, "the table is not there")) shouldBe true
    failed.learned shouldBe Learned.Ended(RunStatus.Failed)

    // Refused, with nothing changed: a run does not end as succeeded past a planned batch.
    val planning = open(orders).value
    planning.plan(Json.obj("file" -> Json.fromString("a.csv")))
    an[IllegalStateException] should be thrownBy planning.finish(RunEnd.Succeeded())
    planning.learned shouldBe Learned.NotEnded
    run(planning.start.id).status shouldBe RunStatus.Running
    planning.finish(RunEnd.Failed(FailureClass.Internal, "a mistake")) shouldBe true
    planning.learned shouldBe Learned.Ended(RunStatus.Failed)

    // A zombie: its commit is refused for the lease, which ends nothing of its row; and what it
    // then says of its end is refused, its row ended by the run that took its lease.
    val returns = newSource()
    val zombie = open(returns, timing = Short).value
    zombie.close()
    awaitExpiry(zombie.start.leaseKey)
    val next = open(returns).value
    zombie.commit(BatchId(zombie.start.txnAppId, BatchSeq.First), None, Nil) shouldBe false
    zombie.learned shouldBe Learned.NotEnded
    zombie.finish(RunEnd.Failed(FailureClass.Transient, "it lost its lease")) shouldBe false
    zombie.learned shouldBe Learned.Ended(RunStatus.Abandoned)
    run(zombie.start.id).status shouldBe RunStatus.Abandoned
    next.finish(RunEnd.Succeeded()) shouldBe true
    next.learned shouldBe Learned.Ended(RunStatus.Succeeded)
  }

  test("a run that ends while another takes its lease over waits for it, and does not deadlock") {
    // Found by the review of P4: a takeover locks the lease and then ends the run that held it;
    // a run that ended itself first and gave the lease up after held the two the other way
    // round, and PostgreSQL ended one of them as a deadlock.
    val orders = newSource()
    val leased = open(orders).value
    val pool = java.util.concurrent.Executors.newSingleThreadExecutor()
    try
      Using.resource(anotherInstance()) { other =>
        // What a takeover does, in its order, held between its two steps.
        val finishing = other.transaction { c =>
          query(
            c,
            "SELECT 1 FROM control.source_lease WHERE lease_key = ? FOR UPDATE",
            leased.start.leaseKey.value
          ): Unit
          val ending = pool.submit[Boolean](() =>
            leased.finish(RunEnd.Failed(FailureClass.Transient, "it stopped by itself"))
          )
          // Until the run that is ending waits for a lock.
          val deadline = System.nanoTime() + 10.seconds.toNanos
          def waiting: Boolean = asSuperuser { s =>
            query(
              s,
              "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND usename = 'ingest_control'"
            ).head.head.toInt > 0
          }
          while (!waiting && System.nanoTime() < deadline) Thread.sleep(20)
          waiting shouldBe true
          Runs.abandon(c, leased.start.id) shouldBe true
          ending
        }

        // The takeover went through, and the run was told that another had ended it.
        finishing.get(20, java.util.concurrent.TimeUnit.SECONDS) shouldBe false
        run(leased.start.id).status shouldBe RunStatus.Abandoned
      }
    finally pool.shutdown()
  }

  test("a renewal holds the lease for its time to live again, counted from the renewal") {
    val orders = newSource()
    val key = LeaseKey.of(orders.id, Layer.Bronze)
    val leased = open(orders).value
    // Renewed by hand here, and not behind the test's back.
    leased.close()
    val taken = lease(orders).holder.value

    Thread.sleep(300)
    database.run(Leases.renew(_, key, leased.start.id, leased.epoch, 10.minutes)) shouldBe true

    val renewed = lease(orders).holder.value
    renewed.acquiredAt shouldBe taken.acquiredAt
    renewed.expiresAt should be >= taken.acquiredAt.plusSeconds(600)
    renewed.expiresAt should be <= databaseNow().plusSeconds(600)
    lease(orders).epoch shouldBe 1L

    leased.finish(RunEnd.Succeeded()) shouldBe true
    // What was given up is not renewed, nor given up twice.
    database.run(Leases.renew(_, key, leased.start.id, leased.epoch, 10.minutes)) shouldBe false
    database.run(Leases.release(_, key, leased.start.id, leased.epoch)) shouldBe false
    leased.finish(RunEnd.Succeeded()) shouldBe false
  }

  test(
    "a lease that nobody asked for is not there, and one that is asked for and not taken is free"
  ) {
    val key = LeaseKey.of(newSourceId(), Layer.Bronze)
    database.run(Leases.find(_, key)) shouldBe None

    // Asked for in a transaction that then gives up: the lease was made, and is nobody's.
    val asking = starting(source(newSourceId().value))
    intercept[IllegalStateException] {
      database.transaction { c =>
        Leases.acquire(c, key, asking.id, asking.instance, Long.ttl) shouldBe a[
          Leases.Acquisition.Acquired
        ]
        throw new IllegalStateException("the run was not written after all")
      }
    }
    database.run(Leases.find(_, key)) shouldBe None

    // And a lease cannot be held by a run that was never written.
    val refused = intercept[java.sql.SQLException] {
      database.transaction(c => Leases.acquire(c, key, asking.id, asking.instance, Long.ttl))
    }
    refused.getSQLState shouldBe "23503"
    database.run(Leases.find(_, key)) shouldBe None
  }

  test("a run whose lease was taken finds out at its next renewal, and stops") {
    val orders = newSource()
    val leased = open(orders, timing = Short).value
    // Its lease is taken from under it, as a run that was frozen past its lease finds it: the
    // database is told that it expired, and another run takes it.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
        leased.start.leaseKey.value
      ) shouldBe 1
    }
    val next = open(orders).value
    next.tookOver shouldBe Some(leased.start.id)

    // Within one renewal, which is a third of two seconds.
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while (leased.lost.isEmpty && System.nanoTime() < deadline) Thread.sleep(20)

    leased.lost shouldBe Some(LeaseLoss.TakenOver)
    val stopped = the[LeaseLostException] thrownBy leased.verify()
    stopped.getMessage shouldBe s"the lease of ${orders.id}/bronze is lost: another run holds it"
    leased.finish(RunEnd.Succeeded()) shouldBe false
    lease(orders).holder.value.run shouldBe next.start.id

    next.finish(RunEnd.Succeeded()) shouldBe true
    Using.resource(anotherInstance())(other =>
      open(orders, on = other).value.finish(RunEnd.Succeeded())
    )
  }

  // ---------------------------------------------------------------------------------------------
  // A run that is asked for again, the answer of its opening lost (P11.10 c)
  // ---------------------------------------------------------------------------------------------

  private def opening(start: RunStart, of: Source, timing: LeaseTiming = Long) =
    LeasedRun.open(database, start, versionOf(of), timing, TakenAtItsWord)

  test("a run that was given its lease, the answer lost, is given it when it asks again") {
    val orders = newSource()
    val start = starting(orders, Layer.Bronze)
    // The transaction is committed, and who asked never hears of it: nothing renews the lease.
    val unheard = opening(start, orders).value
    unheard.close()
    val given = lease(orders)
    Thread.sleep(300)

    // The same run, asked for again: its lease, under the epoch that it was given, and good
    // for its time to live from this asking.
    val again = opening(start, orders).value
    again.epoch shouldBe unheard.epoch
    again.tookOver shouldBe None
    val held = lease(orders)
    (held.epoch, held.holder.value.run) shouldBe ((given.epoch, start.id))
    held.holder.value.expiresAt should be > given.holder.value.expiresAt
    run(start.id).status shouldBe RunStatus.Running
    again.finish(RunEnd.Succeeded()) shouldBe true
    lease(orders).holder shouldBe None
  }

  test("a run that was skipped, the answer lost, is skipped as it was when it asks again") {
    val orders = newSource()
    val holder = open(orders).value
    val start = starting(orders, Layer.Bronze)
    val first = opening(start, orders).left.value
    val again = opening(start, orders).left.value
    (again.holder, again.instance, again.until, again.awaited) shouldBe
      ((holder.start.id, holder.start.instance, first.until, false))
    run(start.id).status shouldBe RunStatus.SkippedLocked
    // And once the lease is free: it is the run that was skipped, and takes nothing.
    holder.finish(RunEnd.Succeeded()) shouldBe true
    opening(start, orders).left.value.holder shouldBe holder.start.id
    lease(orders).holder shouldBe None
    run(start.id).status shouldBe RunStatus.SkippedLocked
  }

  test("a run whose lease was taken over before it heard that it held it has lost it") {
    val orders = newSource()
    val start = starting(orders, Layer.Bronze)
    opening(start, orders, Short).value.close()
    awaitExpiry(start.leaseKey)
    val next = open(orders).value
    next.tookOver shouldBe Some(start.id)
    run(start.id).status shouldBe RunStatus.Abandoned

    intercept[LeaseLostException](opening(start, orders, Short)).loss shouldBe LeaseLoss.TakenOver
    lease(orders).holder.value.run shouldBe next.start.id
    run(start.id).status shouldBe RunStatus.Abandoned
    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  // ---------------------------------------------------------------------------------------------
  // A lease that a compaction waits for (ADR-0033 §1)
  // ---------------------------------------------------------------------------------------------

  /** A compaction of a table of its own, asked for by `of`, which holds the lease of that table. */
  private def compacting(of: Source, timing: LeaseTiming = Long): LeasedRun = {
    val table = CompactedTable(
      RelativePath.parse(s"silver/${of.id.value.replace('.', '/')}").value,
      LeaseKey.compaction(s"file:/srv/lake/silver/${of.id.value.replace('.', '/')}").value
    )
    LeasedRun
      .open(
        database,
        starting(of, Layer.Silver).copy(kind = RunKind.Compact, compacts = Some(table)),
        versionOf(of),
        timing,
        TakenAtItsWord
      )
      .value
  }

  private def silverOf(of: Source): LeaseKey = LeaseKey.of(of.id, Layer.Silver)

  test(
    "the epoch of a lease is raised and never lowered: not while it is held, not unless it " +
      "is recorded, and with the mark of a compaction left on it"
  ) {
    val orders = newSource()
    val key = silverOf(orders)
    var recorded = Seq.empty[Long]
    def raise(to: Long, record: Long => Unit = recorded :+= _): Leases.Raising =
      database.transaction(Leases.raise(_, key, to)(record))

    // A key that no run has asked for the lease of: its row is made, at the epoch asked for.
    raise(5) shouldBe Leases.Raising.Raised(from = 0)
    lease(orders, Layer.Silver).epoch shouldBe 5L
    // At the epoch, or beyond it: as it was, and nothing to record.
    raise(5) shouldBe Leases.Raising.AlreadyThere(at = 5)
    raise(3) shouldBe Leases.Raising.AlreadyThere(at = 5)
    recorded shouldBe Seq(0L)
    // What cannot be recorded is not done.
    intercept[IllegalStateException] {
      raise(9, _ => throw new IllegalStateException("the log has no row"))
    }.getMessage shouldBe "the log has no row"
    lease(orders, Layer.Silver).epoch shouldBe 5L

    // Held: the next run took the epoch after the one that it was raised to, and keeps it.
    val holder = open(orders, Layer.Silver).value
    holder.epoch shouldBe epoch(6)
    raise(9) match {
      case Leases.Raising.Held(by) => by.run shouldBe holder.start.id
      case other => fail(s"a lease that is held was not left to its holder: $other")
    }
    lease(orders, Layer.Silver).epoch shouldBe 6L
    recorded shouldBe Seq(0L)

    // Waited for by a compaction, and free: raised, and still kept for the one that waits,
    // which takes it at the epoch after.
    val waiting = compacting(orders)
    val writers = waiting.writers(Seq(key))
    writers.ask().waiting should not be empty
    holder.finish(RunEnd.Succeeded()) shouldBe true
    raise(9) shouldBe Leases.Raising.Raised(from = 6)
    recorded shouldBe Seq(0L, 6L)
    val raised = lease(orders, Layer.Silver)
    (raised.epoch, raised.holder, raised.awaited.map(_.run)) shouldBe
      ((9L, None, Some(waiting.start.id)))
    opening(starting(orders, Layer.Silver), orders).left.value.awaited shouldBe true
    writers.ask().waiting shouldBe empty
    val taken = lease(orders, Layer.Silver)
    (taken.epoch, taken.holder.map(_.run)) shouldBe ((10L, Some(waiting.start.id)))
    waiting.finish(RunEnd.Failed(FailureClass.Transient, "it was stopped")) shouldBe true
  }

  /** Sources in the order of the keys of their leases, as a compaction asks for them. */
  private def inKeyOrder(count: Int): Seq[Source] =
    Seq.fill(count)(newSource()).sortBy(silverOf(_).value)

  /** Asks until `done` says so of what was answered: what waits here waits for the database. */
  private def askedUntil(leases: WriterLeases, within: FiniteDuration = 20.seconds)(
      done: WriterLeases.Progress => Boolean
  ): WriterLeases.Progress = {
    val deadline = System.nanoTime() + within.toNanos
    var progress = leases.ask()
    while (!done(progress) && System.nanoTime() < deadline) {
      Thread.sleep(50)
      progress = leases.ask()
    }
    done(progress) shouldBe true
    progress
  }

  test(
    "a lease that a compaction waits for is busy for every other run, and the compaction's " +
      "the moment it is free"
  ) {
    val orders = newSource()
    val key = silverOf(orders)
    // A run of the source into Silver, in the middle of its batch, and a compaction of its table.
    val ingesting = open(orders, Layer.Silver).value
    val compaction = compacting(orders)
    val writers = compaction.writers(Seq(key))

    // It marks the lease, which it cannot take, and the run that holds it is not touched.
    writers.ask() shouldBe WriterLeases.Progress(
      taken = Nil,
      held = Nil,
      waiting = Seq(WriterLeases.Waiting.ForItsHolder(key, ingesting.start.id))
    )
    val marked = lease(orders, Layer.Silver)
    marked.holder.value.run shouldBe ingesting.start.id
    val mark = marked.awaited.value
    (mark.run, mark.epoch) shouldBe ((compaction.start.id, compaction.epoch))
    mark.until should be > databaseNow().plusSeconds(60)
    ingesting.verify()
    ingesting.lost shouldBe None
    ingesting.finish(RunEnd.Succeeded()) shouldBe true

    // The next run of the chain of the source finds the lease free, and waited for: it is
    // skipped, as under a lease that is held, and says who waits.
    val skipped = open(orders, Layer.Silver).left.value
    (skipped.holder, skipped.awaited) shouldBe ((compaction.start.id, true))
    skipped.instance shouldBe compaction.start.instance
    skipped.until shouldBe mark.until
    run(skipped.start.id).status shouldBe RunStatus.SkippedLocked
    run(skipped.start.id).skippedFor shouldBe Some(compaction.start.id)
    lease(orders, Layer.Silver).epoch shouldBe 1L

    // The compaction takes it at its next asking: the mark goes with the taking.
    val progress = writers.ask()
    progress.taken shouldBe Seq(WriterLeases.Held(key, epoch(2), tookOver = None))
    (progress.held, progress.waiting) shouldBe ((progress.taken, Nil))
    val taken = lease(orders, Layer.Silver)
    (taken.epoch, taken.awaited) shouldBe ((2L, None))
    taken.holder.value.run shouldBe compaction.start.id
    // Held, and no longer waited for: a run of the source is skipped for its holder.
    val held = open(orders, Layer.Silver).left.value
    (held.holder, held.awaited) shouldBe ((compaction.start.id, false))
    // The lease of the source into Bronze was never asked for.
    open(orders, Layer.Bronze).value.finish(RunEnd.Succeeded()) shouldBe true

    // Given up right after its commit, before its run ends: the source goes on at once.
    writers.giveUp()
    lease(orders, Layer.Silver) shouldBe Leases.Lease(key, 2L, None)
    val next = open(orders, Layer.Silver).value
    next.epoch shouldBe epoch(3)
    next.tookOver shouldBe None
    next.finish(RunEnd.Succeeded()) shouldBe true
    compaction.lost shouldBe None
    compaction.finish(RunEnd.Succeeded()) shouldBe true
  }

  /** Since when a compaction keeps the lease of a source from its runs, if one does. */
  private def markedAt(of: Source): Option[String] = asSuperuser { c =>
    query(
      c,
      "SELECT marked_at::text FROM control.source_lease WHERE lease_key = ?",
      silverOf(of).value
    ).flatMap(row => Option(row.head)).headOption
  }

  test(
    "a run that finds its lease held by a compaction, or waited for by one, is told so, with " +
      "its table, and so is one that asks again with the answer lost"
  ) {
    val orders = newSource()
    val compaction = compacting(orders)
    val table = compaction.start.compacts.value.name
    compaction.writers(Seq(silverOf(orders))).ask().waiting shouldBe empty

    val start = starting(orders, Layer.Silver)
    val first = opening(start, orders).left.value
    (first.holder, first.awaited, first.compacts) shouldBe
      ((compaction.start.id, false, Some(table)))
    val again = opening(start, orders).left.value
    (again.holder, again.awaited, again.compacts) shouldBe
      ((compaction.start.id, false, Some(table)))
    run(start.id).skippedFor shouldBe Some(compaction.start.id)

    // Under a run of the source, a run is told the run, and of no table.
    compaction.finish(RunEnd.Failed(FailureClass.Transient, "it was stopped")) shouldBe true
    val holder = open(orders, Layer.Silver).value
    val other = opening(starting(orders, Layer.Silver), orders).left.value
    (other.holder, other.awaited, other.compacts) shouldBe ((holder.start.id, false, None))

    // And under the mark of a compaction that waits for the lease, once that run has ended.
    val waiting = compacting(orders)
    waiting.writers(Seq(silverOf(orders))).ask().waiting should not be empty
    holder.finish(RunEnd.Succeeded()) shouldBe true
    val next = starting(orders, Layer.Silver)
    val kept = opening(next, orders).left.value
    (kept.holder, kept.awaited, kept.compacts) shouldBe ((waiting.start.id, true, Some(table)))
    val keptAgain = opening(next, orders).left.value
    (keptAgain.holder, keptAgain.awaited, keptAgain.compacts) shouldBe
      ((waiting.start.id, true, Some(table)))
    waiting.finish(RunEnd.Failed(FailureClass.Transient, "it was stopped")) shouldBe true
  }

  test(
    "a lease says since when a compaction keeps it from the runs of its source: from its mark, " +
      "until the compaction gives it up"
  ) {
    val orders = newSource()
    val ingesting = open(orders, Layer.Silver).value
    val compaction = compacting(orders)
    val writers = compaction.writers(Seq(silverOf(orders)))
    markedAt(orders) shouldBe None

    // From the mark: the run that holds the lease goes on renewing it, and gives it up, and
    // the compaction goes on renewing its mark.
    writers.ask().waiting should not be empty
    val since = markedAt(orders)
    since should not be empty
    ingesting.verify()
    database.run(
      Leases.renewMark(_, silverOf(orders), compaction.start.id, compaction.epoch, Long.ttl)
    ) shouldBe true
    markedAt(orders) shouldBe since
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
    lease(orders, Layer.Silver).holder shouldBe None
    markedAt(orders) shouldBe since

    // The mark goes with the taking, and since when does not.
    writers.ask().waiting shouldBe empty
    lease(orders, Layer.Silver).awaited shouldBe None
    markedAt(orders) shouldBe since
    open(orders, Layer.Silver).isLeft shouldBe true
    markedAt(orders) shouldBe since

    // Given up, it is kept from nobody.
    writers.giveUp()
    markedAt(orders) shouldBe None
    open(orders, Layer.Silver).value.finish(RunEnd.Succeeded()) shouldBe true
    markedAt(orders) shouldBe None
    compaction.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a lease that a compaction no longer keeps says nothing of since when it did") {
    val orders = newSource()
    val key = silverOf(orders)
    val (first, second) = (compacting(orders), compacting(newSource()))
    def marks(by: LeasedRun): Unit =
      database.transaction(Leases.mark(_, key, by.start.id, by.epoch, Long.ttl)) shouldBe None: Unit
    // What was marked, or taken, by a compaction that has died since: it ran out.
    def runOut(column: String): Unit = asSuperuser { c =>
      update(
        c,
        s"UPDATE control.source_lease SET $column = now() - interval '1 second', " +
          "marked_at = now() - interval '1 hour' WHERE lease_key = ?",
        key.value
      ) shouldBe 1: Unit
    }
    def hourAgo: Boolean = asSuperuser { c =>
      query(
        c,
        "SELECT marked_at < now() - interval '30 minutes' FROM control.source_lease " +
          "WHERE lease_key = ?",
        key.value
      ) == Seq(Seq("t"))
    }

    // A mark that is taken away.
    marks(first)
    markedAt(orders) should not be empty
    database.transaction(Leases.letGoOf(_, key, first.start.id)) shouldBe ((false, true))
    markedAt(orders) shouldBe None

    // One that ran out, where another compaction then sets its own: since it did.
    marks(first)
    runOut("waiting_until")
    hourAgo shouldBe true
    marks(second)
    hourAgo shouldBe false
    markedAt(orders) should not be empty
    // Set again while it is in force, it is the one that it was.
    val since = markedAt(orders)
    marks(second)
    markedAt(orders) shouldBe since

    // One that ran out, where a run of the source then takes the lease.
    runOut("waiting_until")
    val ingesting = open(orders, Layer.Silver).value
    markedAt(orders) shouldBe None
    // And that run gives it up with another mark set meanwhile, which stays.
    marks(second)
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
    markedAt(orders) should not be empty

    // A lease that a compaction took, and that ran out as it died: a run of the source that
    // takes it over.
    database.transaction(
      Leases.acquire(_, key, second.start.id, second.start.instance, Long.ttl)
    ) shouldBe a[Leases.Acquisition.Acquired]
    runOut("expires_at")
    hourAgo shouldBe true
    val over = open(orders, Layer.Silver).value
    over.tookOver shouldBe Some(second.start.id)
    markedAt(orders) shouldBe None
    over.finish(RunEnd.Succeeded()) shouldBe true
    first.finish(RunEnd.Succeeded()) shouldBe true
    second.close()
  }

  test(
    "a compaction that marks a lease that another compaction holds keeps since when that one " +
      "marked it, and one that marks a lease that a run of the source holds does not"
  ) {
    val orders = newSource()
    val key = silverOf(orders)
    val (first, second, third) =
      (compacting(orders), compacting(newSource()), compacting(newSource()))
    def marks(by: LeasedRun): Unit =
      database.transaction(Leases.mark(_, key, by.start.id, by.epoch, Long.ttl)) shouldBe None: Unit
    def markedAnHourAgo(): Unit = asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET marked_at = now() - interval '1 hour' WHERE lease_key = ?",
        key.value
      ) shouldBe 1: Unit
    }
    def unmarks(by: LeasedRun): Unit =
      database.transaction(Leases.letGoOf(_, key, by.start.id)) shouldBe ((false, true)): Unit
    def hourAgo: Boolean = asSuperuser { c =>
      query(
        c,
        "SELECT marked_at < now() - interval '30 minutes' FROM control.source_lease " +
          "WHERE lease_key = ?",
        key.value
      ) == Seq(Seq("t"))
    }

    // The first marks the lease and takes it, as the run that waited for it: since its mark.
    marks(first)
    database.transaction(
      Leases.acquire(_, key, first.start.id, first.start.instance, Long.ttl)
    ) shouldBe a[Leases.Acquisition.Acquired]
    markedAnHourAgo()
    // It dies holding it, and the second marks it while it is in force: the source has been
    // paused since the first mark, with no gap, and that is what the lease says.
    marks(second)
    val marked = lease(orders, Layer.Silver)
    (marked.holder.value.run, marked.awaited.value.run) shouldBe
      ((first.start.id, second.start.id))
    hourAgo shouldBe true

    // The second gives its mark up, as one that was told to stop while it waited. The first
    // still holds the lease, and keeps the source out since the same moment: the lease says so
    // with no mark on it, and with the mark of a third, and once that one gives its own up.
    unmarks(second)
    lease(orders, Layer.Silver).awaited shouldBe empty
    hourAgo shouldBe true
    marks(third)
    hourAgo shouldBe true
    unmarks(third)
    hourAgo shouldBe true

    // A run of the source that holds the lease, with the mark of a compaction that ran out: it
    // keeps the moment of that mark, which paused nothing after it ran out, and a mark set
    // later is since then.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        key.value
      ) shouldBe 1: Unit
    }
    val ingesting = open(orders, Layer.Silver).value
    marks(first)
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET waiting_until = now() - interval '1 second', " +
          "marked_at = now() - interval '1 hour' WHERE lease_key = ?",
        key.value
      ) shouldBe 1: Unit
    }
    marks(second)
    hourAgo shouldBe false
    markedAt(orders) should not be empty
    lease(orders, Layer.Silver).holder.value.run shouldBe ingesting.start.id
    // And the mark that is given up under a run of the source takes its moment with it.
    unmarks(second)
    markedAt(orders) shouldBe empty
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
    first.close()
    second.close()
    third.close()
  }

  test(
    "a compaction that marks a lease that another compaction took with no mark of its own " +
      "left keeps since when that one took it"
  ) {
    val orders = newSource()
    val key = silverOf(orders)
    val (first, second) = (compacting(orders), compacting(newSource()))
    def marks(by: LeasedRun): Unit =
      database.transaction(Leases.mark(_, key, by.start.id, by.epoch, Long.ttl)) shouldBe None: Unit
    def sinceItWasTaken: Boolean = asSuperuser { c =>
      query(
        c,
        "SELECT marked_at = acquired_at AND marked_at < now() - interval '30 minutes' " +
          "FROM control.source_lease WHERE lease_key = ?",
        key.value
      ) == Seq(Seq("t"))
    }

    // The mark of the first runs out, as that of a compaction that was frozen, and a run of the
    // source takes the lease and ends: the pause of that mark is over. The first then takes the
    // lease, with no mark of its own left on it, and has kept the source out since it took it.
    marks(first)
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET waiting_until = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        key.value
      ) shouldBe 1: Unit
    }
    open(orders, Layer.Silver).value.finish(RunEnd.Succeeded()) shouldBe true
    database.transaction(
      Leases.acquire(_, key, first.start.id, first.start.instance, Long.ttl)
    ) shouldBe a[Leases.Acquisition.Acquired]
    markedAt(orders) shouldBe empty
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET acquired_at = now() - interval '1 hour' " +
          "WHERE lease_key = ?",
        key.value
      ) shouldBe 1: Unit
    }

    // It dies holding it, and the second marks it: the source has been paused since the first
    // took the lease, and the mark of the second says so, as does the lease once it is gone.
    marks(second)
    sinceItWasTaken shouldBe true
    database.transaction(Leases.letGoOf(_, key, second.start.id)) shouldBe ((false, true))
    sinceItWasTaken shouldBe true
    first.close()
    second.close()
  }

  test(
    "the marks of a compaction are set in the order of the keys, and none past a lease that " +
      "another compaction waits for"
  ) {
    val Seq(first, second, third) = inKeyOrder(3): @unchecked
    // Another compaction waits for the second, which a run of that source holds.
    val ingesting = open(second, Layer.Silver).value
    val other = compacting(second)
    val theirs = other.writers(Seq(silverOf(second)))
    theirs.ask().waiting shouldBe
      Seq(WriterLeases.Waiting.ForItsHolder(silverOf(second), ingesting.start.id))
    val kept = lease(second, Layer.Silver).awaited.value

    // The compaction of a table that the three write marks the first, takes it, since it is
    // free, and waits for the mark on the second to go before it marks the third.
    val compaction = compacting(first)
    val writers = compaction.writers(Seq(third, first, second).map(silverOf))
    writers.keys shouldBe Seq(first, second, third).map(silverOf)
    val blocked = writers.ask()
    blocked.taken.map(_.key) shouldBe Seq(silverOf(first))
    blocked.waiting shouldBe Seq(
      WriterLeases.Waiting.ForAMark(silverOf(second), kept),
      WriterLeases.Waiting.NotMarked(silverOf(third))
    )
    lease(second, Layer.Silver).awaited.value shouldBe kept
    database.run(Leases.find(_, silverOf(third))).flatMap(_.awaited) shouldBe None
    // A run of the third source is not kept out yet.
    open(third, Layer.Silver).value.finish(RunEnd.Succeeded()) shouldBe true

    // The other gives up, and takes its mark away: the second is marked, and waited for while
    // its run goes on, and the third is marked and taken at once.
    theirs.giveUp()
    val marked = writers.ask()
    marked.taken.map(_.key) shouldBe Seq(silverOf(third))
    marked.waiting shouldBe
      Seq(WriterLeases.Waiting.ForItsHolder(silverOf(second), ingesting.start.id))
    lease(second, Layer.Silver).awaited.value.run shouldBe compaction.start.id
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
    val all = writers.ask()
    (all.taken.map(_.key), all.waiting) shouldBe ((Seq(silverOf(second)), Nil))
    all.held.map(_.key).toSet shouldBe Seq(first, second, third).map(silverOf).toSet

    // Given up together, each on condition of its own epoch.
    writers.giveUp()
    Seq(first, second, third).foreach { source =>
      val free = lease(source, Layer.Silver)
      (free.holder, free.awaited) shouldBe ((None, None))
    }
    other.finish(RunEnd.Succeeded()) shouldBe true
    compaction.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("only the run that set a mark renews it and takes it away, under its epoch") {
    val orders = newSource()
    val key = silverOf(orders)
    val compaction = compacting(orders)
    val another = compacting(newSource())
    val (id, at) = (compaction.start.id, compaction.epoch)
    database.transaction(Leases.mark(_, key, id, at, Long.ttl)) shouldBe None
    val mark = lease(orders, Layer.Silver).awaited.value

    // Another compaction finds it in force, and changes nothing.
    database.transaction(
      Leases.mark(_, key, another.start.id, another.epoch, Long.ttl)
    ) shouldBe Some(mark)
    database.run(Leases.renewMark(_, key, another.start.id, another.epoch, Long.ttl)) shouldBe false
    database.transaction(Leases.letGoOf(_, key, another.start.id)) shouldBe ((false, false))
    lease(orders, Layer.Silver).awaited.value shouldBe mark

    // Its own run sets it again, renews it and takes it away.
    database.transaction(Leases.mark(_, key, id, at, Long.ttl)) shouldBe None
    database.run(Leases.renewMark(_, key, id, at, Long.ttl)) shouldBe true
    lease(orders, Layer.Silver).awaited.value.until should be >= mark.until
    database.transaction(Leases.letGoOf(_, key, id)) shouldBe ((false, true))
    lease(orders, Layer.Silver) shouldBe Leases.Lease(key, 0L, None)
    database.run(Leases.renewMark(_, key, id, at, Long.ttl)) shouldBe false
    // And a run that does not exist waits for nothing, as it holds nothing.
    val nobody = the[java.sql.SQLException] thrownBy database.transaction(
      Leases.mark(_, key, RunId.generate(), epoch(1), Long.ttl)
    )
    nobody.getSQLState shouldBe "23503"
    Seq(compaction, another).foreach(_.finish(RunEnd.Succeeded()) shouldBe true)
  }

  test(
    "the leases and the marks of a compaction are renewed with its own, and run out by " +
      "themselves once it dies"
  ) {
    val Seq(busy, free) = inKeyOrder(2): @unchecked
    val ingesting = open(busy, Layer.Silver).value
    val compaction = compacting(busy, timing = Short)
    val writers = compaction.writers(Seq(busy, free).map(silverOf))
    val asked = writers.ask()
    asked.taken.map(_.key) shouldBe Seq(silverOf(free))
    asked.waiting.map(_.key) shouldBe Seq(silverOf(busy))
    val (markAt, leaseAt) = (
      lease(busy, Layer.Silver).awaited.value.until,
      lease(free, Layer.Silver).holder.value.expiresAt
    )

    // Two and a half times the time to live of its leases: the heartbeat of its own renews
    // the mark that it waits with and the lease that it took.
    Thread.sleep(5000)
    compaction.lost shouldBe None
    writers.lost shouldBe None
    lease(busy, Layer.Silver).awaited.value.until should be > markAt.plusSeconds(3)
    lease(free, Layer.Silver).holder.value.expiresAt should be > leaseAt.plusSeconds(3)
    lease(free, Layer.Silver).holder.value.expiresAt should be > databaseNow()
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
    open(busy, Layer.Silver).left.value.awaited shouldBe true

    // It dies: nothing is renewed, and nothing is given up.
    compaction.close()
    // The mark runs out, and the lease is the source's to take again; the lease that the
    // compaction held runs out too, and the run that takes it ends the compaction as abandoned.
    val deadline = System.nanoTime() + 20.seconds.toNanos
    var next = open(busy, Layer.Silver)
    while (next.isLeft && System.nanoTime() < deadline) {
      Thread.sleep(100)
      next = open(busy, Layer.Silver)
    }
    next.value.tookOver shouldBe None
    lease(busy, Layer.Silver).awaited shouldBe None
    awaitExpiry(silverOf(free))
    val over = open(free, Layer.Silver).value
    over.tookOver shouldBe Some(compaction.start.id)
    run(compaction.start.id).status shouldBe RunStatus.Abandoned
    Seq(next.value, over).foreach(_.finish(RunEnd.Succeeded()) shouldBe true)
  }

  test(
    "a compaction that waits for a lease whose run died takes it when it expires, and ends " +
      "that run as abandoned"
  ) {
    val orders = newSource()
    val dead = open(orders, Layer.Silver, timing = Short).value
    dead.close()
    val compaction = compacting(orders)
    val writers = compaction.writers(Seq(silverOf(orders)))
    writers.ask().waiting shouldBe
      Seq(WriterLeases.Waiting.ForItsHolder(silverOf(orders), dead.start.id))
    // A run of the source that asks meanwhile does not take it over: it is the compaction's.
    awaitExpiry(silverOf(orders))
    val skipped = open(orders, Layer.Silver).left.value
    (skipped.holder, skipped.awaited) shouldBe ((compaction.start.id, true))
    run(dead.start.id).status shouldBe RunStatus.Running

    val taken = askedUntil(writers)(_.waiting.isEmpty)
    taken.held shouldBe
      Seq(WriterLeases.Held(silverOf(orders), epoch(2), tookOver = Some(dead.start.id)))
    run(dead.start.id).status shouldBe RunStatus.Abandoned

    writers.giveUp()
    compaction.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a compaction that loses the lease of a writer has lost its lease, and says which") {
    val Seq(kept, taken) = inKeyOrder(2): @unchecked
    val compaction = compacting(kept, timing = Short)
    val writers = compaction.writers(Seq(kept, taken).map(silverOf))
    writers.ask().waiting shouldBe Nil
    // One of them is taken from under it, as a compaction that was frozen past it finds it.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
        silverOf(taken).value
      ) shouldBe 1
    }
    val next = open(taken, Layer.Silver).value
    next.tookOver shouldBe Some(compaction.start.id)
    run(compaction.start.id).status shouldBe RunStatus.Abandoned

    // Within one renewal of its own lease, which renews them all.
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while (compaction.lost.isEmpty && System.nanoTime() < deadline) Thread.sleep(20)
    compaction.lost shouldBe Some(LeaseLoss.TakenOver)
    writers.lost shouldBe Some(WriterLeases.Lost(silverOf(taken), ofAMark = false))
    a[LeaseLostException] should be thrownBy compaction.verify()

    // What it still holds it gives up: the other writer, and its table, though its run is
    // ended already.
    writers.giveUp()
    lease(kept, Layer.Silver).holder shouldBe None
    lease(taken, Layer.Silver).holder.value.run shouldBe next.start.id
    compaction.finish(RunEnd.Failed(FailureClass.Transient, "it lost a lease")) shouldBe false
    database.run(Leases.find(_, compaction.start.leaseKey)).value.holder shouldBe None
    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a compaction whose lease of its table was taken over takes no lease of a writer") {
    // ADR-0006 has each transaction of a run ask first whether its lease is its own: those
    // that mark and take the leases of the writers did not (found in review, P11.10 c).
    val orders = newSource()
    // Its heartbeat stops, as that of a machine that is suspended, and its lease runs out.
    val zombie = compacting(orders, timing = Short)
    val writers = zombie.writers(Seq(silverOf(orders)))
    zombie.close()
    awaitExpiry(zombie.start.leaseKey)
    val next = compacting(orders)
    next.tookOver shouldBe Some(zombie.start.id)
    run(zombie.start.id).status shouldBe RunStatus.Abandoned

    // It wakes, and asks for the leases of its writers: it holds no lease of its table, is
    // told so, and has neither marked nor taken anything, the row of the lease among it.
    intercept[LeaseLostException](writers.ask()).loss shouldBe LeaseLoss.TakenOver
    database.run(Leases.find(_, silverOf(orders))) shouldBe None
    // The compaction that holds the lease of the table takes them as ever.
    next.writers(Seq(silverOf(orders))).ask().taken.map(_.key) shouldBe Seq(silverOf(orders))
  }

  test(
    "a compaction gives up a lease, and a mark, that it was given with the answer lost: what " +
      "the control plane has of it, and not what it knows of"
  ) {
    // Found in review (P11.10 c): a transaction that takes a lease of a writer, or sets a
    // mark, may be committed with its answer lost. The run did not know of it, and gave up
    // what it knew of: the lease stayed with a run that had ended, until it ran out.
    val Seq(taken, marked, ended) = inKeyOrder(3): @unchecked
    val compaction = compacting(taken)
    val writers = compaction.writers(Seq(taken, marked, ended).map(silverOf))
    val (run, epoch) = (compaction.start.id, compaction.epoch)
    def unheard(of: Source) = database.transaction { c =>
      Leases.acquire(c, silverOf(of), run, compaction.start.instance, Long.ttl)
    }
    val ingesting = open(marked, Layer.Silver).value
    unheard(taken) shouldBe a[Leases.Acquisition.Acquired]
    database.transaction(Leases.mark(_, silverOf(marked), run, epoch, Long.ttl)) shouldBe None
    lease(taken, Layer.Silver).holder.value.run shouldBe run
    lease(marked, Layer.Silver).awaited.value.run shouldBe run

    // As soon as it gives the attempt up.
    writers.giveUp()
    lease(taken, Layer.Silver).holder shouldBe None
    lease(marked, Layer.Silver).awaited shouldBe None
    lease(marked, Layer.Silver).holder.value.run shouldBe ingesting.start.id

    // And with its end, for what it could not give up then: the control plane away, as it
    // tried.
    unheard(ended) shouldBe a[Leases.Acquisition.Acquired]
    compaction.finish(RunEnd.Failed(FailureClass.Transient, "it could not give them up")) shouldBe
      true
    lease(ended, Layer.Silver).holder shouldBe None
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a compaction whose mark ran out is told so by its heartbeat: a mark, and no lease") {
    // P11.10 c: a renewal that loses a mark, which no test reached.
    val orders = newSource()
    val ingesting = open(orders, Layer.Silver).value
    val compaction = compacting(orders, timing = Short)
    val writers = compaction.writers(Seq(silverOf(orders)))
    writers.ask().waiting.map(_.key) shouldBe Seq(silverOf(orders))
    writers.lost shouldBe None

    // Its mark runs out, as one whose renewals did not get through in time.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET waiting_until = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        silverOf(orders).value
      ) shouldBe 1
    }
    val deadline = System.nanoTime() + 20.seconds.toNanos
    while (compaction.lost.isEmpty && System.nanoTime() < deadline) Thread.sleep(50)
    compaction.lost shouldBe Some(LeaseLoss.TakenOver)
    writers.lost shouldBe Some(WriterLeases.Lost(silverOf(orders), ofAMark = true))
    // The run in flight was never touched.
    lease(orders, Layer.Silver).holder.value.run shouldBe ingesting.start.id
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a compaction whose mark another replaced waits for that one once the lease is free") {
    // P11.10 c: the answer of a lease that is free and waited for by another, for a compaction
    // that has it among those that it marked.
    val orders = newSource()
    val ingesting = open(orders, Layer.Silver).value
    val first = compacting(orders)
    val writers = first.writers(Seq(silverOf(orders)))
    writers.ask().waiting shouldBe
      Seq(WriterLeases.Waiting.ForItsHolder(silverOf(orders), ingesting.start.id))

    // Its mark runs out, and a compaction of another table of the source sets its own.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET waiting_until = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        silverOf(orders).value
      ) shouldBe 1
    }
    val second = compacting(newSource())
    second.writers(Seq(silverOf(orders))).ask().waiting.map(_.key) shouldBe Seq(silverOf(orders))
    val mark = lease(orders, Layer.Silver).awaited.value
    mark.run shouldBe second.start.id

    // The run in flight ends: the lease is free, and the second's to take. The first is told
    // which mark it waits for, and takes nothing.
    ingesting.finish(RunEnd.Succeeded()) shouldBe true
    val asked = writers.ask()
    asked.taken shouldBe empty
    asked.waiting shouldBe Seq(WriterLeases.Waiting.ForAMark(silverOf(orders), mark))
    lease(orders, Layer.Silver).holder shouldBe None
    lease(orders, Layer.Silver).awaited.value shouldBe mark
  }

  test("a compaction asks for the leases of its writers once, and they are of sequences") {
    val orders = newSource()
    val compaction = compacting(orders)
    compaction.writers(Seq(silverOf(orders))): Unit
    an[IllegalStateException] should be thrownBy compaction.writers(Seq(silverOf(orders)))
    val another = compacting(newSource())
    an[IllegalArgumentException] should be thrownBy another.writers(Nil)
    an[IllegalArgumentException] should be thrownBy
      another.writers(Seq(compaction.start.leaseKey))
    an[IllegalArgumentException] should be thrownBy
      another.writers(Seq(silverOf(orders), silverOf(orders)))
    Seq(compaction, another).foreach(_.finish(RunEnd.Succeeded()) shouldBe true)
  }

  // ---------------------------------------------------------------------------------------------
  // A run that is started with the leases of its tables: an erasure (ADR-0035)
  // ---------------------------------------------------------------------------------------------

  private def tableOf(of: Source, layer: String): LeaseKey =
    LeaseKey.compaction(s"file:/srv/lake/$layer/${of.id.value.replace('.', '/')}").value

  private def erasing(of: Source): RunStart =
    starting(of, Layer.Bronze).copy(
      kind = RunKind.Erase,
      request = OperatorRequest.of("dpo", "a request").toOption,
      erases = Some(Erasure(keys = 1, keepsRejectedMillis = 7.days.toMillis))
    )

  private def erasure(
      start: RunStart,
      of: Source,
      tables: Seq[LeaseKey],
      timing: LeaseTiming = Long
  ): Either[LeasedRun.Skipped, LeasedRun] =
    LeasedRun.open(database, start, versionOf(of), timing, TakenAtItsWord, tables)

  private def held(key: LeaseKey): Option[Leases.Lease] = database.run(Leases.find(_, key))

  test("a run that is started with the leases of its tables holds them all, and gives them up") {
    val orders = newSource()
    val tables = Seq(tableOf(orders, "silver"), tableOf(orders, "bronze"))

    val leased = erasure(erasing(orders), orders, tables).value

    // Each under its first epoch, in the order of their keys, and its own after them.
    leased.tables.map(table => (table.key, table.epoch, table.tookOver)) shouldBe
      tables.sortBy(_.value).map(key => (key, epoch(1), None))
    (tables :+ leased.start.leaseKey).foreach { key =>
      held(key).value.holder.value.run shouldBe leased.start.id
    }
    // A compaction of one of them is skipped for it, and is told that it is an erasure.
    val compaction = LeasedRun
      .open(
        database,
        starting(orders, Layer.Silver).copy(
          kind = RunKind.Compact,
          compacts = Some(CompactedTable(RelativePath.parse("silver/t").value, tables.head))
        ),
        versionOf(orders),
        Long,
        TakenAtItsWord
      )
      .left
      .value
    (compaction.holder, compaction.erases, compaction.holderOfTheTable) shouldBe
      ((leased.start.id, true, LeasedRun.TableHolder.Erasure))

    leased.finish(RunEnd.Succeeded()) shouldBe true
    (tables :+ leased.start.leaseKey).foreach(key => held(key).value.holder shouldBe None)
    run(leased.start.id).status shouldBe RunStatus.Succeeded
  }

  test("a run that one of its tables is held from takes no lease, and says which it was") {
    val orders = newSource()
    // The second of its tables by its key is held, and the first is free.
    val tables = Seq(tableOf(orders, "bronze"), tableOf(orders, "silver"))
    val another = newSource()
    val holder = erasure(erasing(another), another, Seq(tables.last)).value
    val start = erasing(orders)

    val skipped = erasure(start, orders, tables).left.value

    (skipped.holder, skipped.lease, skipped.busy, skipped.erases) shouldBe
      ((holder.start.id, Some(tables.last), tables.last, true))
    held(tables.head) shouldBe None
    held(start.leaseKey) shouldBe None
    val record = run(start.id)
    (record.status, record.skippedFor) shouldBe ((RunStatus.SkippedLocked, Some(holder.start.id)))
    // Asked again, the answer lost: skipped as it was, for the same lease, and nothing taken.
    val again = erasure(start, orders, tables).left.value
    (again.holder, again.busy, again.until) shouldBe ((skipped.holder, tables.last, skipped.until))
    holder.finish(RunEnd.Succeeded()) shouldBe true
    erasure(start, orders, tables).left.value.holder shouldBe holder.start.id
    (tables :+ start.leaseKey).flatMap(held(_).flatMap(_.holder)) shouldBe Nil

    // And one whose own lease is held gives up those of its tables, which it took before it.
    val running = open(orders).value
    val other = erasure(erasing(orders), orders, tables).left.value
    (other.holder, other.lease, other.busy) shouldBe
      ((running.start.id, None, running.start.leaseKey))
    tables.flatMap(held(_).flatMap(_.holder)) shouldBe Nil
    running.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a run that was given the leases of its tables, the answer lost, is given them again") {
    val orders = newSource()
    val tables = Seq(tableOf(orders, "bronze"), tableOf(orders, "silver"))
    val start = erasing(orders)
    val unheard = erasure(start, orders, tables).value
    unheard.close()

    val again = erasure(start, orders, tables).value

    again.epoch shouldBe unheard.epoch
    again.tables.map(table => table.key -> table.epoch) shouldBe
      unheard.tables.map(table => table.key -> table.epoch)
    tables.foreach(key => held(key).value.epoch shouldBe 1L)
    again.finish(RunEnd.Succeeded()) shouldBe true
    (tables :+ start.leaseKey).flatMap(held(_).flatMap(_.holder)) shouldBe Nil
  }

  test("the heartbeat of a run renews the leases of its tables with its own") {
    val orders = newSource()
    val tables = Seq(tableOf(orders, "bronze"), tableOf(orders, "silver"))
    val leased = erasure(erasing(orders), orders, tables, Short).value
    val first = tables.map(held(_).value.holder.value.expiresAt)

    // For longer than a lease lives: none of them runs out.
    Thread.sleep(3000)

    tables.map(held(_).value.holder.value.expiresAt).zip(first).foreach { case (now, then) =>
      now should be > then
    }
    tables.foreach(key => held(key).value.holder.value.run shouldBe leased.start.id)
    leased.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a run whose lease of a table was taken over has lost its lease, and gives up the rest") {
    val orders = newSource()
    val tables = Seq(tableOf(orders, "bronze"), tableOf(orders, "silver"))
    val leased = erasure(erasing(orders), orders, tables, Short).value
    // One of them is taken from under it, as a run that was frozen past its lease finds it.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
        tables.head.value
      ) shouldBe 1
    }
    val next = LeasedRun
      .open(
        database,
        starting(orders, Layer.Bronze).copy(
          kind = RunKind.Compact,
          compacts = Some(CompactedTable(RelativePath.parse("bronze/t").value, tables.head))
        ),
        versionOf(orders),
        Long,
        TakenAtItsWord
      )
      .value
    next.tookOver shouldBe Some(leased.start.id)
    run(leased.start.id).status shouldBe RunStatus.Abandoned

    // Within one renewal of its own lease, which renews them all.
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while (leased.lost.isEmpty && System.nanoTime() < deadline) Thread.sleep(20)
    leased.lost shouldBe Some(LeaseLoss.TakenOver)
    a[LeaseLostException] should be thrownBy leased.verify()

    // What it still holds it gives up, though its run is ended already.
    leased.finish(RunEnd.Failed(FailureClass.Transient, "it lost a lease")) shouldBe false
    held(tables.last).value.holder shouldBe None
    held(leased.start.leaseKey).value.holder shouldBe None
    held(tables.head).value.holder.value.run shouldBe next.start.id
    next.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a run is started with the leases of other tables than its own, each once") {
    val orders = newSource()
    val table = tableOf(orders, "bronze")
    an[IllegalArgumentException] should be thrownBy
      erasure(erasing(orders), orders, Seq(table, table))
    an[IllegalArgumentException] should be thrownBy
      erasure(erasing(orders), orders, Seq(LeaseKey.of(orders.id, Layer.Silver)))
  }
}
