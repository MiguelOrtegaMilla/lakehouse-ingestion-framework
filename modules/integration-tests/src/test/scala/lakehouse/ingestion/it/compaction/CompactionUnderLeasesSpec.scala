package lakehouse.ingestion.it.compaction

import java.io.IOException
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

import scala.concurrent.Await
import scala.concurrent.duration._

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.{LeasedRun, Leases}
import lakehouse.ingestion.engine.delta.CommitMetadata
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.engine.{CompactionPoint, FaultPoint, RunEnded}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, HeldTasks, TakenAtItsWord}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore}
import org.apache.logging.log4j.Level
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The last attempt of a compaction of Silver, under the leases of the sources that write what it
 * compacts, for real (discovery §17, P11.8 e; ADR-0033 §1 to §3).
 *
 *  - It marks the lease of every one, at once, and takes each as it comes free: a run in flight
 *    is not touched, the next of its chain is skipped, and so a chain of runs does not keep a
 *    compaction from its lease.
 *  - It waits `compaction.lease_wait` for them, and has `compaction.lease_hold` to commit under
 *    them, or what whoever asked gave that compaction: past either, it gives up what it has, and
 *    ends as a conflict.
 *  - Its commit is held to the epoch of each lease that it holds: one that lost the lease of a
 *    source commits nothing. And a run of a source that lost its lease to a compaction commits
 *    nothing either.
 *
 * A run of a source that is in flight is one that holds its lease in the control plane, with
 * its heartbeat, as `LeasedRun` gives it to the engine; the runs that write are those of the
 * engine. The other writer at a commit is that of `CompactionSuite`. How the leases and the
 * marks behave in the control plane alone is in `LeasesSpec`.
 */
final class CompactionUnderLeasesSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with CompactionSuite {

  import CompactionUnderLeasesSpec._

  /** The lease of the runs of a source into Silver, as the control plane has it. */
  private def silverLease(of: Source): Leases.Lease =
    database.run(Leases.find(_, silverKey(of))).value

  /** A compaction of the Silver of a source that takes the leases of its writers at once. */
  private def underLeases(
      of: Source,
      others: Seq[SourceId] = Nil,
      wait: FiniteDuration = Profile.Compaction.Default.leaseWait,
      hold: Option[FiniteDuration] = None
  ): Compactions.Outcome =
    compactionsOn(attempts = 0, wait = wait)
      .compact(of, versionOf(of), Layer.Silver, others = others, leaseHold = hold)

  // ---------------------------------------------------------------------------------------------
  // The leases of its writers
  // ---------------------------------------------------------------------------------------------

  test(
    "a compaction that loses its attempts with no lease takes the lease of its source for " +
      "one more, and compacts under it"
  ) {
    val ours = twoFilesInSilver()
    toBronze(ours, "a3.csv", "id,amount\n1,11\n", laterStill)
    val before = silverLease(ours).epoch

    // At the one attempt that it has with no lease, a run of the source changes a key that
    // Silver has. At its commit under the lease, another run of the source asks for it.
    val (outcome, others) = underItsCommits(silver(ours), times = 2) { _ =>
      silverElsewhere(ours)
    }(compactionsOn(attempts = 1).compact(ours, versionOf(ours), Layer.Silver))

    val merged = ingested(others.head.get)
    val done = compacted(outcome)
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Compaction(whole = false, underLeases = true, Some(commit))
    commit.version shouldBe
      merged.outputs.find(_.table == ours.targets.silver.value.table).value.version.value + 1
    (commit.filesRemoved, commit.filesAdded) shouldBe ((2L, 1L))
    // The run of the source that asked while the compaction held its lease was skipped, as
    // under the lease of any run, and nothing was read. It is told that a compaction holds it,
    // and of which table.
    others(1).get match {
      case Outcome.Skipped(run, holder, _, awaited, compacts, _) =>
        (holder, awaited) shouldBe ((done.run, false))
        compacts shouldBe Some(ours.targets.silver.value.table)
        runOf(run).status shouldBe RunStatus.SkippedLocked
      case other => fail(s"the run of the source was not skipped: $other")
    }
    // Its run says that it compacted under the leases, and the attempt that it lost.
    val record = runOf(done.run)
    record.status shouldBe RunStatus.Succeeded
    record.compaction shouldBe done.compaction
    record.counts.writeConflicts shouldBe Some(1)
    compactionsIn(silver(ours)) shouldBe Seq(
      commit.version -> Some(
        CommitMetadata.compaction(
          done.run,
          ours.id,
          TxnAppId.of(ours.id, Layer.Silver),
          whole = false,
          underLeases = true
        )
      )
    )
    // The lease of the source was taken once by the run that merged and once by the
    // compaction, which gave it up, with its own: nothing is held, and nothing is waited for.
    silverLease(ours) shouldBe Leases.Lease(silverKey(ours), before + 2, None)
    holderOf(silver(ours)) shouldBe None
    filesOf(silver(ours), Some(ours)) shouldBe 1
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")

    // And the source goes on, under the next epoch of its lease.
    toBronze(ours, "a4.csv", "id,amount\n4,40\n", laterStill.plusSeconds(60))
    ingested(toSilver(ours))
    silverLease(ours).epoch shouldBe before + 3
    amountsOf(ours).map(_._1) shouldBe Seq("1", "2", "3", "4")
  }

  test(
    "the leases of every source of a table that is compacted whole are marked at once, and " +
      "each is taken as it comes free"
  ) {
    // Two sources of one table of Silver, partitioned by a column of their key: not by the
    // source, so its compaction is of the table whole (ADR-0031 §1).
    val theirs = orders(keys = "id, region", partitionBy = "[region]")
    val shared = Some(theirs.targets.silver.value.table.value)
    val ours = orders(keys = "id, region", partitionBy = "[region]", silverTable = shared)
    toBronze(theirs, "t1.csv", "id,region,amount\n7,north,70\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a1.csv", "id,region,amount\n1,north,10\n")
    ingested(toSilver(ours, others = Seq(theirs.id)))
    val table = silver(ours)
    filesOf(table) shouldBe 2
    val Seq(first, second) = Seq(ours, theirs).sortBy(silverKey(_).value): @unchecked
    val epochs = Seq(first, second).map(silverLease(_).epoch)

    // Each source has a run in flight, and the compaction asks for the leases of both.
    val (running, last) = (inFlight(first), inFlight(second))
    val compaction = meanwhile { session =>
      compactionsOn(session, attempts = 0)
        .compact(ours, versionOf(ours), Layer.Silver, others = Seq(theirs.id))
    }

    // Both are marked while both are held: neither is waited for before the other is asked.
    eventually("both leases are marked") {
      Seq(first, second).forall(silverLease(_).awaited.nonEmpty)
    }
    val waiting = Seq(first, second).map(silverLease(_).awaited.value.run).distinct.loneElement
    runOf(waiting).start.kind shouldBe RunKind.Compact
    silverLease(first).holder.value.run shouldBe running.start.id
    silverLease(second).holder.value.run shouldBe last.start.id
    // The runs in flight are not touched: each renews its lease, and ends as it would.
    Seq(running, last).foreach { run =>
      run.verify()
      run.lost shouldBe None
    }

    // The second in the order of the keys ends first, and its lease is taken at once, while
    // the first is still waited for: in whatever order they come free.
    last.finish(RunEnd.Succeeded()) shouldBe true
    eventually("the lease that came free is the compaction's") {
      silverLease(second).holder.map(_.run).contains(waiting)
    }
    silverLease(second).awaited shouldBe None
    silverLease(first).awaited.value.run shouldBe waiting
    compaction.isCompleted shouldBe false
    compactionsIn(table) shouldBe empty
    // A run of that source is skipped meanwhile: its lease is held, by the compaction.
    toSilver(second, others = Seq(first.id)) match {
      case Outcome.Skipped(_, holder, _, awaited, compacts, _) =>
        (holder, awaited) shouldBe ((waiting, false))
        compacts shouldBe Some(second.targets.silver.value.table)
      case other => fail(s"the run of the source was not skipped: $other")
    }

    // The other ends, and the compaction holds every lease: it compacts the table whole.
    running.finish(RunEnd.Succeeded()) shouldBe true
    val done = compacted(Await.result(compaction, 2.minutes))
    done.run shouldBe waiting
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Compaction(whole = true, underLeases = true, Some(commit))
    (commit.filesRemoved, commit.filesAdded) shouldBe ((2L, 1L))
    filesOf(table) shouldBe 1
    // Each lease was taken once by its run in flight and once by the compaction, and is free.
    Seq(first, second).zip(epochs).foreach { case (source, epoch) =>
      silverLease(source) shouldBe Leases.Lease(silverKey(source), epoch + 2, None)
    }
    holderOf(table) shouldBe None
    // Both sources go on.
    toBronze(ours, "a2.csv", "id,region,amount\n2,north,20\n", later)
    ingested(toSilver(ours, others = Seq(theirs.id)))
    toBronze(theirs, "t2.csv", "id,region,amount\n8,south,80\n", later)
    ingested(toSilver(theirs, others = Seq(ours.id)))
    silverRows(ours).map(_._1) shouldBe Seq("1", "2")
    silverRows(theirs).map(_._1) shouldBe Seq("7", "8")
  }

  test(
    "the next run of a chain finds the lease of its source waited for: a chain of runs does " +
      "not keep a compaction from it"
  ) {
    val ours = twoFilesInSilver()
    // A run of an invocation of `run` that chains them, in the middle of its batch.
    val running = inFlight(ours)
    val compaction = meanwhile { session =>
      compactionsOn(session, attempts = 0).compact(ours, versionOf(ours), Layer.Silver)
    }
    eventually("the lease is marked")(silverLease(ours).awaited.nonEmpty)
    val waiting = silverLease(ours).awaited.value.run

    // The run ends, and the next of its chain asks for the lease at once, within a millisecond
    // of its being given up, as a chain does for as long as its source has more.
    running.finish(RunEnd.Succeeded()) shouldBe true
    val next =
      LeasedRun.open(
        database,
        starting(ours, Layer.Silver),
        versionOf(ours),
        timing,
        TakenAtItsWord
      )

    // It is skipped, and the chain ends there, as at a lease that is held: the lease is the
    // compaction's to take, or its own already. Without the mark the chain would have taken it
    // again, run after run, and the compaction would have had to ask in the gap between two.
    val skipped = next.left.value
    skipped.holder shouldBe waiting
    runOf(skipped.start.id).status shouldBe RunStatus.SkippedLocked
    val done = compacted(Await.result(compaction, 2.minutes))
    done.run shouldBe waiting
    done.compaction.value.underLeases shouldBe true
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
    silverLease(ours).holder shouldBe None
    silverLease(ours).awaited shouldBe None
    // And the source goes on: its next run takes its lease, and finds nothing new.
    toSilver(ours) shouldBe a[Outcome.NothingNew]
  }

  test(
    "a compaction that does not hold every lease within compaction.lease_wait gives up what " +
      "it has, and ends as a conflict"
  ) {
    // Two sources of one table that is compacted whole: one is free, and the other has a run
    // that does not end.
    val theirs = orders(keys = "id, region", partitionBy = "[region]")
    val shared = Some(theirs.targets.silver.value.table.value)
    val ours = orders(keys = "id, region", partitionBy = "[region]", silverTable = shared)
    toBronze(theirs, "t1.csv", "id,region,amount\n7,north,70\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a1.csv", "id,region,amount\n1,north,10\n")
    ingested(toSilver(ours, others = Seq(theirs.id)))
    val table = silver(ours)
    val oursBefore = silverLease(ours).epoch
    val running = inFlight(theirs)

    val (ended, ends) = CapturedLogs.endsOf {
      underLeases(ours, others = Seq(theirs.id), wait = 2.seconds)
    }
    val failed = notCompacted(ended)
    // Its log ends with how it ended, as its row has it (P11.10 c).
    ends shouldBe Seq(
      failed.run.toString -> Map(
        RunEnded.Outcome -> "failure",
        RunEnded.Status -> "FAILED",
        RunEnded.ErrorClass -> "conflict"
      )
    )

    failed.failure shouldBe FailureClass.Conflict
    failed.message should include("did not come to hold the leases of the sources that write it")
    failed.message should include("within compaction.lease_wait, 2s")
    // The run that it waited for is named.
    failed.message should include(
      s"the lease of ${silverKey(theirs)}, which the run ${running.start.id} holds"
    )
    failed.message should include("Nothing was compacted in this attempt")
    val record = runOf(failed.run)
    record.status shouldBe RunStatus.Failed
    record.failure.value.failure shouldBe FailureClass.Conflict
    // It waited for the leases and did not hold them all: it compacted nothing under them, and
    // its row says the one and not the other (P11.10 c).
    record.compaction shouldBe Some(
      Compaction(whole = true, underLeases = false, None, waitedForLeases = true)
    )
    asSuperuser { c =>
      query(
        c,
        "SELECT under_leases::text, waited_for_leases::text FROM observability.compactions " +
          "WHERE run_id = ?",
        failed.run.uuid
      )
    } shouldBe Seq(Seq("false", "true"))
    // The lease that it had taken is given up, and its mark on the other is taken away: the
    // run in flight was never touched, and no source is kept out.
    silverLease(ours) shouldBe Leases.Lease(silverKey(ours), oursBefore + 1, None)
    val still = silverLease(theirs)
    (still.holder.value.run, still.awaited) shouldBe ((running.start.id, None))
    running.verify()
    holderOf(table) shouldBe None
    compactionsIn(table) shouldBe empty
    filesOf(table) shouldBe 2
    toBronze(ours, "a2.csv", "id,region,amount\n2,south,20\n", later)
    ingested(toSilver(ours, others = Seq(theirs.id)))

    // Asked for again once that run has ended, it holds both, and compacts.
    running.finish(RunEnd.Succeeded()) shouldBe true
    val done = compacted(underLeases(ours, others = Seq(theirs.id)))
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
  }

  test(
    "a compaction whose mark on the lease of a writer ran out says in its row which lease " +
      "it lost, and why"
  ) {
    // Found in review (P11.10 c): the row of a compaction that lost a lease said the bare
    // reason of the loss, with no lease, and, of a mark that ran out, that another run held
    // it, which none did.
    val ours = twoFilesInSilver()
    val running = inFlight(ours)
    // Leases of a few seconds: a mark that is not renewed is found so within one of them.
    val waiting = meanwhile { session =>
      compactionsOn(session, attempts = 0, leases = LeaseTiming(4.seconds))
        .compact(ours, versionOf(ours), Layer.Silver)
    }
    eventually("the compaction waits for the lease of its source, with its mark on it") {
      silverLease(ours).awaited.nonEmpty
    }
    // Its mark runs out, as that of a compaction whose renewals did not get through in time.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET waiting_until = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        silverKey(ours).value
      ) shouldBe 1
    }

    val failed = notCompacted(Await.result(waiting, 60.seconds))
    failed.failure shouldBe FailureClass.Transient
    val record = runOf(failed.run)
    record.status shouldBe RunStatus.Failed
    val said = record.failure.value
    said.failure shouldBe FailureClass.Transient
    said.message shouldBe failed.message
    said.message should include(s"lost the lease of ${silverKey(ours)}")
    said.message should include("its mark on it ran out before it was renewed")
    said.message should not include "another run holds it"
    record.compaction.value.waitedForLeases shouldBe true
    // The lease of its table is given up, and the run in flight was never touched.
    holderOf(silver(ours)) shouldBe None
    silverLease(ours).holder.value.run shouldBe running.start.id
    running.finish(RunEnd.Succeeded()) shouldBe true
  }

  test(
    "a compaction takes the lease of a run that died once it has run out, and the batch " +
      "that it left is finished by the next run"
  ) {
    val ours = twoFilesInSilver()
    toBronze(ours, "a3.csv", "id,amount\n1,11\n", laterStill)
    // The run dies with its merge committed and its batch planned, and its lease runs out.
    dies(ours, FaultPoint.AfterSilverCommit)
    val dead = holderOfSilver(ours).value
    statuses(ours).last shouldBe ((3L, "PLANNED"))

    val done = compacted(underLeases(ours))

    // The compaction took the lease over, as a run of the source would have, and the run that
    // let it run out is ended as abandoned.
    runOf(dead).status shouldBe RunStatus.Abandoned
    done.compaction.value.underLeases shouldBe true
    done.compaction.value.commit.value.filesAdded shouldBe 1L
    filesOf(silver(ours), Some(ours)) shouldBe 1
    // It finished no batch: that is of the next run of the source, which finds the rows of the
    // batch in the table, the compaction after them, and commits it with nothing read.
    statuses(ours).last shouldBe ((3L, "PLANNED"))
    toSilver(ours) shouldBe a[Outcome.RolledForward]
    statuses(ours) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"), (3L, "COMMITTED"))
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")
  }

  // ---------------------------------------------------------------------------------------------
  // Asked to stop (ADR-0033 §2)
  // ---------------------------------------------------------------------------------------------

  private def stopped(outcome: Compactions.Outcome): Compactions.Outcome.Stopped = outcome match {
    case stopped: Compactions.Outcome.Stopped => stopped
    case other => fail(s"the compaction did not stop as it was asked: $other")
  }

  test(
    "a compaction that is asked to stop while it waits for the leases of its writers gives " +
      "up what it has of them, and compacts nothing"
  ) {
    // Two sources of one table that is compacted whole: one is free, and the other has a run
    // in flight, which the compaction waits for.
    val theirs = orders(keys = "id, region", partitionBy = "[region]")
    val shared = Some(theirs.targets.silver.value.table.value)
    val ours = orders(keys = "id, region", partitionBy = "[region]", silverTable = shared)
    toBronze(theirs, "t1.csv", "id,region,amount\n7,north,70\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a1.csv", "id,region,amount\n1,north,10\n")
    ingested(toSilver(ours, others = Seq(theirs.id)))
    val table = silver(ours)
    val oursBefore = silverLease(ours).epoch
    val running = inFlight(theirs)
    val asked = new AtomicBoolean(false)
    val compaction = meanwhile { session =>
      compactionsOn(session, attempts = 0).compact(
        ours,
        versionOf(ours),
        Layer.Silver,
        others = Seq(theirs.id),
        stopAsked = () => asked.get
      )
    }
    eventually("it holds one lease, and waits for the other") {
      silverLease(ours).holder.nonEmpty && silverLease(theirs).awaited.nonEmpty
    }
    val waiting = silverLease(theirs).awaited.value.run
    silverLease(ours).holder.value.run shouldBe waiting
    compaction.isCompleted shouldBe false

    // Whoever started it asks it to stop, as a signal to its process does.
    val (awaited, ends) = CapturedLogs.endsOf {
      asked.set(true)
      Await.result(compaction, 1.minute)
    }

    val ended = stopped(awaited)
    // Its log ends as that of a run that failed for a reason that passes, as its row has it.
    ends shouldBe Seq(
      ended.run.toString -> Map(
        RunEnded.Outcome -> "failure",
        RunEnded.Status -> "FAILED",
        RunEnded.ErrorClass -> "transient"
      )
    )
    ended.run shouldBe waiting
    ended.message should include(
      s"was asked to stop while it waited for the leases of the sources that write " +
        s"${ours.targets.silver.value.table}"
    )
    ended.message should include("Nothing was compacted")
    // The lease that it had taken is given up, and its mark on the other is taken away: the
    // sources are kept out no longer, and the run in flight was never touched.
    silverLease(ours) shouldBe Leases.Lease(silverKey(ours), oursBefore + 1, None)
    val still = silverLease(theirs)
    (still.holder.value.run, still.awaited) shouldBe ((running.start.id, None))
    running.verify()
    holderOf(table) shouldBe None
    compactionsIn(table) shouldBe empty
    // Its run is one that did not do what it was asked for, for a reason that passes.
    val record = runOf(ended.run)
    record.status shouldBe RunStatus.Failed
    record.failure.value.failure shouldBe FailureClass.Transient
    record.failure.value.message shouldBe ended.message
    record.compaction shouldBe Some(
      Compaction(whole = true, underLeases = false, None, waitedForLeases = true)
    )
    running.finish(RunEnd.Succeeded()) shouldBe true
    toBronze(ours, "a2.csv", "id,region,amount\n2,south,20\n", later)
    ingested(toSilver(ours, others = Seq(theirs.id))): Unit
  }

  test("a compaction that is asked to stop before it asks for the leases marks none of them") {
    val ours = twoFilesInSilver()
    toBronze(ours, "a3.csv", "id,amount\n1,11\n", laterStill)
    val asked = new AtomicBoolean(false)

    // At the one attempt that it has with no lease, a run of the source fails it, and the
    // signal comes: it goes on to its last attempt asked to stop already.
    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      val merged = silverElsewhere(ours)
      asked.set(true)
      merged
    }(
      compactionsOn(attempts = 1)
        .compact(ours, versionOf(ours), Layer.Silver, stopAsked = () => asked.get)
    )

    ingested(others.loneElement.get)
    val ended = stopped(outcome)
    // The lease of the source was taken by its three runs, and by nobody else: no mark was
    // ever set on it.
    silverLease(ours) shouldBe Leases.Lease(silverKey(ours), 3L, None)
    val record = runOf(ended.run)
    (record.status, record.counts.writeConflicts) shouldBe ((RunStatus.Failed, Some(1)))
    compactionsIn(silver(ours)) shouldBe empty
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")
  }

  test("a compaction that is asked to stop once it holds the leases goes on to its commit") {
    val ours = twoFilesInSilver()
    val asked = new AtomicBoolean(false)
    // It holds the lease of its source, and a job of its attempt under it is running, held.
    val held = HeldTasks.hold(UnderLeases)
    val compaction =
      try {
        val running = meanwhile { session =>
          compactionsOn(session, attempts = 0)
            .compact(ours, versionOf(ours), Layer.Silver, stopAsked = () => asked.get)
        }
        held.awaitHeld(1.minute) shouldBe true
        silverLease(ours).holder should not be empty

        // The signal comes while it compacts: it is let finish, as a batch in course is, and
        // the time that it has under the leases is what bounds it.
        asked.set(true)
        running
      } finally held.letGo()

    val done = compacted(Await.result(compaction, 2.minutes))
    done.compaction.value.underLeases shouldBe true
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
    filesOf(silver(ours), Some(ours)) shouldBe 1
    silverLease(ours).holder shouldBe None
  }

  test("a compaction that is asked to stop the moment it holds the leases goes on to its commit") {
    // The edge of the one before (P11.10 c): the signal comes once it holds every lease, and
    // before anything of its attempt under them has started. It is asked no more from there.
    val ours = twoFilesInSilver()
    val asked = new AtomicBoolean(false)
    val withTheLeases = new AtomicInteger
    val atTheLeases = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { _ =>
      withTheLeases.incrementAndGet()
      asked.set(true)
    }

    val done = compacted(
      compactionsOn(attempts = 0, hooks = atTheLeases)
        .compact(ours, versionOf(ours), Layer.Silver, stopAsked = () => asked.get)
    )

    withTheLeases.get shouldBe 1
    done.compaction.value.underLeases shouldBe true
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
    filesOf(silver(ours), Some(ours)) shouldBe 1
    silverLease(ours).holder shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // The last attempt, made once, and what fails it (P11.10 c)
  // ---------------------------------------------------------------------------------------------

  test("the last attempt of a compaction is made once: a failure of it that passes ends the run") {
    // ADR-0033 §2: a second wait and a second compaction would be a second pause of its sources.
    val ours = twoFilesInSilver()
    val reached = new AtomicInteger
    val failing = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { _ =>
      reached.incrementAndGet()
      throw RunFailedException.transient("a failure under the leases, which passes")
    }

    val (ended, ends) = CapturedLogs.endsOf {
      compactionsOn(attempts = 0, hooks = failing).compact(ours, versionOf(ours), Layer.Silver)
    }

    // It is not tried again, within the budget that a run has for a failure that passes.
    val failed = notCompacted(ended)
    failed.failure shouldBe FailureClass.Transient
    reached.get shouldBe 1
    val record = runOf(failed.run)
    (record.status, record.counts.retries) shouldBe ((RunStatus.Failed, None))
    // It held the leases, and gave them up as it failed, with that of its table.
    record.compaction shouldBe Some(Compaction(whole = false, underLeases = true, None))
    silverLease(ours).holder shouldBe None
    holderOf(silver(ours)) shouldBe None
    compactionsIn(silver(ours)) shouldBe empty
    ends shouldBe Seq(
      failed.run.toString -> Map(
        RunEnded.Outcome -> "failure",
        RunEnded.Status -> "FAILED",
        RunEnded.ErrorClass -> "transient"
      )
    )
  }

  test(
    "a compaction that loses the lease of a writer while it compacts has its jobs stopped, " +
      "says which lease, and gives up that of its table"
  ) {
    val ours = twoFilesInSilver()
    val table = silver(ours)
    // A job of its attempt under the leases runs, held, for as long as the test says.
    val hold = HeldTasks.hold(UnderLeases)
    try {
      // With leases short enough for its heartbeat to find one lost within seconds.
      val running = meanwhile { session =>
        compactionsOn(session, attempts = 0, leases = LeaseTiming(12.seconds))
          .compact(ours, versionOf(ours), Layer.Silver)
      }
      hold.awaitHeld(1.minute) shouldBe true
      val compaction = holderOf(table).value
      silverLease(ours).holder.value.run shouldBe compaction

      // The lease of its source runs out from under it, and a run of the source takes it.
      runsOut(silverKey(ours))
      val taker = inFlight(ours)
      taker.tookOver shouldBe Some(compaction)

      // Its heartbeat finds it so, with its tasks still held: its jobs are stopped, and it ends.
      val lost = notCompacted(Await.result(running, 1.minute))
      lost.run shouldBe compaction
      lost.failure shouldBe FailureClass.Transient
      lost.message should include(s"lost the lease of ${silverKey(ours)}: another run holds it")
      // The run of the source ended it, as abandoned; and it gave up the lease of its table,
      // which was still its own.
      runOf(compaction).status shouldBe RunStatus.Abandoned
      hold.letGo()
      holderOf(table) shouldBe None
      compactionsIn(table) shouldBe empty
      silverLease(ours).holder.value.run shouldBe taker.start.id
      taker.finish(RunEnd.Succeeded()) shouldBe true
    } finally hold.letGo()
  }

  test(
    "a commit of a writer from outside the engine fails the attempt under the leases, which " +
      "says so, and is not tried again"
  ) {
    val ours = twoFilesInSilver()
    val table = silver(ours)
    val before = commitsOf(table).size

    // Under the commit of the compaction, a session that is not the engine's writes every row
    // of the table again, as it was: no lease of the engine keeps it out.
    val (outcome, others) = underItsCommits(table) { _ =>
      elsewhere { session =>
        session.sql(s"UPDATE delta.`${table.uri}` SET amount = amount").collect().length
      }
    }(underLeases(ours))

    others.loneElement.isSuccess shouldBe true
    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Conflict
    failed.message should include("a commit of what it compacts failed it under the leases")
    failed.message should include("of a writer from outside the engine")
    failed.message should include("Nothing was compacted")
    val record = runOf(failed.run)
    (record.status, record.failure.value.failure) shouldBe
      ((RunStatus.Failed, FailureClass.Conflict))
    record.compaction shouldBe Some(Compaction(whole = false, underLeases = true, None))
    commitsOf(table).drop(before).map(_._2) shouldBe Seq("UPDATE")
    silverLease(ours).holder shouldBe None
    holderOf(table) shouldBe None
    amountsOf(ours) shouldBe Seq("1" -> "10", "2" -> "20", "3" -> "30")
  }

  test(
    "a table that is no longer partitioned by its source once the leases are held is not " +
      "compacted under the lease of one source"
  ) {
    // The source is run here and not by the suite, which would ask its ledger of a table that
    // the test writes over.
    val ours = orders()
    def intoSilver() = ingested(
      service().run(
        SilverSequence.of(ours, Nil, None, spark, lakeRoot, database, stagesFrom),
        versionOf(ours),
        None
      )
    )
    toBronze(ours, "a1.csv", "id,amount\n1,10\n2,20\n")
    intoSilver()
    toBronze(ours, "a2.csv", "id,amount\n3,30\n", later)
    intoSilver()
    val table = silver(ours)
    filesOf(table, Some(ours)) shouldBe 2

    // As it holds the lease of its source, for the partition of the source, somebody writes
    // the table over with the rows that it has, partitioned by nothing.
    val rewritten = new AtomicInteger
    val repartitioning = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { _ =>
      elsewhere { session =>
        session.read
          .format("delta")
          .load(table.uri)
          .write
          .format("delta")
          .mode("overwrite")
          .option("overwriteSchema", "true")
          .save(table.uri)
      }
      rewritten.incrementAndGet(): Unit
    }

    val failed = notCompacted(
      compactionsOn(attempts = 0, hooks = repartitioning)
        .compact(ours, versionOf(ours), Layer.Silver)
    )

    rewritten.get shouldBe 1
    failed.failure shouldBe FailureClass.Conflict
    failed.message should include(
      s"was partitioned by ${EngineColumns.SourceId} when the run asked for the lease of " +
        s"${ours.id}, and is not now"
    )
    failed.message should include("Nothing was compacted")
    compactionsIn(table) shouldBe empty
    silverLease(ours).holder shouldBe None
    holderOf(table) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // Epochs: who lost a lease commits nothing
  // ---------------------------------------------------------------------------------------------

  test("a run of a source that lost its lease to a compaction commits nothing") {
    val ours = twoFilesInSilver()
    toBronze(ours, "a3.csv", "id,amount\n1,11\n", laterStill)
    val before = commitsOf(silver(ours)).size

    // The run is stalled at the commit of its merge, past its lease: a compaction takes the
    // lease, announces its epoch, compacts under it and gives it up.
    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      runsOut(silverKey(ours))
      elsewhere { session =>
        compactionsOn(session, attempts = 0).compact(ours, versionOf(ours), Layer.Silver)
      }
    }(toSilver(ours))

    val done = compacted(others.loneElement.get)
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
    // The merge of the run that woke up is refused for its epoch, and is in no commit.
    val zombie = failed(outcome)
    zombie.failure shouldBe FailureClass.Transient
    zombie.message should include(s"lost the lease of ${silverKey(ours)}")
    runOf(zombie.run).status shouldBe RunStatus.Abandoned
    commitsOf(silver(ours)).drop(before).map(_._2) shouldBe Seq("OPTIMIZE")
    statuses(ours).last shouldBe ((3L, "PLANNED"))
    amountsOf(ours) shouldBe Seq("1" -> "10", "2" -> "20", "3" -> "30")

    // The next run of the source writes the batch, once.
    ingested(toSilver(ours))
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")
  }

  test(
    "a compaction that lost the lease of a source commits nothing: its commit is held to the " +
      "epoch of that lease too"
  ) {
    val ours = twoFilesInSilver()
    val table = silver(ours)

    // The lease of the source runs out from under the compaction as it is about to commit, and
    // a run of the source takes it, announces its epoch, and finds nothing new: it writes
    // nothing, so nothing of Delta fails the compaction. Its own lease, of its table, is
    // still its own, and its epoch in force.
    val (outcome, others) = underItsCommits(table) { _ =>
      runsOut(silverKey(ours))
      silverElsewhere(ours)
    }(underLeases(ours))

    others.loneElement.get shouldBe a[Outcome.NothingNew]
    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should include(s"lost the lease of ${silverKey(ours)}")
    failed.message should include(s"the writer held it to epoch")
    failed.message should include("Nothing of it was committed")
    failed.message should include("the run of the source that holds the lease goes on")
    // The run of the source that took the lease ended the compaction, as abandoned; and the
    // compaction gave up the lease of its table, which it still held.
    runOf(failed.run).status shouldBe RunStatus.Abandoned
    holderOf(table) shouldBe None
    compactionsIn(table) shouldBe empty
    filesOf(table, Some(ours)) shouldBe 2
    silverLease(ours).holder shouldBe None
    silverLease(ours).awaited shouldBe None

    // Asked for again, it compacts.
    compacted(underLeases(ours)).compaction.value.commit.value.filesRemoved shouldBe 2L
  }

  // ---------------------------------------------------------------------------------------------
  // The time that it has under the leases
  // ---------------------------------------------------------------------------------------------

  /** How long the jobs of a compaction took to stop, as it says. */
  private def stoppedIn(message: String): FiniteDuration =
    TookToStop.findFirstMatchIn(message).map(_.group(1).toLong.millis).value

  /** A source with a table of Silver of its own, not partitioned at all, of two files. */
  private def twoFilesInATableOfItsOwn(): Source = {
    val ours = orders(partitionBy = "[]")
    toBronze(ours, "a1.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(ours))
    toBronze(ours, "a2.csv", "id,amount\n3,30\n", later)
    ingested(toSilver(ours))
    filesOf(silver(ours)) shouldBe 2
    ours
  }

  Seq(
    "the partition of its source" -> false,
    "a table whole" -> true
  ).foreach { case (what, whole) =>
    test(
      s"a compaction of $what that has not committed within the time that it has under the " +
        "leases has its jobs stopped, commits nothing, and gives the leases up"
    ) {
      val ours = if (whole) twoFilesInATableOfItsOwn() else twoFilesInSilver()
      val table = silver(ours)
      val (files, version, epoch) = (filesOf(table), versionAt(table), silverLease(ours).epoch)

      // Every task of a job of its attempt under the leases waits where it starts: the
      // compaction has a job running, with nothing of it written, for as long as it is held
      // there, however little it has to write. It has a second, as `compact --lease-hold` says
      // it for one compaction.
      val held = HeldTasks.hold(UnderLeases)
      val failed =
        try notCompacted(underLeases(ours, hold = Some(1.second)))
        finally held.letGo()

      held.held shouldBe true
      failed.failure shouldBe FailureClass.Conflict
      failed.message should include(
        "did not fit in the time that a compaction has under the leases of the sources that " +
          s"write it (${silverKey(ours)}): 1s (compaction.lease_hold, or --lease-hold)"
      )
      failed.message should include("nothing was committed")
      failed.message should include("targets.silver.partition_by")
      // Whoever ran it was told at once that its jobs were stopped: the task that waited was
      // not, and no thread was interrupted. What tasks at work take to stop is measured apart
      // (`CompactionStopMeasureSpec`, ADR-0033 §2).
      stoppedIn(failed.message) should be < 30.seconds
      val record = runOf(failed.run)
      record.status shouldBe RunStatus.Failed
      record.failure.value.failure shouldBe FailureClass.Conflict
      record.compaction shouldBe Some(Compaction(whole = whole, underLeases = true, None))
      // Nothing of it is in the table, and nothing is held or waited for.
      (filesOf(table), versionAt(table)) shouldBe ((files, version))
      compactionsIn(table) shouldBe empty
      silverLease(ours) shouldBe Leases.Lease(silverKey(ours), epoch + 1, None)
      holderOf(table) shouldBe None
      // No job of it goes on once it has ended.
      eventually("its jobs have stopped") {
        spark.sparkContext.statusTracker.getActiveJobIds().isEmpty
      }

      // With the time that it needs, said for that compaction, it is compacted.
      val done = compacted(underLeases(ours, hold = Some(10.minutes)))
      done.compaction.value shouldBe
        Compaction(whole = whole, underLeases = true, done.compaction.value.commit)
      done.compaction.value.commit.value.filesRemoved shouldBe files.toLong
      filesOf(table) shouldBe 1
      silverLease(ours) shouldBe Leases.Lease(silverKey(ours), epoch + 2, None)
    }
  }

  test("a commit that is being made when the time under the leases runs out is made, and stands") {
    val ours = twoFilesInSilver()
    val hold = 10.seconds

    // The compaction is held at its commit, with its jobs done, until two seconds past the time
    // that it has, counted from the moment at which it held the leases, as the engine counts
    // it: ten seconds, which the jobs of a compaction of two small files take a small part of.
    // Counted from before the compaction was asked for, the commit of a slow machine would be
    // let go before the time ran out, with nothing shown (found in review, P11.10 c).
    val heldAt = new AtomicLong(0L)
    val letGoAt = new AtomicLong(0L)
    val atItsCommit = new AtomicInteger
    HookedLogStore.runAt(LogPoint.BeforeInsert, 1)(inTheLogOf(silver(ours).uri)) { _ =>
      atItsCommit.incrementAndGet()
      val left = (hold + 2.seconds).toNanos - (System.nanoTime() - heldAt.get)
      if (left > 0) Thread.sleep(left / 1000000L + 1)
      letGoAt.set(System.nanoTime())
    }
    val outcome =
      try
        compactionsOn(
          attempts = 0,
          hooks = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { _ =>
            heldAt.set(System.nanoTime())
          }
        ).compact(ours, versionOf(ours), Layer.Silver, leaseHold = Some(hold))
      finally HookedLogStore.disarm()

    // Its commit was reached, once, under the leases, and was let go past the time that it had.
    atItsCommit.get shouldBe 1
    heldAt.get should not be 0L
    (letGoAt.get - heldAt.get).nanos should be >= hold + 2.seconds
    val done = compacted(outcome)
    done.compaction.value.underLeases shouldBe true
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
    filesOf(silver(ours), Some(ours)) shouldBe 1
    silverLease(ours).holder shouldBe None
  }

  test(
    "a compaction that fails once the time under the leases has run out, with its commit made, " +
      "finds the commit in the log of its table, and has compacted"
  ) {
    val ours = twoFilesInSilver()
    val table = silver(ours)
    val hold = 10.seconds

    // Its commit is made, and durable, and the answer to it is lost two seconds past the time
    // that the compaction has, counted from the moment at which it held the leases, as the
    // engine counts it: what failed the compaction past its time was its own commit.
    val heldAt = new AtomicLong(0L)
    val atItsCommit = new AtomicInteger
    HookedLogStore.runAt(LogPoint.AfterPublish, 1)(inTheLogOf(table.uri)) { _ =>
      atItsCommit.incrementAndGet()
      val left = (hold + 2.seconds).toNanos - (System.nanoTime() - heldAt.get)
      if (left > 0) Thread.sleep(left / 1000000L + 1)
      throw new IOException("the answer to the commit of the compaction was lost")
    }
    val (outcome, logged) =
      try
        CapturedLogs.under(classOf[Compactions].getName, Level.WARN) {
          compactionsOn(
            attempts = 0,
            hooks = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { _ =>
              heldAt.set(System.nanoTime())
            }
          ).compact(ours, versionOf(ours), Layer.Silver, leaseHold = Some(hold))
        }
      finally HookedLogStore.disarm()

    // It looked in the log of its table before it said that nothing was committed, and found
    // its commit there: it compacted, under the leases.
    atItsCommit.get shouldBe 1
    val done = compacted(outcome)
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Compaction(whole = false, underLeases = true, Some(commit))
    (commit.filesRemoved, commit.filesAdded) shouldBe ((2L, 1L))
    val record = runOf(done.run)
    (record.status, record.compaction, record.failure) shouldBe
      ((RunStatus.Succeeded, done.compaction, None))
    compactionsIn(table).map(_._1) shouldBe Seq(commit.version)
    filesOf(table, Some(ours)) shouldBe 1
    amountsOf(ours) shouldBe Seq("1" -> "10", "2" -> "20", "3" -> "30")
    // It gave up the leases of its writers, and that of its table.
    silverLease(ours).holder shouldBe None
    holderOf(table) shouldBe None

    // And it says that it went past its time, by how much, and what it had.
    val overran = logged
      .filter(_.level == Level.WARN)
      .map(_.message)
      .filter(_.contains("found its commit in the log of the table"))
      .loneElement
    overran should include(s"the run ${done.run}")
    overran should include(s"at version ${commit.version}")
    overran should include(s"${Durations.render(hold)} (compaction.lease_hold, or --lease-hold)")
    val (held, past) = overran match {
      case Overran(held, past) => (held.toLong, past.toLong)
      case other => fail(s"the warning does not say for how long the leases were held: $other")
    }
    past shouldBe held - hold.toMillis
    past should be >= 1900L
  }
}

object CompactionUnderLeasesSpec {

  /** What the jobs of the attempt of a compaction under the leases have in their tag (`RunJobs`). */
  private val UnderLeases = "under-leases"

  private val TookToStop = """Its jobs were stopped, which took (\d+) ms""".r

  /** What a compaction that went past its time under the leases says it held them for. */
  private val Overran = """(?s).*It held the leases for (\d+) ms, (\d+) ms past .*""".r
}
