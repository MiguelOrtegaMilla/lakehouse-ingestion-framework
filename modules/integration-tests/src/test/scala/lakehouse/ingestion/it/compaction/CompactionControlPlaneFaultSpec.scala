package lakehouse.ingestion.it.compaction

import scala.concurrent.duration._
import scala.util.{Try, Using}

import lakehouse.ingestion.core.config.{Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.{ControlDatabase, Leases, Runs}
import lakehouse.ingestion.engine.{CompactionPoint, FaultHooks, RunEnded, RunJobs}
import lakehouse.ingestion.it.compaction.CompactionFaultMatrixSpec.{leftAt, leftInside, Kind, Left}
import lakehouse.ingestion.it.ingestion.ProxiedIngestionSuite
import lakehouse.ingestion.it.support.CapturedLogs.Logged
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, CoordinationSchema, Died, HeldTasks}
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import lakehouse.ingestion.logstore.{
  FaultPoint => LogPoint,
  HookedLogStore,
  SimulatedCrash,
  WriterEpochs
}
import org.apache.logging.log4j.Level
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A compaction whose control plane does not answer (P11.10 d). The review of P11.10 c found
 * that no suite of the compaction failed its control plane, so that what a compaction does when
 * it cannot tell it anything had no test; and that a compaction that dies in the JVM of a test
 * under the leases of its writers gives them up on its way out, which a process that dies does
 * not, so that the matrix of faults has none that dies there as a process does.
 *
 * The control plane is cut for real: the compaction reaches it through a proxy, which the test
 * cuts (`ProxiedIngestionSuite`); the suite, and every run that a test makes besides the
 * compaction that it looks at, reach it directly. The store that takes the versions of the
 * tables is reached another way, which stays whole: what is cut is the control plane, and
 * nothing else.
 *
 * '''What a compaction cut off from its control plane cannot tell''': that it could not start,
 * that it failed, that it was asked to stop, or that it lost a lease; whether the transaction
 * that ends it well was committed; and that it gives up the leases of its writers, or that of
 * its table. Each ends as its class says, and what it could not give up runs out, for the next
 * run to take over and say what it did.
 *
 * '''A compaction that dies under the leases of its writers''', cut off from its control plane
 * the moment it dies, gives up nothing, as a process that is killed: the lease of its table and
 * that of its source run out, a run of the source takes its lease over and ends the compaction
 * as abandoned, and the next compaction of the table says what it committed. The matrix of
 * faults (`CompactionFaultMatrixSpec`) has the same deaths with the control plane whole, where
 * the leases of the writers are given up, as they are for a fatal error of the JVM; and
 * `KilledCompactionSpec` has them in processes of their own, two of them in every build.
 */
final class CompactionControlPlaneFaultSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with CompactionSuite
    with ProxiedIngestionSuite {

  // A compaction that cannot reach its control plane gives up within seconds, and not a minute.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 6.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  private val muchLater = laterStill.plusSeconds(60)

  private val CompactionsLog = classOf[Compactions].getName

  /** A table with files to put together, of a source of its own. */
  final private class Cell(val kind: Kind) {

    val source: Source = kind.layer match {
      case Layer.Bronze =>
        val orders = fileSource()
        toBronze(orders, "f1.csv", "id,name\n1,a\n")
        toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
        toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
        orders
      case Layer.Silver => twoFilesInSilver()
    }

    val table: TableLocation = kind.layer match {
      case Layer.Bronze => bronze(source)
      case Layer.Silver => silver(source)
    }

    /** The files that there are to put together, and the version that the table has them at. */
    val files: Int = filesOf(table)
    val before: Long = versionAt(table)

    /** A compaction of the cell, by a process that reaches the control plane by `control`. */
    def compact(
        control: ControlDatabase = database,
        hooks: FaultHooks = FaultHooks.Off,
        stopAsked: () => Boolean = () => false,
        leases: LeaseTiming = timing
    ): Compactions.Outcome =
      compactionsOn(attempts = kind.attempts, hooks = hooks, leases = leases, control = control)
        .compact(source, versionOf(source), kind.layer, stopAsked = stopAsked)

    /** The source takes a batch more, of a key that it did not have: a file more in the table. */
    def goesOn(): Unit = kind.layer match {
      case Layer.Bronze => toBronze(source, "f4.csv", "id,name\n4,d\n", muchLater): Unit
      case Layer.Silver =>
        toBronze(source, "a3.csv", "id,amount\n4,40\n", laterStill)
        ingested(toSilver(source)): Unit
    }

    /** The keys of the rows of the table, each as many times as it is there. */
    def keys: Seq[String] = kind.layer match {
      case Layer.Bronze => rowsOf(source).map(_._1)
      case Layer.Silver => amountsOf(source).map(_._1)
    }

    /** The commit of a compaction of the kind that put together every file that there was. */
    def all: (Compaction, (Long, Long, Long)) = kind.how -> ((before + 1, files.toLong, 1L))
  }

  private def silverLease(of: Source): Leases.Lease =
    database.run(Leases.find(_, silverKey(of))).value

  /** The mark that a compaction waits with on the lease of `key` runs out, as one not renewed. */
  private def markRunsOut(key: LeaseKey): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET waiting_until = now() - interval '1 second' " +
        "WHERE lease_key = ? AND waiting_run_id IS NOT NULL",
      key.value
    ) shouldBe 1: Unit
  }

  /** The compaction warned of `what`, among the lines that it logged. */
  private def warnedOf(logged: Seq[Logged], what: String): Unit =
    withClue(s"what the compaction warned of: ${logged.map(_.message).mkString(" | ")}: ") {
      logged.exists(line => line.level == Level.WARN && line.message.contains(what)) shouldBe true
    }: Unit

  /** What `body` gave, with what the compaction warned of, and how each run of it ended. */
  private def heard[T](body: => T): (T, Seq[Logged], Seq[(String, Map[String, String])]) = {
    val ((value, logged), ends) =
      CapturedLogs.endsOf(CapturedLogs.under(CompactionsLog, Level.WARN)(body))
    (value, logged, ends)
  }

  /** How the line that ends the log of a run that has no row that it learned says it ended. */
  private def endedUntold(run: RunId, outcome: String = "failure"): (String, Map[String, String]) =
    run.toString -> Map(RunEnded.Outcome -> outcome, RunEnded.ErrorClass -> "transient")

  /** The table of a cell has one file and each of `keys` once, and nothing is held or waited for. */
  private def settled(cell: Cell, keys: Seq[String]): Unit = {
    filesOf(cell.table) shouldBe 1
    cell.keys shouldBe keys
    holderOf(cell.table) shouldBe None
    cell.kind.layer match {
      case Layer.Bronze => assertLedger(cell.source): Unit
      // The ledger of a source that was run into Silver is asked for as the test ends.
      case Layer.Silver =>
        val lease = silverLease(cell.source)
        (lease.holder, lease.awaited) shouldBe ((None, None)): Unit
    }
  }

  /**
   * What comes after a compaction of a cell that ended halfway and gave up nothing: what it held
   * runs out; its source goes on, and where the compaction held the lease of the source, the run
   * of the source takes it over and ends the compaction as abandoned; and the next compaction of
   * the table takes the lease of the table over, says what the one that ended halfway left, as
   * `left` has it, and puts together what there is.
   */
  private def recovers(
      cell: Cell,
      dead: RunId,
      left: Left,
      withItsSource: Boolean = false
  ): Unit = {
    runsOut(leaseOf(cell.table))
    if (withItsSource) runsOut(silverKey(cell.source))

    cell.goesOn()
    if (withItsSource) {
      // The run of the source ended it as abandoned: it looks for nothing, which is of the next
      // compaction of the table.
      runOf(dead).status shouldBe RunStatus.Abandoned
      foundOf(dead) shouldBe None
    }

    val next = compacted(cell.compact())

    // The run that ended halfway is ended as abandoned, and its row says nothing of what it did.
    val record = runOf(dead)
    record.status shouldBe RunStatus.Abandoned
    record.compaction shouldBe None
    left match {
      case Left.NotLooked =>
        record.compactionFrom shouldBe None
        foundOf(dead) shouldBe None
      case Left.Nothing =>
        record.compactionFrom shouldBe Some(cell.before)
        foundOf(dead).value shouldBe Found(next.run.toString, None)
      case Left.Committed =>
        record.compactionFrom shouldBe Some(cell.before)
        foundOf(dead).value shouldBe Found(next.run.toString, Some(cell.all))
    }
    // The next puts together what there is: what the one that ended halfway left, one file or
    // every file that there was, and the file of the batch that came after it.
    val did = next.compaction.value
    val commit = did.commit.value
    did shouldBe cell.kind.how.copy(commit = Some(commit))
    (commit.filesRemoved, commit.filesAdded) shouldBe
      ((if (left == Left.Committed) 2L else cell.files + 1L, 1L))
    settled(cell, Seq("1", "2", "3", "4"))
  }

  // ---------------------------------------------------------------------------------------------
  // What a compaction cut off from its control plane cannot tell
  // ---------------------------------------------------------------------------------------------

  test(
    "a compaction that cannot reach its control plane as it starts fails as one that may pass, " +
      "and leaves nothing there"
  ) {
    val cell = new Cell(Kind.Bronze)

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      cut()
      cell.compact(control)
    })

    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Transient
    // Its log ends as that of a run with no row that it knows of, and it has none.
    ends shouldBe Seq(endedUntold(failed.run))
    database.run(Runs.find(_, failed.run)) shouldBe None
    holderOf(cell.table) shouldBe None
    filesOf(cell.table) shouldBe cell.files

    // With its control plane whole, the next compaction takes the lease at once.
    val next = compacted(cell.compact())
    next.compaction.value.commit.value.filesRemoved shouldBe cell.files.toLong
    settled(cell, Seq("1", "2", "3"))
  }

  test(
    "a compaction that fails cut off from its control plane says how it failed, and its lease " +
      "runs out for the next"
  ) {
    val cell = new Cell(Kind.Bronze)

    // Cut off once it holds its lease: what it asks the control plane before it looks at its
    // table fails, and fails again for as long as its retries may.
    val (outcome, logged, ends) = heard(throughTheProxy() { control =>
      cell.compact(control, compactingAt(CompactionPoint.WithItsLease)(_ => cut()))
    })

    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Transient
    // What it reports is what it failed with; its log ends with no status of its row, which it
    // did not learn, and it says that the control plane may not have been told.
    ends shouldBe Seq(endedUntold(failed.run))
    warnedOf(logged, s"may not have been told that the run ${failed.run} failed")
    // The control plane has it as a process that died left it.
    runOf(failed.run).status shouldBe RunStatus.Running
    holderOf(cell.table) shouldBe Some(failed.run)
    filesOf(cell.table) shouldBe cell.files

    recovers(cell, failed.run, Left.NotLooked)
  }

  test(
    "a compaction cut off from its control plane once it has committed does not know how it " +
      "ended, and the next says what it committed"
  ) {
    val cell = new Cell(Kind.Bronze)

    // Cut off once its commit is made: the transaction that ends it well gives no answer, and
    // its row cannot be read within its budget.
    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      cell.compact(control, compactingAt(CompactionPoint.AfterItsCommit)(_ => cut()))
    })

    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should include(
      s"the run ${failed.run} could not learn whether the transaction that ends it was committed"
    )
    ends shouldBe Seq(endedUntold(failed.run, outcome = "unknown"))
    // What it compacted is committed; its run is running, with its lease held.
    compactionsIn(cell.table).map(_._1) shouldBe Seq(cell.before + 1)
    filesOf(cell.table) shouldBe 1
    runOf(failed.run).status shouldBe RunStatus.Running
    holderOf(cell.table) shouldBe Some(failed.run)

    recovers(cell, failed.run, Left.Committed)
  }

  test(
    "a compaction asked to stop as it is cut off from its control plane stops, and the mark " +
      "that it could not take away keeps its source out until it runs out"
  ) {
    val cell = new Cell(Kind.UnderLeases)
    val ours = cell.source
    // A run of the source in flight, whose lease the compaction marks and waits for.
    val running = inFlight(ours)

    val (outcome, logged, ends) = heard(throughTheProxy() { control =>
      // Whoever started it asks it to stop once it waits with its mark, the moment its control
      // plane is cut off.
      val asked = () => {
        val marked = silverLease(ours).awaited.nonEmpty
        if (marked) cut()
        marked
      }
      cell.compact(control, stopAsked = asked)
    })

    val stopped = outcome match {
      case stopped: Compactions.Outcome.Stopped => stopped
      case other => fail(s"the compaction did not stop as it was asked: $other")
    }
    ends shouldBe Seq(endedUntold(stopped.run))
    warnedOf(logged, s"the run ${stopped.run} could not give up the leases of ${silverKey(ours)}")
    warnedOf(logged, s"may not have been told that the run ${stopped.run} stopped")
    // As a process that died leaves it: its run running, the lease of its table held, and its
    // mark on the lease of its source. The run in flight was never touched.
    runOf(stopped.run).status shouldBe RunStatus.Running
    holderOf(cell.table) shouldBe Some(stopped.run)
    silverLease(ours).awaited.value.run shouldBe stopped.run
    running.verify()
    running.finish(RunEnd.Succeeded()) shouldBe true

    // The next run of the source is kept out by the mark, until it runs out.
    toSilver(ours) match {
      case skipped: Outcome.Skipped =>
        (skipped.holder, skipped.awaited) shouldBe ((stopped.run, true))
      case other => fail(s"the run of the source was not kept out by the mark: $other")
    }
    markRunsOut(silverKey(ours))

    recovers(cell, stopped.run, Left.Nothing)
  }

  Seq(true, false).foreach { toldAtLast =>
    test(
      "a compaction cut off from its control plane past the time of its lease says that it " +
        "lost it, " +
        (if (toldAtLast) "and ends its run once its control plane is whole again"
         else "and leaves its run to the next while it is not")
    ) {
      val cell = new Cell(Kind.Bronze)
      // A job of the run that it is in the middle of, which nothing ends but the run that loses
      // its lease: every task of a job of a run waits where it starts.
      val hold = HeldTasks.hold(RunJobs.TagPrefix)
      @volatile var stoppedWith = Option.empty[Throwable]

      val (outcome, ends) =
        try
          CapturedLogs.endsOf(throughTheProxy() { control =>
            val cutOff = compactingAt(CompactionPoint.WithItsLease) { _ =>
              cut()
              stoppedWith =
                Try(spark.sparkContext.parallelize(0 until 2, 2).count()).failed.toOption
              if (toldAtLast) whole()
            }
            // With a lease short enough for its count to run out within seconds.
            cell.compact(control, cutOff, leases = LeaseTiming(12.seconds))
          })
        finally hold.letGo()

      val failed = notCompacted(outcome)
      failed.failure shouldBe FailureClass.Transient
      failed.message should include(
        s"lost the lease of ${leaseOf(cell.table)}: it was not renewed in time"
      )
      // The job that it was in the middle of was stopped for its lease.
      stoppedWith.value.getMessage should include(s"lost the lease of ${leaseOf(cell.table)}")
      if (toldAtLast) {
        ends shouldBe Seq(
          failed.run.toString -> Map(
            RunEnded.Outcome -> "failure",
            RunEnded.Status -> "FAILED",
            RunEnded.ErrorClass -> "transient"
          )
        )
        val ended = runOf(failed.run)
        ended.status shouldBe RunStatus.Failed
        ended.failure.value shouldBe RunFailure(FailureClass.Transient, failed.message)
        // Its lease is given up: the next compaction takes it at once.
        holderOf(cell.table) shouldBe None
        val next = compacted(cell.compact())
        next.compaction.value.commit.value.filesRemoved shouldBe cell.files.toLong
        settled(cell, Seq("1", "2", "3"))
      } else {
        ends shouldBe Seq(endedUntold(failed.run))
        runOf(failed.run).status shouldBe RunStatus.Running
        holderOf(cell.table) shouldBe Some(failed.run)
        recovers(cell, failed.run, Left.NotLooked)
      }
    }
  }

  test(
    "a compaction that loses the lease of a writer as it is cut off from its control plane " +
      "gives up nothing, and the lease of its table runs out for the next"
  ) {
    val cell = new Cell(Kind.UnderLeases)
    val ours = cell.source

    // The lease of the source runs out from under the compaction as it is about to commit, and
    // a run of the source takes it, announces its epoch, and finds nothing new; then the control
    // plane of the compaction is cut off. Its commit is refused for that epoch.
    val (outcome, logged, ends) = heard(throughTheProxy() { control =>
      val (outcome, others) = underItsCommits(cell.table) { _ =>
        runsOut(silverKey(ours))
        val took = silverElsewhere(ours)
        cut()
        took
      }(cell.compact(control))
      others.loneElement.get shouldBe a[Outcome.NothingNew]
      outcome
    })

    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should include(s"lost the lease of ${silverKey(ours)}")
    failed.message should include("Nothing of it was committed")
    ends.filter(_._1 == failed.run.toString) shouldBe Seq(endedUntold(failed.run))
    warnedOf(logged, s"the run ${failed.run} could not give up the leases of ${silverKey(ours)}")
    warnedOf(logged, s"the lease of ${leaseOf(cell.table)} may not have been given up")
    // The run of the source ended the compaction as abandoned, and holds the lease of the
    // source no more; the lease of the table is still the compaction's.
    runOf(failed.run).status shouldBe RunStatus.Abandoned
    holderOf(cell.table) shouldBe Some(failed.run)
    silverLease(ours).holder shouldBe None
    compactionsIn(cell.table) shouldBe empty
    filesOf(cell.table) shouldBe cell.files

    recovers(cell, failed.run, Left.Nothing)
  }

  test(
    "a compaction whose announcement of the epoch of a writer is refused fails for good, gives " +
      "up the leases of its writers, and compacts once the epochs are forgotten"
  ) {
    val cell = new Cell(Kind.UnderLeases)
    val ours = cell.source
    val key = silverKey(ours)
    // Epochs of the lease of the source that another control plane announced, and that nobody
    // forgot when this one was made anew.
    WriterEpochs.announce(
      spark.sessionState.newHadoopConf(),
      WriterEpoch(key.value, 1000L)
    ) shouldBe 1000L

    val failed = notCompacted(cell.compact())

    failed.failure shouldBe FailureClass.Permanent
    failed.message should include(s"has the epoch 1000 in force for $key")
    failed.message should include(
      s"DELETE FROM delta_coordination.writer_epoch WHERE epoch_key = '$key'"
    )
    // It is recorded as failed, having asked for the leases of its writers and compacted nothing
    // under them; what it held of them is given up, and so is the lease of its table.
    val record = runOf(failed.run)
    record.status shouldBe RunStatus.Failed
    record.failure.value.failure shouldBe FailureClass.Permanent
    record.compaction shouldBe Some(
      Compaction(whole = false, underLeases = false, None, waitedForLeases = true)
    )
    val lease = silverLease(ours)
    (lease.holder, lease.awaited) shouldBe ((None, None))
    holderOf(cell.table) shouldBe None
    compactionsIn(cell.table) shouldBe empty

    // Once the epochs are forgotten, as the operator is told, the table is compacted.
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      update(c, "DELETE FROM delta_coordination.writer_epoch WHERE epoch_key = ?", key.value)
    } shouldBe 1
    val next = compacted(cell.compact())
    next.compaction.value.commit.value.filesRemoved shouldBe cell.files.toLong
    settled(cell, Seq("1", "2", "3"))
  }

  // ---------------------------------------------------------------------------------------------
  // A compaction that dies under the leases of its writers
  // ---------------------------------------------------------------------------------------------

  /**
   * What a compaction of a cell that died under the leases of its writers, cut off from its
   * control plane, leaves: its run running, the lease of its table held, and the lease of its
   * source held too, which it could not give up; and what comes after it.
   */
  private def diedUnderTheLeases(cell: Cell, logged: Seq[Logged], left: Left): Unit = {
    val dead = holderOf(cell.table).value
    runOf(dead).status shouldBe RunStatus.Running
    holderOfSilver(cell.source) shouldBe Some(dead)
    warnedOf(logged, s"the run $dead could not give up the leases of ${silverKey(cell.source)}")
    filesOf(cell.table) shouldBe (if (left == Left.Committed) 1 else cell.files)

    recovers(cell, dead, left, withItsSource = true)
  }

  // At a point of its own, with the leases of its writers held, and once it has committed.
  Seq(CompactionPoint.WithTheLeasesOfItsWriters, CompactionPoint.AfterItsCommit).foreach { point =>
    val left = leftAt(point)
    test(
      s"a compaction that dies at $point as it is cut off from its control plane gives up " +
        s"nothing, as a process that is killed, and ${left.said}"
    ) {
      val cell = new Cell(Kind.UnderLeases)

      val (_, logged) =
        CapturedLogs.under(CompactionsLog, Level.WARN)(throughTheProxy() { control =>
          val dies = compactingAt(point) { _ =>
            cut()
            throw new Died
          }
          intercept[Died](cell.compact(control, dies))
        })

      diedUnderTheLeases(cell, logged, left)
    }
  }

  // Inside its commit, with its commit durable and not published.
  test(
    s"a compaction that dies at ${LogPoint.AfterInsert} of its commit as it is cut off from its " +
      s"control plane gives up nothing, and ${leftInside(LogPoint.AfterInsert).said}"
  ) {
    val cell = new Cell(Kind.UnderLeases)
    val point = LogPoint.AfterInsert

    val (_, logged) = CapturedLogs.under(CompactionsLog, Level.WARN)(throughTheProxy() { control =>
      HookedLogStore.runAt(point, times = 1)(inTheLogOf(cell.table.uri)) { _ =>
        cut()
        throw new SimulatedCrash(point)
      }
      try intercept[SimulatedCrash](cell.compact(control)).point shouldBe point
      finally HookedLogStore.disarm()
    })

    diedUnderTheLeases(cell, logged, leftInside(point))
  }
}
