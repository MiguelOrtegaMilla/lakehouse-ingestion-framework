package lakehouse.ingestion.it.vacuum

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{ControlDatabase, Runs}
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.engine.{FaultHooks, RunEnded, RunJobs, VacuumPoint}
import lakehouse.ingestion.it.ingestion.ProxiedIngestionSuite
import lakehouse.ingestion.it.support.CapturedLogs.Logged
import lakehouse.ingestion.it.support.{CapturedLogs, HeldTasks}
import lakehouse.ingestion.it.vacuum.VacuumFaultMatrixSpec.Left
import lakehouse.ingestion.logstore.HookedLogStore
import org.apache.logging.log4j.Level
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A vacuum whose control plane does not answer (ADR-0034; discovery §17, P12.3 e). It is to a
 * vacuum what `CompactionControlPlaneFaultSpec` is to a compaction: what a vacuum does when it
 * cannot tell its control plane anything, and what it deletes then.
 *
 * The control plane is cut for real: the vacuum reaches it through a proxy, which the test
 * cuts (`ProxiedIngestionSuite`); the suite, and every run that a test makes besides the
 * vacuum that it looks at, reach it directly. The store that takes the versions of the tables
 * is reached another way, which stays whole: what is cut is the control plane, and nothing
 * else.
 *
 * '''What a vacuum cut off from its control plane deletes.''' Nothing, before it has looked for
 * the runs in flight that write its table: it cannot look. Everything that it was to delete,
 * once it has looked: its `VACUUM` asks the control plane nothing, and its commits are held to
 * the epoch of its lease by the LogStore. And nothing more from the moment that its lease runs
 * out with nobody to renew it: the jobs of its `VACUUM` are stopped, between its two commits
 * as anywhere else. Delta then commits its end as one that failed, with what it had deleted,
 * and the LogStore takes the commit for as long as no other run has taken the lease: the table
 * says what was deleted, which is what the next vacuum reads.
 *
 * '''What it cannot tell''': that it could not start, that it failed, or that it lost its
 * lease; and whether the transaction that ends it well was committed. Each ends as its class
 * says, and its lease runs out, for the next vacuum of its table to take over and say what its
 * commits say.
 *
 * A vacuum holds the lease of its table and no other: one that dies in the JVM of a test gives
 * up nothing that a process that is killed would not, and the deaths are in
 * `VacuumFaultMatrixSpec` and `KilledVacuumSpec`, with the control plane whole.
 */
final class VacuumControlPlaneFaultSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with VacuumSuite
    with ProxiedIngestionSuite {

  // A vacuum that cannot reach its control plane gives up within seconds, and not a minute.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 6.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  private val muchLater = laterStill.plusSeconds(60)

  private val VacuumsLog = classOf[Vacuums].getName

  /**
   * A table of Bronze with three files that it has no longer, old enough to be deleted.
   *
   * @param saved whether the table has the state of its sequence saved already, so that a
   *   vacuum makes the two commits of its `VACUUM` and no other before them
   */
  final private class Cell(saved: Boolean = false) {

    val source: Source = compactedInBronze()
    val table: TableLocation = bronze(source)
    if (saved) stateSaved(source)
    oldEnough(table, files = 3)

    /** The version that the table has when a vacuum looks at it. */
    val before: Long = versionAt(table)

    /** A vacuum of the cell, by a process that reaches the control plane by `control`. */
    def vacuum(
        control: ControlDatabase = database,
        hooks: FaultHooks = FaultHooks.Off,
        leases: LeaseTiming = timing
    ): Vacuums.Outcome =
      vacuumsOn(hooks = hooks, leases = leases, control = control)
        .vacuum(source, versionOf(source), Layer.Bronze)

    /** The source takes a batch more: a row more in the table, and a file more. */
    def goesOn(): Unit = toBronze(source, "f4.csv", "id,name\n4,d\n", muchLater): Unit

    def keys: Seq[String] = rowsOf(source).map(_._1)
  }

  /** The vacuum warned of `what`, among the lines that it logged. */
  private def warnedOf(logged: Seq[Logged], what: String): Unit =
    withClue(s"what the vacuum warned of: ${logged.map(_.message).mkString(" | ")}: ") {
      logged.exists(line => line.level == Level.WARN && line.message.contains(what)) shouldBe true
    }: Unit

  /** What `body` gave, with what the vacuum warned of, and how each run of it ended. */
  private def heard[T](body: => T): (T, Seq[Logged], Seq[(String, Map[String, String])]) = {
    val ((value, logged), ends) =
      CapturedLogs.endsOf(CapturedLogs.under(VacuumsLog, Level.WARN)(body))
    (value, logged, ends)
  }

  /** How the line that ends the log of a run that has no row that it learned says it ended. */
  private def endedUntold(run: RunId, outcome: String = "failure"): (String, Map[String, String]) =
    run.toString -> Map(RunEnded.Outcome -> outcome, RunEnded.ErrorClass -> "transient")

  /** The table of a cell has each of `keys` once, in `files` files, and nothing is held. */
  private def settled(cell: Cell, keys: Seq[String], files: Int): Unit = {
    cell.keys shouldBe keys
    dataFilesIn(cell.table) should have size files.toLong
    holderOf(cell.table) shouldBe None
    assertLedger(cell.source)
  }

  /**
   * What comes after a vacuum of a cell that ended halfway and gave up nothing: its lease runs
   * out; its source goes on; and the next vacuum of the table takes the lease over, says what
   * the one that ended halfway left, as `left` has it, and deletes what there is to delete.
   */
  private def recovers(cell: Cell, dead: RunId, left: Left): Unit = {
    dataFilesIn(cell.table) should have size (if (left.deleted) 1L else 4L)
    vacuumsIn(cell.table).map(_._2) shouldBe left.commits
    runsOut(leaseOf(cell.table))

    cell.goesOn()
    val next = vacuumed(cell.vacuum())

    // The run that ended halfway is ended as abandoned, and its row says nothing of what it did.
    val record = runOf(dead)
    (record.status, record.vacuum) shouldBe ((RunStatus.Abandoned, None))
    left match {
      case Left.NotLooked =>
        record.vacuumFrom shouldBe None
        vacuumFoundOf(dead) shouldBe None
      case looked =>
        record.vacuumFrom shouldBe Some(cell.before)
        vacuumFoundOf(dead) shouldBe Some(next.run -> looked.found(3))
    }
    val did = next.vacuum.value
    val toDelete = if (left.deleted) 0L else 3L
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((toDelete, toDelete))
    settled(cell, Seq("1", "2", "3", "4"), files = 2)
  }

  test(
    "a vacuum that cannot reach its control plane as it starts fails as one that may pass, " +
      "deletes nothing, and leaves nothing there"
  ) {
    val cell = new Cell

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      cut()
      cell.vacuum(control)
    })

    val failed = notVacuumed(outcome)
    failed.failure shouldBe FailureClass.Transient
    // Its log ends as that of a run with no row that it knows of, and it has none.
    ends shouldBe Seq(endedUntold(failed.run))
    database.run(Runs.find(_, failed.run)) shouldBe None
    holderOf(cell.table) shouldBe None
    vacuumsIn(cell.table) shouldBe empty
    dataFilesIn(cell.table) should have size 4

    // With its control plane whole, the next vacuum takes the lease at once.
    vacuumed(cell.vacuum()).vacuum.value.end.value.filesDeleted shouldBe 3
    settled(cell, Seq("1", "2", "3"), files = 1)
  }

  test(
    "a vacuum cut off from its control plane before it has looked for the runs in flight " +
      "deletes nothing, says how it failed, and its lease runs out for the next"
  ) {
    val cell = new Cell

    // Cut off once it holds its lease: it cannot look for the runs that write its table, and
    // fails again for as long as its retries may.
    val (outcome, logged, ends) = heard(throughTheProxy() { control =>
      cell.vacuum(control, vacuumingAt(VacuumPoint.WithItsLease)(_ => cut()))
    })

    val failed = notVacuumed(outcome)
    failed.failure shouldBe FailureClass.Transient
    ends shouldBe Seq(endedUntold(failed.run))
    warnedOf(logged, s"may not have been told that the run ${failed.run} failed")
    // The control plane has it as a process that died left it.
    runOf(failed.run).status shouldBe RunStatus.Running
    holderOf(cell.table) shouldBe Some(failed.run)

    recovers(cell, failed.run, Left.NotLooked)
  }

  test(
    "a vacuum cut off from its control plane once it has looked deletes what it was to " +
      "delete, does not know how it ended, and the next says what both its commits say"
  ) {
    val cell = new Cell

    // Cut off with its table looked at: its VACUUM asks the control plane nothing, and the
    // transaction that ends it well gives no answer.
    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      cell.vacuum(control, vacuumingAt(VacuumPoint.BeforeItsVacuum)(_ => cut()))
    })

    val failed = notVacuumed(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should (
      include(
        s"the run ${failed.run} could not learn whether the transaction that ends it was committed"
      ) and include("What it deleted, if anything, is said by its commits in the log of its table")
    )
    ends shouldBe Seq(endedUntold(failed.run, outcome = "unknown"))
    runOf(failed.run).status shouldBe RunStatus.Running
    holderOf(cell.table) shouldBe Some(failed.run)

    recovers(cell, failed.run, Left.Ended)
  }

  test(
    "a vacuum cut off from its control plane between its two commits, past the time of its " +
      "lease, stops deleting and says that it lost it; the commit of its end says that it " +
      "failed, and the next deletes what it was to delete"
  ) {
    // With nothing to save: the job that waits after the commit of its start is its delete.
    val cell = new Cell(saved = true)
    val hold = new AtomicReference[HeldTasks.Hold]

    // The commit of its start is published: from there on its control plane is cut, and every
    // task of a job of its run waits where it starts, those of its delete the first. Nothing
    // ends them but the run that loses its lease.
    onceItsStartIsPublished(cell.table) {
      if (hold.compareAndSet(null, HeldTasks.hold(RunJobs.TagPrefix))) cut()
    }
    val (outcome, ends) =
      try
        CapturedLogs.endsOf(throughTheProxy() { control =>
          // With a lease short enough for its count to run out within seconds.
          cell.vacuum(control, leases = LeaseTiming(12.seconds))
        })
      finally {
        HookedLogStore.disarm()
        Option(hold.get).foreach(_.letGo())
      }

    val failed = notVacuumed(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should include(
      s"lost the lease of ${leaseOf(cell.table)}: it was not renewed in time"
    )
    withClue("no task of its delete waited: ")(hold.get.awaitHeld(1.second) shouldBe true)
    ends shouldBe Seq(endedUntold(failed.run))
    runOf(failed.run).status shouldBe RunStatus.Running
    holderOf(cell.table) shouldBe Some(failed.run)

    // Every file where it was, and both its commits: Delta made that of its end as its delete
    // was stopped, and it says that the VACUUM failed with nothing deleted.
    recovers(cell, failed.run, Left.Stopped)
  }
}
