package lakehouse.ingestion.it.erasure

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.Future
import scala.concurrent.duration._

import lakehouse.ingestion.core.config.Profile
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{ErasurePoint, RunEnded}
import lakehouse.ingestion.engine.control.Runs
import lakehouse.ingestion.engine.RunJobs
import lakehouse.ingestion.it.ingestion.ProxiedIngestionSuite
import lakehouse.ingestion.it.support.{CapturedLogs, HeldTasks}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * An erasure whose control plane does not answer (ADR-0035; discovery §17, P12.4 g). It is to
 * an erasure what `VacuumControlPlaneFaultSpec` is to a vacuum: what an erasure does when it
 * cannot tell its control plane anything, and what it deletes then.
 *
 * The control plane is cut for real: the erasure reaches it through a proxy, which the test
 * cuts (`ProxiedIngestionSuite`); the suite, and every run that a test makes besides the
 * erasure that it looks at, reach it directly. The store that takes the versions of the tables
 * is reached another way, which stays whole: what is cut is the control plane, and nothing
 * else.
 *
 * '''What an erasure cut off from its control plane deletes.''' Nothing from a table that it
 * has not told its control plane that it looks at: it says so before it deletes from each, so
 * that whatever it commits there is looked for by the next. What it had committed stays
 * committed, held to the epochs of its leases by the LogStore. And nothing more from the
 * moment that its leases run out with nobody to renew them: its jobs are stopped, and it
 * commits nothing after that.
 *
 * '''What it cannot tell''': that it could not start, that it failed, or that it lost its
 * leases; and whether the transaction that ends it well was committed. Each ends as its class
 * says, and its leases run out, for the next erasure of the same keys to say what its commits
 * say and delete what is left.
 */
final class ErasureControlPlaneFaultSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with ErasureSuite
    with ProxiedIngestionSuite {

  import ErasureSuite._

  // An erasure that cannot reach its control plane gives up within seconds, and not a minute.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 6.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  /** How the line that ends the log of a run that has no row that it learned says it ended. */
  private def endedUntold(run: RunId, outcome: String = "failure"): (String, Map[String, String]) =
    run.toString -> Map(RunEnded.Outcome -> outcome, RunEnded.ErrorClass -> "transient")

  test(
    "an erasure that cannot reach its control plane as it starts fails as one that may pass, " +
      "deletes nothing, and leaves nothing there"
  ) {
    val ours = threePeople()
    val before = peopleIn(ours)

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      cut()
      erase(ours, Seq(Anna), control = control)
    })

    val failed = notErased(outcome)
    failed.failure shouldBe FailureClass.Transient
    ends shouldBe Seq(endedUntold(failed.run))
    database.run(Runs.find(_, failed.run)) shouldBe None
    peopleIn(ours) shouldBe before
    holderOf(ours) shouldBe None

    // With its control plane whole, the next erasure takes its leases at once.
    erased(erase(ours, Seq(Anna))).erased.map(_.rows) shouldBe Rows
  }

  test(
    "an erasure cut off from its control plane with its leases alone deletes nothing, and its " +
      "leases run out for the next"
  ) {
    val ours = threePeople()

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      erase(ours, Seq(Anna), erasingAt(ErasurePoint.WithItsLeases)(_ => cut()), control = control)
    })

    val failed = notErased(outcome)
    failed.failure shouldBe FailureClass.Transient
    ends shouldBe Seq(endedUntold(failed.run))
    // The control plane has it as a process that died left it.
    deadErasureOf(ours) shouldBe failed.run
    recovers(ours, failed.run, Left(0, 0), sourceFirst = true)
  }

  test(
    "an erasure cut off from its control plane once it has deleted from Silver deletes from " +
      "no other table, which it cannot say that it looks at, and the next deletes the rest"
  ) {
    val ours = threePeople()

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      erase(ours, Seq(Anna), erasingAt(ErasurePoint.AfterSilver)(_ => cut()), control = control)
    })

    val failed = notErased(outcome)
    failed.failure shouldBe FailureClass.Transient
    ends shouldBe Seq(endedUntold(failed.run))
    deadErasureOf(ours) shouldBe failed.run
    recovers(ours, failed.run, Left(1, 1), sourceFirst = true)
  }

  test(
    "an erasure cut off from its control plane once it has deleted from every table does not " +
      "know how it ended, and the next says what its commits say"
  ) {
    val ours = threePeople()

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      erase(ours, Seq(Anna), erasingAt(ErasurePoint.AfterItsDeletes)(_ => cut()), control = control)
    })

    val failed = notErased(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should include(
      s"the run ${failed.run} could not learn whether the transaction that ends it was committed"
    )
    ends shouldBe Seq(endedUntold(failed.run, outcome = "unknown"))
    deadErasureOf(ours) shouldBe failed.run
    recovers(ours, failed.run, Left(3, 3), sourceFirst = false)
  }

  test(
    "an erasure cut off from its control plane while it deletes from Bronze, past the time of " +
      "its leases, stops, commits nothing there, and says that it lost its lease"
  ) {
    val ours = threePeople()
    val hold = new AtomicReference[HeldTasks.Hold]

    // Once it has deleted from Silver, every task of a job of its run waits where it starts.
    // Its control plane is cut when the first of them waits: it has said by then that it looks
    // at Bronze. Nothing ends them but the run that loses its lease.
    val hooks = erasingAt(ErasurePoint.AfterSilver) { _ =>
      val held = HeldTasks.hold(RunJobs.TagPrefix)
      hold.set(held)
      Future(if (held.awaitHeld(2.minutes)) cut()): Unit
    }
    val (outcome, ends) =
      try
        CapturedLogs.endsOf(throughTheProxy() { control =>
          // With leases short enough for their count to run out within seconds.
          erase(ours, Seq(Anna), hooks, control = control, leases = LeaseTiming(12.seconds))
        })
      finally Option(hold.get).foreach(_.letGo())

    val failed = notErased(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should (include(s"the run ${failed.run} lost a lease that it held") and
      include("it was not renewed in time") and
      include("an erasure that is asked for again, with the same keys, deletes it"))
    withClue("no task of its run waited: ")(hold.get.awaitHeld(1.second) shouldBe true)
    ends shouldBe Seq(endedUntold(failed.run))
    deadErasureOf(ours) shouldBe failed.run
    // It had said that it looks at Bronze, and no commit of it is there.
    recovers(ours, failed.run, Left(2, 1), sourceFirst = true)
  }
}
