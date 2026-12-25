package lakehouse.ingestion.it.expiry

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{ExpiryPoint, RunEnded}
import lakehouse.ingestion.engine.control.{Leases, Runs}
import lakehouse.ingestion.engine.expiry.Expirations
import lakehouse.ingestion.it.ingestion.ProxiedIngestionSuite
import lakehouse.ingestion.it.support.CapturedLogs
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * An expiry of a quarantine whose control plane does not answer, and one that outlived its
 * lease (ADR-0035; discovery §20, P12.8). They are the two faults of an expiry that the tests
 * of an erasure alone held, which goes through the same code of the lease and of the commit
 * held to an epoch. What is pinned here is what an expiry ends as in each: `expire-quarantine`
 * says the message of a run that failed, and exits by its class, with 3 for every one of
 * these, which may pass.
 *
 * The control plane is cut for real, as `ErasureControlPlaneFaultSpec` cuts it: the expiry
 * reaches it through a proxy, and the suite, and every other run of a test, directly. The store
 * that takes the versions of the tables is reached another way, which stays whole.
 *
 * '''What an expiry cut off from its control plane deletes.''' What it had said there that it
 * looks at, and so its quarantine, once it has got that far: its commit is held to the epoch
 * of its lease by the LogStore, and the next expiry looks for it in the log of the table and
 * says what it finds. It cannot say how it ended, and says that.
 *
 * '''An expiry that outlived its lease''' is a process that was stopped for longer than its
 * lease lasts. A compaction of its quarantine takes the lease meanwhile, which ends the expiry
 * in the control plane and announces the epoch after its own. The expiry comes back to delete,
 * and its commit is refused by the LogStore, by its epoch: the records stay, for the next
 * expiry, which says of the one that was ended that it deleted nothing.
 */
final class ExpirationControlPlaneFaultSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with ExpirySuite
    with ProxiedIngestionSuite {

  // An expiry that cannot reach its control plane gives up within seconds, and not a minute.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 6.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  /** How the line that ends the log of a run that has no row that it learned says it ended. */
  private def endedUntold(run: RunId, outcome: String = "failure"): (String, Map[String, String]) =
    run.toString -> Map(RunEnded.Outcome -> outcome, RunEnded.ErrorClass -> "transient")

  private def endedWell(run: RunId): (String, Map[String, String]) =
    run.toString -> Map(RunEnded.Outcome -> "success", RunEnded.Status -> "SUCCEEDED")

  /** The run that the control plane has as one that died: running, with the lease of `table`. */
  private def deadExpiryOf(table: TableLocation): RunId = {
    val dead = holderOf(table).value
    runOf(dead).status shouldBe RunStatus.Running
    dead
  }

  /** What an expiry that could not learn how it ended says, whatever kept it from learning. */
  private def didNotLearn(failed: Expirations.Outcome.Failed): Unit = {
    failed.failure shouldBe FailureClass.Transient
    failed.message should (startWith(
      s"the run ${failed.run} could not learn whether the transaction that ends it was " +
        "committed: the run could not go on with its control plane: "
    ) and include("its budget of retries (retries.budget, 6s) is spent") and endWith(
      ". What happened is in the control plane: its run is either ended, or running with its " +
        "lease running out. What it deleted, if anything, is said by its commit in the log of " +
        "its table"
    )): Unit
  }

  /**
   * The next expiry, once the lease of `dead` has run out: it ends `dead`, says that its commit
   * deleted the two records that were old enough, and has nothing left to delete.
   */
  private def nextSaysItsCommit(of: Source, table: TableLocation, dead: RunId, at: Long): Unit = {
    deadExpiryOf(table) shouldBe dead
    (versionAt(table), quarantinedOf(of).map(_._2)) shouldBe ((at, Seq("f3.csv")))
    deletionsOf(dead).loneElement.result shouldBe None
    runsOut(leaseOf(table))

    val next = expired(expiry(of))

    runOf(dead).status shouldBe RunStatus.Abandoned
    val found = deletionsOf(dead).loneElement.result.value
    (
      found.foundBy,
      found.deleted.delete.map(d => d.version -> d.rows),
      found.deleted.purge
    ) shouldBe
      ((Some(next.run), Some((at, 2L)), None))
    next.expired.value.deleted shouldBe Deleted.Nothing
    (versionAt(table), holderOf(table)) shouldBe ((at, None))
    assertLedger(of)
  }

  test(
    "an expiry that cannot reach its control plane as it starts fails as one that may pass, " +
      "deletes nothing, and leaves nothing there"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    val before = versionAt(table)

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      cut()
      expiry(orders, control = control)
    })

    val failed = notExpired(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should (startWith("the run could not go on with its control plane: ") and
      endWith("and its budget of retries (retries.budget, 6s) is spent"))
    ends shouldBe Seq(endedUntold(failed.run))
    database.run(Runs.find(_, failed.run)) shouldBe None
    (versionAt(table), holderOf(table)) shouldBe ((before, None))
    quarantinedOf(orders) should have size 3

    // With its control plane whole, the next expiry takes its lease at once.
    expired(expiry(orders)).expired.value.deleted.delete.value.rows shouldBe 2L
  }

  test(
    "an expiry cut off from its control plane before it deletes, having said there that it " +
      "looks at its quarantine, deletes, cannot learn how it ended, and the next says what " +
      "its commit says"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    val before = versionAt(table)

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      expiry(orders, hooks = expiringAt(ExpiryPoint.BeforeItsDelete)(_ => cut()), control = control)
    })

    val failed = notExpired(outcome)
    didNotLearn(failed)
    ends shouldBe Seq(endedUntold(failed.run, outcome = "unknown"))
    nextSaysItsCommit(orders, table, failed.run, at = before + 1)
  }

  test(
    "an expiry cut off from its control plane at the transaction that ends it does not know " +
      "how it ended, and the next says what its commit says"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    val before = versionAt(table)

    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      expiry(orders, hooks = expiringAt(ExpiryPoint.AfterItsDelete)(_ => cut()), control = control)
    })

    val failed = notExpired(outcome)
    didNotLearn(failed)
    ends shouldBe Seq(endedUntold(failed.run, outcome = "unknown"))
    nextSaysItsCommit(orders, table, failed.run, at = before + 1)
  }

  // ---------------------------------------------------------------------------------------------
  // An expiry that outlived its lease
  // ---------------------------------------------------------------------------------------------

  /** The lease of the quarantine runs out, and a compaction of it takes it and ends. */
  private def takenByACompaction(of: Source, table: TableLocation): RunId = {
    runsOut(leaseOf(table))
    compacted(elsewhere { session =>
      compactionsOn(session).compact(of, versionOf(of), Layer.Bronze, quarantine = true)
    }).run
  }

  /**
   * What an expiry whose commit of `version` was refused by its epoch ends as, and what is left
   * of it: the run that the compaction `by` ended, with no commit, which the next expiry says.
   */
  private def refusedByItsEpoch(
      outcome: Expirations.Outcome,
      ends: Seq[(String, Map[String, String])],
      of: Source,
      table: TableLocation,
      by: RunId,
      version: Long
  ): Unit = {
    val lost = notExpired(outcome)
    val key = leaseOf(table)
    val inForce = database.run(Leases.find(_, key)).value.epoch
    val uri = key.value.stripPrefix("compaction:")
    lost.failure shouldBe FailureClass.Transient
    lost.message shouldBe
      s"the run ${lost.run} lost the lease of ${key.value}: version $version of $uri was not " +
      s"committed: the writer commits under epoch ${inForce - 1} of ${key.value}, and the " +
      s"epoch in force is $inForce. The writer has lost its turn, and no commit of it will be " +
      "taken. The run that holds the lease goes on with the table"
    ends shouldBe Seq(endedWell(by), endedUntold(lost.run))
    // The compaction ended it, and no commit of it is in the table: the records are there.
    runOf(lost.run).status shouldBe RunStatus.Abandoned
    deletionsOf(lost.run).loneElement.result shouldBe None
    quarantinedOf(of) should have size 3
    holderOf(table) shouldBe None
    val before = versionAt(table)

    val next = expired(expiry(of))

    // The next expiry says of it that it deleted nothing, and deletes what it left.
    val found = deletionsOf(lost.run).loneElement.result.value
    (found.deleted, found.foundBy) shouldBe ((Deleted.Nothing, Some(next.run)))
    next.expired.value.deleted.delete.map(d => d.version -> d.rows) shouldBe Some((before + 1, 2L))
    quarantinedOf(of).map(_._2) shouldBe Seq("f3.csv")
    assertLedger(of)
  }

  test(
    "an expiry that outlived its lease, which a compaction took, comes back to delete: its " +
      "commit is refused by its epoch, and the records are left for the next"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    var taken = Option.empty[(RunId, Long)]

    // As a process that is stopped, before its delete, for longer than its lease lasts.
    val (outcome, ends) = CapturedLogs.endsOf {
      expiry(
        orders,
        hooks = expiringAt(ExpiryPoint.BeforeItsDelete) { start =>
          deadExpiryOf(table) shouldBe start.id
          val by = takenByACompaction(orders, table)
          taken = Some(by -> versionAt(table))
        }
      )
    }

    val (by, compactedAt) = taken.value
    refusedByItsEpoch(outcome, ends, orders, table, by, version = compactedAt + 1)
    // It asked for the version after the one that the compaction made, and no version is its own.
    versionAt(table) shouldBe compactedAt + 1
  }

  test(
    "an expiry that outlived its lease inside its commit has the commit refused as it asks " +
      "for its version, which the compaction that took its lease has made"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    val before = versionAt(table)
    var taken = Option.empty[(RunId, Long)]

    // Stopped where its commit is about to ask the store for its version.
    HookedLogStore.runAt(LogPoint.BeforeInsert, times = 1)(inTheLogOf(table.uri)) { _ =>
      val by = takenByACompaction(orders, table)
      taken = Some(by -> versionAt(table))
    }
    val (outcome, ends) =
      try CapturedLogs.endsOf(expiry(orders))
      finally HookedLogStore.disarm()

    val (by, compactedAt) = taken.value
    // The version that the expiry asks for is the one that the compaction took meanwhile: it
    // is refused by its epoch, and not as a commit that lost its version to another.
    compactedAt shouldBe before + 1
    refusedByItsEpoch(outcome, ends, orders, table, by, version = before + 1)
  }
}
