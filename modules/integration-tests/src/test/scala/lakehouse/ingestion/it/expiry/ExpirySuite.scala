package lakehouse.ingestion.it.expiry

import java.time.Instant

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{ExpiryPoint, FaultHooks, FaultPoint}
import lakehouse.ingestion.engine.control.{ControlDatabase, Deletions}
import lakehouse.ingestion.engine.expiry.Expirations
import lakehouse.ingestion.it.vacuum.VacuumSuite
import org.apache.spark.sql.SparkSession
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the suites of the expiry of a quarantine share (ADR-0035): an expiry of a source, with
 * what it does at a point of its own, and a source whose quarantine has records that are old
 * enough to be deleted and one that is not.
 */
trait ExpirySuite extends VacuumSuite { this: TestSuite with Matchers =>

  /**
   * @param control the control plane that the expiry reaches: that of the suite, or the one
   *   that a test cuts
   */
  protected def expirationsOn(
      session: SparkSession = spark,
      hooks: FaultHooks = FaultHooks.Off,
      control: ControlDatabase = database
  ): Expirations = new Expirations(control, session, lakeRoot, timing, retries, hooks)

  /** Hooks that do `action` when an expiry reaches `where`, and nothing anywhere else. */
  protected def expiringAt(where: ExpiryPoint)(action: RunStart => Unit): FaultHooks =
    new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def expiring(point: ExpiryPoint, run: RunStart): Unit =
        if (point == where) action(run)
    }

  protected def expiry(
      of: Source,
      layer: Layer = Layer.Bronze,
      hooks: FaultHooks = FaultHooks.Off,
      control: ControlDatabase = database
  ): Expirations.Outcome =
    expirationsOn(hooks = hooks, control = control).expire(of, versionOf(of), layer)

  protected def expired(outcome: Expirations.Outcome): Expirations.Outcome.Done = outcome match {
    case done: Expirations.Outcome.Done => done
    case other => fail(s"nothing expired: $other")
  }

  protected def notExpired(outcome: Expirations.Outcome): Expirations.Outcome.Failed =
    outcome match {
      case failed: Expirations.Outcome.Failed => failed
      case other => fail(s"the expiry did not fail: $other")
    }

  protected def deletionsOf(run: RunId): Seq[Deletions.Record] = database.run(Deletions.of(_, run))

  /** A record that a source rejects, in a file with a row that it takes. */
  protected def withARejected(n: Int): String = s"id,name\n$n,a\n9$n,b,one value too many\n"

  /** A moment ago, by the clock of the machine: when a batch that is written now reads. */
  protected def justNow: Instant = Instant.now().minusSeconds(3600)

  /**
   * A source whose quarantine has a record of each of three batches, each in a file of its
   * own: two that were rejected in November 2026, and one that was rejected just now.
   */
  protected def rejecting(): Source = {
    val orders = fileSource(rejected = Some("0.9"))
    toBronze(orders, "f1.csv", withARejected(1))
    toBronze(orders, "f2.csv", withARejected(2), later)
    toBronze(orders, "f3.csv", withARejected(3), justNow)
    quarantinedOf(orders).map(_._2) shouldBe Seq("f1.csv", "f2.csv", "f3.csv")
    orders
  }
}
