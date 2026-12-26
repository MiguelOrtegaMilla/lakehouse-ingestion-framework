package lakehouse.ingestion.it.erasure

import java.util.UUID

import scala.annotation.tailrec
import scala.concurrent.{Await, Future}
import scala.concurrent.duration._
import scala.util.Using

import eu.rekawek.toxiproxy.model.ToxicDirection
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.EpochAlignment.Fate
import lakehouse.ingestion.engine.control.{EpochAlignment, LeasedRun, Leases}
import lakehouse.ingestion.it.ingestion.ProxiedIngestionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import lakehouse.ingestion.it.support.{CapturedLogs, CoordinationSchema, CoordinationStores}
import lakehouse.ingestion.logstore.WriterEpochs
import lakehouse.ingestion.logstore.coordination.{
  EpochInForce,
  MaintenanceRequest,
  PostgresRegistryMaintenance,
  WriterEpoch
}
import org.apache.logging.log4j.Level
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * An erasure that is told again what its opening did, with the epoch of one of its leases
 * raised under it meanwhile (ADR-0036 §4; discovery §20, P12.8): from the command of an
 * operator to the announcement that the coordination store refuses, with nothing done by hand.
 *
 * The transaction that takes the leases of a run may be committed with its answer lost. The
 * run asks again, and is told what that transaction did (`LeasedRun.open`): its own lease
 * under the epoch that its row has, and the lease of each of its tables under the epoch that
 * the row of that lease has now. `maintain-table align-epochs` raises the epoch of a lease that
 * has run out and leaves whose it is, so that a run that was cut off for longer than its lease
 * lasts, between its opening and its asking again, comes back to a lease of its own under a
 * number that it never took: the one that the store has in force for a writer of the control
 * plane of before.
 *
 * What keeps the two from writing under one number is that an epoch is of the run that
 * announced it: the run announces the number that it was told, as every run does before it
 * asks a table anything, and the store refuses it. `EpochAlignmentSpec` holds that refusal
 * with the announcement made by hand; here it is an erasure that gets to it.
 *
 * The answer is lost as `LostAnswerSpec` loses one: the replies of the control plane are held
 * back, what the transaction writes is watched for on a path that the proxy does not touch, and
 * the proxy is cut once it is there, before the answer gets through.
 */
final class ErasureToldAgainSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with ErasureSuite
    with ProxiedIngestionSuite {

  import ErasureSuite._

  // Within which a run whose opening gave no answer asks again: longer than it is cut off for.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 30.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  /** How long each reply of the control plane is held back: the time there is to cut it off. */
  private val Held = 700.millis

  /** A control plane that waits for a reply for longer than one is held back. */
  private val Patient = Timeouts(connect = 5.seconds, statement = 2.seconds)

  private def conf = spark.sessionState.newHadoopConf()

  /** The run of the control plane of before that holds the epoch that it left in the store. */
  private val writerOfBefore = UUID.randomUUID()

  private lazy val maintenance = new PostgresRegistryMaintenance(
    CoordinationStores.settings(
      pg.jdbcUrl(CoordinationSchema.Database),
      pg,
      role = CoordinationSchema.MaintenanceRole
    )
  )

  override def afterAll(): Unit =
    try maintenance.close()
    finally super.afterAll()

  private val asked = MaintenanceRequest("an operator", "the control plane was made anew")

  /** The epoch that the store has in force for a key, and the run that announced it. */
  private def inForce(key: LeaseKey): Seq[Seq[String]] =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      query(
        c,
        "SELECT epoch::text, announced_by::text FROM delta_coordination.writer_epoch " +
          "WHERE epoch_key = ?",
        key.value
      )
    }

  @tailrec
  private def eventually(deadline: Deadline)(condition: => Boolean): Unit =
    if (!condition) {
      if (deadline.isOverdue()) fail("the condition did not become true in time")
      Thread.sleep(25)
      eventually(deadline)(condition)
    }

  test(
    "an erasure whose leases were taken with the answer lost, and the epoch of one raised " +
      "under it meanwhile, is told the raised number, announces it, and is refused: the " +
      "number is of a writer of before, and nothing is deleted under it"
  ) {
    val ours = threePeople()
    val people = peopleIn(ours)
    val versions = tablesOf(ours).map(versionAt)
    val ofBronze = leaseOf(bronze(ours))
    // What a control plane of before left in the store: a writer under a later epoch of the
    // lease of the table, which the control plane of now numbers from 1.
    WriterEpochs.announce(conf, WriterEpoch(ofBronze.value, 6), writerOfBefore) shouldBe
      EpochInForce(6, Some(writerOfBefore))

    // The replies of the control plane are held back. Once the leases of the erasure are
    // there, the erasure is cut off before it is told so, for longer than its lease of the
    // table lasts: the lease runs out, and an operator aligns its epoch with the store's.
    val held =
      proxied.faulty.toxics().latency("held-back-replies", ToxicDirection.DOWNSTREAM, Held.toMillis)
    val meanwhile = Future {
      try {
        eventually(90.seconds.fromNow)(holderOf(bronze(ours)).nonEmpty)
        cut()
        val holder = holderOf(bronze(ours)).value
        runsOut(ofBronze)
        val fates = EpochAlignment.align(database, maintenance, asked, Some(ofBronze))(_ => ())
        // Raised, and whose it is left as it was.
        (fates.map(_.fate), epochOf(ofBronze), holderOf(bronze(ours))) shouldBe
          ((Seq(Fate.Raised(from = 1)), 6L, Some(holder)))
        holder
      } finally {
        held.remove()
        whole()
      }
    }

    val (outcome, logged) = CapturedLogs.under(classOf[LeasedRun].getName, Level.INFO) {
      throughTheProxy(Patient)(control => erase(ours, Seq(Anna), control = control))
    }
    val holder = Await.result(meanwhile, 30.seconds)

    val refused = notErased(outcome)
    refused.run shouldBe holder
    // It asked again, and was told what its opening did.
    logged.map(_.message).filter(_.contains("it was given it, and the answer was lost")) shouldBe
      Seq(
        s"the run ${refused.run} holds the lease of ${LeaseKey.of(ours.id, Layer.Bronze)} " +
          "already: it was given it, and the answer was lost"
      )
    // The number that it was told is another writer's, and it is refused before it asks a
    // table anything.
    refused.failure shouldBe FailureClass.Permanent
    refused.message should (include(
      s"has the epoch 6 in force for $ofBronze, as the epoch of another writer (the run " +
        s"$writerOfBefore, which announced it), and this run holds its lease under the same number"
    ) and include("takes the epoch after it") and not include "align-epochs")
    inForce(ofBronze) shouldBe Seq(Seq("6", writerOfBefore.toString))
    (runOf(refused.run).status, deletionsOf(refused.run)) shouldBe ((RunStatus.Failed, Nil))
    runOf(refused.run).counts.retries.value should be >= 1
    (peopleIn(ours), tablesOf(ours).map(versionAt)) shouldBe ((people, versions))
    leasesOf(ours).map(key => database.run(Leases.find(_, key)).flatMap(_.holder)) shouldBe
      Seq.fill(5)(None)

    // The next erasure takes the epoch after it, which is its own: the writer of before is
    // out of turn from then on, and the person is deleted.
    val done = erased(erase(ours, Seq(Anna)))
    done.erased.map(_.rows) shouldBe Rows
    (epochOf(ofBronze), inForce(ofBronze)) shouldBe ((7L, Seq(Seq("7", done.run.toString))))
  }
}
