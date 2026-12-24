package lakehouse.ingestion.it.ingestion

import java.util.UUID

import scala.util.Using

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.EpochAlignment.{Aligned, Fate}
import lakehouse.ingestion.engine.control.{EpochAlignment, LeasedRun, Leases}
import lakehouse.ingestion.it.compaction.CompactionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import lakehouse.ingestion.it.support.{CoordinationSchema, CoordinationStores, TakenAtItsWord}
import lakehouse.ingestion.logstore.coordination.{
  EpochInForce,
  MaintenanceRequest,
  PostgresRegistryMaintenance,
  WriterEpoch
}
import lakehouse.ingestion.logstore.{CommitContext, EpochNotInForceException, WriterEpochs}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What is done about the epochs that the coordination store remembers of another control plane,
 * and that no writer of before comes back through it (ADR-0036; discovery §17, P12.6).
 *
 * A control plane that is made anew numbers the epochs of its leases from 1, and the store has
 * later ones in force: every run is refused. The writers that matter here are those that the
 * control plane of now cannot see: one that held a lease in the control plane of before, and
 * was stopped inside a commit; and one of this control plane that took its lease, was stopped
 * before it announced its epoch, and lost the lease meanwhile. Whatever mends the refusal is
 * to leave both refused.
 *
 * The writer that comes back is its commit alone, under the epoch that it held: a write of
 * Delta through the LogStore, held to that epoch, as the commit of a run is.
 */
final class EpochAlignmentSpec extends AnyFunSuite with Matchers with CompactionSuite {

  private def conf = spark.sessionState.newHadoopConf()

  /** The run of the control plane of before that holds the epochs that it left in the store. */
  private val writerOfBefore = UUID.randomUUID()

  /** The epochs of a key, as the control plane of before left them in the store. */
  private def rememberedOfAnother(key: LeaseKey, epoch: Long): Unit =
    WriterEpochs.announce(conf, WriterEpoch(key.value, epoch), writerOfBefore) shouldBe
      EpochInForce(epoch, Some(writerOfBefore)): Unit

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

  /** What an operator does about the keys whose runs are refused: one, or all that there are. */
  private def aligned(only: Option[LeaseKey]): Seq[Aligned] =
    EpochAlignment.align(database, maintenance, asked, only)(_ => ())

  private def alignedOf(key: LeaseKey): Fate = aligned(Some(key)).map(_.fate) match {
    case Seq(fate) => fate
    case other => fail(s"the store has not one epoch of $key: $other")
  }

  /** The rows of the maintenance log of a key: who, why, the epoch and what it was raised from. */
  private def loggedOf(key: LeaseKey): Seq[Seq[String]] =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      query(
        c,
        "SELECT operation, requested_by, reason, detail ->> 'epoch', " +
          "detail ->> 'numbered_from', table_uri IS NULL " +
          "FROM delta_coordination.maintenance_log WHERE epoch_key = ? ORDER BY entry_id",
        key.value
      )
    }

  private var tables = 0

  /**
   * A commit of the writer `as`, which holds `epoch` of `key`, to a table of its own: what the
   * LogStore refused it with, or none, if the commit was taken.
   */
  private def commitUnder(
      key: LeaseKey,
      epoch: Long,
      as: UUID = writerOfBefore
  ): Option[EpochNotInForceException] = {
    tables += 1
    val path = tablePath(s"of-a-writer-of-before-$tables")
    val held = CommitContext.forRun(as, WriterEpoch(key.value, epoch))
    try {
      held.attribute(spark.range(3).write.format("delta").mode("append").save(path))
      None
    } catch {
      case e: Exception =>
        Iterator
          .iterate[Throwable](e)(_.getCause)
          .takeWhile(_ != null)
          .take(12)
          .collectFirst { case refused: EpochNotInForceException => refused }
          .orElse(throw e)
    }
  }

  private def refusedForGood(outcome: Outcome, key: LeaseKey, inForce: Long): Unit =
    outcome match {
      case Outcome.Failed(_, failure, message) =>
        failure shouldBe FailureClass.Permanent
        message should include(s"has the epoch $inForce in force for $key"): Unit
      case other => fail(s"the run was not refused: $other")
    }

  private def epochOfTheLease(key: LeaseKey): Long =
    database.run(c => Leases.find(c, key)).value.epoch

  /** A run of `of` that takes its lease and is stopped there, with its lease in force. */
  private def stoppedWithItsLease(of: Source): LeasedRun = {
    val run = LeasedRun.open(database, starting(of), versionOf(of), timing, TakenAtItsWord).value
    run.close()
    run
  }

  private def sourceWithAFile(): (Source, LeaseKey) = {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    orders -> LeaseKey.of(orders.id, Layer.Bronze)
  }

  test(
    "a writer of the control plane of before, stopped inside a commit, is refused when the " +
      "epochs of this one come to the number of its own"
  ) {
    val (orders, key) = sourceWithAFile()
    // The control plane of before had the lease at 3, and the writer that held it is stopped
    // inside a commit. This control plane was made anew over the store: its lease is at none.
    rememberedOfAnother(key, 3)
    commitUnder(key, 3) shouldBe None
    refusedForGood(launch(orders), key, inForce = 3)

    alignedOf(key) shouldBe Fate.Raised(from = 1)

    epochOfTheLease(key) shouldBe 3L
    loggedOf(key) shouldBe Seq(
      Seq("align_epochs", asked.requestedBy, asked.reason, "3", "1", "t")
    )
    // The source goes on, run after run, each with the epoch after the one before: the first
    // with the one after that of the writer of before, and never with its own.
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    epochOfTheLease(key) shouldBe 4L
    drop(orders, "b.csv", "id\n2\n", later)
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    // The writer of before wakes up, and its commit is taken by nobody: whichever epoch this
    // control plane has come to, it is not the one that the writer holds.
    val refused = commitUnder(key, 3)
    refused.map(_.epoch) shouldBe Some(WriterEpoch(key.value, 3))
    refused.flatMap(_.inForce).value should be > 3L
    assertLedger(orders)
  }

  test(
    "a writer that took its lease and was stopped before it announced its epoch, and lost " +
      "the lease meanwhile, is refused when it announces it"
  ) {
    val (orders, key) = sourceWithAFile()
    rememberedOfAnother(key, 9)
    // A run of this control plane takes the lease, at its first epoch, and is stopped before
    // it says so to the store.
    val stopped = stoppedWithItsLease(orders)
    val held = stopped.epoch.value
    runsOut(key)
    // Another takes the lease over, and is refused for the epochs of before.
    refusedForGood(launch(orders), key, inForce = 9)
    runOf(stopped.start.id).status shouldBe RunStatus.Abandoned
    epochOfTheLease(key) should be > held

    alignedOf(key) shouldBe Fate.Raised(from = held + 1)

    // The one that was stopped wakes up and announces the epoch that it took: a later one is
    // in force, and it commits nothing.
    val late = stopped.start.id.uuid
    WriterEpochs.announce(conf, WriterEpoch(key.value, held), late) shouldBe
      EpochInForce(9L, Some(writerOfBefore))
    commitUnder(key, held, as = late).map(_.epoch) shouldBe Some(WriterEpoch(key.value, held))
    // And the source goes on, from the epoch after those of before.
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    epochOfTheLease(key) shouldBe 10L
    assertLedger(orders)
  }

  /** Refused for the epoch in force, whose number is its own and whose writer is another. */
  private def refusedForItsNumber(outcome: Outcome, key: LeaseKey, inForce: Long, of: UUID): Unit =
    outcome match {
      case Outcome.Failed(_, failure, message) =>
        failure shouldBe FailureClass.Permanent
        message should include(
          s"has the epoch $inForce in force for $key, as the epoch of another writer (the " +
            s"run $of, which announced it), and this run holds its lease under the same number"
        )
        message should include("the next run of the source takes the epoch after it")
        message should not include "align-epochs": Unit
      case other => fail(s"the run was not refused: $other")
    }

  test(
    "the runs of a control plane that nobody aligned, refused one after another, never come " +
      "to hold the epoch of a writer of before while it may still commit"
  ) {
    val (orders, key) = sourceWithAFile()
    rememberedOfAnother(key, 3)
    commitUnder(key, 3) shouldBe None
    // Each run that is refused took the lease at the epoch after the one before: 1, and 2.
    refusedForGood(launch(orders), key, inForce = 3)
    refusedForGood(launch(orders), key, inForce = 3)

    // The third takes it at 3, the number of the writer of before: an epoch is of the run
    // that announced it, and this one is refused as those before it, with nothing read.
    val third = launch(orders)
    refusedForItsNumber(third, key, inForce = 3, of = writerOfBefore)
    epochOfTheLease(key) shouldBe 3L
    batchesOf(orders) shouldBe empty
    holderOf(orders) shouldBe None
    // Had it gone on all the same, the store would take no commit of it.
    val refused = commitUnder(key, 3, as = third.run.uuid).value
    (refused.epoch, refused.inForce) shouldBe ((WriterEpoch(key.value, 3), Some(3L)))
    refused.ofAnotherWriter shouldBe Some(Some(writerOfBefore))
    // And the writer of before is the one in turn until a later epoch is announced.
    commitUnder(key, 3) shouldBe None
    // Nothing is left to raise, and nothing is recorded.
    alignedOf(key) shouldBe Fate.AlreadyThere(at = 3)
    loggedOf(key) shouldBe empty

    // The fourth takes the epoch after those of before, and goes on: from its announcement
    // the writer of before commits nothing.
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    epochOfTheLease(key) shouldBe 4L
    commitUnder(key, 3).flatMap(_.inForce) shouldBe Some(4L)
    assertLedger(orders)
  }

  test(
    "a writer of before that took the epoch after the one in force, and had not announced " +
      "it, is never in turn beside the run of after that takes the same number"
  ) {
    // The run of after announces first: the writer of before is told whose the epoch is.
    val (orders, key) = sourceWithAFile()
    rememberedOfAnother(key, 3)
    refusedForGood(launch(orders), key, inForce = 3)
    alignedOf(key) shouldBe Fate.Raised(from = 1)
    val stalled = UUID.randomUUID()
    val first = ingested(launch(orders))
    epochOfTheLease(key) shouldBe 4L
    WriterEpochs.announce(conf, WriterEpoch(key.value, 4), stalled) shouldBe
      EpochInForce(4L, Some(first.run.uuid))
    commitUnder(key, 4, as = stalled).value.ofAnotherWriter shouldBe Some(Some(first.run.uuid))
    assertLedger(orders)

    // The writer of before announces first: the run of after that takes its number is
    // refused, and the one after that run shuts the writer out.
    val (returns, other) = sourceWithAFile()
    rememberedOfAnother(other, 3)
    refusedForGood(launch(returns), other, inForce = 3)
    alignedOf(other) shouldBe Fate.Raised(from = 1)
    WriterEpochs.announce(conf, WriterEpoch(other.value, 4), stalled) shouldBe
      EpochInForce(4L, Some(stalled))
    commitUnder(other, 4, as = stalled) shouldBe None
    refusedForItsNumber(launch(returns), other, inForce = 4, of = stalled)
    batchesOf(returns) shouldBe empty
    ingested(launch(returns)).batch shouldBe batchId(returns, 1)
    epochOfTheLease(other) shouldBe 5L
    commitUnder(other, 4, as = stalled).flatMap(_.inForce) shouldBe Some(5L)
    assertLedger(returns)
  }

  test("an epoch that was announced before the store kept who announces one is of no run") {
    val (orders, key) = sourceWithAFile()
    // As V7 leaves the epoch of a key that a run of before the migration announced.
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      Using.resource(
        c.prepareStatement(
          "INSERT INTO delta_coordination.writer_epoch (epoch_key, epoch) VALUES (?, 1)"
        )
      ) { statement =>
        statement.setString(1, key.value)
        statement.executeUpdate() shouldBe 1
      }
    }

    // The control plane was made anew as well: its first run takes the same number.
    launch(orders) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) =>
        message should include(
          s"has the epoch 1 in force for $key, as the epoch of another writer (which " +
            "announced it before the store kept who announces one), and this run holds " +
            "its lease under the same number"
        )
      case other => fail(s"the run was not refused: $other")
    }
    batchesOf(orders) shouldBe empty

    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    epochOfTheLease(key) shouldBe 2L
    assertLedger(orders)
  }

  test(
    "a run whose lease ran out, and was raised under it to the epoch of a writer of before, " +
      "commits nothing under that epoch"
  ) {
    val (orders, key) = sourceWithAFile()
    rememberedOfAnother(key, 5)
    // A run of this control plane holds the lease at its first epoch, and is stopped; its
    // lease runs out, and an operator aligns the key: the row keeps the run that it had.
    val stopped = stoppedWithItsLease(orders)
    val itsRun = stopped.start.id.uuid
    runsOut(key)
    alignedOf(key) shouldBe Fate.Raised(from = 1)
    epochOfTheLease(key) shouldBe 5L
    holderOf(orders) shouldBe Some(stopped.start.id)

    // It wakes up and takes the epoch of its row for its own, as a run that asks for the
    // leases that it holds does: the number is that of the writer of before, and the epoch
    // is not its own, at its announcement or at a commit.
    WriterEpochs.announce(conf, WriterEpoch(key.value, 5), itsRun) shouldBe
      EpochInForce(5L, Some(writerOfBefore))
    commitUnder(key, 5, as = itsRun).value.ofAnotherWriter shouldBe Some(Some(writerOfBefore))
    commitUnder(key, 1, as = itsRun).flatMap(_.inForce) shouldBe Some(5L)
    commitUnder(key, 5) shouldBe None

    // The next run takes the lease over, at the epoch after those of before.
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    epochOfTheLease(key) shouldBe 6L
    runOf(stopped.start.id).status shouldBe RunStatus.Abandoned
    commitUnder(key, 5).flatMap(_.inForce) shouldBe Some(6L)
    assertLedger(orders)
  }

  test(
    "an epoch is never lowered: a lease at the epoch in force, or beyond it, is left as it " +
      "is, and nothing is recorded"
  ) {
    val (orders, key) = sourceWithAFile()
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    // The store has the epoch of the last run of the source, as it does day after day.
    alignedOf(key) shouldBe Fate.AlreadyThere(at = 1)
    // And then an earlier one than the lease: a run took the lease and announced nothing.
    stoppedWithItsLease(orders).epoch.value shouldBe 2L
    runsOut(key)

    aligned(Some(key)) shouldBe Seq(
      Aligned(WriterEpoch(key.value, 1), Fate.AlreadyThere(at = 2))
    )

    epochOfTheLease(key) shouldBe 2L
    loggedOf(key) shouldBe empty
    // A key that the store has no epoch of is not looked at.
    aligned(Some(LeaseKey.of(orders.id, Layer.Silver))) shouldBe empty
  }

  test("a lease that is held is left at its epoch, and is raised once it has run out") {
    val (orders, key) = sourceWithAFile()
    rememberedOfAnother(key, 7)
    val holder = stoppedWithItsLease(orders)

    alignedOf(key) match {
      case Fate.Held(by) => by.run shouldBe holder.start.id
      case other => fail(s"the lease was not left to its holder: $other")
    }

    epochOfTheLease(key) shouldBe 1L
    loggedOf(key) shouldBe empty
    holderOf(orders) shouldBe Some(holder.start.id)

    runsOut(key)
    alignedOf(key) shouldBe Fate.Raised(from = 1)
    epochOfTheLease(key) shouldBe 7L
    loggedOf(key).map(_.drop(3)) shouldBe Seq(Seq("7", "1", "t"))
    // The run that takes the lease over ends the one that held it, and is in turn.
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    epochOfTheLease(key) shouldBe 8L
    assertLedger(orders)
  }

  test(
    "every key that the store has an epoch of is aligned at once: of a source, of a " +
      "backfill and of the compaction of a table, but for the lease that is held and the " +
      "key that is of no lease"
  ) {
    val (orders, key) = sourceWithAFile()
    val (held, heldKey) = sourceWithAFile()
    val backfill =
      LeaseKey.backfill(orders.id, Layer.Bronze, BackfillId.parse("the-first-quarter").value)
    val compaction = LeaseKey.compaction(s"file:/lake/bronze/${orders.id}").value
    val ofNoLease = s"of-another-application-${UUID.randomUUID()}"
    rememberedOfAnother(key, 4)
    rememberedOfAnother(heldKey, 5)
    rememberedOfAnother(backfill, 2)
    rememberedOfAnother(compaction, 6)
    WriterEpochs.announce(conf, WriterEpoch(ofNoLease, 3), writerOfBefore).epoch shouldBe 3L
    val holder = stoppedWithItsLease(held)

    val fates = aligned(None).map(each => each.inForce -> each.fate).toMap

    // No run had asked for the lease of the backfill or of the compaction: each has its row
    // now, for its first run to take the epoch after those of before.
    fates(WriterEpoch(key.value, 4)) shouldBe Fate.Raised(from = 0)
    fates(WriterEpoch(backfill.value, 2)) shouldBe Fate.Raised(from = 0)
    fates(WriterEpoch(compaction.value, 6)) shouldBe Fate.Raised(from = 0)
    fates(WriterEpoch(heldKey.value, 5)) should matchPattern {
      case Fate.Held(by: Leases.Holder) if by.run == holder.start.id =>
    }
    fates(WriterEpoch(ofNoLease, 3)) shouldBe a[Fate.OfNoLease]
    Seq(key, backfill, compaction, heldKey).map(epochOfTheLease) shouldBe Seq(4L, 2L, 6L, 1L)
    Seq(key, backfill, compaction, heldKey).map(loggedOf(_).map(_.drop(3))) shouldBe Seq(
      Seq(Seq("4", "0", "t")),
      Seq(Seq("2", "0", "t")),
      Seq(Seq("6", "0", "t")),
      Nil
    )
    // Asked again, it finds each as it left it, and the one that was held once it has run out.
    runsOut(heldKey)
    val again = aligned(None).map(each => each.inForce.key -> each.fate).toMap
    again(key.value) shouldBe Fate.AlreadyThere(at = 4)
    again(heldKey.value) shouldBe Fate.Raised(from = 1)
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    ingested(launch(held)).batch shouldBe batchId(held, 1)
    Seq(key, heldKey).map(epochOfTheLease) shouldBe Seq(5L, 6L)
  }

  test("a lease is not raised unless its row of the maintenance log is written") {
    val (orders, key) = sourceWithAFile()
    rememberedOfAnother(key, 5)
    // As a role that reads the epochs and may not write the log: that of the commit path.
    val failure = Using.resource(
      new PostgresRegistryMaintenance(
        CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)
      )
    ) { unrecorded =>
      intercept[java.io.IOException] {
        EpochAlignment.align(database, unrecorded, asked, Some(key))(_ => ())
      }
    }

    Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .map(_.getMessage)
      .mkString(" | ") should include("permission denied")
    database.run(c => Leases.find(c, key)).map(_.epoch) shouldBe None
    loggedOf(key) shouldBe empty
    refusedForGood(launch(orders), key, inForce = 5)
  }
}
