package lakehouse.ingestion.it.vacuum

import java.nio.file.Files

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{ControlSchema, SavedStates, SourceStates}
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.delta.{
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceState,
  SequenceStates
}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.Died
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.SparkSession
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A vacuum saves in its table the state of the sequences that write it (ADR-0037 §2), on real
 * files, real Delta on the coordinated LogStore and a real control plane: the state of a
 * sequence is in the commit of its last batch, which the checkpoint of the vacuum may have
 * Delta clean out of the log, and the table has it saved before the vacuum does anything else.
 *
 * What is saved is the state of the last batch that the table has of a sequence, as the commit
 * of that batch says it, and nothing where that commit is out of the log: never what the
 * control plane has of the sequence, which is its state now and not the one after that batch
 * in that table. It is saved once, never over a state that an action set meanwhile, and whether
 * or not the vacuum then deletes.
 */
final class StatesSavedByAVacuumSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with VacuumSuite {

  private lazy val states = new KernelSequenceStates(spark, delta)
  private lazy val controlPlane = database.run(ControlSchema.identity)

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the source was moved").toOption.get

  private def sequence(of: Source, layer: Layer = Layer.Bronze): TxnAppId =
    TxnAppId.of(of.id, layer)

  /** What the table of a source has saved of its sequence. */
  private def savedIn(of: Source, layer: Layer = Layer.Bronze): SequenceState = {
    val table = if (layer == Layer.Bronze) bronze(of) else silver(of)
    states.read(table, sequence(of, layer)) match {
      case Read.Saved(said) => said
      case other => fail(s"the table has no state saved of ${sequence(of, layer)}: $other")
    }
  }

  /** What the control plane has that the looks at a sequence found, in their order. */
  private def foundOf(of: Source, layer: Layer = Layer.Bronze): Seq[(String, String, String)] =
    asSuperuser { c =>
      query(
        c,
        "SELECT batch_seq::text, outcome, coalesce(taken_from, '-') FROM control.saved_state " +
          "WHERE txn_app_id = ? ORDER BY saved_state_id",
        sequence(of, layer).value
      ).map(row => (row.head, row(1), row(2)))
    }

  /** The commits that say a state and nothing else, as Kernel names their operation. */
  private def statesSaidIn(table: TableLocation): Seq[Long] =
    commitsOf(table).filter(_._2 == "Manual Update").map(_._1)

  private def checkpointsOf(table: TableLocation): Seq[String] =
    Using.resource(Files.list(logOf(table))) {
      _.iterator().asScala.map(_.getFileName.toString).filter(_.contains(".checkpoint")).toList
    }

  private def logOf(table: TableLocation) = directoryOf(table).resolve("_delta_log")

  /** A source of files with two batches in its table of Bronze. */
  private def twoBatches(table: Option[String] = None): Source = {
    val orders = fileSource(table = table)
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    orders
  }

  /**
   * Two sources that write one table of Silver, of which the first is then pointed at another
   * table, which is not there, and has its state reset: the action finds no table, and says
   * the state to the control plane alone (ADR-0037 §9). From then on the control plane has,
   * under the number of the last batch of the sequence, a state that never was the one after
   * that batch in the table that the source left.
   *
   * @return the source that was moved, as it was and as it is, and the one that stays
   */
  private def oneMovedAndReset(): (Source, Source, Source) = {
    val theirs = orders()
    val ours = orders(silverTable = Some(theirs.targets.silver.value.table.value))
    Seq(theirs -> ours, ours -> theirs).foreach { case (one, other) =>
      toBronze(one, "a1.csv", "id,amount\n1,10\n2,20\n")
      ingested(toSilver(one, others = Seq(other.id)))
      toBronze(one, "a2.csv", "id,amount\n3,30\n", later)
      ingested(toSilver(one, others = Seq(other.id)))
    }
    val moved = orders(
      id = ours.id.value,
      silverTable = Some(s"silver/moved_${ours.id.value.replace('.', '_')}")
    )
    actions.resetSilver(moved, versionOf(moved), asked) match {
      case _: OperatorActions.Outcome.Done => ()
      case other => fail(s"the state was not reset: $other")
    }
    Files.exists(directoryOf(silver(moved))) shouldBe false
    // The number of its last batch, and no cursor: not what the commit of that batch said.
    val left = database.run(SourceStates.find(_, ours.id, Layer.Silver)).value
    (left.lastCommitted.value, left.watermark) shouldBe ((2L, None))
    saidAfterSilver(ours, 2).after should not be CommitMetadata.State(controlPlane, None).after
    (ours, moved, theirs)
  }

  /** The control plane has another state of the last batch of a sequence than its commit says. */
  private def saysAnother(of: Source): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_state SET watermark = '{\"not\": \"what the commit says\"}' " +
        "WHERE source_id = ? AND layer = 'bronze'",
      of.id.value
    ) shouldBe 1: Unit
  }

  test("a vacuum saves the state of the sequence of its table, from the commit of its last batch") {
    val orders = twoBatches()
    val table = bronze(orders)
    val before = versionAt(table)
    states.read(table, sequence(orders)) shouldBe Read.InItsCommit(2, None)

    val did = vacuumed(vacuum(orders, Layer.Bronze))

    // In a commit of its own, before those of its VACUUM, that says the run of the vacuum.
    statesSaidIn(table) shouldBe Seq(before + 1)
    vacuumsIn(table).map(_._1) shouldBe Seq(before + 2, before + 3)
    val said = savedIn(orders)
    said.batch.map(_.value) shouldBe Some(2L)
    said.state shouldBe saidAfter(orders, batchId(orders, 2))
    said.run shouldBe batchOf(batchId(orders, 2)).committedBy.value
    said.from shouldBe SequenceState.From.Commit
    said.savedBy shouldBe Some(SequenceState.Saver(controlPlane, did.run))
    // And the control plane has what it found, and what it did.
    val found = did.saved.loneElement
    found.outcome shouldBe SavedStates.Outcome.Saved
    (found.sequence, found.batch.value) shouldBe ((sequence(orders), 2L))
    (found.saidAt, found.commitAt) shouldBe ((Some(before + 1), Some(before)))
    found.writtenAt should not be empty
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))
    did.message should include(
      s"The state of ${sequence(orders)} under its batch #2 was saved in the table, at its " +
        s"version ${before + 1}, from the commit of that batch"
    )

    // The source goes on from its table as it is, and its next batch is the state again.
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    states.read(table, sequence(orders)) shouldBe Read.InItsCommit(3, Some(said))
    assertLedger(orders)
  }

  test("a vacuum of a table whose states are saved says nothing more to it, nor writes it down") {
    val orders = twoBatches()
    val table = bronze(orders)
    vacuumed(vacuum(orders, Layer.Bronze))
    val said = savedIn(orders)
    val commits = statesSaidIn(table)

    val again = vacuumed(vacuum(orders, Layer.Bronze))

    statesSaidIn(table) shouldBe commits
    savedIn(orders) shouldBe said
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))
    // What it found is in what the vacuum gives, saved and by what, and is no news: the
    // vacuum says nothing of it, as every vacuum of the table would again.
    again.saved.loneElement.saidAt shouldBe None
    again.saved.loneElement.outcome shouldBe SavedStates.Outcome.Saved
    again.message should not include "The state of"

    // A batch more, and the next vacuum saves the state of that one.
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    vacuumed(vacuum(orders, Layer.Bronze))
    statesSaidIn(table) should have size 2
    savedIn(orders).batch.map(_.value) shouldBe Some(3L)
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"), ("3", "saved", "commit"))
    assertLedger(orders)
  }

  test("the sequences of two sources that write one table are saved in one commit") {
    val shared = s"bronze/shared_${newSourceId().value.replace('.', '_')}"
    val ours = twoBatches(table = Some(shared))
    val theirs = fileSource(table = Some(shared))
    toBronze(theirs, "g1.csv", "id,name\n7,g\n", laterStill)
    val table = bronze(ours)
    val before = versionAt(table)

    val did = vacuumed(vacuum(ours, Layer.Bronze, others = Seq(theirs.id)))

    statesSaidIn(table) shouldBe Seq(before + 1)
    savedIn(ours).batch.map(_.value) shouldBe Some(2L)
    savedIn(theirs).batch.map(_.value) shouldBe Some(1L)
    savedIn(theirs).run shouldBe batchOf(batchId(theirs, 1)).committedBy.value
    did.saved.map(_.sequence).toSet shouldBe Set(sequence(ours), sequence(theirs))
    did.saved.map(_.saidAt).distinct shouldBe Seq(Some(before + 1))
    foundOf(theirs) shouldBe Seq(("1", "saved", "commit"))
    assertLedger(ours, theirs)
  }

  test("a vacuum that is kept from deleting saves the states of its table all the same") {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, 3)
    // A run of the source that died with its rows committed and its batch not: it is in
    // flight, and no vacuum deletes anything until a run of the source has ended it.
    val muchLater = laterStill.plusSeconds(60)
    drop(orders, "f4.csv", "id,name\n4,d\n", muchLater)
    val dying = hookAt(FaultPoint.AfterBronzeCommit)(_ => throw new Died)
    intercept[Died](launch(orders, service(dying, at = muchLater.plusSeconds(3600))))
    val writer = holderOf(orders).value
    inFlightFor(writer, Keeps - Margin + 500.millis)

    val kept = keptBack(vacuum(orders, Layer.Bronze))

    kept.writer.run shouldBe writer
    vacuumsIn(table) shouldBe empty
    // The last batch that the table has is the one that the run died with, and its state is
    // what the commit of that batch says: the one that its sequence goes on from.
    val said = savedIn(orders)
    said.batch.map(_.value) shouldBe Some(4L)
    (said.run, said.from) shouldBe ((writer, SequenceState.From.Commit))
    kept.saved.loneElement.outcome shouldBe SavedStates.Outcome.Saved
    kept.message should include(s"The state of ${sequence(orders)} under its batch #4 was saved")
    foundOf(orders) shouldBe Seq(("4", "saved", "commit"))

    // The run that takes the source over finishes the batch from what the table has of it.
    runsOut(LeaseKey.of(orders.id, Layer.Bronze))
    launch(orders, service(at = muchLater.plusSeconds(7200))) shouldBe a[Outcome.RolledForward]
    batchOf(batchId(orders, 4)).status shouldBe BatchStatus.Committed
    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 3
    assertLedger(orders)
  }

  test("nothing is saved in the quarantine of a source, which has the state of no sequence") {
    val orders = fileSource(rejected = Some("0.9"))
    toBronze(orders, "f1.csv", "id,name\n1,a\n9,b,one value too many\n")
    val table = quarantine(orders)

    val did = vacuumed(vacuum(orders, Layer.Bronze, quarantine = true))

    did.saved shouldBe empty
    statesSaidIn(table) shouldBe empty
    foundOf(orders) shouldBe empty
  }

  test(
    "a state whose commit is out of the log is not saved from the control plane, and is said " +
      "to be only there until the next batch of its source"
  ) {
    val orders = twoBatches()
    val table = bronze(orders)
    // A commit after that of the last batch, and the log cleaned up to it.
    keeps(table)
    logCleanedUp(orders)
    delta.commit(table, batchId(orders, 2)) shouldBe None
    states.read(table, sequence(orders)) shouldBe Read.InItsCommit(2, None)

    val did = vacuumed(vacuum(orders, Layer.Bronze))

    // The control plane has the state of that batch, and it is not said to the table: what a
    // table has saved is what a commit of it said.
    statesSaidIn(table) shouldBe empty
    states.read(table, sequence(orders)) shouldBe Read.InItsCommit(2, None)
    val found = did.saved.loneElement
    (found.outcome, found.whose, found.saidAt, found.commitAt) shouldBe
      ((SavedStates.Outcome.ControlPlaneOnly, None, None, None))
    foundOf(orders) shouldBe Seq(("2", "control plane only", "-"))
    did.message should include(
      s"The state of ${sequence(orders)} under its batch #2 was NOT saved: the commit of " +
        "that batch is out of the log of the table, and the state of the sequence is only in " +
        "the control plane, as the control plane has it now"
    )
    // The vacuum did all that a vacuum does, and ended well: nothing is lost.
    vacuumsIn(table) should have size 2
    runOf(did.run).status shouldBe RunStatus.Succeeded
    // Written once: the next vacuum finds the same, and says it.
    vacuumed(vacuum(orders, Layer.Bronze)).saved.loneElement.outcome shouldBe
      SavedStates.Outcome.ControlPlaneOnly
    foundOf(orders) shouldBe Seq(("2", "control plane only", "-"))

    // The source goes on, its next batch says its state in its commit, and that one is saved.
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    vacuumed(vacuum(orders, Layer.Bronze)).saved.loneElement.outcome shouldBe
      SavedStates.Outcome.Saved
    val said = savedIn(orders)
    (said.batch.map(_.value), said.from) shouldBe ((Some(3L), SequenceState.From.Commit))
    said.state shouldBe saidAfter(orders, batchId(orders, 3))
    foundOf(orders) shouldBe Seq(("2", "control plane only", "-"), ("3", "saved", "commit"))
    assertLedger(orders)
  }

  test("a state that neither its commit nor the control plane says is lost, and said so") {
    val orders = twoBatches()
    val table = bronze(orders)
    keeps(table)
    logCleanedUp(orders)
    // A control plane that does not have that batch as the last of the sequence.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_state SET last_committed_batch_seq = 1 " +
          "WHERE source_id = ? AND layer = 'bronze'",
        orders.id.value
      ) shouldBe 1: Unit
    }

    val did = vacuumed(vacuum(orders, Layer.Bronze))

    // The vacuum did what a vacuum does, and nothing is saved of what nothing says.
    statesSaidIn(table) shouldBe empty
    states.read(table, sequence(orders)) shouldBe Read.InItsCommit(2, None)
    did.saved.loneElement.outcome shouldBe SavedStates.Outcome.Lost
    foundOf(orders) shouldBe Seq(("2", "lost", "-"))
    did.message should include(
      s"The state of ${sequence(orders)} under its batch #2 was NOT saved, and is lost"
    )
    vacuumsIn(table) should have size 2
    // Written once: the next vacuum finds the same, and says it.
    vacuumed(vacuum(orders, Layer.Bronze)).saved.loneElement.outcome shouldBe
      SavedStates.Outcome.Lost
    foundOf(orders) shouldBe Seq(("2", "lost", "-"))
  }

  test(
    "a state is saved as the commit of its batch says it, whatever the control plane has had " +
      "of the sequence since: of a source that left the table and was reset elsewhere"
  ) {
    val (ours, _, theirs) = oneMovedAndReset()
    val table = silver(theirs)
    val before = versionAt(table)

    // A vacuum of the table that the source left, for the source that stays.
    val did = vacuumed(vacuum(theirs, Layer.Silver))

    // Both are saved, in one commit, each as the commit of its last batch said it there: of
    // the source that left, the cursor after that batch, and not what its reset left.
    statesSaidIn(table) shouldBe Seq(before + 1)
    did.saved.map(found => (found.sequence, found.outcome)) should contain theSameElementsAs Seq(
      (sequence(ours, Layer.Silver), SavedStates.Outcome.Saved),
      (sequence(theirs, Layer.Silver), SavedStates.Outcome.Saved)
    )
    val said = states.read(table, sequence(ours, Layer.Silver)) match {
      case Read.Saved(state) => state
      case other => fail(s"the table has no state saved of the source that left: $other")
    }
    said.batch.map(_.value) shouldBe Some(2L)
    said.state shouldBe saidAfterSilver(ours, 2)
    said.from shouldBe SequenceState.From.Commit
    foundOf(ours, Layer.Silver) shouldBe Seq(("2", "saved", "commit"))
    // The vacuum ended well, and the source that stays goes on.
    runOf(did.run).status shouldBe RunStatus.Succeeded
    savedIn(theirs, Layer.Silver).state shouldBe saidAfterSilver(theirs, 2)
  }

  test(
    "nor is what the control plane has of a source that left the table saved there once the " +
      "commit of its last batch is out of the log: nothing is"
  ) {
    val (ours, moved, theirs) = oneMovedAndReset()
    val table = silver(theirs)
    // A commit after those of the last batches, and the log cleaned up to it.
    keeps(table)
    logCleanedUp(table)
    states.read(table, sequence(ours, Layer.Silver)) shouldBe Read.InItsCommit(2, None)

    val did = vacuumed(vacuum(theirs, Layer.Silver))

    // The control plane has the sequence at that batch, with the state that its reset left,
    // which never was the state after that batch in this table: it is not said there.
    statesSaidIn(table) shouldBe empty
    states.read(table, sequence(ours, Layer.Silver)) shouldBe Read.InItsCommit(2, None)
    did.saved.map(found => (found.sequence, found.outcome)) should contain theSameElementsAs Seq(
      (sequence(ours, Layer.Silver), SavedStates.Outcome.ControlPlaneOnly),
      (sequence(theirs, Layer.Silver), SavedStates.Outcome.ControlPlaneOnly)
    )
    foundOf(ours, Layer.Silver) shouldBe Seq(("2", "control plane only", "-"))
    runOf(did.run).status shouldBe RunStatus.Succeeded

    // The source goes on in the table that it was moved to. What the table that it left has
    // of it is then no last batch of its sequence, whose state is in that other table: a look
    // at the one that it left says nothing of it, and writes nothing down.
    ingested(toSilver(moved))
    val later = vacuumed(vacuum(theirs, Layer.Silver))
    later.saved.map(_.sequence) shouldBe Seq(sequence(theirs, Layer.Silver))
    later.message should not include sequence(ours, Layer.Silver).value
    foundOf(ours, Layer.Silver) shouldBe Seq(("2", "control plane only", "-"))
  }

  test(
    "a run finds, before it plans, that the state saved from the commit of its last batch " +
      "is not the one that the control plane has, and says the two ways on"
  ) {
    val orders = twoBatches()
    val table = bronze(orders)
    saysAnother(orders)

    // Whoever saves compares nothing: the state is saved as its commit said it.
    val did = vacuumed(vacuum(orders, Layer.Bronze))
    did.saved.loneElement.outcome shouldBe SavedStates.Outcome.Saved
    savedIn(orders).state shouldBe saidAfter(orders, batchId(orders, 2))
    runOf(did.run).status shouldBe RunStatus.Succeeded

    // The run of the sequence does, where the answer has a way on (ADR-0037 §7).
    drop(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    val message = launch(orders, service(at = laterStill.plusSeconds(3600))) match {
      case Outcome.Failed(_, FailureClass.Permanent, why) => why
      case other => fail(s"the run was not refused: $other")
    }
    message should include(
      s"the table at ${table.uri} has a state of ${sequence(orders)} saved under the batch " +
        "#2, and it is another state than the control plane has for the sequence. It is what " +
        "the commit of that batch said"
    )
    message should include("the control plane has had another state since")
    message should include(s"reset-state --source ${orders.id} --reason <text>")
    message should include("recover-state")
    message should include("Nothing was planned, read or written")
    message should not include "did not get to the second"
  }

  test("a state that was set between the look of a vacuum and its commit is not written over") {
    val ours = twoFilesInSilver()
    val table = silver(ours)
    val met = new java.util.concurrent.atomic.AtomicInteger
    // An operator resets the state of the sequence once the vacuum has compared what it is
    // to say with the table, and before its commit.
    def resetMeanwhile(session: SparkSession, tables: DeltaTableTransactions): SequenceStates =
      new KernelSequenceStates(
        session,
        tables,
        beforeItsCommit = () =>
          if (met.incrementAndGet() == 1) {
            actions.resetSilver(ours, versionOf(ours), asked) match {
              case _: OperatorActions.Outcome.Done => ()
              case other => fail(s"the state was not reset: $other")
            }
          }
      )

    val did = vacuumed(
      vacuumsOn(statesOf = resetMeanwhile).vacuum(ours, versionOf(ours), Layer.Silver)
    )

    // What the table has saved is what the reset set, and the vacuum found it there.
    val said = savedIn(ours, Layer.Silver)
    said.from shouldBe SequenceState.From.ResetState
    said.savedBy shouldBe None
    statesSaidIn(table) should have size 1
    val found = did.saved.loneElement
    (found.outcome, found.saidAt) shouldBe ((SavedStates.Outcome.Saved, None))
    found.whose.map(_.from) shouldBe Some("reset-state")
    foundOf(ours, Layer.Silver) shouldBe Seq(("2", "saved", "reset-state"))
    // And the sequence goes on from what the reset set: a rebuild.
    ingested(toSilver(ours))
    assertLedger(ours)
  }

  test("a state that a run saved and died before it wrote it down is found saved by the next") {
    val orders = twoBatches()
    val table = bronze(orders)
    val run = batchOf(batchId(orders, 2)).committedBy.value
    // As a run that saved leaves it: said to the table, and nothing in the control plane.
    val by = CommitContext.forRun(run.uuid)
    states.say(
      table,
      sequence(orders),
      SequenceState(
        BatchSeq.of(2).toOption,
        saidAfter(orders, batchId(orders, 2)),
        run,
        SequenceState.From.Commit,
        Some(SequenceState.Saver(controlPlane, run))
      ),
      None,
      by
    ) shouldBe a[Answer.Said]
    foundOf(orders) shouldBe empty
    val commits = statesSaidIn(table)

    val did = vacuumed(vacuum(orders, Layer.Bronze))

    statesSaidIn(table) shouldBe commits
    did.saved.loneElement.saidAt shouldBe None
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))
  }

  test("a vacuum that cannot save a state fails before its VACUUM, and writes no checkpoint") {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, 3)
    val files = dataFilesIn(table).size
    // Other writers take every version that the commit of the state asks for.
    def neverSaid(session: SparkSession, tables: DeltaTableTransactions): SequenceStates = {
      val kernel = new KernelSequenceStates(session, tables)
      new SequenceStates {
        override def read(table: TableLocation, sequence: TxnAppId): Read =
          kernel.read(table, sequence)
        override def say(
            table: TableLocation,
            sequence: TxnAppId,
            state: SequenceState,
            inPlaceOf: Option[SequenceState],
            by: CommitContext
        ): Answer = Answer.VersionLost(5)
        override def sayAll(
            table: TableLocation,
            saying: Seq[SequenceStates.Saying],
            by: CommitContext
        ): Answer = Answer.VersionLost(5)
      }
    }

    val failed = notVacuumed(
      vacuumsOn(statesOf = neverSaid, tries = Profile.Retries.Default.copy(budget = 1.second))
        .vacuum(orders, versionOf(orders), Layer.Bronze)
    )

    failed.failure shouldBe FailureClass.Transient
    failed.message should include(s"the state of ${sequence(orders)} was not saved in the table")
    // Nothing of a vacuum was done: no commit of one, no file deleted, no checkpoint.
    vacuumsIn(table) shouldBe empty
    dataFilesIn(table) should have size files.toLong
    checkpointsOf(table) shouldBe empty
    foundOf(orders) shouldBe empty
    holderOf(table) shouldBe None

    // The next one saves, deletes, and writes its checkpoint.
    val did = vacuumed(vacuum(orders, Layer.Bronze))
    did.vacuum.value.end.value.filesDeleted shouldBe 3
    savedIn(orders).batch.map(_.value) shouldBe Some(3L)
    checkpointsOf(table) should not be empty
    assertLedger(orders)
  }
}
