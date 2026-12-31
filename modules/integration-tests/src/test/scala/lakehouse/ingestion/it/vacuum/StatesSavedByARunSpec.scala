package lakehouse.ingestion.it.vacuum

import scala.concurrent.duration._

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.SequenceState
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A run of a source that finds nothing new saves the state of its sequence in its table, once
 * the commit of its last batch is past half the time that the table keeps its log for
 * (ADR-0037 §2, decided 2026-12-29): on real runs, a real PostgreSQL and real Delta tables.
 *
 * A source that is run day after day and has nothing new makes no commit, so its last one
 * grows old and leaves the log with every run ending well. What is tested here is both halves
 * of that: the state is saved before then, by the run itself; and a run that finds nothing
 * new makes no commit unless one is due, which is once for each batch that grows old.
 *
 * What a state is saved from, and what is said where it cannot be, is that of the vacuum, by
 * the same code (`StatesSavedByAVacuumSpec`).
 */
final class StatesSavedByARunSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with VacuumSuite {

  /** A run of the source into Bronze, after its last file, that is to find nothing new. */
  private def again(of: Source, tries: Profile.Retries = retries): Outcome =
    launch(of, service(at = laterStill.plusSeconds(3600), tries = tries))

  private def nothingNew(outcome: Outcome): RunId = outcome match {
    case Outcome.NothingNew(run) => run
    case other => fail(s"the run did not end with nothing new: $other")
  }

  private def twoBatches(): Source = {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    orders
  }

  test(
    "a run that finds nothing new makes no commit while the commit of its last batch is " +
      "young, saves its state once it is past half the time that its table keeps its log " +
      "for, and the runs after it make no commit"
  ) {
    val orders = twoBatches()
    val table = bronze(orders)
    val before = versionAt(table)

    // Day after day with nothing new: no commit, no look, nothing written down.
    (1 to 2).foreach(_ => nothingNew(again(orders)))
    lastBatchCommitted(sequence(orders), "14 days")
    nothingNew(again(orders))
    versionAt(table) shouldBe before
    foundOf(orders) shouldBe empty

    // Thirty days is what Delta keeps a log for: past fifteen, the run saves.
    lastBatchCommitted(sequence(orders), "15 days 1 hour")
    val run = nothingNew(again(orders))

    runOf(run).status shouldBe RunStatus.Succeeded
    versionAt(table) shouldBe before + 1
    statesSaidIn(table) shouldBe Seq(before + 1)
    val saved = savedIn(orders)
    (saved.batch.map(_.value), saved.from) shouldBe ((Some(2L), SequenceState.From.Commit))
    saved.state shouldBe saidAfter(orders, batchId(orders, 2))
    saved.savedBy.map(_.run) shouldBe Some(run)
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))

    // And the days after it: no commit more, and nothing more written down.
    (1 to 3).foreach(_ => nothingNew(again(orders)))
    versionAt(table) shouldBe before + 1
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))
    holderOf(orders) shouldBe None
    assertLedger(orders)

    // The source goes on from its state, and the commit of its next batch says the new one.
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    versionAt(table) shouldBe before + 2
    nothingNew(again(orders))
    versionAt(table) shouldBe before + 2
    assertLedger(orders)
  }

  test("a run into Silver that finds nothing new saves the state of its sequence the same") {
    val ours = twoFilesInSilver()
    val (ofBronze, ofSilver) = (bronze(ours), silver(ours))
    val before = (versionAt(ofBronze), versionAt(ofSilver))

    nothingNew(toSilver(ours))
    versionAt(ofSilver) shouldBe before._2
    lastBatchCommitted(sequence(ours, Layer.Silver), "20 days")

    val run = nothingNew(toSilver(ours))

    statesSaidIn(ofSilver) shouldBe Seq(before._2 + 1)
    val saved = savedIn(ours, Layer.Silver)
    saved.state shouldBe saidAfterSilver(ours, 2)
    saved.savedBy.map(_.run) shouldBe Some(run)
    foundOf(ours, Layer.Silver) shouldBe Seq(("2", "saved", "commit"))
    // The sequence of Bronze is another, which this run does not look at.
    versionAt(ofBronze) shouldBe before._1
    foundOf(ours) shouldBe empty

    (1 to 2).foreach(_ => nothingNew(toSilver(ours)))
    versionAt(ofSilver) shouldBe before._2 + 1
    assertLedger(ours)
  }

  test(
    "a run that finds nothing new and the commit of its last batch out of the log says that " +
      "its state is only in the control plane, once, and ends well"
  ) {
    val orders = twoBatches()
    val table = bronze(orders)
    // A commit after that of the last batch, and the log cleaned up to it.
    keeps(table)
    logCleanedUp(orders)
    delta.commit(table, batchId(orders, 2)) shouldBe None
    val before = versionAt(table)
    lastBatchCommitted(sequence(orders), "40 days")

    val run = nothingNew(again(orders))

    runOf(run).status shouldBe RunStatus.Succeeded
    versionAt(table) shouldBe before
    statesSaidIn(table) shouldBe empty
    foundOf(orders) shouldBe Seq(("2", "control plane only", "-"))
    // Written down, so the runs after it do not look again.
    nothingNew(again(orders))
    foundOf(orders) shouldBe Seq(("2", "control plane only", "-"))

    // Its next batch says its state in its commit.
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    assertLedger(orders)
  }

  test("a run that finds nothing new and cannot save its state fails, and the next saves it") {
    val orders = twoBatches()
    val table = bronze(orders)
    val before = versionAt(table)
    lastBatchCommitted(sequence(orders), "20 days")

    val failed = launch(
      orders,
      service(
        at = laterStill.plusSeconds(3600),
        tries = Profile.Retries.Default.copy(budget = 1.second),
        statesOf = neverSaid
      )
    ) match {
      case failed: Outcome.Failed => failed
      case other => fail(s"the run did not fail: $other")
    }

    failed.failure shouldBe FailureClass.Transient
    failed.message should include(s"the state of ${sequence(orders)} was not saved in the table")
    versionAt(table) shouldBe before
    foundOf(orders) shouldBe empty
    holderOf(orders) shouldBe None

    nothingNew(again(orders))
    statesSaidIn(table) shouldBe Seq(before + 1)
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))
  }
}
