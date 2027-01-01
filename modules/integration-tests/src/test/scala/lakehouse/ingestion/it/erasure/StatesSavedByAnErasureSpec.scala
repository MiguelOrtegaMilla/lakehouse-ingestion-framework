package lakehouse.ingestion.it.erasure

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.Profile
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.delta.SequenceState
import lakehouse.ingestion.engine.erasure.Erasures
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * An erasure saves in each table of its source the state of the sequences that write it, before
 * the checkpoint that it writes of that table (ADR-0037 §2), on real files, real Delta on the
 * coordinated LogStore and a real control plane: its checkpoint is when Delta lets the commits
 * that are old enough go from the log, and the commit of a batch is what says the state of its
 * sequence. It saves as a vacuum does, by the same code (`StatesSavedByAVacuumSpec`, which has
 * what is saved and what is not).
 *
 * The other suites of the erasure start with the states of their tables saved
 * (`ErasureSuite.threePeople`): an erasure there commits to each table what it deletes and
 * nothing else.
 */
final class StatesSavedByAnErasureSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with ErasureSuite {

  test(
    "an erasure saves the state of the sequences of each table of its source before the " +
      "checkpoint of the table, and nothing in what Silver set apart"
  ) {
    val ours = threePeople(saved = false)
    val (ofSilver, ofBronze, apart) = (silver(ours), bronze(ours), silverQuarantine(ours))
    val before = Seq(ofSilver, ofBronze, apart).map(versionAt)

    val done = erased(erase(ours, Seq(Anna)))

    // In each table of a sequence: its MERGE, the commit that says the state, which changes
    // nothing of the table, and the checkpoint, of the version of that one.
    Seq(ofSilver -> Layer.Silver, ofBronze -> Layer.Bronze).zip(before).foreach {
      case ((table, layer), version) =>
        commitsOf(table).takeRight(2).map(commit => commit._1 -> commit._2) shouldBe Seq(
          (version + 1, "MERGE"),
          (version + 2, "Manual Update")
        )
        statesSaidIn(table) shouldBe Seq(version + 2)
        hasACheckpointAt(table, version + 2) shouldBe true
        // The state of the last batch, as its commit says it, and from there.
        val saved = savedIn(ours, layer)
        (saved.batch.map(_.value), saved.from) shouldBe ((Some(2L), SequenceState.From.Commit))
        foundOf(ours, layer) shouldBe Seq(("2", "saved", "commit"))
        done.message should include(
          s"The state of ${sequence(ours, layer)} under its batch #2 was saved in the table, " +
            s"at its version ${version + 2}, from the commit of that batch"
        )
    }
    // What Silver set apart has the state of no sequence: its MERGE, and its checkpoint.
    commitsOf(apart).last._1 shouldBe before(2) + 1
    statesSaidIn(apart) shouldBe empty
    hasACheckpointAt(apart, before(2) + 1) shouldBe true
    // What it did in each table says what it saved there.
    done.erased.map(_.saved.map(_.saidAt)) shouldBe Seq(
      Seq(Some(before.head + 2)),
      Seq(Some(before(1) + 2)),
      Nil
    )
    rowsIn(ofSilver) shouldBe Seq(Bob -> "20", Carl -> "30")

    // The next finds them saved: it commits what it deletes, and says no state again.
    val again = erased(erase(ours, Seq(Bob)))
    Seq(ofSilver, ofBronze).zip(before).foreach { case (table, version) =>
      commitsOf(table).last._2 shouldBe "MERGE"
      statesSaidIn(table) shouldBe Seq(version + 2)
    }
    again.message should not include "The state of"
    foundOf(ours, Layer.Silver) shouldBe Seq(("2", "saved", "commit"))

    // The source goes on from the state that it had.
    toBronze(ours, "a3.csv", s"id,amount\n$Carl,31\n", laterStill)
    ingested(toSilver(ours))
    rowsIn(ofSilver) shouldBe Seq(Carl -> "31")
  }

  test(
    "an erasure that cannot save a state fails with no checkpoint of that table written, and " +
      "the next one saves, and writes it"
  ) {
    val ours = threePeople(saved = false)
    val ofSilver = silver(ours)
    val before = versionAt(ofSilver)
    checkpointsOf(ofSilver) shouldBe empty
    // Other writers take every version that the commit of the state asks for (`neverSaid`).

    val failed = notErased(
      erasuresOn(statesOf = neverSaid, tries = Profile.Retries.Default.copy(budget = 1.second))
        .erase(
          ours,
          versionOf(ours),
          request,
          Erasures.Keys.of(ours, Seq(Seq(Anna))).value,
          Nil,
          None
        )
    )

    failed.failure shouldBe FailureClass.Transient
    failed.message should include(
      s"the state of ${sequence(ours, Layer.Silver)} was not saved in the table"
    )
    // What it deleted from Silver stays deleted, in its commit; and the table has no
    // checkpoint, which is what would have the commit of its last batch cleaned.
    commitsOf(ofSilver).last._1 shouldBe before + 1
    rowsIn(ofSilver) shouldBe Seq(Bob -> "20", Carl -> "30")
    checkpointsOf(ofSilver) shouldBe empty
    statesSaidIn(ofSilver) shouldBe empty
    foundOf(ours, Layer.Silver) shouldBe empty
    // Bronze is after Silver, and was not got to.
    rowsIn(bronze(ours)).map(_._1) should contain(Anna)

    // The next one deletes nothing again from Silver, saves, and writes the checkpoint.
    val done = erased(erase(ours, Seq(Anna)))
    statesSaidIn(ofSilver) shouldBe Seq(before + 2)
    hasACheckpointAt(ofSilver, before + 2) shouldBe true
    savedIn(ours, Layer.Silver).batch.map(_.value) shouldBe Some(2L)
    rowsIn(bronze(ours)).map(_._1) should not contain Anna
    runOf(done.run).status shouldBe RunStatus.Succeeded
  }
}
