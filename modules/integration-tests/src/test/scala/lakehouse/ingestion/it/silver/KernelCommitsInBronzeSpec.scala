package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, Layer, RunId, TxnAppId}
import lakehouse.ingestion.engine.control.ControlSchema
import lakehouse.ingestion.engine.delta.SequenceStates.Answer
import lakehouse.ingestion.engine.delta.{CommitMetadata, KernelSequenceStates, SequenceState}
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.logstore.CommitContext
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a run into Silver reads of a table of Bronze that has commits of Delta Kernel among those
 * of its rows (ADR-0037 §2): the state of a sequence that was saved, or that an action set, said
 * in a commit with nothing else.
 *
 * The commits of Kernel are made here by hand, on tables that the engine wrote. A commit of
 * Kernel says nothing of itself (`userMetadata`), has no transaction, and no metric of rows:
 * Silver is to count no row of it, and to find the batches around it by their transactions.
 */
final class KernelCommitsInBronzeSpec extends AnyFunSuite with Matchers with FullLoadSources {

  private lazy val states = new KernelSequenceStates(spark, delta)

  private def ofBronze(of: Source): TxnAppId = TxnAppId.of(of.id, Layer.Bronze)

  /**
   * The state of the source as its control plane has it, saved under the batch `seq` by the run
   * that planned it, as an action that sets one says it: a run holds its table to what is saved
   * there before it plans (ADR-0037 §7), and goes on after this one.
   */
  private def state(of: Source, seq: Long): SequenceState = {
    val under = BatchSeq.of(seq).value
    SequenceState(
      Some(under),
      CommitMetadata.State(
        database.run(ControlSchema.identity),
        stateOf(of).flatMap(_.watermark)
      ),
      batchOf(BatchId(ofBronze(of), under)).plannedBy,
      SequenceState.From.ResetState
    )
  }

  private def said(answer: Answer): Long = answer match {
    case Answer.Said(version, _) => version
    case other => fail(s"the state was not said: $other")
  }

  test("the commit of a saved state between two batches is in a range of Silver, and counts none") {
    table("whole_with_states", (1, "a"), (2, "b"))
    val source = whole("whole_with_states")
    val by = CommitContext.forRun(RunId.generate().uuid)
    val first = snapshot(source)
    ingested(toSilver(source))

    // The state of the first batch is saved, in a commit of its own, and then the second batch
    // is written.
    sql("INSERT INTO whole_with_states (id, name) VALUES (3, 'c')")
    val saved = state(source, 1)
    val stated = said(states.say(bronze(source), ofBronze(source), saved, None, by))
    val second = snapshot(source)
    second shouldBe stated + 1

    val done = ingested(toSilver(source))

    silverOf(source) shouldBe Seq(
      (1, "a", first, false),
      (2, "b", first, false),
      (3, "c", second, false)
    )
    // The rows of the range are those of the snapshot, counted as the log has them, and known.
    done.counts.rowsRead shouldBe Some(3L)
    planOf(source, 2) shouldBe a[SilverPlan.Range]

    // And so is the next: a key that the snapshot after it does not have is marked.
    sql("DELETE FROM whole_with_states WHERE id = 1")
    val later =
      said(states.say(bronze(source), ofBronze(source), state(source, 2), Some(saved), by))
    val third = snapshot(source)
    third shouldBe later + 1
    ingested(toSilver(source))
    silverOf(source).map(row => (row._1, row._4)) shouldBe Seq((1, true), (2, false), (3, false))
  }
}
