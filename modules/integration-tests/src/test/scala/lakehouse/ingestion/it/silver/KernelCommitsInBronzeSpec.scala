package lakehouse.ingestion.it.silver

import java.util.UUID

import io.circe.Json
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control.{BatchSeq, Layer, RunId, TxnAppId}
import lakehouse.ingestion.engine.delta.SequenceStates.Answer
import lakehouse.ingestion.engine.delta.{KernelSequenceStates, SequenceState}
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.logstore.CommitContext
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a run into Silver reads of a table of Bronze that has commits of Delta Kernel among those
 * of its rows (ADR-0037 §2, §3): the state of a sequence, said in a commit with nothing else, and
 * the batch of a source that was read whole and had no row, whose transaction and state are one
 * commit with no file.
 *
 * It is a fact that the design of a batch of Bronze stands on, fixed before Bronze writes so:
 * the commits of Kernel are made here by hand, on tables that the engine wrote as it does today.
 * A commit of Kernel says nothing of itself (`userMetadata`), and has no metric of the rows that
 * it wrote: Silver is to find the batch by its transaction, and to count no row of it.
 */
final class KernelCommitsInBronzeSpec extends AnyFunSuite with Matchers with FullLoadSources {

  private lazy val states = new KernelSequenceStates(spark, delta)

  private val controlPlane = UUID.randomUUID()

  private def ofBronze(of: Source): TxnAppId = TxnAppId.of(of.id, Layer.Bronze)

  private def state(seq: Long, by: CommitContext): SequenceState =
    SequenceState(
      controlPlane,
      RunId.of(by.runId).value,
      BatchSeq.of(seq).value,
      before = Json.obj(),
      after = Json.obj()
    )

  /** The table of Bronze of a source keeps the state of its sequences, as the engine is to make it. */
  private def keepsStates(of: Source): Unit =
    DeltaTable.forPath(spark, bronze(of).uri).addFeatureSupport(KernelSequenceStates.Feature)

  private def said(answer: Answer): Long = answer match {
    case Answer.Said(version, _) => version
    case other => fail(s"the state was not said: $other")
  }

  test(
    "a snapshot of no rows that is one commit of Kernel is found by Silver, which marks its rows"
  ) {
    table("whole_by_kernel", (1, "a"), (2, "b"), (3, "c"))
    val source = whole("whole_by_kernel")
    snapshot(source)
    keepsStates(source)
    ingested(toSilver(source))
    val by = CommitContext.forRun(RunId.generate().uuid)

    // The second batch of Bronze: the source read whole, with no row. Its transaction and its
    // state, and nothing else.
    val none = said(states.commitAlone(bronze(source), ofBronze(source), state(2, by), None, by))

    val done = ingested(toSilver(source))

    // Silver found the batch by its transaction, as a snapshot of no rows: every row that it
    // had of the source is marked, at the version of that commit.
    silverOf(source) shouldBe Seq((1, "a", none, true), (2, "b", none, true), (3, "c", none, true))
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(0L), Some(3L)))
  }

  test(
    "the commit of a state before the rows of a batch is in a range of Silver, and counts none"
  ) {
    table("whole_with_states", (1, "a"), (2, "b"))
    val source = whole("whole_with_states")
    val by = CommitContext.forRun(RunId.generate().uuid)
    val first = snapshot(source)
    keepsStates(source)
    ingested(toSilver(source))

    // The state of the second batch, in a commit of its own, and then its rows.
    sql("INSERT INTO whole_with_states (id, name) VALUES (3, 'c')")
    val stated = said(states.say(bronze(source), ofBronze(source), state(2, by), None, by))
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
      said(states.say(bronze(source), ofBronze(source), state(3, by), Some(state(2, by)), by))
    val third = snapshot(source)
    third shouldBe later + 1
    ingested(toSilver(source))
    silverOf(source).map(row => (row._1, row._4)) shouldBe Seq((1, true), (2, false), (3, false))
  }
}
