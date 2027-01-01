package lakehouse.ingestion.it.delta

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import scala.concurrent.duration._

import io.circe.Json
import lakehouse.ingestion.core.config.{SourceId, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read, Saying}
import lakehouse.ingestion.engine.delta.{CommitMetadata, SequenceState, SequenceStates}
import lakehouse.ingestion.logstore.CommitContext
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * What the engine may assume of whatever keeps the saved state of a sequence in the table that it
 * writes (`SequenceStates`, ADR-0037 §2, §6): what is saved counts only for the batch that it
 * names, and it is said in place of the one that was read, or not at all.
 *
 * It is written against the interface, with no type of what keeps the state: the suite that
 * extends it says how a table is made and written. One does today, on Delta Kernel and the
 * coordinated LogStore (`KernelSequenceStatesSpec`); a table of state apart would be another,
 * and would have to pass the same tests.
 *
 * Every test works on tables of its own.
 */
abstract class SequenceStatesContract
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues {

  /**
   * What is under test.
   *
   * @param attempts how many times it asks for a state to be said while others take its version
   * @param between what is done each time it has compared a state with its table, before it
   *   asks for its commit: what another writer does under it
   */
  protected def states(attempts: Int = 5, between: () => Unit = () => ()): SequenceStates

  /**
   * A table with no row that no test has written to.
   *
   * @param keeps whether it keeps the state of the sequences that write it
   */
  protected def newTable(name: String, keeps: Boolean = true): TableLocation

  /** A table that is not there. */
  protected def noTable(name: String): TableLocation

  /**
   * Writes a row of a batch to a table, as the engine writes the rows of one: under the name of
   * its sequence and its number.
   *
   * @return whether it was written: not, if the table had the batch already, or one beyond it
   */
  protected def write(table: TableLocation, batch: BatchId): Boolean

  /** Says under the name of a sequence a document as it is, which may be no state. */
  protected def sayAsItIs(table: TableLocation, sequence: TxnAppId, document: String): Unit

  /** Writes a checkpoint of a table, and forgets what the process keeps of it. */
  protected def checkpointed(table: TableLocation): Unit

  protected def versionOf(table: TableLocation): Long

  protected def countOf(table: TableLocation): Long

  /** A run that holds the turn `epoch` of the lease `key`, which it has announced. */
  protected def turn(key: String, epoch: Long): CommitContext

  /** A run with no lease to be held to. */
  protected def run(): CommitContext = CommitContext.forRun(RunId.generate().uuid)

  protected val orders: TxnAppId =
    TxnAppId.of(SourceId.parse("shop.orders").value, Layer.Bronze)

  protected val returns: TxnAppId =
    TxnAppId.of(SourceId.parse("shop.returns").value, Layer.Bronze)

  protected val backfillOfOrders: TxnAppId =
    TxnAppId.parse("shop.orders/bronze/backfill/2026-h1").value

  private val controlPlane = UUID.randomUUID()

  protected def batch(sequence: TxnAppId, seq: Long): BatchId =
    BatchId(sequence, BatchSeq.of(seq).value)

  /** The state that is saved under the batch `seq` of a sequence, by a run: its bound is `seq`. */
  protected def state(seq: Long, by: CommitContext): SequenceState =
    before(seq, by).copy(batch = Some(BatchSeq.of(seq).value))

  /** A state that names no batch, as one that is set before the first batch of a sequence. */
  protected def before(bound: Long, by: CommitContext): SequenceState =
    SequenceState(
      None,
      CommitMetadata.State(controlPlane, Some(Json.obj("bound" -> Json.fromLong(bound)))),
      RunId.of(by.runId).value,
      SequenceState.From.ResetState
    )

  /** Does `what` the first time that it is called, and nothing after. */
  private def once(what: => Unit): () => Unit = {
    val done = new AtomicBoolean(false)
    () => if (done.compareAndSet(false, true)) what
  }

  test("a state is said in place of the one that its run read, or not at all") {
    val table = newTable("in-place")
    val (ours, theirs) = (run(), run())
    states().read(table, orders) shouldBe Read.Beginning

    // Two runs read that the sequence has no state. One says the first.
    val first = before(1, theirs)
    states().say(table, orders, first, inPlaceOf = None, theirs) shouldBe Answer.Said(1L, 0)
    // The other read none, and the table has one by now: it says nothing.
    states().say(table, orders, before(1, ours), inPlaceOf = None, ours) shouldBe
      Answer.Anothers(Some(Right(first)))
    versionOf(table) shouldBe 1L
    states().read(table, orders) shouldBe Read.Saved(first)

    // In place of the one that was read, it is said.
    val second = before(2, theirs)
    states().say(table, orders, second, Some(first), theirs) shouldBe Answer.Said(2L, 0)

    // Both have read the second, and both are at their commit, with the table compared: one
    // takes the version, and the other looks again and finds a state that it did not read.
    val third = before(3, theirs)
    val beaten = states(between = once {
      states().say(table, orders, third, Some(second), theirs) shouldBe Answer.Said(3L, 0): Unit
    })
    beaten.say(table, orders, before(3, ours), Some(second), ours) shouldBe
      Answer.Anothers(Some(Right(third)))
    versionOf(table) shouldBe 3L

    // And a state that changed since it was read, however long ago, is not said over.
    states().say(table, orders, before(4, ours), Some(second), ours) shouldBe
      Answer.Anothers(Some(Right(third)))
    versionOf(table) shouldBe 3L
    states().read(table, orders) shouldBe Read.Saved(third)
    // The state of another sequence is none of it.
    states().say(table, returns, before(1, ours), inPlaceOf = None, ours) shouldBe
      Answer.Said(4L, 0)
    states().say(table, orders, before(4, theirs), Some(third), theirs) shouldBe
      Answer.Said(5L, 0)
    // One that differs only in whose it is, or in where it was taken from, is another.
    val fourth = before(4, theirs)
    states().say(table, orders, before(5, ours), Some(before(4, ours)), ours) shouldBe
      Answer.Anothers(Some(Right(fourth)))
    states().say(
      table,
      orders,
      before(5, ours),
      Some(fourth.copy(from = SequenceState.From.RecoverState)),
      ours
    ) shouldBe Answer.Anothers(Some(Right(fourth)))
    versionOf(table) shouldBe 5L
  }

  test("what is saved is the state of a sequence only while it names the last batch of it") {
    val table = newTable("read")
    val by = run()
    states().read(noTable("read-none"), orders) shouldBe Read.NoTable
    states().read(table, orders) shouldBe Read.Beginning

    // Set before the first batch: it names none, and the table has none.
    val unbatched = before(0, by)
    states().say(table, orders, unbatched, None, by) shouldBe a[Answer.Said]
    states().read(table, orders) shouldBe Read.Saved(unbatched)
    // The first batch is committed: what was saved is of before it, and says nothing now.
    write(table, batch(orders, 1)) shouldBe true
    states().read(table, orders) shouldBe Read.InItsCommit(1L, Some(unbatched))

    // Saved under that batch, it is the state of the sequence, until the next batch.
    val first = state(1, by)
    states().say(table, orders, first, Some(unbatched), by) shouldBe a[Answer.Said]
    states().read(table, orders) shouldBe Read.Saved(first)
    write(table, batch(orders, 2)) shouldBe true
    states().read(table, orders) shouldBe Read.InItsCommit(2L, Some(first))

    // Another sequence of the table is at its beginning, and one that wrote and saved nothing
    // has its state in its commit.
    states().read(table, returns) shouldBe Read.Beginning
    write(table, batch(returns, 1)) shouldBe true
    states().read(table, returns) shouldBe Read.InItsCommit(1L, None)
    // The sequence of a backfill has its own, with what the backfill is.
    val range = CommitMetadata.State.Backfill(
      Instant.parse("2026-01-01T00:00:00Z"),
      Instant.parse("2026-03-01T00:00:00Z"),
      1.day,
      complete = false
    )
    val ofTheBackfill = before(0, by).copy(state = before(0, by).state.copy(backfill = Some(range)))
    states().say(table, backfillOfOrders, ofTheBackfill, None, by) shouldBe a[Answer.Said]
    states().read(table, backfillOfOrders) shouldBe Read.Saved(ofTheBackfill)

    // What is saved is in the state of the table, and not in the commits that said it.
    checkpointed(table)
    states().read(table, orders) shouldBe Read.InItsCommit(2L, Some(first))
    states().read(table, backfillOfOrders) shouldBe Read.Saved(ofTheBackfill)
    states().say(table, orders, state(2, by), Some(first), by) shouldBe a[Answer.Said]
    states().read(table, orders) shouldBe Read.Saved(state(2, by))
    countOf(table) shouldBe 3L
  }

  test("a table that has no state of a sequence that can be read says so, and why") {
    val by = run()
    def unreadable(read: Read): String = read match {
      case Read.Unreadable(why, _) => why
      case asAState => fail(s"it was read as $asAState")
    }

    // A table that does not keep the state of its sequences, with a batch of one or with none.
    val without = newTable("read-without", keeps = false)
    states().read(without, orders) shouldBe Read.NotKept
    write(without, batch(orders, 1)) shouldBe true
    states().read(without, orders) shouldBe Read.NotKept
    // And a state is not said to it: the commit would change what the table is.
    an[IllegalStateException] shouldBe thrownBy(
      states().say(without, orders, state(1, by), None, by)
    )
    versionOf(without) shouldBe 1L

    // Saved under a batch that the table does not have: none of the sequence, or one before.
    val beyond = newTable("read-beyond")
    states().say(beyond, orders, state(2, by), None, by) shouldBe a[Answer.Said]
    unreadable(states().read(beyond, orders)) should include(
      "is of the batch 2, and the table has no batch of the sequence"
    )
    write(beyond, batch(orders, 1)) shouldBe true
    unreadable(states().read(beyond, orders)) should include(
      "is of the batch 2, and the last batch of the sequence that the table has is 1"
    )
    // It is said over by whoever read it: an action that sets the state as the table is.
    states().read(beyond, orders) should matchPattern {
      case Read.Unreadable(_, Some(saved)) if saved == state(2, by) =>
    }
    states().say(beyond, orders, state(1, by), Some(state(2, by)), by) shouldBe a[Answer.Said]
    states().read(beyond, orders) shouldBe Read.Saved(state(1, by))

    // A document under the name of the sequence that is no state, or of another format.
    val other = newTable("read-other")
    sayAsItIs(other, orders, """{"format":2,"batch":1}""")
    unreadable(states().read(other, orders)) should include("its format is 2")
    // Nothing is said in place of it by a run that read a state there, or none.
    states().say(other, orders, state(1, by), None, by) shouldBe a[Answer.Anothers]
    states().say(other, orders, state(1, by), Some(state(1, by)), by) shouldBe a[Answer.Anothers]
  }

  test("a state whose version another writer took is asked for again from the table as it is") {
    val table = newTable("lost-once")
    val by = run()
    // A batch of another sequence takes the version that the state was to be said at.
    val beaten = states(between = once(write(table, batch(returns, 1)) shouldBe true: Unit))

    beaten.say(table, orders, before(1, by), None, by) shouldBe Answer.Said(2L, 1)

    states().read(table, orders) shouldBe Read.Saved(before(1, by))
    countOf(table) shouldBe 1L
  }

  test("a state that loses its version as many times as it may ask is not said, and says so") {
    val table = newTable("lost-always")
    val by = run()
    val number = new AtomicLong(0)
    val beaten = states(
      attempts = 3,
      between = () => write(table, batch(returns, number.incrementAndGet())) shouldBe true: Unit
    )

    beaten.say(table, orders, before(1, by), None, by) shouldBe Answer.VersionLost(3)

    versionOf(table) shouldBe 3L
    states().read(table, orders) shouldBe Read.Beginning
    // The table may be asked again.
    states().say(table, orders, before(1, by), None, by) shouldBe Answer.Said(4L, 0)
  }

  test("the states of the sequences of a table are said in one commit, or none of them is") {
    val table = newTable("all-or-none")
    val (ours, theirs) = (run(), run())
    write(table, batch(orders, 1)) shouldBe true
    write(table, batch(returns, 1)) shouldBe true
    val (ofOrders, ofReturns) = (state(1, ours), state(1, ours))

    // Both in the one commit, which is the third of the table.
    states().sayAll(
      table,
      Seq(Saying(orders, ofOrders, None), Saying(returns, ofReturns, None)),
      ours
    ) shouldBe Answer.Said(3L, 0)
    states().read(table, orders) shouldBe Read.Saved(ofOrders)
    states().read(table, returns) shouldBe Read.Saved(ofReturns)

    // Another sets the state of one of them. What read both before it says neither: not that
    // of the sequence that was set, and not that of the other, which is as it was read.
    val set = state(1, theirs).copy(from = SequenceState.From.RecoverState)
    states().say(table, returns, set, Some(ofReturns), theirs) shouldBe Answer.Said(4L, 0)
    val both = Seq(
      Saying(orders, before(2, ours), Some(ofOrders)),
      Saying(returns, before(2, ours), Some(ofReturns))
    )
    states().sayAll(table, both, ours) shouldBe Answer.Anothers(Some(Right(set)))
    versionOf(table) shouldBe 4L
    states().read(table, orders) shouldBe Read.Saved(ofOrders)
    states().read(table, returns) shouldBe Read.Saved(set)

    // And where it is set between the comparison and the commit: the version is another's,
    // and what looks again finds a state that it did not read.
    val later = state(1, theirs).copy(from = SequenceState.From.RecoverState)
    val beaten = states(between = once {
      states().say(table, orders, later, Some(ofOrders), theirs) shouldBe Answer.Said(5L, 0): Unit
    })
    beaten.sayAll(
      table,
      Seq(
        Saying(orders, before(2, ours), Some(ofOrders)),
        Saying(returns, before(9, ours), Some(set))
      ),
      ours
    ) shouldBe Answer.Anothers(Some(Right(later)))
    versionOf(table) shouldBe 5L
    states().read(table, returns) shouldBe Read.Saved(set)

    // Nothing to say is no commit.
    intercept[IllegalArgumentException](states().sayAll(table, Nil, ours))
    versionOf(table) shouldBe 5L
  }

  test("a state saved under the batch of a sequence while that batch is committed says nothing") {
    // What saves the state of a batch and the batch after it, at once (ADR-0037 §2): the state
    // is said, under a batch that is no longer the last, and counts for nothing.
    val table = newTable("saved-late")
    val by = run()
    write(table, batch(orders, 1)) shouldBe true
    val late = states(between = once(write(table, batch(orders, 2)) shouldBe true: Unit))

    late.say(table, orders, state(1, by), None, by) shouldBe Answer.Said(3L, 1)

    states().read(table, orders) shouldBe Read.InItsCommit(2L, Some(state(1, by)))
  }

  test("a run whose epoch is no longer in force says no state, and is told that it lost its turn") {
    val table = newTable("out-of-turn")
    val key = s"out-of-turn.${UUID.randomUUID()}/bronze"
    val earlier = turn(key, 1L)
    val first = before(1, earlier)
    states().say(table, orders, first, None, earlier) shouldBe Answer.Said(1L, 0)

    val after = turn(key, 2L)
    val from = System.nanoTime()
    val answer = states().say(table, orders, before(2, earlier), Some(first), earlier)

    info(s"MEASURE a state refused for its epoch: ${(System.nanoTime() - from) / 1000000} ms")
    answer shouldBe a[Answer.OutOfTurn]
    versionOf(table) shouldBe 1L
    states().read(table, orders) shouldBe Read.Saved(first)
    // The run that has the turn says it.
    states().say(table, orders, before(2, after), Some(first), after) shouldBe Answer.Said(2L, 0)
  }
}
