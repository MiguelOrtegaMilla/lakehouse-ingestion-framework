package lakehouse.ingestion.it.delta

import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import io.circe.Json
import lakehouse.ingestion.core.config.{SourceId, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.delta.{SequenceState, SequenceStates}
import lakehouse.ingestion.logstore.CommitContext
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * What the engine may assume of whatever keeps the state of a sequence in the table that it
 * writes (`SequenceStates`, ADR-0037 §5): how the state is read, and that it is said in place of
 * the one that was read, or not at all.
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

  /** The state that the batch `seq` of a sequence says, by a run: its bound moves to `seq`. */
  protected def state(seq: Long, by: CommitContext): SequenceState =
    SequenceState(
      controlPlane,
      RunId.of(by.runId).value,
      BatchSeq.of(seq).value,
      before = Json.obj("bound" -> Json.fromLong(seq - 1)),
      after = Json.obj("bound" -> Json.fromLong(seq))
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
    val first = state(1, theirs)
    states().say(table, orders, first, inPlaceOf = None, theirs) shouldBe Answer.Said(1L, 0)
    // The other read none, and the table has one by now: it says nothing.
    states().say(table, orders, state(1, ours), inPlaceOf = None, ours) shouldBe
      Answer.Anothers(Some(Right(first)))
    versionOf(table) shouldBe 1L
    states().read(table, orders) shouldBe Read.Before(first)

    // In place of the one that was read, it is said.
    val second = state(2, theirs)
    states().say(table, orders, second, Some(first), theirs) shouldBe Answer.Said(2L, 0)

    // Both have read the second, and both are at their commit, with the table compared: one
    // takes the version, and the other looks again and finds a state that it did not read.
    val third = state(3, theirs)
    val beaten = states(between = once {
      states().say(table, orders, third, Some(second), theirs) shouldBe Answer.Said(3L, 0): Unit
    })
    beaten.say(table, orders, state(3, ours), Some(second), ours) shouldBe
      Answer.Anothers(Some(Right(third)))
    versionOf(table) shouldBe 3L

    // And a state that changed since it was read, however long ago, is not said over.
    states().say(table, orders, state(4, ours), Some(second), ours) shouldBe
      Answer.Anothers(Some(Right(third)))
    versionOf(table) shouldBe 3L
    states().read(table, orders) shouldBe Read.Before(third)
    // The state of another sequence is none of it.
    states().say(table, returns, state(1, ours), inPlaceOf = None, ours) shouldBe
      Answer.Said(4L, 0)
    states().say(table, orders, state(4, theirs), Some(third), theirs) shouldBe Answer.Said(5L, 0)
  }

  test("the state of a sequence is read by its transaction: before its batch, and after it") {
    val table = newTable("read")
    val by = run()
    states().read(noTable("read-none"), orders) shouldBe Read.NoTable
    states().read(table, orders) shouldBe Read.Beginning

    val first = state(1, by)
    states().say(table, orders, first, None, by) shouldBe a[Answer.Said]
    // Said, and its rows not in the table: the sequence is where it was before the batch.
    states().read(table, orders) shouldBe Read.Before(first)
    write(table, batch(orders, 1)) shouldBe true
    states().read(table, orders) shouldBe Read.After(first)

    // The next batch says its own, and the transaction of the one before is behind it.
    val second = state(2, by)
    states().say(table, orders, second, Some(first), by) shouldBe a[Answer.Said]
    states().read(table, orders) shouldBe Read.Before(second)
    write(table, batch(orders, 2)) shouldBe true
    states().read(table, orders) shouldBe Read.After(second)
    // Another sequence of the table is at its beginning.
    states().read(table, returns) shouldBe Read.Beginning
    countOf(table) shouldBe 2L
  }

  test("a table that has no state of a sequence that can be read says so, and why") {
    val by = run()
    def unreadable(read: Read): String = read match {
      case Read.Unreadable(why) => why
      case asAState => fail(s"it was read as $asAState")
    }

    // A table that does not keep the state of its sequences.
    val without = newTable("read-without", keeps = false)
    unreadable(states().read(without, orders)) should include("does not keep the state")
    // And a state is not said to it: the commit would change what the table is.
    an[IllegalStateException] shouldBe thrownBy(
      states().say(without, orders, state(1, by), None, by)
    )
    versionOf(without) shouldBe 0L

    // A transaction of the sequence, and no state of it.
    val unsaid = newTable("read-unsaid")
    write(unsaid, batch(orders, 1)) shouldBe true
    unreadable(states().read(unsaid, orders)) should include("no state of it")

    // A transaction beyond the batch of its state.
    val beyond = newTable("read-beyond")
    states().say(beyond, orders, state(1, by), None, by) shouldBe a[Answer.Said]
    write(beyond, batch(orders, 2)) shouldBe true
    unreadable(states().read(beyond, orders)) should include("its state is of the batch 1")

    // A document under the name of the sequence that is no state, or of another format.
    val other = newTable("read-other")
    sayAsItIs(other, orders, """{"format":2,"batch":1}""")
    unreadable(states().read(other, orders)) should include("its format is 2")
    // Nothing is said in place of it by a run that read a state there, or none.
    states().say(other, orders, state(1, by), None, by) shouldBe a[Answer.Anothers]
  }

  test("a state whose version another writer took is asked for again from the table as it is") {
    val table = newTable("lost-once")
    val by = run()
    // A batch of another sequence takes the version that the state was to be said at.
    val beaten = states(between = once(write(table, batch(returns, 1)) shouldBe true: Unit))

    beaten.say(table, orders, state(1, by), None, by) shouldBe Answer.Said(2L, 1)

    states().read(table, orders) shouldBe Read.Before(state(1, by))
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

    beaten.say(table, orders, state(1, by), None, by) shouldBe Answer.VersionLost(3)

    versionOf(table) shouldBe 3L
    states().read(table, orders) shouldBe Read.Beginning
    // The table may be asked again.
    states().say(table, orders, state(1, by), None, by) shouldBe Answer.Said(4L, 0)
  }

  test("a run whose epoch is no longer in force says no state, and is told that it lost its turn") {
    val table = newTable("out-of-turn")
    val key = s"out-of-turn.${UUID.randomUUID()}/bronze"
    val before = turn(key, 1L)
    val first = state(1, before)
    states().say(table, orders, first, None, before) shouldBe Answer.Said(1L, 0)

    val after = turn(key, 2L)
    val from = System.nanoTime()
    val answer = states().say(table, orders, state(2, before), Some(first), before)

    info(s"MEASURE a state refused for its epoch: ${(System.nanoTime() - from) / 1000000} ms")
    answer shouldBe a[Answer.OutOfTurn]
    versionOf(table) shouldBe 1L
    states().read(table, orders) shouldBe Read.Before(first)
    // The run that has the turn says it.
    states().say(table, orders, state(2, after), Some(first), after) shouldBe Answer.Said(2L, 0)
  }

  test("a batch that writes nothing else is one commit: its transaction and its state, no row") {
    val table = newTable("alone")
    val by = run()
    val first = state(1, by)
    states().say(table, orders, first, None, by) shouldBe Answer.Said(1L, 0)
    write(table, batch(orders, 1)) shouldBe true // 2

    val second = state(2, by)
    states().commitAlone(table, orders, second, Some(first), by) shouldBe Answer.Said(3L, 0)

    // Committed at once: the transaction of the batch is in the commit of its state.
    states().read(table, orders) shouldBe Read.After(second)
    countOf(table) shouldBe 1L
    // A write of the batch under its number is one that the table has.
    write(table, batch(orders, 2)) shouldBe false
    // Nor is the number taken twice, by this or by a run that read the state of before.
    states().commitAlone(table, orders, second, Some(second), by) shouldBe Answer.AlreadyCommitted
    states().commitAlone(table, orders, second, Some(first), run()) shouldBe
      Answer.AlreadyCommitted
    versionOf(table) shouldBe 3L
    // In place of another than the one that the table has, the next batch is not committed.
    states().commitAlone(table, orders, state(3, by), Some(first), by) shouldBe
      Answer.Anothers(Some(Right(second)))
    states().commitAlone(table, orders, state(3, by), Some(second), by) shouldBe
      Answer.Said(4L, 0)
    states().read(table, orders) shouldBe Read.After(state(3, by))
  }

  test("the sequences that have a state in a table are listed, those of backfills among them") {
    val table = newTable("listed")
    val by = run()
    states().sequencesIn(noTable("listed-none")) shouldBe empty
    states().sequencesIn(table) shouldBe empty

    states().say(table, returns, state(1, by), None, by) shouldBe a[Answer.Said]
    states().say(table, orders, state(1, by), None, by) shouldBe a[Answer.Said]
    val ofTheBackfill =
      state(1, by).copy(backfill = Some(Json.obj("chunk" -> Json.fromString("P1D"))))
    states().say(table, backfillOfOrders, ofTheBackfill, None, by) shouldBe a[Answer.Said]
    // A transaction is not a state: a sequence that wrote and said none is not among them.
    write(table, batch(TxnAppId.of(SourceId.parse("shop.refunds").value, Layer.Bronze), 1)) shouldBe
      true

    val listed = Vector(orders, backfillOfOrders, returns)
    states().sequencesIn(table) shouldBe listed
    states().read(table, backfillOfOrders) shouldBe Read.Before(ofTheBackfill)
    // They are in the state of the table, and not in the commits that said them.
    checkpointed(table)
    states().sequencesIn(table) shouldBe listed
    states().read(table, returns) shouldBe Read.Before(state(1, by))
  }
}
