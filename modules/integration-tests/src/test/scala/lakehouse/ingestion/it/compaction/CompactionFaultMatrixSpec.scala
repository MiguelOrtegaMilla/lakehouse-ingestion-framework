package lakehouse.ingestion.it.compaction

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Await
import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.{CompactionPoint, FaultHooks, FaultPoint, RunJobs}
import lakehouse.ingestion.it.support.{Died, HeldTasks}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The matrix of faults of a compaction, in one JVM (discovery §17, P11.8 f): each fault point
 * that a compaction reaches (`CompactionPoint`), and each point of the LogStore inside its
 * commit, for each kind of compaction, with a fault there, and what comes after it. It is to a
 * compaction what `FaultMatrixSpec` and `SilverFaultMatrixSpec` are to a batch; a compaction has
 * no batch to finish, and what the next compaction of its table finishes is what the control
 * plane says of the one that ended halfway (`AbandonedCompactionSpec`).
 *
 * '''The kinds''' are what a compaction holds while it compacts (ADR-0031 §2, ADR-0033): a
 * table of Bronze, whole, under the lease of the table alone; the partition of a source in a
 * table of Silver, the same; and that partition under the leases of the sources that write it,
 * as the last attempt of a compaction is, which here is its only one.
 *
 * '''The columns.''' A compaction that dies at the point. Its source goes on meanwhile, and
 * takes a batch more; the next compaction of the table takes its lease over, says what the one
 * that died had committed, or that it had committed nothing, and puts together what there is.
 * Each row is in the table once, and nothing is held nor waited for. A compaction that dies
 * inside its commit, at each point of the LogStore: with nothing durable, with its commit
 * durable and not published, and with it published. A compaction whose leases are taken over
 * once it has committed, by the next, which says what it did: the one that lost them goes on,
 * and says that it lost them. And a compaction that fails after its commit and is tried again;
 * one that loses its lease with a job of it in course; and a batch that a run of the source
 * left halfway, written or not, with a compaction of its table before the run that finishes it.
 *
 * '''A compaction that dies in this JVM gives up the leases of its writers on its way out''',
 * as it does for a fatal error of the JVM, and leaves that of its table to run out; one that is
 * killed gives up nothing, and is in `KilledCompactionSpec`. The lease of a run that died is
 * made to run out in the database, as in the other matrices.
 */
final class CompactionFaultMatrixSpec extends AnyFunSuite with Matchers with CompactionSuite {

  import CompactionFaultMatrixSpec._

  private val muchLater = laterStill.plusSeconds(60)

  /** A table of a kind with files to put together, of a source of its own. */
  final private class Cell(val kind: Kind) {

    val source: Source = kind.layer match {
      case Layer.Bronze =>
        val orders = fileSource()
        toBronze(orders, "f1.csv", "id,name\n1,a\n")
        toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
        toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
        orders
      case Layer.Silver => twoFilesInSilver()
    }

    val table: TableLocation = kind.layer match {
      case Layer.Bronze => bronze(source)
      case Layer.Silver => silver(source)
    }

    /** The files that there are to put together, and the version that the table has them at. */
    val files: Int = filesOf(table)
    val before: Long = versionAt(table)

    def compact(
        hooks: FaultHooks = FaultHooks.Off,
        on: SparkSession = spark
    ): Compactions.Outcome =
      compactionsOn(on, attempts = kind.attempts, hooks = hooks)
        .compact(source, versionOf(source), kind.layer)

    /** The source takes a batch more, of a key that it did not have: a file more in the table. */
    def goesOn(): Unit = kind.layer match {
      case Layer.Bronze => toBronze(source, "f4.csv", "id,name\n4,d\n", muchLater): Unit
      case Layer.Silver =>
        toBronze(source, "a3.csv", "id,amount\n4,40\n", laterStill)
        ingested(toSilver(source)): Unit
    }

    /** The keys of the rows of the table, each as many times as it is there. */
    def keys: Seq[String] = kind.layer match {
      case Layer.Bronze => rowsOf(source).map(_._1)
      case Layer.Silver => amountsOf(source).map(_._1)
    }

    /** The commit of a compaction of the kind that put together every file that there was. */
    def all: (Compaction, (Long, Long, Long)) = kind.how -> ((before + 1, files.toLong, 1L))
  }

  /** The table of a cell has one file and each of `keys` once, and nothing is held or waited for. */
  private def settled(cell: Cell, keys: Seq[String]): Unit = {
    filesOf(cell.table) shouldBe 1
    cell.keys shouldBe keys
    holderOf(cell.table) shouldBe None
    cell.kind.layer match {
      case Layer.Bronze => assertLedger(cell.source): Unit
      // The ledger of a source that was run into Silver is asked for as the test ends.
      case Layer.Silver =>
        val lease = database.run(Leases.find(_, LeaseKey.of(cell.source.id, Layer.Silver))).value
        (lease.holder, lease.awaited) shouldBe ((None, None)): Unit
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The points
  // ---------------------------------------------------------------------------------------------

  Kind.All.foreach { kind =>
    test(
      s"${kind.name}: a compaction reaches the ${kind.points.size} fault points of its " +
        "column, in order"
    ) {
      val cell = new Cell(kind)
      val seen = ArrayBuffer.empty[CompactionPoint]
      val hooks = new FaultHooks {
        override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
        override def compacting(point: CompactionPoint, run: RunStart): Unit = {
          run.kind shouldBe RunKind.Compact
          seen += point: Unit
        }
      }

      val done = compacted(cell.compact(hooks))

      seen.toSeq shouldBe kind.points
      val commit = done.compaction.value.commit.value
      done.compaction.value shouldBe kind.how.copy(commit = Some(commit))
      (commit.version, commit.filesRemoved, commit.filesAdded) shouldBe cell.all._2
      settled(cell, Seq("1", "2", "3"))
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A compaction that dies
  // ---------------------------------------------------------------------------------------------

  /**
   * What comes after a compaction of a cell that ended halfway, with its lease run out: its
   * source goes on, and the next compaction of the table takes the lease over, says what the one
   * that died left, as `left` has it, and puts together what there is.
   */
  private def recovers(cell: Cell, dead: RunId, left: Left): Unit = {
    cell.goesOn()

    val next = compacted(cell.compact())

    // The run that died is ended as abandoned, and its row says nothing of what it did.
    val record = runOf(dead)
    record.status shouldBe RunStatus.Abandoned
    record.compaction shouldBe None
    left match {
      case Left.NotLooked =>
        record.compactionFrom shouldBe None
        saidOf(dead) shouldBe None
      case Left.Nothing =>
        record.compactionFrom shouldBe Some(cell.before)
        saidOf(dead).value shouldBe SaidOfTheDead(next.run.toString, None)
      case Left.Committed =>
        record.compactionFrom shouldBe Some(cell.before)
        saidOf(dead).value shouldBe SaidOfTheDead(next.run.toString, Some(cell.all))
    }
    // The next puts together what there is: what the one that died left, one file or every
    // file that there was, and the file of the batch that came after it.
    val did = next.compaction.value
    val commit = did.commit.value
    did shouldBe cell.kind.how.copy(commit = Some(commit))
    (commit.filesRemoved, commit.filesAdded) shouldBe
      ((if (left == Left.Committed) 2L else cell.files + 1L, 1L))
    settled(cell, Seq("1", "2", "3", "4"))
  }

  // At a point of its own: with its lease, with those of its writers, and once it has committed.
  for (kind <- Kind.All; point <- kind.points) {
    val left = leftAt(point)
    test(s"${kind.name}: a compaction that dies at $point ${left.said}") {
      val cell = new Cell(kind)

      intercept[Died](cell.compact(compactingAt(point)(_ => throw new Died)))

      // As a process that died leaves it: its run running, and the lease of its table held.
      val dead = holderOf(cell.table).value
      runOf(dead).status shouldBe RunStatus.Running
      filesOf(cell.table) shouldBe (if (left == Left.Committed) 1 else cell.files)
      runsOut(leaseOf(cell.table))
      recovers(cell, dead, left)
    }
  }

  // Inside its commit, at a point of the LogStore: under the lease of its table alone, and held
  // to the epochs of the leases of its writers as well (ADR-0033 §3). A partition of Silver with
  // no lease of a writer commits as a table of Bronze does.
  for (kind <- Seq(Kind.Bronze, Kind.UnderLeases); point <- LogPoint.All) {
    val left = leftInside(point)
    test(s"${kind.name}: a compaction that dies at $point of its commit ${left.said}") {
      val cell = new Cell(kind)

      val dead = diesAtItsCommit(point, cell.table)(cell.compact())

      recovers(cell, dead, left)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A compaction whose leases are taken over once it has committed
  // ---------------------------------------------------------------------------------------------

  Kind.All.foreach { kind =>
    test(
      s"${kind.name}: a compaction whose leases are taken over once it has committed is said " +
        "by the one that took them, and says that it lost them"
    ) {
      val cell = new Cell(kind)
      var taker = Option.empty[Compactions.Outcome]

      val lost = notCompacted(cell.compact(compactingAt(CompactionPoint.AfterItsCommit) { _ =>
        // Frozen past its leases: they run out, and another compaction of the table takes them.
        runsOut(leaseOf(cell.table))
        if (kind.how.underLeases) runsOut(LeaseKey.of(cell.source.id, Layer.Silver))
        taker = Some(elsewhere(session => cell.compact(on = session)))
      }))

      // The one that took them found the commit of the other in the log, and nothing to put
      // together: one commit of a compaction is in the table.
      val next = compacted(taker.value)
      next.compaction.value shouldBe kind.how
      saidOf(lost.run).value shouldBe SaidOfTheDead(next.run.toString, Some(cell.all))
      compactionsIn(cell.table).map(_._1) shouldBe Seq(cell.before + 1)
      // And the one that lost them says so, as its row does, written by the other.
      lost.failure shouldBe FailureClass.Transient
      lost.message should include("lost the lease of")
      val record = runOf(lost.run)
      record.status shouldBe RunStatus.Abandoned
      record.compaction shouldBe None
      settled(cell, Seq("1", "2", "3"))
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A compaction that fails after its commit, and one that loses its lease with a job in course
  // ---------------------------------------------------------------------------------------------

  test(
    "a compaction that fails after its commit for a reason that passes is tried again, finds " +
      "its commit, and compacts nothing more"
  ) {
    val cell = new Cell(Kind.Bronze)
    val reached = new AtomicInteger

    val done = compacted(cell.compact(compactingAt(CompactionPoint.AfterItsCommit) { _ =>
      if (reached.incrementAndGet() == 1)
        throw RunFailedException.transient("the storage of the lake gave no answer")
    }))

    // It did not compact again: it found the commit that it had made, and said it.
    reached.get shouldBe 1
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Kind.Bronze.how.copy(commit = Some(commit))
    (commit.version, commit.filesRemoved, commit.filesAdded) shouldBe cell.all._2
    compactionsIn(cell.table).map(_._1) shouldBe Seq(cell.before + 1)
    val record = runOf(done.run)
    record.status shouldBe RunStatus.Succeeded
    record.compaction shouldBe done.compaction
    record.compactionFrom shouldBe Some(cell.before)
    record.counts.retries shouldBe Some(1)
    saidOf(done.run) shouldBe None
    settled(cell, Seq("1", "2", "3"))
  }

  test(
    "a compaction that loses its lease with a job of it in course has its jobs stopped, " +
      "commits nothing, and says that it lost it"
  ) {
    val cell = new Cell(Kind.Bronze)
    // Every task of a job of a run waits where it starts: the compaction has a job running for
    // as long as the test says, whatever it has to do.
    val hold = HeldTasks.hold(RunJobs.TagPrefix)
    try {
      // With a lease short enough for its heartbeat to find it lost within seconds.
      val running = meanwhile { session =>
        compactionsOn(session, leases = LeaseTiming(12.seconds))
          .compact(cell.source, versionOf(cell.source), Layer.Bronze)
      }
      withClue("a task of the compaction waits where it starts: ") {
        hold.awaitHeld(1.minute) shouldBe true
      }
      val first = holderOf(cell.table).value

      // Its lease runs out, and another compaction of the table takes it over, and dies.
      runsOut(leaseOf(cell.table))
      diesBeforeItLooks(cell.source, Layer.Bronze, cell.table)

      // The one that lost it is told by its heartbeat, with its tasks still held: its jobs are
      // stopped, whoever ran it is told at once, and it ends.
      val lost = notCompacted(Await.result(running, 1.minute))
      lost.run shouldBe first
      lost.failure shouldBe FailureClass.Transient
      lost.message should include(s"lost the lease of ${leaseOf(cell.table)}")
      runOf(first).status shouldBe RunStatus.Abandoned
      // The tasks that waited go on, find that they were killed, and end: the cores that they
      // had are free for whoever reads the table next. Nothing of it was committed.
      hold.letGo()
      compactionsIn(cell.table) shouldBe empty
      filesOf(cell.table) shouldBe cell.files

      // And the next compaction of the table puts its files together, and says that the one
      // that lost its lease committed nothing, if it had looked at the table by then.
      val next = compacted(cell.compact())
      next.compaction.value.commit.value.filesRemoved shouldBe cell.files.toLong
      saidOf(first).flatMap(_.committed) shouldBe None
      settled(cell, Seq("1", "2", "3"))
    } finally hold.letGo()
  }

  // ---------------------------------------------------------------------------------------------
  // A batch that a run of the source left halfway, and a compaction of its table
  // ---------------------------------------------------------------------------------------------

  test(
    "a batch of Bronze that a run wrote and did not commit is committed as it was written " +
      "by the next run, with its table compacted in between"
  ) {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    drop(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    val third = service(at = laterStill.plusSeconds(3600))
    // The run dies with its rows in Bronze and its batch planned.
    intercept[Died] {
      launch(
        orders,
        service(
          hookAt(FaultPoint.AfterBronzeCommit)(_ => throw new Died),
          at = laterStill.plusSeconds(3600)
        )
      )
    }
    batchOf(batchId(orders, 3)).status shouldBe BatchStatus.Planned
    filesOf(bronze(orders)) shouldBe 3

    // A compaction takes the lease of no source: it compacts the table as it is, the files of
    // the batch that is not committed among them.
    val done = compacted(compact(orders, Layer.Bronze))
    done.compaction.value.commit.value.filesRemoved shouldBe 3L
    batchOf(batchId(orders, 3)).status shouldBe BatchStatus.Planned

    // The next run of the source finds the batch in its table, by its transaction, which the
    // compaction did not take away, and commits it with nothing read.
    expire(orders)
    launch(orders, third) shouldBe a[Outcome.RolledForward]
    batchOf(batchId(orders, 3)).status shouldBe BatchStatus.Committed
    filesOf(bronze(orders)) shouldBe 1
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "a batch of Silver that a run planned and did not write is made by the next run, with " +
      "its table compacted under the lease that the run left"
  ) {
    val ours = twoFilesInSilver()
    toBronze(ours, "a3.csv", "id,amount\n1,11\n", laterStill)
    // The run dies with its batch planned and nothing of it written, and its lease runs out.
    dies(ours, FaultPoint.AfterPlan)
    val dead = holderOfSilver(ours).value
    statuses(ours).last shouldBe ((3L, "PLANNED"))

    // The compaction takes the lease over, as a run of the source would have, and the run
    // that let it run out is ended as abandoned; it finishes no batch.
    val done = compacted(compactionsOn(attempts = 0).compact(ours, versionOf(ours), Layer.Silver))
    runOf(dead).status shouldBe RunStatus.Abandoned
    done.compaction.value.underLeases shouldBe true
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
    statuses(ours).last shouldBe ((3L, "PLANNED"))

    // The next run of the source makes the batch that it finds planned, on the compacted table.
    ingested(toSilver(ours))
    statuses(ours) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"), (3L, "COMMITTED"))
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")
    holderOfSilver(ours) shouldBe None
  }
}

object CompactionFaultMatrixSpec {

  /**
   * What a compaction holds while it compacts.
   *
   * @param attempts the attempts that it has with no lease of its writers: none, for one that
   *   takes their leases at once
   * @param how how it compacts: of its table whole or not, and under those leases or not
   * @param points the points that it reaches, in order
   */
  sealed abstract class Kind(
      val name: String,
      val layer: Layer,
      val attempts: Int,
      val how: Compaction,
      val points: Seq[CompactionPoint]
  )

  // Not in `Kind`: a kind that is asked for before the others would start them all, itself
  // among them, before it is made.
  private val WithNoLeaseOfAWriter =
    Seq(CompactionPoint.WithItsLease, CompactionPoint.AfterItsCommit)

  object Kind {

    case object Bronze
        extends Kind(
          "a table of Bronze",
          Layer.Bronze,
          attempts = 3,
          Compaction(whole = true, underLeases = false, commit = None),
          WithNoLeaseOfAWriter
        )

    case object Silver
        extends Kind(
          "a partition of Silver",
          Layer.Silver,
          attempts = 3,
          Compaction(whole = false, underLeases = false, commit = None),
          WithNoLeaseOfAWriter
        )

    case object UnderLeases
        extends Kind(
          "a partition of Silver, under the leases of its writers",
          Layer.Silver,
          attempts = 0,
          Compaction(whole = false, underLeases = true, commit = None),
          CompactionPoint.All
        )

    val All: Seq[Kind] = Seq(Bronze, Silver, UnderLeases)
  }

  /** What a compaction that ended halfway left, for the next compaction of its table to find. */
  sealed abstract class Left(val said: String)

  object Left {

    /** It had not looked at its table: it committed nothing, and nobody looks for its commit. */
    case object NotLooked extends Left("is not looked for, having looked at no table")

    /** It had looked at its table, and its commit is not in the log. */
    case object Nothing extends Left("is found to have committed nothing")

    /** Its commit is in the log of its table. */
    case object Committed extends Left("is said by the next, with what it had compacted")
  }

  /** What a compaction that dies at a point of its own leaves. */
  def leftAt(point: CompactionPoint): Left = point match {
    case CompactionPoint.WithItsLease => Left.NotLooked
    case CompactionPoint.WithTheLeasesOfItsWriters => Left.Nothing
    case CompactionPoint.AfterItsCommit => Left.Committed
  }

  /**
   * What a compaction that dies at a point of the LogStore inside its commit leaves: a commit
   * that is durable is one, published or not, and a reader of the table publishes it.
   */
  def leftInside(point: LogPoint): Left = point match {
    case LogPoint.BeforeInsert => Left.Nothing
    case LogPoint.AfterInsert | LogPoint.AfterPublish => Left.Committed
  }
}
