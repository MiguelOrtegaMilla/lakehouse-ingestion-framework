package lakehouse.ingestion.it.vacuum

import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._
import scala.util.chaining._

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{LeasedRun, SavedStates}
import lakehouse.ingestion.engine.delta.{DeltaTableTransactions, SequenceState, SequenceStates}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, HeldTasks, TakenAtItsWord}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.SparkSession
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

  // -----------------------------------------------------------------------------------------------
  // A run that cannot save ends as it would have
  // -----------------------------------------------------------------------------------------------

  /** What the service warned of while `body` ran, with what `body` gave. */
  private def warnedBy[T](body: => T): (T, Seq[String]) = {
    val (value, logged) = CapturedLogs.of(classOf[IngestionService])(body)
    value -> logged.filter(_.level == Level.WARN).map(_.message)
  }

  /** What `save-state --due` would save of a source: its sequences that are due. */
  private def dueOf(of: Source): Seq[TxnAppId] =
    database.run(SavedStates.due(_)).filter(_.source == of.id).map(_.sequence)

  /** What the view `saved_states` says of where the state of each sequence of a source is. */
  private def viewOf(of: Source): Seq[(String, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT sequence, state FROM observability.saved_states WHERE source_id = ? " +
        "ORDER BY sequence",
      of.id.value
    ).map(row => (row.head, row(1)))
  }

  private def commitFile(table: TableLocation, version: Long): Path =
    directoryOf(table).resolve("_delta_log").resolve(f"$version%020d.json")

  /** `path` with `permissions` from now on, and what gives it back those that it had. */
  private def permitted(permissions: String, path: Path): () => Unit = {
    val before = Files.getPosixFilePermissions(path)
    Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(permissions))
    () => Files.setPosixFilePermissions(path, before): Unit
  }

  private def asTheSuperuser(sql: String): Unit = asSuperuser(c => update(c, sql): Unit)

  /**
   * A run that is to find nothing new and whose state is due, with one step of what saves
   * broken: `broken` gives the states that the run reads and says with, and `mend` puts back
   * what they broke.
   *
   * The run ends well, with one warning that says what it did not do; nothing is written
   * down, so the state is as due as it was, for `save-state --due` and for the view; and the
   * run after it saves the state, or finds it saved where the commit had been made.
   *
   * @param did how the warning says what the run did not do
   */
  private def endsWellAllTheSame(did: String)(
      broken: TableLocation => (SparkSession, DeltaTableTransactions) => SequenceStates
  )(mend: () => Unit): Unit = {
    val orders = twoBatches()
    val table = bronze(orders)
    val before = versionAt(table)
    lastBatchCommitted(sequence(orders), "20 days")
    dueOf(orders) shouldBe Seq(sequence(orders))

    val (outcome, warnings) =
      try
        warnedBy(
          launch(orders, service(at = laterStill.plusSeconds(3600), statesOf = broken(table)))
        )
      finally mend()

    val run = nothingNew(outcome)
    runOf(run).status shouldBe RunStatus.Succeeded
    runOf(run).counts.retries shouldBe None
    holderOf(orders) shouldBe None
    val warning = warnings.loneElement
    warning should startWith(
      s"the run $run found nothing new, and $did ${sequence(orders)} "
    )
    warning should include(s"the table at ${table.uri}: ")
    warning should include("The run ends as it would without it")
    warning should include("save-state --due and observability.saved_states list it")
    // A look that failed writes nothing down: the state is as due as it was.
    foundOf(orders) shouldBe empty
    dueOf(orders) shouldBe Seq(sequence(orders))
    viewOf(orders) shouldBe Seq((sequence(orders).value, "due"))

    nothingNew(again(orders))
    statesSaidIn(table) shouldBe Seq(before + 1)
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))
    dueOf(orders) shouldBe empty
    viewOf(orders) shouldBe Seq((sequence(orders).value, "saved"))
    assertLedger(orders)
  }

  test(
    "a run that finds nothing new and cannot ask whether its state is due ends well, with a " +
      "warning, and its state is as due as it was"
  ) {
    endsWellAllTheSame("could not ask whether the state of") { _ =>
      // The control plane refuses the question, and nothing else that the run asks of it.
      asTheSuperuser("REVOKE SELECT ON control.saved_state FROM ingest_control")
      statesWith()
    }(() => asTheSuperuser("GRANT SELECT ON control.saved_state TO ingest_control"))
  }

  test(
    "a run that finds nothing new and cannot read what its table has saved ends well, with a " +
      "warning, and its state is as due as it was"
  ) {
    val mend = new AtomicReference[() => Unit](() => ())
    endsWellAllTheSame("did not save the state of") { table =>
      val last = commitFile(table, versionAt(table))
      permitted("---------", last).tap(_ => assume(!Files.isReadable(last), "may read any file"))()
      // The run reads what the table has saved before it plans, and what saves reads it again:
      // the second time, the last commit of the table cannot be read.
      statesWith(beforeRead = n => if (n == 2) mend.set(permitted("---------", last)))
    }(() => mend.get()())
  }

  test(
    "a run that finds nothing new and whose commit of its state is not made ends well, with " +
      "a warning, and its state is as due as it was"
  )(endsWellAllTheSame("did not save the state of")(_ => neverSaid)(() => ()))

  test(
    "a run that finds nothing new and cannot write down that it saved its state ends well, " +
      "with a warning, and the next run finds the state saved"
  ) {
    endsWellAllTheSame("did not save the state of") { _ =>
      // Once the state is said to the table, the control plane takes no row of what was found.
      statesWith(onceSaid =
        () =>
          asTheSuperuser(
            "ALTER TABLE control.saved_state ADD CONSTRAINT nothing_is_written_down " +
              "CHECK (false) NOT VALID"
          )
      )
    }(() =>
      asTheSuperuser(
        "ALTER TABLE control.saved_state DROP CONSTRAINT IF EXISTS nothing_is_written_down"
      )
    )
  }

  // -----------------------------------------------------------------------------------------------
  // The time that a run has to save in, and its lease
  // -----------------------------------------------------------------------------------------------

  /** The lease of the runs of a test, which have a third of it to save in. */
  @volatile private var lease = 2.minutes
  override protected def timing: LeaseTiming = LeaseTiming(lease)

  /** A run that is to find nothing new and whose state is due, under a lease of twelve seconds. */
  private def underAShortLease(
      of: Source,
      states: (SparkSession, DeltaTableTransactions) => SequenceStates
  ): (Outcome, Seq[String]) = {
    lease = 12.seconds
    try warnedBy(launch(of, service(at = laterStill.plusSeconds(3600), statesOf = states)))
    finally lease = 2.minutes
  }

  private def outOfTime(run: RunId, of: Source, warnings: Seq[String]): Unit = {
    val warning = warnings.loneElement
    warning should startWith(
      s"the run $run found nothing new, and did not save the state of ${sequence(of)} "
    )
    warning should include(
      "it did not fit in the time that a run has for it, 4s (a third of leases.ttl)"
    )
    warning should include("The run ends as it would without it"): Unit
  }

  test(
    "a run that reads its table for longer than a third of its lease to save its state has " +
      "the jobs of that read stopped, makes no commit, and ends well"
  ) {
    val orders = twoBatches()
    val table = bronze(orders)
    val before = versionAt(table)
    lastBatchCommitted(sequence(orders), "20 days")
    // A job of the look of what saves, on the thread of the run, whose task waits for as long
    // as the test holds it: what ends it is the time of the run running out.
    val hold = HeldTasks.hold("saving-its-state")
    val reading = statesWith(beforeRead =
      n => if (n == 2) spark.sparkContext.range(0L, 1L, numSlices = 1).count(): Unit
    )

    val (outcome, warnings) =
      try {
        val ended = underAShortLease(orders, reading)
        // The run has ended, and the task of its job waits still.
        hold.held shouldBe true
        ended
      } finally hold.letGo()

    val run = nothingNew(outcome)
    runOf(run).status shouldBe RunStatus.Succeeded
    outOfTime(run, orders, warnings)
    versionAt(table) shouldBe before
    foundOf(orders) shouldBe empty
    holderOf(orders) shouldBe None

    nothingNew(again(orders))
    foundOf(orders) shouldBe Seq(("2", "saved", "commit"))
    assertLedger(orders)
  }

  test(
    "a run whose time to save in is past when it comes to the commit that says its state " +
      "does not begin it, and ends well"
  ) {
    val orders = twoBatches()
    val table = bronze(orders)
    val before = versionAt(table)
    lastBatchCommitted(sequence(orders), "20 days")
    // Held at the look of what saves, where no job of Spark runs, for longer than its time.
    val held = statesWith(beforeRead = n => if (n == 2) Thread.sleep(5500))

    val (outcome, warnings) = underAShortLease(orders, held)

    val run = nothingNew(outcome)
    runOf(run).status shouldBe RunStatus.Succeeded
    outOfTime(run, orders, warnings)
    versionAt(table) shouldBe before
    statesSaidIn(table) shouldBe empty
    foundOf(orders) shouldBe empty

    nothingNew(again(orders))
    statesSaidIn(table) shouldBe Seq(before + 1)
    assertLedger(orders)
  }

  test(
    "a run that loses its lease while it saves its state ends as one that lost its lease, " +
      "and not as one that found nothing new"
  ) {
    val orders = twoBatches()
    val table = bronze(orders)
    val before = versionAt(table)
    lastBatchCommitted(sequence(orders), "20 days")
    val taker = new AtomicReference(Option.empty[LeasedRun])
    // At the look of what saves, the lease of the run runs out and another run takes it. The
    // run is told at its next renewal, within a third of its lease, and what saves fails
    // after that with a failure of its own.
    val taken = statesWith(beforeRead = { n =>
      if (n == 2) {
        expire(orders)
        taker.set(
          LeasedRun
            .open(database, starting(orders), versionOf(orders), timing, TakenAtItsWord)
            .toOption
        )
        Thread.sleep(5500)
        throw new java.io.IOException("the storage of the table failed")
      }
    })

    val (outcome, warnings) =
      try underAShortLease(orders, taken)
      finally taker.get.foreach(_.finish(RunEnd.Succeeded(RunCounts.Nothing)): Unit)

    taker.get should not be empty
    outcome match {
      case Outcome.Failed(_, failure, message) =>
        failure shouldBe FailureClass.Transient
        message should include(s"lost the lease of ${LeaseKey.of(orders.id, Layer.Bronze)}")
      case other => fail(s"the run did not lose its lease: $other")
    }
    warnings.filter(_.contains("The run ends as it would without it")) shouldBe empty
    versionAt(table) shouldBe before
    foundOf(orders) shouldBe empty
  }
}
