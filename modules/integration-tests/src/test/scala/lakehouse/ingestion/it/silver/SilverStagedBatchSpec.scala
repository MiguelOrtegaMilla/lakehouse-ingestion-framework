package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{ConnectorKind, Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.{BronzeAsSource, SilverPlan, SilverSequence, SilverStaging}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, Pace, StandardOutput, TakenAtItsWord}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A batch of Silver and its staging (`SilverStaging`), end to end: by the service, real Delta
 * through the coordinated LogStore and a real control plane.
 *
 * The rows of a batch are staged before anything is counted, and are what the batch is finished
 * with, whichever run finishes it and whatever it would make of Bronze by then; but where the log
 * of Bronze no longer makes the version of its plan, which its write asks Bronze at, and the
 * batch is given up (ADR-0029 §4). The staging is
 * emptied, and its files deleted, once the rows are in the table of Silver and before the batch
 * is committed, under the lease of its run: a run that dies after that leaves a batch that its
 * table has, which is committed with nothing read. A batch that is stopped for the rows that it
 * sets apart stays planned, and staged. And what a batch that is no longer planned left there is
 * emptied before the next is planned.
 *
 * What is emptied is deleted, so a run that lost its lease empties nothing: its batch is left
 * planned and staged for the run that has the lease, which finishes it.
 *
 * An operator who gives a batch up (`abandon-batch --layer silver`) has the staging swept first,
 * and the batch given up after: an action that stops between the two leaves a batch that no run
 * finishes, and that the action, asked again, gives up; one that lost its lease there says what
 * it deleted. A reset of the state of a source in Silver sweeps it too. Either deletes all that
 * is there, whatever the log says: the files that a write left with no commit among them.
 */
final class SilverStagedBatchSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  // As any suite of runs has them, but for the test of a run that loses its lease, which is
  // told so at its next renewal: twelve seconds there, renewed every four.
  private var leases = LeaseTiming(2.minutes)
  override protected def timing: LeaseTiming = leases

  // Every batch of the suite stages its rows, however few: what it holds is the staging.
  override protected def stagesFrom: Profile.Silver = Profile.Silver(stagingFromRows = 0L)

  private def staging(of: Source): TableLocation =
    locator.locate(Staging.table(of.id, Layer.Silver))

  private def staged(of: Source): Long =
    spark.read.format("delta").load(staging(of).uri).count()

  /** The files of rows under the staging of a source, whatever its log says of them. */
  private def files(of: Source): Seq[String] =
    Using.resource(Files.walk(Paths.get(URI.create(staging(of).uri)))) {
      _.iterator.asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.endsWith(".parquet"))
        .filterNot(_.toString.contains("_delta_log"))
        .map(_.getFileName.toString)
        .toSeq
    }

  /** What the commits of the staging of a source were, in their order. */
  private def operations(of: Source): Seq[String] =
    DeltaLog
      .forTable(spark, staging(of).uri)
      .getChanges(0L)
      .toSeq
      .flatMap(_._2.collectFirst { case info: CommitInfo => info.operation })

  /** What each `VACUUM` of the staging of a source deleted, as the commit that ends it says. */
  private def vacuumed(of: Source): Seq[Long] =
    DeltaLog
      .forTable(spark, staging(of).uri)
      .getChanges(0L)
      .toSeq
      .flatMap(_._2.collectFirst {
        case info: CommitInfo if info.operation == "VACUUM END" =>
          info.operationMetrics.value("numDeletedFiles").toLong
      })

  /** As a run says what the `VACUUM` of a staging deleted. */
  private def deleted(files: Long): String =
    if (files == 1L) "1 file was deleted" else s"$files files were deleted"

  private def emptyAndDeleted(of: Source): Unit = {
    staged(of) shouldBe 0L
    files(of) shouldBe empty: Unit
  }

  private def typed(rejected: String, id: String = newSourceId().value): Source =
    orders(id = id, columns = "amount: { silver: { type: int } }", rejected = rejected)

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "its rows are to be made again").value

  private def abandon(of: Source, seq: Long): OperatorActions.Outcome =
    actions.abandon(of, versionOf(of), BatchSeq.of(seq).value, asked, layer = Layer.Silver)

  private def done(outcome: OperatorActions.Outcome): OperatorActions.Outcome.Done =
    outcome match {
      case done: OperatorActions.Outcome.Done => done
      case other => fail(s"the action was not done: $other")
    }

  /**
   * Gives the batch `seq` of a source in Silver up in the control plane alone, by a run of the
   * test that holds the lease of Silver, with nothing asked of the staging: what the staging
   * holds is then of no batch that is planned.
   */
  private def givenUpInTheControlPlane(of: Source, seq: Long): Unit = {
    val run = LeasedRun
      .open(database, starting(of, Layer.Silver), versionOf(of), timing, TakenAtItsWord)
      .value
    run.abandon(
      BatchId(app(of), BatchSeq.of(seq).value),
      "given up by the test",
      None,
      RunEnd.Succeeded()
    ) shouldBe true: Unit
  }

  /** As the superuser: what the role of the engine may do in the control plane. */
  private def privilege(statement: String): Unit =
    asSuperuser(_.createStatement().execute(statement): Unit)

  /**
   * Has PostgreSQL do `action` with each commit that a run of `of` into Silver takes a version
   * for, while `body` runs: in the transaction of the LogStore that takes it, and for the
   * commits of no other source, by the key of the epoch that they are made under.
   *
   * @param action a statement of PL/pgSQL, of the text of this file
   */
  private def atEachClaimOf[T](of: Source, action: String)(body: => T): T = {
    val key = LeaseKey.of(of.id, Layer.Silver).value.replace("'", "''")
    asSuperuser { c =>
      Using.resource(c.createStatement()) { statement =>
        Seq(
          "CREATE SCHEMA IF NOT EXISTS staged_batch_spec",
          // As its owner: the role of the commit path has nothing in this schema.
          "CREATE OR REPLACE FUNCTION staged_batch_spec.at_claim() RETURNS trigger " +
            "LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN " + action + "; RETURN NEW; END $$",
          // After the row: it fires for a claim that took its version.
          "CREATE TRIGGER staged_batch_spec_at_claim AFTER INSERT ON " +
            s"delta_coordination.commit_entry FOR EACH ROW WHEN (NEW.epoch_key = '$key') " +
            "EXECUTE FUNCTION staged_batch_spec.at_claim()"
        ).foreach(statement.execute(_): Unit)
      }
    }
    try body
    finally
      privilege("DROP TRIGGER staged_batch_spec_at_claim ON delta_coordination.commit_entry")
  }

  /** What makes a claim fail, as a commit that is never made. */
  private val Refused = "RAISE EXCEPTION 'the commit is refused by the test'"

  /** The advisory lock that a claim waits for, while the test holds it. */
  private val HeldAt = 4210601L

  /**
   * Runs `action` with the first commit that it makes held in PostgreSQL until the lease of
   * Silver of `of` is taken over by another run, which it gives back with how the action ended.
   * The action goes on after that under an epoch that the LogStore still has in force, since a
   * run that takes a lease over announces nothing until it commits: what it deletes, it
   * deletes, and it learns that the lease is another's at the transaction that would end it.
   */
  private def takenOverInItsSweep(of: Source)(
      action: => OperatorActions.Outcome
  ): (OperatorActions.Outcome, LeasedRun) =
    Using.resource(pg.connectAsSuperuser(Database)) { holder =>
      holder.createStatement().execute(s"SELECT pg_advisory_lock($HeldAt)"): Unit
      atEachClaimOf(of, s"PERFORM pg_advisory_xact_lock($HeldAt)") {
        val running = Future(action)(ExecutionContext.global)
        // The action has its lease, was asked for it, and is inside its first commit.
        val deadline = System.nanoTime() + 1.minute.toNanos
        def waits: Boolean = asSuperuser { c =>
          query(
            c,
            "SELECT count(*)::text FROM pg_locks WHERE locktype = 'advisory' AND classid = 0 " +
              s"AND objid = $HeldAt AND NOT granted"
          ).head.head != "0"
        }
        while (!waits) {
          if (running.isCompleted) fail(s"the action ended outside its sweep: ${running.value}")
          if (System.nanoTime() > deadline) fail("the action never reached its sweep")
          Thread.sleep(50)
        }
        asSuperuser { c =>
          update(
            c,
            "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
              "WHERE lease_key = ?",
            LeaseKey.of(of.id, Layer.Silver).value
          ) shouldBe 1: Unit
        }
        val taker = LeasedRun
          .open(database, starting(of, Layer.Silver), versionOf(of), timing, TakenAtItsWord)
          .value
        holder.createStatement().execute(s"SELECT pg_advisory_unlock($HeldAt)"): Unit
        (Await.result(running, 2.minutes), taker)
      }
    }

  /**
   * Has PostgreSQL refuse, with the SQLState given, the transaction that ends an action of `of`
   * in Silver, while `body` runs: what it does to the table of the control plane that `at` names,
   * as a failure of the control plane that is not of the lease.
   */
  private def refusedAtItsEnd[T](at: (String, String), state: String)(body: => T): T = {
    val (table, when) = at
    asSuperuser { c =>
      Using.resource(c.createStatement()) { statement =>
        Seq(
          "CREATE SCHEMA IF NOT EXISTS staged_batch_spec",
          "CREATE OR REPLACE FUNCTION staged_batch_spec.at_end() RETURNS trigger " +
            "LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the end of the action is refused by " +
            s"the test' USING ERRCODE = '$state'; END $$$$",
          s"CREATE TRIGGER staged_batch_spec_at_end BEFORE UPDATE ON $table FOR EACH ROW " +
            s"WHEN ($when) EXECUTE FUNCTION staged_batch_spec.at_end()"
        ).foreach(statement.execute(_): Unit)
      }
    }
    try body
    finally privilege(s"DROP TRIGGER staged_batch_spec_at_end ON $table")
  }

  /** The batch of `of` given up, in the control plane. */
  private def givingUp(of: Source): (String, String) =
    "control.ingestion_batch" ->
      s"NEW.txn_app_id = '${app(of).value}' AND NEW.status = 'ABANDONED'"

  /** The state of `of` in Silver reset, in the control plane. */
  private def resetting(of: Source): (String, String) =
    "control.source_state" -> s"NEW.source_id = '${of.id.value}' AND NEW.layer = 'silver'"

  /** A refusal that does not pass, and an answer that may: a failure of serialization. */
  private val DoesNotPass = "P0001"
  private val MayPass = "40001"

  /** The lease of Silver of a source runs out, as that of an action that ended unsettled. */
  private def runsOut(of: Source): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
        "WHERE lease_key = ?",
      LeaseKey.of(of.id, Layer.Silver).value
    ) shouldBe 1: Unit
  }

  /** Failed, with what it says. */
  private def failedWith(outcome: OperatorActions.Outcome, as: FailureClass): String =
    outcome match {
      case OperatorActions.Outcome.Failed(_, failure, message) if failure == as => message
      case other => fail(s"the action did not fail as $as: $other")
    }

  /** Failed as one that lost its lease: what it says, of the run that the action is. */
  private def lostItsLease(outcome: OperatorActions.Outcome, of: Source): String =
    outcome match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Transient, message) =>
        message should include(s"lost the lease of ${LeaseKey.of(of.id, Layer.Silver)}")
        message should not include "Nothing was changed"
        message
      case other => fail(s"the action did not lose its lease: $other")
    }

  test("a batch stages its rows, and its staging is emptied once they are in Silver") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n2,21\n")

    val (_, logged) =
      CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(ingested(toSilver(source)))

    silverRows(source).map(_._1) shouldBe Seq("1", "2")
    emptyAndDeleted(source)
    // One commit of the rows, one that takes them away, and a VACUUM that deletes their files.
    operations(source) shouldBe Seq("WRITE", "WRITE", "VACUUM START", "VACUUM END")
    // Which the run says, with the files that its VACUUM deleted, as the end of the VACUUM
    // says them (P11.3): the file of the rows, and the one with none that the commit that took
    // them away wrote, which no version holds.
    val added = DeltaLog
      .forTable(spark, staging(source).uri)
      .getChanges(0L)
      .next()
      ._2
      .count(_.isInstanceOf[AddFile])
      .toLong
    vacuumed(source).head should be > added
    logged.map(_.message).filter(_.contains("was emptied once its batch was written")) shouldBe
      Seq(
        s"the staging of ${source.id}/silver was emptied once its batch was written: " +
          deleted(vacuumed(source).head)
      )
    // And the next batch is one more of each, in the table that is there.
    toBronze(source, "b.csv", "id,amount\n3,30\n", anHourAgo.plusSeconds(60))
    ingested(toSilver(source))
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
    emptyAndDeleted(source)
    operations(source) should have size 8
  }

  test("a run that stages its rows and empties its staging prints nothing of its own") {
    // What a command writes to its standard output is its own lines alone (D-119), and a run
    // of the engine prints none: Delta prints what a VACUUM deleted, and the staging is
    // emptied by one. A test of a command gives it the stream that it writes to, and so does
    // not see what is printed to that of the process: this one looks at that.
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")

    // By `Console.out` or by `System.out`: a library may print by either.
    val (_, printed) = StandardOutput.printedBy(ingested(toSilver(source)))

    operations(source) shouldBe Seq("WRITE", "WRITE", "VACUUM START", "VACUUM END")
    printed shouldBe ""
  }

  test("a batch stopped for the rows that it sets apart stays staged, and is finished with them") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")

    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    statuses(strict) shouldBe Seq(1L -> "PLANNED")
    // The two rows that it takes, and the one that it sets apart, whole.
    staged(strict) shouldBe 3L

    // The source allows them: the batch is finished with the rows that it has, and says so.
    val lenient = typed(rejected = "0.9", id = strict.id.value)
    val (done, logged) =
      CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(ingested(toSilver(lenient)))
    done.counts.rowsRejected shouldBe Some(1L)
    logged.map(_.message).filter(_.contains("is finished with the rows that the run")) should
      have size 1
    logged.map(_.message).mkString should include("nothing of Bronze is read")
    statuses(lenient) shouldBe Seq(1L -> "COMMITTED")
    emptyAndDeleted(lenient)
  }

  test("a run that dies once the rows are in Silver leaves a batch that is committed unread") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    dies(source, FaultPoint.AfterSilverCommit)
    // It died before it let its rows go.
    staged(source) shouldBe 2L

    toSilver(source) shouldBe a[Outcome.RolledForward]

    statuses(source) shouldBe Seq(1L -> "COMMITTED")
    silverRows(source).map(_._1) shouldBe Seq("1", "2")
    emptyAndDeleted(source)
  }

  test("a run that lost its lease once its rows are in Silver deletes nothing that it staged") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    val lease = LeaseKey.of(source.id, Layer.Silver)
    @volatile var taker = Option.empty[LeasedRun]
    @volatile var stopped = Option.empty[Throwable]

    leases = LeaseTiming(12.seconds)
    val lost =
      try
        // With its rows in Silver, its lease runs out in the database and another run takes it,
        // which finishes nothing and announces nothing to the LogStore: the epoch of the first
        // is still the one in force for its tables, and nothing but the run itself keeps it from
        // emptying its staging. It is told at its next renewal, in a job that would take a minute.
        toSilver(
          source,
          hooks = hookAt(FaultPoint.AfterSilverCommit) { _ =>
            asSuperuser { c =>
              update(
                c,
                "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
                  "WHERE lease_key = ?",
                lease.value
              ) shouldBe 1: Unit
            }
            taker = Some(
              LeasedRun
                .open(
                  database,
                  starting(source, Layer.Silver),
                  versionOf(source),
                  timing,
                  TakenAtItsWord
                )
                .value
            )
            val pace = Pace.fresh()
            stopped = Try(
              spark.sparkContext.parallelize(0 until 24000, 2).map(Pace.paced(pace, 5L)).count()
            ).failed.toOption
          }
        )
      finally leases = LeaseTiming(2.minutes)

    stopped.value.getMessage should include(s"lost the lease of $lease")
    val said = failed(lost)
    said.failure shouldBe FailureClass.Transient
    said.message should include(s"lost the lease of $lease")
    // It let nothing go: the rows of its batch are staged as they were, in their files, by the
    // one commit that staged them, and the batch is planned still, with its rows in Silver.
    staged(source) shouldBe 2L
    files(source) should not be empty
    operations(source) shouldBe Seq("WRITE")
    statuses(source) shouldBe Seq(1L -> "PLANNED")
    silverRows(source).map(_._1) shouldBe Seq("1", "2")

    // The run that has the lease lets it go, and the next one finishes the batch.
    taker.value.finish(RunEnd.Failed(FailureClass.Transient, "stopped by the test")) shouldBe true
    toSilver(source) shouldBe a[Outcome.RolledForward]
    statuses(source) shouldBe Seq(1L -> "COMMITTED")
    emptyAndDeleted(source)
  }

  test("what a batch that is no longer planned left is emptied before the next batch is planned") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    givenUpInTheControlPlane(strict, 1)
    staged(strict) shouldBe 3L

    val left = files(strict).size

    val lenient = typed(rejected = "0.9", id = strict.id.value)
    val (_, logged) =
      CapturedLogs.under(classOf[SilverSequence].getName, Level.INFO)(ingested(toSilver(lenient)))

    // With the files that its VACUUM deleted (P11.3), the first of the run: the rows of the
    // batch that was given up, and more.
    vacuumed(lenient).head should be > left.toLong
    logged.map(_.message).filter(_.contains("left in it, and was emptied")) shouldBe Seq(
      s"the staging of ${strict.id} in Silver had what a batch that is no longer planned left " +
        s"in it, and was emptied: ${deleted(vacuumed(lenient).head)}"
    )
    statuses(lenient) shouldBe Seq(1L -> "ABANDONED", 2L -> "COMMITTED")
    emptyAndDeleted(lenient)
  }

  // ---------------------------------------------------------------------------------------------
  // abandon-batch and reset-state --layer silver
  // ---------------------------------------------------------------------------------------------

  // A batch planned at a version of Bronze that its log no longer makes cannot be finished with
  // what it staged: its write asks Bronze at that version for the keys and the partitioning.

  test("a staged range planned at a version that the log of Bronze no longer makes is given up") {
    givenUpPastItsLog(range = true, SilverPlan.Keeps.Staged)
  }

  test("and so is a staged rebuild, which the next makes again of the table as it is") {
    givenUpPastItsLog(range = false, SilverPlan.Keeps.Staged)
  }

  // Nor can one planned at a version that is then older than what Bronze keeps the files of a
  // version for: Delta no longer reads the table at that version for those.

  test("a staged range planned at versions that become older than Bronze keeps files is given up") {
    pastItsRetention(range = true, SilverPlan.Keeps.Staged)
  }

  test("and so is a staged rebuild planned at a version that becomes that old") {
    pastItsRetention(range = false, SilverPlan.Keeps.Staged)
  }

  test("a batch that an operator gives up has what it staged deleted first") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    staged(strict) shouldBe 3L
    val written = files(strict).size

    val (givenUp, logged) =
      CapturedLogs.under(classOf[OperatorActions].getName, Level.INFO)(done(abandon(strict, 1)))

    givenUp.message should include(s"the batch ${app(strict)}#1 was given up by the run")
    givenUp.message should endWith(
      s"its state as it is. What the staging of the source at ${staging(strict).uri} held was " +
        "deleted before the batch was given up"
    )
    logged.map(_.message) should contain(
      s"the run ${givenUp.run} deleted what the staging of ${strict.id} at " +
        s"${staging(strict).uri} held ($written files), and gives ${app(strict)}#1 up next"
    )
    statuses(strict) shouldBe Seq(1L -> "ABANDONED")
    holderOfSilver(strict) shouldBe None
    // Its rows and their files are gone with it: the commit that staged them, the one that took
    // them away, and the VACUUM that deleted their files.
    emptyAndDeleted(strict)
    operations(strict) shouldBe Seq("WRITE", "WRITE", "VACUUM START", "VACUUM END")

    // The next run has nothing to empty before it plans, and makes the rows again of Bronze.
    val lenient = typed(rejected = "0.9", id = strict.id.value)
    val (_, planned) =
      CapturedLogs.under(classOf[SilverSequence].getName, Level.INFO)(ingested(toSilver(lenient)))
    planned.map(_.message).filter(_.contains("left in it, and was emptied")) shouldBe empty
    statuses(lenient) shouldBe Seq(1L -> "ABANDONED", 2L -> "COMMITTED")
    silverRows(lenient, value = "id").map(_._1) shouldBe Seq("1", "3")
    emptyAndDeleted(lenient)
  }

  test("an abandon that stops between deleting what a batch staged and giving it up is redone") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data

    // The role of the engine can no longer give a batch up: the action deletes what the batch
    // staged, and the transaction that gives it up is refused.
    privilege("REVOKE UPDATE (abandoned_by_run) ON control.ingestion_batch FROM ingest_control")
    val stopped =
      try abandon(strict, 1)
      finally
        privilege("GRANT UPDATE (abandoned_by_run) ON control.ingestion_batch TO ingest_control")

    stopped match {
      case OperatorActions.Outcome.Failed(run, FailureClass.Permanent, message) =>
        message should include("(SQLState 42501)")
        (runOf(run).start.kind, runOf(run).status) shouldBe ((RunKind.Abandon, RunStatus.Failed))
      case other => fail(s"the action did not stop: $other")
    }
    holderOfSilver(strict) shouldBe None
    // What it staged is deleted, and the batch is planned still.
    emptyAndDeleted(strict)
    statuses(strict) shouldBe Seq(1L -> "PLANNED")

    // No run finishes it, and the run says the way on.
    val lenient = typed(rejected = "0.9", id = strict.id.value)
    val refused = failed(toSilver(lenient))
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(
      s"the rows that ${app(strict)}#1 staged at ${staging(strict).uri} cannot be used"
    )
    refused.message should include(
      "Give it up (abandon-batch --layer silver, with its number), again if it was given up before"
    )
    statuses(lenient) shouldBe Seq(1L -> "PLANNED")

    // Asked again, the action has nothing to delete, and gives the batch up.
    val givenUp = done(abandon(lenient, 1))
    givenUp.message should not include "was deleted"
    statuses(lenient) shouldBe Seq(1L -> "ABANDONED")
    ingested(toSilver(lenient)).batch.seq.value shouldBe 2L
    silverRows(lenient, value = "id").map(_._1) shouldBe Seq("1", "3")
    emptyAndDeleted(lenient)
  }

  test("a reset of Silver deletes what a batch that is no longer planned left in the staging") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(strict))
    toBronze(strict, "b.csv", "id,amount\n2,ten\n3,30\n", anHourAgo.plusSeconds(60))
    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    givenUpInTheControlPlane(strict, 2)
    staged(strict) shouldBe 2L

    val reset = done(actions.resetSilver(strict, versionOf(strict), asked))

    reset.message should endWith(
      s". What the staging of the source at ${staging(strict).uri} held, of no batch that is " +
        "planned, was deleted"
    )
    emptyAndDeleted(strict)
    statuses(strict) shouldBe Seq(1L -> "COMMITTED", 2L -> "ABANDONED")
    cursorOf(strict) shouldBe None
    // With nothing left there, a reset says nothing of it.
    done(actions.resetSilver(strict, versionOf(strict), asked)).message should not include
      "was deleted"
  }

  // ---------------------------------------------------------------------------------------------
  // What a write left with no commit, and an action that loses its lease in its sweep
  // ---------------------------------------------------------------------------------------------

  test("an abandon deletes the files that a write of the staging left with no commit, if old") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    // The first commit of the staging is refused: the run stops with the rows of its batch in
    // files that no commit holds, under a directory with no table, as a run that died before
    // that commit leaves them; and they were written longer ago than a lease lasts.
    failed(atEachClaimOf(source, Refused)(toSilver(source)))
    statuses(source) shouldBe Seq(1L -> "PLANNED")
    DeltaTable.isDeltaTable(spark, staging(source).uri) shouldBe false
    val orphans = files(source)
    orphans should not be empty
    val directory = Paths.get(URI.create(staging(source).uri))
    val long = FileTime.fromMillis(System.currentTimeMillis() - 2 * timing.ttl.toMillis)
    orphans.foreach(name => Files.setLastModifiedTime(directory.resolve(name), long): Unit)
    // And one just written, as by a run that took the lease over while the action was stopped
    // for longer than it lasts, and stages its rows there.
    val recent = s"part-00000-${java.util.UUID.randomUUID()}-c000.snappy.parquet"
    Files.copy(directory.resolve(orphans.head), directory.resolve(recent)): Unit

    val givenUp = done(abandon(source, 1))

    givenUp.message should endWith(
      s"What the staging of the source at ${staging(source).uri} held was deleted before the " +
        "batch was given up"
    )
    files(source) shouldBe Seq(recent)
    statuses(source) shouldBe Seq(1L -> "ABANDONED")
    // The next batch stages its rows in a table of its own making, and lets them go.
    ingested(toSilver(source)).batch.seq.value shouldBe 2L
    silverRows(source).map(_._1) shouldBe Seq("1", "2")
    emptyAndDeleted(source)
  }

  test("a reset deletes the files that a write of the staging left with no commit") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
    failed(atEachClaimOf(source, Refused)(toSilver(source)))
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
    givenUpInTheControlPlane(source, 2)
    // The table is as the last batch left it, with nothing in its log; the files of the next
    // are under it, which no commit holds.
    staged(source) shouldBe 0L
    operations(source) shouldBe Seq("WRITE", "WRITE", "VACUUM START", "VACUUM END")
    files(source) should not be empty

    val reset = done(actions.resetSilver(source, versionOf(source), asked))

    reset.message should endWith(
      s". What the staging of the source at ${staging(source).uri} held, of no batch that is " +
        "planned, was deleted"
    )
    files(source) shouldBe empty
    // Nothing to take away from the table: a VACUUM alone.
    operations(source) shouldBe
      Seq("WRITE", "WRITE", "VACUUM START", "VACUUM END", "VACUUM START", "VACUUM END")
  }

  test("an abandon that loses its lease in its sweep says what it deleted, and is asked again") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data

    val (outcome, taker) = takenOverInItsSweep(strict)(abandon(strict, 1))

    lostItsLease(outcome, strict) should endWith(
      s"What the staging of the source at ${staging(strict).uri} held was deleted, and the " +
        s"batch ${app(strict)}#1 was not given up: it is planned still. Give it up again " +
        s"(abandon-batch --source ${strict.id} --batch 1 --reason <text> --layer silver)"
    )
    emptyAndDeleted(strict)
    statuses(strict) shouldBe Seq(1L -> "PLANNED")

    // Once the run that took the lease over has let it go, the action asked again gives it up.
    taker.finish(RunEnd.Failed(FailureClass.Transient, "stopped by the test")) shouldBe true
    done(abandon(strict, 1)).message should not include "was deleted"
    statuses(strict) shouldBe Seq(1L -> "ABANDONED")
  }

  test("a reset that loses its lease in its sweep says what it deleted, and is asked again") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(strict))
    toBronze(strict, "b.csv", "id,amount\n2,ten\n3,30\n", anHourAgo.plusSeconds(60))
    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    givenUpInTheControlPlane(strict, 2)
    val cursor = cursorOf(strict)

    val (outcome, taker) =
      takenOverInItsSweep(strict)(actions.resetSilver(strict, versionOf(strict), asked))

    lostItsLease(outcome, strict) should endWith(
      s"What the staging of the source at ${staging(strict).uri} held, of no batch that is " +
        s"planned, was deleted, and the state of ${app(strict)} was not reset: ask again"
    )
    emptyAndDeleted(strict)
    cursorOf(strict) shouldBe cursor

    taker.finish(RunEnd.Failed(FailureClass.Transient, "stopped by the test")) shouldBe true
    done(actions.resetSilver(strict, versionOf(strict), asked)).message should not include
      "was deleted"
    cursorOf(strict) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // An action that fails after its sweep for another reason than its lease (ADR-0029 §7)
  // ---------------------------------------------------------------------------------------------

  test("an abandon refused at its end after its sweep says what it deleted, and is asked again") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data

    val refused = refusedAtItsEnd(givingUp(strict), DoesNotPass)(abandon(strict, 1))

    val message = failedWith(refused, FailureClass.Permanent)
    message should include("the end of the action is refused by the test")
    message should endWith(
      s"What the staging of the source at ${staging(strict).uri} held was deleted, and the " +
        s"batch ${app(strict)}#1 was not given up: it is planned still. Give it up again " +
        s"(abandon-batch --source ${strict.id} --batch 1 --reason <text> --layer silver)"
    )
    emptyAndDeleted(strict)
    statuses(strict) shouldBe Seq(1L -> "PLANNED")

    done(abandon(strict, 1)).message should not include "was deleted"
    statuses(strict) shouldBe Seq(1L -> "ABANDONED")
  }

  test("an abandon that cannot learn how its end went says what it deleted before it") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data

    val unsettled = refusedAtItsEnd(givingUp(strict), MayPass)(abandon(strict, 1))

    // Whether the batch was given up is not known: what was deleted is said, before that end.
    val message = failedWith(unsettled, FailureClass.Transient)
    message should include("could not learn whether the transaction that ends it was committed")
    message should endWith(
      s"What the staging of the source at ${staging(strict).uri} held was deleted before that " +
        "transaction"
    )
    emptyAndDeleted(strict)
    statuses(strict) shouldBe Seq(1L -> "PLANNED")

    runsOut(strict)
    done(abandon(strict, 1)).message should not include "was deleted"
    statuses(strict) shouldBe Seq(1L -> "ABANDONED")
  }

  test("a reset refused at its end after its sweep says what it deleted, and is asked again") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(strict))
    toBronze(strict, "b.csv", "id,amount\n2,ten\n3,30\n", anHourAgo.plusSeconds(60))
    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    givenUpInTheControlPlane(strict, 2)
    val cursor = cursorOf(strict)

    val refused = refusedAtItsEnd(resetting(strict), DoesNotPass) {
      actions.resetSilver(strict, versionOf(strict), asked)
    }

    val message = failedWith(refused, FailureClass.Permanent)
    message should include("the end of the action is refused by the test")
    message should endWith(
      s"What the staging of the source at ${staging(strict).uri} held, of no batch that is " +
        s"planned, was deleted, and the state of ${app(strict)} was not reset: ask again"
    )
    emptyAndDeleted(strict)
    cursorOf(strict) shouldBe cursor

    done(actions.resetSilver(strict, versionOf(strict), asked)).message should not include
      "was deleted"
    cursorOf(strict) shouldBe None
  }

  test("no batch is planned while the staging of its source has batches of another control plane") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    // The staging as the control plane of before left it, emptied: its log has the batches of
    // the sequence that were staged there, and the control plane of this run has none of them.
    SilverStaging.Properties
      .foldLeft(spark.range(0).toDF("id").write.format("delta")) { case (writer, (name, value)) =>
        writer.option(name, value)
      }
      .option("txnAppId", app(source).value)
      .option("txnVersion", 3L)
      .save(staging(source).uri)

    val refused = failed(toSilver(source))

    // Planned as #1, the batch would be staged by nothing: Delta writes nothing under a number
    // that the table has, and the batch would stay planned, for a staging that cannot be used.
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(
      s"the staging at ${staging(source).uri} has the batches of ${app(source)} up to #3, and " +
        "the control plane of this run has none of them"
    )
    refused.message should include("Nothing was planned, read or written")
    refused.message should include(
      "delete its directory, which holds nothing that is kept, and reset its registry " +
        s"(lakehouse-ingestion maintain-table reset --table ${staging(source).uri} " +
        "--profile <file> --password <reference> --reason <text>)"
    )
    statuses(source) shouldBe empty
  }
}
