package lakehouse.ingestion.it.ingestion

import java.nio.file.Files
import java.time.{Clock, Instant, OffsetDateTime, ZoneOffset}

import scala.annotation.tailrec
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import eu.rekawek.toxiproxy.model.ToxicDirection
import io.circe.Json
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.state.StoredWatermark
import lakehouse.ingestion.core.watermark.{BackfillRange, WatermarkPlan}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.connector._
import lakehouse.ingestion.engine.control.{Backfills, ControlDatabase, Leases, ProcessedFiles}
import lakehouse.ingestion.engine.files.{FileSourceConnector, Landing}
import lakehouse.ingestion.engine.jdbc.JdbcSourceConnector
import lakehouse.ingestion.engine.operator.{OperatorActions, StateRecovery}
import lakehouse.ingestion.engine.operator.OperatorActions.WatermarkReset
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService, RunEnded}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, Died}
import org.apache.logging.log4j.Level
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The transaction that ends a run, settled when it gives no answer (ADR-0022 §6), against a real
 * PostgreSQL behind a proxy that is cut for real. The control plane is reached through the proxy,
 * and the coordination database is not: what breaks is the end of a run, and nothing before it.
 *
 * An answer is lost as `PostgresCoordinationFaultSpec` loses one: the replies of the database are
 * held back, what the transaction writes is watched for on a path that the proxy does not touch,
 * and the proxy is cut once it is there, before the answer gets through. A transaction that does
 * not reach the database is cut by the proxy alone. Each test ends with the ledger.
 *
 * Every transaction that ends a run is settled in `LeasedRun`, and each of the four is made
 * here with its answer lost: the commit of a batch, the abandon of `abandon-batch`, the reset of
 * `reset-state`, and the commit of a chunk of a backfill, which moves the progress of the
 * backfill as well (P8.11). A reprocess commits as a run does, and has no test of its own.
 */
final class LostAnswerSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with ProxiedIngestionSuite
    with JdbcIngestionSuite {

  override protected def timing: LeaseTiming = LeaseTiming(12.seconds)

  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 30.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  /** How long each reply of the database is held back: the time there is to cut it off. */
  private val Held = 700.millis

  /** The name of what holds the replies back, in the proxy. */
  private val HeldBack = "held-back-replies"

  /**
   * A control plane that waits for a reply for longer than one is held back, and for a
   * connection for as long as the several replies that its login takes.
   */
  private val Patient = Timeouts(connect = 5.seconds, statement = 2.seconds)

  private val asked = OperatorRequest.of("ops.oncall", "the plan cannot be run").toOption.get

  // What the retries of a run log as they settle the transaction that ends it.
  private val Retries = "lakehouse.ingestion.engine.RunRetries"
  private val CommittedLost = "finds the transaction that ends it committed, and its answer lost"
  private val MadeAgain = "finds the transaction that ends it not committed, and makes it again"

  /** What the retries of the run logged while `body` ran, with what `body` gave. */
  private def settling[T](body: => T): (T, Seq[String]) = {
    val (value, logged) = CapturedLogs.under(Retries, Level.INFO)(body)
    (value, logged.map(_.message))
  }

  @tailrec
  private def eventually(deadline: Deadline)(condition: => Boolean): Unit =
    if (!condition) {
      if (deadline.isOverdue()) fail("the condition did not become true in time")
      Thread.sleep(25)
      eventually(deadline)(condition)
    }

  /**
   * From now on, the replies through the proxy are held back. Once `committed` is true, as the
   * suite reads it on its own path, the proxy is cut before the answer of the transaction that
   * made it true gets through, and is whole again a while after, with nothing held back: the run
   * reads its own row while the proxy is cut, and again until it is whole.
   */
  private def loseTheAnswer(committed: => Boolean): Unit = {
    val held = proxied.faulty.toxics().latency(HeldBack, ToxicDirection.DOWNSTREAM, Held.toMillis)
    Future {
      try eventually(30.seconds.fromNow)(committed)
      finally {
        cutFor(1500.millis)
        held.remove()
      }
    }: Unit
  }

  /** Nothing is held back by the proxy any more, whatever a test left. */
  private def heldBackNoMore(): Unit =
    proxied.faulty.toxics().getAll.asScala.foreach(_.remove())

  test("a run whose lease is taken with the answer lost goes on as the run that holds it") {
    // Found in review (P11.10 c): the transaction that takes the lease and writes the run is
    // committed, and its answer is lost. Made again, it found the lease held by its own run,
    // took it for busy, and failed for good as it wrote itself down as skipped for itself.
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")

    val (outcome, ends) = CapturedLogs.endsOf {
      try
        throughTheProxy(Patient) { control =>
          loseTheAnswer(holderOf(orders).nonEmpty)
          launch(orders, service(on = control))
        }
      finally heldBackNoMore()
    }

    // One run, which did what it was asked: its lease was its own all along.
    val done = ingested(outcome)
    asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text, status FROM control.ingestion_run WHERE source_id = ?",
        orders.id.value
      )
    } shouldBe Seq(Seq(done.run.toString, "SUCCEEDED"))
    ends shouldBe Seq(
      done.run.toString -> Map(RunEnded.Outcome -> "success", RunEnded.Status -> "SUCCEEDED")
    )
    // The failure that passed is counted, as that of any run that is tried again.
    runOf(done.run).counts.retries.value should be >= 1
    rowsOf(orders) shouldBe Seq(("1", 1L, "a.csv"))
    holderOf(orders) shouldBe None
    assertLedger(orders)
  }

  test("a run whose commit is made with its answer lost says that it ended well") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")

    val ((outcome, logged), ends) = CapturedLogs.endsOf {
      try
        settling(throughTheProxy(Patient) { control =>
          val losing = hookAt(FaultPoint.BeforeStateCommit) { batch =>
            loseTheAnswer(batchOf(batch.id).status == BatchStatus.Committed)
          }
          launch(orders, service(losing, on = control))
        })
      finally heldBackNoMore()
    }

    val done = ingested(outcome)
    // Its log ends as its row: what the row said, read once the answer was lost.
    ends shouldBe Seq(
      done.run.toString -> Map(RunEnded.Outcome -> "success", RunEnded.Status -> "SUCCEEDED")
    )
    // The answer was lost, and the row said what had happened.
    logged.filter(_.contains(CommittedLost)) should have size 1
    done.batch shouldBe batchId(orders, 1)
    runOf(done.run).status shouldBe RunStatus.Succeeded
    // Nothing was made again: the row is the one that the commit wrote.
    runOf(done.run).counts.retries shouldBe None
    done.counts.retries shouldBe None
    rowsOf(orders) shouldBe Seq(("1", 1L, "a.csv"))
    holderOf(orders) shouldBe None

    // Once, and not again: the next run has nothing new.
    launch(orders) shouldBe a[Outcome.NothingNew]
    assertLedger(orders)
  }

  test("an abandon-batch whose transaction is made with its answer lost says that it was done") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    intercept[Died](launch(orders, service(hookAt(FaultPoint.AfterPlan)(_ => throw new Died))))
    expire(orders)
    val planned = batchId(orders, 1)

    val (outcome, logged) =
      try
        settling(throughTheProxy(Patient) { control =>
          val actions =
            new OperatorActions(control, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)
          // An action has no point of its own to break it at: its replies are held back from
          // its start, and only the control plane is behind the proxy.
          loseTheAnswer(batchOf(planned).status == BatchStatus.Abandoned)
          actions.abandon(orders, versionOf(orders), planned.seq, asked)
        })
      finally heldBackNoMore()

    outcome shouldBe a[OperatorActions.Outcome.Done]
    logged.filter(_.contains(CommittedLost)) should have size 1
    batchOf(planned).status shouldBe BatchStatus.Abandoned
    runOf(outcome.run).status shouldBe RunStatus.Succeeded
    holderOf(orders) shouldBe None

    // The next run plans anew, and takes the file in the next batch.
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    rowsOf(orders) shouldBe Seq(("1", 2L, "a.csv"))
    assertLedger(orders)
  }

  /** The changes of the state of a source that `state_change_log` has: by which run. */
  private def changesOf(of: Source): Seq[String] = asSuperuser { c =>
    query(
      c,
      "SELECT run_id::text FROM control.state_change_log WHERE source_id = ? ORDER BY change_id",
      of.id.value
    ).map(_.head)
  }

  test("a reset-state whose transaction is made with its answer lost says that it was done") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    // Its Bronze table moved, which a reset lets through.
    val moved = fileSource(
      id = orders.id.value,
      table = Some(s"bronze/moved/${orders.id.value.replace('.', '_')}")
    )

    val (outcome, logged) =
      try
        settling(throughTheProxy(Patient) { control =>
          val actions =
            new OperatorActions(control, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)
          loseTheAnswer(changesOf(orders).nonEmpty)
          actions.reset(moved, versionOf(moved), WatermarkReset.Keep, asked)
        })
      finally heldBackNoMore()

    outcome shouldBe a[OperatorActions.Outcome.Done]
    logged.filter(_.contains(CommittedLost)) should have size 1
    // Made once, by the run of the reset, which ended well and tried nothing again.
    changesOf(orders) shouldBe Seq(outcome.run.toString)
    runOf(outcome.run).status shouldBe RunStatus.Succeeded
    runOf(outcome.run).counts.retries shouldBe None
    holderOf(orders) shouldBe None

    // The source goes on in its new table, and its file stays taken.
    launch(moved) shouldBe a[Outcome.NothingNew]
    drop(moved, "b.csv", "id\n2\n")
    ingested(launch(moved)).batch shouldBe batchId(moved, 2)
    assertLedger(moved)
  }

  test("a recover-state whose transaction is made with its answer lost says that it was done") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    // A control plane made anew over the lake: the table has a batch that it does not have.
    controlPlaneLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    val sequence = TxnAppId.of(orders.id, Layer.Bronze)
    def recoveries: Seq[Seq[String]] = asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text, taken_from, files_recorded::text FROM control.state_recovery " +
          "WHERE txn_app_id = ?",
        sequence.value
      )
    }
    val landed = () =>
      Vector(
        ProcessedFiles.Named(
          s"${directoryOf(orders).getFileName}/a.csv",
          Files.size(directoryOf(orders).resolve("a.csv")),
          Files.getLastModifiedTime(directoryOf(orders).resolve("a.csv")).toMillis
        )
      )
    val its =
      StateRecovery.Of(orders, Layer.Bronze, None, Some(connectors.bind(orders)), Some(landed))

    val (outcome, logged) =
      try
        settling(throughTheProxy(Patient) { control =>
          val actions =
            new OperatorActions(control, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)
          // The state, the file and the end of the run are one transaction: its answer is
          // the one that is lost.
          loseTheAnswer(recoveries.nonEmpty)
          actions.recover(its, versionOf(orders), asked, None)
        })
      finally heldBackNoMore()

    val done = outcome match {
      case OperatorActions.Recovered.By(_, done: OperatorActions.Outcome.Done) => done
      case other => fail(s"nothing was recovered: $other")
    }
    logged.filter(_.contains(CommittedLost)) should have size 1
    // Written once, by the run of the recovery, which ended well and tried nothing again.
    recoveries shouldBe Seq(Seq(done.run.toString, "commit", "1"))
    runOf(done.run).status shouldBe RunStatus.Succeeded
    runOf(done.run).counts.retries shouldBe None
    holderOf(orders) shouldBe None

    // The source goes on: its file stays taken, and the next one is the batch after.
    launch(orders) shouldBe a[Outcome.NothingNew]
    drop(orders, "b.csv", "id\n2\n")
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    assertLedger(orders)
  }

  test("a chunk of a backfill committed with its answer lost moves the backfill on, once") {
    def day(n: Int): Instant = Instant.parse(f"2025-01-$n%02dT00:00:00Z")
    val id = newSourceId().value
    val table = s"public.${id.replace('.', '_')}"
    asOwner { c =>
      execute(c, s"CREATE TABLE $table (id int PRIMARY KEY, updated_at timestamptz NOT NULL)")
      Seq(1 -> day(1).plusSeconds(3600), 2 -> day(2).plusSeconds(3600)).foreach { case (row, at) =>
        Using.resource(c.prepareStatement(s"INSERT INTO $table VALUES (?, ?)")) { insert =>
          insert.setInt(1, row)
          insert.setObject(2, OffsetDateTime.ofInstant(at, ZoneOffset.UTC))
          insert.executeUpdate(): Unit
        }
      }
    }
    // The regular sequence starts in 2026: the backfill reads what is before it.
    val orders = jdbcSource(
      table,
      load = """load:
               |  mode: incremental
               |  watermark: { column: updated_at, safety_margin: 1h, start: "2026-01-01T00:00:00Z" }""".stripMargin,
      id = id
    )
    val history = BackfillRequest(
      BackfillId.parse("history").toOption.get,
      BackfillRange.of(day(1), day(3)).toOption.get,
      Some(1.day)
    )
    val backfilling = OperatorRequest.of("ops.oncall", "the history").toOption.get
    def chunk(by: IngestionService): Outcome =
      by.backfill(orders, versionOf(orders), history, backfilling)
    def onTheControlPlane(control: ControlDatabase, hooks: FaultHooks): IngestionService =
      new IngestionService(
        control,
        ConnectorRegistry(new JdbcSourceConnector(SecretResolver(passwords.get))),
        spark,
        lakeRoot,
        timing,
        retries,
        Clock.fixed(Now, ZoneOffset.UTC),
        hooks
      )
    def progress: Option[(Long, RunId, Instant)] =
      database.run(Backfills.find(_, orders.id, Layer.Bronze, history.id)).flatMap(_.progress).map {
        p => (p.lastCommitted.value, p.updatedBy, StoredWatermark.fromJson(p.watermark).value.value)
      }

    val (outcome, logged) =
      try
        settling(throughTheProxy(Patient) { control =>
          val losing = hookAt(FaultPoint.BeforeStateCommit) { batch =>
            loseTheAnswer(batchOf(batch.id).status == BatchStatus.Committed)
          }
          chunk(onTheControlPlane(control, losing))
        })
      finally heldBackNoMore()

    val first = ingested(outcome)
    logged.filter(_.contains(CommittedLost)) should have size 1
    first.batch shouldBe BatchId(
      TxnAppId.backfill(orders.id, Layer.Bronze, history.id),
      BatchSeq.First
    )
    runOf(first.run).status shouldBe RunStatus.Succeeded
    runOf(first.run).counts.retries shouldBe None
    // The progress moved once, in the commit whose answer was lost: to the end of the chunk.
    progress shouldBe Some((1L, first.run, day(2)))
    database
      .run(Leases.find(_, LeaseKey.backfill(orders.id, Layer.Bronze, history.id)))
      .flatMap(_.holder) shouldBe None

    // The next chunk is the next day, and not the same one again; and then the backfill ends.
    val second = ingested(chunk(reading()))
    second.batch.seq.value shouldBe 2L
    WatermarkPlan.fromJson(batchOf(second.batch).plan).toOption.get.lower shouldBe Some(day(2))
    second.next shouldBe Outcome.Next.Ends
    progress.map(_._1) shouldBe Some(2L)
    assertLedger(orders)
  }

  test("a commit cut before it reaches the database is made again, as a retry of the run") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")

    val (outcome, logged) = settling(throughTheProxy() { control =>
      val cutOff = hookAt(FaultPoint.BeforeStateCommit)(_ => cutFor(3.seconds))
      launch(orders, service(cutOff, on = control))
    })

    val done = ingested(outcome)
    logged.exists(_.contains(MadeAgain)) shouldBe true
    logged.exists(_.contains(CommittedLost)) shouldBe false
    // What the run says it made again is what its row has.
    runOf(done.run).counts.retries.value should be >= 1
    done.counts.retries shouldBe runOf(done.run).counts.retries
    rowsOf(orders) shouldBe Seq(("1", 1L, "a.csv"))
    assertLedger(orders)
  }

  test("a run that cannot learn within its budget how its commit went ends in 3, and is found") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val short =
      Profile.Retries(budget = 4.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

    val started = System.nanoTime()
    val (outcome, ends) = CapturedLogs.endsOf(throughTheProxy() { control =>
      val cutOff = hookAt(FaultPoint.BeforeStateCommit)(_ => cut())
      launch(orders, service(cutOff, on = control, tries = short))
    })
    val took = (System.nanoTime() - started).nanos
    // Whether it ended well is not known to it: its log ends so, with no status of its row.
    ends shouldBe Seq(
      outcome.run.toString -> Map(RunEnded.Outcome -> "unknown", RunEnded.ErrorClass -> "transient")
    )

    val message = outcome match {
      case Outcome.Failed(_, FailureClass.Transient, said) => said
      case other => fail(s"the run did not fail as transient: $other")
    }
    message should startWith(
      s"the run ${outcome.run} could not learn whether the transaction that ends it was " +
        "committed: "
    )
    message should include("and its budget of retries (retries.budget, 4s) is spent")
    // Within the budget and the length of an attempt, from the failure of the commit.
    took should be < 4.seconds + 15.seconds
    // It said nothing more: the commit left nothing, and the lease of the run runs out.
    runOf(outcome.run).status shouldBe RunStatus.Running
    batchOf(batchId(orders, 1)).status shouldBe BatchStatus.Planned
    holderOf(orders) shouldBe Some(outcome.run)

    // The next run finds the batch, and commits it as its table says.
    expire(orders)
    launch(orders) shouldBe a[Outcome.RolledForward]
    assertLedger(orders)
  }

  test(
    "a run that found nothing new and whose end is cut before it reaches the database ends well"
  ) {
    // Nothing is dropped: the source has nothing new. The control plane is cut as the plan
    // finds so, and the run ends next.
    val orders = fileSource()
    val cuttingAsItPlans =
      new PlannedThen(new FileSourceConnector(new Landing(landingRoot)), () => cutFor(3.seconds))

    val (outcome, logged) = settling(throughTheProxy() { control =>
      val runs = new IngestionService(
        control,
        ConnectorRegistry(cuttingAsItPlans),
        spark,
        lakeRoot,
        timing,
        retries,
        Clock.fixed(Now, ZoneOffset.UTC)
      )
      launch(orders, runs)
    })

    outcome shouldBe a[Outcome.NothingNew]
    logged.exists(_.contains(MadeAgain)) shouldBe true
    runOf(outcome.run).status shouldBe RunStatus.Succeeded
    runOf(outcome.run).counts.retries.value should be >= 1
    holderOf(orders) shouldBe None
    assertLedger(orders)
  }

  /** The connector of files, which does `andThen` once it has made a plan, whatever it found. */
  final private class PlannedThen(files: FileSourceConnector, andThen: () => Unit)
      extends SourceConnector[FileConnectorConfig] {

    override def kind: ConnectorKind = files.kind

    override def plan(
        source: Source,
        config: FileConnectorConfig,
        context: PlanContext
    ): Option[Json] = {
      val made = files.plan(source, config, context)
      andThen()
      made
    }

    override def read(
        source: Source,
        config: FileConnectorConfig,
        plan: Json,
        context: ReadContext
    ): ReadResult = files.read(source, config, plan, context)

    override def progress(source: Source, config: FileConnectorConfig, plan: Json): Progress =
      files.progress(source, config, plan)

    override def more(source: Source, config: FileConnectorConfig, plan: Json): Option[Json] =
      files.more(source, config, plan)
  }
}
