package lakehouse.ingestion.it.ingestion

import java.net.URI
import java.sql.Timestamp
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}
import java.time.temporal.ChronoUnit
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{ConnectorKind, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.state.StoredWatermark
import lakehouse.ingestion.core.watermark.BackfillRange
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{Backfills, ControlSchema, Leases, ProcessedFiles}
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  KernelSequenceStates,
  Lake,
  SequenceState
}
import lakehouse.ingestion.engine.operator.OperatorActions.{Recovered, WatermarkReset}
import lakehouse.ingestion.engine.operator.StateRecovery.Look
import lakehouse.ingestion.engine.operator.{OperatorActions, StateRecovery}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, RecoverPoint}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  CoordinationSchema,
  CoordinationStores,
  Died,
  LocalSparkSuite
}
import lakehouse.ingestion.logstore.coordination.{MaintenanceRequest, PostgresRegistryMaintenance}
import lakehouse.ingestion.logstore.{CommitContext, TableMaintenance}
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What `recover-state` does (ADR-0037 §9): the state of a sequence taken from the table that
 * it writes, for a control plane that does not have what the table has.
 *
 * '''A control plane that is lost is lost for real''': its schema is dropped and made again by
 * `migrate`, with another identity and no run, batch or state, over the lake as it was. What
 * another control plane leaves in a table while this one goes on is made by hand, as the other
 * specs of ADR-0037 make it.
 *
 * Each test ends with a run of the sequence: a recovery is done when the run that was refused
 * goes on, and reads what the source has that the table does not, and nothing else.
 */
final class RecoverStateSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with JdbcIngestionSuite {

  private def actions(hooks: FaultHooks = FaultHooks.Off) =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn, hooks)

  private lazy val states = new KernelSequenceStates(spark, delta)

  private val asked = OperatorRequest.of("ops.oncall", "the control plane was lost").toOption.get

  private val later = anHourAgo.plusSeconds(60)
  private val laterStill = anHourAgo.plusSeconds(120)

  private def day(n: Int): Instant = Instant.parse(f"2025-01-$n%02dT00:00:00Z")

  private def plane: UUID = database.run(ControlSchema.identity)

  private def sequenceOf(of: Source): TxnAppId = TxnAppId.of(of.id, Layer.Bronze)

  // -----------------------------------------------------------------------------------------------
  // A control plane that is lost, and what is asked of one
  // -----------------------------------------------------------------------------------------------

  /**
   * The control plane is lost, and one is made anew over the lake: its schema and that of its
   * views are dropped, and `migrate` makes them again. The coordination store of the LogStore
   * is as it was, with the epochs of the runs of before.
   *
   * @return the identity of the one that was lost
   */
  private def planeLost(): UUID = controlPlaneLost()

  /** The files that the landing zone has of a source now, each as a row of Bronze names it. */
  private def landed(of: Source): Vector[ProcessedFiles.Named] = {
    val directory = directoryOf(of)
    Using.resource(Files.list(directory)) {
      _.iterator().asScala.toVector.map { file =>
        ProcessedFiles.Named(
          s"${directory.getFileName}/${file.getFileName}",
          Files.size(file),
          Files.getLastModifiedTime(file).toMillis
        )
      }
    }
  }

  /** The sequence of a source in Bronze, or that of a backfill of it, as the command gives it. */
  private def of(source: Source, backfill: Option[String] = None): StateRecovery.Of =
    StateRecovery.Of(
      source,
      Layer.Bronze,
      backfill.map(BackfillId.parse(_).value),
      Some(connectors.bind(source)),
      Option.when(source.connector.kind == "file")(() => landed(source))
    )

  private def recover(
      source: Source,
      backfill: Option[String] = None,
      given: Option[WatermarkReset] = None,
      by: OperatorActions = actions()
  ): Recovered = by.recover(of(source, backfill), versionOf(source), asked, given)

  /** Done, by a run that succeeded and gave its lease up. */
  private def done(recovered: Recovered): OperatorActions.Outcome.Done = recovered match {
    case Recovered.By(_, done: OperatorActions.Outcome.Done) =>
      runOf(done.run).status shouldBe RunStatus.Succeeded
      runOf(done.run).start.kind shouldBe RunKind.Recover
      done
    case other => fail(s"nothing was recovered: $other")
  }

  /** Refused for good by its run, which failed and gave its lease up. */
  private def refusedBy(recovered: Recovered): String = recovered match {
    case Recovered.By(_, OperatorActions.Outcome.Failed(run, FailureClass.Permanent, message)) =>
      runOf(run).status shouldBe RunStatus.Failed
      message
    case other => fail(s"the recovery was not refused: $other")
  }

  private def well(recovered: Recovered): String = recovered match {
    case Recovered.Well(_, said) => said
    case other => fail(s"there was something to recover: $other")
  }

  /** A run of the source that is refused for good. */
  private def refused(outcome: Outcome): String = outcome match {
    case Outcome.Failed(run, FailureClass.Permanent, message) =>
      runOf(run).status shouldBe RunStatus.Failed
      message
    case other => fail(s"the run was not refused: $other")
  }

  /** What the recoveries of a sequence wrote down: where from, the floor, and the files. */
  private def recoveriesOf(sequence: TxnAppId): Seq[(String, Long, Long, String, String)] =
    asSuperuser { c =>
      query(
        c,
        "SELECT coalesce(taken_from, 'none'), batch_floor::text, files_recorded::text, " +
          "coalesce(abandoned_batch::text, '-'), coalesce(answered_batch::text, '-') " +
          "FROM control.state_recovery WHERE txn_app_id = ? ORDER BY recovery_id",
        sequence.value
      ).map(row => (row(0), row(1).toLong, row(2).toLong, row(3), row(4)))
    }

  /** The files that the control plane has as taken for a source: the name, and by what. */
  private def takenBy(of: Source): Seq[(String, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT path, CASE WHEN recovered_by_run IS NULL THEN 'batch ' || batch_seq " +
        "ELSE 'recovery' END FROM control.processed_file " +
        "WHERE source_id = ? AND status = 'TAKEN' ORDER BY path",
      of.id.value
    ).map(row => (row(0).split('/').last, row(1)))
  }

  private def savedIn(table: TableLocation, sequence: TxnAppId): Option[SequenceState] =
    states.read(table, sequence) match {
      case Read.Saved(said) => Some(said)
      case Read.InItsCommit(_, before) => before
      case Read.Unreadable(_, saved) => saved
      case _ => None
    }

  /** Says a state of the sequence of a source in its table, as an action or a save says one. */
  private def says(
      of: Source,
      batch: Option[Long],
      state: CommitMetadata.State,
      run: RunId,
      from: SequenceState.From,
      sequence: Option[TxnAppId] = None
  ): SequenceState = {
    val app = sequence.getOrElse(sequenceOf(of))
    val said = SequenceState(
      batch.map(BatchSeq.of(_).value),
      state,
      run,
      from,
      Option.when(from.saved)(SequenceState.Saver(state.controlPlane, run))
    )
    val table = bronze(of)
    states.say(
      table,
      app,
      said,
      savedIn(table, app),
      CommitContext.forRun(run.uuid)
    ) shouldBe a[Answer.Said]
    said
  }

  /**
   * Forty days pass for the log of a table, which is more than Delta keeps a commit for, and a
   * checkpoint is written, which is when it cleans a log up: the commits of before are out of
   * the log. Delta keeps the last commit of a table whatever its age, so a commit of no batch
   * is made first, as another source that shares the table makes one: the state of a
   * sequence that nothing of this test reads.
   */
  private def logCleanedUp(table: TableLocation): Unit = {
    val by = RunId.generate()
    states.say(
      table,
      TxnAppId.of(newSourceId(), Layer.Bronze),
      SequenceState(None, CommitMetadata.State(plane, None), by, SequenceState.From.ResetState),
      None,
      CommitContext.forRun(by.uuid)
    ) shouldBe a[Answer.Said]
    val log = Paths.get(URI.create(table.uri)).resolve("_delta_log")
    val old = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    Using.resource(Files.list(log)) {
      _.iterator().asScala
        .filter(_.getFileName.toString.matches("\\d{20}\\.json"))
        .foreach(Files.setLastModifiedTime(_, old))
    }
    val delta = DeltaLog.forTable(spark, table.uri)
    delta.checkpoint(delta.update())
    DeltaLog.clearCache()
  }

  private def idsOf(of: Source): Seq[String] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id")
      .collect()
      .map(_.get(0).toString)
      .sorted
      .toSeq

  /** A run of a source that dies at `point`, and whose lease then runs out. */
  /** The lease of the source in Bronze runs out, if a run holds it. */
  private def expireIfHeld(of: Source): Unit = if (holderOf(of).nonEmpty) expire(of)

  private def dies(of: Source, at: FaultPoint, by: FaultHooks => Outcome): RunId = {
    intercept[Died](by(hookAt(at)(_ => throw new Died)))
    val dead = holderOf(of).value
    expire(of)
    dead
  }

  // -----------------------------------------------------------------------------------------------
  // A source of a table of changes
  // -----------------------------------------------------------------------------------------------

  private def tableOf(id: String): String = s"public.${id.replace('.', '_')}"

  /** A source of a table of changes of its own, made empty: each row with when it changed. */
  private def changes(start: String = "2025-01-01T00:00:00Z"): Source = {
    val id = newSourceId().value
    asOwner(
      execute(
        _,
        s"CREATE TABLE ${tableOf(id)} (id int PRIMARY KEY, updated_at timestamptz NOT NULL)"
      )
    )
    jdbcSource(
      tableOf(id),
      load = s"""load:
                 |  mode: incremental
                 |  watermark: { column: updated_at, safety_margin: 1h, start: "$start" }
                 |  max_batch_range: 1d""".stripMargin,
      id = id
    )
  }

  private def stamped(of: Source, rows: (Int, Instant)*): Unit =
    asOwner { c =>
      Using.resource(
        c.prepareStatement(s"INSERT INTO ${tableOf(of.id.value)} (id, updated_at) VALUES (?, ?)")
      ) { statement =>
        rows.foreach { case (id, at) =>
          statement.setInt(1, id)
          statement.setObject(2, OffsetDateTime.ofInstant(at, ZoneOffset.UTC))
          statement.executeUpdate(): Unit
        }
      }
    }

  private def run(of: Source, hooks: FaultHooks = FaultHooks.Off): Outcome =
    reading(hooks).run(of, versionOf(of))

  private def backfill(of: Source, id: String, from: Instant, to: Instant): Outcome =
    reading().backfill(
      of,
      versionOf(of),
      BackfillRequest(BackfillId.parse(id).value, BackfillRange.of(from, to).value, Some(1.day)),
      asked
    )

  private def watermarkIn(state: CommitMetadata.State): Instant =
    StoredWatermark.fromJson(state.watermark.value).value.value

  // -----------------------------------------------------------------------------------------------
  // A control plane made anew over the lake
  // -----------------------------------------------------------------------------------------------

  test(
    "a control plane made anew takes the state of a source from the commit of its last batch, " +
      "and the run after it reads what the table does not have, and nothing else"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 1
    ingested(run(orders)).batch.seq.value shouldBe 2
    val before = watermarkOf(orders).value
    val lostPlane = planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))

    // The run of a control plane that knows nothing of the table is refused, and told how.
    val message = refused(run(orders))
    message should include(s"has the batches of ${sequenceOf(orders)} up to #2")
    message should include("recover-state")
    stateOf(orders) shouldBe None

    // What a dry run says of it, and that it writes nothing.
    actions().wouldRecover(of(orders)).look match {
      case Look.Recoverable(_, todo) =>
        todo.taken.value._1.name shouldBe "commit"
        todo.floor shouldBe 2
      case other => fail(s"not recoverable: $other")
    }
    recoveriesOf(sequenceOf(orders)) shouldBe empty

    val recovered = done(recover(orders))
    recovered.message should include(s"the state of ${sequenceOf(orders)} was recovered by the run")
    recovered.message should include("The next batch of the sequence is #3")

    // The state is the one that the commit of the batch #2 said, under this control plane.
    watermarkOf(orders).value shouldBe before
    stateOf(orders).value.lastCommitted.value shouldBe 2
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("commit", 2L, 0L, "-", "-"))
    val saved = savedIn(bronze(orders), sequenceOf(orders)).value
    saved.batch.value.value shouldBe 2
    saved.state.controlPlane shouldBe plane
    saved.state.controlPlane should not be lostPlane
    saved.run shouldBe recovered.run
    saved.from shouldBe SequenceState.From.RecoverState
    watermarkIn(saved.state) shouldBe before

    // Asked again, there is nothing to recover, and no run.
    well(recover(orders)) should include("a run of the sequence goes on as it is")
    recoveriesOf(sequenceOf(orders)) should have size 1

    // The source goes on: the next batch is #3, and it reads the day after.
    stamped(orders, 3 -> day(3).plusSeconds(60))
    val third = ingested(run(orders))
    third.batch.seq.value shouldBe 3
    idsOf(orders) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "the files that the rows of a table name are recorded as taken, and the run after the " +
      "recovery takes the new one alone"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    ingested(launch(orders))
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    refused(launch(orders)) should include("recover-state")

    // What a dry run says of its files: both are named by rows, and none is recorded.
    val would = actions().wouldRecover(of(orders)).files.value
    would.named.map(_.path.split('/').last) shouldBe Seq("a.csv", "b.csv")
    would.unrecorded should have size 2
    would.readAgain shouldBe empty
    takenBy(orders) shouldBe empty

    val recovered = done(recover(orders))
    recovered.message should include(
      "2 files that the rows of the table name are recorded as taken"
    )
    takenBy(orders) shouldBe Seq("a.csv" -> "recovery", "b.csv" -> "recovery")
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("commit", 2L, 2L, "-", "-"))

    drop(orders, "c.csv", "id\n3\n", laterStill)
    val third = ingested(launch(orders))
    third.batch.seq.value shouldBe 3
    idsOf(orders) shouldBe Seq("1", "2", "3")
    takenBy(orders) shouldBe Seq("a.csv" -> "recovery", "b.csv" -> "recovery", "c.csv" -> "batch 3")
    assertLedger(orders)
  }

  test(
    "a state that the table has saved is taken from there once the commit of its batch is out " +
      "of the log"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    ingested(run(orders))
    val before = watermarkOf(orders).value
    // Saved as a vacuum or save-state saves it, and then the log forgets the commit.
    actions()
      .save(orders, versionOf(orders))
      .foreach(_.outcome shouldBe a[OperatorActions.Outcome.Done])
    logCleanedUp(bronze(orders))
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))

    done(recover(orders))

    recoveriesOf(sequenceOf(orders)).map(_._1) shouldBe Seq("saved state")
    watermarkOf(orders).value shouldBe before
    stamped(orders, 2 -> day(2).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test(
    "a state that neither a commit nor a saved state says is lost: nothing is written, and " +
      "the source goes on from a watermark that an operator gives"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    ingested(run(orders))
    logCleanedUp(bronze(orders))
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    val version = tableVersion(orders)

    val message = refusedBy(recover(orders))
    message should include("is out of the log of the table")
    message should include(s"The state of ${sequenceOf(orders)} is lost")
    message should include("--watermark <time>")
    message should include("--forget-watermark")
    message should include("Nothing was changed")
    recoveriesOf(sequenceOf(orders)) shouldBe empty
    stateOf(orders) shouldBe None
    tableVersion(orders) shouldBe version
    // This control plane has none to keep.
    refusedBy(recover(orders, given = Some(WatermarkReset.Keep))) should include(
      s"This control plane has no state of ${orders.id} to keep"
    )
    tableVersion(orders) shouldBe version

    done(recover(orders, given = Some(WatermarkReset.At(day(2)))))

    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("given", 1L, 0L, "-", "-"))
    watermarkOf(orders).value shouldBe day(2)
    val saved = savedIn(bronze(orders), sequenceOf(orders)).value
    saved.batch.value.value shouldBe 1
    watermarkIn(saved.state) shouldBe day(2)
    stamped(orders, 2 -> day(2).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test(
    "a state that was given, said to the table by a recovery that died, is finished by asking " +
      "again as it was, and written down as given"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    ingested(run(orders))
    logCleanedUp(bronze(orders))
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    val dying = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def recovering(point: RecoverPoint, run: RunStart): Unit =
        if (point == RecoverPoint.AfterItsState) throw new Died
    }
    val given = Some(WatermarkReset.At(day(2)))
    intercept[Died](recover(orders, given = given, by = actions(dying)))
    val dead = holderOf(orders).value
    expire(orders)
    watermarkIn(savedIn(bronze(orders), sequenceOf(orders)).value.state) shouldBe day(2)
    stateOf(orders) shouldBe None

    // Another state than the one that the dead run gave is not given over it.
    val other = refusedBy(recover(orders, given = Some(WatermarkReset.At(day(3)))))
    other should include(s"it is the one that the run $dead of recover-state gave")
    other should include("Nothing was changed")

    done(recover(orders, given = given))

    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("given", 1L, 0L, "-", "-"))
    watermarkOf(orders).value shouldBe day(2)
    savedIn(bronze(orders), sequenceOf(orders)).value.run shouldBe dead
    stamped(orders, 2 -> day(2).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test("a state that the table says is not given by hand") {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    ingested(run(orders))
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))

    val message = refusedBy(recover(orders, given = Some(WatermarkReset.Forget)))

    message should include("a state that a table says is not given by hand")
    message should include("Nothing was changed")
    recoveriesOf(sequenceOf(orders)) shouldBe empty
  }

  test(
    "a backfill that was half done is made again with its range, its chunk and how far it " +
      "read, and its command goes on with it to its end"
  ) {
    val orders = changes(start = "2026-01-01T00:00:00Z")
    stamped(
      orders,
      1 -> day(1).plusSeconds(60),
      2 -> day(2).plusSeconds(60),
      3 -> day(3).plusSeconds(60),
      4 -> day(4).plusSeconds(60)
    )
    ingested(backfill(orders, "history", day(1), day(5)))
    ingested(backfill(orders, "history", day(1), day(5)))
    idsOf(orders) shouldBe Seq("1", "2")
    planeLost()
    val history = TxnAppId.backfill(orders.id, Layer.Bronze, BackfillId.parse("history").value)
    epochsAligned(LeaseKey.backfill(orders.id, Layer.Bronze, BackfillId.parse("history").value))

    // The look at the source says the backfill that its table has.
    actions().wouldRecover(of(orders)).backfills.map(_.sequence) shouldBe Vector(history)

    val recovered = done(recover(orders, backfill = Some("history")))
    recovered.message should include(
      "of a backfill from 2025-01-01T00:00:00Z to 2025-01-05T00:00:00Z"
    )

    val record =
      database
        .run(Backfills.find(_, orders.id, Layer.Bronze, BackfillId.parse("history").value))
        .value
    record.from shouldBe day(1)
    record.to shouldBe day(5)
    record.chunk shouldBe 1.day
    record.completedAt shouldBe None
    record.progress.value.lastCommitted.value shouldBe 2
    StoredWatermark.fromJson(record.progress.value.watermark).value.value shouldBe day(3)
    record.createdBy shouldBe recovered.run
    recoveriesOf(history) shouldBe Seq(("commit", 2L, 0L, "-", "-"))

    // The command of the backfill, as it was, goes on from the third day.
    ingested(backfill(orders, "history", day(1), day(5))).batch.seq.value shouldBe 3
    val last = ingested(backfill(orders, "history", day(1), day(5)))
    last.batch.seq.value shouldBe 4
    last.next shouldBe Outcome.Next.Ends
    idsOf(orders) shouldBe Seq("1", "2", "3", "4")
    assertLedger(orders)
  }

  // -----------------------------------------------------------------------------------------------
  // A control plane that is sound
  // -----------------------------------------------------------------------------------------------

  test(
    "where the control plane has the last batch of the table as committed there is nothing " +
      "to recover, whatever state a reset left: nothing is said to the table from the state " +
      "of now"
  ) {
    // The form of F1: the state that the control plane has is not the one that the last batch
    // left, and the commit of that batch is out of the log.
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    ingested(run(orders))
    val afterItsBatch = watermarkOf(orders).value
    actions().reset(orders, versionOf(orders), WatermarkReset.At(day(9)), asked) shouldBe
      a[OperatorActions.Outcome.Done]
    watermarkOf(orders).value shouldBe day(9)
    // What the reset said in the table is taken away, as a source that was given another
    // table while it was reset leaves it: the control plane alone has the state of now.
    val said = savedIn(bronze(orders), sequenceOf(orders)).value
    says(
      orders,
      None,
      CommitMetadata.State(plane, None),
      said.run,
      SequenceState.From.ResetState
    )
    logCleanedUp(bronze(orders))
    val version = tableVersion(orders)
    afterItsBatch should not be day(9)

    // The run goes on by itself, so a recovery has nothing to do, and says so.
    actions().wouldRecover(of(orders)).look shouldBe a[Look.Well]
    well(recover(orders)) should include("a run of the sequence goes on as it is")

    recoveriesOf(sequenceOf(orders)) shouldBe empty
    tableVersion(orders) shouldBe version
    watermarkOf(orders).value shouldBe day(9)
  }

  test(
    "a state saved under the last batch by another control plane is taken over, and the run " +
      "after it goes on"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = ingested(launch(orders))
    val another = UUID.randomUUID()
    says(orders, Some(1), CommitMetadata.State(another, None), first.run, SequenceState.From.Commit)
    drop(orders, "b.csv", "id\n2\n", later)
    refused(launch(orders)) should include(s"it is of the control plane $another")

    val recovered = done(recover(orders))

    recovered.message should include(s"of the control plane $another, and this one is $plane")
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("saved state", 1L, 0L, "-", "-"))
    savedIn(bronze(orders), sequenceOf(orders)).value.state.controlPlane shouldBe plane
    ingested(launch(orders)).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test(
    "a batch that is planned, and that the table has in a commit of a run that this control " +
      "plane does not have, is given up with the state taken from that commit"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    ingested(run(orders))
    val second = BatchId(sequenceOf(orders), BatchSeq.of(2).value)
    dies(orders, FaultPoint.AfterPlan, run(orders, _))
    batchOf(second).status shouldBe BatchStatus.Planned
    // Another control plane wrote its own batch under that number: other rows, another state.
    val stranger = RunId.generate()
    val written = saidAfter(orders, second).copy(watermark = Some(StoredWatermark(day(7)).toJson))
    writes(orders, second, stranger, written, id = 7)
    refused(run(orders)) should include(
      s"the run $stranger, which this control plane does not have"
    )

    val recovered = done(recover(orders))

    recovered.message should include("The batch #2, which was planned, was given up")
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("commit", 2L, 0L, "2", "-"))
    batchOf(second).status shouldBe BatchStatus.Abandoned
    watermarkOf(orders).value shouldBe day(7)
    stateOf(orders).value.lastCommitted.value shouldBe 2
    stamped(orders, 8 -> day(7).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 3
    idsOf(orders) shouldBe Seq("1", "7", "8")
    assertLedger(orders)
  }

  test(
    "a batch that is planned, and that the table has in a commit that nothing says whose it " +
      "is, is answered for by its plan, never by the state of now, and stays planned"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    ingested(run(orders))
    val now = watermarkOf(orders).value
    val second = BatchId(sequenceOf(orders), BatchSeq.of(2).value)
    dies(orders, FaultPoint.AfterBronzeCommit, run(orders, _))
    val ofItsPlan = saidAfter(orders, second)
    logCleanedUp(bronze(orders))
    refused(run(orders)) should include("nothing says whose it is")

    val recovered = done(recover(orders))

    recovered.message should include(s"The batch $second stays planned")
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("plan", 2L, 0L, "-", "2"))
    batchOf(second).status shouldBe BatchStatus.Planned
    // The table says the state that the plan of the batch gives, not the one of now.
    val saved = savedIn(bronze(orders), sequenceOf(orders)).value
    saved.batch.value.value shouldBe 2
    saved.state shouldBe ofItsPlan
    watermarkIn(saved.state) should not be now
    watermarkOf(orders).value shouldBe now

    run(orders) match {
      case forward: Outcome.RolledForward => forward.batch shouldBe second
      case other => fail(s"the batch was not rolled forward: $other")
    }
    watermarkOf(orders).value shouldBe watermarkIn(ofItsPlan)
    stamped(orders, 3 -> day(3).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 3
    idsOf(orders) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "a batch of files that stays planned keeps its own files to take: a recovery records " +
      "none of them, and the run after it commits the batch with them"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    val second = BatchId(sequenceOf(orders), BatchSeq.of(2).value)
    dies(orders, FaultPoint.AfterBronzeCommit, hooks => launch(orders, service(hooks)))
    logCleanedUp(bronze(orders))
    refused(launch(orders)) should include("nothing says whose it is")
    // The rows of the table name both files, and the second is of the batch that is planned.
    actions().wouldRecover(of(orders)).files.value.unrecorded shouldBe empty

    val recovered = done(recover(orders))

    recovered.message should include(s"The batch $second stays planned")
    recovered.message should not include "recorded as taken"
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("plan", 2L, 0L, "-", "2"))
    takenBy(orders) shouldBe Seq("a.csv" -> "batch 1")

    launch(orders) match {
      case forward: Outcome.RolledForward => forward.batch shouldBe second
      case other => fail(s"the batch was not rolled forward: $other")
    }
    takenBy(orders) shouldBe Seq("a.csv" -> "batch 1", "b.csv" -> "batch 2")
    drop(orders, "c.csv", "id\n3\n", laterStill)
    ingested(launch(orders)).batch.seq.value shouldBe 3
    idsOf(orders) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "a table that was put back to a batch that this control plane did not commit, after a " +
      "recovery, is recovered again from what it has: neither command sends to the other"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    ingested(run(orders))
    ingested(run(orders))
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    done(recover(orders))
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("commit", 2L, 0L, "-", "-"))
    // The table is gone, and what is put in its place has one batch, of a writer of before.
    lost(bronze(orders))
    val first = BatchId(sequenceOf(orders), BatchSeq.of(1).value)
    writes(
      orders,
      first,
      RunId.generate(),
      CommitMetadata.State(UUID.randomUUID(), Some(StoredWatermark(day(7)).toJson)),
      id = 7
    )
    // The run names the command that goes through: a reset is refused for such a batch.
    val sent = refused(run(orders))
    sent should include("when the state of the source was last recovered")
    sent should include(s"recover-state --source ${orders.id} --reason <text>")
    sent should not include "reset-state"

    val recovered = done(recover(orders))

    recovered.message should include("has no batch #1 of the sequence as committed")
    recoveriesOf(sequenceOf(orders)).last shouldBe (("commit", 1L, 0L, "-", "-"))
    watermarkOf(orders).value shouldBe day(7)
    stamped(orders, 8 -> day(7).plusSeconds(60))
    // After every number that a table of the sequence had: the second of before too.
    ingested(run(orders)).batch.seq.value shouldBe 3
    idsOf(orders) shouldBe Seq("7", "8")
    assertLedger(orders)
  }

  test(
    "a backfill that this control plane has as its table says it, under a state saved by " +
      "another control plane, is taken over with nothing of it moved"
  ) {
    val orders = changes(start = "2026-01-01T00:00:00Z")
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    val id = BackfillId.parse("history").value
    val history = TxnAppId.backfill(orders.id, Layer.Bronze, id)
    val first = ingested(backfill(orders, "history", day(1), day(5)))
    val said = delta.commit(bronze(orders), first.batch).value.state.value
    val another = UUID.randomUUID()
    says(
      orders,
      Some(1),
      said.copy(controlPlane = another),
      first.run,
      SequenceState.From.Commit,
      Some(history)
    )
    refused(backfill(orders, "history", day(1), day(5))) should include(
      s"it is of the control plane $another"
    )
    val before = database.run(Backfills.find(_, orders.id, Layer.Bronze, id)).value

    done(recover(orders, backfill = Some("history")))

    recoveriesOf(history) shouldBe Seq(("saved state", 1L, 0L, "-", "-"))
    database.run(Backfills.find(_, orders.id, Layer.Bronze, id)).value shouldBe before
    savedIn(bronze(orders), history).value.state.controlPlane shouldBe plane
    ingested(backfill(orders, "history", day(1), day(5))).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test("a table that has less than the control plane wrote to it is reset, not recovered") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    lost(bronze(orders))

    val message = refusedBy(recover(orders))

    message should include(s"the table at ${bronze(orders).uri} is not there")
    message should include("what the control plane wrote there is gone")
    message should include(s"reset-state --source ${orders.id} --reason <text>")
    message should include("Nothing was changed")
    recoveriesOf(sequenceOf(orders)) shouldBe empty
  }

  // -----------------------------------------------------------------------------------------------
  // A recovery that stops between its table and its control plane
  // -----------------------------------------------------------------------------------------------

  test(
    "a recovery that dies before it says anything changed nothing, and one that dies after " +
      "it told the table is finished by asking again, with nothing said twice"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    ingested(run(orders))
    val before = watermarkOf(orders).value
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    def dying(where: RecoverPoint): FaultHooks = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def recovering(point: RecoverPoint, run: RunStart): Unit =
        if (point == where) throw new Died
    }

    val version = tableVersion(orders)
    intercept[Died](recover(orders, by = actions(dying(RecoverPoint.BeforeItsState))))
    expire(orders)
    tableVersion(orders) shouldBe version
    recoveriesOf(sequenceOf(orders)) shouldBe empty

    intercept[Died](recover(orders, by = actions(dying(RecoverPoint.AfterItsState))))
    val dead = holderOf(orders).value
    expire(orders)
    // The table says the state, and the control plane does not have it: every run is refused.
    tableVersion(orders) shouldBe version + 1
    savedIn(bronze(orders), sequenceOf(orders)).value.run shouldBe dead
    stateOf(orders) shouldBe None
    refused(run(orders)) should include("recover-state")

    val recovered = done(recover(orders))

    // Nothing is said again: the state that the dead run said is the one that is there.
    tableVersion(orders) shouldBe version + 1
    savedIn(bronze(orders), sequenceOf(orders)).value.run shouldBe dead
    runOf(dead).status shouldBe RunStatus.Abandoned
    recovered.run should not be dead
    watermarkOf(orders).value shouldBe before
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("saved state", 1L, 0L, "-", "-"))
    stamped(orders, 2 -> day(2).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test(
    "a recovery whose lease is taken over after it told the table writes nothing in the " +
      "control plane, and the recovery asked again finishes it"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    ingested(run(orders))
    val before = watermarkOf(orders).value
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    // Between the table and the control plane its lease runs out, and a run of the source
    // takes it: the run is refused, for the table says a state that the control plane lacks.
    val takenOver = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def recovering(point: RecoverPoint, start: RunStart): Unit =
        if (point == RecoverPoint.AfterItsState) {
          expire(orders)
          refused(run(orders)) should include("recover-state"): Unit
        }
    }

    val zombie = recover(orders, by = actions(takenOver)) match {
      case Recovered.By(_, OperatorActions.Outcome.Failed(run, FailureClass.Transient, message)) =>
        message should include("lost the lease")
        message should include("and the control plane does not have it")
        run
      case other => fail(s"the recovery did not lose its lease: $other")
    }

    runOf(zombie).status shouldBe RunStatus.Abandoned
    recoveriesOf(sequenceOf(orders)) shouldBe empty
    stateOf(orders) shouldBe None
    savedIn(bronze(orders), sequenceOf(orders)).value.run shouldBe zombie

    val recovered = done(recover(orders))

    recovered.run should not be zombie
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("saved state", 1L, 0L, "-", "-"))
    watermarkOf(orders).value shouldBe before
    stamped(orders, 2 -> day(2).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test(
    "a state that is saved in the table between the look of a recovery and what it says is " +
      "not said over: the table is read again, and the state is taken from what was saved"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60))
    val first = ingested(run(orders))
    val before = watermarkOf(orders).value
    val old = planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    val said = delta.commit(bronze(orders), first.batch).value.state.value
    said.controlPlane shouldBe old
    // What saves the states of a table, a vacuum or an erasure of another source that
    // writes it, saves this one from its commit, once.
    val looks = new AtomicInteger
    val savedMeanwhile = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def recovering(point: RecoverPoint, start: RunStart): Unit =
        if (point == RecoverPoint.BeforeItsState && looks.incrementAndGet() == 1)
          says(orders, Some(1), said, first.run, SequenceState.From.Commit): Unit
    }

    val recovered = recover(orders, by = actions(savedMeanwhile)) match {
      case Recovered.By(_, done: OperatorActions.Outcome.Done) => done
      // Said by the run as a failure that passes: the action asked again finishes.
      case Recovered.By(_, OperatorActions.Outcome.Failed(_, FailureClass.Transient, message)) =>
        message should include("it was said meanwhile")
        expireIfHeld(orders)
        done(recover(orders))
      case other => fail(s"nothing was recovered: $other")
    }

    // The state is the one that was saved, said again as this control plane's.
    recoveriesOf(sequenceOf(orders)) shouldBe Seq(("saved state", 1L, 0L, "-", "-"))
    val now = savedIn(bronze(orders), sequenceOf(orders)).value
    now.state shouldBe said.copy(controlPlane = plane)
    now.run shouldBe recovered.run
    watermarkOf(orders).value shouldBe before
    stamped(orders, 2 -> day(2).plusSeconds(60))
    ingested(run(orders)).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test(
    "a recovery of a backfill that dies before it says anything changed nothing, and one " +
      "that dies after it told the table is finished by asking again"
  ) {
    val orders = changes(start = "2026-01-01T00:00:00Z")
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    val id = BackfillId.parse("history").value
    val history = TxnAppId.backfill(orders.id, Layer.Bronze, id)
    val key = LeaseKey.backfill(orders.id, Layer.Bronze, id)
    ingested(backfill(orders, "history", day(1), day(5)))
    planeLost()
    epochsAligned(key)
    def dying(where: RecoverPoint): FaultHooks = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def recovering(point: RecoverPoint, run: RunStart): Unit =
        if (point == where) throw new Died
    }
    def expired(): Unit = asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        key.value
      ) shouldBe 1: Unit
    }
    def theBackfill = database.run(Backfills.find(_, orders.id, Layer.Bronze, id))

    val version = tableVersion(orders)
    intercept[Died](
      recover(orders, Some("history"), by = actions(dying(RecoverPoint.BeforeItsState)))
    )
    expired()
    tableVersion(orders) shouldBe version
    theBackfill shouldBe None

    intercept[Died](
      recover(orders, Some("history"), by = actions(dying(RecoverPoint.AfterItsState)))
    )
    val dead = database.run(Leases.find(_, key)).flatMap(_.holder).map(_.run).value
    expired()
    tableVersion(orders) shouldBe version + 1
    savedIn(bronze(orders), history).value.run shouldBe dead
    theBackfill shouldBe None
    // Its command makes no backfill of that id over the one that the table has.
    refused(backfill(orders, "history", day(1), day(5))) should include("recover-state")

    done(recover(orders, Some("history")))

    tableVersion(orders) shouldBe version + 1
    savedIn(bronze(orders), history).value.run shouldBe dead
    recoveriesOf(history) shouldBe Seq(("saved state", 1L, 0L, "-", "-"))
    theBackfill.value.progress.value.lastCommitted.value shouldBe 1
    ingested(backfill(orders, "history", day(1), day(5))).batch.seq.value shouldBe 2
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test("a recovery of a sequence whose lease a run holds is skipped, with nothing changed") {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    ingested(run(orders))
    planeLost()
    epochsAligned(LeaseKey.of(orders.id, Layer.Bronze))
    // A recovery that died holds the lease still.
    intercept[Died] {
      recover(
        orders,
        by = actions(new FaultHooks {
          override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
          override def recovering(point: RecoverPoint, run: RunStart): Unit = throw new Died
        })
      )
    }
    val holder = holderOf(orders).value

    recover(orders) match {
      case Recovered.By(_, skipped: OperatorActions.Outcome.Skipped) =>
        skipped.holder shouldBe holder
      case other => fail(s"the recovery was not skipped: $other")
    }
    recoveriesOf(sequenceOf(orders)) shouldBe empty
  }

  /** A batch of a source written to its table by a run, as a writer of Bronze writes one. */
  private def writes(
      of: Source,
      batch: BatchId,
      as: RunId,
      state: CommitMetadata.State,
      id: Int
  ): Unit = {
    val session = spark
    import session.implicits._
    val at = Timestamp.from(day(7))
    val written = new BronzeWriter(
      new Lake(lakeRoot, spark.sessionState.newHadoopConf()),
      delta,
      CommitContext.forRun(as.uuid)
    ).write(
      bronze(of),
      BronzeBatch(as, of.id, batch, Now, state),
      Seq((id, at)).toDF("id", "updated_at"),
      of.schema,
      of.columns,
      Vector.empty
    )
    written shouldBe a[BatchWrite.Written]
    ()
  }

  /** A table is deleted, and its registry reset, as an operator does with the maintenance role. */
  private def lost(table: TableLocation): Unit = {
    val path = new HadoopPath(table.uri)
    LocalSparkSuite.deleteRecursively(Paths.get(URI.create(table.uri)))
    Using.resource(
      new PostgresRegistryMaintenance(
        CoordinationStores.settings(
          pg.jdbcUrl(CoordinationSchema.Database),
          pg,
          role = CoordinationSchema.MaintenanceRole
        )
      )
    ) { registry =>
      new TableMaintenance(registry).reset(
        path,
        path.getFileSystem(spark.sparkContext.hadoopConfiguration),
        MaintenanceRequest("an operator", "the table was lost")
      )
    }
    DeltaLog.clearCache()
  }
}
