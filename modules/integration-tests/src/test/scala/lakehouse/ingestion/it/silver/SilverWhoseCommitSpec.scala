package lakehouse.ingestion.it.silver

import java.util.UUID

import lakehouse.ingestion.core.config.{
  ConnectorKind,
  EngineColumns,
  Profile,
  Source,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.{BatchWrite, CommitMetadata, Lake}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.quarantine.{QuarantineBatch, QuarantineWriter}
import lakehouse.ingestion.engine.silver.{SilverBatch, SilverCursor, SilverStaging, SilverWriter}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.lit
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Whose the commit is that has the number of a batch of Silver in a table (ADR-0037 §8, §10): in
 * the table of Silver of its source, in the quarantine of Silver of the source, and in the
 * staging that the rows of a batch are kept in while it is written. Delta skips a write under a
 * number that a table has, and a batch that is staged is finished with the rows that are there:
 * a run takes what it finds for its batch only where the commit says a run that its control
 * plane has, which planned the batch or took the lease of its sequence after the one that did,
 * by its epoch;
 * and, in the table of Silver, the state of the sequence with this control plane, as the plan of
 * the batch gives it. Two control planes over one lake plan the same number, and neither takes
 * the rows of the other.
 *
 * The other writer is made by hand, as a control plane that this one knows nothing of would
 * write: under the number of the sequence, with a run of its own. What a test leaves in a table
 * so is of no run of the source, and each test asks the ledger where it is to hold.
 */
final class SilverWhoseCommitSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  override protected def asksTheLedgerItself: Boolean = true

  // A batch keeps its rows on the disks of its run, as one of few rows does, but for the cases
  // of the staging, whose batches stage their rows however few.
  private var staged = false

  override protected def stagesFrom: Profile.Silver =
    if (staged) Profile.Silver(stagingFromRows = 0L) else Profile.Silver.Default

  private def everyBatchStaged[A](body: => A): A = {
    staged = true
    try body
    finally staged = false
  }

  private def lake = new Lake(lakeRoot, spark.sessionState.newHadoopConf())

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "what is there is of another").value

  private def staging(of: Source): TableLocation =
    locator.locate(Staging.table(of.id, Layer.Silver))

  private def second(of: Source): BatchId = BatchId(app(of), BatchSeq.of(2).value)

  /** A source with a batch in Silver, and a second batch of Bronze that Silver has not read. */
  private def withASecond(rejected: String = "", second: String = "id,amount\n2,20\n"): Source = {
    val source = orders(rejected = rejected)
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", second, anHourAgo.plusSeconds(60))
    source
  }

  /** And whose run into Silver planned its second batch and died: the run, with the source. */
  private def leftPlanned(rejected: String = ""): (Source, RunId) = {
    val source = withASecond(rejected)
    dies(source, FaultPoint.AfterPlan)
    (source, batch(source, 2).plannedBy)
  }

  /** A row of the table of Silver of a source as a change of its key gives it, of another key. */
  private def change(of: Source, id: String, amount: String): DataFrame =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .drop(EngineColumns.DeletedAt, EngineColumns.RunId, EngineColumns.BatchSeq)
      .limit(1)
      .withColumn("id", lit(id))
      .withColumn("amount", lit(amount))
      .withColumn(EngineColumns.BronzeVersion, lit(versionAt(bronze(of))))

  /** The second batch of a source, merged into its table of Silver by a run, by hand. */
  private def merges(of: Source, as: RunId, state: CommitMetadata.State)(
      id: String,
      amount: String
  ): BatchWrite.Result =
    new SilverWriter(lake, delta, CommitContext.forRun(as.uuid))
      .merge(
        silver(of),
        SilverBatch(as, of.id, second(of), Now, state),
        change(of, id, amount),
        Seq("id")
      )

  private def idsOf(of: Source): Seq[(String, Long)] = silverRows(of).map(row => (row._1, row._4))

  /** Hooks by which something is done once, after the rows of the write of `seq` are shaped. */
  private def onceShaped(seq: Long)(action: PlannedBatch => Unit): FaultHooks = new FaultHooks {
    private var done = false
    override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
    override def afterShape(batch: PlannedBatch): Unit =
      if (!done && batch.id.seq.value == seq) {
        done = true
        action(batch)
      }
  }

  test(
    "a batch of Silver whose number is in its table in a commit of a run that the control " +
      "plane does not have is not taken: the run ends with the batch planned"
  ) {
    val (source, _) = leftPlanned()
    val cursor = cursorOf(source)
    // Another control plane over the lake planned the same number, and merged it.
    val stranger = RunId.generate()
    merges(source, stranger, saidAfterSilver(source, 2))("7", "70") shouldBe a[BatchWrite.Merged]
    val left = versionAt(silver(source))

    val refused = failed(toSilver(source))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(s"${silver(source).uri} has ${second(source)} already")
    refused.message should include(s"the run $stranger, which this control plane does not have")
    refused.message should include("recover-state")
    // Nothing of it was taken: the batch is planned, the cursor is where it was, and the table
    // is as the other writer left it.
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
    cursorOf(source) shouldBe cursor
    versionAt(silver(source)) shouldBe left
    idsOf(source) shouldBe Seq(("1", 1L), ("7", 2L))
    holderOfSilver(source) shouldBe None
    runOf(refused.run).status shouldBe RunStatus.Failed

    // The run after it meets the same.
    failed(toSilver(source)).failure shouldBe FailureClass.Permanent
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
    versionAt(silver(source)) shouldBe left

    // And the batch is not given up, as no batch that is in its table is: its rows are there,
    // whoever wrote them (ADR-0005). The way on is the one that the message says.
    actions.abandon(
      source,
      versionOf(source),
      BatchSeq.of(2).value,
      asked,
      layer = Layer.Silver
    ) shouldBe a[OperatorActions.Outcome.Failed]
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
  }

  test("nor is one in a commit of a run that it has, with another control plane or another plan") {
    // A copy of the control plane has the runs that the original had: the run is not enough.
    val (source, planner) = leftPlanned()
    val another = UUID.randomUUID()
    merges(source, planner, saidAfterSilver(source, 2).copy(controlPlane = another))("7", "70")
    val ofAnother = failed(toSilver(source))
    ofAnother.failure shouldBe FailureClass.Permanent
    ofAnother.message should include(s"it is of the control plane $another")
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")

    // Nor is the control plane: the state after the batch is that of its plan, and a batch of
    // another plan under its number reads Bronze to another version.
    val (other, itsPlanner) = leftPlanned()
    val elsewhere = saidAfterSilver(other, 2).copy(watermark = Some(SilverCursor(99L, None).json))
    merges(other, itsPlanner, elsewhere)("7", "70")
    val ofAnotherPlan = failed(toSilver(other))
    ofAnotherPlan.failure shouldBe FailureClass.Permanent
    ofAnotherPlan.message should include("says another state of its sequence than the plan")
    statuses(other) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")

    // Nor a commit that says no state: of a writer that goes around the engine, or of a table
    // of before its commits said it.
    val (old, oldPlanner) = leftPlanned()
    spark.read
      .format("delta")
      .load(silver(old).uri)
      .limit(1)
      .withColumn("id", lit("7"))
      .withColumn(EngineColumns.BatchSeq, lit(2L))
      .write
      .format("delta")
      .mode("append")
      .option("txnAppId", app(old).value)
      .option("txnVersion", 2L)
      .option("userMetadata", CommitMetadata(oldPlanner, old.id, second(old)).text)
      .save(silver(old).uri)
    val withNoState = failed(toSilver(old))
    withNoState.failure shouldBe FailureClass.Permanent
    withNoState.message should include("says no state of its sequence that can be read")
    statuses(old) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")

    // Nor a run of the sequence that had its lease before the one that planned the batch: a
    // copy of the control plane has it, and what it wrote under the number is of another plan.
    val (copied, _) = leftPlanned()
    val before = batch(copied, 1).plannedBy
    merges(copied, before, saidAfterSilver(copied, 2))("7", "70")
    val ofARunBefore = failed(toSilver(copied))
    ofARunBefore.failure shouldBe FailureClass.Permanent
    ofARunBefore.message should include(
      s"it is of the run $before, which did not plan the batch and did not take the lease of " +
        "its sequence after the run"
    )
    statuses(copied) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
  }

  test("nor is the first batch of a source, a rebuild, in a commit of another control plane") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    dies(source, FaultPoint.AfterPlan)
    // The table of Silver made by the rebuild of another control plane, under the number.
    val twin = orders()
    toBronze(twin, "a.csv", "id,amount\n9,90\n")
    ingested(toSilver(twin))
    val stranger = RunId.generate()
    val first = BatchId(app(source), BatchSeq.of(1).value)
    new SilverWriter(lake, delta, CommitContext.forRun(stranger.uuid)).rebuild(
      silver(source),
      SilverBatch(stranger, source.id, first, Now, saidAfterSilver(source, 1)),
      spark.read
        .format("delta")
        .load(silver(twin).uri)
        .drop(EngineColumns.DeletedAt, EngineColumns.RunId, EngineColumns.BatchSeq)
        .withColumn(EngineColumns.SourceId, lit(source.id.value)),
      Seq(EngineColumns.SourceId),
      Nil
    ) shouldBe a[BatchWrite.Written]

    val refused = failed(toSilver(source))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(s"${silver(source).uri} has $first already")
    refused.message should include(s"the run $stranger, which this control plane does not have")
    statuses(source) shouldBe Seq(1L -> "PLANNED")
    cursorOf(source) shouldBe None
    idsOf(source) shouldBe Seq(("9", 1L))
  }

  test("a batch that the run which planned it merged, and did not commit, is the sequence's") {
    val (source, planner) = leftPlanned()
    merges(source, planner, saidAfterSilver(source, 2))("2", "20") shouldBe a[BatchWrite.Merged]

    toSilver(source) shouldBe a[Outcome.RolledForward]

    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "COMMITTED")
    idsOf(source) shouldBe Seq(("1", 1L), ("2", 2L))
    assertSilverLedger(source)

    // And so is one that a run which took the lease after the planner wrote, and did not
    // commit: it found the batch planned, and wrote it under a greater epoch.
    val (taken, itsPlanner) = leftPlanned()
    dies(taken, FaultPoint.AfterSilverCommit)
    val writer = delta.commit(silver(taken), second(taken)).flatMap(_.run).value
    writer should not be itsPlanner
    toSilver(taken) shouldBe a[Outcome.RolledForward]
    statuses(taken) shouldBe Seq(1L -> "COMMITTED", 2L -> "COMMITTED")
    idsOf(taken) shouldBe Seq(("1", 1L), ("2", 2L))
    assertSilverLedger(taken)
  }

  test(
    "a merge that finds its batch committed under it by another control plane is not this " +
      "run's: the batch is not committed for the rows of the other"
  ) {
    val source = withASecond()
    val stranger = RunId.generate()
    // Between the question that the write asks its table and its commit.
    val overtaken = onceShaped(2) { _ =>
      merges(source, stranger, saidAfterSilver(source, 2))("9", "90") shouldBe a[BatchWrite.Merged]
      ()
    }

    val refused = failed(toSilver(source, hooks = overtaken))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(s"${silver(source).uri} has ${second(source)} already")
    refused.message should include(s"the run $stranger, which this control plane does not have")
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
    // The rows of the other writer are in the table, and those of this run are not.
    idsOf(source) shouldBe Seq(("1", 1L), ("9", 2L))

    // Found committed by the run that planned the batch, which lost its lease and went on, the
    // batch is the sequence's: it is committed as that commit has it.
    val (ours, planner) = leftPlanned()
    val gone = onceShaped(2) { _ =>
      merges(ours, planner, saidAfterSilver(ours, 2))("2", "20"): Unit
    }
    ingested(toSilver(ours, hooks = gone)).batch shouldBe second(ours)
    statuses(ours) shouldBe Seq(1L -> "COMMITTED", 2L -> "COMMITTED")
    idsOf(ours) shouldBe Seq(("1", 1L), ("2", 2L))
    assertSilverLedger(ours)
  }

  test(
    "a batch whose number is in the quarantine of Silver in a commit of a run that the " +
      "control plane does not have is not taken, and nothing of it reaches its table"
  ) {
    def setApart(of: Source, as: RunId): Unit = {
      val session = spark
      import session.implicits._
      new QuarantineWriter(lake, delta, CommitContext.forRun(as.uuid)).write(
        silverQuarantine(of),
        QuarantineBatch(as, of.id, second(of), Now),
        Seq(("b.csv", "{\"id\":\"8\"}", 2L)).toDF("_source_file", "_record", "_bronze_version")
      ): Unit
    }
    val (source, _) = leftPlanned(rejected = "0.9")
    val stranger = RunId.generate()
    setApart(source, stranger)
    val left = versionAt(silver(source))

    val refused = failed(toSilver(source))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(
      s"${silverQuarantine(source).uri} has ${second(source)} already"
    )
    refused.message should include(s"the run $stranger, which this control plane does not have")
    refused.message should include("abandon-batch")
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
    versionAt(silver(source)) shouldBe left

    // The way on that the message says: the batch given up, and the source run again. Its next
    // batch reads the same of Bronze under another number.
    actions.abandon(
      source,
      versionOf(source),
      BatchSeq.of(2).value,
      asked,
      layer = Layer.Silver
    ) shouldBe a[OperatorActions.Outcome.Done]
    ingested(toSilver(source)).batch.seq.value shouldBe 3L
    idsOf(source) shouldBe Seq(("1", 1L), ("2", 3L))
  }

  test(
    "a batch that is staged under its number by a run that the control plane does not have " +
      "is not finished with those rows: nothing of them reaches its table"
  ) {
    everyBatchStaged {
      // The rows that another control plane staged for its batch of the same number: as a batch
      // of Silver stages them, of another row of Bronze. They are taken from the staging of a
      // source like this one, whose run died once it had staged them.
      val twin = withASecond(second = "id,amount\n9,90\n")
      dies(twin, FaultPoint.AfterRead)
      val ofAnother = spark.read.format("delta").load(staging(twin).uri)
      ofAnother.count() shouldBe 1L

      val (source, _) = leftPlanned()
      val stranger = RunId.generate()
      val rows =
        if (ofAnother.columns.contains(EngineColumns.SourceId))
          ofAnother.withColumn(EngineColumns.SourceId, lit(source.id.value))
        else ofAnother
      // Under the plan of the batch, as this control plane has it: a copy of a control plane
      // plans what the original planned.
      new SilverStaging(
        spark,
        lake,
        delta,
        CommitContext.forRun(stranger.uuid),
        SilverStaging.By(stranger, source.id, app(source))
      ).stage(
        staging(source),
        BatchWrite.Batch(stranger, source.id, second(source)),
        batch(source, 2).plan
      )(rows)
        .byThisRun shouldBe true
      val left = versionAt(silver(source))
      val stagedAt = versionAt(staging(source))

      val refused = failed(toSilver(source))

      refused.failure shouldBe FailureClass.Permanent
      refused.message should include(s"${staging(source).uri} has ${second(source)} already")
      refused.message should include(s"the run $stranger, which this control plane does not have")
      // The way on of a staging, which is no table of the source: nothing is taken over.
      refused.message should include("where a batch keeps its rows while it is written")
      refused.message should include(
        s"abandon-batch --source ${source.id} --batch 2 --reason <text> --layer silver"
      )
      refused.message should include(s"run --source ${source.id} --layer silver")
      refused.message should not include "recover-state"
      refused.message should not include "quarantine"
      // Nothing of what was staged is in the table, and nothing was deleted of the staging.
      statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")
      versionAt(silver(source)) shouldBe left
      idsOf(source) shouldBe Seq(("1", 1L))
      versionAt(staging(source)) shouldBe stagedAt

      // The way on that the message says: the batch given up, which deletes what is staged, and
      // the source run again. Its next batch makes its rows of Bronze.
      actions.abandon(
        source,
        versionOf(source),
        BatchSeq.of(2).value,
        asked,
        layer = Layer.Silver
      ) shouldBe a[OperatorActions.Outcome.Done]
      ingested(toSilver(source)).batch.seq.value shouldBe 3L
      idsOf(source) shouldBe Seq(("1", 1L), ("2", 3L))
      assertSilverLedger(source)

      // And the rows that the run which planned the batch staged, before it died, are the
      // batch's: the run after it finishes the batch with them (`SilverStagedBatchSpec`).
      ingested(toSilver(twin)).batch shouldBe second(twin)
      idsOf(twin) shouldBe Seq(("1", 1L), ("9", 2L))
      assertSilverLedger(twin)
    }
  }
}
