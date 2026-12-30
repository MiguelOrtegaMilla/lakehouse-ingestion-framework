package lakehouse.ingestion.it.ingestion

import java.util.UUID

import io.circe.Json
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.delta.{BatchWrite, CommitMetadata, Lake}
import lakehouse.ingestion.engine.quarantine.{QuarantineBatch, QuarantineWriter}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.Died
import lakehouse.ingestion.logstore.CommitContext
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Whose the commit is that has the number of a batch in a table (ADR-0037 §8, §10): Delta skips
 * a write under a number that a table has, and a run that finds its number there takes the
 * batch for its own only where the commit says a run that its control plane has, and, in the
 * table of the rows, this control plane. Two control planes over one lake, or one restored from
 * a copy while the original went on, plan the same number: neither takes the batch of the other.
 *
 * The other writer is made by hand, as a control plane that this one knows nothing of would
 * write: under the number of the sequence, with a run of its own.
 */
final class WhoseCommitSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with IngestionSuite {

  private def lake = new Lake(lakeRoot, spark.sessionState.newHadoopConf())

  /** A run that planned the next batch of a source and died before it wrote anything. */
  private def diesPlanned(of: Source): RunId = {
    intercept[Died](launch(of, service(hookAt(FaultPoint.AfterPlan)(_ => throw new Died))))
    val dead = holderOf(of).value
    expire(of)
    dead
  }

  /** The rows of a batch, written to the table of a source by a run, as a writer of Bronze. */
  private def writes(of: Source, batch: BatchId, as: RunId, state: CommitMetadata.State)(
      ids: String*
  ): BatchWrite.Result = {
    val session = spark
    import session.implicits._
    new BronzeWriter(lake, delta, CommitContext.forRun(as.uuid)).write(
      bronze(of),
      BronzeBatch(as, of.id, batch, Now, state),
      ids.toDF("id"),
      of.schema,
      of.columns,
      Vector.empty
    )
  }

  /** The rows of the table of a source, each with its batch: those of a writer by hand name no file. */
  private def idsOf(of: Source): Seq[(String, Long)] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id", "_batch_seq")
      .collect()
      .map(row => (row.getString(0), row.getLong(1)))
      .sorted
      .toSeq

  private def refused(outcome: Outcome): Outcome.Failed = outcome match {
    case failed: Outcome.Failed => failed
    case other => fail(s"the run was not refused: $other")
  }

  test(
    "a batch whose number is in its table in a commit of a run that the control plane does " +
      "not have is not taken: the run ends with the batch planned, and writes nothing after"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = batchId(orders, 1)
    diesPlanned(orders)
    // Another control plane over the lake planned the same number, and wrote it.
    val stranger = RunId.generate()
    writes(orders, first, stranger, saidAfter(orders, first))("7") shouldBe
      BatchWrite.Written(0, conflicts = 0, rows = Some(1))

    val failed = refused(launch(orders))

    failed.failure shouldBe FailureClass.Permanent
    failed.message should include(s"${bronze(orders).uri} has $first already")
    failed.message should include(s"the run $stranger, which this control plane does not have")
    failed.message should include("recover-state")
    // Nothing of it was taken: the batch is planned, nothing is accounted for, and the table is
    // as the other writer left it.
    batchOf(first).status shouldBe BatchStatus.Planned
    stateOf(orders) shouldBe None
    takenOf(orders) shouldBe empty
    tableVersion(orders) shouldBe 0L
    idsOf(orders) shouldBe Seq(("7", 1L))
    holderOf(orders) shouldBe None
    runOf(failed.run).status shouldBe RunStatus.Failed

    // The run after it meets the same.
    refused(launch(orders)).failure shouldBe FailureClass.Permanent
    batchOf(first).status shouldBe BatchStatus.Planned
    tableVersion(orders) shouldBe 0L
  }

  test("nor is one in a commit of a run that it has, with the state of another control plane") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = batchId(orders, 1)
    val dead = diesPlanned(orders)
    val another = UUID.randomUUID()
    writes(orders, first, dead, saidAfter(orders, first).copy(controlPlane = another))("7")

    val failed = refused(launch(orders))

    failed.failure shouldBe FailureClass.Permanent
    failed.message should include(s"the control plane $another")
    failed.message should include("recover-state")
    batchOf(first).status shouldBe BatchStatus.Planned
    tableVersion(orders) shouldBe 0L

    // Nor one of a run that it has, which says the state of another plan: the same number,
    // planned twice, by a control plane and by a copy of it.
    val moved = fileSource()
    drop(moved, "a.csv", "id\n1\n")
    val planner = diesPlanned(moved)
    val ofAnotherPlan = saidAfter(moved, batchId(moved, 1))
      .copy(watermark = Some(Json.obj("value" -> Json.fromInt(7))))
    writes(moved, batchId(moved, 1), planner, ofAnotherPlan)("7")
    val another2 = refused(launch(moved))
    another2.failure shouldBe FailureClass.Permanent
    another2.message should include("says another state of its sequence than the plan of the batch")
    batchOf(batchId(moved, 1)).status shouldBe BatchStatus.Planned

    // Nor one of a run that it has, which took the lease of the sequence before the run that
    // planned the batch and did not plan it: a copy has the runs that the original had when
    // it was taken.
    val copied = fileSource()
    drop(copied, "a.csv", "id\n1\n", anHourAgo)
    val earlier = ingested(launch(copied)).run
    drop(copied, "b.csv", "id\n2\n", anHourAgo.plusSeconds(60))
    val later = diesPlanned(copied)
    val second = batchId(copied, 2)
    writes(copied, second, earlier, saidAfter(copied, second))("7")
    val tooEarly = refused(launch(copied))
    tooEarly.failure shouldBe FailureClass.Permanent
    tooEarly.message should include(
      s"the run $earlier, which did not plan the batch and did not take the lease of its " +
        s"sequence after the run $later, which planned it (the epochs 1 and 2)"
    )
    batchOf(second).status shouldBe BatchStatus.Planned

    // Nor one of a run that it has, of another sequence: its epoch is of another lease, and
    // is not compared, however great it is.
    val theirs = fileSource()
    drop(theirs, "a.csv", "id\n1\n", anHourAgo)
    ingested(launch(theirs))
    drop(theirs, "b.csv", "id\n2\n", anHourAgo.plusSeconds(60))
    ingested(launch(theirs))
    drop(theirs, "c.csv", "id\n3\n", anHourAgo.plusSeconds(120))
    val ofAnother = ingested(launch(theirs)).run
    val ours = fileSource()
    drop(ours, "a.csv", "id\n1\n")
    val ourPlanner = diesPlanned(ours)
    runOf(ofAnother).epoch.value.value should be > runOf(ourPlanner).epoch.value.value
    writes(ours, batchId(ours, 1), ofAnother, saidAfter(ours, batchId(ours, 1)))("7")
    val notOfIt = refused(launch(ours))
    notOfIt.failure shouldBe FailureClass.Permanent
    notOfIt.message should include(
      s"the run $ofAnother, which is no run that writes the batches of ${batchId(ours, 1).app}"
    )
    batchOf(batchId(ours, 1)).status shouldBe BatchStatus.Planned

    // And one of the run that planned it, of this control plane, is rolled forward as ever.
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    val planned = diesPlanned(returns)
    writes(returns, batchId(returns, 1), planned, saidAfter(returns, batchId(returns, 1)))("1")
    launch(returns) shouldBe a[Outcome.RolledForward]
    batchOf(batchId(returns, 1)).status shouldBe BatchStatus.Committed
  }

  test(
    "a batch that the run which took the lease of its planner wrote is the sequence's, " +
      "whatever the clock said when that run started"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = batchId(orders, 1)
    val planner = diesPlanned(orders)
    // The run after it takes the lease, finds the batch planned, writes its rows, and dies
    // before the control plane has them.
    val dies = service(hookAt(FaultPoint.AfterBronzeCommit)(_ => throw new Died))
    intercept[Died](launch(orders, dies))
    val writer = holderOf(orders).value
    expire(orders)
    writer should not be planner
    // The clock that a control plane stamps its rows with can step back: the run that wrote
    // the batch reads as started before the batch was planned. Its epoch is what says that it
    // took the lease after the run that planned.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.ingestion_run SET started_at = started_at - interval '1 hour' " +
          "WHERE run_id = ?",
        writer.uuid
      ) shouldBe 1: Unit
    }
    runOf(writer).startedAt.isBefore(batchOf(first).plannedAt) shouldBe true
    runOf(writer).epoch.value.value should be > runOf(planner).epoch.value.value

    launch(orders) shouldBe a[Outcome.RolledForward]

    batchOf(first).status shouldBe BatchStatus.Committed
    idsOf(orders) shouldBe Seq(("1", 1L))
    tableVersion(orders) shouldBe 0L
    assertLedger(orders)
  }

  test("nor is one in a commit that says no run, or no state of its sequence") {
    // A commit under the number of the sequence that is not as the engine writes one: by a
    // writer that goes around it, or of a table of before its commits said their state.
    def appended(of: Source, said: Option[String]): Unit = {
      val session = spark
      import session.implicits._
      val first = batchId(of, 1)
      val writer = Seq("7")
        .toDF("id")
        .write
        .format("delta")
        .mode("append")
        .option("txnAppId", first.app.value)
        .option("txnVersion", first.seq.value)
      said.fold(writer)(writer.option(CommitMetadata.WriteOption, _)).save(bronze(of).uri)
    }

    val silent = fileSource()
    drop(silent, "a.csv", "id\n1\n")
    diesPlanned(silent)
    appended(silent, None)
    val noRun = refused(launch(silent))
    noRun.failure shouldBe FailureClass.Permanent
    noRun.message should include("does not say the run that wrote it")
    batchOf(batchId(silent, 1)).status shouldBe BatchStatus.Planned

    val stateless = fileSource()
    drop(stateless, "a.csv", "id\n1\n")
    val dead = diesPlanned(stateless)
    appended(stateless, Some(CommitMetadata(dead, stateless.id, batchId(stateless, 1)).text))
    val noState = refused(launch(stateless))
    noState.failure shouldBe FailureClass.Permanent
    noState.message should include("says no state of its sequence that can be read")
    batchOf(batchId(stateless, 1)).status shouldBe BatchStatus.Planned
  }

  test(
    "a batch whose number is in its quarantine in a commit of a run that the control plane " +
      "does not have is not taken, and nothing of it reaches its table"
  ) {
    def setApart(of: Source, as: RunId): Unit = {
      val session = spark
      import session.implicits._
      new QuarantineWriter(lake, delta, CommitContext.forRun(as.uuid)).write(
        quarantine(of),
        QuarantineBatch(as, of.id, batchId(of, 1), Now),
        Seq(("a.json", "{")).toDF("_source_file", "_record")
      ): Unit
    }
    def left(): (Source, RunId) = {
      val of = fileSource("json", rejected = Some("0.9"))
      drop(of, "a.json", "{\"id\":\"1\"}\n{\n")
      (of, diesPlanned(of))
    }

    val (orders, _) = left()
    val first = batchId(orders, 1)
    val stranger = RunId.generate()
    setApart(orders, stranger)

    val failed = refused(launch(orders))

    failed.failure shouldBe FailureClass.Permanent
    failed.message should include(s"${quarantine(orders).uri} has $first already")
    failed.message should include(s"the run $stranger, which this control plane does not have")
    failed.message should include("recover-state")
    batchOf(first).status shouldBe BatchStatus.Planned
    tableIsThere(orders) shouldBe false
    stateOf(orders) shouldBe None

    // The records that the run that planned the batch set apart, before it died, are the
    // batch's: the run after it goes on from them, and sets them apart no second time.
    val (returns, dead) = left()
    setApart(returns, dead)
    ingested(launch(returns)).batch shouldBe batchId(returns, 1)
    rowsOf(returns).map(_._1) shouldBe Seq("1")
    spark.read.format("delta").load(quarantine(returns).uri).count() shouldBe 1L

    // A batch that is run again and sets nothing apart writes nothing to its quarantine, and
    // what the quarantine has under its number is asked whose it is all the same.
    val clean = fileSource("json", rejected = Some("0.9"))
    drop(clean, "a.json", "{\"id\":\"1\"}\n")
    diesPlanned(clean)
    setApart(clean, stranger)
    val again = refused(launch(clean))
    again.failure shouldBe FailureClass.Permanent
    again.message should include(s"${quarantine(clean).uri} has ${batchId(clean, 1)} already")
    again.message should include("abandon-batch")
    tableIsThere(clean) shouldBe false
    batchOf(batchId(clean, 1)).status shouldBe BatchStatus.Planned

    // And of a batch whose rows are in its table, by the run that planned it: it is not
    // rolled forward over a quarantine of another.
    val (written, planner) = left()
    setApart(written, stranger)
    writes(written, batchId(written, 1), planner, saidAfter(written, batchId(written, 1)))("1")
    val notForward = refused(launch(written))
    notForward.failure shouldBe FailureClass.Permanent
    notForward.message should include(s"${quarantine(written).uri} has")
    batchOf(batchId(written, 1)).status shouldBe BatchStatus.Planned
  }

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
    "a write that Delta skips, for a commit that another control plane made while it was " +
      "shaped, is not this run's: the batch is not committed for the rows of the other"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n", anHourAgo)
    val one = ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", anHourAgo.plusSeconds(60))
    val second = batchId(orders, 2)
    val stranger = RunId.generate()
    // Held between the question that the write asks its table and its commit: Delta finds the
    // number there, and skips the write without a word.
    val overtaken = service(onceShaped(2) { batch =>
      writes(orders, batch.id, stranger, saidAfter(orders, batch.id))("9") shouldBe
        a[BatchWrite.Written]
      ()
    })

    val failed = refused(launch(orders, overtaken))

    failed.failure shouldBe FailureClass.Permanent
    failed.message should include(s"${bronze(orders).uri} has $second already")
    failed.message should include(s"the run $stranger, which this control plane does not have")
    batchOf(second).status shouldBe BatchStatus.Planned
    // The rows of the other writer are in the table, and those of this run are not.
    idsOf(orders) shouldBe Seq(("1", 1L), ("9", 2L))
    takenOf(orders).map(_._1) shouldBe Seq("a.csv")

    // Skipped for a commit of the run that planned the batch, which lost its lease and went
    // on, the batch is the sequence's: it is committed as that commit has it, with the rows of
    // that run and none of this one.
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n", anHourAgo)
    ingested(launch(returns))
    drop(returns, "b.csv", "id\n2\n", anHourAgo.plusSeconds(60))
    val planner = diesPlanned(returns)
    val gone = service(onceShaped(2) { batch =>
      writes(returns, batch.id, planner, saidAfter(returns, batch.id))("2"): Unit
    })
    val done = ingested(launch(returns, gone))
    done.batch shouldBe batchId(returns, 2)
    done.counts.rowsWritten shouldBe Some(1)
    batchOf(done.batch).status shouldBe BatchStatus.Committed
    spark.read
      .format("delta")
      .load(bronze(returns).uri)
      .where("_batch_seq = 2")
      .select("_run_id")
      .collect()
      .map(_.getString(0))
      .toSeq shouldBe Seq(planner.toString)
    one.batch shouldBe batchId(orders, 1)
  }
}
