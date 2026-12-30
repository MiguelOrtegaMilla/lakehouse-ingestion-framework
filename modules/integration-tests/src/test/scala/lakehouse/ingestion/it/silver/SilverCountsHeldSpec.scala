package lakehouse.ingestion.it.silver

import java.sql.Timestamp
import java.time.Instant

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{EngineColumns, Profile}
import lakehouse.ingestion.core.control.{FailureClass, PlannedBatch, Quarantine, RunCounts}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.{BatchWrite, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.silver.{
  BronzeAsSource,
  SilverBatch,
  SilverChanges,
  SilverPlan,
  SilverWriter
}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.CountsHeldSpec.LosesARow
import lakehouse.ingestion.it.support.ControlPlaneSchema.update
import lakehouse.ingestion.it.support.{CapturedLogs, Died}
import lakehouse.ingestion.logstore.CommitContext
import org.apache.logging.log4j.Level
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, lit}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A batch of Silver whose counts do not agree (ADR-0032): a read of Bronze that has other rows
 * than the log of the table said when the batch was planned is stopped before anything is
 * written; and a commit that says other rows than the batch made of Bronze, with those that the
 * last snapshot of a full load does not have where its MERGE marks them, is refused by the
 * LogStore. Either way nothing of the batch reaches Silver, the run ends as a mistake of the
 * application, and the batch stays planned.
 */
final class SilverCountsHeldSpec
    extends AnyFunSuite
    with Matchers
    with FullLoadSources
    with WatermarkedSources {

  // From how many rows the batches of a run are staged: as a profile that says nothing has it,
  // unless a test says otherwise.
  private var from = Profile.Silver.Default
  override protected def stagesFrom: Profile.Silver = from

  test("a rebuild whose commit says fewer rows than its changes reaches no table, and stays") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")

    val failed = this.failed(toSilver(source, hooks = LosesARow))

    failed.failure shouldBe FailureClass.Internal
    failed.message should include("expected the count numOutputRows 3, and it says 2")
    statuses(source) shouldBe Seq((1L, "PLANNED"))
    // No commit: what the write wrote of its files is no table.
    DeltaLog.forTable(spark, silver(source).uri).update().version shouldBe -1L

    ingested(toSilver(source))
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test("a range whose MERGE is given fewer rows than its changes reaches no table, and stays") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n3,30\n", anHourAgo.plusSeconds(60))
    val before = versionAt(silver(source))

    val failed = this.failed(toSilver(source, hooks = LosesARow))

    failed.failure shouldBe FailureClass.Internal
    failed.message should include("expected the count numSourceRows 2, and it says 1")
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))
    versionAt(silver(source)) shouldBe before

    ingested(toSilver(source))
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test("a range of a full load whose MERGE is given fewer rows than it marks reaches no table") {
    // What the MERGE is given is the changes, and the rows that the last snapshot does not have,
    // which it marks: counted before it, as it reads them, and its commit is held to both,
    // exactly. A row lost of either is refused, here the mark of the key 2.
    table("counted_marks", (1, "a"), (2, "b"), (3, "c"))
    val source = whole("counted_marks")
    snapshot(source)
    ingested(toSilver(source))
    sql("DELETE FROM counted_marks WHERE id = 2")
    snapshot(source)
    val before = versionAt(silver(source))

    val failed = this.failed(toSilver(source, hooks = LosesARow))

    failed.failure shouldBe FailureClass.Internal
    failed.message should include("expected the count numSourceRows 3, and it says 2")
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))
    versionAt(silver(source)) shouldBe before

    ingested(toSilver(source))
    silverOf(source).map(row => row._1 -> row._4) shouldBe Seq(1 -> false, 2 -> true, 3 -> false)
  }

  test("a batch of Silver rolled forward says what its commits, and the plan of a range, say") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    dies(source, FaultPoint.AfterSilverCommit)
    // A rebuild: what it read is not known of its commits, nor of its plan, which is a bound.
    // What it took the place of is of a pass that the run does not make; and a rebuild, which
    // writes every change, applies them all.
    rolledForward(toSilver(source)).counts shouldBe
      RunCounts(
        rowsRead = None,
        rowsWritten = Some(1),
        rowsRejected = Some(0),
        rowsNotApplied = Some(0),
        rowsLate = Some(0)
      )

    toBronze(source, "b.csv", "id,amount\n2,20\n3,30\n", anHourAgo.plusSeconds(60))
    dies(source, FaultPoint.AfterSilverCommit)
    // A range read what the log of Bronze said of it, which its read was held to.
    // What its MERGE did not apply is what its commit was given and did not write.
    rolledForward(toSilver(source)).counts shouldBe
      RunCounts(
        rowsRead = Some(2),
        rowsWritten = Some(2),
        rowsRejected = Some(0),
        rowsNotApplied = Some(0),
        rowsLate = Some(0)
      )
  }

  test("a batch of Silver rolled forward says what was not applied, and how much came late") {
    // Supersedes what P12.0 d2 had here, where how many came late was not known: the commit of
    // the run that died says it, as it says the rest (ADR-0032 §5).
    val source = withLateAndUnchanged("late_rolled_forward")
    dies(source, FaultPoint.AfterSilverCommit)

    val done = rolledForward(toSilver(source))
    val counts = done.counts
    (counts.rowsRead, counts.rowsWritten) shouldBe ((Some(4L), Some(1L)))
    (counts.rowsNotApplied, counts.rowsLate) shouldBe ((Some(3L), Some(2L)))
    runOf(done.run).counts shouldBe counts
  }

  test(
    "a batch rolled forward over a table that was changed by hand does not say how much came late"
  ) {
    val source = withLateAndUnchanged("late_changed_by_hand")
    // A row that a change came late for is deleted by hand, after the version that the changes
    // are counted against and before the merge, which adds the change. Then the run dies.
    val changedAndDies = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit =
        if (point == FaultPoint.AfterSilverCommit) throw new Died
      override def given(batch: PlannedBatch, rows: DataFrame): DataFrame = {
        DeltaTable.forPath(spark, silver(source).uri).delete("order_id = 3")
        rows
      }
    }
    diesOf(source, changedAndDies)

    // The commit says 2, of the table as it was: the run that finds it asks the log, as the one
    // that died would have, and says what is known.
    val counts = rolledForward(toSilver(source)).counts
    (counts.rowsRead, counts.rowsWritten) shouldBe ((Some(4L), Some(2L)))
    (counts.rowsNotApplied, counts.rowsLate) shouldBe ((Some(2L), None))
  }

  test("a batch finished with the rows that a run before it staged says how much came late") {
    val source = withLateAndUnchanged("late_staged_before")
    from = Profile.Silver(stagingFromRows = 0L)
    try dies(source, FaultPoint.AfterRead)
    finally from = Profile.Silver.Default
    SilverPlan.keepsOf(batch(source, 2L).plan) shouldBe Right(SilverPlan.Keeps.Staged)
    val planner = batch(source, 2L).plannedBy

    // The run that finishes it reads nothing of Bronze: the oldest of the changes, which bounds
    // what it reads of Silver to count those that came late, is of the rows of the staging.
    val (done, logged) =
      CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(ingested(toSilver(source)))

    logged.map(_.message).filter(_.contains(s"the rows that the run $planner staged")) should
      have size 1
    logged.filter(_.level == Level.WARN) shouldBe empty
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(4L), Some(1L)))
    (done.counts.rowsNotApplied, done.counts.rowsLate) shouldBe ((Some(3L), Some(2L)))
    runOf(done.run).counts shouldBe done.counts
  }

  test("a batch that another writer of its sequence wrote has the late changes of its commit") {
    val source = withLateAndUnchanged("late_of_another_writer")
    // The run that planned the batch is taken for one that died.
    dies(source, FaultPoint.AfterCounts)
    val other = batch(source, 2L).plannedBy
    // And goes on: it merges the batch after the run that took its lease read it, and before that
    // one writes. The changes are those that the test knows the batch has, made of the rows of
    // Silver.
    val overtaken = hookAt(FaultPoint.AfterCounts) { batch =>
      val there = spark.read
        .format("delta")
        .load(silver(source).uri)
        .drop(EngineColumns.DeletedAt, EngineColumns.RunId, EngineColumns.BatchSeq)
      def change(row: Long, id: Long, amount: Int, at: Instant): DataFrame = there
        .where(col("order_id") === row)
        .withColumn("order_id", lit(id))
        .withColumn("amount", lit(amount).cast("decimal(12,2)"))
        .withColumn("updated_at", lit(Timestamp.from(at)))
        .withColumn(EngineColumns.SourceOrder, lit(Timestamp.from(at)))
        .withColumn(EngineColumns.BronzeVersion, lit(versionAt(bronze(source))))
      new SilverWriter(
        new Lake(lakeRoot, spark.sessionState.newHadoopConf()),
        new DeltaTableTransactions(spark),
        CommitContext.forRun(other.uuid)
      ).merge(
        silver(source),
        SilverBatch(
          other,
          source.id,
          batch.id,
          Instant.parse("2026-12-16T10:00:00Z"),
          saidAfterSilver(source, batch.id.seq.value)
        ),
        change(3, 3, 31, on(1, 19))
          .union(change(6, 6, 61, on(1, 19)))
          .union(change(4, 4, 40, on(1, 21)))
          .union(change(4, 5, 50, on(2, 10))),
        Seq("order_id"),
        oldest = Some(SilverChanges.Oldest(Some(on(1, 19)), None))
      ) shouldBe a[BatchWrite.Merged]
      ()
    }

    val done = ingested(toSilver(source, hooks = overtaken))

    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(4L), Some(1L)))
    (done.counts.rowsNotApplied, done.counts.rowsLate) shouldBe ((Some(3L), Some(2L)))
    runOf(done.run).counts shouldBe done.counts
    // Written once, by the other.
    val rows = spark.read.format("delta").load(silver(source).uri)
    rows
      .where(col("order_id") === 5)
      .select(EngineColumns.RunId)
      .collect()
      .map(_.getString(0)) shouldBe
      Array(other.toString)
    rows.count() shouldBe 5
  }

  test("a batch of Silver says the images that a later image of their key took the place of") {
    val source = orders(rejected = "0.5")
    // Two images of the key 1 in one file, and one with nothing in its key.
    toBronze(source, "a.csv", "id,amount\n1,10\n1,11\n2,20\n,40\n")

    val rebuilt = ingested(toSilver(source))

    rebuilt.counts.rowsRead shouldBe Some(4)
    rebuilt.counts.rowsRejected shouldBe Some(1)
    // Set apart for a key with nothing in it, as its quarantine has it.
    rebuilt.counts.rejectedByType shouldBe Some(Map(Quarantine.ErrorType.MissingKey -> 1L))
    rebuilt.counts.rowsSuperseded shouldBe Some(1)
    rebuilt.counts.rowsNotApplied shouldBe Some(0)
    rebuilt.counts.rowsLate shouldBe Some(0)
    rebuilt.counts.rowsWritten shouldBe Some(2)
    runOf(rebuilt.run).counts shouldBe rebuilt.counts

    // A range of two batches of Bronze: the key 1 in both, and the key 3 twice in one file.
    toBronze(source, "b.csv", "id,amount\n1,12\n", anHourAgo.plusSeconds(60))
    toBronze(source, "c.csv", "id,amount\n1,13\n3,30\n3,31\n", anHourAgo.plusSeconds(120))

    val ranged = ingested(toSilver(source))

    // Of four images, two changes, one for each key: read = rejected + written + superseded +
    // late, with no snapshot of a full load.
    ranged.counts.rowsRead shouldBe Some(4)
    ranged.counts.rowsRejected shouldBe Some(0)
    ranged.counts.rowsSuperseded shouldBe Some(2)
    ranged.counts.rowsNotApplied shouldBe Some(0)
    ranged.counts.rowsLate shouldBe Some(0)
    ranged.counts.rowsWritten shouldBe Some(2)
    runOf(ranged.run).counts shouldBe ranged.counts
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  private def rolledForward(outcome: Outcome): Outcome.RolledForward = outcome match {
    case done: Outcome.RolledForward => done
    case other => fail(s"the batch was not rolled forward: $other")
  }

  test("a read of Bronze with other rows than its log said is stopped before anything is written") {
    val source = orders()
    val at = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    dies(source, FaultPoint.AfterPlan)
    // The plan says the rows of Bronze that its batch reads, as the log of the table said them;
    // a read that has others than it is a mistake of the application, as this one is made.
    SilverPlan.bronzeRowsOf(batch(source, 1L).plan) shouldBe Right(Some(2L))
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.ingestion_batch SET plan = jsonb_set(plan, '{bronze_rows}', '1') " +
          "WHERE txn_app_id = ? AND batch_seq = 1",
        app(source).value
      ) shouldBe 1: Unit
    }

    val failed = this.failed(toSilver(source))

    failed.failure shouldBe FailureClass.Internal
    failed.message should include(s"read 2 rows of ${source.id} of its table of Bronze")
    failed.message should include(s"says that the table at its version $at, at the most, have 1")
    statuses(source) shouldBe Seq((1L, "PLANNED"))
    isThere(silver(source)) shouldBe false
    isThere(silverQuarantine(source)) shouldBe false
  }
}
