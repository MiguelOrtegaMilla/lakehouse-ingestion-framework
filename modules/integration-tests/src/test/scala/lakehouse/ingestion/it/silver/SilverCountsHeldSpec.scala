package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.control.{FailureClass, RunCounts}
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.it.ingestion.CountsHeldSpec.LosesARow
import lakehouse.ingestion.it.support.ControlPlaneSchema.update
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A batch of Silver whose counts do not agree (ADR-0032): a read of Bronze that has other rows
 * than the log of the table said when the batch was planned is stopped before anything is
 * written; and a commit that says other rows than the batch made of Bronze is refused by the
 * LogStore. Either way nothing of the batch reaches Silver, the run ends as a mistake of the
 * application, and the batch stays planned.
 */
final class SilverCountsHeldSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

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

  test("a batch of Silver rolled forward says what its commits, and the plan of a range, say") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    dies(source, FaultPoint.AfterSilverCommit)
    // A rebuild: what it read is not known of its commits, nor of its plan, which is a bound.
    rolledForward(toSilver(source)).counts shouldBe
      RunCounts(rowsRead = None, rowsWritten = Some(1), rowsRejected = Some(0))

    toBronze(source, "b.csv", "id,amount\n2,20\n3,30\n", anHourAgo.plusSeconds(60))
    dies(source, FaultPoint.AfterSilverCommit)
    // A range read what the log of Bronze said of it, which its read was held to.
    rolledForward(toSilver(source)).counts shouldBe
      RunCounts(rowsRead = Some(2), rowsWritten = Some(2), rowsRejected = Some(0))
  }

  private def rolledForward(outcome: Outcome): Outcome.RolledForward = outcome match {
    case done: Outcome.RolledForward => done
    case other => fail(s"the batch was not rolled forward: $other")
  }

  test("a read of Bronze with other rows than its log said is stopped before anything is written") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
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
    failed.message should include("says that the table at its version 0, at the most, have 1")
    statuses(source) shouldBe Seq((1L, "PLANNED"))
    isThere(silver(source)) shouldBe false
    isThere(silverQuarantine(source)) shouldBe false
  }
}
