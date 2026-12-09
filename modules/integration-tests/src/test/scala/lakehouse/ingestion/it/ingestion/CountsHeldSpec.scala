package lakehouse.ingestion.it.ingestion

import lakehouse.ingestion.core.control.{FailureClass, PlannedBatch, Quarantine, RunStatus}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, lit}
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A batch of files whose commit does not say what its run read (ADR-0032): the commit is
 * refused by the LogStore, nothing of the batch reaches its table, the run ends as a mistake of
 * the application, and every run after it meets the same until the application is mended.
 *
 * The mistake is made by a test (`FaultHooks.given`): a row of the batch is lost between the
 * count of the run and its write, as a mistake of the engine would lose it.
 */
final class CountsHeldSpec extends AnyFunSuite with Matchers with OptionValues with IngestionSuite {

  import CountsHeldSpec._

  test("a batch whose commit says fewer rows than its run read reaches no table, and stays") {
    val orders = fileSource()
    drop(orders, "a.csv", "id,amount\n1,10\n", anHourAgo)
    ingested(launch(orders))
    val before = tableVersion(orders)
    drop(orders, "b.csv", "id,amount\n2,20\n3,30\n4,40\n", anHourAgo.plusSeconds(60))

    val failed = failure(launch(orders, service(hooks = LosesARow)))

    failed.failure shouldBe FailureClass.Internal
    failed.message should include("does not say what the run counted of its batch")
    failed.message should include("expected the count numOutputRows 3, and it says 2")
    failed.message should include("abandon-batch")
    runOf(failed.run).status shouldBe RunStatus.Failed
    runOf(failed.run).failure.value.message shouldBe failed.message
    // Nothing of the batch is in its table, which is as the batch before left it.
    tableVersion(orders) shouldBe before
    rowsOf(orders).map(_._1) shouldBe Seq("1")
    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))

    // The next run reads the batch again, and meets the same.
    failure(launch(orders, service(hooks = LosesARow))).failure shouldBe FailureClass.Internal
    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))

    // Mended, the batch is written whole, once.
    ingested(launch(orders))
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3", "4")
    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"))
  }

  test("a run says the records that its batch set apart by why, as its quarantine has them") {
    val of = fileSource("json", rejected = Some("0.9"))
    drop(
      of,
      "a.json",
      Seq("""{"id":"1"}""", """{"id":"2"} {"id":"3"}""", """{"id":"4","id":"5"}""", "{", "}")
        .mkString("", "\n", "\n"),
      anHourAgo
    )

    val done = ingested(launch(of))

    done.counts.rowsRejected shouldBe Some(4)
    done.counts.rejectedByType shouldBe Some(
      Map(
        Quarantine.ErrorType.Unparsed -> 2L,
        Quarantine.ErrorType.TrailingText -> 1L,
        Quarantine.ErrorType.DuplicateField -> 1L
      )
    )
    runOf(done.run).counts shouldBe done.counts
    // The records are in its quarantine under the same types, as many of each.
    spark.read
      .format("delta")
      .load(quarantine(of).uri)
      .groupBy(col(Quarantine.ErrorTypeColumn))
      .count()
      .collect()
      .map(row => row.getString(0) -> row.getLong(1))
      .toMap shouldBe done.counts.rejectedByType.value

    // A batch that sets nothing apart says no type: its rows_rejected says none.
    drop(of, "b.json", "{\"id\":\"6\"}\n", anHourAgo.plusSeconds(60))
    val clean = ingested(launch(of))
    clean.counts.rowsRejected shouldBe Some(0)
    clean.counts.rejectedByType shouldBe None
  }

  private def failure(outcome: Outcome): Outcome.Failed = outcome match {
    case failed: Outcome.Failed => failed
    case other => fail(s"the run did not fail: $other")
  }
}

object CountsHeldSpec {

  /** A mistake of the engine, as a test makes it: the row of id 2 is lost after the count. */
  val LosesARow: FaultHooks = new FaultHooks {
    override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
    override def given(batch: PlannedBatch, rows: DataFrame): DataFrame =
      rows.where(col("id") =!= lit("2"))
  }
}
