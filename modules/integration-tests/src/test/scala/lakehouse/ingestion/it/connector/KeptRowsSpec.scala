package lakehouse.ingestion.it.connector

import lakehouse.ingestion.engine.connector.KeptRows
import lakehouse.ingestion.it.ingestion.IngestionSuite
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The contract of Spark that the rows of a batch are kept on the disks of its run by, and let go
 * (`KeptRows`), on a session as the engine makes one: where a copy is, that letting it go
 * deletes it there and then, and what a read of a copy that is no longer there fails with, which
 * is what a batch whose executor is gone is told by.
 */
final class KeptRowsSpec extends AnyFunSuite with Matchers with IngestionSuite {

  /** What Spark keeps of rows, by the id of each: its size in memory and on disk. */
  private def kept(): Map[Int, (Long, Long)] =
    spark.sparkContext.getRDDStorageInfo.toSeq
      .filterNot(info => Option(info.name).exists(_.startsWith("Delta Table State")))
      .map(info => info.id -> ((info.memSize, info.diskSize)))
      .toMap

  private def rows(count: Int): DataFrame =
    spark.range(count.toLong).selectExpr("id", "CAST(id AS STRING) AS text")

  test("rows that are kept are on the local disk alone, and what is asked of them reads the copy") {
    val before = kept().keySet

    val copy = KeptRows.of(rows(1000))

    val mine = kept() -- before
    mine should have size 1
    mine.values.foreach { case (memory, disk) =>
      memory shouldBe 0L
      disk should be > 0L
    }
    copy.count() shouldBe 1000L
    copy.where("id >= 990").count() shouldBe 10L
    // Asked again, nothing more is kept.
    (kept() -- before).keySet shouldBe mine.keySet
    KeptRows.letGo(copy) shouldBe true
  }

  test("a copy that is let go is deleted there and then, and a read of it fails as of one lost") {
    val before = kept().keySet
    val copy = KeptRows.of(rows(1000))
    (kept() -- before) should have size 1

    KeptRows.letGo(copy) shouldBe true

    (kept() -- before) shouldBe empty
    val failure = intercept[Exception](copy.count())
    withClue(s"${failure.getClass.getName}: ${failure.getMessage}: ")(
      KeptRows.lost(failure) shouldBe true
    )
  }

  test("rows that are no copy are let go of nothing, and no other failure is one of a lost copy") {
    val before = kept().keySet

    KeptRows.letGo(rows(10)) shouldBe false
    (kept() -- before) shouldBe empty

    KeptRows.lost(new RuntimeException("the table is not there")) shouldBe false
    KeptRows.lost(new RuntimeException(null: String)) shouldBe false
    // Under what Spark and Delta wrap it in.
    KeptRows.lost(
      new RuntimeException(
        "the job failed",
        new IllegalStateException(
          "Checkpoint block rdd_7_0 not found! Either the executor that originally " +
            "checkpointed this partition is no longer alive, or the original RDD is unpersisted."
        )
      )
    ) shouldBe true
  }
}
