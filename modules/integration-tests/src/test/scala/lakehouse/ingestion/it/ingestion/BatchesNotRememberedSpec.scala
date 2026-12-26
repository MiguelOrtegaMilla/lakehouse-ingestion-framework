package lakehouse.ingestion.it.ingestion

import java.net.URI
import java.nio.file.Paths

import scala.util.Using

import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.it.support.{
  CoordinationSchema,
  CoordinationStores,
  Died,
  LocalSparkSuite
}
import lakehouse.ingestion.logstore.TableMaintenance
import lakehouse.ingestion.logstore.coordination.{MaintenanceRequest, PostgresRegistryMaintenance}
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A table that has batches of a sequence which the control plane does not remember (discovery
 * §17, P12.6): one that was made anew, or restored from a copy that is earlier than the table.
 *
 * The control plane numbers the next batch after the last that it knows, and the table has that
 * number already: Delta skips a write under a number that the table has, without a word, and
 * the run would record its batch with the commit of the other, as it does a batch that a run of
 * its own sequence wrote before it. The rows that its plan read, and the table does not have,
 * would be read by no run after it. Found by running the runbook of a control plane that is
 * made anew, for real: two rows of the source were in no table, and both runs ended in 0.
 *
 * The batches of the control plane of before are written here as they were then: an append to
 * the table under the name of the sequence and a number, with rows of the table's own.
 */
final class BatchesNotRememberedSpec extends AnyFunSuite with Matchers with IngestionSuite {

  private val later = anHourAgo.plusSeconds(60)

  private def sequenceOf(of: Source): String = batchId(of, 1).app.value

  /** A batch of `of` that another control plane numbered `seq`, in its table, with one row. */
  private def writtenUnderAnother(of: Source, seq: Long): Unit = {
    val table = bronze(of).uri
    spark.read
      .format("delta")
      .load(table)
      .limit(1)
      .write
      .format("delta")
      .mode("append")
      .option("txnAppId", sequenceOf(of))
      .option("txnVersion", seq)
      .save(table)
  }

  private def idsOf(of: Source): Seq[String] = rowsOf(of).map(_._1).sorted

  /** A table is deleted, and its registry reset, as an operator does with the maintenance role. */
  private def gone(table: TableLocation): Unit = {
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
        MaintenanceRequest("an operator", "the quarantine of another control plane was put away")
      )
    }
  }

  private def refused(outcome: Outcome, of: Source, known: String, has: Long): Unit =
    outcome match {
      case Outcome.Failed(_, failure, message) =>
        failure shouldBe FailureClass.Permanent
        message should include(
          s"the table at ${bronze(of).uri} has the batches of ${sequenceOf(of)} up to #$has, " +
            s"and the control plane of this run $known"
        )
        message should include("Nothing was planned, read or written")
        // The two ways out that there are, which the runbook quotes.
        message should include(
          "Run the source with the control plane that wrote the table, restored from a copy " +
            "that is later than the last batch of the table; or give the source a table of " +
            "its own (targets.bronze.table), which it is read into from its start"
        ): Unit
      case other => fail(s"the run was not refused: $other")
    }

  test(
    "a control plane that was restored from a copy earlier than the table plans no batch " +
      "under a number that the table has, and says so for good"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    // The control plane knows the first batch, and the table has two more: those that were
    // written after the copy that the control plane was restored from.
    writtenUnderAnother(orders, 2)
    writtenUnderAnother(orders, 3)
    val before = (idsOf(orders), tableVersion(orders))
    drop(orders, "b.csv", "id\n2\n", later)

    val outcome = launch(orders)

    refused(outcome, orders, "knows them up to #1", has = 3)
    // Nothing was planned: no batch is left for the next run to take for written.
    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"))
    runOf(outcome.run).status shouldBe RunStatus.Failed
    holderOf(orders) shouldBe None
    (idsOf(orders), tableVersion(orders)) shouldBe before
    // And the next run is told the same: the file is not taken for read by any of them.
    refused(launch(orders), orders, "knows them up to #1", has = 3)
    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"))
  }

  test("a control plane that was made anew plans no batch for a table that has batches") {
    val orders = fileSource()
    val made = fileSource()
    drop(made, "a.csv", "id\n1\n")
    ingested(launch(made)).batch shouldBe batchId(made, 1)
    // The table of the source, as the control plane of before left it: with a batch, which
    // this one has no row of.
    spark.read
      .format("delta")
      .load(bronze(made).uri)
      .write
      .format("delta")
      .option("txnAppId", sequenceOf(orders))
      .option("txnVersion", 1L)
      .save(bronze(orders).uri)
    drop(orders, "a.csv", "id\n7\n")

    val outcome = launch(orders)

    refused(outcome, orders, "has none of them", has = 1)
    batchesOf(orders) shouldBe empty
    tableVersion(orders) shouldBe 0L
  }

  /** The quarantine of `of` as another control plane left it: with a batch `seq` of its sequence. */
  private def quarantineWrittenUnderAnother(of: Source, seq: Long): Unit = {
    // The records of a source of its own, which a run of this control plane set apart.
    val other = fileSource(rejected = Some("0.5"))
    drop(other, "a.csv", "id,amount\n1,2\n3\n")
    ingested(launch(other)).counts.rowsRejected shouldBe Some(1L)
    spark.read
      .format("delta")
      .load(quarantine(other).uri)
      .write
      .format("delta")
      .option("txnAppId", sequenceOf(of))
      .option("txnVersion", seq)
      .save(quarantine(of).uri)
  }

  test(
    "a control plane that was made anew plans no batch while the quarantine of its source has " +
      "batches of its sequence, whatever its table has"
  ) {
    // The way out of the runbook for a table with batches of before: a table of its own. Its
    // quarantine is of the source, and not of the table: it has the batches of before still.
    val orders = fileSource(rejected = Some("0.5"))
    quarantineWrittenUnderAnother(orders, 1)
    val before = quarantinedOf(orders)
    drop(orders, "a.csv", "id,amount\n1,2\n3\n")

    val outcome = launch(orders)

    // Planned as #1, the batch would have its record taken for set apart: Delta writes nothing
    // under a number that the quarantine has, and the run would say 1 rejected, and end in 0.
    outcome match {
      case Outcome.Failed(_, failure, message) =>
        failure shouldBe FailureClass.Permanent
        message should include(
          s"the quarantine at ${quarantine(orders).uri} has the batches of " +
            s"${sequenceOf(orders)} up to #1, and the control plane of this run has none of them"
        )
        message should include("Nothing was planned, read or written")
        message should include("maintain-table reset")
      case other => fail(s"the run was not refused: $other")
    }
    batchesOf(orders) shouldBe empty
    tableIsThere(orders) shouldBe false
    quarantinedOf(orders) shouldBe before

    // The way out that the message gives: what the quarantine has was looked at, its directory
    // is deleted, and its registry reset. The batch is planned then, and its record set apart.
    gone(quarantine(orders))
    val done = ingested(launch(orders))
    done.batch shouldBe batchId(orders, 1)
    done.counts.rowsRejected shouldBe Some(1L)
    quarantinedOf(orders) shouldBe Seq((1L, "a.csv", "3"))
    idsOf(orders) shouldBe Seq("1")
  }

  test("a batch that a run left planned and written is still committed by the next, unread") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders)).batch shouldBe batchId(orders, 1)
    drop(orders, "b.csv", "id\n2\n", later)
    intercept[Died] {
      launch(orders, service(hookAt(FaultPoint.AfterBronzeCommit)(_ => throw new Died)))
    }
    expire(orders)

    launch(orders) shouldBe a[Outcome.RolledForward]

    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"))
    idsOf(orders) shouldBe Seq("1", "2")
    assertLedger(orders)
  }
}
