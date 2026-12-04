package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.{Files, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{ConnectorKind, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.{BronzeAsSource, SilverSequence}
import lakehouse.ingestion.it.support.CapturedLogs
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A batch of Silver and its staging (`SilverStaging`), end to end: by the service, real Delta
 * through the coordinated LogStore and a real control plane.
 *
 * The rows of a batch are staged before anything is counted, and are what the batch is finished
 * with, whichever run finishes it and whatever it would make of Bronze by then. The staging is
 * emptied, and its files deleted, once the rows are in the table of Silver and before the batch
 * is committed, under the lease of its run: a run that dies after that leaves a batch that its
 * table has, which is committed with nothing read. A batch that is stopped for the rows that it
 * sets apart stays planned, and staged. And what a batch that is no longer planned left there is
 * emptied before the next is planned.
 */
final class SilverStagedBatchSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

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

  private def emptyAndDeleted(of: Source): Unit = {
    staged(of) shouldBe 0L
    files(of) shouldBe empty: Unit
  }

  private def typed(rejected: String, id: String = newSourceId().value): Source =
    orders(id = id, columns = "amount: { silver: { type: int } }", rejected = rejected)

  test("a batch stages its rows, and its staging is emptied once they are in Silver") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n2,21\n")

    ingested(toSilver(source))

    silverRows(source).map(_._1) shouldBe Seq("1", "2")
    emptyAndDeleted(source)
    // One commit of the rows, one that takes them away, and a VACUUM that deletes their files.
    operations(source) shouldBe Seq("WRITE", "WRITE", "VACUUM START", "VACUUM END")
    // And the next batch is one more of each, in the table that is there.
    toBronze(source, "b.csv", "id,amount\n3,30\n", anHourAgo.plusSeconds(60))
    ingested(toSilver(source))
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
    emptyAndDeleted(source)
    operations(source) should have size 8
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

  test("what a batch that was given up left is emptied before the next batch is planned") {
    val strict = typed(rejected = "0.1")
    toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    val actions =
      new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)
    val asked = OperatorRequest.of("ops.oncall", "its rows are to be made again").value
    actions.abandon(
      strict,
      versionOf(strict),
      BatchSeq.of(1).value,
      asked,
      layer = Layer.Silver
    ) shouldBe
      a[OperatorActions.Outcome.Done]

    val lenient = typed(rejected = "0.9", id = strict.id.value)
    val (_, logged) =
      CapturedLogs.under(classOf[SilverSequence].getName, Level.INFO)(ingested(toSilver(lenient)))

    logged.map(_.message).filter(_.contains("left in it, and was emptied")) should have size 1
    statuses(lenient) shouldBe Seq(1L -> "ABANDONED", 2L -> "COMMITTED")
    emptyAndDeleted(lenient)
  }
}
