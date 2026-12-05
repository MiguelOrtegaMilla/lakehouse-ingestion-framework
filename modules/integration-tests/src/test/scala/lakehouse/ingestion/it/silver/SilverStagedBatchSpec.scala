package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.{Files, Paths}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import lakehouse.ingestion.core.config.{ConnectorKind, Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.{BronzeAsSource, SilverSequence}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, Pace, TakenAtItsWord}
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
 *
 * What is emptied is deleted, so a run that lost its lease empties nothing: its batch is left
 * planned and staged for the run that has the lease, which finishes it.
 */
final class SilverStagedBatchSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  // As any suite of runs has them, but for the test of a run that loses its lease, which is
  // told so at its next renewal: twelve seconds there, renewed every four.
  private var leases = LeaseTiming(2.minutes)
  override protected def timing: LeaseTiming = leases

  // Every batch of the suite stages its rows, however few: what it holds is the staging.
  override protected def stagesFrom: Profile.Silver = Profile.Silver(stagingFromRows = 0L)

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

  test("a run that lost its lease once its rows are in Silver deletes nothing that it staged") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    val lease = LeaseKey.of(source.id, Layer.Silver)
    @volatile var taker = Option.empty[LeasedRun]
    @volatile var stopped = Option.empty[Throwable]

    leases = LeaseTiming(12.seconds)
    val lost =
      try
        // With its rows in Silver, its lease runs out in the database and another run takes it,
        // which finishes nothing and announces nothing to the LogStore: the epoch of the first
        // is still the one in force for its tables, and nothing but the run itself keeps it from
        // emptying its staging. It is told at its next renewal, in a job that would take a minute.
        toSilver(
          source,
          hooks = hookAt(FaultPoint.AfterSilverCommit) { _ =>
            asSuperuser { c =>
              update(
                c,
                "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
                  "WHERE lease_key = ?",
                lease.value
              ) shouldBe 1: Unit
            }
            taker = Some(
              LeasedRun
                .open(
                  database,
                  starting(source, Layer.Silver),
                  versionOf(source),
                  timing,
                  TakenAtItsWord
                )
                .value
            )
            val pace = Pace.fresh()
            stopped = Try(
              spark.sparkContext.parallelize(0 until 24000, 2).map(Pace.paced(pace, 5L)).count()
            ).failed.toOption
          }
        )
      finally leases = LeaseTiming(2.minutes)

    stopped.value.getMessage should include(s"lost the lease of $lease")
    val said = failed(lost)
    said.failure shouldBe FailureClass.Transient
    said.message should include(s"lost the lease of $lease")
    // It let nothing go: the rows of its batch are staged as they were, in their files, by the
    // one commit that staged them, and the batch is planned still, with its rows in Silver.
    staged(source) shouldBe 2L
    files(source) should not be empty
    operations(source) shouldBe Seq("WRITE")
    statuses(source) shouldBe Seq(1L -> "PLANNED")
    silverRows(source).map(_._1) shouldBe Seq("1", "2")

    // The run that has the lease lets it go, and the next one finishes the batch.
    taker.value.finish(RunEnd.Failed(FailureClass.Transient, "stopped by the test")) shouldBe true
    toSilver(source) shouldBe a[Outcome.RolledForward]
    statuses(source) shouldBe Seq(1L -> "COMMITTED")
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
