package lakehouse.ingestion.it.logstore

import java.nio.file.Files
import java.util.UUID

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.tables.DeltaTable
import lakehouse.ingestion.logstore._
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A table that is written whole, emptied and vacuumed with no retention, on `PostgresLogStore`,
 * as the staging of a batch of Silver is (discovery §17, P10): what `VACUUM` asks of the
 * LogStore, inside the context of a run and under its epoch, and what it leaves of the table
 * and of its registry.
 *
 * `VACUUM` deletes files of rows, which the LogStore does not see, and writes to the log what it
 * did, which it does. The table must read and take its next commit after it, with every commit
 * in the registry, none tainted, and the temporary files of its commits where they were.
 */
final class PostgresLogStoreVacuumSpec
    extends AnyFunSuite
    with Matchers
    with CoordinatedDeltaSuite {

  private val NoRetention = "delta.deletedFileRetentionDuration" -> "interval 0 hours"

  /** A `VACUUM` says in the log of its table what it is about to delete, before it deletes it. */
  override protected def sparkConf: Map[String, String] =
    super.sparkConf + ("spark.databricks.delta.vacuum.logging.enabled" -> "true")

  private def staged(name: String): String = {
    val path = tablePath(name)
    rows(0L, 100L).write.format("delta").option(NoRetention._1, NoRetention._2).save(path)
    path
  }

  private def whole(path: String, of: DataFrame): Unit =
    of.write.format("delta").mode("overwrite").save(path)

  private def dataFiles(path: String): Seq[String] =
    Using.resource(Files.walk(directoryOf(path))) {
      _.iterator.asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.endsWith(".parquet"))
        .filterNot(_.toString.contains("_delta_log"))
        .map(_.getFileName.toString)
        .toSeq
    }

  private def healthy(path: String, versions: Long): Unit = {
    val registration = store.registration(keyOf(path)).getOrElse(fail("not registered"))
    registration.taintReason shouldBe None
    (0L to versions).foreach(version => entry(path, version).complete shouldBe true)
  }

  test("a table is emptied and vacuumed inside the context of a run, and takes its next batch") {
    val path = staged("staging")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"staging.${UUID.randomUUID()}/silver"
    val epoch = WriterEpoch(key, 1L)
    val run = CommitContext.forRun(UUID.randomUUID(), epoch)
    WriterEpochs.announce(conf, epoch, run.runId).epoch shouldBe 1L

    run.attribute(whole(path, rows(100L, 150L)))
    val temps = tempsOf(path)
    run.attribute {
      whole(path, rows(0L, 0L))
      DeltaTable.forPath(spark, path).vacuum(0.0): Unit
    }

    dataFiles(path) shouldBe empty
    countOf(path) shouldBe 0L
    val after = versionOf(path)
    info(s"the table is at version $after after an overwrite, an emptying and a VACUUM")
    healthy(path, after)
    // The temporary files of the commits are the LogStore's, in the log, and are left alone.
    tempsOf(path) should contain allElementsOf temps

    run.attribute(whole(path, rows(0L, 10L)))
    countOf(path) shouldBe 10L
    versionOf(path) shouldBe after + 1
    healthy(path, after + 1)
    DeltaLog.clearCache()
    countOf(path) shouldBe 10L
  }

  test("a run whose epoch a later one replaced empties nothing, and vacuums nothing") {
    val path = staged("fenced")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"fenced.${UUID.randomUUID()}/silver"
    val zombie = CommitContext.forRun(UUID.randomUUID(), WriterEpoch(key, 1L))
    WriterEpochs.announce(conf, WriterEpoch(key, 1L), zombie.runId).epoch shouldBe 1L
    val holder = CommitContext.forRun(UUID.randomUUID(), WriterEpoch(key, 2L))
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), holder.runId).epoch shouldBe 2L

    def refused(write: => Unit): Unit = {
      val failure = intercept[Exception](zombie.attribute(write))
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[EpochNotInForceException]) shouldBe true: Unit
    }

    val before = versionOf(path)
    refused(whole(path, rows(0L, 0L)))
    versionOf(path) shouldBe before
    countOf(path) shouldBe 100L

    // The run that holds the lease empties the table: its files may now be deleted. And it
    // has written a file that no commit holds yet, as the next batch that it stages has.
    holder.attribute(whole(path, rows(0L, 0L)))
    val removable = dataFiles(path)
    removable should not be empty
    val inFlight = directoryOf(path).resolve("part-00000-in-flight.snappy.parquet")
    Files.copy(directoryOf(path).resolve(removable.head), inFlight): Unit
    Thread.sleep(50)

    // The run that lost it deletes none of them: what it would write to the log is refused first.
    val emptiedAt = versionOf(path)
    refused(DeltaTable.forPath(spark, path).vacuum(0.0): Unit)
    versionOf(path) shouldBe emptiedAt
    dataFiles(path) should contain theSameElementsAs (removable :+ inFlight.getFileName.toString)

    // They were there to be deleted: the run that holds the lease deletes them all, its own file
    // that no commit holds among them. A run vacuums after its batch, and never while it stages.
    holder.attribute(DeltaTable.forPath(spark, path).vacuum(0.0): Unit)
    dataFiles(path) shouldBe empty
  }
}
