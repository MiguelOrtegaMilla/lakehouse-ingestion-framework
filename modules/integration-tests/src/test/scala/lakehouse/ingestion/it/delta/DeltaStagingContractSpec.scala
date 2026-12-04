package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.support.{LocalSparkSuite, TasksRun}
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile, SetTransaction}
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 does with a table that holds the rows of one batch at a time, written whole
 * by each batch and emptied after it: the facts that the staging of a batch of Silver is built
 * on (discovery §17, P10). A table made to say nothing of its rows in its log; an overwrite
 * with no rows; what `VACUUM` takes with no retention, when a table lets it, and what it leaves;
 * what it writes to the log; and a `MERGE` whose source is a table of Delta at a version.
 *
 * These are characterisation tests, as those of `DeltaReplaceWhereContractSpec` are, which has
 * the overwrite of a whole table under a transaction: they test Delta, and no code of the engine
 * is in them. An upgrade that changes one of these facts fails here, with the name of the
 * assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class DeltaStagingContractSpec extends AnyFunSuite with Matchers with LocalSparkSuite {

  import DeltaStagingContractSpec._

  private def rows(from: Long, until: Long): DataFrame =
    spark.range(from, until).select(col("id"), col("id").cast("string").as("text"))

  /** A table of the ids 0 to 99, at version 0, under the transaction of a batch. */
  private def staged(name: String, properties: (String, String)*): String = {
    val path = tablePath(name)
    properties
      .foldLeft(rows(0L, 100L).write.format("delta")) { case (writer, (key, value)) =>
        writer.option(key, value)
      }
      .option("txnAppId", Sequence)
      .option("txnVersion", 1L)
      .save(path)
    path
  }

  private def emptied(path: String): Unit =
    rows(0L, 0L).write.format("delta").mode("overwrite").save(path)

  private def log(path: String): DeltaLog = DeltaLog.forTable(spark, path)

  private def version(path: String): Long = log(path).update().version

  private def directory(path: String): Path = Paths.get(URI.create(path))

  /** The files of rows under the directory of a table, whatever the log says of them. */
  private def dataFiles(path: String): Seq[String] =
    Using.resource(Files.walk(directory(path))) {
      _.iterator.asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.endsWith(".parquet"))
        .filterNot(_.toString.contains("_delta_log"))
        .map(_.getFileName.toString)
        .toSeq
        .sorted
    }

  private def actionsAt(path: String, at: Long) =
    log(path).getChanges(at).next()._2

  test("a table made to keep no statistics has no value of a row in its log") {
    val path = staged("no_statistics", NoStatistics)
    val added = actionsAt(path, 0L).collect { case add: AddFile => add }
    added should not be empty
    added.foreach { add =>
      add.stats should include("numRecords")
      add.stats should not include "minValues"
      add.stats should not include "maxValues"
    }
    // And a table that is not told has them: the first and the last text of its file.
    val told = staged("statistics")
    actionsAt(told, 0L).collect { case add: AddFile => add }.foreach { add =>
      add.stats should include("minValues")
    }
  }

  test(
    "an overwrite of the whole table, with another schema, keeps what the table says of itself"
  ) {
    val path = staged("kept", NoStatistics, NoRetention)
    spark
      .range(0L, 5L)
      .select(col("id").cast("string").as("other"))
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .option("txnAppId", Sequence)
      .option("txnVersion", 2L)
      .save(path)
    val configuration = log(path).update().metadata.configuration
    configuration.get(NoStatistics._1) shouldBe Some("0")
    configuration.get(NoRetention._1) shouldBe Some(NoRetention._2)
    actionsAt(path, 1L).collect { case add: AddFile => add }.foreach { add =>
      add.stats should not include "minValues"
    }
  }

  test("an overwrite with no rows takes every file away in one commit, and adds none") {
    val path = staged("emptied")
    emptied(path)
    version(path) shouldBe 1L
    val actions = actionsAt(path, 1L)
    actions.collect { case remove: RemoveFile => remove } should have size
      actionsAt(path, 0L).collect { case add: AddFile => add }.size.toLong
    actions.collect { case add: AddFile => add } shouldBe empty
    actions.collect { case txn: SetTransaction => txn } shouldBe empty
    spark.read.format("delta").load(path).count() shouldBe 0L
    // The files are there until they are vacuumed, and the version before is still read.
    dataFiles(path) should not be empty
    spark.read.format("delta").option("versionAsOf", 0L).load(path).count() shouldBe 100L
  }

  test("a table that is emptied still says that it has the transaction of the batch") {
    val path = staged("still_said")
    emptied(path)
    log(path).update().transactions.get(Sequence) shouldBe Some(1L)
    // And a write under that transaction is taken for written: nothing is added.
    rows(0L, 100L).write
      .format("delta")
      .mode("overwrite")
      .option("txnAppId", Sequence)
      .option("txnVersion", 1L)
      .save(path)
    version(path) shouldBe 1L
    spark.read.format("delta").load(path).count() shouldBe 0L
  }

  test("VACUUM with no retention is refused by a table that does not say so") {
    val path = staged("refused")
    emptied(path)
    val refused = intercept[IllegalArgumentException](DeltaTable.forPath(spark, path).vacuum(0.0))
    refused.getMessage should include("retention")
    dataFiles(path) should not be empty
  }

  test("VACUUM with no retention, where the table says so, takes the files of an emptied table") {
    val path = staged("vacuumed", NoRetention)
    emptied(path)
    dataFiles(path) should not be empty
    DeltaTable.forPath(spark, path).vacuum(0.0): Unit
    dataFiles(path) shouldBe empty
    spark.read.format("delta").load(path).count() shouldBe 0L
  }

  test("a table with no retention is read at its last version, and at none before it") {
    val path = staged("last_alone", NoRetention)
    rows(100L, 150L).write
      .format("delta")
      .mode("overwrite")
      .option("txnAppId", Sequence)
      .option("txnVersion", 2L)
      .save(path)
    spark.read.format("delta").option("versionAsOf", 1L).load(path).count() shouldBe 50L
    // Nothing was vacuumed, and the files of the version before are there: Delta refuses all the
    // same, by what the table says.
    dataFiles(path).size should be > log(path).update().numOfFiles.toInt
    val refused = intercept[Exception] {
      spark.read.format("delta").option("versionAsOf", 0L).load(path).count()
    }
    refused.toString should include(BeyondRetention)
  }

  test("VACUUM with no retention leaves the files of the table as it is, and takes the others") {
    val path = staged("kept_files", NoRetention)
    rows(100L, 150L).write
      .format("delta")
      .mode("overwrite")
      .option("txnAppId", Sequence)
      .option("txnVersion", 2L)
      .save(path)
    val current = log(path).update().allFiles.collect().map(_.path).toSeq.sorted
    // A file that no commit holds, as a writer that died before its commit leaves it.
    val stray = directory(path).resolve("part-00000-stray.snappy.parquet")
    Files.copy(directory(path).resolve(current.head), stray): Unit
    Thread.sleep(50)
    DeltaTable.forPath(spark, path).vacuum(0.0): Unit
    dataFiles(path) shouldBe current
    spark.read.format("delta").load(path).count() shouldBe 50L
  }

  test("what VACUUM writes to the log of its table") {
    val path = staged("logged", NoRetention)
    emptied(path)
    val before = version(path)
    DeltaTable.forPath(spark, path).vacuum(0.0): Unit
    val operations = DeltaTable
      .forPath(spark, path)
      .history()
      .where(col("version") > before)
      .select("operation")
      .collect()
      .map(_.getString(0))
      .toSeq
    info(s"VACUUM made ${version(path) - before} commits: ${operations.mkString(", ")}")
    // Whatever it writes, the table reads, and takes the next batch.
    rows(0L, 10L).write
      .format("delta")
      .mode("overwrite")
      .option("txnAppId", Sequence)
      .option("txnVersion", 2L)
      .save(path)
    spark.read.format("delta").load(path).count() shouldBe 10L
    version(path) - before shouldBe VacuumCommits + 1
  }

  test("VACUUM lists a table of one file in as many tasks as a session lists a source in") {
    spark.conf.getOption(ListedIn) shouldBe Some("10000")
    val unsaid = staged("listed", NoRetention)
    emptied(unsaid)
    val byDefault = TasksRun.during(spark)(DeltaTable.forPath(spark, unsaid).vacuum(0.0): Unit)

    val few = spark.newSession()
    few.conf.set(ListedIn, "2")
    val said = staged("listed_in_two", NoRetention)
    emptied(said)
    val inTwo = TasksRun.during(spark)(DeltaTable.forPath(few, said).vacuum(0.0): Unit)

    info(s"a VACUUM of a table of one file ran $byDefault tasks, and $inTwo listed in two")
    byDefault should be >= 10000L
    inTwo should be < 100L
    dataFiles(said) shouldBe empty
    // The table that another session vacuumed is the same table to this one.
    rows(0L, 10L).write
      .format("delta")
      .mode("overwrite")
      .option("txnAppId", Sequence)
      .option("txnVersion", 2L)
      .save(said)
    spark.read.format("delta").load(said).count() shouldBe 10L
  }

  test("a session made of another has what that one was built with, and its own from there on") {
    // Built with: what every session of these suites is given as it is made, and no default.
    val built = "spark.sql.shuffle.partitions"
    spark.conf.get(built) shouldBe "2"
    // Set afterwards, in the session alone.
    val later = "spark.databricks.delta.commitInfo.userMetadata"
    spark.conf.getOption(later) shouldBe None
    spark.conf.set(later, "said by the first")
    try {
      val made = spark.newSession()
      made.conf.get(built) shouldBe "2"
      made.conf.getOption(later) shouldBe None
      made.conf.set(ListedIn, "2")
      spark.conf.get(ListedIn) shouldBe "10000"
      made.sparkContext should be theSameInstanceAs spark.sparkContext
    } finally spark.conf.unset(later)
  }

  /** What Spark kept while `merge` ran, besides what Delta keeps of the state of a table. */
  private def keptWhile(merge: => Unit): Seq[String] = {
    val kept = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    val listener = new SparkListener {
      override def onStageCompleted(stage: SparkListenerStageCompleted): Unit =
        stage.stageInfo.rddInfos.foreach { rdd =>
          if (rdd.storageLevel.isValid) kept.add(rdd.name): Unit
        }
    }
    spark.sparkContext.addSparkListener(listener)
    try merge
    finally {
      Thread.sleep(500)
      spark.sparkContext.removeSparkListener(listener)
    }
    kept.asScala.toSeq.filterNot(_.startsWith(StateOfATable)).sorted
  }

  private def merged(target: String, source: DataFrame): Unit =
    DeltaTable
      .forPath(spark, target)
      .as("t")
      .merge(source.as("s"), "t.id = s.id")
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit

  test("a MERGE whose source is a table of Delta at a version keeps no copy of it") {
    val source = staged("merge_source", NoRetention)
    val target = tablePath("merge_target")
    rows(0L, 10L).write.format("delta").save(target)
    keptWhile {
      merged(target, spark.read.format("delta").option("versionAsOf", 0L).load(source))
    } shouldBe empty
    spark.read.format("delta").load(target).count() shouldBe 100L

    // And of a source that is no table of Delta it keeps one: what this test would see.
    val other = tablePath("merge_target_of_rows")
    rows(0L, 10L).write.format("delta").save(other)
    val kept = keptWhile(merged(other, rows(0L, 100L)))
    info(
      s"the copy that a MERGE keeps of a source that is no table of Delta: ${kept.mkString("; ")}"
    )
    kept should not be empty
  }
}

object DeltaStagingContractSpec {

  private val Sequence = "sales.orders/silver"

  /** No column of a file has its first and last value in the log of the table. */
  private val NoStatistics = "delta.dataSkippingNumIndexedCols" -> "0"

  /** A file that a commit takes away may be deleted at once. */
  private val NoRetention = "delta.deletedFileRetentionDuration" -> "interval 0 hours"

  /** In how many tasks, at the most, a session lists the files of a source. */
  private val ListedIn = "spark.sql.sources.parallelPartitionDiscovery.parallelism"

  /** How many commits a `VACUUM` makes to the log of its table. */
  private val VacuumCommits = 2L

  /** What Delta refuses a read at a version with, where the table keeps no file that long. */
  private val BeyondRetention =
    "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"

  /** What Delta calls what it keeps of the state of a table, which is no copy of its rows. */
  private val StateOfATable = "Delta Table State"
}
