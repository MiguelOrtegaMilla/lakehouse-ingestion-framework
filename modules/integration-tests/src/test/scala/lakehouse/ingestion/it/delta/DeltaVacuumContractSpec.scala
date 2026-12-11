package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.{HeldCommit, RecordingLogStore}
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, RemoveFile}
import org.apache.spark.sql.delta.{DeltaAnalysisException, DeltaLog, Snapshot}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.scalatest.{BeforeAndAfterEach, LoneElement, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 does with a `VACUUM` of a table that is appended to as the engine appends to
 * Bronze, and compacted: what it deletes, what it says in the log of the table, what a read of a
 * version or of a range of versions as change data then does, and what it does beside a write.
 * The facts that the read of Bronze by Silver after a compaction is decided on (discovery §17,
 * P11; §20). And what a read says of a file that is not on disk, by its path, with what Delta
 * and Spark have for whoever has lost one for good (P11.8 g).
 *
 * These are characterisation tests, as those of `DeltaChangeDataContractSpec` are: they test
 * Delta, and no code of the engine is in them. What a `VACUUM` with no retention does to a table
 * that says so is in `DeltaStagingContractSpec`. An upgrade that changes one of these facts fails
 * here, with the name of the assumption that it breaks (ADR-0014, upgrade procedure).
 *
 * The time of a version is that of the file of its commit, as Delta takes it: a test that needs a
 * version to be old dates the file back.
 */
final class DeltaVacuumContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach
    with LoneElement
    with OptionValues {

  import DeltaVacuumContractSpec._

  // A VACUUM lists a table in as many tasks as a session lists a source in, ten thousand by
  // default however few files it has (DeltaStagingContractSpec): here in two, as the engine has
  // the VACUUM of its staging do. It changes nothing that a VACUUM deletes or says.
  override protected def sparkConf: Map[String, String] = Map(
    "spark.delta.logStore.file.impl" -> classOf[RecordingLogStore].getName,
    "spark.sql.sources.parallelPartitionDiscovery.parallelism" -> "2"
  )

  override def beforeEach(): Unit = {
    super.beforeEach()
    RecordingLogStore.reset()
  }

  override def afterEach(): Unit =
    try RecordingLogStore.reset()
    finally super.afterEach()

  // ---------------------------------------------------------------------------------------------
  // What a VACUUM deletes, and what it says
  // ---------------------------------------------------------------------------------------------

  test("a VACUUM by the retention of a table keeps what an OPTIMIZE took away today, and more") {
    val path = compacted("default")
    // A file that no commit names, as a write that has not committed yet leaves it.
    val inFlight = directoryOf(path).resolve("part-00000-in-flight.snappy.parquet")
    Files.copy(directoryOf(path).resolve(liveFiles(path).head), inFlight): Unit
    val before = filesOnDisk(path)

    vacuum(spark, path)

    filesOnDisk(path) shouldBe before
    Files.exists(inFlight) shouldBe true
    changedIn(changes(spark, path, 1L, 2L)) shouldBe Seq(2 -> 1L, 3 -> 2L)
    // Delta says it in the log all the same, as it does by default.
    vacuums(path).flatMap(_.operation) shouldBe Seq("VACUUM START", "VACUUM END")
    vacuums(path).head.metric("numFilesToDelete") shouldBe Some(0L)
  }

  test("a VACUUM deletes what an OPTIMIZE took away once the table keeps it no longer") {
    val path = compacted("past", KeepsFilesFor -> "interval 0 hours")
    val optimize = commits(path)(3)
    val takenAway = optimize.removed
    takenAway.map(_.path).sorted shouldBe (addedIn(path, 0L) ++ addedIn(path, 1L) ++
      addedIn(path, 2L)).sorted
    // Each says when it was taken away, the moment that the OPTIMIZE started, before its commit:
    // what a VACUUM measures the retention of the table from.
    val when = takenAway.flatMap(_.deletionTimestamp).distinct
    when should have size 1
    when.head should be <= optimize.timestamp

    vacuum(spark, path)

    takenAway.map(file => Files.exists(directoryOf(path).resolve(file.path))).distinct shouldBe
      Seq(false)
    liveFiles(path).map(file => Files.exists(directoryOf(path).resolve(file))).distinct shouldBe
      Seq(true)
    // Two commits of nothing but what they say: before it deletes, and after.
    val (start, end) = (vacuums(path).head, vacuums(path)(1))
    (start.operation, end.operation) shouldBe ((Some("VACUUM START"), Some("VACUUM END")))
    (start.actions ++ end.actions).map(_.getClass.getSimpleName).distinct shouldBe
      Seq("CommitInfo")
    start.parameter("defaultRetentionMillis") shouldBe Some("0")
    start.parameter("retentionCheckEnabled") shouldBe Some("true")
    start.metric("numFilesToDelete") shouldBe Some(3L)
    end.parameter("status") shouldBe Some("\"COMPLETED\"")
    end.metric("numDeletedFiles") shouldBe Some(3L)
    spark.read.format("delta").load(path).count() shouldBe 4L
  }

  test("the log still makes a version whose files a VACUUM deleted, and names them") {
    val path = compacted("made", KeepsFilesFor -> "interval 0 hours")
    vacuum(spark, path)

    val atTwo = DeltaLog.forTable(spark, path).getSnapshotAt(2L)
    atTwo.version shouldBe 2L
    val named = atTwo.allFiles.collect().map(_.path).toSeq
    named.sorted shouldBe (addedIn(path, 0L) ++ addedIn(path, 1L) ++ addedIn(path, 2L)).sorted
    named.map(file => Files.exists(directoryOf(path).resolve(file))).distinct shouldBe Seq(false)
    DeltaLog.forTable(spark, path).history.checkVersionExists(2L, None)
  }

  // ---------------------------------------------------------------------------------------------
  // A read of a version, or of a range of versions, after a VACUUM
  // ---------------------------------------------------------------------------------------------

  test("a version older than a table keeps the files of a version for is refused before a read") {
    val path = compacted("refused")
    // Eight days for every commit but the last: the table keeps them for seven, by default.
    agedUpTo(path, days = 8, version = 3L)

    Seq(
      "a range from it" -> (() => changes(spark, path, 1L, 4L)),
      "the table at it" -> (() => at(spark, path, 2L))
    ).foreach { case (read, made) =>
      withClue(s"$read: ") {
        // Refused as the read is made, before any job, with every file of it on disk.
        conditionOf(intercept[DeltaAnalysisException](made())) shouldBe Some(BeyondRetention)
      }
    }
    // The last version is read however old, and so is a range from it.
    changedIn(changes(spark, path, 4L, 4L)) shouldBe Seq(4 -> 4L)
    // With the setting of a session off, the same range is read.
    changedIn(changes(holdingNoRetention(), path, 1L, 4L)) shouldBe Seq(2 -> 1L, 3 -> 2L, 4 -> 4L)
  }

  test("a range whose files a VACUUM deleted is refused before it is read, by the retention") {
    val path = compacted("vacuumed", KeepsFilesFor -> "interval 0 hours")
    vacuum(spark, path)

    // A VACUUM deletes the files of a version once they are older than what the table keeps:
    // a range that reads them is older than that too, and is refused as the read is made.
    conditionOf(intercept[DeltaAnalysisException](changes(spark, path, 1L, 2L))) shouldBe
      Some(BeyondRetention)
  }

  test("a VACUUM with less than a table keeps, where a session lets it, leaves a range unread") {
    val path = compacted("shorter")
    // A session that turns the check of a VACUUM off deletes, with no retention, what the
    // OPTIMIZE took away today: a range of versions that the table keeps is no longer read.
    val careless = spark.newSession()
    careless.conf.set(RetentionChecked, "false")
    DeltaTable.forPath(careless, path).vacuum(0.0): Unit
    addedIn(path, 1L).map(file => Files.exists(directoryOf(path).resolve(file))) shouldBe
      Seq(false)

    // Not refused as the read is made: its job fails, at the file that it does not find.
    val read = changes(spark, path, 1L, 2L)
    val failure = intercept[Exception](read.collect())
    chainOf(failure) shouldBe MissingFile
  }

  // ---------------------------------------------------------------------------------------------
  // A file that is not on disk: what a read says, and what an operator has (P11.8 g)
  // ---------------------------------------------------------------------------------------------

  test("a read whose files are not on disk fails at a file that it names by its whole path") {
    val path = compacted("named")
    // What the compaction took away, with no change of the rows, are the files that the appends
    // added, by the same names: a range reads them, and so does the table at a version of it.
    val ofTheAppends = (0L to 2L).flatMap(addedIn(path, _))
    commits(path)(3).removed.map(file => file.path -> file.dataChange).sorted shouldBe
      ofTheAppends.map(_ -> false).sorted
    val careless = spark.newSession()
    careless.conf.set(RetentionChecked, "false")
    DeltaTable.forPath(careless, path).vacuum(0.0): Unit

    val reads = Seq[(String, () => Any)](
      "the range as change data" -> (() => changes(spark, path, 1L, 2L).collect()),
      "the table at a version of the range" -> (() => at(spark, path, 2L).collect()),
      // As a write reads it, which runs the read as it writes.
      "the range, written to another table" -> (() =>
        changes(spark, path, 1L, 2L)
          .select("id", "v")
          .write
          .format("delta")
          .save(tablePath("named-elsewhere"))
      )
    )
    reads.foreach { case (what, read) =>
      withClue(s"$what: ") {
        val failure = intercept[Exception](read())
        chainOf(failure) should contain(MissingFile.head)
        // The file, by where it is: the directory of the table and the path that its log says.
        val named = Paths.get(URI.create(missingIn(failure).value))
        ofTheAppends.map(directoryOf(path).resolve) should contain(named)
        Files.exists(named) shouldBe false
      }
    }
    // The table as it is has none of them, and reads.
    spark.read.format("delta").load(path).collect() should have length 4
  }

  /** A table of three appends, a file each, with the file of the second deleted by hand. */
  private def broken(name: String): (String, String) = {
    val path = tablePath(name)
    idsOf(spark, 1).write.format("delta").option(ChangeData, "true").save(path) // 0
    append(spark, path, 2) // 1
    append(spark, path, 3) // 2
    val lost = addedIn(path, 1L).loneElement
    Files.delete(directoryOf(path).resolve(lost))
    DeltaLog.clearCache()
    liveFiles(path) should contain(lost)
    (path, lost)
  }

  private def idsIn(read: DataFrame): Seq[Int] = read.collect().toSeq.map(_.getInt(0)).sorted

  test("a file of a table as it is that is not on disk fails a read of its rows, and no other") {
    val (path, lost) = broken("broken")

    val failure = intercept[Exception](spark.read.format("delta").load(path).collect())
    chainOf(failure) shouldBe MissingFile
    Paths.get(URI.create(missingIn(failure).value)) shouldBe directoryOf(path).resolve(lost)
    chainOf(intercept[Exception](changes(spark, path, 1L, 1L).collect())) shouldBe MissingFile

    // A read that asks for no row of the file does not fail: a count, which the log answers, and
    // a filter that the statistics of the file leave it out of. A table may have lost a file
    // for long before a read says so.
    spark.read.format("delta").load(path).count() shouldBe 3L
    idsIn(spark.read.format("delta").load(path).where("id = 3")) shouldBe Seq(3)
  }

  test("Delta has no statement that takes a file that is not on disk out of a table") {
    val (path, lost) = broken("no-repair")

    // FSCK REPAIR TABLE, which other distributions of Delta have, is no statement of this one;
    // and the repair of a table of Spark is of the partitions of a catalog, and not of this.
    Seq("", " DRY RUN").foreach { how =>
      conditionOf(
        intercept[ParseException](spark.sql(s"FSCK REPAIR TABLE delta.`$path`$how"))
      ) shouldBe Some("PARSE_SYNTAX_ERROR")
    }
    Seq("MSCK REPAIR TABLE", "REPAIR TABLE").foreach { statement =>
      conditionOf(
        intercept[AnalysisException](spark.sql(s"$statement delta.`$path`"))
      ) shouldBe Some("NOT_SUPPORTED_COMMAND_FOR_V2_TABLE")
    }
    liveFiles(path) should contain(lost)
  }

  test(
    "a session that ignores the files that are missing reads a table without one, and its " +
      "OPTIMIZE takes the file out of the table where it puts it together with others"
  ) {
    val (path, lost) = broken("ignored")
    val lenient = spark.newSession()
    lenient.conf.set(IgnoresMissingFiles, "true")

    // Its reads skip the file: the rows of the others, and their change data.
    idsIn(lenient.read.format("delta").load(path)) shouldBe Seq(1, 3)
    changedIn(changes(lenient, path, 1L, 2L)) shouldBe Seq(3 -> 2L)
    // A DELETE of the rows that the file had finds none of them, and leaves it in the table.
    DeltaTable.forPath(lenient, path).delete("id = 2")
    liveFiles(path) should contain(lost)

    // An OPTIMIZE writes again the rows that it reads of the files that it puts together, and
    // takes every one of those files away, the one that it did not find among them: with no
    // change of the rows, as it says, though the rows of that file are in the table no more.
    val before = commits(path).size
    DeltaTable.forPath(lenient, path).optimize().executeCompaction(): Unit
    val optimize = commits(path).last
    commits(path) should have size (before + 1L)
    optimize.operation shouldBe Some("OPTIMIZE")
    optimize.removed.map(file => file.path -> file.dataChange) should contain(lost -> false)
    liveFiles(path) should (have size 1 and not contain lost)
    // And a session that ignores nothing reads the table from then on.
    idsIn(spark.newSession().read.format("delta").load(path)) shouldBe Seq(1, 3)
  }

  test(
    "a file that an OPTIMIZE has nothing to put together with stays in the table, until the " +
      "table is written over with what is read of it"
  ) {
    val path = tablePath("lone")
    idsOf(spark, 1).write.format("delta").save(path) // 0
    val lost = addedIn(path, 0L).loneElement
    Files.delete(directoryOf(path).resolve(lost))
    DeltaLog.clearCache()
    val lenient = spark.newSession()
    lenient.conf.set(IgnoresMissingFiles, "true")

    // One file: nothing to put together, no commit, and the file is of the table still.
    DeltaTable.forPath(lenient, path).optimize().executeCompaction(): Unit
    commits(path) should have size 1
    liveFiles(path) shouldBe Seq(lost)

    // The table written over with the rows that such a session reads of it has the file no more.
    lenient.read.format("delta").load(path).write.format("delta").mode("overwrite").save(path)
    liveFiles(path) should not contain lost
    idsIn(spark.newSession().read.format("delta").load(path)) shouldBe empty
  }

  // ---------------------------------------------------------------------------------------------
  // A VACUUM beside a write
  // ---------------------------------------------------------------------------------------------

  test("the commits of a VACUUM fail no write, and no write fails them") {
    val writes: Seq[(String, String => Unit)] = Seq(
      "an append" -> { path => append(spark.newSession(), path, 9) },
      "an OPTIMIZE" -> { path => append(spark, path, 5); compact(spark.newSession(), path) }
    )
    // By the retention of the table, as a VACUUM beside writes is to be run.
    writes.foreach { case (kind, write) =>
      withClue(s"a VACUUM, under $kind: ") {
        val path = compacted("vacuum-under")
        HeldCommit
          .under(snapshot(path).version + 1)(vacuum(spark.newSession(), path))(
            write(path)
          )
          .isSuccess shouldBe true
        vacuums(path).flatMap(_.operation) shouldBe Seq("VACUUM START", "VACUUM END")
        spark.read.format("delta").load(path).count() should be >= 5L
      }
      withClue(s"$kind, under a VACUUM: ") {
        val path = compacted("vacuum-over")
        HeldCommit
          .under(snapshot(path).version + 1)(write(path))(
            vacuum(spark.newSession(), path)
          )
          .isSuccess shouldBe true
        vacuums(path).flatMap(_.operation) shouldBe Seq("VACUUM START", "VACUUM END")
        spark.read.format("delta").load(path).count() should be >= 5L
      }
    }
  }

  test("a VACUUM with no retention deletes the files of a write that has not committed yet") {
    val path = compacted("in-flight", KeepsFilesFor -> "interval 0 hours")
    // The append has written its file, and is held at its commit while the VACUUM runs.
    val outcome = HeldCommit.under(snapshot(path).version + 1)(append(spark.newSession(), path, 9))(
      vacuum(spark.newSession(), path)
    )
    // It commits all the same, a file that is no longer there.
    outcome.isSuccess shouldBe true
    val added = commits(path).last.actions.collect { case add: AddFile => add.path }
    added.map(file => Files.exists(directoryOf(path).resolve(file))) shouldBe Seq(false)
    chainOf(intercept[Exception](spark.read.format("delta").load(path).collect())) shouldBe
      MissingFile
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private var count = 0

  /**
   * A table with change data of the rows 1 to 3, one file for each append, compacted at version
   * 3, and the row 4 appended at version 4, with the properties given.
   */
  private def compacted(name: String, properties: (String, String)*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    (properties :+ (ChangeData -> "true"))
      .foldLeft(idsOf(spark, 1).write.format("delta")) { case (writer, (key, value)) =>
        writer.option(key, value)
      }
      .save(path) // 0
    append(spark, path, 2) // 1
    append(spark, path, 3) // 2
    compact(spark, path) // 3
    append(spark, path, 4) // 4
    path
  }

  private def idsOf(session: SparkSession, ids: Int*): DataFrame = {
    import session.implicits._
    ids.map(id => id -> s"value-$id").toDF("id", "v").coalesce(1)
  }

  private def append(session: SparkSession, path: String, ids: Int*): Unit =
    idsOf(session, ids: _*).write.format("delta").mode("append").save(path)

  private def compact(session: SparkSession, path: String): Unit =
    DeltaTable.forPath(session, path).optimize().executeCompaction(): Unit

  /** A `VACUUM` by the retention that the table says. */
  private def vacuum(session: SparkSession, path: String): Unit =
    DeltaTable.forPath(session, path).vacuum(): Unit

  /** A session in which Delta reads any version that its log makes, whatever its age. */
  private def holdingNoRetention(): SparkSession = {
    val session = spark.newSession()
    session.conf.set(RetentionHeld, "false")
    session
  }

  private def changes(session: SparkSession, path: String, from: Long, to: Long): DataFrame =
    session.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", from)
      .option("endingVersion", to)
      .load(path)

  private def at(session: SparkSession, path: String, version: Long): DataFrame =
    session.read.format("delta").option("versionAsOf", version).load(path)

  /** The `id` of each row of a read of change data with the version that it says, in order. */
  private def changedIn(read: DataFrame): Seq[(Int, Long)] =
    read
      .select("id", "_commit_version")
      .collect()
      .toSeq
      .map(row => row.getInt(0) -> row.getLong(1))
      .sorted

  private def directoryOf(path: String): Path = Paths.get(URI.create(path))

  /** The files of rows under the directory of a table, whatever its log says of them. */
  private def filesOnDisk(path: String): Seq[String] =
    Using.resource(Files.list(directoryOf(path))) {
      _.iterator.asScala.map(_.getFileName.toString).filter(_.endsWith(".parquet")).toSeq.sorted
    }

  private def snapshot(path: String): Snapshot = DeltaLog.forTable(spark, path).update()

  private def liveFiles(path: String): Seq[String] =
    snapshot(path).allFiles.collect().map(_.path).toSeq.sorted

  private def commits(path: String): Seq[Commit] =
    DeltaLog.forTable(spark, path).getChanges(0L).toSeq.map { case (version, actions) =>
      Commit(version, actions)
    }

  private def addedIn(path: String, version: Long): Seq[String] =
    commits(path)(version.toInt).actions.collect { case add: AddFile => add.path }

  private def vacuums(path: String): Seq[Commit] =
    commits(path).filter(_.operation.exists(_.startsWith("VACUUM")))

  /** Days pass for the commits of a table up to a version: Delta takes their time from the files. */
  private def agedUpTo(path: String, days: Long, version: Long): Unit = {
    val log = directoryOf(path).resolve("_delta_log")
    val old = FileTime.from(Instant.now().minus(days, ChronoUnit.DAYS))
    (0L to version).foreach(v => Files.setLastModifiedTime(log.resolve(f"$v%020d.json"), old))
    DeltaLog.clearCache()
  }
}

object DeltaVacuumContractSpec {

  private val ChangeData = "delta.enableChangeDataFeed"

  /** How long a table keeps the files of a version that it no longer has, as it says it. */
  private val KeepsFilesFor = "delta.deletedFileRetentionDuration"

  /** The setting of a session under which Delta reads no version older than that. */
  private val RetentionHeld =
    "spark.databricks.delta.vacuum.enforceTimeTravelWithinDeletedFileRetentionDuration"

  /** And the one under which a VACUUM refuses a retention shorter than the table says. */
  private val RetentionChecked = "spark.databricks.delta.retentionDurationCheck.enabled"

  /** What Delta refuses a read of a version with, where the table keeps its files no longer. */
  private val BeyondRetention =
    "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"

  /** What a read of change data whose files are not on disk fails with, from the outside in. */
  private val MissingFile =
    Seq("SparkException[FAILED_READ_FILE.FILE_NOT_EXIST]", "FileNotFoundException[-]")

  /** The setting of a session of Spark under which a read skips a file that is not there. */
  private val IgnoresMissingFiles = "spark.sql.files.ignoreMissingFiles"

  /** The file that a read did not find, as its failure names it: the whole path, as a URI. */
  private def missingIn(error: Throwable): Option[String] =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(8)
      .collectFirst {
        case spark: SparkThrowable if spark.getCondition == "FAILED_READ_FILE.FILE_NOT_EXIST" =>
          spark.getMessageParameters.get("path")
      }

  private def conditionOf(error: Throwable): Option[String] = error match {
    case spark: SparkThrowable => Option(spark.getCondition)
    case _ => None
  }

  /** The type and the condition of each cause of a failure, from the outside in. */
  private def chainOf(error: Throwable): Seq[String] =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(8)
      .map(e => s"${e.getClass.getSimpleName}[${conditionOf(e).getOrElse("-")}]")
      .toSeq

  final private case class Commit(version: Long, actions: Seq[Action]) {
    private def info: Option[CommitInfo] = actions.collectFirst { case c: CommitInfo => c }
    def operation: Option[String] = info.map(_.operation)
    def timestamp: Long = info.map(_.timestamp.getTime).getOrElse(-1L)
    def removed: Seq[RemoveFile] = actions.collect { case r: RemoveFile => r }
    def parameter(name: String): Option[String] = info.flatMap(_.operationParameters.get(name))
    def metric(name: String): Option[Long] =
      info.flatMap(_.operationMetrics).flatMap(_.get(name)).flatMap(_.toLongOption)
  }
}
