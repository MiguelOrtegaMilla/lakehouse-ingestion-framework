package lakehouse.ingestion.it.delta

import java.io.{ByteArrayOutputStream, IOException}
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.{FileTime, PosixFilePermissions}
import java.nio.file.{Files, Path, Paths}
import java.time.{Duration, Instant}
import java.time.temporal.ChronoUnit

import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.Profile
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
 * And what a `VACUUM` is as a command runs it over a table that it keeps (discovery §17, P12.3):
 * which of its two kinds it is, by what retention it goes whatever it is given, what its two
 * commits and its process say of what it deleted, what a `DRY RUN` gives and leaves, what it does
 * to a write that takes longer than its table keeps a file for, what one that died leaves in the
 * log, and what one that is denied a delete says. What its commits say of the session that it is run in is in
 * `DeltaUserMetadataContractSpec`.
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
  // A VACUUM as a command runs it: which, by what retention, what it says and what it leaves
  // (discovery §17, P12.3)
  // ---------------------------------------------------------------------------------------------

  test("a VACUUM takes what no commit names too, unless a statement or a session says LITE") {

    /** A table with what a compaction took away, and a file that no commit names. */
    def littered(name: String): (String, Seq[Path], Path) = {
      val path = compacted(name, KeepsFilesFor -> "interval 0 hours")
      val takenAway = commits(path)(3).removed.map(file => directoryOf(path).resolve(file.path))
      (path, takenAway, strayIn(path, "stray", Duration.ofHours(1)))
    }
    def left(files: Seq[Path]): Seq[Boolean] = files.map(Files.exists(_)).distinct

    // Whole, as a session that says nothing has it: it lists the directory of the table.
    val (whole, removed, stray) = littered("whole")
    spark.conf.get(Lite) shouldBe "false"
    vacuum(spark, whole)
    left(removed :+ stray) shouldBe Seq(false)

    // LITE reads what to delete in the log: what a write that died left is not there.
    val (lite, known, unknown) = littered("lite")
    spark.sql(s"VACUUM delta.`$lite` LITE").collect(): Unit
    left(known) shouldBe Seq(false)
    Files.exists(unknown) shouldBe true

    // A session may say LITE for every VACUUM of it that says nothing, the one of the API too;
    // and a statement that says FULL is whole all the same.
    val (said, logged, unlogged) = littered("said")
    val session = spark.newSession()
    session.conf.set(Lite, "true")
    vacuum(session, said)
    left(logged) shouldBe Seq(false)
    Files.exists(unlogged) shouldBe true
    session.sql(s"VACUUM delta.`$said` FULL").collect(): Unit
    Files.exists(unlogged) shouldBe false
    // Neither commit says which of the two a VACUUM was.
    vacuums(said).flatMap(_.parameters.keys).distinct.sorted shouldBe
      Seq("defaultRetentionMillis", "retentionCheckEnabled", "status")
  }

  test("a VACUUM that cannot place a file of its table fails, unless a session has it go on") {
    // What a VACUUM keeps is what the log names, each by its path from the table. A file that
    // the log names by a whole path that cannot be made one from the table, as that of another
    // file system, fails the VACUUM (`DeltaFileOperations.tryRelativizePath`), and with this
    // setting on it is kept by that path, which is none of what the VACUUM lists under the
    // table. Delta says of it "we do not recommend enabling this configuration in production".
    // It is a setting of this Delta, and off: a session fails for a key that is none. The
    // engine sets it so (`Profile.EngineSpark.VacuumPathsPlaced`).
    spark.newSession().conf.get(PathsNotPlacedIgnored) shouldBe "false"
    PathsNotPlacedIgnored shouldBe Profile.EngineSpark.VacuumPathsPlaced
  }

  test("the two commits of a VACUUM say how many files it deleted, and of how many bytes") {
    val path = partitioned("counted", KeepsFilesFor -> "interval 0 hours")
    strayIn(path, "stray", Duration.ofHours(1)): Unit
    val doomed = dataFiles(path).diff(liveFiles(path))
    doomed should have size 5
    val bytes = doomed.map(file => Files.size(directoryOf(path).resolve(file))).sum

    val (told, printed) = printedBy(spark.sql(s"VACUUM delta.`$path`").collect().toSeq)

    dataFiles(path) shouldBe liveFiles(path)
    val (start, end) = (vacuums(path).head, vacuums(path)(1))
    start.parameters shouldBe
      Map("retentionCheckEnabled" -> "true", "defaultRetentionMillis" -> "0")
    start.metrics shouldBe
      Map("numFilesToDelete" -> "5", "sizeOfDataToDelete" -> bytes.toString)
    end.parameters shouldBe Map("status" -> "\"COMPLETED\"")
    // The directories are those that it went through, the one of the table and one for each
    // partition, whether it deleted in them or not.
    end.metrics shouldBe Map("numDeletedFiles" -> "5", "numVacuumedDirectories" -> "3")
    start.timestamp should be <= end.timestamp
    // The statement gives the table, and Delta prints what it did to the standard output of
    // its process, with no path of a file.
    told.map(_.getString(0)).map(given => Paths.get(URI.create(given))) shouldBe
      Seq(directoryOf(path))
    printed shouldBe Seq("Deleted 5 files and directories in a total of 3 directories.")

    // With nothing to delete it makes its two commits all the same, and says so in them. The
    // API gives nothing.
    val (given, again) = printedBy(DeltaTable.forPath(spark, path).vacuum().collect().toSeq)
    given shouldBe empty
    again shouldBe Seq("Deleted 0 files and directories in a total of 3 directories.")
    vacuums(path).flatMap(_.operation) shouldBe
      Seq("VACUUM START", "VACUUM END", "VACUUM START", "VACUUM END")
    vacuums(path)(2).metrics shouldBe Map("numFilesToDelete" -> "0", "sizeOfDataToDelete" -> "0")
    vacuums(path)(3).metrics shouldBe
      Map("numDeletedFiles" -> "0", "numVacuumedDirectories" -> "3")
  }

  test("a table that keeps its files for an hour is vacuumed by the hour, with the check on") {
    val path = compacted("hour", KeepsFilesFor -> "interval 1 hours")
    spark.conf.get(RetentionChecked) shouldBe "true"
    val takenAway = commits(path)(3).removed.map(file => directoryOf(path).resolve(file.path))
    // The age of a file that no commit names is what the storage says of it.
    val old = strayIn(path, "old", Duration.ofHours(2))
    val young = strayIn(path, "young", Duration.ofMinutes(30))

    vacuum(spark, path)

    Files.exists(old) shouldBe false
    Files.exists(young) shouldBe true
    takenAway.map(Files.exists(_)).distinct shouldBe Seq(true)
    val start = vacuums(path).head
    start.parameters shouldBe
      Map("retentionCheckEnabled" -> "true", "defaultRetentionMillis" -> "3600000")
    start.metric("numFilesToDelete") shouldBe Some(1L)
    // And a table that says nothing, by the week.
    val week = compacted("week")
    vacuum(spark, week)
    vacuums(week).head.parameter("defaultRetentionMillis") shouldBe Some("604800000")
  }

  test(
    "a VACUUM that is given a retention goes by that of its table all the same, shorter or " +
      "longer, unless it is given none at all, which a table that keeps its files refuses"
  ) {
    val path = compacted("given", KeepsFilesFor -> "interval 2 hours")
    spark.conf.get(GivenRetentionIgnored) shouldBe "true"
    val young = strayIn(path, "young", Duration.ofMinutes(90))
    val old = strayIn(path, "old", Duration.ofMinutes(150))

    // An hour is not refused, and is not what the VACUUM goes by.
    DeltaTable.forPath(spark, path).vacuum(1.0): Unit
    Files.exists(young) shouldBe true
    Files.exists(old) shouldBe false
    // Nor are three hours: what is older than the two of the table is deleted.
    val older = strayIn(path, "older", Duration.ofMinutes(150))
    DeltaTable.forPath(spark, path).vacuum(3.0): Unit
    Files.exists(older) shouldBe false
    // Neither says what it was given.
    vacuums(path).filter(_.operation.contains("VACUUM START")).map(_.parameters).distinct shouldBe
      Seq(Map("retentionCheckEnabled" -> "true", "defaultRetentionMillis" -> "7200000"))

    // No retention at all is heard, and is refused before a commit, as less than the table says.
    val before = snapshot(path).version
    val refused = intercept[IllegalArgumentException](DeltaTable.forPath(spark, path).vacuum(0.0))
    refused.getMessage should include("retention")
    snapshot(path).version shouldBe before
    Files.exists(young) shouldBe true

    // A session may have a VACUUM go by what it is given: less than the table says is then
    // refused, and as much is taken, and said.
    val heeding = spark.newSession()
    heeding.conf.set(GivenRetentionIgnored, "false")
    intercept[IllegalArgumentException](DeltaTable.forPath(heeding, path).vacuum(1.0))
    snapshot(path).version shouldBe before
    DeltaTable.forPath(heeding, path).vacuum(2.0): Unit
    commits(path)(before.toInt + 1).parameters shouldBe Map(
      "retentionCheckEnabled" -> "true",
      "specifiedRetentionMillis" -> "7200000",
      "defaultRetentionMillis" -> "7200000"
    )
    Files.exists(young) shouldBe true
  }

  test(
    "a DRY RUN gives each file that a VACUUM would delete by its whole path, and neither " +
      "writes nor deletes"
  ) {
    val path = partitioned("dry", KeepsFilesFor -> "interval 0 hours")
    strayIn(path, "stray", Duration.ofHours(1)): Unit
    val before = dataFiles(path)
    val doomed = before.diff(liveFiles(path))
    val version = snapshot(path).version
    RecordingLogStore.clearJournal()

    val (told, printed) = printedBy(spark.sql(s"VACUUM delta.`$path` DRY RUN"))

    told.schema.fieldNames shouldBe Array("path")
    // One row for each file, by where it is: the value of its partition is in its path.
    val paths = told.collect().toSeq.map(_.getString(0))
    paths.map(given => Paths.get(URI.create(given))).sorted shouldBe
      doomed.map(directoryOf(path).resolve).sorted
    paths.count(_.contains("/part=0/")) shouldBe 3
    printed shouldBe empty
    // Nothing was asked of the store of the log but to read it.
    RecordingLogStore.events.collect { case write: RecordingLogStore.Write => write } shouldBe
      empty
    snapshot(path).version shouldBe version
    lastVacuumInfo(path) shouldBe None
    dataFiles(path) shouldBe before

    // It is refused what a VACUUM is.
    val week = compacted("dry-week")
    intercept[IllegalArgumentException](
      spark.sql(s"VACUUM delta.`$week` RETAIN 0 HOURS DRY RUN").collect()
    )
  }

  test("a DRY RUN gives every file that a VACUUM would delete, however many") {
    val path = compacted("many", KeepsFilesFor -> "interval 0 hours")
    val strays = (1 to 1100).map { n =>
      val stray = directoryOf(path).resolve(f"part-$n%05d-stray.snappy.parquet")
      Files.createFile(stray)
      datedBack(stray, Duration.ofHours(1))
      stray
    }

    val told = spark.sql(s"VACUUM delta.`$path` DRY RUN").collect().toSeq

    told should have size (strays.size + 3L)
    filesOnDisk(path) should have size (strays.size + 3L + liveFiles(path).size)
  }

  test(
    "a VACUUM deletes the file of a write that has not committed yet once it is older than " +
      "its table keeps, and not before"
  ) {
    val path = compacted("long-write", KeepsFilesFor -> "interval 1 hours")

    /** An append held at its commit, with the file that it has written and no commit names. */
    def heldWhile(id: Int)(meanwhile: Path => Unit): Try[Unit] =
      HeldCommit.under(snapshot(path).version + 1)(append(spark.newSession(), path, id)) {
        val named = commits(path).flatMap(_.actions).collect {
          case add: AddFile => add.path
          case remove: RemoveFile => remove.path
        }
        meanwhile(directoryOf(path).resolve(filesOnDisk(path).diff(named).loneElement))
      }

    // A write that takes less than the table keeps its files for has its file after a VACUUM.
    heldWhile(9) { written =>
      vacuum(spark.newSession(), path)
      Files.exists(written) shouldBe true: Unit
    }.isSuccess shouldBe true
    idsIn(spark.read.format("delta").load(path)) shouldBe Seq(1, 2, 3, 4, 9)

    // One that takes longer has it no more, and commits it all the same.
    heldWhile(10) { written =>
      datedBack(written, Duration.ofHours(2))
      vacuum(spark.newSession(), path)
      Files.exists(written) shouldBe false: Unit
    }.isSuccess shouldBe true
    chainOf(intercept[Exception](spark.read.format("delta").load(path).collect())) shouldBe
      MissingFile
  }

  test(
    "a VACUUM that dies once it has deleted leaves the commit of its start alone, with what " +
      "it was to delete, and the next VACUUM makes its own two"
  ) {
    val path = compacted("died", KeepsFilesFor -> "interval 0 hours")
    val takenAway = commits(path)(3).removed.map(file => directoryOf(path).resolve(file.path))
    val bytes = takenAway.map(Files.size(_)).sum
    val start = snapshot(path).version + 1
    RecordingLogStore.onCommitWrite { version =>
      if (version == start + 1) RecordingLogStore.Fail(() => new IOException("no end"))
      else RecordingLogStore.Delegate
    }

    val died = intercept[Exception](vacuum(spark, path))
    RecordingLogStore.reset()

    chainOf(died).last shouldBe "IOException[-]"
    takenAway.map(Files.exists(_)).distinct shouldBe Seq(false)
    snapshot(path).version shouldBe start
    vacuums(path).flatMap(_.operation) shouldBe Seq("VACUUM START")
    vacuums(path).head.metrics shouldBe
      Map("numFilesToDelete" -> "3", "sizeOfDataToDelete" -> bytes.toString)

    // The table is read and written, and the next VACUUM has nothing of the first to end.
    append(spark, path, 5)
    vacuum(spark, path)
    commits(path).drop(start.toInt).flatMap(_.operation) shouldBe
      Seq("VACUUM START", "WRITE", "VACUUM START", "VACUUM END")
    vacuums(path)(1).metric("numFilesToDelete") shouldBe Some(0L)
    idsIn(spark.read.format("delta").load(path)) shouldBe Seq(1, 2, 3, 4, 5)
  }

  test(
    "a VACUUM that cannot delete a file ends as one that did, and says it nowhere but in a " +
      "count of the deleted that is below what it was to delete"
  ) {
    val path = partitioned("denied", KeepsFilesFor -> "interval 0 hours")
    val doomed = dataFiles(path).diff(liveFiles(path))
    doomed should have size 4
    // A directory that whoever runs the VACUUM lists and reads, and deletes nothing in.
    val closed = directoryOf(path).resolve("part=1")
    val asItWas = Files.getPosixFilePermissions(closed)
    Files.setPosixFilePermissions(closed, PosixFilePermissions.fromString("r-xr-xr-x")): Unit
    try {
      // Whoever may write anywhere, as root may, is denied nothing.
      assume(!Files.isWritable(closed), "the user of the tests is denied no delete")

      val (_, printed) = printedBy(vacuum(spark, path))

      doomed.filter(file => Files.exists(directoryOf(path).resolve(file))) shouldBe
        doomed.filter(_.startsWith("part=1/"))
      val (start, end) = (vacuums(path).head, vacuums(path)(1))
      start.metric("numFilesToDelete") shouldBe Some(4L)
      end.parameters shouldBe Map("status" -> "\"COMPLETED\"")
      end.metric("numDeletedFiles") shouldBe Some(2L)
      printed shouldBe Seq("Deleted 2 files and directories in a total of 3 directories.")
    } finally Files.setPosixFilePermissions(closed, asItWas): Unit

    // Once it may, the next VACUUM deletes what that one left.
    vacuum(spark, path)
    dataFiles(path) shouldBe liveFiles(path)
    vacuums(path)(3).metric("numDeletedFiles") shouldBe Some(2L)
  }

  test(
    "a VACUUM counts a directory that holds nothing but files that the table keeps still, as " +
      "that of the change data of a DELETE, among what it is to delete, and does not delete it"
  ) {
    val path = compacted("change-data", KeepsFilesFor -> "interval 1 hours")
    spark.sql(s"DELETE FROM delta.`$path` WHERE id = 2").collect()
    // The rows that the DELETE took away, in a file of their own under a directory of its
    // own. The commit names it, and no version of the table has it: all that keeps it from a
    // VACUUM is how old it is, as the file of a write that died.
    val directory = directoryOf(path).resolve("_change_data")
    def changeData: Seq[Path] = Using.resource(Files.list(directory)) {
      _.iterator.asScala.filter(_.getFileName.toString.endsWith(".parquet")).toSeq
    }
    val written = changeData.loneElement
    def wouldDelete: Seq[Path] =
      spark
        .sql(s"VACUUM delta.`$path` DRY RUN")
        .collect()
        .toSeq
        .map(row => Paths.get(URI.create(row.getString(0))))
    def last: (Commit, Commit) = (vacuums(path).takeRight(2).head, vacuums(path).last)

    // Within the hour, the directory is all that a VACUUM would delete: it is of no file that
    // the table has, and of none that is old enough to delete. The VACUUM counts it, with no
    // bytes, and cannot delete a directory that has a file: it completes, with one deleted
    // fewer than it was to delete, as one that the storage denied a delete.
    wouldDelete shouldBe Seq(directory)
    val (_, printed) = printedBy(vacuum(spark, path))
    last._1.metrics shouldBe Map("numFilesToDelete" -> "1", "sizeOfDataToDelete" -> "0")
    last._2.parameters shouldBe Map("status" -> "\"COMPLETED\"")
    last._2.metric("numDeletedFiles") shouldBe Some(0L)
    printed shouldBe Seq("Deleted 0 files and directories in a total of 2 directories.")
    changeData shouldBe Seq(written)
    // And every VACUUM after it, for as long as the file is that young.
    wouldDelete shouldBe Seq(directory)

    // Once the file is old enough, a VACUUM deletes it, and not its directory, which it does
    // not count while it has a file to delete in it.
    val bytes = Files.size(written)
    datedBack(written, Duration.ofHours(2))
    wouldDelete shouldBe Seq(written)
    vacuum(spark, path)
    last._1.metrics shouldBe Map("numFilesToDelete" -> "1", "sizeOfDataToDelete" -> bytes.toString)
    last._2.metric("numDeletedFiles") shouldBe Some(1L)
    changeData shouldBe empty
    Files.isDirectory(directory) shouldBe true

    // The directory goes with the VACUUM after that one, which finds it with nothing in it.
    wouldDelete shouldBe Seq(directory)
    vacuum(spark, path)
    last._1.metrics shouldBe Map("numFilesToDelete" -> "1", "sizeOfDataToDelete" -> "0")
    last._2.metric("numDeletedFiles") shouldBe Some(1L)
    Files.exists(directory) shouldBe false
    idsIn(spark.read.format("delta").load(path)) shouldBe Seq(1, 3, 4)
  }

  test(
    "the directories of a table that was partitioned by two columns go with the VACUUMs after " +
      "the one that deletes their files: those of the last column, and then those above them"
  ) {
    count += 1
    val path = tablePath(s"nested-$count")
    val session = spark
    import session.implicits._
    def rows =
      (1 to 40).map(n => (n, s"p$n", s"q${n % 3}")).toDF("id", "first", "second").coalesce(1)
    rows.write
      .format("delta")
      .option(KeepsFilesFor, "interval 0 hours")
      .partitionBy("first", "second")
      .save(path)
    // Written again with no partition: every file of before is taken away, in its directory.
    rows.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
    def directories: Seq[String] = Using.resource(Files.walk(directoryOf(path))) {
      _.iterator.asScala
        .filter(Files.isDirectory(_))
        .map(directory => directoryOf(path).relativize(directory).toString)
        .filterNot(name => name.isEmpty || name.startsWith("_delta_log"))
        .toSeq
        .sorted
    }
    def ofTheLast(names: Seq[String]): Seq[String] = names.filter(_.contains("/"))
    def last: (Commit, Commit) = (vacuums(path).takeRight(2).head, vacuums(path).last)
    directories should have size 80

    // The first deletes the files, and no directory: each had a file when it was listed.
    vacuum(spark, path)
    last._2.metric("numDeletedFiles") shouldBe Some(40L)
    dataFiles(path) should have size 1
    directories should have size 80

    // The one after it counts every directory, of both columns, since none has a file. It
    // deletes each by itself, in no order, and one that has a directory in it still is not
    // deleted: those of the last column go, all of them, and of those above them the ones
    // that it came to after theirs.
    vacuum(spark, path)
    last._1.metrics("numFilesToDelete") shouldBe "80"
    val deleted = last._2.metric("numDeletedFiles").value
    deleted should (be >= 40L and be <= 80L)
    ofTheLast(directories) shouldBe empty
    directories should have size (80 - deleted)

    // What was left goes with the next, which finds it with nothing in it.
    vacuum(spark, path)
    directories shouldBe empty
    idsIn(spark.read.format("delta").load(path)) shouldBe (1 to 40)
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

  /**
   * A partitioned table of the rows 1 to 4, two to a partition, each in a file of its own, that a
   * compaction at version 2 puts in one file for each partition.
   */
  private def partitioned(name: String, properties: (String, String)*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    def halves(ids: Int*): DataFrame = {
      val session = spark
      import session.implicits._
      ids.map(id => (id, s"value-$id", id % 2)).toDF("id", "v", "part").coalesce(1)
    }
    properties
      .foldLeft(halves(1, 2).write.format("delta").partitionBy("part")) {
        case (writer, (key, value)) => writer.option(key, value)
      }
      .save(path) // 0
    halves(3, 4).write.format("delta").mode("append").save(path) // 1
    compact(spark, path) // 2
    path
  }

  /**
   * A file of rows that no commit names, beside one of the table, as a write that died before
   * its commit leaves it: as old as said, by the time that the storage has of it.
   */
  private def strayIn(path: String, name: String, old: Duration): Path = {
    val stray = directoryOf(path)
      .resolve(liveFiles(path).head)
      .resolveSibling(s"part-00000-$name.snappy.parquet")
    Files.copy(directoryOf(path).resolve(liveFiles(path).head), stray): Unit
    datedBack(stray, old)
    stray
  }

  private def datedBack(file: Path, old: Duration): Unit =
    Files.setLastModifiedTime(file, FileTime.from(Instant.now().minus(old))): Unit

  /** The files of rows of a table on disk, in whatever directory, by their paths in the table. */
  private def dataFiles(path: String): Seq[String] =
    Using.resource(Files.walk(directoryOf(path))) {
      _.iterator.asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.endsWith(".parquet"))
        .map(file => directoryOf(path).relativize(file).toString)
        .filterNot(_.startsWith("_delta_log"))
        .toSeq
        .sorted
    }

  /** What `body` gave, and the lines that it printed to the standard output meanwhile. */
  private def printedBy[A](body: => A): (A, Seq[String]) = {
    val printed = new ByteArrayOutputStream
    val given = Console.withOut(printed)(body)
    given -> printed.toString(UTF_8).linesIterator.toSeq
  }

  /** What Delta keeps in the log of a table of its last VACUUM, once one has ended. */
  private def lastVacuumInfo(path: String): Option[String] = {
    val file = directoryOf(path).resolve("_delta_log").resolve("_last_vacuum_info")
    Option.when(Files.exists(file))(Files.readString(file))
  }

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

  /** The one under which a VACUUM goes by the retention of its table whatever it is given. */
  private val GivenRetentionIgnored =
    "spark.databricks.delta.vacuum.retentionWindowIgnore.enabled"

  /** The setting of a session under which a VACUUM that says nothing of it is LITE. */
  private val Lite = "spark.databricks.delta.vacuum.lite.enabled"

  /** The one under which a VACUUM goes on past a file of its table that it cannot place. */
  private val PathsNotPlacedIgnored = "spark.databricks.delta.vacuum.relativize.ignoreError"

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
    def parameters: Map[String, String] = info.map(_.operationParameters).getOrElse(Map.empty)
    def metrics: Map[String, String] = info.flatMap(_.operationMetrics).getOrElse(Map.empty)
    def metric(name: String): Option[Long] =
      info.flatMap(_.operationMetrics).flatMap(_.get(name)).flatMap(_.toLongOption)
  }
}
