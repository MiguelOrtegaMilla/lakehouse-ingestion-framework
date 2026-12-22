package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path, Paths}
import java.time.temporal.ChronoUnit
import java.time.{Duration, Instant}
import java.util.Base64

import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import io.delta.exceptions.ConcurrentAppendException
import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.{HeldCommit, RecordingLogStore}
import lakehouse.ingestion.it.support.{CapturedLogs, LocalSparkSuite}
import org.apache.logging.log4j.Level
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, CommitInfo, Protocol}
import org.apache.spark.sql.delta.actions.RemoveFile
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.functions.{current_date, current_timestamp, expr, lit}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.{BeforeAndAfterEach, LoneElement, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 keeps of a row once it is deleted from a table, and what takes each of those
 * away: the facts that the erasure of a person is decided on (discovery §17, P12.4; §20).
 *
 *  - a table that is made with no property has no deletion vectors: a `MERGE` that deletes a row
 *    writes its file again without it, and the file that had it stays on disk. With deletion
 *    vectors the row stays in its file, which the table still has, and no `VACUUM` deletes it;
 *    a `REORG` that purges then writes the file again without the row, in a commit that changes
 *    no row and that an append does not fail, and a `VACUUM` deletes the file, its vector and
 *    the file of changes once the table keeps them no longer;
 *  - the commit of a `DELETE` says the value that it deletes by. That of a `MERGE` that is given
 *    its keys as rows says the condition that it joins them by, and no key; and no line of a log
 *    has one, at any level;
 *  - what a commit takes away says how many rows it had at most, and no value of them. The least
 *    and the greatest value of each column of a file are in the commit that added it and in
 *    every checkpoint written while the table had it, and stay there when its rows are deleted;
 *  - in a table with change data the `MERGE` writes the rows that it deletes to a file of
 *    changes. A `VACUUM` deletes that file and the file that had the rows once the table keeps
 *    them no longer, and neither before;
 *  - the log is cleaned when a checkpoint is written, and at no other moment: a checkpoint of a
 *    table with no commit since cleans it. The commits before a checkpoint go together, with the
 *    checkpoints among them, once the last of them is older than the table keeps its log for,
 *    told by the day; so the commits after the last checkpoint stay, however old. A table does
 *    not keep its log for less than it keeps its files;
 *  - a table keeps the statistics of the columns that it names, which it must have and may not
 *    be partitioned by; a column that it takes later has none until it is named, and a file
 *    that is written again says what the table says then;
 *  - a `DELETE` says in its commit how many rows it deleted, whether it writes a file again
 *    without them or takes a file whole, and what its session says of its commits; one that no
 *    row is for commits nothing;
 *  - an append under a `DELETE`, or under a `MERGE` that deletes, of a table with no partition
 *    fails it, whatever it deletes by.
 *
 * These are characterisation tests, as those of `DeltaVacuumContractSpec` are: they test Delta,
 * and no code of the engine is in them. An upgrade that changes one of these facts fails here,
 * with the name of the assumption that it breaks (ADR-0014, upgrade procedure). What the
 * LogStore of the engine keeps of a commit beside it is in `PostgresLogStoreEndToEndSpec`.
 *
 * The time of a commit is that of its file, as Delta takes it: a test that needs one to be old
 * dates the file back, each a moment after the one before it, as they were written.
 */
final class DeltaErasureContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach
    with LoneElement
    with OptionValues {

  import DeltaErasureContractSpec._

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
  // The file of a row that is deleted
  // ---------------------------------------------------------------------------------------------

  test("a table made with no property has no deletion vectors: a MERGE writes the file again") {
    val path = made("rewritten")
    snapshot(path).metadata.configuration shouldBe Map.empty
    snapshot(path).protocol shouldBe Protocol(1, 2)
    val first = addedIn(path, 0L).loneElement

    deleted(spark, path, 2)

    val merge = commits(path).last
    merge.operation shouldBe Some("MERGE")
    merge.removed.map(_.path) shouldBe Seq(first)
    val written = merge.added.loneElement
    Option(written.deletionVector) shouldBe None
    personsIn(path, written.path) shouldBe Seq(person(1), person(3))
    personsOf(path) shouldBe Seq(person(1), person(3), person(4))
    // The file that had the row is on disk as it was, and a read of the version before has it.
    personsIn(path, first) shouldBe Seq(person(1), person(2), person(3))
    holding(path, 2) shouldBe Seq(first)
    personsOf(spark.read.format("delta").option("versionAsOf", 1L).load(path)) should
      contain(person(2))
  }

  test("with deletion vectors, a MERGE leaves the row in its file, which no VACUUM deletes") {
    val path = made("vectors", Vectors -> "true", KeepsFilesFor -> "interval 0 hours")
    val first = addedIn(path, 0L).loneElement

    deleted(spark, path, 2)

    val merge = commits(path).last
    merge.removed.map(_.path) shouldBe Seq(first)
    val again = merge.added.loneElement
    again.path shouldBe first
    Option(again.deletionVector) should not be empty
    personsOf(path) shouldBe Seq(person(1), person(3), person(4))
    // The table has the file still, with a vector that says which of its rows are deleted: the
    // row is in it, and so are its least and greatest values in what the commit says of it.
    vacuum(path)
    personsIn(path, first) shouldBe Seq(person(1), person(2), person(3))
    holding(path, 2) shouldBe Seq(first)
    again.stats should (include(person(1)) and include(person(3)))
  }

  test("a REORG that purges writes the file of a row deleted by a vector again, without it") {
    val path =
      made("purged", Vectors -> "true", ChangeData -> "true", KeepsFilesFor -> "interval 0 hours")
    val (first, second) = (addedIn(path, 0L).loneElement, addedIn(path, 1L).loneElement)
    deleted(spark, path, 2)
    // The row is in its file, which the table has, and in the file of changes of the MERGE.
    holding(path, 2) should (have size 2 and contain(first))
    vectorsOnDisk(path) should have size 1

    spark.sql(s"REORG TABLE delta.`$path` APPLY (PURGE)"): Unit

    val purge = commits(path).last
    info(s"it is a commit of ${purge.operation.value}, which says ${purge.parameters}")
    purge.operation shouldBe Some("REORG")
    purge.parameter("applyPurge") shouldBe Some("true")
    // The file with the vector is taken away, and one is written of the rows that it had left:
    // the commit changes no row, and says so. A file with no vector is left as it is.
    purge.removed.map(_.path) shouldBe Seq(first)
    val written = purge.added.loneElement
    Option(written.deletionVector) shouldBe None
    (purge.added.map(_.dataChange) ++ purge.removed.map(_.dataChange)).distinct shouldBe Seq(false)
    personsIn(path, written.path) shouldBe Seq(person(1), person(3))
    snapshot(path).allFiles.collect().map(_.path).toSeq.sorted shouldBe
      Seq(second, written.path).sorted
    snapshot(path).allFiles.collect().flatMap(file => Option(file.deletionVector)) shouldBe empty
    personsOf(path) shouldBe Seq(person(1), person(3), person(4))
    // The file that had the row is on disk until a VACUUM, as one that a MERGE wrote again is,
    // and goes with its vector and the file of changes once the table keeps them no longer.
    holding(path, 2) should (have size 2 and contain(first))
    vacuum(path)
    holding(path, 2) shouldBe Nil
    vectorsOnDisk(path) shouldBe Nil
    filesOnDisk(path) shouldBe Seq(second, written.path).sorted
    personsOf(path) shouldBe Seq(person(1), person(3), person(4))
  }

  test("a REORG that purges a table with no row deleted by a vector commits nothing") {
    val path = made("nothing-to-purge", Vectors -> "true")
    spark.sql(s"REORG TABLE delta.`$path` APPLY (PURGE)"): Unit
    snapshot(path).version shouldBe 1L
  }

  test("an append under a REORG that purges does not fail it") {
    val path = made("purged-beside", Vectors -> "true")
    deleted(spark, path, 2) // 2

    val outcome = HeldCommit.under(3L) {
      spark.sql(s"REORG TABLE delta.`$path` APPLY (PURGE)"): Unit
    }(append(spark, path, 9))

    outcome.isSuccess shouldBe true
    snapshot(path).version shouldBe 4L
    commits(path).last.operation shouldBe Some("REORG")
    snapshot(path).allFiles.collect().flatMap(file => Option(file.deletionVector)) shouldBe empty
    personsOf(path) shouldBe Seq(1, 3, 4, 9).map(person)
  }

  // ---------------------------------------------------------------------------------------------
  // What the commit of a delete says, and what a log hears of it
  // ---------------------------------------------------------------------------------------------

  test("the commit of a DELETE says the value it deletes by, and that of a MERGE says no key") {
    val byValue = made("by-value")
    spark.sql(s"DELETE FROM delta.`$byValue` WHERE person = '${person(2)}'"): Unit
    val delete = commits(byValue).last
    delete.operation shouldBe Some("DELETE")
    delete.parameter("predicate").value should include(person(2))
    commitText(byValue, 2L) should include(person(2))

    val byKeys = made("by-keys")
    deleted(spark, byKeys, 2)
    val merge = commits(byKeys).last
    merge.parameters.keySet shouldBe
      Set("predicate", "matchedPredicates", "notMatchedPredicates", "notMatchedBySourcePredicates")
    // The condition is said as it was written, with what it names and any value in it: that of
    // the source is there, and the keys, which are rows that it was given, are not.
    merge.parameter("predicate").value should (include("person") and include(Source))
    merge.parameter("matchedPredicates").value should include("delete")
    ofRow(2).foreach(value => commitText(byKeys, 2L) should not include value)
  }

  test("no line of a log has a key that a MERGE is given, or a value of a row that it deletes") {
    val path = made("heard", ChangeData -> "true")

    val (_, heard) = CapturedLogs.everything(Level.ALL)(line => formIn(line).nonEmpty) {
      deleted(spark, path, 2)
    }

    // But those of Parquet's writer of records, which logs each value that it writes at DEBUG
    // and takes its level when its class is loaded (DeltaSnapshotLogContractSpec).
    heard.kept
      .filterNot(_.logger.startsWith(ParquetRecords))
      .map(line => line.logger -> formIn(line.message)) shouldBe Nil
    // And every logger was heard, as low as it logs.
    heard.events should be > 5000L
    Seq("org.apache.spark.sql.delta", "org.apache.spark.sql.catalyst", "io.delta")
      .foreach(prefix => withClue(prefix)(heard.loggers.exists(_.startsWith(prefix)) shouldBe true))
    personsOf(path) shouldBe Seq(person(1), person(3), person(4))
  }

  // ---------------------------------------------------------------------------------------------
  // What the log keeps of a file whose rows are deleted
  // ---------------------------------------------------------------------------------------------

  test("what a commit takes away says how many rows it had at most, and no value of them") {
    val deletes = made("taken-by-delete")
    spark.sql(s"DELETE FROM delta.`$deletes` WHERE id = 2"): Unit
    commits(deletes).last.removed.map(file => Option(file.stats)) shouldBe Seq(None)

    val merges = made("taken-by-merge")
    deleted(spark, merges, 2)
    commits(merges).last.removed.map(file => Option(file.stats)) shouldBe
      Seq(Some("""{"numRecords":3}"""))

    val compacts = made("taken-by-optimize")
    DeltaTable.forPath(spark, compacts).optimize().executeCompaction(): Unit
    commits(compacts).last.removed.map(file => Option(file.stats)).sorted shouldBe
      Seq(Some("""{"numRecords":1}"""), Some("""{"numRecords":3}"""))

    Seq(deletes, merges, compacts).foreach { path =>
      commitText(path, 2L).linesIterator.filter(_.startsWith("""{"remove"""")).foreach { line =>
        line should not include "minValues"
      }
    }
  }

  test("the least and greatest value of a file stay in its commit and in a checkpoint of then") {
    val path = made("kept")
    checkpoint(path) // at 1, with both files
    // The row is alone in its file: the file is taken away, and none is written for it.
    deleted(spark, path, 4)
    val merge = commits(path).last
    (merge.added, merge.removed.map(_.path)) shouldBe ((Nil, addedIn(path, 1L)))
    holding(path, 4) shouldBe addedIn(path, 1L)

    ofRow(4).foreach { value =>
      commitText(path, 1L) should include(value)
      statisticsIn(path, 1L).mkString should include(value)
      commitText(path, 2L) should not include value
    }

    // A checkpoint of after says that the file was taken away, and nothing of its rows.
    checkpoint(path)
    ofRow(4).foreach(value => statisticsIn(path, 2L).mkString should not include value)
    val takenAway = checkpointAt(path, 2L).where("remove IS NOT NULL").select("remove.*")
    takenAway.columns should not contain "stats"
    takenAway.select("path").collect().map(_.getString(0)).toSeq shouldBe addedIn(path, 1L)
    // And the one of before is in the log still, as the commit is.
    logOf(path) should contain(f"${1L}%020d.checkpoint.parquet")
    logOf(path) should contain(f"${1L}%020d.json")
  }

  // ---------------------------------------------------------------------------------------------
  // The file of changes, and what a VACUUM deletes
  // ---------------------------------------------------------------------------------------------

  test("a MERGE that deletes a row of a table with change data writes it to a file of changes") {
    val path = made("changes", ChangeData -> "true")
    val before = filesOnDisk(path)

    deleted(spark, path, 2)

    val ofChanges = filesOnDisk(path).diff(before).filter(_.startsWith("_change_data/")).loneElement
    commits(path).last.actions.collect { case file: AddCDCFile => file.path } shouldBe
      Seq(ofChanges)
    personsIn(path, ofChanges) shouldBe Seq(person(2))
    // A read of the changes of its commit gives the row as a delete, and no row that was added.
    changes(path, 2L, 2L)
      .select("person", "_change_type")
      .collect()
      .toSeq
      .map(row => row.getString(0) -> row.getString(1)) shouldBe Seq(person(2) -> "delete")
  }

  test("a VACUUM deletes the file that had the row, and that of changes, once the table says") {
    val kept = made("files-kept", ChangeData -> "true")
    deleted(spark, kept, 2)
    val before = filesOnDisk(kept)
    vacuum(kept)
    filesOnDisk(kept) shouldBe before
    holding(kept, 2) should have size 2

    val past = made("files-past", ChangeData -> "true", KeepsFilesFor -> "interval 0 hours")
    deleted(spark, past, 2)
    holding(past, 2) should have size 2
    vacuum(past)
    holding(past, 2) shouldBe Nil
    filesOnDisk(past).filter(_.startsWith("_change_data/")) shouldBe Nil
    personsOf(past) shouldBe Seq(person(1), person(3), person(4))
    // Every file that the table has is there, and no other.
    filesOnDisk(past) shouldBe snapshot(past).allFiles.collect().map(_.path).toSeq.sorted
  }

  // ---------------------------------------------------------------------------------------------
  // When the log is cleaned
  // ---------------------------------------------------------------------------------------------

  test("a table does not keep its log for less than it keeps its files") {
    val refused =
      intercept[IllegalArgumentException](made("short", KeepsLogFor -> "interval 6 days"))
    refused.getMessage should (include(KeepsLogFor) and include(KeepsFilesFor))

    // Seven days, which a table keeps its files for unless it says otherwise, are taken.
    val week = made("week", KeepsLogFor -> "interval 7 days")
    val altered = intercept[Exception] {
      spark.sql(s"ALTER TABLE delta.`$week` SET TBLPROPERTIES ('$KeepsLogFor' = 'interval 6 days')")
    }
    messagesOf(altered).mkString should (include(KeepsLogFor) and include(KeepsFilesFor))
    snapshot(week).metadata.configuration shouldBe Map(KeepsLogFor -> "interval 7 days")
  }

  test("a checkpoint of a table with no commit since cleans its log of what the table keeps not") {
    val path = made("quiet", KeepsLogFor -> "interval 2 days", KeepsFilesFor -> "interval 1 days")
    deleted(spark, path, 4) // 2
    datedBack(path, upTo = 2L, to = Instant.now().minus(5, ChronoUnit.DAYS))
    // Nothing cleans a log by its age alone.
    personsOf(path) shouldBe Seq(person(1), person(2), person(3))
    commitsIn(path) shouldBe Seq(0L, 1L, 2L)

    checkpoint(path)

    // The last commit stays, however old, with the checkpoint of it.
    commitsIn(path) shouldBe Seq(2L)
    logOf(path).filterNot(_.startsWith("_")) shouldBe
      Seq(2L).flatMap(v => Seq("checkpoint.parquet", "crc", "json").map(end => f"$v%020d.$end"))
    ofRow(4).foreach { value =>
      textOfTheLog(path) should not include value
      statisticsIn(path, 2L).mkString should not include value
    }
    DeltaLog.clearCache()
    personsOf(path) shouldBe Seq(person(1), person(2), person(3))
  }

  test("the commits before a checkpoint go together, once the last of them is old enough") {
    val path = made("blocks", KeepsLogFor -> "interval 2 days", KeepsFilesFor -> "interval 1 days")
    (5 to 8).foreach(id => append(spark, path, id)) // 2 to 5
    val old = Instant.now().minus(5, ChronoUnit.DAYS)
    datedBack(path, upTo = 2L, to = old)

    // The commits 0 to 2 are older than the table keeps its log for, and 3 and 4 are not: they
    // are the commits before the checkpoint of 5, and none of them goes.
    checkpoint(path)
    commitsIn(path) shouldBe (0L to 5L)

    // Once the last of them is, they all go, and the last commit stays with its checkpoint.
    datedBack(path, upTo = 4L, to = old)
    checkpoint(path)
    commitsIn(path) shouldBe Seq(5L)
    DeltaLog.clearCache()
    personsOf(path) should have size 8
  }

  test("a checkpoint lets the old commits before it go, whatever the age of those after it") {
    val path = made("between", KeepsLogFor -> "interval 2 days", KeepsFilesFor -> "interval 1 days")
    checkpoint(path) // at 1
    append(spark, path, 5) // 2
    append(spark, path, 6) // 3
    datedBack(path, upTo = 0L, to = Instant.now().minus(5, ChronoUnit.DAYS))

    checkpoint(path) // at 3

    // The commit before the checkpoint of 1 is old, and goes; those before the checkpoint of 3
    // are of today, and stay with the checkpoint of 1.
    commitsIn(path) shouldBe Seq(1L, 2L, 3L)
    logOf(path).filter(_.endsWith(".checkpoint.parquet")) shouldBe
      Seq(1L, 3L).map(v => f"$v%020d.checkpoint.parquet")
  }

  test("what is old enough is told by the day at which the table keeps its log no longer") {
    val now = Instant.now()
    val line = now.minus(1, ChronoUnit.DAYS).truncatedTo(ChronoUnit.DAYS)
    // In the first seconds of a day there is no moment between the two to date a commit at.
    assume(Duration.between(line, now.minus(1, ChronoUnit.DAYS)).getSeconds > 30)

    def cleaned(name: String, dated: Instant): Seq[Long] = {
      val path = made(name, KeepsLogFor -> "interval 1 days", KeepsFilesFor -> "interval 1 hours")
      datedBack(path, upTo = 0L, to = dated)
      checkpoint(path)
      commitsIn(path)
    }

    // More than a day old, and of the day at which a commit of a day ago was written: it stays.
    cleaned("after-the-line", line.plusSeconds(2)) shouldBe Seq(0L, 1L)
    // Of the day before: it goes.
    cleaned("before-the-line", line.minusSeconds(10)) shouldBe Seq(1L)
  }

  // ---------------------------------------------------------------------------------------------
  // The columns that a table keeps statistics of
  // ---------------------------------------------------------------------------------------------

  test("a table keeps the statistics of the columns that it names, and of no other") {
    val path = made("named", StatsColumns -> "id,_source_id")

    statisticsOf(addedIn(path, 1L, _.stats).loneElement) shouldBe Set("id", "_source_id")
    ofRow(4).foreach(value => commitText(path, 1L) should not include value)

    // A file that a MERGE writes again says the same, and so does one that an OPTIMIZE writes.
    deleted(spark, path, 2)
    statisticsOf(commits(path).last.added.loneElement.stats) shouldBe Set("id", "_source_id")
    DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit
    statisticsOf(commits(path).last.added.loneElement.stats) shouldBe Set("id", "_source_id")
    Seq(0L, 1L, 2L, 3L).foreach { version =>
      commitText(path, version) should not include PersonStart
      commitText(path, version) should not include ValueStart
    }
  }

  test("a table names no column that it does not have, and none that it is partitioned by") {
    val missing = intercept[Exception] {
      rowsOf(spark, 1).write
        .format("delta")
        .option(StatsColumns, "id,later")
        .save(tablePath("names-a-missing-column"))
    }
    conditionsOf(missing) should contain("DELTA_COLUMN_NOT_FOUND_IN_SCHEMA")

    val path = made("names-later", StatsColumns -> "id,_source_id")
    val named = s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$StatsColumns' = 'id,later')"
    conditionsOf(intercept[Exception](spark.sql(named))) should
      contain("DELTA_COLUMN_NOT_FOUND_IN_SCHEMA")

    val partitioned = intercept[Exception] {
      rowsOf(spark, 1).write
        .format("delta")
        .partitionBy("_source_id")
        .option(StatsColumns, "id,_source_id")
        .save(tablePath("names-its-partition"))
    }
    conditionsOf(partitioned) should
      contain("DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_PARTITIONED_COLUMN")
  }

  test("a table names a column of a number, a date, a moment or a text, and of no other type") {
    val session = spark
    import session.implicits._
    val typed = Seq((1, true, Array[Byte](1), Seq(1), Map("a" -> 1), "t", 1.5, BigDecimal(2)))
      .toDF("id", "flag", "bytes", "list", "map", "text", "double", "decimal")
      .withColumn("byte", lit(1.toByte))
      .withColumn("short", lit(1.toShort))
      .withColumn("long", lit(1L))
      .withColumn("float", lit(1.5f))
      .withColumn("day", current_date())
      .withColumn("at", current_timestamp())
      .withColumn("local", expr("TIMESTAMP_NTZ '2026-01-01 00:00:00'"))
      .coalesce(1)
    val refused = Set("flag", "bytes", "list", "map")

    typed.columns.toSeq.filterNot(_ == "id").foreach { name =>
      withClue(s"a table made naming $name:") {
        val path = tablePath(s"typed-$name")
        val made = Try(typed.write.format("delta").option(StatsColumns, s"id,$name").save(path))
        if (refused(name))
          conditionsOf(made.failed.get) should
            contain("DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE")
        else {
          made.isSuccess shouldBe true
          statisticsOf(snapshot(path).allFiles.collect().loneElement.stats) shouldBe Set("id", name)
        }
      }
      withClue(s"a table told $name later:") {
        val path = tablePath(s"typed-later-$name")
        typed.write.format("delta").option(StatsColumns, "id").save(path)
        val told = Try(
          spark
            .sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$StatsColumns' = 'id,$name')")
            .collect()
        )
        if (refused(name))
          conditionsOf(told.failed.get) should
            contain("DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE")
        else told.isSuccess shouldBe true
      }
    }
  }

  test("a table takes the name of a column within grave accents, whatever it has, case aside") {
    val session = spark
    import session.implicits._
    val odd = Seq((1, "a", "b", "c")).toDF("id", "with.dot", "with`tick", "Ünï-côde").coalesce(1)
    def namedAtBirth(list: String): Try[Set[String]] = {
      val path = tablePath(s"odd-${System.nanoTime()}")
      Try(odd.write.format("delta").option(StatsColumns, list).save(path)).map { _ =>
        // The table keeps what it was told as it was told.
        snapshot(path).metadata.configuration(StatsColumns) shouldBe list
        statisticsOf(snapshot(path).allFiles.collect().loneElement.stats)
      }
    }

    // Every name within grave accents, with one of its own written twice, and nothing between
    // one name and the next but a comma: which is how the engine writes them.
    namedAtBirth("`id`,`with.dot`,`with``tick`,`Ünï-côde`").get shouldBe
      Set("id", "with.dot", "with`tick", "Ünï-côde")
    namedAtBirth("id, `with.dot`").get shouldBe Set("id", "with.dot")
    namedAtBirth("`ID`,`WITH.DOT`").get shouldBe Set("id", "with.dot")
    // As it is, a name with a dot is a field within a column, and one with any other such
    // character is no name.
    Seq("with.dot", "with`tick", "Ünï-côde").foreach { name =>
      withClue(s"$name as it is:")(namedAtBirth(s"id,$name").isFailure shouldBe true)
    }

    // And so by a change of the table, in a text of SQL.
    val path = tablePath("odd-later")
    odd.write.format("delta").option(StatsColumns, "`id`").save(path)
    spark.sql(
      s"ALTER TABLE delta.`$path` SET TBLPROPERTIES " +
        s"('$StatsColumns' = '`id`,`with.dot`,`with``tick`')"
    ): Unit
    snapshot(path).metadata.configuration(StatsColumns) shouldBe "`id`,`with.dot`,`with``tick`"
    odd.write.format("delta").mode("append").save(path)
    statisticsOf(commits(path).last.added.loneElement.stats) shouldBe
      Set("id", "with.dot", "with`tick")
  }

  test("an overwrite of a table is refused where the table would say a column that it cannot") {
    def whole(rows: DataFrame) =
      rows.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    // What an overwrite that gives a table its schema, or another partitioning, does to a
    // column that the table names; and the same overwrite of a table that does not name it.
    val overwrites: Seq[(String, String, String => Unit)] = Seq(
      (
        "takes the column away",
        "DELTA_COLUMN_NOT_FOUND_IN_SCHEMA",
        path => whole(rowsOf(spark, 7).drop("v")).save(path)
      ),
      (
        "gives the column a type that keeps no statistics",
        "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_TYPE",
        path => whole(rowsOf(spark, 7).withColumn("v", lit(true))).save(path)
      ),
      (
        "partitions the table by the column",
        "DELTA_COLUMN_DATA_SKIPPING_NOT_SUPPORTED_PARTITIONED_COLUMN",
        path => whole(rowsOf(spark, 7)).partitionBy("v").save(path)
      )
    )
    overwrites.zipWithIndex.foreach { case ((what, condition, overwrite), index) =>
      withClue(s"an overwrite that $what:") {
        val naming = made(s"overwritten-naming-$index", StatsColumns -> "id,v")
        conditionsOf(intercept[Exception](overwrite(naming))) should contain(condition)
        // Nothing of the table changed: it has the rows and says the columns that it did.
        snapshot(naming).version shouldBe 1
        snapshot(naming).metadata.configuration(StatsColumns) shouldBe "id,v"

        // A table that says no longer that it keeps statistics of the column takes it.
        spark.sql(s"ALTER TABLE delta.`$naming` SET TBLPROPERTIES ('$StatsColumns' = 'id')"): Unit
        overwrite(naming)
        snapshot(naming).metadata.configuration(StatsColumns) shouldBe "id"
        statisticsOf(snapshot(naming).allFiles.collect().loneElement.stats) shouldBe Set("id")
      }
    }

    // An overwrite of the rows of a source alone gives the table nothing, and is taken.
    val shared = made("overwritten-of-a-source", StatsColumns -> "id,v")
    rowsOf(spark, 7).write
      .format("delta")
      .mode("overwrite")
      .option("replaceWhere", s"_source_id = '$Source'")
      .save(shared)
    snapshot(shared).metadata.configuration(StatsColumns) shouldBe "id,v"
  }

  test("a column that a table takes later has no statistics until the table names it") {
    val path = made("later", StatsColumns -> "id,_source_id")
    val session = spark
    import session.implicits._
    def withLater(id: Int): DataFrame =
      Seq((id, person(id), detail(id), Source, s"$LaterStart-$id"))
        .toDF("id", "person", "v", "_source_id", "later")
        .coalesce(1)

    withLater(5).write.format("delta").mode("append").option("mergeSchema", "true").save(path)
    statisticsOf(commits(path).last.added.loneElement.stats) shouldBe Set("id", "_source_id")

    spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$StatsColumns' = 'id,later')"): Unit
    withLater(6).write.format("delta").mode("append").save(path)
    statisticsOf(commits(path).last.added.loneElement.stats) shouldBe Set("id", "later")

    // The files of before say what they said, and one that is written again says what the table
    // says now, of the rows that it has: nothing of a column where no row of it has a value.
    snapshot(path).allFiles.collect().map(file => statisticsOf(file.stats)).toSet shouldBe
      Set(Set("id", "_source_id"), Set("id", "later"))
    DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit
    val written = commits(path).last.added.loneElement
    statisticsOf(written.stats) shouldBe Set("id", "later")
    written.stats should (include(s"$LaterStart-5") and include(s"$LaterStart-6"))
    written.stats should not include Source
  }

  // ---------------------------------------------------------------------------------------------
  // A delete beside a write
  // ---------------------------------------------------------------------------------------------

  // ---------------------------------------------------------------------------------------------
  // A DELETE by a condition that is of no person: what the expiry of a quarantine deletes by
  // ---------------------------------------------------------------------------------------------

  test("a DELETE says in its commit how many rows it deleted, of a file or a file whole") {
    val path = made("delete-counts")

    // Two rows of the three of a file: the file is written again with the one that is left.
    spark.sql(s"DELETE FROM delta.`$path` WHERE id < 3"): Unit
    val some = commits(path).last
    (some.version, some.operation) shouldBe ((2L, Some("DELETE")))
    (some.metric("numDeletedRows"), some.removed.size, some.added.size) shouldBe
      ((Some("2"), 1, 1))

    // The one row of a file: the file is taken away, and nothing is written.
    spark.sql(s"DELETE FROM delta.`$path` WHERE id = 4"): Unit
    val whole = commits(path).last
    (whole.version, whole.metric("numDeletedRows"), whole.removed.size, whole.added.size) shouldBe
      ((3L, Some("1"), 1, 0))

    // Every row that the table has, by a condition that all of them meet.
    spark.sql(s"DELETE FROM delta.`$path` WHERE id > 0"): Unit
    val every = commits(path).last
    (every.version, every.metric("numDeletedRows"), every.added.size) shouldBe
      ((4L, Some("1"), 0))
    personsOf(path) shouldBe empty
  }

  test("a DELETE that no row is for commits nothing") {
    val path = made("delete-of-none")

    spark.sql(s"DELETE FROM delta.`$path` WHERE id > 100"): Unit

    snapshot(path).version shouldBe 1L
    commits(path).map(_.operation.value) should not contain "DELETE"
  }

  test("a DELETE says in its commit what its session says of its commits") {
    val path = made("delete-says")
    val own = spark.newSession()
    own.conf.set("spark.databricks.delta.commitInfo.userMetadata", """{"run":"a run"}""")

    own.sql(s"DELETE FROM delta.`$path` WHERE id = 2"): Unit

    commits(path).last.userMetadata shouldBe Some("""{"run":"a run"}""")
    // And a REORG that purges does, where it has something to purge.
    val vectors = made("purge-says", "delta.enableDeletionVectors" -> "true")
    own.sql(s"DELETE FROM delta.`$vectors` WHERE id = 2"): Unit
    val marked = commits(vectors).last
    (marked.operation, marked.metric("numDeletedRows"), marked.added.size) shouldBe
      ((Some("DELETE"), Some("1"), 1))
    marked.added.map(_.deletionVector != null) shouldBe Seq(true)
    own.sql(s"REORG TABLE delta.`$vectors` APPLY (PURGE)"): Unit
    val purged = commits(vectors).last
    (purged.operation, purged.userMetadata) shouldBe
      ((Some("REORG"), Some("""{"run":"a run"}""")))
    personsOf(vectors) shouldBe Seq(1, 3, 4).map(person)
  }

  test("a MERGE that deletes says in its commit how many rows, and what its session says") {
    val path = made("merge-says")
    val own = spark.newSession()
    own.conf.set("spark.databricks.delta.commitInfo.userMetadata", """{"run":"a run"}""")
    // What it is given is rows that are fixed: Delta is told to make no copy of them.
    own.conf.set("spark.databricks.delta.merge.materializeSource", "none")

    deleted(own, path, 2, 4)

    val merge = commits(path).last
    (merge.version, merge.operation, merge.userMetadata) shouldBe
      ((2L, Some("MERGE"), Some("""{"run":"a run"}""")))
    (merge.metric("numTargetRowsDeleted"), merge.metric("numSourceRows")) shouldBe
      ((Some("2"), Some("2")))
    personsOf(path) shouldBe Seq(1, 3).map(person)

    // One that no row is for commits nothing, as a DELETE that no row is for.
    deleted(own, path, 9)
    snapshot(path).version shouldBe 2L
  }

  test("a REORG that purges writes again what a MERGE wrote in a table with change data") {
    // With no deletion vector in the table, a purge is not nothing where the table keeps
    // change data: so it is asked only of a table that has a vector.
    val plain = made("purge-after-merge")
    deleted(spark, plain, 2, 4)
    spark.sql(s"REORG TABLE delta.`$plain` APPLY (PURGE)"): Unit
    info(s"with no change data: ${commits(plain).map(_.operation.value).mkString(", ")}")
    commits(plain).last.operation shouldBe Some("MERGE")

    val path = made("purge-after-merge-with-changes", ChangeData -> "true")
    deleted(spark, path, 2, 4)
    spark.sql(s"REORG TABLE delta.`$path` APPLY (PURGE)"): Unit
    val last = commits(path).last
    info(
      s"with change data: ${commits(path).map(_.operation.value).mkString(", ")}; " +
        s"${last.removed.size} files taken away and ${last.added.size} added"
    )
    last.operation shouldBe Some("REORG")
    (last.added.map(_.dataChange) ++ last.removed.map(_.dataChange)).distinct shouldBe Seq(false)
    snapshot(path).allFiles.collect().flatMap(file => Option(file.deletionVector)) shouldBe empty
    personsOf(path) shouldBe Seq(1, 3).map(person)
  }

  test("an append under a DELETE or a MERGE that deletes fails it, whatever it deletes by") {
    // Each with the row that it deletes.
    val deletes: Seq[(String, Int, String => Unit)] = Seq(
      (
        "a DELETE by a value that no row appended has",
        1,
        path => spark.sql(s"DELETE FROM delta.`$path` WHERE v < '${detail(2)}'"): Unit
      ),
      (
        "a DELETE by a key",
        2,
        path => spark.sql(s"DELETE FROM delta.`$path` WHERE id IN (2)"): Unit
      ),
      ("a MERGE given its keys", 2, path => deleted(spark, path, 2))
    )
    deletes.zipWithIndex.foreach { case ((kind, gone, delete), i) =>
      withClue(s"$kind: ") {
        val path = made(s"beside-$i")

        val outcome = HeldCommit.under(2L)(delete(path))(append(spark, path, 9))

        outcome.failed.toOption.value shouldBe a[ConcurrentAppendException]
        snapshot(path).version shouldBe 2L
        personsOf(path) shouldBe Seq(1, 2, 3, 4, 9).map(person)
        // Asked again, it deletes: nothing of the one that failed is left.
        delete(path)
        snapshot(path).version shouldBe 3L
        personsOf(path) shouldBe Seq(1, 2, 3, 4, 9).filterNot(_ == gone).map(person)
      }
    }
  }

  // ---------------------------------------------------------------------------------------------

  private var count = 0

  /** A table of the rows 1 to 3 in one file, its version 0, and of the row 4 in another, its 1. */
  private def made(name: String, properties: (String, String)*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    properties
      .foldLeft(rowsOf(spark, 1, 2, 3).write.format("delta")) { case (writer, (key, value)) =>
        writer.option(key, value)
      }
      .save(path)
    append(spark, path, 4)
    path
  }

  private def rowsOf(session: SparkSession, ids: Int*): DataFrame = {
    import session.implicits._
    ids
      .map(id => (id, person(id), detail(id), Source))
      .toDF("id", "person", "v", "_source_id")
      .coalesce(1)
  }

  private def append(session: SparkSession, path: String, ids: Int*): Unit =
    rowsOf(session, ids: _*).write.format("delta").mode("append").save(path)

  /**
   * The rows of these keys deleted by a `MERGE` that is given the keys as rows, and names the
   * source of them in its condition: as a command that is given the keys of a person would.
   */
  private def deleted(session: SparkSession, path: String, ids: Int*): Unit = {
    import session.implicits._
    val keys = ids.map(id => person(id) -> Source).toDF("person", "_source_id")
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(keys.as("k"), s"t._source_id = '$Source' AND t.person = k.person")
      .whenMatched()
      .delete()
      .execute(): Unit
  }

  /**
   * A `VACUUM` by what the table says, once every file of the table is two seconds old. One of
   * a table that keeps a file for no time deletes what is older than the moment at which it
   * starts, and a file or a commit of that very moment, or of after it by a clock that was set
   * back meanwhile, is kept: it is waited for, so that the test says what a `VACUUM` deletes and
   * not when.
   */
  private def vacuum(path: String): Unit = {
    val latest = Using.resource(Files.walk(directoryOf(path))) {
      _.iterator.asScala.map(Files.getLastModifiedTime(_).toMillis).max
    }
    while (System.currentTimeMillis() < latest + 2000L) Thread.sleep(100L)
    DeltaTable.forPath(spark, path).vacuum(): Unit
  }

  /** A checkpoint of the table as it is, which is when Delta cleans its log. */
  private def checkpoint(path: String): Unit = {
    DeltaLog.clearCache()
    val log = DeltaLog.forTable(spark, path)
    log.checkpoint(log.update())
  }

  private def changes(path: String, from: Long, to: Long): DataFrame =
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", from)
      .option("endingVersion", to)
      .load(path)

  private def snapshot(path: String): Snapshot = DeltaLog.forTable(spark, path).update()

  private def commits(path: String): Seq[Commit] =
    DeltaLog.forTable(spark, path).getChanges(0L).toSeq.map { case (version, actions) =>
      Commit(version, actions)
    }

  private def addedIn(path: String, version: Long): Seq[String] = addedIn(path, version, _.path)

  private def addedIn[A](path: String, version: Long, of: AddFile => A): Seq[A] =
    commits(path)(version.toInt).added.map(of)

  private def personsOf(path: String): Seq[String] =
    personsOf(spark.read.format("delta").load(path))

  private def personsOf(read: DataFrame): Seq[String] =
    read.select("person").collect().toSeq.map(_.getString(0)).sorted

  private def directoryOf(path: String): Path = Paths.get(URI.create(path))

  /** The files of rows and of changes under a table, whatever its log says, by their paths. */
  private def filesOnDisk(path: String): Seq[String] =
    Using.resource(Files.walk(directoryOf(path))) {
      _.iterator.asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.endsWith(".parquet"))
        .filterNot(_.getFileName.toString.startsWith("."))
        .map(file => directoryOf(path).relativize(file).toString)
        .filterNot(_.startsWith("_delta_log"))
        .toSeq
        .sorted
    }

  /** The files of deletion vectors under a table, whatever its log says. */
  private def vectorsOnDisk(path: String): Seq[String] =
    Using.resource(Files.walk(directoryOf(path))) {
      _.iterator.asScala
        .map(_.getFileName.toString)
        .filter(name => name.startsWith("deletion_vector") && name.endsWith(".bin"))
        .toSeq
        .sorted
    }

  /** The persons of the rows of one file of a table, read as the file that it is. */
  private def personsIn(path: String, file: String): Seq[String] =
    personsOf(spark.read.parquet(directoryOf(path).resolve(file).toUri.toString))

  /** The files on disk under a table that have the row of a key, whatever the log says. */
  private def holding(path: String, id: Int): Seq[String] =
    filesOnDisk(path).filter(file => personsIn(path, file).contains(person(id)))

  /** The names of the files of the log of a table, but the hidden ones, in their order. */
  private def logOf(path: String): Seq[String] =
    Using.resource(Files.list(directoryOf(path).resolve("_delta_log"))) {
      _.iterator.asScala
        .filter(Files.isRegularFile(_))
        .map(_.getFileName.toString)
        .filterNot(_.startsWith("."))
        .toSeq
        .sorted
    }

  private def commitsIn(path: String): Seq[Long] =
    logOf(path).filter(_.endsWith(".json")).map(_.stripSuffix(".json").toLong)

  private def commitText(path: String, version: Long): String =
    Files.readString(directoryOf(path).resolve("_delta_log").resolve(f"$version%020d.json"))

  /** What the commits and the checksums of the log of a table say, as their text. */
  private def textOfTheLog(path: String): String =
    logOf(path)
      .filter(name => name.endsWith(".json") || name.endsWith(".crc"))
      .map(name => Files.readString(directoryOf(path).resolve("_delta_log").resolve(name)))
      .mkString("\n")

  private def checkpointAt(path: String, version: Long): DataFrame =
    spark.read.parquet(
      directoryOf(path)
        .resolve("_delta_log")
        .resolve(f"$version%020d.checkpoint.parquet")
        .toUri
        .toString
    )

  /** What a checkpoint says of the values of each file that its table has. */
  private def statisticsIn(path: String, version: Long): Seq[String] =
    checkpointAt(path, version)
      .where("add IS NOT NULL")
      .select("add.stats")
      .collect()
      .toSeq
      .map(_.getString(0))

  /**
   * The files of the log of the versions up to one dated at a moment, each a millisecond after
   * the one before it in the order that Delta lists them in, which is how they were written: two
   * of one moment are taken by Delta for a clock that went back, and kept for it.
   */
  private def datedBack(path: String, upTo: Long, to: Instant): Unit = {
    val log = directoryOf(path).resolve("_delta_log")
    logOf(path)
      .filter(name => Try(name.takeWhile(_ != '.').toLong).toOption.exists(_ <= upTo))
      .zipWithIndex
      .foreach { case (name, i) =>
        Files.setLastModifiedTime(log.resolve(name), FileTime.from(to.plusMillis(i.toLong)))
      }
    DeltaLog.clearCache()
  }
}

object DeltaErasureContractSpec {

  private val ChangeData = "delta.enableChangeDataFeed"
  private val Vectors = "delta.enableDeletionVectors"

  /** For how long a table keeps a file that a commit took away: a week unless it says. */
  private val KeepsFilesFor = "delta.deletedFileRetentionDuration"

  /** For how long a table keeps a commit in its log: thirty days unless it says. */
  private val KeepsLogFor = "delta.logRetentionDuration"

  /** The columns that a table keeps statistics of: its first 32 unless it says. */
  private val StatsColumns = "delta.dataSkippingStatsColumns"

  /** The loggers of Parquet's writer of records, which logs each value that it writes. */
  private val ParquetRecords = "org.apache.parquet.io."

  private val Source = "orders"

  /** What the key, a value and a column added later of every row start with, and nothing else. */
  private val PersonStart = "Prs4Kd9W"
  private val ValueStart = "Xq7Zv9Kp"
  private val LaterStart = "Lt8Rd3Mw"

  /** The key of a row, which is a text: a number would be in a log for a hundred reasons. */
  private def person(id: Int): String = f"$PersonStart-$id%04d"
  private def detail(id: Int): String = f"$ValueStart-$id%04d"

  /** What a row has that no other row has. */
  private def ofRow(id: Int): Seq[String] = Seq(person(id), detail(id))

  /**
   * How a value of the row 2 may be in a line: as it is, or as its bytes in base64, in
   * hexadecimal, or as the list of them that Java writes.
   */
  private val Forms: Seq[String] = ofRow(2).flatMap { text =>
    val bytes = text.getBytes(UTF_8)
    Seq(
      text,
      Base64.getEncoder.encodeToString(bytes.take(12)),
      bytes.map(byte => f"$byte%02x").mkString,
      bytes.map(byte => f"$byte%02X").mkString,
      bytes.mkString(", ")
    )
  }

  private def formIn(line: String): Option[String] = Forms.find(line.contains)

  /** The columns that a file says the least value of. */
  private def statisticsOf(stats: String): Set[String] =
    new com.fasterxml.jackson.databind.ObjectMapper()
      .readTree(stats)
      .path("minValues")
      .fieldNames()
      .asScala
      .toSet

  private def messagesOf(error: Throwable): Seq[String] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).take(8).map(_.getMessage).toSeq

  private def conditionsOf(error: Throwable): Seq[String] =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(8)
      .collect { case spark: SparkThrowable => spark.getCondition }
      .toSeq

  final private case class Commit(version: Long, actions: Seq[Action]) {
    private def info: Option[CommitInfo] = actions.collectFirst { case c: CommitInfo => c }
    def operation: Option[String] = info.map(_.operation)
    def added: Seq[AddFile] = actions.collect { case a: AddFile => a }
    def removed: Seq[RemoveFile] = actions.collect { case r: RemoveFile => r }
    def parameter(name: String): Option[String] = info.flatMap(_.operationParameters.get(name))
    def metric(name: String): Option[String] =
      info.flatMap(_.operationMetrics).flatMap(_.get(name))
    def userMetadata: Option[String] = info.flatMap(_.userMetadata)
    def parameters: Map[String, String] = info.map(_.operationParameters).getOrElse(Map.empty)
  }
}
