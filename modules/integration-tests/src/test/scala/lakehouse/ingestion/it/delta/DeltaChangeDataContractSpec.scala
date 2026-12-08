package lakehouse.ingestion.it.delta

import java.io.FileNotFoundException
import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit

import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.RecordingLogStore
import lakehouse.ingestion.it.logstore.RecordingLogStore.{commitVersion, kindOf, FileKind, Read}
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  Metadata,
  Protocol,
  SetTransaction
}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.functions.{col, input_file_name}
import org.apache.spark.sql.{DataFrame, Row}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 gives as the change data of a table that is only appended to: what a read of
 * a range of versions gives and what it reads to give it, how change data is turned on for a
 * table that is there, and which ranges are not read. The facts that the read of Bronze by
 * Silver is built on (ADR-0005 §5, ADR-0010 §4; discovery §17, P10; §20).
 *
 * These are characterisation tests, as those of `DeltaSchemaContractSpec` are: they test Delta,
 * and no code of the engine is in them. Each table is made as the engine makes one of Bronze, by
 * an append, and is appended to as `BatchWrite` appends, by a write of a `DataFrame`. What a
 * range that crosses a widening of a type gives is in `DeltaSchemaContractSpec`. An upgrade that
 * changes one of these facts fails here, with the name of the assumption that it breaks
 * (ADR-0014, upgrade procedure).
 *
 * The store under Delta is its own for `file://` with a journal (`RecordingLogStore`), which
 * says which commits a read read.
 */
final class DeltaChangeDataContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach {

  import DeltaChangeDataContractSpec._

  override protected def sparkConf: Map[String, String] = Map(
    "spark.delta.logStore.file.impl" -> classOf[RecordingLogStore].getName
  )

  override def beforeEach(): Unit = {
    super.beforeEach()
    RecordingLogStore.reset()
  }

  override def afterEach(): Unit =
    try RecordingLogStore.reset()
    finally super.afterEach()

  // ---------------------------------------------------------------------------------------------
  // What a range of versions gives, and what is read for it
  // ---------------------------------------------------------------------------------------------

  test("the change data of a table of appends is its rows, each with the version of its commit") {
    val path = made("rows", ChangeDataFeed -> "true") // version 0, with the row 1
    append(path, 2, 3) // 1
    append(path, 4) // 2

    val all = changes(path, 0L, None)
    all.columns.toSeq shouldBe Seq(
      "id",
      "v",
      "_change_type",
      "_commit_version",
      "_commit_timestamp"
    )
    changedIn(all) shouldBe Seq(1 -> 0L, 2 -> 1L, 3 -> 1L, 4 -> 2L)
    all.select("_change_type").distinct().collect().map(_.getString(0)).toSeq shouldBe Seq("insert")
    all.where(col("_commit_timestamp").isNull).count() shouldBe 0L

    // A range has both its ends.
    changedIn(changes(path, 1L, Some(1L))) shouldBe Seq(2 -> 1L, 3 -> 1L)
    changedIn(changes(path, 1L, Some(2L))) shouldBe Seq(2 -> 1L, 3 -> 1L, 4 -> 2L)
    changedIn(changes(path, 2L, Some(2L))) shouldBe Seq(4 -> 2L)
    // And is the same whatever is appended after it.
    append(path, 5)
    changedIn(changes(path, 1L, Some(2L))) shouldBe Seq(2 -> 1L, 3 -> 1L, 4 -> 2L)
  }

  test("an append to a table with change data writes no file of changes, and nothing else") {
    val path = made("no-file", ChangeDataFeed -> "true")
    append(path, 2, 3)
    append(path, 4)

    // What a table without change data has: a file of rows for each commit, and its log.
    commits(path).foreach { commit =>
      withClue(s"version ${commit.version}: ") {
        commit.added should not be empty
        commit.changeFiles shouldBe empty
      }
    }
    Files.exists(directoryOf(path).resolve("_change_data")) shouldBe false
    dataFilesOf(path) shouldBe commits(path).flatMap(_.added).sorted
  }

  test("a read of the changes of a range opens the files that its commits added, and no other") {
    val path = made("files-read", ChangeDataFeed -> "true")
    (2 to 6).foreach(id => append(path, id)) // the versions 1 to 5
    val added = commits(path).map(commit => commit.version -> commit.added).toMap

    // Each row says which file it was read from.
    val read = changes(path, 2L, Some(3L))
      .select(input_file_name())
      .distinct()
      .collect()
      .map(row => Paths.get(URI.create(row.getString(0))).getFileName.toString)
      .toSeq
      .sorted
    read shouldBe (added(2L) ++ added(3L)).sorted

    // And with every other file of the table gone, the range reads as it did.
    val away = Files.createDirectory(directoryOf(path).resolveSibling("files-read-away"))
    (added - 2L - 3L).values.flatten.foreach { file =>
      Files.move(directoryOf(path).resolve(file), away.resolve(file))
    }
    changedIn(changes(path, 2L, Some(3L))) shouldBe Seq(3 -> 2L, 4 -> 3L)
    // One that has a commit of those files does not.
    intercept[Exception](changes(path, 1L, Some(3L)).collect())
  }

  test("a read of the changes of a range reads the commits of the range from the log, alone") {
    val path = made("commits-read", ChangeDataFeed -> "true")
    (2 to 8).foreach(id => append(path, id)) // the versions 1 to 7
    // What this process knows of the table is its last version: nothing is read to know it.
    snapshot(path).version shouldBe 7L
    RecordingLogStore.clearJournal()

    changedIn(changes(path, 2L, Some(4L))) shouldBe Seq(3 -> 2L, 4 -> 3L, 5 -> 4L)

    // Not the ones before it, nor the ones after it up to the last of the table.
    commitsRead().distinct.sorted shouldBe Seq(2L, 3L, 4L)
  }

  // ---------------------------------------------------------------------------------------------
  // Change data turned on for a table that is there
  // ---------------------------------------------------------------------------------------------

  test("the option of a write turns change data on for the table that it makes, and no other") {
    val made = this.made("option-made", ChangeDataFeed -> "true")
    snapshot(made).metadata.configuration shouldBe Map(ChangeDataFeed -> "true")
    describe(snapshot(made).protocol) shouldBe WithChangeData

    val there = this.made("option-there")
    describe(snapshot(there).protocol) shouldBe Legacy
    idsOf(1).write
      .format("delta")
      .mode("append")
      .option(ChangeDataFeed, "true")
      .save(there)
    snapshot(there).metadata.configuration shouldBe empty
    describe(snapshot(there).protocol) shouldBe Legacy
    lastCommit(there).metadata shouldBe empty
  }

  test("ALTER TABLE turns change data on in one commit, of the protocol and of the metadata") {
    val path = made("turned-on")
    turnOn(path)

    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.metadata.map(_.configuration) shouldBe Seq(Map(ChangeDataFeed -> "true"))
    commit.protocols.map(describe) shouldBe Seq(WithChangeData)
    commit.added shouldBe empty

    // Set where it is set, the metadata is committed again, and no protocol.
    turnOn(path)
    val again = lastCommit(path)
    again.version shouldBe 2L
    again.metadata.map(_.configuration) shouldBe Seq(Map(ChangeDataFeed -> "true"))
    again.protocols shouldBe empty
  }

  test("change data and type widening are turned on for one table, in either order, alike") {
    val changeDataFirst = made("both-change-data-first", ChangeDataFeed -> "true")
    turnOnWidening(changeDataFirst)
    describe(snapshot(changeDataFirst).protocol) shouldBe WithBoth
    lastCommit(changeDataFirst).protocols.map(describe) shouldBe Seq(WithBoth)

    val wideningFirst = made("both-widening-first", TypeWidening -> "true")
    turnOn(wideningFirst)
    describe(snapshot(wideningFirst).protocol) shouldBe WithBoth
    lastCommit(wideningFirst).protocols.map(describe) shouldBe Seq(WithBoth)

    Seq(changeDataFirst, wideningFirst).foreach { path =>
      snapshot(path).metadata.configuration shouldBe
        Map(ChangeDataFeed -> "true", TypeWidening -> "true")
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The ranges that are not read
  // ---------------------------------------------------------------------------------------------

  test("the changes of a table are read from the version that turned them on, and not before") {
    val path = made("from-turned-on") // version 0
    append(path, 2) // 1
    turnOn(path) // 2
    append(path, 3) // 3
    append(path, 4) // 4

    // From the commit that turned it on, which has no row.
    changedIn(changes(path, 2L, None)) shouldBe Seq(3 -> 3L, 4 -> 4L)
    changedIn(changes(path, 2L, Some(2L))) shouldBe empty
    changedIn(changes(path, 3L, Some(4L))) shouldBe Seq(3 -> 3L, 4 -> 4L)

    // A range that starts before it is refused whole, and one that ends before it.
    Seq(1L -> None, 1L -> Some(3L), 0L -> Some(1L)).foreach { case (from, to) =>
      withClue(s"from $from to $to: ") {
        val refusal = intercept[Exception](changes(path, from, to).collect())
        conditionOf(refusal) shouldBe Some("DELTA_MISSING_CHANGE_DATA")
      }
    }
    // The rows of before are in the table, as those of after are.
    spark.read.format("delta").load(path).count() shouldBe 4L
  }

  test("a range whose commits the log does not keep is not read") {
    val path = made("cleaned-up", ChangeDataFeed -> "true")
    (2 to 5).foreach(id => append(path, id)) // the versions 1 to 4
    cleanUp(path, 0L to 4L)
    commitsOnDisk(path) shouldBe Seq(4L)
    // What this process knew of the table is let go: the state is read from the checkpoint.
    DeltaLog.clearCache()

    changedIn(changes(path, 4L, Some(4L))) shouldBe Seq(5 -> 4L)
    // A range that starts before the first commit that the log keeps is refused whole, as a
    // file that is not there, whatever of it the log keeps.
    Seq(0L -> Some(4L), 3L -> Some(4L), 1L -> Some(2L)).foreach { case (from, to) =>
      withClue(s"from $from to $to: ") {
        val refusal = intercept[Exception](changes(path, from, to).collect())
        refusal shouldBe a[FileNotFoundException]
        conditionOf(refusal) shouldBe Some("DELTA_LOG_FILE_NOT_FOUND")
      }
    }
    // The rows are in the table still.
    spark.read.format("delta").load(path).count() shouldBe 5L
  }

  // ---------------------------------------------------------------------------------------------
  // The commits of a range that are no append of rows
  // ---------------------------------------------------------------------------------------------

  test("a commit with no file gives no change, and is in the log with its transaction") {
    val path = made("no-rows", ChangeDataFeed -> "true") // version 0
    // An append of no rows under a transaction, which is a commit (DeltaAppendContractSpec).
    appendUnder(path, OrdersBronze -> 2L) // 1
    appendUnder(path, OrdersBronze -> 3L, 2) // 2

    changedIn(changes(path, 0L, None)) shouldBe Seq(1 -> 0L, 2 -> 2L)
    changedIn(changes(path, 1L, Some(1L))) shouldBe empty
    changedIn(changes(path, 1L, Some(2L))) shouldBe Seq(2 -> 2L)

    // What says that there was a batch at that version is the log of the table.
    val log = DeltaLog.forTable(spark, path).getChanges(1L).toSeq.map { case (version, actions) =>
      Commit(version, actions)
    }
    log.map(c => (c.version, c.transactions, c.added.size)) shouldBe Seq(
      (1L, Seq(OrdersBronze -> 2L), 0),
      (2L, Seq(OrdersBronze -> 3L), 1)
    )
  }

  test("a range with an OPTIMIZE in it gives the rows of its appends, of the files they added") {
    val path = made("compacted", ChangeDataFeed -> "true") // version 0, with the row 1
    append(path, 2) // 1
    append(path, 3) // 2
    compact(path) // 3
    append(path, 4) // 4
    val added = commits(path).map(commit => commit.version -> commit.added).toMap
    // The compaction wrote the rows of before it again, and the table has none of their files.
    added(3L) should have size 1
    val current = snapshot(path).allFiles.collect().map(_.path).toSet
    current.intersect((added(1L) ++ added(2L)).toSet) shouldBe empty

    // Each row once, with the version of the commit that appended it.
    changedIn(changes(path, 1L, Some(4L))) shouldBe Seq(2 -> 1L, 3 -> 2L, 4 -> 4L)
    // Read of the files that the appends added, which the table no longer has, and of none that
    // the compaction wrote.
    val read = changes(path, 1L, Some(4L))
      .select(input_file_name())
      .distinct()
      .collect()
      .map(row => Paths.get(URI.create(row.getString(0))).getFileName.toString)
      .toSeq
      .sorted
    read shouldBe (added(1L) ++ added(2L) ++ added(4L)).sorted
  }

  test("a range of an OPTIMIZE alone gives no change, and is read") {
    val path = made("compacted-alone", ChangeDataFeed -> "true") // version 0, with the row 1
    append(path, 2) // 1
    compact(path) // 2
    changedIn(changes(path, 2L, Some(2L))) shouldBe empty
    changedIn(changes(path, 1L, Some(2L))) shouldBe Seq(2 -> 1L)
  }

  test("a commit that changes a property of the table, or its protocol, cuts no range") {
    val path = made("properties", ChangeDataFeed -> "true") // version 0
    spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('lakehouse.x' = 'y')").collect() // 1
    append(path, 2) // 2
    // Type widening turned on, as the engine turns it on before the rows that widen a column.
    turnOnWidening(path) // 3
    append(path, 3) // 4

    changedIn(changes(path, 0L, None)) shouldBe Seq(1 -> 0L, 2 -> 2L, 3 -> 4L)
    changedIn(changes(path, 1L, Some(3L))) shouldBe Seq(2 -> 2L)
  }

  // ---------------------------------------------------------------------------------------------
  // A column added within a range
  // ---------------------------------------------------------------------------------------------

  test("a column added within a range is read with nothing in the rows of before it") {
    val path = made("column-added", ChangeDataFeed -> "true") // version 0
    append(path, 2) // 1
    appendWith(path, "SELECT 3 AS id, 'three' AS v, 'x' AS extra") // 2
    appendWith(path, "SELECT 4 AS id, 'four' AS v, 'y' AS extra") // 3

    val through = changes(path, 0L, None)
    through.columns.toSeq shouldBe
      Seq("id", "v", "extra", "_change_type", "_commit_version", "_commit_timestamp")
    extraIn(through) shouldBe Seq(1 -> None, 2 -> None, 3 -> Some("x"), 4 -> Some("y"))

    // A range that ends before the column was added has it too: a read has the schema of the
    // table as it is when it is made, and not the one of its range.
    val before = changes(path, 0L, Some(1L))
    before.columns.toSeq shouldBe through.columns.toSeq
    extraIn(before) shouldBe Seq(1 -> None, 2 -> None)
  }

  test("a field added within a struct, within a range, is read as a column added is") {
    val path = tablePath("field-added")
    def struct(id: Int, fields: String): DataFrame =
      spark.sql(s"SELECT $id AS id, named_struct($fields) AS s")
    struct(1, "'a', 'one'").write.format("delta").option(ChangeDataFeed, "true").save(path)
    struct(2, "'a', 'two', 'b', 'x'").write
      .format("delta")
      .mode("append")
      .option("mergeSchema", "true")
      .save(path)

    Seq(changes(path, 0L, None), changes(path, 0L, Some(0L))).foreach { read =>
      read.schema("s").dataType.sql shouldBe "STRUCT<a: STRING, b: STRING>"
    }
    changes(path, 0L, None)
      .select("id", "s.a", "s.b")
      .collect()
      .toSeq
      .map(row => (row.getInt(0), row.getString(1), Option(row.getString(2))))
      .sortBy(_._1) shouldBe Seq((1, "one", None), (2, "two", Some("x")))
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private var count = 0

  /** A table of its own, of the row 1, made by an append with the properties given. */
  private def made(name: String, properties: (String, String)*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    properties
      .foldLeft(idsOf(1).write.format("delta")) { case (w, (k, v)) => w.option(k, v) }
      .save(path)
    path
  }

  /** A row for each `id`, with a value of its own. */
  private def idsOf(ids: Int*): DataFrame = {
    val session = spark
    import session.implicits._
    ids.map(id => id -> s"value-$id").toDF("id", "v")
  }

  private def append(path: String, ids: Int*): Unit =
    idsOf(ids: _*).write.format("delta").mode("append").save(path)

  /** An append under a transaction, as a batch of Bronze is; of no rows, if it names none. */
  private def appendUnder(path: String, transaction: (String, Long), ids: Int*): Unit =
    idsOf(ids: _*).write
      .format("delta")
      .mode("append")
      .option("txnAppId", transaction._1)
      .option("txnVersion", transaction._2)
      .save(path)

  /** An append of the rows of a query, which may bring columns that the table does not have. */
  private def appendWith(path: String, query: String): Unit =
    spark.sql(query).write.format("delta").mode("append").option("mergeSchema", "true").save(path)

  /** An `OPTIMIZE` of the table, which writes its rows again in fewer files. */
  private def compact(path: String): Unit =
    DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit

  private def turnOn(path: String): Unit =
    spark
      .sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$ChangeDataFeed' = 'true')")
      .collect(): Unit

  private def turnOnWidening(path: String): Unit =
    spark
      .sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$TypeWidening' = 'true')")
      .collect(): Unit

  /** A batch read of the change data of a table, from a version, to one if it names one. */
  private def changes(path: String, from: Long, to: Option[Long]): DataFrame = {
    val reader =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", from)
    to.fold(reader)(reader.option("endingVersion", _)).load(path)
  }

  /** The `id` of each row of a read of change data with the version that it says, in order. */
  private def changedIn(read: DataFrame): Seq[(Int, Long)] =
    read
      .select("id", "_commit_version")
      .collect()
      .toSeq
      .map(row => row.getInt(0) -> row.getLong(1))
      .sorted

  private def extraIn(read: DataFrame): Seq[(Int, Option[String])] =
    read
      .select("id", "extra")
      .collect()
      .toSeq
      .map((row: Row) => row.getInt(0) -> Option(row.getString(1)))
      .sortBy(_._1)

  private def snapshot(path: String): Snapshot = DeltaLog.forTable(spark, path).update()

  private def commits(path: String): Seq[Commit] =
    DeltaLog.forTable(spark, path).getChanges(0L).toSeq.map { case (v, actions) =>
      Commit(v, actions)
    }

  private def lastCommit(path: String): Commit = commits(path).last

  /** The commits that Delta has read through its LogStore since the journal was cleared. */
  private def commitsRead(): Seq[Long] =
    RecordingLogStore.events.collect {
      case read: Read if kindOf(read.path) == FileKind.Commit => commitVersion(read.path)
    }

  private def directoryOf(path: String): Path = Paths.get(URI.create(path))

  /** The files of rows that a table has in its directory, by name. */
  private def dataFilesOf(path: String): Seq[String] = {
    val listed = Files.list(directoryOf(path))
    try
      listed
        .map[String](_.getFileName.toString)
        .filter(_.endsWith(".parquet"))
        .toArray(new Array[String](_))
        .toSeq
        .sorted
    finally listed.close()
  }

  private def commitFile(path: String, version: Long): Path =
    directoryOf(path).resolve("_delta_log").resolve(f"$version%020d.json")

  private def commitsOnDisk(path: String): Seq[Long] =
    (0L to snapshot(path).version).filter(version => Files.exists(commitFile(path, version)))

  /**
   * Forty days pass for the commits, which is more than the thirty that a log keeps them for,
   * and a checkpoint is written, which is when Delta cleans a log up.
   */
  private def cleanUp(path: String, versions: Seq[Long]): Unit = {
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    versions.foreach(version => Files.setLastModifiedTime(commitFile(path, version), fortyDaysAgo))
    val log = DeltaLog.forTable(spark, path)
    log.checkpoint(log.update())
  }
}

object DeltaChangeDataContractSpec {

  private val ChangeDataFeed = "delta.enableChangeDataFeed"
  private val TypeWidening = "delta.enableTypeWidening"

  /** The sequence of the batches of Bronze of a source, as the engine names it. */
  private val OrdersBronze = "shop.orders/bronze"

  private def conditionOf(error: Throwable): Option[String] = error match {
    case spark: SparkThrowable => Option(spark.getCondition)
    case _ => None
  }

  /** A protocol as the tests compare it. */
  final private case class ProtocolOf(
      reader: Int,
      writer: Int,
      readerFeatures: Option[Set[String]],
      writerFeatures: Option[Set[String]]
  )

  private def describe(protocol: Protocol): ProtocolOf =
    ProtocolOf(
      protocol.minReaderVersion,
      protocol.minWriterVersion,
      protocol.readerFeatures,
      protocol.writerFeatures
    )

  /** The protocol of a table that the engine makes: the versions of the first writers of Delta. */
  private val Legacy = ProtocolOf(1, 2, None, None)

  /**
   * The protocol of such a table with change data turned on: the features of a writer by name,
   * and the readers of the first version still.
   */
  private val WithChangeData =
    ProtocolOf(1, 7, None, Some(Set("appendOnly", "invariants", "changeDataFeed")))

  /** And with type widening too, which every reader has to know. */
  private val WithBoth = ProtocolOf(
    3,
    7,
    Some(Set("typeWidening")),
    Some(Set("appendOnly", "invariants", "changeDataFeed", "typeWidening"))
  )

  final private case class Commit(version: Long, actions: Seq[Action]) {
    def metadata: Seq[Metadata] = actions.collect { case m: Metadata => m }
    def protocols: Seq[Protocol] = actions.collect { case p: Protocol => p }
    def added: Seq[String] = actions.collect { case a: AddFile => a.path }
    def changeFiles: Seq[String] = actions.collect { case c: AddCDCFile => c.path }
    def transactions: Seq[(String, Long)] =
      actions.collect { case SetTransaction(app, version, _) => app -> version }
  }
}
