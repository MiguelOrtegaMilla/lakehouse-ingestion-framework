package lakehouse.ingestion.it.silver

import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.util.Try

import io.circe.Json
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.SchemaPolicy.OnTypeChange
import lakehouse.ingestion.core.config.{EngineColumns, RelativePath, SchemaPolicy, Source}
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, FailureClass, Layer, RunId, TxnAppId}
import lakehouse.ingestion.core.files.LandedFile
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.connector.{
  FileRegistry,
  PlanContext,
  ReadContext,
  ReadResult,
  SourceChangedException
}
import lakehouse.ingestion.engine.delta.{BatchWrite, Lake, TableShape}
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Unreadable}
import lakehouse.ingestion.engine.silver.{
  BronzeAsSource,
  BronzeRanges,
  BronzeVersions,
  SilverCursor,
  SilverPlan
}
import lakehouse.ingestion.it.ingestion.IngestionSuite
import lakehouse.ingestion.it.support.CapturedLogs
import lakehouse.ingestion.logstore.CommitContext
import org.apache.logging.log4j.Level
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.lit
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * The ranges of versions of Bronze that a sequence of Silver reads as change data (ADR-0028 §2),
 * on tables of Bronze that the writer of Bronze wrote: where a plan is a range and where it is a
 * rebuild that says why, held to what Delta itself reads; the changes that a range gives; and a
 * range that was planned and can no longer be read when its batch is run. Nothing of Silver is
 * written here.
 */
final class BronzeRangesSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with IngestionSuite {

  import BronzeRangesSpec._

  private lazy val lake = new Lake(lakeRoot, spark.sessionState.newHadoopConf())

  /** A source with a table of Silver, which may write the table of Bronze of another. */
  private def orders(table: Option[RelativePath] = None): Source = {
    val id = newSourceId().value
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: file, path: ${id.replace('.', '_')}, format: csv }
           |load: { mode: new_files }
           |keys: [id]
           |targets:
           |  bronze: { table: ${table.fold(s"bronze/${id.replace('.', '/')}")(_.value)} }
           |  silver: { table: silver/${id.replace('.', '/')} }
           |""".stripMargin
      )
      .value
      .value
  }

  /**
   * A batch of a source written to its table of Bronze, as the engine writes one: the version of
   * the commit of its rows.
   *
   * @param withSilver whether the source has a table of Silver when the batch is written: change
   *   data is turned on for its table, or not
   */
  private def toBronze(
      of: Source,
      seq: Long,
      rows: DataFrame,
      withSilver: Boolean = true,
      policy: SchemaPolicy = SchemaPolicy.Default
  ): Long = {
    val run = RunId.generate()
    val batch = BronzeBatch(
      run,
      of.id,
      BatchId(TxnAppId.of(of.id, Layer.Bronze), BatchSeq.of(seq).value),
      Now
    )
    new BronzeWriter(lake, delta, CommitContext.forRun(run.uuid))
      .write(
        bronze(of),
        batch,
        rows,
        policy,
        Map.empty,
        Vector.empty,
        changeData = withSilver
      ) match {
      case done: BatchWrite.Written => done.version
      case other => fail(s"the batch was not written: $other")
    }
  }

  private def rows(values: (String, String)*): DataFrame = {
    val session = spark
    import session.implicits._
    values.toDF("id", "amount")
  }

  private def typed(id: String, amount: String, as: String): DataFrame =
    spark.sql(s"SELECT '$id' AS id, CAST($amount AS $as) AS amount")

  private val widen = SchemaPolicy.Default.copy(onTypeChange = OnTypeChange.Widen)

  /** What the sequences of a source in Silver read. */
  private def reader(of: Source): BronzeAsSource =
    new BronzeAsSource(
      of,
      None,
      bronze(of),
      delta,
      new BronzeVersions(spark, database),
      new BronzeRanges(spark)
    )

  /** The plan of the next batch of a sequence whose cursor is `cursor`. */
  private def planned(of: Source, cursor: Long): SilverPlan =
    SilverPlan
      .of(
        reader(of)
          .plan(PlanContext(Now, Some(SilverCursor(cursor, None).json), NothingTaken))
          .value
      )
      .value

  private def kept(of: Source, plan: SilverPlan): ReadResult.Kept =
    reader(of).read(plan.json, ReadContext(spark)) match {
      case kept: ReadResult.Kept => kept
      case other => fail(s"a read of Bronze is kept, and this is $other")
    }

  /** The changes of a read: each key with its value and the version of Bronze of its image. */
  private def changesOf(read: ReadResult.Kept): Seq[(String, String, Long)] =
    read.rows
      .select("id", "amount", EngineColumns.BronzeVersion)
      .collect()
      .toSeq
      .map(row => (row.getString(0), String.valueOf(row.get(1)), row.getLong(2)))
      .sorted

  /** Whether Delta itself reads the versions of the table after `from` up to `to` as change data. */
  private def deltaReads(of: Source, from: Long, to: Long): Boolean =
    Try(new BronzeRanges(spark).changesOf(bronze(of), from, to).collect()).isSuccess

  /**
   * Days pass for the commits of the table of Bronze of a source, up to a version: Delta takes
   * the time of a version from the file of its commit.
   */
  private def agedUpTo(of: Source, days: Long, version: Long): Unit = {
    val log = Paths.get(java.net.URI.create(bronze(of).uri)).resolve("_delta_log")
    val then = FileTime.from(Instant.now().minus(days, ChronoUnit.DAYS))
    (0L to version).map(v => log.resolve(f"$v%020d.json")).filter(Files.exists(_)).foreach {
      commit => Files.setLastModifiedTime(commit, then)
    }
    DeltaLog.clearCache()
  }

  private def warnings(logged: Seq[CapturedLogs.Logged]): Seq[String] =
    logged.filter(_.level == Level.WARN).map(_.message)

  // ---------------------------------------------------------------------------------------------
  // A range
  // ---------------------------------------------------------------------------------------------

  test("a sequence behind Bronze plans the range from its cursor, and reads its changes") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10", "2" -> "20"))
    val second = toBronze(source, 2, rows("2" -> "21", "3" -> "30"))

    val plan = planned(source, cursor = first)
    plan shouldBe Range(first, second, None)
    deltaReads(source, first, second) shouldBe true
    // Its commit records the versions that it read: those after the cursor.
    reader(source).progress(plan.json).inputs.value shouldBe
      Json.obj("from" -> Json.fromLong(first + 1), "to" -> Json.fromLong(second))

    // The changes of its versions alone, each with the version of its commit.
    changesOf(kept(source, plan)) shouldBe Seq(("2", "21", second), ("3", "30", second))
  }

  test("a range of a table of fan-in has the changes of its source alone, and may have none") {
    val source = orders()
    val other = orders(table = Some(source.targets.bronze.table))
    val first = toBronze(source, 1, rows("1" -> "10"))
    val ofTheOther = toBronze(other, 1, rows("9" -> "90"))

    // The commits of the other source are versions of the table: a range, with no change.
    val none = planned(source, cursor = first)
    none shouldBe Range(first, ofTheOther, None)
    changesOf(kept(source, none)) shouldBe empty

    val second = toBronze(source, 2, rows("2" -> "20"))
    changesOf(kept(source, planned(source, cursor = first))) shouldBe Seq(("2", "20", second))
    changesOf(kept(other, planned(other, cursor = first))) shouldBe Seq(("9", "90", ofTheOther))
  }

  // ---------------------------------------------------------------------------------------------
  // A rebuild in place of a range, that says why
  // ---------------------------------------------------------------------------------------------

  test("a range from before change data was turned on is rebuilt; one from after it is read") {
    val source = orders()
    // Written while the source had no Silver: the table has no change data.
    val first = toBronze(source, 1, rows("1" -> "10"), withSilver = false)
    val second = toBronze(source, 2, rows("2" -> "20"), withSilver = false)
    // Its next batch turns it on, in a commit of its own, before its rows.
    val third = toBronze(source, 3, rows("3" -> "30"))
    third shouldBe second + 2

    planned(source, cursor = first) shouldBe
      Rebuild(third, Some(first), None, Some(Unreadable.ChangeDataNotOn))
    deltaReads(source, first, third) shouldBe false
    // The range that starts at the commit that turned it on is read.
    planned(source, cursor = second) shouldBe Range(second, third, None)
    deltaReads(source, second, third) shouldBe true
  }

  test(
    "a range within which a type was widened is rebuilt; one from the widened table on is read"
  ) {
    val source = orders()
    val first = toBronze(source, 1, typed("1", "10", "INT"), policy = widen)
    val second = toBronze(source, 2, typed("2", "20", "INT"), policy = widen)
    // Type widening is turned on in a commit of its own, before the rows that widen the column.
    val widened = toBronze(source, 3, typed("3", "70000000000", "BIGINT"), policy = widen)
    widened shouldBe second + 2

    Seq(first, second).foreach { cursor =>
      withClue(s"from $cursor: ") {
        planned(source, cursor) shouldBe
          Rebuild(widened, Some(cursor), None, Some(Unreadable.TypeChanged))
        deltaReads(source, cursor, widened) shouldBe false
      }
    }
    val after = toBronze(source, 4, typed("4", "40", "BIGINT"), policy = widen)
    planned(source, cursor = widened) shouldBe Range(widened, after, None)
    deltaReads(source, widened, after) shouldBe true
  }

  test("a range whose commits the log no longer keeps is rebuilt") {
    val source = orders()
    val versions = (1 to 4).map(n => toBronze(source, n.toLong, rows(n.toString -> s"${n}0")))

    // Forty days pass, which is more than the thirty that Delta keeps a commit for, and a
    // checkpoint is written, which is when it cleans a log up.
    val log = Paths.get(java.net.URI.create(bronze(source).uri)).resolve("_delta_log")
    def commitFile(version: Long) = log.resolve(f"$version%020d.json")
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    versions.foreach(version => Files.setLastModifiedTime(commitFile(version), fortyDaysAgo))
    val table = DeltaLog.forTable(spark, bronze(source).uri)
    table.checkpoint(table.update())
    Files.exists(commitFile(versions(1))) shouldBe false
    DeltaLog.clearCache()

    planned(source, cursor = versions.head) shouldBe
      Rebuild(versions.last, Some(versions.head), None, Some(Unreadable.LogCleaned))
    deltaReads(source, versions.head, versions.last) shouldBe false
  }

  test("a range from a version older than Bronze keeps the files of a version for is rebuilt") {
    val source = orders()
    val versions = (1 to 4).map(n => toBronze(source, n.toLong, rows(n.toString -> s"${n}0")))

    // Eight days pass for all but the last: Delta keeps the files of a version for seven, and
    // reads no version older than that but the last of the table (DeltaVacuumContractSpec).
    agedUpTo(source, days = 8, versions(2))
    planned(source, cursor = versions.head) shouldBe
      Rebuild(versions.last, Some(versions.head), None, Some(Unreadable.BeyondRetention))
    deltaReads(source, versions.head, versions.last) shouldBe false
    // From the last version, however old the ones before it are.
    planned(source, cursor = versions(2)) shouldBe Range(versions(2), versions.last, None)
    deltaReads(source, versions(2), versions.last) shouldBe true

    // Six days are within the seven.
    agedUpTo(source, days = 6, versions(2))
    planned(source, cursor = versions.head) shouldBe Range(versions.head, versions.last, None)
    deltaReads(source, versions.head, versions.last) shouldBe true

    // And a table that keeps them for longer, as it says, has eight days read.
    spark.sql(
      s"ALTER TABLE delta.`${bronze(source).uri}` " +
        s"SET TBLPROPERTIES ('$KeepsFilesFor' = 'interval 30 days')"
    )
    val said = head(source)
    agedUpTo(source, days = 8, versions.last)
    planned(source, cursor = versions.head) shouldBe Range(versions.head, said, None)
    deltaReads(source, versions.head, said) shouldBe true
  }

  test("change data that an operator set off has every batch rebuilt, and each run warns of it") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10"))
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(source).uri}` SET TBLPROPERTIES " +
          s"('${TableShape.ChangeDataProperty}' = 'false')"
      )
      .collect(): Unit
    val second = toBronze(source, 2, rows("2" -> "20"))

    // Two runs: each plans a rebuild, and says so.
    (1 to 2).foreach { run =>
      withClue(s"run $run: ") {
        val plan = planned(source, cursor = first)
        plan shouldBe Rebuild(second, Some(first), None, Some(Unreadable.ChangeDataOff))
        val (changes, logged) =
          CapturedLogs.of(classOf[BronzeAsSource])(changesOf(kept(source, plan)))
        changes shouldBe Seq(("1", "10", first), ("2", "20", second))
        val warned = warnings(logged)
        warned should have size 1
        warned.head should include(s"reads the table of Bronze of ${source.id}")
        warned.head should include("change data is set off for the table")
        warned.head should include(s"'${TableShape.ChangeDataProperty}' = 'true'")
      }
    }
    deltaReads(source, first, second) shouldBe false
  }

  test("a table with a column that change data names has every batch rebuilt, and each run warns") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10").withColumn("_commit_version", lit("x")))
    val second = toBronze(source, 2, rows("2" -> "20"))

    val plan = planned(source, cursor = first)
    plan shouldBe Rebuild(second, Some(first), None, Some(Unreadable.NamedColumn))
    val warned = warnings(CapturedLogs.of(classOf[BronzeAsSource])(kept(source, plan))._2)
    warned should have size 1
    warned.head should include("the column _commit_version")
    deltaReads(source, first, second) shouldBe false
  }

  // ---------------------------------------------------------------------------------------------
  // A range that was planned, and can no longer be read
  // ---------------------------------------------------------------------------------------------

  test("a range planned before a widening is not read after it: its batch is given up") {
    val source = orders()
    val first = toBronze(source, 1, typed("1", "10", "INT"), policy = widen)
    val second = toBronze(source, 2, typed("2", "20", "INT"), policy = widen)
    val plan = planned(source, cursor = first)
    plan shouldBe Range(first, second, None)

    // Bronze widens a column before the batch is run: Delta no longer reads the range.
    val widened = toBronze(source, 3, typed("3", "70000000000", "BIGINT"), policy = widen)
    deltaReads(source, first, second) shouldBe false

    val changed =
      intercept[SourceChangedException](reader(source).read(plan.json, ReadContext(spark)))
    changed.changed.map(_.item) shouldBe
      Seq(s"the versions ${first + 1} to $second of ${bronze(source).uri}")
    changed.changed.head.change should include("it was widened")
    // The next plan from the same cursor reads the table whole, and says why.
    planned(source, cursor = first) shouldBe
      Rebuild(widened, Some(first), None, Some(Unreadable.TypeChanged))
  }

  test("a range planned before its first version was that old is not read: its batch is given up") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10"))
    val second = toBronze(source, 2, rows("2" -> "20"))
    val plan = planned(source, cursor = first)
    plan shouldBe Range(first, second, None)

    // Bronze goes on, and the batch is run eight days after the versions that it reads.
    val third = toBronze(source, 3, rows("3" -> "30"))
    agedUpTo(source, days = 8, second)
    deltaReads(source, first, second) shouldBe false

    val changed =
      intercept[SourceChangedException](reader(source).read(plan.json, ReadContext(spark)))
    changed.changed.map(_.item) shouldBe
      Seq(s"the versions ${first + 1} to $second of ${bronze(source).uri}")
    changed.changed.head.change shouldBe Unreadable.BeyondRetention.text
    // What Delta refuses such a read with, were it to refuse it first, gives the batch up too.
    BronzeRanges.refused(
      intercept[Exception](new BronzeRanges(spark).changesOf(bronze(source), first, second))
    ) shouldBe true
    // The next plan from the same cursor reads the table whole, and says why.
    planned(source, cursor = first) shouldBe
      Rebuild(third, Some(first), None, Some(Unreadable.BeyondRetention))
  }

  test("a rebuild planned at a version that then becomes that old is not read: it is given up") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10"))
    val plan = SilverPlan.of(reader(source).plan(PlanContext(Now, None, NothingTaken)).value).value
    plan shouldBe Rebuild(first, None, None, None)

    val second = toBronze(source, 2, rows("2" -> "20"))
    agedUpTo(source, days = 8, first)
    val changed =
      intercept[SourceChangedException](reader(source).read(plan.json, ReadContext(spark)))
    changed.changed.map(_.item) shouldBe Seq(s"the version $first of ${bronze(source).uri}")
    changed.changed.head.change shouldBe Unreadable.BeyondRetention.text
    // As Delta refuses it; and where it does as the batch is written, which asks the table at
    // that version for the keys and the partitioning, the run tries the batch again, whose read
    // gives it up.
    val refusal = intercept[Exception] {
      spark.read.format("delta").option("versionAsOf", first).load(bronze(source).uri)
    }
    BronzeRanges.pastItsRetention(refusal) shouldBe true
    reader(source).failure(refusal).value.failure shouldBe FailureClass.Conflict
    // The next plan reads the table whole as it is.
    SilverPlan.of(reader(source).plan(PlanContext(Now, None, NothingTaken)).value).value shouldBe
      Rebuild(second, None, None, None)
  }

  test(
    "what Delta says of a range that it no longer reads, as the rows are written, is a conflict"
  ) {
    val source = orders()
    val first = toBronze(source, 1, typed("1", "10", "INT"), policy = widen)
    val second = toBronze(source, 2, typed("2", "20", "INT"), policy = widen)
    toBronze(source, 3, typed("3", "70000000000", "BIGINT"), policy = widen)

    // Its refusal, as Delta makes it.
    val refusal =
      intercept[Exception](
        new BronzeRanges(spark).changesOf(bronze(source), first, second).collect()
      )
    val failure = reader(source).failure(refusal).value
    failure.failure shouldBe FailureClass.Conflict
    failure.getMessage should include(bronze(source).uri)
    // Nothing else is said of: what Spark does not say is let through as it is.
    reader(source).failure(new IllegalStateException("something else")) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // The rows of a batch, counted of the log of the table before they are read
  // ---------------------------------------------------------------------------------------------

  private lazy val ranges = new BronzeRanges(spark)

  /** The document of the plan of the next batch of a sequence at `cursor`, or with none. */
  private def document(of: Source, cursor: Option[Long]): Json =
    reader(of).plan(PlanContext(Now, cursor.map(SilverCursor(_, None).json), NothingTaken)).value

  private def ofItsSource(of: Source): String = s"${EngineColumns.SourceId} = '${of.id.value}'"

  /** The rows of a source that a read of the versions after `from`, up to `to`, has. */
  private def readOf(of: Source, from: Long, to: Long): Long =
    ranges.changesOf(bronze(of), from, to).where(ofItsSource(of)).count()

  /** The rows of a source that a read of its table whole has, at a version. */
  private def wholeOf(of: Source, at: Long): Long =
    spark.read
      .format("delta")
      .option("versionAsOf", at)
      .load(bronze(of).uri)
      .where(ofItsSource(of))
      .count()

  private def head(of: Source): Long = DeltaLog.forTable(spark, bronze(of).uri).update().version

  test("the rows of a range are counted of its commits, and are those that its read has") {
    val source = orders()
    val other = orders(table = Some(source.targets.bronze.table))
    val first = toBronze(source, 1, rows("1" -> "10"))
    toBronze(source, 2, rows("2" -> "20", "3" -> "30"))
    // Of another source of the table; and of no batch, the rows that the table had, compacted.
    toBronze(other, 1, rows("7" -> "70", "8" -> "80", "9" -> "90"))
    DeltaTable.forPath(spark, bronze(source).uri).optimize().executeCompaction()
    val last = toBronze(source, 3, rows("4" -> "40", "5" -> "50", "6" -> "60"))
    val shape = delta.shapeOf(bronze(source)).value

    ranges.read(bronze(source), source.id, first, last, shape) shouldBe
      BronzeRanges.Read(None, Right(5L))
    readOf(source, first, last) shouldBe 5L
    ranges.read(bronze(source), other.id, first, last, shape).rows shouldBe Right(3L)
    readOf(other, first, last) shouldBe 3L

    // The plan of the batch says them, beside what it reads.
    val plan = document(source, Some(first))
    SilverPlan.of(plan).value shouldBe Range(first, last, None)
    SilverPlan.bronzeRowsOf(plan).value shouldBe Some(5L)
  }

  test("a range with a commit of no batch is not counted, and is planned as any other") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10", "2" -> "20"))
    toBronze(source, 2, rows("3" -> "30"))
    // An operator deletes a row: a commit that changes rows, and says nothing of a batch.
    DeltaTable.forPath(spark, bronze(source).uri).delete("id = '1'")
    val last = head(source)
    val shape = delta.shapeOf(bronze(source)).value

    val read = ranges.read(bronze(source), source.id, first, last, shape)
    read.unreadable shouldBe None
    read.rows.left.value shouldBe
      s"the version $last changes rows, and is the commit of no batch of the engine"

    val (plan, logged) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(
      document(source, Some(first))
    )
    SilverPlan.of(plan).value shouldBe Range(first, last, None)
    plan shouldBe Range(first, last, None).json
    logged.map(_.message).filter(_.contains("are not counted before it reads them")) should
      have size 1
    logged.map(_.message).mkString should include(s"the version $last changes rows")
  }

  test("a batch whose files do not say how many records they have is not counted") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10"))
    // A writer that keeps no statistics of its files, as a session may be told.
    val collect = "spark.databricks.delta.stats.collect"
    val before = spark.conf.getOption(collect)
    spark.conf.set(collect, "false")
    val last =
      try toBronze(source, 2, rows("2" -> "20"))
      finally before.fold(spark.conf.unset(collect))(spark.conf.set(collect, _))
    val why = s"the version $last has a file that does not say how many records it has"

    ranges
      .read(bronze(source), source.id, first, last, delta.shapeOf(bronze(source)).value)
      .rows shouldBe
      Left(why)
    ranges.rowsAt(bronze(source), source.id, last) shouldBe Left(why)
    // The table of before it is counted.
    ranges.rowsAt(bronze(source), source.id, first) shouldBe Right(1L)
    SilverPlan.bronzeRowsOf(document(source, None)).value shouldBe None
  }

  test("the rows of a rebuild are those of the files that may have a row of its source") {
    val source = orders()
    val other = orders(table = Some(source.targets.bronze.table))
    val first = toBronze(source, 1, rows("1" -> "10", "2" -> "20"))
    toBronze(other, 1, rows("7" -> "70", "8" -> "80", "9" -> "90"))
    val last = toBronze(source, 2, rows("3" -> "30"))

    // Each file is of one batch, and says the source of its rows: the count is the rows.
    ranges.rowsAt(bronze(source), source.id, last) shouldBe Right(3L)
    wholeOf(source, last) shouldBe 3L
    ranges.rowsAt(bronze(source), other.id, last) shouldBe Right(3L)
    wholeOf(other, last) shouldBe 3L
    // At a version of before, the files that the table had then.
    ranges.rowsAt(bronze(source), source.id, first) shouldBe Right(2L)
    ranges.rowsAt(bronze(source), other.id, first) shouldBe Right(0L)

    // The first plan of a source reads the table whole, and says its rows.
    val plan = document(source, None)
    SilverPlan.of(plan).value shouldBe Rebuild(last, None, None)
    SilverPlan.bronzeRowsOf(plan).value shouldBe Some(3L)

    // What an operator deleted is not counted, where the file is written again and where its
    // rows are marked as deleted in it.
    DeltaTable.forPath(spark, bronze(source).uri).delete("id = '2'")
    ranges.rowsAt(bronze(source), source.id, head(source)) shouldBe Right(2L)
    spark.sql(
      s"ALTER TABLE delta.`${bronze(source).uri}` " +
        "SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    DeltaTable.forPath(spark, bronze(source).uri).delete("id = '8'")
    val marked = head(source)
    DeltaLog
      .forTable(spark, bronze(source).uri)
      .update()
      .allFiles
      .collect()
      .count(_.deletionVector != null) shouldBe 1
    ranges.rowsAt(bronze(source), other.id, marked) shouldBe Right(2L)
    wholeOf(other, marked) shouldBe 2L
    ranges.rowsAt(bronze(source), source.id, marked) shouldBe Right(2L)
  }

  test("a table that says the source of a row of no file is counted whole, and never short") {
    // More columns than Delta keeps statistics of, before those of the engine.
    def wide(ids: String*): DataFrame =
      rows(ids.map(id => id -> "1"): _*)
        .selectExpr(Seq("id", "amount") ++ (1 to 40).map(n => s"'x' AS c$n"): _*)
    val source = orders()
    val other = orders(table = Some(source.targets.bronze.table))
    toBronze(source, 1, wide("1", "2"))
    val last = toBronze(other, 1, wide("7", "8", "9"))

    // No file says the least and the greatest source of its rows, and none is left out: the
    // rows of the other source are counted with its own.
    ranges.rowsAt(bronze(source), source.id, last) shouldBe Right(5L)
    wholeOf(source, last) shouldBe 2L
    ranges.rowsAt(bronze(source), other.id, last) shouldBe Right(5L)
    // A range is counted of its commits, which say their source: the rows, whatever the table.
    ranges
      .read(bronze(source), other.id, 0L, last, delta.shapeOf(bronze(source)).value)
      .rows shouldBe
      Right(3L)
  }
}

object BronzeRangesSpec {

  /** How long a table keeps the files of a version that it no longer has, as it says it. */
  private val KeepsFilesFor = "delta.deletedFileRetentionDuration"

  private val NothingTaken = new FileRegistry {
    override def processed(directory: RelativePath, names: Seq[String]): Set[LandedFile] =
      Set.empty
  }
}
