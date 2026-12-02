package lakehouse.ingestion.it.silver

import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.util.Try

import io.circe.Json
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
import lakehouse.ingestion.engine.delta.{BatchAppend, Lake, TableShape}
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
      case done: BatchAppend.Appended => done.version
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

  /**
   * What the sequences of a source in Silver read.
   *
   * @param ranges whether a range that can be read is planned as one, as it is from P10.7 d on,
   *   or as a rebuild from the cursor
   */
  private def reader(of: Source, ranges: Boolean = true): BronzeAsSource =
    new BronzeAsSource(
      of,
      None,
      bronze(of),
      delta,
      new BronzeVersions(spark, database),
      new BronzeRanges(spark),
      ranges
    )

  /** The plan of the next batch of a sequence whose cursor is `cursor`. */
  private def planned(of: Source, cursor: Long, ranges: Boolean = true): SilverPlan =
    SilverPlan
      .of(
        reader(of, ranges)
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

  test("until Silver merges a range, one that can be read is planned as a rebuild, with no why") {
    val source = orders()
    val first = toBronze(source, 1, rows("1" -> "10"))
    val second = toBronze(source, 2, rows("2" -> "20"))

    planned(source, cursor = first, ranges = false) shouldBe Rebuild(second, Some(first), None)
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
}

object BronzeRangesSpec {

  private val NothingTaken = new FileRegistry {
    override def processed(directory: RelativePath, names: Seq[String]): Set[LandedFile] =
      Set.empty
  }
}
