package lakehouse.ingestion.it.silver

import java.nio.file.{Files, Paths}
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.temporal.ChronoUnit

import io.circe.Json
import lakehouse.ingestion.core.config.{EngineColumns, Secret, Source}
import lakehouse.ingestion.core.control.{FailureClass, RunId}
import lakehouse.ingestion.core.files.LandedFile
import lakehouse.ingestion.core.config.RelativePath
import lakehouse.ingestion.engine.connector.{FileRegistry, PlanContext, ReadContext, ReadResult}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.SilverPlan.Rebuild
import lakehouse.ingestion.engine.silver.{
  BronzeAsSource,
  BronzeRanges,
  BronzeVersions,
  MaskKey,
  SilverCursor,
  SilverPlan
}
import lakehouse.ingestion.it.ingestion.IngestionSuite
import lakehouse.ingestion.it.support.CapturedLogs
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.lit
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * What the sequences of a source in Silver read (ADR-0028 §2, §3, §11, §13), on tables of
 * Bronze that runs of the engine wrote, with their control plane: the plan of a batch, the
 * changes that its read gives, the version of Bronze of each, and what is refused before a row
 * is read. Nothing of Silver is written here.
 */
final class BronzeAsSourceSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with IngestionSuite {

  import BronzeAsSourceSpec._

  private val thisKey = MaskKey.of(new Secret("k" * 32)).value
  private val anotherKey = MaskKey.of(new Secret("z" * 32)).value

  /** A source of files with a table of Silver, of what a case says of it. */
  private def orders(
      columns: String = "",
      keys: String = "id",
      table: Option[String] = None
  ): Source = {
    val id = newSourceId().value
    val directory = id.replace('.', '_')
    Files.createDirectories(landingDirectory.resolve(directory))
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: file, path: $directory, format: csv }
           |load: { mode: new_files }
           |keys: [$keys]
           |${if (columns.isEmpty) "" else s"columns: { $columns }"}
           |targets:
           |  bronze: { table: ${table.getOrElse(s"bronze/${id.replace('.', '/')}")} }
           |  silver: { table: silver/${id.replace('.', '/')} }
           |""".stripMargin
      )
      .value
      .value
  }

  private val Masked = "email: { silver: { mask: hmac } }"

  private def reader(of: Source, key: Option[MaskKey]): BronzeAsSource =
    new BronzeAsSource(
      of,
      key,
      bronze(of),
      delta,
      new BronzeVersions(spark, database),
      new BronzeRanges(spark)
    )

  private def planned(of: Source, state: Option[SilverCursor], key: Option[MaskKey] = None) =
    reader(of, key).plan(PlanContext(Now, state.map(_.json), NothingTaken))

  private def kept(of: Source, plan: Json, key: Option[MaskKey] = None): ReadResult.Kept =
    reader(of, key).read(plan, ReadContext(spark)) match {
      case kept: ReadResult.Kept => kept
      case other => fail(s"a read of Bronze is kept, and this is $other")
    }

  /** The changes of a read: each key with its value and the version of Bronze of its image. */
  private def changesOf(read: ReadResult.Kept): Seq[(String, String, Long)] =
    read.rows
      .select("id", "amount", EngineColumns.BronzeVersion)
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), row.getLong(2)))
      .sorted

  private def versionOfBatch(of: Source, file: String, text: String, at: Instant): Long = {
    drop(of, file, text, at)
    val written = ingested(launch(of, service(at = at.plusSeconds(3600))))
    written.outputs.find(_.table == of.targets.bronze.table).value.version.value
  }

  private def refusal(body: => Any): RunFailedException = intercept[RunFailedException](body)

  // ---------------------------------------------------------------------------------------------
  // The plan of a batch
  // ---------------------------------------------------------------------------------------------

  test("a source that Bronze has not read has no table to make Silver of, and no batch") {
    planned(orders(), state = None) shouldBe None
  }

  test("the first plan is a rebuild to the last version of Bronze, with no cursor") {
    val source = orders()
    val first = versionOfBatch(source, "a.csv", "id,amount\n1,10\n", anHourAgo)
    val second = versionOfBatch(source, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
    second should be > first

    SilverPlan.of(planned(source, state = None).value).value shouldBe
      Rebuild(to = second, from = None, hmacKey = None)
  }

  test("a sequence at the last version of Bronze has nothing new; one behind it plans from there") {
    val source = orders()
    val first = versionOfBatch(source, "a.csv", "id,amount\n1,10\n", anHourAgo)

    planned(source, Some(SilverCursor(first, None))) shouldBe None

    val second = versionOfBatch(source, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
    // The range of the versions after its cursor (`BronzeRangesSpec` has what is read of one).
    SilverPlan.of(planned(source, Some(SilverCursor(first, None))).value).value shouldBe
      SilverPlan.Range(from = first, to = second, hmacKey = None)
  }

  test("a plan has the fingerprint of the key that masks its rows, and its commit records it") {
    val source = orders(columns = Masked)
    val head = versionOfBatch(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n", anHourAgo)

    val plan = planned(source, state = None, key = Some(thisKey)).value
    SilverPlan.of(plan).value shouldBe Rebuild(head, None, Some(thisKey.fingerprint))

    val progress = reader(source, Some(thisKey)).progress(plan)
    SilverCursor.of(progress.watermark.value).value shouldBe
      SilverCursor(head, Some(thisKey.fingerprint))
    progress.files shouldBe None
    // What the batch reads of Bronze, for the record of the batch: the table whole.
    progress.inputs.value shouldBe
      Json.obj("from" -> Json.fromLong(0), "to" -> Json.fromLong(head))
  }

  test("a batch is not planned with a key that is not the one of the state of its sequence") {
    val source = orders(columns = Masked)
    val first = versionOfBatch(source, "a.csv", "id,amount,email\n1,10,a@example.com\n", anHourAgo)
    val state = Some(SilverCursor(first, Some(thisKey.fingerprint)))

    // Nothing new: nothing is masked, and the run ends well whatever its key.
    planned(source, state, Some(anotherKey)) shouldBe None

    versionOfBatch(
      source,
      "b.csv",
      "id,amount,email\n2,20,b@example.com\n",
      anHourAgo.plusSeconds(60)
    )
    val refused = refusal(planned(source, state, Some(anotherKey)))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("is not the one that masked the rows that Silver has")
    refused.getMessage should include(s"starts with ${anotherKey.fingerprint.take(12)}")
    refused.getMessage should include(s"has ${thisKey.fingerprint.take(12)}")
    refused.getMessage should include("Nothing was planned, read or written")
    refused.getMessage should include("Give the profile the key that it had")
    // Neither key is in what is said, nor a fingerprint whole.
    refused.getMessage should not include ("k" * 32)
    refused.getMessage should not include ("z" * 32)
    refused.getMessage should not include thisKey.fingerprint

    // With the key that masked them, it is planned.
    planned(source, state, Some(thisKey)) should not be empty
  }

  test("a cursor past the last version of Bronze is of another table, and plans nothing") {
    val source = orders()
    val head = versionOfBatch(source, "a.csv", "id,amount\n1,10\n", anHourAgo)

    val refused = refusal(planned(source, Some(SilverCursor(head + 5, None))))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include(s"up to the version ${head + 5}")
    refused.getMessage should include(s"is at the version $head")
  }

  // ---------------------------------------------------------------------------------------------
  // The read of a batch
  // ---------------------------------------------------------------------------------------------

  test("a read gives the last change of each key, with the version of Bronze of its image") {
    val source = orders()
    val first = versionOfBatch(source, "a.csv", "id,amount\n1,10\n2,20\n", anHourAgo)
    val second =
      versionOfBatch(source, "b.csv", "id,amount\n2,21\n3,30\n", anHourAgo.plusSeconds(60))

    val read = kept(source, planned(source, state = None).value)

    // The key 2 has two images: the one of the later commit is its change.
    changesOf(read) shouldBe Seq(("1", "10", first), ("2", "21", second), ("3", "30", second))
    read.counts.value.apply() shouldBe ReadResult.Counted(read = 4, rows = 3, unparsed = 0)
    read.unparsed.value.count() shouldBe 0
    // The columns that a change has, and none that Bronze adds to a row.
    read.rows.columns.toSeq shouldBe Seq(
      "id",
      "amount",
      EngineColumns.SourceId,
      EngineColumns.SourceOrder,
      EngineColumns.BronzeVersion,
      EngineColumns.IsDeleted
    )
  }

  test("a read is of the version of its plan, whatever the table has by then") {
    val source = orders()
    val first = versionOfBatch(source, "a.csv", "id,amount\n1,10\n", anHourAgo)
    val plan = planned(source, state = None).value

    versionOfBatch(source, "b.csv", "id,amount\n1,11\n2,20\n", anHourAgo.plusSeconds(60))

    changesOf(kept(source, plan)) shouldBe Seq(("1", "10", first))
  }

  test("a read is of the rows of its source, in a table of Bronze that another writes too") {
    val shared = s"bronze/shared/${newSourceId().value.replace('.', '_')}"
    val (one, other) = (orders(table = Some(shared)), orders(table = Some(shared)))
    val ofOne = versionOfBatch(one, "a.csv", "id,amount\n1,10\n", anHourAgo)
    val ofTheOther = versionOfBatch(other, "a.csv", "id,amount\n1,70\n9,90\n", anHourAgo)
    ofTheOther should be > ofOne

    // The plan is to the last version of the table, which the other source wrote.
    val plan = planned(one, state = None).value
    SilverPlan.of(plan).value.to shouldBe ofTheOther
    changesOf(kept(one, plan)) shouldBe Seq(("1", "10", ofOne))
    changesOf(kept(other, planned(other, state = None).value)) shouldBe
      Seq(("1", "70", ofTheOther), ("9", "90", ofTheOther))
  }

  test("the version of an image whose commit the log no longer keeps is the one of its record") {
    val source = orders()
    val versions = (1 to 4).map { n =>
      versionOfBatch(source, s"f$n.csv", s"id,amount\n$n,${n}0\n", anHourAgo.plusSeconds(n * 60L))
    }
    val before = changesOf(kept(source, planned(source, state = None).value))
    before shouldBe (1 to 4).map(n => (n.toString, s"${n}0", versions(n - 1)))

    // Forty days pass, which is more than the thirty that Delta keeps a commit for, and a
    // checkpoint is written, which is when it cleans a log up.
    val log = Paths.get(java.net.URI.create(bronze(source).uri)).resolve("_delta_log")
    def commitFile(version: Long) = log.resolve(f"$version%020d.json")
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    versions.foreach(version => Files.setLastModifiedTime(commitFile(version), fortyDaysAgo))
    val delta = DeltaLog.forTable(spark, bronze(source).uri)
    delta.checkpoint(delta.update())
    versions.count(version => Files.exists(commitFile(version))) should be < versions.size
    DeltaLog.clearCache()

    // Every image has the version that it had: by the log where it keeps the commit, and by
    // what its batch recorded where it does not.
    changesOf(kept(source, planned(source, state = None).value)) shouldBe before
  }

  test("a row of a run that nothing knows is before any other of its key, counted, and warned of") {
    val source = orders()
    // The first commit of the table: its rows are of the version 0.
    val first = versionOfBatch(source, "a.csv", "id,amount\n1,10\n2,20\n", anHourAgo)
    first shouldBe 0L
    // A writer that is not the engine: rows of the source that say a run of nobody's, in a
    // commit that says nothing of a batch.
    val ofTheEngine = spark.read.format("delta").load(bronze(source).uri).where("id = '1'")
    val stranger = lit(RunId.generate().toString)
    ofTheEngine
      .withColumn("amount", lit("99"))
      .unionByName(ofTheEngine.withColumn("id", lit("7")).withColumn("amount", lit("70")))
      .withColumn(EngineColumns.RunId, stranger)
      .write
      .format("delta")
      .mode("append")
      .save(bronze(source).uri)

    val plan = planned(source, state = None).value
    val ((changes, counted), logged) = CapturedLogs.of(classOf[BronzeAsSource]) {
      val read = kept(source, plan)
      (changesOf(read), read.counts.value.apply())
    }

    // The image of the engine is the change of its key, of the first version as it is: the one
    // of no version is before it. A key with no other image has that one, as of the first.
    changes shouldBe Seq(("1", "10", 0L), ("2", "20", 0L), ("7", "70", 0L))
    counted shouldBe ReadResult.Counted(read = 4, rows = 3, unparsed = 0)
    val warned = logged.filter(_.level == Level.WARN).map(_.message)
    warned should have size 1
    warned.head should include(s"2 rows of ${source.id} in its table of Bronze were written by")
    warned.head should include("neither the log of the table nor the control plane knows")
    warned.head should include("the version before any (0)")

    // A table whose rows are all of runs that are known warns of nothing.
    val known = orders()
    versionOfBatch(known, "a.csv", "id,amount\n1,10\n", anHourAgo)
    CapturedLogs
      .of(classOf[BronzeAsSource]) {
        kept(known, planned(known, state = None).value).counts.value.apply()
      }
      ._2
      .filter(_.level == Level.WARN) shouldBe empty
  }

  test("a value under hmac is the text that the key of the run gives it") {
    val source = orders(columns = Masked)
    versionOfBatch(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n", anHourAgo)

    val read = kept(source, planned(source, None, Some(thisKey)).value, Some(thisKey))

    read.rows.select("email").collect().map(_.getString(0)).toSeq shouldBe
      Seq(thisKey.token("ana@example.com"))
  }

  // ---------------------------------------------------------------------------------------------
  // What a read sets apart
  // ---------------------------------------------------------------------------------------------

  test("a row that Silver cannot take is a record of its quarantine: the row of Bronze, as text") {
    val source = orders(columns = "amount: { silver: { type: int } }")
    val head = versionOfBatch(
      source,
      "a.csv",
      "id,amount\n1,10\n2,ten\n,30\n",
      anHourAgo
    )

    val read = kept(source, planned(source, state = None).value)

    typedChangesOf(read) shouldBe Seq(("1", 10))
    read.counts.value.apply() shouldBe ReadResult.Counted(read = 3, rows = 1, unparsed = 2)
    val apart = read.unparsed.value
    apart.columns.toSeq shouldBe Seq(
      EngineColumns.SourceFile,
      EngineColumns.BronzeVersion,
      ReadResult.ErrorType,
      ReadResult.ErrorDetail,
      ReadResult.Record
    )
    val records = apart
      .collect()
      .toSeq
      .map(row => (row.getString(2), row.getString(3), row.getLong(1), row.getString(4)))
      .sortBy(_._1)
    records.map(record => (record._1, record._2, record._3)) shouldBe Seq(
      ("failed_cast", "amount as int", head),
      ("missing_key", "id", head)
    )
    // The row of Bronze whole, as the engine writes a row as text: what it has nothing in is
    // left out, and what the engine said of the row is there.
    records.head._4 should (include(""""id":"2"""") and include(""""amount":"ten""""))
    records.head._4 should include(s""""${EngineColumns.BatchSeq}":1""")
    records.last._4 should (include(""""amount":"30"""") and not include """"id":""")
    apart.select(EngineColumns.SourceFile).collect().map(_.getString(0)).foreach { file =>
      file should endWith("a.csv")
    }
  }

  private def typedChangesOf(read: ReadResult.Kept): Seq[(String, Int)] =
    read.rows.select("id", "amount").collect().toSeq.map(row => (row.getString(0), row.getInt(1)))

  // ---------------------------------------------------------------------------------------------
  // What is refused before a row is read
  // ---------------------------------------------------------------------------------------------

  test("a batch is run by the key that its plan has, and committed by a run with any") {
    val source = orders(columns = Masked)
    val head = versionOfBatch(source, "a.csv", "id,amount,email\n1,10,a@example.com\n", anHourAgo)
    val plan = planned(source, None, Some(thisKey)).value

    val refused = refusal(kept(source, plan, Some(anotherKey)))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("is not the one that masked the rows that Silver has")
    refused.getMessage should include("the plan of the batch")
    refused.getMessage should include(s"has ${thisKey.fingerprint.take(12)}")
    refused.getMessage should include("Nothing was read or written")
    refused.getMessage should not include thisKey.fingerprint

    // What its commit records is said of the plan alone: a batch that its table has is
    // committed by a run with another key, and the state has the fingerprint of the plan.
    val progress = reader(source, Some(anotherKey)).progress(plan)
    SilverCursor.of(progress.watermark.value).value shouldBe
      SilverCursor(head, Some(thisKey.fingerprint))
  }

  test("a table of Bronze that the configuration does not make into Silver is refused") {
    val source =
      orders(keys = "id, line", columns = "amount: { silver: { type: int, mask: hmac } }")
    versionOfBatch(source, "a.csv", "id,amount\n1,10\n", anHourAgo)
    val plan = planned(source, None, Some(thisKey)).value

    val refused = refusal(kept(source, plan, Some(thisKey)))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("Silver is not made of what Bronze has")
    // Every reason at once: a key that Bronze does not have.
    refused.getMessage should include("keys: line is no column")
    refused.getMessage should include("Nothing was read or written")
  }

  test("a source with a column under hmac is not read with no key") {
    an[IllegalArgumentException] should be thrownBy reader(orders(columns = Masked), key = None)
  }
}

object BronzeAsSourceSpec {

  private val NothingTaken = new FileRegistry {
    override def processed(directory: RelativePath, names: Seq[String]): Set[LandedFile] =
      Set.empty
  }
}
