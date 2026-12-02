package lakehouse.ingestion.it.silver

import java.nio.file.Files
import java.time.Instant

import io.circe.Json
import lakehouse.ingestion.core.config.{EngineColumns, Secret, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{Batches, Leases, SourceStates}
import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.silver.SilverPlan.Rebuild
import lakehouse.ingestion.engine.silver.{MaskKey, SilverCursor, SilverPlan, SilverSequence}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.IngestionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * A run of a source into Silver, end to end (ADR-0028 §1, §2, §6, §9, §10, §11, §13): by the
 * service that runs a source into Bronze, on real tables through the coordinated LogStore, with
 * a real control plane. What it makes of Bronze, what it records, what the run after one that
 * died does, the rows that it sets apart, and what it refuses.
 */
final class SilverRebuildSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with IngestionSuite {

  private val thisKey = MaskKey.of(new Secret("k" * 32)).value
  private val anotherKey = MaskKey.of(new Secret("z" * 32)).value

  /** A source of files with a table of Silver, of what a case says of it. */
  private def orders(
      id: String = newSourceId().value,
      keys: String = "id",
      columns: String = "",
      rejected: String = "",
      bronzeTable: Option[String] = None
  ): Source = {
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
           |${if (rejected.isEmpty) "" else s"quality: { max_rejected_ratio: $rejected }"}
           |targets:
           |  bronze: { table: ${bronzeTable.getOrElse(s"bronze/${id.replace('.', '/')}")} }
           |  silver: { table: silver/${id.replace('.', '/')}, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  private val Masked = "email: { silver: { mask: hmac } }"

  /** A batch of Bronze of one file, and the version of the table that it is at. */
  private def toBronze(of: Source, file: String, text: String, at: Instant = anHourAgo): Long = {
    drop(of, file, text, at)
    val written = ingested(launch(of, service(at = at.plusSeconds(3600))))
    written.outputs.find(_.table == of.targets.bronze.table).value.version.value
  }

  /** One run of the source into Silver. */
  private def toSilver(
      of: Source,
      key: Option[MaskKey] = None,
      hooks: FaultHooks = FaultHooks.Off
  ): Outcome =
    service(hooks).run(SilverSequence.of(of, key, spark, lakeRoot, database), versionOf(of), None)

  private def silver(of: Source): TableLocation = locator.locate(of.targets.silver.value.table)

  private def silverQuarantine(of: Source): TableLocation =
    locator.locate(Quarantine.table(of.id, Layer.Silver))

  private def versionAt(table: TableLocation): Long =
    DeltaLog.forTable(spark, table.uri).update().version

  /** The rows of Silver of a source: the key, a value, the version of Bronze and the batch. */
  private def silverRows(of: Source, value: String = "amount"): Seq[(String, String, Long, Long)] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(s"${EngineColumns.SourceId} = '${of.id.value}'")
      .select("id", value, EngineColumns.BronzeVersion, EngineColumns.BatchSeq)
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), row.getLong(2), row.getLong(3)))
      .sorted

  private def app(of: Source): TxnAppId = TxnAppId.of(of.id, Layer.Silver)

  private def cursorOf(of: Source): Option[SilverCursor] =
    database
      .run(SourceStates.find(_, of.id, Layer.Silver))
      .flatMap(_.watermark)
      .map(SilverCursor.of(_).value)

  private def batch(of: Source, seq: Long): BatchRecord =
    database.run(Batches.find(_, BatchId(app(of), BatchSeq.of(seq).value))).value

  private def planOf(of: Source, seq: Long): SilverPlan = SilverPlan.of(batch(of, seq).plan).value

  private def statuses(of: Source): Seq[(Long, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT batch_seq::text, status FROM control.ingestion_batch " +
        "WHERE txn_app_id = ? ORDER BY batch_seq",
      app(of).value
    ).map(row => (row(0).toLong, row(1)))
  }

  /** A run of the source into Silver that dies at `point`, and whose lease then runs out. */
  private def dies(of: Source, at: FaultPoint, key: Option[MaskKey] = None): Unit = {
    intercept[Died](toSilver(of, key, hookAt(at)(_ => throw new Died)))
    database.run(Leases.find(_, LeaseKey.of(of.id, Layer.Silver))).flatMap(_.holder) should
      not be empty
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(of.id, Layer.Silver).value
      ) shouldBe 1: Unit
    }
  }

  private def failed(outcome: Outcome): Outcome.Failed = outcome match {
    case failed: Outcome.Failed => failed
    case other => fail(s"the run did not fail: $other")
  }

  // ---------------------------------------------------------------------------------------------
  // What a run makes of Bronze, and what it records
  // ---------------------------------------------------------------------------------------------

  test("a run into Silver makes one row for each key of what Bronze has, and moves its cursor") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    val second = toBronze(source, "b.csv", "id,amount\n2,21\n3,30\n", anHourAgo.plusSeconds(60))

    val done = ingested(toSilver(source))

    // The last image of each key, with the version of Bronze that brought it.
    silverRows(source) shouldBe
      Seq(("1", "10", first, 1L), ("2", "21", second, 1L), ("3", "30", second, 1L))
    DeltaLog.forTable(spark, silver(source).uri).update().metadata.partitionColumns shouldBe
      Seq(EngineColumns.SourceId)

    // What the run says: four rows of Bronze read, three written, by the commit of the table.
    done.batch shouldBe BatchId(app(source), BatchSeq.of(1).value)
    done.outputs shouldBe Vector(BatchOutput(source.targets.silver.value.table, Some(0L)))
    (done.counts.rowsRead, done.counts.rowsWritten, done.counts.rowsRejected) shouldBe
      ((Some(4L), Some(3L), Some(0L)))
    done.next shouldBe Outcome.Next.Ends

    // What the control plane has: the plan, the cursor, and what the batch read of Bronze.
    planOf(source, 1) shouldBe Rebuild(to = second, from = None, hmacKey = None)
    cursorOf(source).value shouldBe SilverCursor(second, None)
    val committed = batch(source, 1)
    (committed.layer, committed.status) shouldBe ((Layer.Silver, BatchStatus.Committed))
    committed.target.value shouldBe silver(source).uri
    committed.inputs.value shouldBe
      Json.obj("from" -> Json.fromLong(0), "to" -> Json.fromLong(second))
    val run = runOf(done.run)
    (run.start.layer, run.status, run.batch.map(_.value)) shouldBe
      ((Layer.Silver, RunStatus.Succeeded, Some(1L)))
    // And the sequence of Bronze of the source is as it was, with its own state.
    stateOf(source).value.lastCommitted.value shouldBe 2L
    database.run(Leases.find(_, LeaseKey.of(source.id, Layer.Silver))).value.holder shouldBe None
  }

  test("a sequence that is where Bronze is has nothing new, and a run of it has no batch") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))

    toSilver(source) shouldBe a[Outcome.NothingNew]

    statuses(source) shouldBe Seq((1L, "COMMITTED"))
    versionAt(silver(source)) shouldBe 0L
  }

  test("a source that Bronze has not read has no Silver to make, and no table is made") {
    val source = orders()

    toSilver(source) shouldBe a[Outcome.NothingNew]

    isThere(silver(source)) shouldBe false
    cursorOf(source) shouldBe None
  }

  test("a run after Bronze has more makes the rows of its source again, from its cursor") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))

    val second = toBronze(source, "b.csv", "id,amount\n2,21\n", anHourAgo.plusSeconds(60))
    val again = ingested(toSilver(source))

    silverRows(source) shouldBe Seq(("1", "10", first, 2L), ("2", "21", second, 2L))
    planOf(source, 2) shouldBe Rebuild(to = second, from = Some(first), hmacKey = None)
    cursorOf(source).value shouldBe SilverCursor(second, None)
    again.outputs shouldBe Vector(BatchOutput(source.targets.silver.value.table, Some(1L)))
    (again.counts.rowsRead, again.counts.rowsWritten) shouldBe ((Some(3L), Some(2L)))
    batch(source, 2).inputs.value shouldBe
      Json.obj("from" -> Json.fromLong(0), "to" -> Json.fromLong(second))
  }

  test("a column that Bronze takes after Silver was made is added to Silver by its next run") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    spark.read.format("delta").load(silver(source).uri).columns should not contain "note"

    // A file of the source with a column more: Bronze takes it, under its policy (add).
    val second = toBronze(source, "b.csv", "id,amount,note\n2,20,n\n", anHourAgo.plusSeconds(60))
    ingested(toSilver(source))

    silverRows(source, "note").map { case (id, note, version, _) =>
      (id, Option(note), version)
    } shouldBe
      Seq(("1", None, first), ("2", Some("n"), second))
    silverRows(source) shouldBe Seq(("1", "10", first, 2L), ("2", "20", second, 2L))
  }

  test("a batch with no changes is a commit of its table, which its cursor moves by") {
    // A table of Bronze that another source wrote, and that has no row of this one.
    val shared = s"bronze/shared/${newSourceId().value.replace('.', '_')}"
    val (silent, other) = (orders(bronzeTable = Some(shared)), orders(bronzeTable = Some(shared)))
    val head = toBronze(other, "a.csv", "id,amount\n1,70\n")

    val done = ingested(toSilver(silent))

    // The table is made, with the columns that its rows would have, and no row.
    silverRows(silent) shouldBe empty
    versionAt(silver(silent)) shouldBe 0L
    delta.lastVersion(silver(silent), app(silent)) shouldBe Some(1L)
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(0L), Some(0L)))
    done.outputs shouldBe Vector(BatchOutput(silent.targets.silver.value.table, Some(0L)))
    cursorOf(silent).value shouldBe SilverCursor(head, None)
  }

  // ---------------------------------------------------------------------------------------------
  // What a run into Bronze does for the Silver of its source
  // ---------------------------------------------------------------------------------------------

  private def changeDataOf(table: TableLocation): Option[String] =
    DeltaLog
      .forTable(spark, table.uri)
      .update()
      .metadata
      .configuration
      .get("delta.enableChangeDataFeed")

  test("the table of Bronze of a source with Silver has change data, and that of another none") {
    val withSilver = orders()
    val withNone = fileSource()
    drop(withSilver, "a.csv", "id,amount\n1,10\n")
    drop(withNone, "a.csv", "id,amount\n1,10\n")

    val made = ingested(launch(withSilver))
    ingested(launch(withNone))

    // Made with it, in the commit of its rows: nothing was turned on for a table that was.
    changeDataOf(bronze(withSilver)) shouldBe Some("true")
    made.changed shouldBe Outcome.TableChanged.Nothing
    changeDataOf(bronze(withNone)) shouldBe None
  }

  test("a source that is given a table of Silver has change data turned on by its next batch") {
    // The same source, before it had a table of Silver and after: nothing of what Bronze has
    // of it is broken by that.
    val id = newSourceId().value
    val before = fileSource(id = id)
    drop(before, "a.csv", "id,amount\n1,10\n")
    ingested(launch(before))
    changeDataOf(bronze(before)) shouldBe None

    val after = orders(id = id)
    bronze(after) shouldBe bronze(before)
    drop(after, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
    val turning = ingested(launch(after))

    // In a commit of its own before that of its rows, which its run says.
    changeDataOf(bronze(after)) shouldBe Some("true")
    turning.changed shouldBe
      Outcome.TableChanged(
        SchemaChange.Unchanged,
        typeWideningTurnedOn = false,
        changeDataTurnedOn = true
      )
    turning.outputs shouldBe Vector(BatchOutput(after.targets.bronze.table, Some(2L)))
    // Once: the batch after it is its rows alone.
    drop(after, "c.csv", "id,amount\n3,30\n", anHourAgo.plusSeconds(120))
    ingested(launch(after)).changed shouldBe Outcome.TableChanged.Nothing
    // And Silver is made of all that Bronze has, of before and after.
    ingested(toSilver(after))
    silverRows(after).map(_._1) shouldBe Seq("1", "2", "3")
  }

  // ---------------------------------------------------------------------------------------------
  // The run after one that died
  // ---------------------------------------------------------------------------------------------

  test("a batch that a run planned and did not write is run again by the next, as it was") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    dies(source, FaultPoint.AfterPlan)
    // Bronze goes on meanwhile: the batch that is planned reads what it was planned to read.
    toBronze(source, "b.csv", "id,amount\n1,11\n", anHourAgo.plusSeconds(60))

    val done = ingested(toSilver(source))

    done.batch.seq.value shouldBe 1L
    silverRows(source) shouldBe Seq(("1", "10", first, 1L))
    cursorOf(source).value shouldBe SilverCursor(first, None)
    // It was the plan of a run before: what Bronze has by now is the next run's to plan.
    done.next shouldBe Outcome.Next.Afresh
    statuses(source) shouldBe Seq((1L, "COMMITTED"))
  }

  test("a batch that a run wrote and did not commit is committed by the next, with nothing read") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    dies(source, FaultPoint.AfterSilverCommit)
    versionAt(silver(source)) shouldBe 0L
    cursorOf(source) shouldBe None

    val recovered = toSilver(source)

    recovered shouldBe a[Outcome.RolledForward]
    // Nothing more was written: the table is as the run that died left it.
    versionAt(silver(source)) shouldBe 0L
    silverRows(source) shouldBe Seq(("1", "10", first, 1L), ("2", "20", first, 1L))
    cursorOf(source).value shouldBe SilverCursor(first, None)
    val committed = batch(source, 1)
    committed.status shouldBe BatchStatus.Committed
    committed.outputs.value shouldBe
      Vector(BatchOutput(source.targets.silver.value.table, Some(0L)))
    committed.inputs.value shouldBe Json.obj(
      "from" -> Json.fromLong(0),
      "to" -> Json.fromLong(first)
    )
  }

  test("a run that dies at any point of a batch leaves its rows in Silver once") {
    val points = Seq(
      FaultPoint.AfterPlan,
      FaultPoint.AfterRead,
      FaultPoint.AfterCounts,
      FaultPoint.AfterQuarantineWrite,
      FaultPoint.AfterSilverCommit,
      FaultPoint.BeforeStateCommit
    )
    points.foreach { point =>
      withClue(s"dying at $point: ") {
        val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.5")
        val head = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,many\n")
        dies(source, point)

        toSilver(source) should (be(a[Outcome.Ingested]) or be(a[Outcome.RolledForward]))

        spark.read.format("delta").load(silver(source).uri).count() shouldBe 2L
        cursorOf(source).value shouldBe SilverCursor(head, None)
        statuses(source) shouldBe Seq((1L, "COMMITTED"))
        // The row set apart is in the quarantine once, whichever run put it there.
        spark.read.format("delta").load(silverQuarantine(source).uri).count() shouldBe 1L
        toSilver(source) shouldBe a[Outcome.NothingNew]
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The rows that Silver cannot take
  // ---------------------------------------------------------------------------------------------

  test("a row that Silver cannot take is in its quarantine, with the version that brought it") {
    val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.5")
    val head = toBronze(source, "a.csv", "id,amount\n1,10\n2,ten\n,30\n4,40\n5,50\n")

    val done = ingested(toSilver(source))

    (done.counts.rowsRead, done.counts.rowsWritten, done.counts.rowsRejected) shouldBe
      ((Some(5L), Some(3L), Some(2L)))
    spark.read.format("delta").load(silver(source).uri).count() shouldBe 3L
    // The quarantine of the layer, and not that of Bronze, which has none.
    isThere(quarantine(source)) shouldBe false
    val records = spark.read.format("delta").load(silverQuarantine(source).uri)
    records.columns.toSeq shouldBe Quarantine.Columns :+ Quarantine.BronzeVersion
    val kept = records
      .select(
        Quarantine.ErrorTypeColumn,
        Quarantine.ErrorDetail,
        Quarantine.BronzeVersion,
        Quarantine.BatchSeq,
        Quarantine.RunId,
        Quarantine.RawRecord
      )
      .collect()
      .toSeq
      .sortBy(_.getString(0))
    kept.map(row => (row.getString(0), row.getString(1), row.getLong(2), row.getLong(3))) shouldBe
      Seq(("failed_cast", "amount as int", head, 1L), ("missing_key", "id", head, 1L))
    kept.map(_.getString(4)).distinct shouldBe Seq(done.run.toString)
    kept.head.getString(5) should (include(""""id":"2"""") and include(""""amount":"ten""""))
    // Both tables are what the batch wrote, the quarantine first.
    done.outputs.map(_.table) shouldBe
      Vector(Quarantine.table(source.id, Layer.Silver), source.targets.silver.value.table)
  }

  test("more rows set apart than the source allows, and the batch is not committed") {
    val source = orders(columns = "amount: { silver: { type: int } }")
    toBronze(source, "a.csv", "id,amount\n1,10\n2,ten\n")

    val refused = failed(toSilver(source))

    refused.failure shouldBe FailureClass.Data
    refused.message should include("1 of the 2 records")
    refused.message should include("as rows of Bronze with a value that is no value of the type")
    refused.message should include("nothing of it was written to Silver: it stays planned")
    refused.message should include(silverQuarantine(source).uri)
    // The rows set apart are there to be looked at, and nothing of the batch is in its table.
    spark.read.format("delta").load(silverQuarantine(source).uri).count() shouldBe 1L
    isThere(silver(source)) shouldBe false
    statuses(source) shouldBe Seq((1L, "PLANNED"))
    cursorOf(source) shouldBe None
  }

  test("the share of rows set apart is of the rows of Bronze, and not of the keys that they are") {
    // Four rows of Bronze, three of one key and one that cannot be taken: a quarter of them.
    val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.3")
    toBronze(source, "a.csv", "id,amount\n1,10\n1,11\n1,12\n2,ten\n")

    val done = ingested(toSilver(source))

    (done.counts.rowsRead, done.counts.rowsWritten, done.counts.rowsRejected) shouldBe
      ((Some(4L), Some(1L), Some(1L)))
  }

  // ---------------------------------------------------------------------------------------------
  // The key of hmac
  // ---------------------------------------------------------------------------------------------

  test("a value under hmac is masked with the key of the run, whose fingerprint the state has") {
    val source = orders(columns = Masked)
    val head = toBronze(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")

    ingested(toSilver(source, Some(thisKey)))

    silverRows(source, value = "email") shouldBe
      Seq(("1", thisKey.token("ana@example.com"), head, 1L))
    planOf(source, 1).hmacKey shouldBe Some(thisKey.fingerprint)
    cursorOf(source).value shouldBe SilverCursor(head, Some(thisKey.fingerprint))
  }

  test("a run does not plan a batch with a key that is not the one that masked the rows") {
    val source = orders(columns = Masked)
    val first = toBronze(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    ingested(toSilver(source, Some(thisKey)))
    // Nothing new: nothing would be masked, and the run ends well with whatever key.
    toSilver(source, Some(anotherKey)) shouldBe a[Outcome.NothingNew]

    val second = toBronze(
      source,
      "b.csv",
      "id,amount,email\n2,20,luis@example.com\n",
      anHourAgo.plusSeconds(60)
    )
    val refused = failed(toSilver(source, Some(anotherKey)))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include("is not the one that masked the rows that Silver has")
    refused.message should include("Give the profile the key that it had")
    // Nothing was planned, and the rows are as they were.
    statuses(source) shouldBe Seq((1L, "COMMITTED"))
    silverRows(source, "email") shouldBe Seq(("1", thisKey.token("ana@example.com"), first, 1L))
    cursorOf(source).value shouldBe SilverCursor(first, Some(thisKey.fingerprint))

    // With the key of before, the run goes on.
    ingested(toSilver(source, Some(thisKey)))
    silverRows(source, "email") shouldBe Seq(
      ("1", thisKey.token("ana@example.com"), first, 2L),
      ("2", thisKey.token("luis@example.com"), second, 2L)
    )
  }

  test("a batch that is planned is not run again with another key than that of its plan") {
    val source = orders(columns = Masked)
    val head = toBronze(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    dies(source, FaultPoint.AfterPlan, Some(thisKey))

    val refused = failed(toSilver(source, Some(anotherKey)))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include("is not the one that masked the rows that Silver has")
    refused.message should include("the plan of the batch")
    statuses(source) shouldBe Seq((1L, "PLANNED"))
    isThere(silver(source)) shouldBe false

    ingested(toSilver(source, Some(thisKey)))
    silverRows(source, "email") shouldBe Seq(("1", thisKey.token("ana@example.com"), head, 1L))
  }

  test(
    "a batch that its table has is committed whatever the key, with the fingerprint of its plan"
  ) {
    val source = orders(columns = Masked)
    val first = toBronze(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    dies(source, FaultPoint.AfterSilverCommit, Some(thisKey))

    // The key that planned it is lost. Nothing is masked by a run that only commits it.
    toSilver(source, Some(anotherKey)) shouldBe a[Outcome.RolledForward]

    statuses(source) shouldBe Seq((1L, "COMMITTED"))
    silverRows(source, "email") shouldBe Seq(("1", thisKey.token("ana@example.com"), first, 1L))
    // The state says the key that masked the rows, and the next plan is held to it.
    cursorOf(source).value shouldBe SilverCursor(first, Some(thisKey.fingerprint))
    toBronze(source, "b.csv", "id,amount,email\n2,20,luis@example.com\n", anHourAgo.plusSeconds(60))
    failed(toSilver(source, Some(anotherKey))).failure shouldBe FailureClass.Permanent
    statuses(source) shouldBe Seq((1L, "COMMITTED"))
  }

  // ---------------------------------------------------------------------------------------------
  // A configuration that Silver cannot follow
  // ---------------------------------------------------------------------------------------------

  test("a run into Silver is refused for a change that Silver cannot follow, with its way on") {
    val source = orders(keys = "id")
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n1,11\n", anHourAgo.plusSeconds(60))

    // Another key: the rows that Silver has were made one for each `id`.
    val rekeyed = orders(id = source.id.value, keys = "id, amount")
    val refused = failed(toSilver(rekeyed))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include("changed in a way that what was ingested of it cannot follow")
    refused.message should include("keys of the source was")
    refused.message should include(
      "give the source that one, and run it again: it is the one way on"
    )
    refused.message should include("No command resets what Silver has of a source")
    refused.message should not include "reset-state"
    statuses(source) shouldBe Seq((1L, "COMMITTED"))
    silverRows(source) shouldBe Seq(("1", "10", first, 1L))

    // A run into Bronze is not refused for it: what Bronze has follows a key that changes.
    launch(rekeyed) shouldBe a[Outcome.NothingNew]
    // With the configuration that it had, Silver goes on.
    ingested(toSilver(source))
  }
}
