package lakehouse.ingestion.it.silver

import io.circe.Json
import lakehouse.ingestion.core.config.{EngineColumns, Secret, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.silver.SilverPlan.Rebuild
import lakehouse.ingestion.engine.silver.{MaskKey, SilverCursor}
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A run of a source into Silver, end to end (ADR-0028 §1, §2, §6, §9, §10, §11, §13): by the
 * service that runs a source into Bronze, on real tables through the coordinated LogStore, with
 * a real control plane. What it makes of Bronze, what it records, what the run after one that
 * died does, the rows that it sets apart, and what it refuses.
 */
final class SilverRebuildSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private val thisKey = MaskKey.of(new Secret("k" * 32)).value
  private val anotherKey = MaskKey.of(new Secret("z" * 32)).value

  private val Masked = "email: { silver: { mask: hmac } }"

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

  test("a table of Bronze made for a batch that is not in it has no row to make Silver of") {
    // The table of Bronze is made before anything else of its first batch (ADR-0037 §4), and a
    // run that dies there leaves it with no batch and no row.
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n")
    intercept[Died](
      launch(source, service(hookAt(FaultPoint.AfterTableMade)(_ => throw new Died)))
    )
    expire(source)
    nothingWrittenTo(source) shouldBe true
    val made = versionAt(bronze(source))

    // To Silver it is a table of Bronze with no row of its source: a batch of no rows, which
    // its cursor moves by.
    val done = ingested(toSilver(source))
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(0L), Some(0L)))
    silverRows(source) shouldBe empty
    cursorOf(source).value shouldBe SilverCursor(made, None)

    // The batch of Bronze is then written by the next run of its source, after the version
    // that Silver read up to, and Silver reads it as what came since.
    val rows =
      ingested(launch(source)).outputs
        .find(_.table == source.targets.bronze.table)
        .value
        .version
        .value
    rows should be > made
    ingested(toSilver(source))
    silverRows(source).map(row => (row._1, row._2, row._3)) shouldBe Seq(("1", "10", rows))
    cursorOf(source).value shouldBe SilverCursor(rows, None)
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

    // In a commit of its own before that of its rows, which its run says. And one more before
    // them: the source has a key now, which the table is told that it keeps statistics of
    // (ADR-0035).
    changeDataOf(bronze(after)) shouldBe Some("true")
    turning.changed shouldBe
      Outcome.TableChanged(
        SchemaChange.Unchanged,
        typeWideningTurnedOn = false,
        changeDataTurnedOn = true
      )
    turning.outputs shouldBe Vector(inBronze(after, 2))
    batchOf(turning.batch).tableChanges.value.map(_.change) shouldBe
      Vector(TableChange.ChangeData, TableChange.Statistics)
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
    // The other way on, with no batch planned: a reset of the state of the source in Silver.
    refused.message should include(
      "to mask every row of the source with the key of now, reset the state of the source in " +
        "Silver (reset-state --layer silver)"
    )
    refused.message should not include "abandon-batch"
    // Nothing was planned, and the rows are as they were.
    statuses(source) shouldBe Seq((1L, "COMMITTED"))
    silverRows(source, "email") shouldBe Seq(("1", thisKey.token("ana@example.com"), first, 1L))
    cursorOf(source).value shouldBe SilverCursor(first, Some(thisKey.fingerprint))

    // With the key of before, the run goes on: the range after its cursor, masked as the rows
    // that the table has.
    ingested(toSilver(source, Some(thisKey)))
    silverRows(source, "email") shouldBe Seq(
      ("1", thisKey.token("ana@example.com"), first, 1L),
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
    // The other way on, with a batch planned: given up first, and the state reset after.
    refused.message should include(
      "give up the batch that is planned (abandon-batch --layer silver, with its number) and " +
        "then reset the state of the source in Silver (reset-state --layer silver)"
    )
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
    refused.message should include("give the source that one, and run it again. To go on")
    // The other way on: a reset of the state of the source in Silver, after a batch that is
    // planned is given up.
    refused.message should include(
      "an operator resets the state of the source in Silver with reset-state --layer silver " +
        "and a reason, after giving up a batch that is planned (abandon-batch --layer silver)"
    )
    statuses(source) shouldBe Seq((1L, "COMMITTED"))
    silverRows(source) shouldBe Seq(("1", "10", first, 1L))

    // A run into Bronze is not refused for it: what Bronze has follows a key that changes.
    launch(rekeyed) shouldBe a[Outcome.NothingNew]
    // With the configuration that it had, Silver goes on.
    ingested(toSilver(source))
  }
}
