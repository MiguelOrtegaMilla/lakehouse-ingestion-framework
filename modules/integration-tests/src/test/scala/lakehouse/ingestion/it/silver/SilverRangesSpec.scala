package lakehouse.ingestion.it.silver

import io.circe.Json
import lakehouse.ingestion.core.config.{EngineColumns, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.silver.{SilverCursor, SilverPlan}
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Unreadable}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, RemoveFile, SetTransaction}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A run of a source into Silver that is behind its Bronze, end to end (ADR-0028 §2, §4, §6): by
 * the service that runs a source into Bronze, on real tables through the coordinated LogStore,
 * with a real control plane. It plans the range of the versions after its cursor, and merges
 * its changes into the rows that a rebuild left: what it writes and records, what the run after
 * one that died does, and what becomes of a range that can no longer be read.
 */
final class SilverRangesSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  import SilverRangesSpec._

  private def later(seconds: Long) = anHourAgo.plusSeconds(seconds)

  private def lastCommit(table: TableLocation): Commit = {
    val (version, actions) = DeltaLog.forTable(spark, table.uri).getChanges(0L).toSeq.last
    Commit(
      version,
      actions.collectFirst { case info: CommitInfo => info.operation },
      actions.collect { case SetTransaction(app, seq, _) => app -> seq },
      actions.collect { case added: AddFile => added.path },
      actions.collect { case removed: RemoveFile => removed.path }
    )
  }

  /** The rows of Silver of a source: the key, the version of Bronze and the batch. */
  private def keysOf(of: lakehouse.ingestion.core.config.Source): Seq[(String, Long, Long)] =
    silverRows(of, "id").map { case (id, _, version, seq) => (id, version, seq) }

  // ---------------------------------------------------------------------------------------------
  // What a range merges, and what it records
  // ---------------------------------------------------------------------------------------------

  test("a run after Bronze has more merges the changes of the versions after its cursor") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))

    val second = toBronze(source, "b.csv", "id,amount\n2,21\n3,30\n", later(60))
    val again = ingested(toSilver(source))

    // The row of a key that the range does not have is as its batch left it.
    silverRows(source) shouldBe
      Seq(("1", "10", first, 1L), ("2", "21", second, 2L), ("3", "30", second, 2L))

    // What the control plane has: the plan, the cursor, and what the batch read of Bronze.
    planOf(source, 2) shouldBe Range(from = first, to = second, hmacKey = None)
    cursorOf(source).value shouldBe SilverCursor(second, None)
    batch(source, 2).inputs.value shouldBe
      Json.obj("from" -> Json.fromLong(first + 1), "to" -> Json.fromLong(second))
    again.outputs shouldBe Vector(BatchOutput(source.targets.silver.value.table, Some(1L)))

    // What the run says: the rows of Bronze of the range, and the rows that its commit says it
    // added or changed.
    (again.counts.rowsRead, again.counts.rowsWritten, again.counts.rowsRejected) shouldBe
      ((Some(2L), Some(2L), Some(0L)))
    again.next shouldBe Outcome.Next.Ends

    // One commit of the table: a merge, under the transaction of the batch.
    val commit = lastCommit(silver(source))
    (commit.version, commit.operation, commit.transactions) shouldBe
      ((1L, Some("MERGE"), Seq(app(source).value -> 2L)))
    toSilver(source) shouldBe a[Outcome.NothingNew]
  }

  test("a range of several batches of Bronze is one merge, of the last change of each key") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n1,11\n2,20\n", later(60))
    val third = toBronze(source, "c.csv", "id,amount\n1,12\n", later(120))

    val done = ingested(toSilver(source))

    silverRows(source) shouldBe Seq(("1", "12", third, 2L), ("2", "20", second, 2L))
    planOf(source, 2) shouldBe Range(first, third, None)
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(3L), Some(2L)))
    versionAt(silver(source)) shouldBe 1L
  }

  test("a column that Bronze takes after Silver was made is added by the merge of its range") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    spark.read.format("delta").load(silver(source).uri).columns should not contain "note"

    // A file of the source with a column more: Bronze takes it, under its policy (add).
    val second = toBronze(source, "b.csv", "id,amount,note\n2,20,n\n", later(60))
    val done = ingested(toSilver(source))

    // In the one commit of the rows, which the run says.
    planOf(source, 2) shouldBe a[Range]
    done.changed.schema.added.map(_.name) shouldBe Vector("note")
    versionAt(silver(source)) shouldBe 1L
    silverRows(source, "note").map { case (id, note, version, _) =>
      (id, Option(note), version)
    } shouldBe Seq(("1", None, first), ("2", Some("n"), second))
    silverRows(source) shouldBe Seq(("1", "10", first, 1L), ("2", "20", second, 2L))
  }

  test("a source whose deleted rows a column marks merges its ranges, and marks their rows") {
    // The control plane gives back the configuration of the batch before with the keys of its
    // deletes in an order of its own: it is the same configuration.
    val source = orders(
      columns = "deleted: { silver: { type: boolean } }",
      more = "deletes: { strategy: deleted_flag, column: deleted }"
    )
    val first = toBronze(source, "a.csv", "id,amount,deleted\n1,10,false\n2,20,false\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount,deleted\n2,21,true\n3,30,false\n", later(60))

    val done = ingested(toSilver(source))

    planOf(source, 2) shouldBe Range(first, second, None)
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(2L), Some(2L)))
    silverRows(source) shouldBe
      Seq(("1", "10", first, 1L), ("2", "21", second, 2L), ("3", "30", second, 2L))
    spark.read
      .format("delta")
      .load(silver(source).uri)
      .selectExpr("id", s"${EngineColumns.DeletedAt} IS NOT NULL")
      .collect()
      .map(row => row.getString(0) -> row.getBoolean(1))
      .sorted
      .toSeq shouldBe Seq("1" -> false, "2" -> true, "3" -> false)
  }

  test("a range with no row of its source is a commit of its table, which its cursor moves by") {
    // A table of Bronze that another source writes too.
    val shared = s"bronze/shared/${newSourceId().value.replace('.', '_')}"
    val (silent, other) = (orders(bronzeTable = Some(shared)), orders(bronzeTable = Some(shared)))
    val first = toBronze(silent, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(silent))
    val head = toBronze(other, "b.csv", "id,amount\n1,70\n", later(60))

    val done = ingested(toSilver(silent))

    // The transaction alone, with no file: the cursor moves by a commit that is made once.
    planOf(silent, 2) shouldBe Range(first, head, None)
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(0L), Some(0L)))
    val commit = lastCommit(silver(silent))
    (commit.version, commit.transactions) shouldBe ((1L, Seq(app(silent).value -> 2L)))
    (commit.added, commit.removed) shouldBe ((Nil, Nil))
    done.outputs shouldBe Vector(BatchOutput(silent.targets.silver.value.table, Some(1L)))
    cursorOf(silent).value shouldBe SilverCursor(head, None)
    silverRows(silent) shouldBe Seq(("1", "10", first, 1L))
  }

  test("a row of a range that Silver cannot take is in its quarantine, and the rest is merged") {
    val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.5")
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n1,11\n2,ten\n3,30\n", later(60))

    val done = ingested(toSilver(source))

    (done.counts.rowsRead, done.counts.rowsWritten, done.counts.rowsRejected) shouldBe
      ((Some(3L), Some(2L), Some(1L)))
    keysOf(source) shouldBe Seq(("1", second, 2L), ("3", second, 2L))
    val records = spark.read.format("delta").load(silverQuarantine(source).uri)
    records
      .select(Quarantine.ErrorTypeColumn, Quarantine.BronzeVersion, Quarantine.BatchSeq)
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getLong(1), row.getLong(2))) shouldBe
      Seq(("failed_cast", second, 2L))
    // Both tables are what the batch wrote, the quarantine first, each under the transaction of
    // the batch: that of the quarantine by its write, and that of the merge by its session.
    done.outputs.map(_.table) shouldBe
      Vector(Quarantine.table(source.id, Layer.Silver), source.targets.silver.value.table)
    lastCommit(silverQuarantine(source)).transactions shouldBe Seq(app(source).value -> 2L)
    lastCommit(silver(source)).transactions shouldBe Seq(app(source).value -> 2L)
  }

  // ---------------------------------------------------------------------------------------------
  // A run that died, and the one after it
  // ---------------------------------------------------------------------------------------------

  test("a range that a run planned and did not merge is merged by the next, as it was planned") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n1,11\n", later(60))
    dies(source, FaultPoint.AfterPlan)
    // Bronze goes on meanwhile: the batch that is planned reads what it was planned to read.
    val third = toBronze(source, "c.csv", "id,amount\n1,12\n", later(120))

    val done = ingested(toSilver(source))

    done.batch.seq.value shouldBe 2L
    planOf(source, 2) shouldBe Range(first, second, None)
    silverRows(source) shouldBe Seq(("1", "11", second, 2L))
    cursorOf(source).value shouldBe SilverCursor(second, None)
    // It was the plan of a run before: what Bronze has by now is the next run's to plan.
    done.next shouldBe Outcome.Next.Afresh

    ingested(toSilver(source))
    planOf(source, 3) shouldBe Range(second, third, None)
    silverRows(source) shouldBe Seq(("1", "12", third, 3L))
  }

  test("a range that a run merged and did not commit is committed by the next, merged once") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n1,11\n2,20\n", later(60))
    dies(source, FaultPoint.AfterSilverCommit)
    versionAt(silver(source)) shouldBe 1L
    cursorOf(source).value shouldBe SilverCursor(first, None)

    val recovered = toSilver(source)

    recovered shouldBe a[Outcome.RolledForward]
    // Nothing more was written: the table is as the run that died left it.
    versionAt(silver(source)) shouldBe 1L
    silverRows(source) shouldBe Seq(("1", "11", second, 2L), ("2", "20", second, 2L))
    cursorOf(source).value shouldBe SilverCursor(second, None)
    val committed = batch(source, 2)
    committed.status shouldBe BatchStatus.Committed
    committed.outputs.value shouldBe
      Vector(BatchOutput(source.targets.silver.value.table, Some(1L)))
    committed.inputs.value shouldBe
      Json.obj("from" -> Json.fromLong(first + 1), "to" -> Json.fromLong(second))
  }

  // ---------------------------------------------------------------------------------------------
  // A range that can no longer be read
  // ---------------------------------------------------------------------------------------------

  test("a range that can no longer be read is given up, and the next run reads Bronze whole") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n2,21\n3,30\n", later(60))
    dies(source, FaultPoint.AfterPlan)
    planOf(source, 2) shouldBe Range(first, second, None)
    // An operator sets change data off for the table of Bronze, with the batch planned.
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(source).uri}` " +
          "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
      )
      .collect()
    val head = versionAt(bronze(source))

    // The batch is given up with nothing of it written, and the cursor where it was.
    toSilver(source) shouldBe a[Outcome.GivenUp]
    versionAt(silver(source)) shouldBe 0L
    cursorOf(source).value shouldBe SilverCursor(first, None)
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"))

    // The next plan is a rebuild from the cursor, which says why: what the ranges would have
    // left, in place of the rows of the source.
    val rebuilt = ingested(toSilver(source))
    planOf(source, rebuilt.batch.seq.value) shouldBe
      Rebuild(head, Some(first), None, Some(Unreadable.ChangeDataOff))
    silverRows(source).map { case (id, amount, version, _) => (id, amount, version) } shouldBe
      Seq(("1", "10", first), ("2", "21", second), ("3", "30", second))
    cursorOf(source).value shouldBe SilverCursor(head, None)
    spark.read
      .format("delta")
      .load(silver(source).uri)
      .where(s"${EngineColumns.IsDeleted}")
      .count() shouldBe 0L
  }

  test("a range planned at a version that the log of Bronze no longer makes is given up") {
    givenUpPastItsLog(range = true, SilverPlan.Keeps.Local)
  }

  test("and so is a rebuild, which the next makes again of the table as it is") {
    givenUpPastItsLog(range = false, SilverPlan.Keeps.Local)
  }

  test("a sequence behind Bronze by more than it keeps the files of a version for is rebuilt") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
    val third = toBronze(source, "c.csv", "id,amount\n3,30\n", anHourAgo.plusSeconds(120))
    // Eight days pass for the first version that Silver has not read: Delta keeps the files of
    // a version for seven, and reads no version older than that but the last.
    agedUpTo(source, days = 8, second)

    ingested(toSilver(source))
    planOf(source, 2) shouldBe
      Rebuild(third, Some(first), None, Some(Unreadable.BeyondRetention))
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test("a range planned at versions that become older than that is given up") {
    pastItsRetention(range = true, SilverPlan.Keeps.Local)
  }

  test("and so is a rebuild planned at a version that becomes older than that") {
    pastItsRetention(range = false, SilverPlan.Keeps.Local)
  }

  test("the plan of a batch says the rows of Bronze that its run then reads") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")

    // The first batch of a source reads its table whole, and the one after it a range.
    val whole = ingested(toSilver(source))
    planOf(source, 1) shouldBe a[Rebuild]
    SilverPlan.bronzeRowsOf(batch(source, 1).plan) shouldBe Right(Some(3L))
    whole.counts.rowsRead shouldBe Some(3L)

    toBronze(source, "b.csv", "id,amount\n3,31\n4,40\n", anHourAgo.plusSeconds(60))
    val ranged = ingested(toSilver(source))
    planOf(source, 2) shouldBe a[Range]
    SilverPlan.bronzeRowsOf(batch(source, 2).plan) shouldBe Right(Some(2L))
    ranged.counts.rowsRead shouldBe Some(2L)
  }
}

object SilverRangesSpec {

  final private case class Commit(
      version: Long,
      operation: Option[String],
      transactions: Seq[(String, Long)],
      added: Seq[String],
      removed: Seq[String]
  )
}
