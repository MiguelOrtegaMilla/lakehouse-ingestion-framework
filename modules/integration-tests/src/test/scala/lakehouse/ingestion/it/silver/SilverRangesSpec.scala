package lakehouse.ingestion.it.silver

import io.circe.Json
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{EngineColumns, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.silver.{SilverCursor, SilverPlan}
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Unreadable}
import lakehouse.ingestion.it.control.ReadsTheViews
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
final class SilverRangesSpec
    extends AnyFunSuite
    with Matchers
    with SilverRunsSuite
    with ReadsTheViews {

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

  test("a batch of Bronze with no rows is a version of a range, and gives it no change") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    // A file with a header and no record: its batch is in Bronze by its transaction alone, in
    // a commit of no file (ADR-0037 §3), and the table of Bronze is a version further.
    val alone = toBronze(source, "header.csv", "id,amount\n", later(60))
    alone shouldBe first + 1

    val done = ingested(toSilver(source))

    // The range reads that version, which has no change of the source: a commit of the
    // transaction of Silver alone, which its cursor moves by, as for any range with no row.
    planOf(source, 2) shouldBe Range(first, alone, None)
    (done.counts.rowsRead, done.counts.rowsWritten, done.counts.rowsRejected) shouldBe
      ((Some(0L), Some(0L), Some(0L)))
    val commit = lastCommit(silver(source))
    (commit.version, commit.transactions) shouldBe ((1L, Seq(app(source).value -> 2L)))
    (commit.added, commit.removed) shouldBe ((Nil, Nil))
    cursorOf(source).value shouldBe SilverCursor(alone, None)
    silverRows(source) shouldBe Seq(("1", "10", first, 1L))

    // And a range of it with a batch of rows after it has the changes of that batch alone.
    toBronze(source, "empty.csv", "", later(120))
    val third = toBronze(source, "b.csv", "id,amount\n1,11\n2,20\n", later(180))
    ingested(toSilver(source))
    // One range of Silver, its third batch, over the two batches of Bronze.
    silverRows(source) shouldBe Seq(("1", "11", third, 3L), ("2", "20", third, 3L))
    cursorOf(source).value shouldBe SilverCursor(third, None)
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

  // ---------------------------------------------------------------------------------------------
  // Files of Bronze that a compaction took away, and that are not on disk (P11.8 g)
  // ---------------------------------------------------------------------------------------------

  /**
   * The table of Bronze of a source compacted, and then cleaned up with no retention, whatever
   * it keeps the files of a version for: what a session that turns the check of Delta off does,
   * and no session of the engine (ADR-0031 §4). The files that the appends added are of the
   * table no more, and are not on disk.
   */
  private def compactedAndCleanedUp(of: lakehouse.ingestion.core.config.Source): Unit = {
    DeltaTable.forPath(spark, bronze(of).uri).optimize().executeCompaction(): Unit
    val careless = spark.newSession()
    careless.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    // A VACUUM lists a table in ten thousand tasks unless its session says otherwise.
    careless.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "2")
    DeltaTable.forPath(careless, bronze(of).uri).vacuum(0.0): Unit
  }

  private def givenUp(outcome: Outcome): Outcome.GivenUp = outcome match {
    case givenUp: Outcome.GivenUp => givenUp
    case other => fail(s"the batch was not given up: $other")
  }

  test(
    "a sequence behind Bronze whose files a compaction took away and a VACUUM deleted is rebuilt"
  ) {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", later(60))
    toBronze(source, "c.csv", "id,amount\n3,30\n", later(120))
    compactedAndCleanedUp(source)
    val head = versionAt(bronze(source))

    // The files of its range are not on disk, and their rows are in the table: it reads the
    // table whole, and its plan says why.
    ingested(toSilver(source))
    planOf(source, 2) shouldBe Rebuild(head, Some(first), None, Some(Unreadable.FilesGone))
    keysOf(source).map(_._1) shouldBe Seq("1", "2", "3")
    cursorOf(source).map(_.bronzeVersion) shouldBe Some(head)

    // And it goes on by ranges, from the compaction on.
    val fourth = toBronze(source, "d.csv", "id,amount\n4,40\n", later(180))
    ingested(toSilver(source))
    planOf(source, 3) shouldBe Range(head, fourth, None)
    keysOf(source).map(_._1) shouldBe Seq("1", "2", "3", "4")
  }

  /**
   * A batch of Silver that a run planned and did not read, whose files of Bronze a compaction
   * then took away and a `VACUUM` deleted: it is given up before it is read, with the file in
   * what it says, and the next plan is a rebuild of the table as it is.
   *
   * @param range whether the batch is a range, after the first batch of the source; else the
   *   first, a rebuild
   */
  private def filesGone(range: Boolean): Unit = {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    val before = if (range) {
      ingested(toSilver(source))
      toBronze(source, "b.csv", "id,amount\n2,20\n", later(60))
      Seq((1L, "COMMITTED"))
    } else Nil
    val seq = before.size + 1L
    dies(source, FaultPoint.AfterPlan)
    val planned = planOf(source, seq)
    toBronze(source, "c.csv", "id,amount\n3,30\n", later(120))
    compactedAndCleanedUp(source)
    val head = versionAt(bronze(source))

    val reason = givenUp(toSilver(source)).reason
    reason should include(
      (if (range) "can no longer be read so: "
       else s"whole, up to its version ${planned.to}, and it can no longer be read so: ") +
        Unreadable.FilesGone.text
    )
    reason should include(s"of the table took away")
    statuses(source) shouldBe before :+ ((seq, "ABANDONED"))
    // The control plane has why, and what was gone: the batch that was given up says it.
    val abandoned = batch(source, seq).abandoned.value
    abandoned.reason shouldBe reason
    abandoned.detail.value.noSpaces should include(".snappy.parquet, which the version")

    // The next plan reads the table whole, from the cursor of the source where it has one.
    ingested(toSilver(source))
    // Both are seen together, the batch that was given up with why, and the one that came
    // after with what it reads: a rebuild says why too, where it had a batch to go on from.
    read(
      "SELECT batch_seq::text, status, plan_kind, coalesce(rebuild_why, '-'), " +
        "coalesce(abandon_reason, '-'), coalesce(abandon_detail::text, '-') " +
        "FROM observability.batches WHERE txn_app_id = ? AND batch_seq >= ? ORDER BY batch_seq",
      s"${source.id}/silver",
      Long.box(seq)
    ).map(row => row.take(5) :+ row(5).contains(".snappy.parquet").toString) shouldBe Seq(
      Seq(s"$seq", "ABANDONED", if (range) "range" else "rebuild", "-", reason, "true"),
      Seq(s"${seq + 1}", "COMMITTED", "rebuild", if (range) "files_gone" else "-", "-", "false")
    )
    // Of Bronze, whose plans are of its connector, neither is said.
    read(
      "SELECT DISTINCT plan_kind, rebuild_why FROM observability.batches " +
        "WHERE source_id = ? AND layer = 'bronze'",
      source.id.value
    ) shouldBe Seq(Seq(null, null))
    planOf(source, seq + 1) shouldBe
      (if (range) Rebuild(head, Some(first), None, Some(Unreadable.FilesGone))
       else Rebuild(head, None, None, None))
    cursorOf(source).map(_.bronzeVersion) shouldBe Some(head)
    keysOf(source).map(_._1) shouldBe (if (range) Seq("1", "2", "3") else Seq("1", "3")): Unit
  }

  test("a range planned before its files of Bronze were taken away and deleted is given up") {
    filesGone(range = true)
  }

  test("and so is a rebuild planned at a version whose files then were") {
    filesGone(range = false)
  }

  test("files of Bronze that are deleted between the plan of a batch and its read give it up") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", later(60))

    // The plan finds the files of its range on disk, and is a range: the compaction and the
    // VACUUM come once it is written down, before its read, which asks the disk again.
    val reason = givenUp(
      toSilver(source, hooks = hookAt(FaultPoint.AfterPlan)(_ => compactedAndCleanedUp(source)))
    ).reason
    planOf(source, 2) shouldBe a[Range]
    reason should include(Unreadable.FilesGone.text)
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"))

    val head = versionAt(bronze(source))
    ingested(toSilver(source))
    planOf(source, 3) shouldBe Rebuild(head, Some(first), None, Some(Unreadable.FilesGone))
    keysOf(source).map(_._1) shouldBe Seq("1", "2")
  }

  test(
    "a table of Bronze that lost a file that it has fails its batch for good, which stays " +
      "planned; with the file taken out of the table, Silver is rebuilt of what Bronze has"
  ) {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n2,20\n", later(60))
    toBronze(source, "c.csv", "id,amount\n3,30\n", later(120))
    // The file of a batch of Bronze, which the table has, is deleted from the disk by hand.
    val directory = java.nio.file.Paths.get(java.net.URI.create(bronze(source).uri))
    val lost = DeltaLog
      .forTable(spark, bronze(source).uri)
      .getChanges(second)
      .next()
      ._2
      .collect { case added: AddFile => added.path }
      .head
    java.nio.file.Files.delete(directory.resolve(lost))
    DeltaLog.clearCache()

    // As often as it is run: nothing reads the table past the file, and a rebuild would not.
    (1 to 2).foreach { run =>
      withClue(s"run $run: ") {
        val forGood = failed(toSilver(source))
        forGood.failure shouldBe FailureClass.Permanent
        forGood.message should include(
          s"${directory.resolve(lost)} is of the table as it is, and is not on disk"
        )
        forGood.message should include("the batch stays planned")
        forGood.message should include("Restore the file at that path, from a copy, and run again")
        forGood.message should include("spark.sql.files.ignoreMissingFiles=true")
        statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))
      }
    }
    keysOf(source).map(_._1) shouldBe Seq("1")

    // With no copy of the file, whoever keeps the table takes it out of it as the failure
    // says, which Delta does so (DeltaVacuumContractSpec): the rows of the file are lost.
    val lenient = spark.newSession()
    lenient.conf.set("spark.sql.files.ignoreMissingFiles", "true")
    DeltaTable.forPath(lenient, bronze(source).uri).optimize().executeCompaction(): Unit
    val head = versionAt(bronze(source))

    // The file is of the table no more: the batch is given up, and the next reads the table
    // whole, as it is.
    givenUp(toSilver(source)).reason should include(Unreadable.FilesGone.text)
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"))
    ingested(toSilver(source))
    planOf(source, 3) shouldBe Rebuild(head, Some(first), None, Some(Unreadable.FilesGone))
    keysOf(source).map(_._1) shouldBe Seq("1", "3")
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
