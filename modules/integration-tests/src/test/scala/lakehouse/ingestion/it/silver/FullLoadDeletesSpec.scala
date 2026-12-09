package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.{Files, Path => LocalPath, Paths}
import java.sql.Timestamp

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.exceptions.ConcurrentAppendException
import lakehouse.ingestion.core.config.{EngineColumns, Profile, Source, TableLocation}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService}
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Unreadable}
import lakehouse.ingestion.engine.silver.{BronzeAsSource, SilverCursor, SilverPlan, SilverSequence}
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import lakehouse.ingestion.it.support.{CapturedLogs, JobsRun}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile}
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the last snapshot of a full load does not have is deleted in Silver (ADR-0028 §8), end to
 * end: by the service, on a real PostgreSQL, real Delta through the coordinated LogStore and a
 * real control plane.
 *
 * Each batch of a full load is the whole of its source, so a key that the last snapshot of what
 * a batch of Silver reads does not have is a delete: its row is marked, with the values of its
 * last image, as of the version of the snapshot. A rebuild makes it of every snapshot that Bronze
 * has. A range has it of the snapshots of its versions, and its merge is given, with the changes,
 * the rows of the partition of the source that it reads from the table itself. A snapshot of no
 * rows is one, which marks every row. A range in which no batch of the source was committed has
 * no snapshot, and marks nothing; and no row of another source of the table is looked at.
 *
 * The run warns where a snapshot marks more than half of the rows that Silver has of the source
 * as there: what a table that was emptied by mistake looks like.
 *
 * The keys of the last snapshot are asked of the rows of the batch when it is written, after its
 * read: of what its read made, whichever way it keeps them (ADR-0029), and Bronze is read once
 * for a batch, by its read. A run that finishes a batch whose rows another run staged says which
 * run did, once.
 */
final class FullLoadDeletesSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite {

  /** A table of the source, with its rows. */
  private def table(name: String, rows: (Int, String)*): Unit =
    asOwner { c =>
      execute(c, s"CREATE TABLE $name (id int PRIMARY KEY, name text, removed boolean)")
      rows.foreach { case (id, value) =>
        execute(c, s"INSERT INTO $name (id, name) VALUES ($id, '$value')")
      }
    }

  /**
   * A source that loads a table of `sales` whole at every batch, with a table of Silver that is
   * partitioned by source.
   *
   * @param more what else the file says, whole lines
   */
  private def whole(
      name: String,
      bronzeTable: Option[String] = None,
      silverTable: Option[String] = None,
      more: String = ""
  ): Source = {
    val id = newSourceId().value
    val path = id.replace('.', '/')
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "${pg.jdbcUrl("sales")}"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.$name
           |load: { mode: full }
           |keys: [id]
           |$more
           |targets:
           |  bronze: { table: ${bronzeTable.getOrElse(s"bronze/$path")} }
           |  silver: { table: ${silverTable.getOrElse(
            s"silver/$path"
          )}, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  /** One snapshot of the source into Bronze, and the version of its commit. */
  private def snapshot(of: Source): Long =
    ingested(launch(of, reading())).outputs
      .find(_.table == of.targets.bronze.table)
      .value
      .version
      .value

  private def sql(statement: String): Unit = asOwner(execute(_, statement))

  /** The rows of Silver of a source: the key, the name, the version of Bronze, and if deleted. */
  private def silverOf(of: Source): Seq[(Int, String, Long, Boolean)] = {
    val rows = spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
    // A row that is marked has the moment of its mark, and no other row has one.
    rows
      .where(
        col(EngineColumns.IsDeleted) =!= col(EngineColumns.DeletedAt).isNotNull
      )
      .count() shouldBe 0
    rows
      .select("id", "name", EngineColumns.BronzeVersion, EngineColumns.IsDeleted)
      .collect()
      .toSeq
      .map(row => (row.getInt(0), row.getString(1), row.getLong(2), row.getBoolean(3)))
      .sorted
  }

  private def deletedAt(of: Source, id: Int): Timestamp =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value && col("id") === id)
      .select(EngineColumns.DeletedAt)
      .head()
      .getTimestamp(0)

  private def warnings(logged: Seq[CapturedLogs.Logged]): Seq[String] =
    logged.filter(_.level == Level.WARN).map(_.message)

  test("a rebuild marks the keys that the last snapshot does not have, and every key of none") {
    table("whole_rebuilt", (1, "a"), (2, "b"), (3, "c"))
    val source = whole("whole_rebuilt")
    snapshot(source)
    sql("DELETE FROM whole_rebuilt WHERE id = 2")
    sql("UPDATE whole_rebuilt SET name = 'a2' WHERE id = 1")
    val second = snapshot(source)

    val (done, logged) = CapturedLogs.of(classOf[SilverSequence])(ingested(toSilver(source)))

    planOf(source, 1) shouldBe Rebuild(second, None, None)
    silverOf(source) shouldBe Seq(
      (1, "a2", second, false),
      // Its last image, marked as of the snapshot that does not have it.
      (2, "b", second, true),
      (3, "c", second, false)
    )
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(5L), Some(3L)))
    // Silver had no row of the source to warn of.
    warnings(logged) shouldBe empty

    // A table emptied before Silver read any of it: the last snapshot is a commit of no rows.
    table("whole_rebuilt_empty", (1, "a"), (2, "b"))
    val emptied = whole("whole_rebuilt_empty")
    snapshot(emptied)
    sql("DELETE FROM whole_rebuilt_empty")
    val none = snapshot(emptied)
    ingested(toSilver(emptied))
    silverOf(emptied) shouldBe Seq((1, "a", none, true), (2, "b", none, true))
    assertLedger(source)
    assertLedger(emptied)
  }

  // ---------------------------------------------------------------------------------------------
  // Bronze read once for a batch, whichever way it keeps its rows (ADR-0029)
  // ---------------------------------------------------------------------------------------------

  // From how many rows the batches of a case stage them: as a profile that says nothing has it,
  // so that the batches of a few rows of the suite keep them on the disks of their run, unless
  // the case says otherwise.
  private var from = Profile.Silver.Default
  override protected def stagesFrom: Profile.Silver = from

  /** Under a profile that stages its rows from so many. */
  private def staging[T](from: Profile.Silver)(body: => T): T = {
    val before = this.from
    this.from = from
    try body
    finally this.from = before
  }

  private val EveryBatch = Profile.Silver(stagingFromRows = 0L)

  /**
   * Takes the files of the rows of a table away, and gives back what puts them back: its log
   * stays, and says what each of its versions has, and no row of it can be read.
   */
  private def rowsAway(table: TableLocation): () => Unit = {
    val root = Paths.get(URI.create(table.uri))
    val aside = Files.createTempDirectory(workDir, "rows-away")
    val files = Using.resource(Files.walk(root)) {
      _.iterator.asScala
        .filter(Files.isRegularFile(_))
        .filterNot(root.relativize(_).startsWith("_delta_log"))
        .toVector
    }
    files should not be empty
    def away(file: LocalPath): LocalPath = aside.resolve(root.relativize(file).toString)
    files.foreach { file =>
      Files.createDirectories(away(file).getParent)
      Files.move(file, away(file))
    }
    () => files.foreach(file => Files.move(away(file), file): Unit)
  }

  private def finishedWithStaged(logged: Seq[CapturedLogs.Logged]): Seq[String] =
    logged.map(_.message).filter(_.contains("is finished with the rows that the run"))

  test("the merge of a range of a full load that keeps its rows on its disks has them copied") {
    // What it is given is made of the copy that its run keeps and of a read of its table, the
    // rows that the last snapshot does not have: Delta copies it once, where a merge that copied
    // nothing would make it at each of its two reads (`DeltaMergeContractSpec`). A range of no
    // snapshot is given the copy alone, and copies nothing (`SilverLocalBatchSpec`).
    table("whole_copied", (1, "a"), (2, "b"))
    val source = whole("whole_copied")
    snapshot(source)
    ingested(toSilver(source))
    sql("DELETE FROM whole_copied WHERE id = 2")
    snapshot(source)

    val heard = JobsRun.during(spark)(ingested(toSilver(source)): Unit)

    planOf(source, 2) shouldBe a[Range]
    SilverPlan.keepsOf(batch(source, 2).plan) shouldBe Right(SilverPlan.Keeps.Local)
    heard.named should contain("mergeMaterializedSource")
    silverOf(source).map(row => row._1 -> row._4) shouldBe Seq(1 -> false, 2 -> true)
  }

  for (
    (way, by, keeps) <- Seq(
      ("on the disks of its run", Profile.Silver.Default, SilverPlan.Keeps.Local),
      ("in its staging", EveryBatch, SilverPlan.Keeps.Staged)
    )
  )
    test(s"a batch of a full load that keeps its rows $way reads Bronze once, in its read") {
      val name = s"whole_once_${keeps.toString.toLowerCase}"
      table(name, (1, "a"), (2, "b"), (3, "c"))
      val source = whole(name)
      snapshot(source)
      sql(s"DELETE FROM $name WHERE id = 2")
      val second = snapshot(source)

      // From the counts of its read to the commit of its rows, Bronze has no file of a row. The
      // keys of its last snapshot are asked of its rows when it is written, after its read: of
      // what its read made, on the disks of its run or in its staging, and not of Bronze a
      // second time, which would fail.
      var back = Option.empty[() => Unit]
      var away = 0
      val hooks: FaultHooks = (point, _) =>
        point match {
          case FaultPoint.AfterCounts =>
            back = Some(rowsAway(bronze(source)))
            away += 1
          case FaultPoint.AfterSilverCommit =>
            back.foreach(_())
            back = None
          case _ => ()
        }
      val (_, logged) =
        try
          staging(by)(
            CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(
              ingested(toSilver(source, hooks = hooks))
            )
          )
        finally back.foreach(_())

      // One attempt, whose rows were away until they were in Silver.
      (away, back) shouldBe ((1, None))
      SilverPlan.keepsOf(batch(source, 1).plan) shouldBe Right(keeps)
      logged.map(_.message).count(_.contains("on the disks of its run")) shouldBe
        (if (keeps == SilverPlan.Keeps.Local) 1 else 0)
      // The run that staged them says nothing of who did, when it asks for them again.
      finishedWithStaged(logged) shouldBe empty
      silverOf(source) shouldBe Seq(
        (1, "a", second, false),
        (2, "b", second, true),
        (3, "c", second, false)
      )
      assertLedger(source)
    }

  test(
    "a staged batch of a full load says which run staged its rows where another finishes it, once"
  ) {
    staging(EveryBatch) {
      table("whole_said", (1, "a"), (2, "b"), (3, "c"))
      val source = whole("whole_said")
      snapshot(source)
      sql("DELETE FROM whole_said WHERE id = 2")
      val second = snapshot(source)

      // A conflict of Delta, thrown once after the rows are staged: the run tries again, and
      // its next attempt finds them staged, by itself, which is nothing to say.
      var thrown = false
      val conflicting = hookAt(FaultPoint.AfterCounts) { _ =>
        if (!thrown) {
          thrown = true
          throw new ConcurrentAppendException("files were added to the table by another writer")
        }
      }
      val tries =
        Profile.Retries(budget = 30.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)
      val (done, retried) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(
        ingested(toSilver(source, hooks = conflicting, tries = tries))
      )

      thrown shouldBe true
      runOf(done.run).counts.writeConflicts shouldBe Some(1)
      finishedWithStaged(retried) shouldBe empty
      silverOf(source) shouldBe Seq(
        (1, "a", second, false),
        (2, "b", second, true),
        (3, "c", second, false)
      )

      // A range whose run dies once its rows are staged: the run that finishes it says which
      // run staged them, once, and not again when the keys of its last snapshot are asked for.
      sql("DELETE FROM whole_said WHERE id = 3")
      val third = snapshot(source)
      dies(source, FaultPoint.AfterCounts)
      val dead = batch(source, 2).plannedBy
      val (_, finished) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(
        ingested(toSilver(source))
      )

      val said = finishedWithStaged(finished)
      said should have size 1
      said.head should startWith(
        s"${batch(source, 2).id} is finished with the rows that the run $dead staged at "
      )
      silverOf(source) shouldBe Seq(
        (1, "a", third, false),
        (2, "b", second, true),
        (3, "c", third, true)
      )
      assertLedger(source)
    }
  }

  test("a range marks the rows that its last snapshot does not have, as the merge reads them") {
    table("whole_ranged", (1, "a"), (2, "b"), (3, "c"), (4, "d"))
    val source = whole("whole_ranged")
    val first = snapshot(source)
    ingested(toSilver(source))
    // Two snapshots in one range: a key gone from both, one that goes and comes back, and one
    // that comes and goes.
    sql("DELETE FROM whole_ranged WHERE id IN (2, 3)")
    sql("INSERT INTO whole_ranged (id, name) VALUES (5, 'e')")
    val second = snapshot(source)
    sql("INSERT INTO whole_ranged (id, name) VALUES (3, 'c2')")
    sql("DELETE FROM whole_ranged WHERE id = 5")
    val third = snapshot(source)

    val (done, logged) =
      CapturedLogs.under(classOf[IngestionService].getName, Level.INFO)(ingested(toSilver(source)))

    planOf(source, 2) shouldBe Range(first, third, None)
    silverOf(source) shouldBe Seq(
      (1, "a", third, false),
      // In neither snapshot of the range, and in none of its changes: read by the merge from
      // the table, and marked with the values that it had, as of the first snapshot without it.
      (2, "b", second, true),
      (3, "c2", third, false),
      (4, "d", third, false),
      // A row more, marked: the last snapshot does not have it.
      (5, "e", third, true)
    )
    deletedAt(source, 2) should not be null
    // Six images, which are four changes; the merge was given one row more, which it marked.
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(6L), Some(5L)))
    // Two images that a later one of their key took the place of, and no change that came
    // late: a row that the merge marks is no change of the source (ADR-0032 §6). Read is
    // rejected + written + superseded + late - marked: 0 + 5 + 2 + 0 - 1.
    (done.counts.rowsSuperseded, done.counts.rowsLate) shouldBe ((Some(2L), Some(0L)))
    logged.map(_.message).filter(_.contains("marked deleted")) shouldBe Seq(
      s"the merge of ${batch(source, 2).id} into ${silver(source).uri} marked deleted 1 rows " +
        "that the table had of the source as there, and that the last snapshot of the source " +
        "in Bronze does not have"
    )
    logged.map(_.message).filter(_.contains("changed nothing")) shouldBe empty

    // A rebuild of the same Bronze leaves the same rows, each delete as of the same version.
    val byRange = silverOf(source)
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(source).uri}` " +
          "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
      )
      .collect(): Unit
    ingested(toSilver(source))
    planOf(source, 3) shouldBe a[Rebuild]
    silverOf(source) shouldBe byRange
    assertLedger(source)
  }

  test("a snapshot of no rows marks every row of the source, and the run warns of it") {
    table("whole_emptied", (1, "a"), (2, "b"), (3, "c"))
    val source = whole("whole_emptied")
    snapshot(source)
    ingested(toSilver(source))
    sql("DELETE FROM whole_emptied")
    val none = snapshot(source)

    val (done, logged) = CapturedLogs.of(classOf[SilverSequence])(ingested(toSilver(source)))

    silverOf(source) shouldBe Seq((1, "a", none, true), (2, "b", none, true), (3, "c", none, true))
    // Nothing was read, and the merge marked what the table had.
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(0L), Some(3L)))
    warnings(logged) shouldBe Seq(
      s"the last snapshot of ${source.id} in its table of Bronze, its batch 2 at version $none, " +
        s"does not have 3 of the 3 rows that ${silver(source).uri} has of the source as there, " +
        s"and ${batch(source, 2).id} marks them deleted: more than half, as a table of the " +
        "source that was emptied by mistake leaves them. The batch is written. Every delete of " +
        "Silver is soft: the next snapshot of the source that has a row brings it back"
    )

    // The next snapshot that has the rows brings them back.
    sql("INSERT INTO whole_emptied (id, name) VALUES (1, 'a'), (2, 'b2')")
    val back = snapshot(source)
    ingested(toSilver(source))
    silverOf(source) shouldBe Seq(
      (1, "a", back, false),
      (2, "b2", back, false),
      (3, "c", none, true)
    )
    assertLedger(source)
  }

  test("the run warns of a snapshot that marks more than half of the rows that are there alone") {
    table("whole_warned", (1, "a"), (2, "b"), (3, "c"), (4, "d"))
    val source =
      whole("whole_warned", more = "deletes: { strategy: deleted_flag, column: removed }")
    snapshot(source)
    ingested(toSilver(source))
    def warned(): Seq[String] =
      warnings(CapturedLogs.of(classOf[SilverSequence])(ingested(toSilver(source)))._2)

    // Half of them: no warning.
    sql("DELETE FROM whole_warned WHERE id IN (1, 2)")
    snapshot(source)
    warned() shouldBe empty
    // Every row that is there marked by its column: they are in the snapshot, and no warning.
    sql("UPDATE whole_warned SET removed = true")
    snapshot(source)
    warned() shouldBe empty
    silverOf(source).map(row => row._1 -> row._4) shouldBe
      Seq(1 -> true, 2 -> true, 3 -> true, 4 -> true)

    // Two of the three that are there: more than half, counted against those, by a rebuild too,
    // which an operator who sets change data off for the table of Bronze has the next batch be.
    sql("UPDATE whole_warned SET removed = false")
    sql("INSERT INTO whole_warned (id, name) VALUES (5, 'e')")
    val fourth = snapshot(source)
    ingested(toSilver(source))
    silverOf(source).filterNot(_._4).map(_._1) shouldBe Seq(3, 4, 5)
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(source).uri}` " +
          "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
      )
      .collect(): Unit
    sql("DELETE FROM whole_warned WHERE id IN (3, 4)")
    val last = snapshot(source)
    val (_, logged) = CapturedLogs.of(classOf[SilverSequence])(ingested(toSilver(source)))
    planOf(source, 5) shouldBe Rebuild(last, Some(fourth), None, Some(Unreadable.ChangeDataOff))
    warnings(logged) shouldBe Seq(
      s"the last snapshot of ${source.id} in its table of Bronze, its batch 5 at version $last, " +
        s"does not have 2 of the 3 rows that ${silver(source).uri} has of the source as there, " +
        s"and ${batch(source, 5).id} marks them deleted: more than half, as a table of the " +
        "source that was emptied by mistake leaves them. The batch is written. Every delete of " +
        "Silver is soft: the next snapshot of the source that has a row brings it back"
    )
    silverOf(source).filterNot(_._4).map(_._1) shouldBe Seq(5)
    assertLedger(source)
  }

  test("a range in which no batch of the source was committed marks nothing") {
    table("whole_fanned_a", (1, "a"), (2, "b"))
    table("whole_fanned_b", (1, "x"))
    val shared = s"bronze/fanned/${newSourceId().value.replace('.', '_')}"
    val ours = whole("whole_fanned_a", bronzeTable = Some(shared))
    val theirs = whole("whole_fanned_b", bronzeTable = Some(shared))
    val first = snapshot(ours)
    ingested(toSilver(ours))
    // The source no longer has the key 2, and no snapshot of it says so yet.
    sql("DELETE FROM whole_fanned_a WHERE id = 2")
    val other = snapshot(theirs)

    val none = ingested(toSilver(ours))

    planOf(ours, 2) shouldBe Range(first, other, None)
    (none.counts.rowsRead, none.counts.rowsWritten) shouldBe ((Some(0L), Some(0L)))
    silverOf(ours) shouldBe Seq((1, "a", first, false), (2, "b", first, false))

    // Its next snapshot says so.
    val next = snapshot(ours)
    ingested(toSilver(ours))
    silverOf(ours) shouldBe Seq((1, "a", next, false), (2, "b", next, true))
    assertLedger(ours)
    assertLedger(theirs)
  }

  test("the merge of a source marks no row of another source of its table, and reads none") {
    table("whole_shared_a", (1, "a"), (2, "b"))
    table("whole_shared_b", (1, "x"), (2, "y"))
    val shared = s"silver/shared/${newSourceId().value.replace('.', '_')}"
    val ours = whole("whole_shared_a", silverTable = Some(shared))
    val theirs = whole("whole_shared_b", silverTable = Some(shared))
    snapshot(ours)
    val ofTheirs = snapshot(theirs)
    // The configuration names the table for both.
    ingested(toSilver(ours, others = Seq(theirs.id)))
    ingested(toSilver(theirs, others = Seq(ours.id)))
    sql("DELETE FROM whole_shared_a WHERE id = 2")
    val next = snapshot(ours)

    ingested(toSilver(ours, others = Seq(theirs.id)))

    silverOf(ours) shouldBe Seq((1, "a", next, false), (2, "b", next, true))
    // The same keys of the other source are as they were.
    silverOf(theirs) shouldBe Seq((1, "x", ofTheirs, false), (2, "y", ofTheirs, false))
    // And the commit of the merge has files of the partition of its source alone.
    val (_, actions) = DeltaLog
      .forTable(spark, silver(ours).uri)
      .getChanges(versionAt(silver(ours)))
      .toSeq
      .head
    val files = actions.collect {
      case add: AddFile => add.path
      case remove: RemoveFile => remove.path
    }
    files should not be empty
    all(files) should startWith(s"${EngineColumns.SourceId}=${ours.id.value}/")
    assertLedger(ours)
    assertLedger(theirs)
  }

  test("a run that dies at any point of a range that marks leaves its marks in Silver once") {
    val points = Seq(
      FaultPoint.AfterPlan,
      FaultPoint.AfterRead,
      FaultPoint.AfterCounts,
      FaultPoint.AfterQuarantineWrite,
      FaultPoint.AfterSilverCommit,
      FaultPoint.BeforeStateCommit
    )
    points.zipWithIndex.foreach { case (point, n) =>
      withClue(s"dying at $point: ") {
        val name = s"whole_dying_$n"
        table(name, (1, "a"), (2, "b"), (3, "c"))
        sql(s"ALTER TABLE $name ADD COLUMN qty text")
        sql(s"UPDATE $name SET qty = '1'")
        // A column that Silver types, so that a row of a snapshot is set apart.
        val source = whole(
          name,
          more = "columns: { qty: { silver: { type: int } } }\nquality: { max_rejected_ratio: 0.9 }"
        )
        val first = snapshot(source)
        ingested(toSilver(source))
        // The order 2 gone, the order 1 changed, and the order 3 with a value that Silver
        // cannot take: it is in the snapshot, and no delete.
        sql(s"DELETE FROM $name WHERE id = 2")
        sql(s"UPDATE $name SET name = 'a2' WHERE id = 1")
        sql(s"UPDATE $name SET qty = 'many' WHERE id = 3")
        val head = snapshot(source)
        dies(source, point)

        toSilver(source) should (be(a[Outcome.Ingested]) or be(a[Outcome.RolledForward]))

        silverOf(source) shouldBe Seq(
          (1, "a2", head, false),
          (2, "b", head, true),
          (3, "c", first, false)
        )
        // One commit of the range, whichever run made it.
        versionAt(silver(source)) shouldBe 1L
        cursorOf(source).value shouldBe SilverCursor(head, None)
        statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"))
        // The row set apart is in the quarantine once, whichever run put it there.
        spark.read.format("delta").load(silverQuarantine(source).uri).count() shouldBe 1L
        toSilver(source) shouldBe a[Outcome.NothingNew]
      }
    }
  }
}
