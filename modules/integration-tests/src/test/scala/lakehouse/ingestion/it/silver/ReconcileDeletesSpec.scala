package lakehouse.ingestion.it.silver

import java.sql.Timestamp
import java.time.{Instant, OffsetDateTime}

import scala.util.Using

import io.circe.{Json, JsonObject}
import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Secret, Source}
import lakehouse.ingestion.core.control.{
  BatchId,
  BatchSeq,
  BatchStatus,
  FailureClass,
  Layer,
  LeaseKey,
  OperatorRequest,
  RunId,
  RunKind,
  RunStatus
}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.engine.delta.Lake
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.quarantine.{QuarantineBatch, QuarantineWriter}
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Reconcile, Unreadable}
import lakehouse.ingestion.engine.silver.{BronzeAsSource, MaskKey, SilverSequence}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CapturedLogs, Died}
import lakehouse.ingestion.logstore.CommitContext
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.functions.col
import org.scalatest.exceptions.TestFailedException
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A reconciliation of the deletes of a source (ADR-0028 §8), end to end: by the service, on a
 * real PostgreSQL, real Delta through the coordinated LogStore and a real control plane.
 *
 * A load by a watermark does not see the rows that its source deletes. A reconciliation reads
 * the keys that the source has, by its connector, and holds the rows that Silver has of the
 * source to them: one batch of the sequence of the source in Silver, of a kind of its own, which
 * marks the rows whose keys the source does not have, as of its clock less the safety margin of
 * the load, brings back those that are marked and whose keys it has, and leaves the cursor of
 * the sequence where it was.
 *
 * The clock is that of the source, which the tests do not set: a moment of a row is said by the
 * source, relative to its own now, and a test waits for the source to say that a moment has
 * passed, and never for a time of its own.
 */
final class ReconcileDeletesSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite {

  private val thisKey = MaskKey.of(new Secret("k" * 32)).value
  private val anotherKey = MaskKey.of(new Secret("z" * 32)).value

  // ---------------------------------------------------------------------------------------------
  // A table of the source, and a source that loads it by its watermark
  // ---------------------------------------------------------------------------------------------

  /** A table of the source with these rows, each changed an hour ago by the clock of the source. */
  private def table(name: String, rows: (Int, String)*): Unit =
    asOwner { c =>
      execute(
        c,
        s"CREATE TABLE $name (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
      )
      rows.foreach { case (id, value) =>
        execute(c, s"INSERT INTO $name VALUES ($id, '$value', now() - interval '1 hour')")
      }
    }

  /**
   * A source that loads a table of `sales` by its watermark, whose deletes are found by its keys
   * unless it says otherwise, with a table of Silver that is partitioned by source.
   *
   * @param margin the safety margin of its load, in seconds
   * @param deletes the section `deletes` of the file, whole
   * @param more what else the file says, whole lines
   */
  private def changing(
      name: String,
      margin: Int = 60,
      keys: String = "id",
      load: Option[String] = None,
      deletes: String = "deletes: { strategy: key_reconciliation }",
      more: String = ""
  ): Source = {
    val id = newSourceId().value
    val path = id.replace('.', '/')
    val byWatermark =
      s"{ mode: incremental, watermark: { column: updated_at, safety_margin: ${margin}s } }"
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
           |load: ${load.getOrElse(byWatermark)}
           |keys: [$keys]
           |$deletes
           |$more
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  private def sql(statement: String): Unit = asOwner(execute(_, statement))

  /** What the source says the time is, asked by the test. */
  private def clockOfTheSource(): Instant = asOwner { c =>
    Using.resource(c.createStatement()) { statement =>
      val rows = statement.executeQuery("SELECT clock_timestamp()")
      rows.next()
      rows.getObject(1, classOf[OffsetDateTime]).toInstant
    }
  }

  /** Waits until the source says that a moment has passed, by a second. */
  private def waitUntilAfter(moment: Instant): Unit = {
    val until = moment.plusSeconds(1)
    val deadline = System.nanoTime() + 120L * 1000000000L
    while (!clockOfTheSource().isAfter(until)) {
      if (System.nanoTime() > deadline) fail(s"the source never said that $until had passed")
      Thread.sleep(200)
    }
  }

  /**
   * Writes a row of the table again, changed at a moment that the next batch of Bronze reads:
   * the safety margin of the load before the now of the source, which the test then waits for
   * the source to be past.
   *
   * @return when the source says that the row was changed
   */
  private def written(name: String, id: Int, value: String, margin: Int = 60): Instant = {
    val at = asOwner { c =>
      Using.resource(c.createStatement()) { statement =>
        val rows = statement.executeQuery(
          s"INSERT INTO $name VALUES ($id, '$value', clock_timestamp() - interval '$margin seconds') " +
            "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, updated_at = EXCLUDED.updated_at " +
            "RETURNING updated_at"
        )
        rows.next()
        rows.getObject(1, classOf[OffsetDateTime]).toInstant
      }
    }
    waitUntilAfter(at.plusSeconds(margin.toLong))
    at
  }

  // ---------------------------------------------------------------------------------------------
  // The runs of a source, and what they left
  // ---------------------------------------------------------------------------------------------

  /** One run of the source into Bronze. */
  private def toBronze(of: Source): Outcome = launch(of, reading())

  /** One run of a reconciliation of the deletes of the source. */
  private def reconcile(
      of: Source,
      key: Option[MaskKey] = None,
      hooks: FaultHooks = FaultHooks.Off
  ): Outcome =
    reading(hooks).reconcile(
      SilverSequence
        .reconciling(of, Nil, key, spark, lakeRoot, database, stagesFrom, connectors.bind(of)),
      versionOf(of)
    )

  /** A reconciliation that dies at `point`, and whose lease then runs out. */
  private def diesReconciling(of: Source, at: FaultPoint): Unit = {
    intercept[Died](reconcile(of, hooks = hookAt(at)(_ => throw new Died)))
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

  private def rowsOfSilver(of: Source) =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)

  /** The rows of Silver of a source: the key, the name, and whether the row is marked. */
  private def silverOf(of: Source): Seq[(Int, String, Boolean)] = {
    val rows = rowsOfSilver(of)
    // A row that is marked has the moment of its mark, and no other row has one.
    rows
      .where(col(EngineColumns.IsDeleted) =!= col(EngineColumns.DeletedAt).isNotNull)
      .count() shouldBe 0
    rows
      .select("id", "name", EngineColumns.IsDeleted)
      .collect()
      .toSeq
      .map(row => (row.getInt(0), row.getString(1), row.getBoolean(2)))
      .sorted
  }

  /** What the engine says of the row of a key: its order, its version of Bronze, its batch. */
  private def saidOf(of: Source, id: Int): (Option[Timestamp], Long, Long) = {
    val row = rowsOfSilver(of)
      .where(col("id") === id)
      .select(EngineColumns.SourceOrder, EngineColumns.BronzeVersion, EngineColumns.BatchSeq)
      .head()
    (Option(row.getTimestamp(0)), row.getLong(1), row.getLong(2))
  }

  /** When the row of a key was marked, if it is. */
  private def deletedAtOf(of: Source, id: Int): Option[Timestamp] =
    Option(
      rowsOfSilver(of)
        .where(col("id") === id)
        .select(EngineColumns.DeletedAt)
        .head()
        .getTimestamp(0)
    )

  /** What the last commit of the table of Silver of a source says of itself. */
  private def saidByTheLastCommit(of: Source): String = {
    val log = DeltaLog.forTable(spark, silver(of).uri)
    log
      .getChanges(log.update().version)
      .toSeq
      .flatMap(_._2)
      .collectFirst { case info: CommitInfo => info.userMetadata }
      .flatten
      .value
  }

  /** A source that Bronze and Silver have read once, with its table. */
  private def read(name: String, rows: (Int, String)*)(source: => Source): Source = {
    table(name, rows: _*)
    val made = source
    ingested(toBronze(made))
    ingested(toSilver(made))
    made
  }

  // ---------------------------------------------------------------------------------------------
  // What a reconciliation marks, and what it records
  // ---------------------------------------------------------------------------------------------

  test("a reconciliation marks the rows whose keys the source no longer has, as of its clock") {
    val source = read("rec_marked", (1, "a"), (2, "b"), (3, "c"))(changing("rec_marked"))
    val cursor = cursorOf(source).value
    val ofBronze = saidOf(source, 2)._2
    sql("DELETE FROM rec_marked WHERE id = 2")
    val before = clockOfTheSource()

    // At INFO, which the configuration of the tests does not let through by itself.
    val (done, logged) =
      CapturedLogs.under(classOf[SilverSequence].getName, Level.INFO)(ingested(reconcile(source)))

    val after = clockOfTheSource()
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", true), (3, "c", false))

    // The batch: of its kind, with a plan that names the cursor and no range, and with what the
    // source said the time was, which the test asked around it.
    val record = batch(source, 2)
    record.kind shouldBe RunKind.Reconcile
    record.status shouldBe BatchStatus.Committed
    planOf(source, 2) shouldBe Reconcile(cursor.bronzeVersion, None)
    record.inputs shouldBe None
    val said = record.sourceClock.value
    withClue(s"the source said $said, between $before and $after: ") {
      said.isBefore(before.minusSeconds(5)) shouldBe false
      said.isAfter(after.plusSeconds(5)) shouldBe false
    }
    // The mark: the clock less the margin as the order of the row from then on, the version of
    // Bronze that the row had, and the batch that marked it.
    saidOf(source, 2) shouldBe ((Some(Timestamp.from(said.minusSeconds(60))), ofBronze, 2L))
    saidOf(source, 1)._3 shouldBe 1L
    // The commit of the table says the same clock, with its run and its batch.
    saidByTheLastCommit(source) should include(s""""source_clock":"$said"""")
    saidByTheLastCommit(source) should include(s""""run_id":"${done.run}"""")

    // The run: of its kind, asked for by no operator, with the keys that it read and the rows
    // that it marked.
    val run = runOf(done.run)
    (run.start.kind, run.start.request, run.status) shouldBe
      ((RunKind.Reconcile, None, RunStatus.Succeeded))
    (run.counts.rowsRead, run.counts.rowsWritten, run.counts.rowsRejected) shouldBe
      ((Some(2L), Some(1L), Some(0L)))
    logged.filter(_.level == Level.INFO).map(_.message).exists { line =>
      line.contains("holds the 3 rows") && line.contains("it marks 1 deleted") &&
      line.contains("brings back 0")
    } shouldBe true
    // A third of the rows: nothing to warn of.
    logged.filter(_.level == Level.WARN) shouldBe empty

    // The cursor is where it was, and the batch is the last of its sequence: Silver has nothing
    // new of Bronze.
    cursorOf(source).value shouldBe cursor
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"))
    toSilver(source) shouldBe a[Outcome.NothingNew]
    // Run again, it reads the keys again, and finds nothing: a commit of its transaction alone.
    val again = ingested(reconcile(source))
    again.counts.rowsWritten shouldBe Some(0L)
    versionAt(silver(source)) shouldBe 2L
    batch(source, 3).sourceClock.value.isBefore(said) shouldBe false
  }

  test("a key that is back is live again, and has the values of its image once that comes") {
    // ADR-0028 §8: deleted, marked, written again, and reconciled again before its image
    // reaches Silver, which is behind Bronze, as Bronze is behind the source.
    val source = read("rec_back", (1, "a"), (2, "b"))(changing("rec_back"))
    sql("DELETE FROM rec_back WHERE id = 1")
    ingested(reconcile(source))
    val marked = batch(source, 2).sourceClock.value
    silverOf(source) shouldBe Seq((1, "a", true), (2, "b", false))
    val ofTheMark = saidOf(source, 1)._1.value

    // Written again once the source is past the first reconciliation, so that its image is
    // after the mark.
    waitUntilAfter(marked.plusSeconds(1))
    val again = written("rec_back", 1, "written again")
    Timestamp.from(again).after(ofTheMark) shouldBe true

    ingested(reconcile(source))
    // Back, with the values that Silver has, which are those of before, and the order of its
    // mark: the moment of this reconciliation, less the margin, is after the image.
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", false))
    saidOf(source, 1)._1.value shouldBe ofTheMark
    batch(source, 3).sourceClock.value.minusSeconds(60).isAfter(again) shouldBe true

    ingested(toBronze(source))
    ingested(toSilver(source))
    silverOf(source) shouldBe Seq((1, "written again", false), (2, "b", false))
    saidOf(source, 1)._1.value shouldBe Timestamp.from(again)
  }

  test("a key written by a transaction that is open while the keys are read is back by its image") {
    // ADR-0028 §8: the transaction took its timestamp before the keys were read, and commits
    // within the margin. Its key is not among them, and its image is after the mark.
    val margin = 10
    val source = read("rec_open", (1, "a"), (2, "b"))(changing("rec_open", margin))
    sql("DELETE FROM rec_open WHERE id = 2")

    val wrote = Using.resource(ownersConnection()) { open =>
      open.setAutoCommit(false)
      val at = Using.resource(open.createStatement()) { statement =>
        val rows = statement.executeQuery(
          "INSERT INTO rec_open VALUES (2, 'written again', now()) RETURNING updated_at"
        )
        rows.next()
        rows.getObject(1, classOf[OffsetDateTime]).toInstant
      }
      ingested(reconcile(source))
      open.commit()
      at
    }

    // Marked: the read of the keys did not see the row, and the mark is before its timestamp.
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", true))
    val ofTheMark = saidOf(source, 2)._1.value
    withClue("the reconciliation asked the clock within the margin of the transaction: ") {
      Timestamp.from(wrote).after(ofTheMark) shouldBe true
    }

    // Once the source is the margin past it, Bronze reads the image, and Silver applies it.
    waitUntilAfter(wrote.plusSeconds(margin.toLong))
    ingested(toBronze(source))
    ingested(toSilver(source))
    silverOf(source) shouldBe Seq((1, "a", false), (2, "written again", false))
    saidOf(source, 2)._1.value shouldBe Timestamp.from(wrote)
  }

  test("a reconciliation warns where it marks more than half of the rows, and says no key") {
    table("rec_emptied", (1, "K-ALPHA-7781"), (2, "K-BRAVO-7782"), (3, "K-CHARLIE-7783"))
    val source = changing("rec_emptied", keys = "name")
    ingested(toBronze(source))
    ingested(toSilver(source))
    sql("DELETE FROM rec_emptied WHERE id <> 1")

    val (_, logged) = CapturedLogs.under("lakehouse", Level.INFO)(ingested(reconcile(source)))

    silverOf(source).map(row => (row._1, row._3)) shouldBe Seq((1, false), (2, true), (3, true))
    val warned = logged.filter(_.level == Level.WARN).map(_.message)
    warned.count(_.contains("do not have 2 of the 3 rows")) shouldBe 1
    warned.exists(_.contains("more than half")) shouldBe true
    // Counts and moments alone: no value of a key of the source is in what is logged.
    logged.map(_.message).filter(_.contains("K-")) shouldBe empty
  }

  test("the keys of a reconciliation are masked as the rows are, and under another key refused") {
    val masked = "columns: { name: { silver: { mask: hmac } } }"
    table("rec_masked", (1, "ana@example.com"), (2, "luis@example.com"))
    val source = changing("rec_masked", keys = "name", more = masked)
    ingested(toBronze(source))
    ingested(toSilver(source, Some(thisKey)))
    sql("DELETE FROM rec_masked WHERE id = 2")

    // By another key every row would be one whose key the source does not have.
    val refused = failed(reconcile(source, Some(anotherKey)))
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include("is not the one that masked the rows that Silver has")
    statuses(source) shouldBe Seq((1L, "COMMITTED"))
    versionAt(silver(source)) shouldBe 0L

    ingested(reconcile(source, Some(thisKey)))
    silverOf(source) shouldBe Seq(
      (1, thisKey.token("ana@example.com"), false),
      (2, thisKey.token("luis@example.com"), true)
    )
  }

  test(
    "a rebuild from a cursor keeps what a reconciliation marked, and an image after it is back"
  ) {
    // ADR-0028 §9: Bronze does not have what a reconciliation marked, and a rebuild that nobody
    // asked for, since its range cannot be read, does not bring it back.
    val name = "rec_rebuilt"
    asOwner { c =>
      execute(
        c,
        s"CREATE TABLE $name (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL, " +
          "qty smallint)"
      )
      (1 to 4).foreach { id =>
        execute(c, s"INSERT INTO $name VALUES ($id, 'n$id', now() - interval '1 hour', $id)")
      }
    }
    val source = changing(name, more = "schema: { on_type_change: widen }")
    ingested(toBronze(source))
    ingested(toSilver(source))
    sql(s"DELETE FROM $name WHERE id IN (2, 4)")
    ingested(reconcile(source))
    val said = batch(source, 2).sourceClock.value
    val cursor = cursorOf(source).value
    val ofTheMark = saidOf(source, 2)
    silverOf(source) shouldBe
      Seq((1, "n1", false), (2, "n2", true), (3, "n3", false), (4, "n4", true))

    // The source widens a column, which Bronze follows and Silver cannot read as a range; and
    // it writes one of the keys again, after its mark.
    waitUntilAfter(said.plusSeconds(1))
    sql(s"ALTER TABLE $name ALTER COLUMN qty TYPE integer")
    val again = written(name, 4, "written again")
    val head = ingested(toBronze(source)).outputs
      .find(_.table == source.targets.bronze.table)
      .value
      .version
      .value

    // Two hours after the reconciliation, by the clock of the engine.
    val rebuilt = service(at = Now.plusSeconds(7200))
      .run(
        SilverSequence.of(source, Nil, None, spark, lakeRoot, database, stagesFrom),
        versionOf(source),
        None
      )

    ingested(rebuilt).batch.seq.value shouldBe 3L
    planOf(source, 3) shouldBe
      Rebuild(head, Some(cursor.bronzeVersion), None, Some(Unreadable.TypeChanged))
    silverOf(source) shouldBe
      Seq((1, "n1", false), (2, "n2", true), (3, "n3", false), (4, "written again", false))
    // The row that is marked has the order of its mark and the version of Bronze that it had,
    // from the batch that wrote it now, and the moment at which the reconciliation marked it.
    saidOf(source, 2) shouldBe ((ofTheMark._1, ofTheMark._2, 3L))
    ofTheMark._1.value shouldBe Timestamp.from(said.minusSeconds(60))
    deletedAtOf(source, 2) shouldBe Some(Timestamp.from(Now))
    // The image that the source wrote after the mark is the row, with its own order.
    saidOf(source, 4)._1.value shouldBe Timestamp.from(again)
    deletedAtOf(source, 4) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // What is not reconciled
  // ---------------------------------------------------------------------------------------------

  // ---------------------------------------------------------------------------------------------
  // A reset of the state of the source in Silver
  // ---------------------------------------------------------------------------------------------

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  test("after a reset of Silver, what a reconciliation marked is back, and that is said") {
    // ADR-0028 §9: a rebuild with no cursor keeps no mark of a reconciliation.
    val source = read("rec_reset", (1, "a"), (2, "b"), (3, "c"))(changing("rec_reset"))
    sql("DELETE FROM rec_reset WHERE id = 2")
    ingested(reconcile(source))
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", true), (3, "c", false))
    val head = cursorOf(source).value.bronzeVersion

    // The reset says that the source is to be reconciled after the next run.
    val asked = OperatorRequest.of("ops.oncall", "the keys are masked another way").value
    val reset = actions.resetSilver(source, versionOf(source), asked) match {
      case done: OperatorActions.Outcome.Done => done
      case other => fail(s"the state was not reset: $other")
    }
    reset.warnings shouldBe Seq(
      s"the deletes of ${source.id} are found by its keys, and what a reconciliation marked is " +
        "in Silver alone: the next run into Silver brings those rows back as they are in " +
        "Bronze, until a reconciliation marks them again. Run reconcile-deletes after it"
    )

    // Until the run that makes the rows again, there is nothing to reconcile: no cursor.
    val (none, saidOfNone) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO) {
      reconcile(source)
    }
    none shouldBe a[Outcome.NothingNew]
    saidOfNone
      .map(_.message)
      .exists(
        _.contains(s"Silver has no cursor of ${source.id}: no batch of")
      ) shouldBe true
    statuses(source).map(_._2).distinct shouldBe Seq("COMMITTED")

    // The rebuild with no cursor: the row is back as Bronze has it, and the run says so.
    val (rebuilt, said) = CapturedLogs.under(classOf[SilverSequence].getName, Level.INFO) {
      ingested(toSilver(source))
    }
    planOf(source, rebuilt.batch.seq.value) shouldBe Rebuild(head, None, None)
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", false), (3, "c", false))
    said.filter(_.level == Level.WARN).map(_.message) shouldBe Seq(
      s"${silver(source).uri} has 1 row of ${source.id} marked deleted, which Bronze does not " +
        s"say, and ${app(source)}#${rebuilt.batch.seq.value}, a rebuild with no cursor, as after " +
        "a reset of the state of the source in Silver, keeps none of them: they are back as " +
        "Bronze has them, until a reconciliation marks them again. Run reconcile-deletes for " +
        s"${source.id}"
    )

    // And the next reconciliation marks it again.
    ingested(reconcile(source))
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", true), (3, "c", false))
  }

  test("the first run of a source into Silver says nothing of what a reconciliation marked") {
    table("rec_first_run", (1, "a"))
    val source = changing("rec_first_run")
    ingested(toBronze(source))

    val (_, said) = CapturedLogs.under(classOf[SilverSequence].getName, Level.INFO) {
      ingested(toSilver(source))
    }
    said.filter(_.level == Level.WARN) shouldBe empty
  }

  test("a source that Silver has no state of has nothing to reconcile, and no batch") {
    table("rec_first", (1, "a"))
    val source = changing("rec_first")
    ingested(toBronze(source))

    val nothing = reconcile(source)
    nothing shouldBe a[Outcome.NothingNew]
    // Its plan saw no cursor of Silver, which its run says (P11.3).
    runOf(nothing.asInstanceOf[Outcome.NothingNew].run).nothingPlanned shouldBe
      Some(JsonObject("cursor" -> Json.Null))

    statuses(source) shouldBe empty
    isThere(silver(source)) shouldBe false
  }

  test("the deletes of a source that does not say that its keys find them are not reconciled") {
    table("rec_whole", (1, "a"))
    val sources = Seq(
      "the source says no way to find them, and its load is full" ->
        changing("rec_whole", load = Some("{ mode: full }"), deletes = ""),
      "a column of the source marks a row, removed" ->
        changing("rec_whole", deletes = "deletes: { strategy: deleted_flag, column: removed }")
    )
    sources.foreach { case (why, source) =>
      withClue(s"$why: ") {
        val refused = failed(reconcile(source))

        refused.failure shouldBe FailureClass.Permanent
        refused.message shouldBe
          s"the deletes of ${source.id} are not found by its keys: $why. A reconciliation " +
          "holds the rows of Silver to the keys of a source that says so (deletes.strategy: " +
          "key_reconciliation), and to no other. Nothing was planned, read or written"
        statuses(source) shouldBe empty
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A run that dies, and the run after it
  // ---------------------------------------------------------------------------------------------

  // A reconciliation that dies at each point, with each of the two runs that may come after it,
  // is in the matrix of faults (`SilverFaultMatrixSpec`); here, what each of the two says.

  test("a run into Silver gives up a reconciliation that is not written, ends well, and goes on") {
    Seq(FaultPoint.AfterPlan, FaultPoint.AfterRead, FaultPoint.AfterCounts).zipWithIndex.foreach {
      case (point, n) =>
        withClue(s"dying at $point: ") {
          val name = s"rec_left_$n"
          val source = read(name, (1, "a"), (2, "b"))(changing(name))
          sql(s"DELETE FROM $name WHERE id = 2")
          diesReconciling(source, point)

          // It reads what Bronze has of the source, and nothing of the source itself.
          val left = toSilver(source) match {
            case left: Outcome.LeftToItsKind => left
            case other => fail(s"the batch was not left to its kind: $other")
          }

          left.reason should include(s"is a reconciliation of the deletes of ${source.id}")
          statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"))
          val record = batch(source, 2)
          record.abandoned.value.by shouldBe Some(left.run)
          record.abandoned.value.reason shouldBe left.reason
          record.sourceClock shouldBe None
          // The run succeeded, with nothing written, and its lease is given up.
          val run = runOf(left.run)
          (run.start.kind, run.status, run.counts.rowsWritten) shouldBe
            ((RunKind.Regular, RunStatus.Succeeded, Some(0L)))
          silverOf(source) shouldBe Seq((1, "a", false), (2, "b", false))
          versionAt(silver(source)) shouldBe 0L

          // The next run of the source plans what it is for, and the next reconciliation reads
          // the keys anew, under the number after the one that was given up.
          toSilver(source) shouldBe a[Outcome.NothingNew]
          ingested(reconcile(source)).batch.seq.value shouldBe 3L
          silverOf(source) shouldBe Seq((1, "a", false), (2, "b", true))
        }
    }
  }

  test("a run into Silver commits a reconciliation that is written, with the clock of its commit") {
    Seq(FaultPoint.AfterSilverCommit, FaultPoint.BeforeStateCommit).zipWithIndex.foreach {
      case (point, n) =>
        withClue(s"dying at $point: ") {
          val name = s"rec_written_$n"
          val source = read(name, (1, "a"), (2, "b"))(changing(name))
          sql(s"DELETE FROM $name WHERE id = 2")
          diesReconciling(source, point)

          toSilver(source) shouldBe a[Outcome.RolledForward]

          silverOf(source) shouldBe Seq((1, "a", false), (2, "b", true))
          val record = batch(source, 2)
          (record.kind, record.status) shouldBe ((RunKind.Reconcile, BatchStatus.Committed))
          // Read from the commit of the table: the run that was told it is dead.
          saidByTheLastCommit(source) should
            include(s""""source_clock":"${record.sourceClock.value}"""")
          versionAt(silver(source)) shouldBe 1L
        }
    }
  }

  test("a reconciliation finishes first the batch that a run into Silver left planned") {
    val source = read("rec_after", (1, "a"), (2, "b"))(changing("rec_after"))
    written("rec_after", 3, "c")
    val head = ingested(toBronze(source)).outputs
      .find(_.table == source.targets.bronze.table)
      .value
      .version
      .value
    sql("DELETE FROM rec_after WHERE id = 2")
    dies(source, FaultPoint.AfterPlan)

    // The range of the run that died: read and merged as that run would have, by this one.
    val finished = ingested(reconcile(source))

    planOf(source, 2) shouldBe a[Range]
    batch(source, 2).kind shouldBe RunKind.Regular
    batch(source, 2).committedBy shouldBe Some(finished.run)
    runOf(finished.run).start.kind shouldBe RunKind.Reconcile
    // What its plan says is of a run of another invocation: the next plans anew.
    finished.next shouldBe Outcome.Next.Afresh
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", false), (3, "c", false))
    cursorOf(source).value.bronzeVersion shouldBe head

    // And the next reconciles, with the cursor where that batch left it.
    val reconciled = ingested(reconcile(source))
    planOf(source, 3) shouldBe Reconcile(head, None)
    reconciled.next shouldBe Outcome.Next.Ends
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", true), (3, "c", false))
    cursorOf(source).value.bronzeVersion shouldBe head
  }

  test(
    "a reconciliation does not finish a batch whose number another control plane has in the " +
      "quarantine of Silver, and says the command that reads its rows again"
  ) {
    val source = read("rec_whose", (1, "a"), (2, "b"))(changing("rec_whose"))
    written("rec_whose", 3, "c")
    ingested(toBronze(source))
    dies(source, FaultPoint.AfterPlan)
    // Another control plane over the lake planned the same number, and set a record apart.
    val stranger = RunId.generate()
    val second = BatchId(app(source), BatchSeq.of(2).value)
    val session = spark
    import session.implicits._
    new QuarantineWriter(
      new Lake(lakeRoot, spark.sessionState.newHadoopConf()),
      delta,
      CommitContext.forRun(stranger.uuid)
    ).write(
      silverQuarantine(source),
      QuarantineBatch(stranger, source.id, second, Now),
      Seq(("rec_whose", "{\"id\":8}", 2L)).toDF("_source_file", "_record", "_bronze_version")
    )
    val left = versionAt(silver(source))

    // The range of the run that died is finished by a reconciliation as by a run of the
    // source (ADR-0028 §8), and asked whose it is the same (ADR-0037 §8).
    val refused = failed(reconcile(source))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(s"${silverQuarantine(source).uri} has $second already")
    refused.message should include(s"the run $stranger, which this control plane does not have")
    // The next batch of a reconciliation is one more of its own, which reads no row: the rows
    // of the batch that is given up come with a run of the source.
    refused.message should include(s"is run again (run --source ${source.id} --layer silver)")
    refused.message should not include s"is run again (reconcile-deletes"
    batch(source, 2).status shouldBe BatchStatus.Planned
    versionAt(silver(source)) shouldBe left
    // What the other writer left is what the ledger of the source says of its quarantine.
    val said = intercept[TestFailedException](assertSilverLedger(source)).getMessage
    said should include(s"CommitOfNoRun: the commit of batch 2 at version 0 of")
    said should include(s"says the run $stranger, which the source does not have")
    leftWithAnothers(source)
  }
}
