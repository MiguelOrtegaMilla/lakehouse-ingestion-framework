package lakehouse.ingestion.it.ingestion

import java.sql.Timestamp
import java.time.{Clock, Instant, OffsetDateTime, ZoneOffset}

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.util.Using

import io.circe.{Json, JsonObject}
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.state.StoredWatermark
import lakehouse.ingestion.core.watermark.{BackfillRange, WatermarkHorizon, WatermarkPlan}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.connector._
import lakehouse.ingestion.engine.control.{Backfills, ControlSchema, Leases, SavedStates}
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  KernelSequenceStates,
  Lake,
  SequenceState,
  SequenceStates
}
import lakehouse.ingestion.engine.jdbc.JdbcSourceConnector
import lakehouse.ingestion.engine.quarantine.QuarantineReader
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.it.ingestion.BackfillSpec.Rejecting
import lakehouse.ingestion.it.support.{CapturedLogs, Died}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.logstore.CommitContext
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A backfill of a table of a database from end to end (ADR-0021 §5, P7.6): a range of its
 * watermark read in chunks, on a sequence of its own, with the JDBC connector, on a real
 * PostgreSQL as its source, a real Delta on the coordinated LogStore and a real control plane.
 * It is created by its first run and resumed by the next, refused with other arguments, held to
 * the configuration it was created with, recovered as any batch is, and run beside the regular
 * sequence of its source on the same table, which it neither waits for nor touches. The
 * records that its chunks set apart are in the quarantine of its source, and count by the run
 * that set them apart.
 *
 * The rows are stamped in 2025, far behind the clock of the server, which no test sets: what a
 * chunk reads is decided by the range and the chunk alone. Each test ends with the ledger of
 * the source, of every sequence of it.
 */
final class BackfillSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with JdbcIngestionSuite {

  private val asked = OperatorRequest.of("ops.oncall", "the history before go-live").toOption.get

  private def day(n: Int): Instant = Instant.parse(f"2025-01-$n%02dT00:00:00Z")

  // -----------------------------------------------------------------------------------------------
  // A source of a table of changes, and a backfill of it
  // -----------------------------------------------------------------------------------------------

  private def tableOf(id: String): String = s"public.${id.replace('.', '_')}"

  /**
   * A source that reads its own table by a watermark column.
   *
   * @param watermark the settings of the watermark after its column, as a file writes them
   * @param range the widest stretch of the watermark that a batch takes; none, unless said
   */
  private def watermarked(
      id: String,
      column: String = "updated_at",
      watermark: String = "safety_margin: 1h",
      range: Option[String] = None
  ): Source =
    jdbcSource(
      tableOf(id),
      load = s"""load:
                 |  mode: incremental
                 |  watermark: { column: $column, $watermark }
                 |  ${range.fold("")(widest => s"max_batch_range: $widest")}""".stripMargin,
      id = id
    )

  /** A source of a table of changes of its own, made empty: each row with when it changed. */
  private def changes(watermark: String = "safety_margin: 1h", range: Option[String] = None) = {
    val id = newSourceId().value
    asOwner(
      execute(
        _,
        s"CREATE TABLE ${tableOf(id)} (id int PRIMARY KEY, updated_at timestamptz NOT NULL, " +
          "created_at timestamptz NOT NULL DEFAULT '2025-01-01T00:00:00Z')"
      )
    )
    watermarked(id, watermark = watermark, range = range)
  }

  /** Rows of the table of a source, each stamped as the test says. */
  private def stamped(of: Source, rows: (Int, Instant)*): Unit =
    asOwner { c =>
      Using.resource(
        c.prepareStatement(s"INSERT INTO ${tableOf(of.id.value)} (id, updated_at) VALUES (?, ?)")
      ) { statement =>
        rows.foreach { case (id, at) =>
          statement.setInt(1, id)
          statement.setObject(2, OffsetDateTime.ofInstant(at, ZoneOffset.UTC))
          statement.executeUpdate(): Unit
        }
      }
    }

  private def backfillId(id: String): BackfillId = BackfillId.parse(id).value

  /** One run of a backfill, as the command runs one for each chunk. */
  private def backfill(
      of: Source,
      id: String,
      from: Instant,
      to: Instant,
      chunk: Option[FiniteDuration] = Some(1.day),
      by: IngestionService = reading()
  ): Outcome =
    by.backfill(
      of,
      versionOf(of),
      BackfillRequest(backfillId(id), BackfillRange.of(from, to).value, chunk),
      asked
    )

  /** The runs of a backfill until one says that there is no more, as the command chains them. */
  private def throughout(
      of: Source,
      id: String,
      from: Instant,
      to: Instant,
      chunk: Option[FiniteDuration] = Some(1.day)
  ): Seq[Outcome.Ingested] = {
    val done = ArrayBuffer.empty[Outcome.Ingested]
    while (done.lastOption.forall(_.next != Outcome.Next.Ends)) {
      withClue(s"after ${done.size} chunks: ")(done.size should be < 20)
      done += ingested(backfill(of, id, from, to, chunk))
    }
    done.toSeq
  }

  private def recordOf(of: Source, id: String): Option[BackfillRecord] =
    database.run(Backfills.find(_, of.id, Layer.Bronze, backfillId(id)))

  private def chunkOf(of: Source, id: String, seq: Long): BatchId =
    BatchId(TxnAppId.backfill(of.id, Layer.Bronze, backfillId(id)), BatchSeq.of(seq).value)

  private def windowOf(batch: BatchId): WatermarkPlan =
    WatermarkPlan.fromJson(batchOf(batch).plan).value

  private def progressOf(of: Source, id: String): Option[Instant] =
    recordOf(of, id).flatMap(_.progress).map(p => StoredWatermark.fromJson(p.watermark).value.value)

  private def backfillLease(of: Source, id: String): LeaseKey =
    LeaseKey.backfill(of.id, Layer.Bronze, backfillId(id))

  private def holderOfBackfill(of: Source, id: String): Option[RunId] =
    database.run(Leases.find(_, backfillLease(of, id))).flatMap(_.holder).map(_.run)

  /** The lease of a backfill runs out in the database, whatever its holder believes of it. */
  private def expireBackfill(of: Source, id: String): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
      backfillLease(of, id).value
    ) shouldBe 1: Unit
  }

  /** The batches of every sequence of a source: its sequence, number, status and kind. */
  private def sequencesOf(of: Source): Seq[(String, Long, String, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT txn_app_id, batch_seq::text, status, run_kind FROM control.ingestion_batch " +
        "WHERE source_id = ? ORDER BY 1, 2",
      of.id.value
    ).map(row => (row(0), row(1).toLong, row(2), row(3)))
  }

  /** The rows of a source in its Bronze table: id, batch number and run. */
  private def copiesOf(of: Source): Seq[(Int, Long, String)] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id", "_batch_seq", "_run_id")
      .collect()
      .map(row => (row.getInt(0), row.getLong(1), row.getString(2)))
      .sorted
      .toSeq

  /** A run of a backfill that was refused for good, with nothing planned and its lease free. */
  private def refused(of: Source, id: String, outcome: Outcome): String = outcome match {
    case Outcome.Failed(run, FailureClass.Permanent, message) =>
      val record = runOf(run)
      record.start.kind shouldBe RunKind.Backfill
      record.start.backfill shouldBe Some(backfillId(id))
      record.start.request shouldBe Some(asked)
      record.status shouldBe RunStatus.Failed
      record.batch shouldBe None
      holderOfBackfill(of, id) shouldBe None
      message should include("Nothing was")
      message
    case other => fail(s"the backfill was not refused: $other")
  }

  // -----------------------------------------------------------------------------------------------
  // A range read in chunks
  // -----------------------------------------------------------------------------------------------

  test("a backfill reads (from, to] in chunks on a sequence of its own, and not the state") {
    // The regular sequence starts in 2026: a backfill is how what is before it is read.
    val orders = changes(watermark = "safety_margin: 1h, start: \"2026-01-01T00:00:00Z\"")
    stamped(
      orders,
      0 -> Instant.parse("2024-12-31T00:00:00Z"),
      1 -> day(1), // at from: not in the range
      2 -> day(1).plusNanos(1000),
      3 -> day(2).plusSeconds(12 * 3600),
      4 -> day(4), // at to: in the range
      5 -> day(4).plusNanos(1000),
      6 -> Instant.parse("2026-03-01T00:00:00Z")
    )

    val chunks = throughout(orders, "history-2025", day(1), day(4))

    chunks.map(_.batch) shouldBe (1L to 3L).map(chunkOf(orders, "history-2025", _))
    chunks.map(_.next == Outcome.Next.Ends) shouldBe Seq(false, false, true)
    // Each chunk is a day of the range, the first after from and the last up to to.
    chunks.map(chunk => windowOf(chunk.batch)).map(w => (w.lower, w.upper)) shouldBe Seq(
      (Some(day(1)), day(2)),
      (Some(day(2)), day(3)),
      (Some(day(3)), day(4))
    )
    val runs = chunks.map(_.run.toString)
    copiesOf(orders) shouldBe Seq((2, 1L, runs(0)), (3, 2L, runs(1)), (4, 3L, runs(2)))
    chunks.foreach { chunk =>
      val run = runOf(chunk.run)
      run.start.kind shouldBe RunKind.Backfill
      run.start.txnAppId shouldBe TxnAppId.backfill(
        orders.id,
        Layer.Bronze,
        backfillId("history-2025")
      )
      run.start.request shouldBe Some(asked)
      run.status shouldBe RunStatus.Succeeded
      batchOf(chunk.batch).kind shouldBe RunKind.Backfill
    }

    // Its progress is its own, and the state of the source is not touched.
    val record = recordOf(orders, "history-2025").value
    record.createdBy shouldBe chunks.head.run
    record.chunk shouldBe 1.day
    (record.from, record.to) shouldBe ((day(1), day(4)))
    record.progress.map(p => (p.lastCommitted.value, p.updatedBy)) shouldBe Some(
      (3L, chunks(2).run)
    )
    progressOf(orders, "history-2025") shouldBe Some(day(4))
    record.completedAt should not be empty
    stateOf(orders) shouldBe None
    holderOf(orders) shouldBe None
    holderOfBackfill(orders, "history-2025") shouldBe None

    // The commit of each chunk says the backfill as it was created, how far the chunk leaves
    // it, and whether the chunk ends its range (ADR-0037 §9): what makes the backfill again in
    // a control plane that lost it.
    val said = chunks.map { chunk =>
      val version = delta.committedAt(bronze(orders), chunk.batch).value
      CommitMetadata.stateOf(commitSays(orders, version)).value
    }
    said.map(_.backfill.value) shouldBe Seq(false, false, true).map { last =>
      CommitMetadata.State.Backfill(day(1), day(4), 1.day, complete = last)
    }
    said.map(_.watermark) shouldBe chunks.map(chunk => saidAfter(orders, chunk.batch).watermark)
    said.last.watermark shouldBe record.progress.map(_.watermark)

    // A backfill that is complete has nothing more to read, and its run ends well.
    val after = backfill(orders, "history-2025", day(1), day(4))
    after shouldBe Outcome.NothingNew(after.run)
    runOf(after.run).status shouldBe RunStatus.Succeeded
    sequencesOf(orders).map(_._2) shouldBe Seq(1L, 2L, 3L)
    assertLedger(orders)
  }

  /** What the control plane has that the looks at the sequence of a backfill found. */
  private def foundOfBackfill(of: Source, id: String): Seq[(String, String, String, String)] =
    asSuperuser { c =>
      query(
        c,
        "SELECT batch_seq::text, outcome, coalesce(taken_from, '-'), run_id::text " +
          "FROM control.saved_state WHERE txn_app_id = ? ORDER BY saved_state_id",
        TxnAppId.backfill(of.id, Layer.Bronze, backfillId(id)).value
      ).map(row => (row.head, row(1), row(2), row(3)))
    }

  /** What the table of Bronze of a source has saved of the sequence of a backfill, if any. */
  private def savedOfBackfill(of: Source, id: String): Option[SequenceState] =
    new KernelSequenceStates(spark, delta)
      .read(bronze(of), TxnAppId.backfill(of.id, Layer.Bronze, backfillId(id))) match {
      case SequenceStates.Read.Saved(said) => Some(said)
      case _ => None
    }

  test(
    "the run that completes a backfill saves the state of its sequence in the table, and so " +
      "does the one that rolls its last chunk forward"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))

    // No batch of the sequence comes after its last chunk: the commit of that chunk is the
    // last thing that says its state, and it leaves the log in time (ADR-0037 §2).
    val first = ingested(backfill(orders, "kept", day(1), day(3)))
    first.next should not be Outcome.Next.Ends
    savedOfBackfill(orders, "kept") shouldBe None
    foundOfBackfill(orders, "kept") shouldBe empty

    val last = ingested(backfill(orders, "kept", day(1), day(3)))

    last.next shouldBe Outcome.Next.Ends
    recordOf(orders, "kept").value.completedAt should not be empty
    val saved = savedOfBackfill(orders, "kept").value
    (saved.batch.map(_.value), saved.from) shouldBe ((Some(2L), SequenceState.From.Commit))
    saved.state.controlPlane shouldBe database.run(ControlSchema.identity)
    saved.run shouldBe last.run
    saved.savedBy.map(_.run) shouldBe Some(last.run)
    foundOfBackfill(orders, "kept") shouldBe Seq(("2", "saved", "commit", last.run.toString))
    assertLedger(orders)
    // Run again, the backfill is complete, and nothing more is said to the table.
    val version = DeltaLog.forTable(spark, bronze(orders).uri).update().version
    backfill(orders, "kept", day(1), day(3)) shouldBe a[Outcome.NothingNew]
    DeltaLog.forTable(spark, bronze(orders).uri).update().version shouldBe version

    // One that dies with its last chunk written: the run that rolls it forward saves.
    ingested(backfill(orders, "rolled", day(1), day(3)))
    intercept[Died](
      backfill(
        orders,
        "rolled",
        day(1),
        day(3),
        by = reading(hookAt(FaultPoint.AfterBronzeCommit) { _ =>
          throw new Died
        })
      )
    )
    val dead = holderOfBackfill(orders, "rolled").value
    savedOfBackfill(orders, "rolled") shouldBe None
    expireBackfill(orders, "rolled")

    val rolled = backfill(orders, "rolled", day(1), day(3))

    rolled shouldBe a[Outcome.RolledForward]
    val after = savedOfBackfill(orders, "rolled").value
    // The state is that of the commit, which the run that died made; who saved it is the one
    // that rolled it forward.
    (after.batch.map(_.value), after.run, after.savedBy.map(_.run)) shouldBe
      ((Some(2L), dead, Some(rolled.run)))
    foundOfBackfill(orders, "rolled") shouldBe
      Seq(("2", "saved", "commit", rolled.run.toString))
    recordOf(orders, "rolled").value.completedAt should not be empty
    assertLedger(orders)
  }

  test(
    "the run that completes a backfill and cannot save the state of its sequence completes " +
      "it all the same, with a warning, and the state is due to be saved"
  ) {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    val kept = TxnAppId.backfill(orders.id, Layer.Bronze, backfillId("kept"))
    ingested(backfill(orders, "kept", day(1), day(3)))
    // The commit that says the state is not made: other writers take every version of it.
    val notSaid = statesWith(answered = Some(SequenceStates.Answer.VersionLost(5)))

    val (outcome, logged) = CapturedLogs.of(classOf[IngestionService]) {
      backfill(orders, "kept", day(1), day(3), by = reading(statesOf = notSaid))
    }

    // Its rows were in the table, and the backfill is complete: no chunk of it is run again.
    val last = ingested(outcome)
    last.next shouldBe Outcome.Next.Ends
    runOf(last.run).status shouldBe RunStatus.Succeeded
    runOf(last.run).counts.retries shouldBe None
    recordOf(orders, "kept").value.completedAt should not be empty
    val warning = logged.filter(_.level == Level.WARN).map(_.message).loneElement
    warning should startWith(
      s"the run ${last.run} has the last chunk of its backfill in its table, and did not save " +
        s"the state of $kept in the table at ${bronze(orders).uri}: "
    )
    warning should include("The run ends as it would without it")
    savedOfBackfill(orders, "kept") shouldBe None
    foundOfBackfill(orders, "kept") shouldBe empty
    assertLedger(orders)
    backfill(orders, "kept", day(1), day(3)) shouldBe a[Outcome.NothingNew]

    // What `save-state --due` reads has it, with the table that its last chunk was committed to.
    val due = database.run(SavedStates.due(_)).filter(_.sequence == kept).loneElement
    (due.source, due.layer, due.batch.value, due.table) shouldBe
      ((orders.id, Layer.Bronze, 2L, orders.targets.bronze.table))
    due.committedBy shouldBe last.run
  }

  test(
    "a chunk is as long as max_batch_range unless one is asked for; with neither, none is made"
  ) {
    val orders = changes(range = Some("2d"))
    stamped(orders, 1 -> day(2), 2 -> day(5).plusSeconds(60))

    val chunks = throughout(orders, "by-range", day(1), day(6), chunk = None)

    recordOf(orders, "by-range").value.chunk shouldBe 2.days
    chunks.map(chunk => windowOf(chunk.batch).upper) shouldBe Seq(day(3), day(5), day(6))
    copiesOf(orders).map(_._1) shouldBe Seq(1, 2)
    assertLedger(orders)

    val unbounded = changes()
    val message = refused(unbounded, "whole", backfill(unbounded, "whole", day(1), day(6), None))
    message should include(
      "is not created: it is given no chunk (--chunk), and the source has no max_batch_range"
    )
    recordOf(unbounded, "whole") shouldBe None
    sequencesOf(unbounded) shouldBe empty
    assertLedger(unbounded)
  }

  // -----------------------------------------------------------------------------------------------
  // What is refused
  // -----------------------------------------------------------------------------------------------

  test("a source whose connector reads no range of it is not backfilled, nor a range not settled") {
    // A table read whole has no range, and a connector of files reads none.
    val whole = jdbcSource("public.orders")
    refused(whole, "h", backfill(whole, "h", day(1), day(2))) should include(
      s"${whole.id} is not backfilled: its connector reads no range of it"
    )
    val files = fileSource()
    refused(files, "h", backfill(files, "h", day(1), day(2), by = service())) should include(
      "its connector reads no range of it"
    )

    // A range that ends where a transaction may still commit rows.
    val orders = changes()
    val later = Instant.parse("2099-01-01T00:00:00Z")
    refused(orders, "h", backfill(orders, "h", day(1), later)) should include(
      s"is not created: to, $later, is after "
    )

    Seq(whole, files, orders).foreach { of =>
      recordOf(of, "h") shouldBe None
      sequencesOf(of) shouldBe empty
      assertLedger(of)
    }
  }

  test("a backfill is resumed with what created it, and refused with another range or chunk") {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    ingested(backfill(orders, "h", day(1), day(3))).next should not be Outcome.Next.Ends
    val created = recordOf(orders, "h").value

    val otherRange = refused(orders, "h", backfill(orders, "h", day(1), day(4)))
    otherRange should include(
      s"was created by the run ${created.createdBy} at ${created.createdAt}, and this run asks " +
        s"for the range (${day(1)}, ${day(4)}], and it reads (${day(1)}, ${day(3)}]"
    )
    otherRange should include("another range is another backfill, under another id")
    refused(orders, "h", backfill(orders, "h", day(1), day(3), Some(12.hours))) should include(
      "this run asks for chunks of"
    )
    recordOf(orders, "h").value shouldBe created

    // A run that asks for no chunk takes the backfill's.
    val last = ingested(backfill(orders, "h", day(1), day(3), chunk = None))
    last.batch shouldBe chunkOf(orders, "h", 2)
    last.next shouldBe Outcome.Next.Ends
    copiesOf(orders).map(_._1) shouldBe Seq(1, 2)
    assertLedger(orders)
  }

  test("a backfill is held to the configuration it was created with, not to that of the state") {
    val before = changes()
    stamped(before, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
    ingested(backfill(before, "h", day(1), day(3)))
    // Another watermark column: what the backfill read cannot be followed by it.
    val after = watermarked(before.id.value, column = "created_at")

    val message = refused(after, "h", backfill(after, "h", day(1), day(3)))
    message should include(
      s"changed since the run ${recordOf(before, "h").value.createdBy} created the backfill"
    )
    message should include("load.watermark.column of the source was updated_at and is created_at")
    sequencesOf(after).count(_._3 == "PLANNED") shouldBe 0

    // The regular sequence has its own: the new configuration is the one its state moves with.
    ingested(launch(after, reading()))
    // And the backfill goes on under the one it was created with.
    ingested(backfill(before, "h", day(1), day(3))).next shouldBe Outcome.Next.Ends
    recordOf(before, "h").value.completedAt should not be empty
    // Once complete it reads nothing more, and is not refused under any configuration.
    val done = backfill(after, "h", day(1), day(3))
    done shouldBe Outcome.NothingNew(done.run)
    // Which its run says, with the range that it has read whole (P11.3).
    runOf(done.run).nothingPlanned shouldBe Some(
      JsonObject(
        "backfill_complete" -> Json.True,
        "from" -> Json.fromString(day(1).toString),
        "to" -> Json.fromString(day(3).toString)
      )
    )
    assertLedger(after, before)
  }

  // -----------------------------------------------------------------------------------------------
  // Beside the regular sequence, on the same table
  // -----------------------------------------------------------------------------------------------

  test("a backfill and the regular sequence run on the same table, and neither waits") {
    val orders = changes(watermark = "safety_margin: 1h, start: \"2026-01-01T00:00:00Z\"")
    val march = Instant.parse("2026-03-01T00:00:00Z")
    stamped(orders, 1 -> Instant.parse("2025-06-01T00:00:00Z"), 2 -> march)
    val (from, to) = (day(1), Instant.parse("2026-04-01T00:00:00Z"))
    val chunk = Some(365.days)

    // The regular sequence holds its lease while a chunk of the backfill is read and committed.
    var first = Option.empty[Outcome]
    val regular = ingested(
      launch(
        orders,
        reading(hookAt(FaultPoint.AfterPlan) { _ =>
          first = Some(backfill(orders, "overlap", from, to, chunk))
        })
      )
    )
    ingested(first.value).batch shouldBe chunkOf(orders, "overlap", 1)

    // And the backfill holds its own while the regular sequence runs, and a second run of the
    // backfill is skipped.
    var meanwhile = Option.empty[Outcome]
    var again = Option.empty[Outcome]
    val second = ingested(
      backfill(
        orders,
        "overlap",
        from,
        to,
        chunk,
        reading(hookAt(FaultPoint.AfterPlan) { batch =>
          meanwhile = Some(launch(orders, reading()))
          again = Some(backfill(orders, "overlap", from, to, chunk))
          again.value shouldBe a[Outcome.Skipped]
          again.value.asInstanceOf[Outcome.Skipped].holder shouldBe batch.plannedBy: Unit
        })
      )
    )
    second.next shouldBe Outcome.Next.Ends
    meanwhile.value should not be a[Outcome.Skipped]
    meanwhile.value should not be a[Outcome.Failed]

    // Each sequence numbers its own batches, and a range that the regular sequence read is read
    // again: Bronze has both copies of the row of March, each with its run (ADR-0021 §5.8).
    copiesOf(orders) shouldBe Seq(
      (1, 1L, first.value.run.toString),
      (2, 1L, regular.run.toString),
      (2, 2L, second.run.toString)
    ).sorted
    // The state of the source was moved by its regular runs alone: the second had a window
    // with nothing in it, or none, as the clock of the source went on.
    Set(regular.run, meanwhile.value.run) should contain(stateOf(orders).value.updatedBy)
    recordOf(orders, "overlap").value.completedAt should not be empty
    holderOf(orders) shouldBe None
    holderOfBackfill(orders, "overlap") shouldBe None
    assertLedger(orders)
  }

  // -----------------------------------------------------------------------------------------------
  // A chunk that a run left
  // -----------------------------------------------------------------------------------------------

  test("a chunk that a run left is run again, or rolled forward, and the last completes it") {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))

    // It dies with the first chunk planned: the backfill is created, and the chunk is not read.
    intercept[Died](
      backfill(
        orders,
        "h",
        day(1),
        day(3),
        by = reading(hookAt(FaultPoint.AfterPlan) { _ =>
          throw new Died
        })
      )
    )
    val first = holderOfBackfill(orders, "h").value
    recordOf(orders, "h").value.createdBy shouldBe first
    expireBackfill(orders, "h")
    val replayed = ingested(backfill(orders, "h", day(1), day(3)))
    replayed.batch shouldBe chunkOf(orders, "h", 1)
    batchOf(replayed.batch).plannedBy shouldBe first
    runOf(first).status shouldBe RunStatus.Abandoned
    // The range of a backfill is the same whoever planned the chunk: there is more of it.
    replayed.next shouldBe Outcome.Next.Within(WatermarkHorizon(day(3)).toJson)

    // It dies with the last chunk written: the next run commits it, and the backfill is done.
    intercept[Died](
      backfill(
        orders,
        "h",
        day(1),
        day(3),
        by = reading(hookAt(FaultPoint.AfterBronzeCommit) { _ =>
          throw new Died
        })
      )
    )
    val second = holderOfBackfill(orders, "h").value
    recordOf(orders, "h").value.completedAt shouldBe None
    expireBackfill(orders, "h")
    val rolled = backfill(orders, "h", day(1), day(3))
    rolled shouldBe a[Outcome.RolledForward]
    recordOf(orders, "h").value.progress.map(p => (p.lastCommitted.value, p.updatedBy)) shouldBe
      Some((2L, rolled.run))
    recordOf(orders, "h").value.completedAt should not be empty
    copiesOf(orders) shouldBe Seq((1, 1L, replayed.run.toString), (2, 2L, second.toString))
    stateOf(orders) shouldBe None
    assertLedger(orders)
  }

  test(
    "a chunk whose number is in its table in a commit of a run that is not of its backfill, " +
      "or of another range, is not taken: it stays planned"
  ) {
    // Whose a commit is, for the sequence of a backfill (ADR-0037 §8): its commit says the
    // range and the chunk of its backfill with its state, and its run is one of that sequence.
    def planned(): (Source, RunId, BatchId) = {
      val of = changes()
      stamped(of, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))
      val dies = reading(hookAt(FaultPoint.AfterPlan)(_ => throw new Died))
      intercept[Died](backfill(of, "h", day(1), day(3), by = dies))
      val planner = holderOfBackfill(of, "h").value
      expireBackfill(of, "h")
      (of, planner, chunkOf(of, "h", 1))
    }
    def saidOf(of: Source, chunk: BatchId, to: Instant = day(3)): CommitMetadata.State =
      saidAfter(of, chunk).copy(backfill =
        Some(CommitMetadata.State.Backfill(day(1), to, 1.day, complete = false))
      )
    // The chunk, written to the table of a source by a run, as a writer of Bronze.
    def writes(of: Source, chunk: BatchId, as: RunId, state: CommitMetadata.State): Unit = {
      val session = spark
      import session.implicits._
      val at = Timestamp.from(day(1).plusSeconds(60))
      val written = new BronzeWriter(
        new Lake(lakeRoot, spark.sessionState.newHadoopConf()),
        delta,
        CommitContext.forRun(as.uuid)
      ).write(
        bronze(of),
        BronzeBatch(as, of.id, chunk, Now, state),
        Seq((7, at, at)).toDF("id", "updated_at", "created_at"),
        of.schema,
        of.columns,
        Vector.empty
      )
      written shouldBe a[BatchWrite.Written]
      ()
    }
    def notTaken(of: Source, chunk: BatchId): String =
      backfill(of, "h", day(1), day(3)) match {
        case Outcome.Failed(_, FailureClass.Permanent, message) =>
          message should include(s"${bronze(of).uri} has $chunk already")
          message should include("recover-state")
          batchOf(chunk).status shouldBe BatchStatus.Planned
          recordOf(of, "h").value.progress shouldBe None
          holderOfBackfill(of, "h") shouldBe None
          copiesOf(of).map(_._1) shouldBe Seq(7)
          message
        case other => fail(s"the chunk was taken: $other")
      }

    // Of a run that the control plane does not have.
    val (orders, _, first) = planned()
    val stranger = RunId.generate()
    writes(orders, first, stranger, saidOf(orders, first))
    notTaken(orders, first) should include(
      s"the run $stranger, which this control plane does not have"
    )

    // Of a run that it has, of another sequence of the source: another backfill of it, whose
    // epoch is of another lease.
    val (returns, _, theirs) = planned()
    val ofAnother = ingested(backfill(returns, "g", day(5), day(6))).run
    writes(returns, theirs, ofAnother, saidOf(returns, theirs))
    notTaken(returns, theirs) should include(
      s"the run $ofAnother, which is no run that writes the batches of ${theirs.app}"
    )

    // Of the run that planned it, with the range of another backfill: the same number, of a
    // backfill created otherwise by a control plane and by a copy of it.
    val (moved, planner, own) = planned()
    writes(moved, own, planner, saidOf(moved, own, to = day(4)))
    notTaken(moved, own) should include(
      "says another state of its sequence than the plan of the batch gives"
    )

    // And of the run that planned it, as the plan gives it: the chunk is the backfill's.
    val (kept, wrote, chunk) = planned()
    writes(kept, chunk, wrote, saidOf(kept, chunk))
    backfill(kept, "h", day(1), day(3)) shouldBe a[Outcome.RolledForward]
    batchOf(chunk).status shouldBe BatchStatus.Committed
    recordOf(kept, "h").value.progress.map(_.lastCommitted.value) shouldBe Some(1L)
  }

  test("a run of a backfill whose lease is taken commits nothing, and the run that took it does") {
    val orders = changes()
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60))

    // Its rows are in the table when its lease is taken: the run that takes it rolls the chunk
    // forward, and this one finds its commit refused.
    var successor = Option.empty[Outcome]
    val zombie = reading(hookAt(FaultPoint.AfterBronzeCommit) { _ =>
      expireBackfill(orders, "h")
      successor = Some(backfill(orders, "h", day(1), day(3)))
    })

    val outcome = backfill(orders, "h", day(1), day(3), by = zombie)

    successor.value shouldBe a[Outcome.RolledForward]
    outcome match {
      case Outcome.Failed(run, FailureClass.Transient, message) =>
        message should include(s"lost the lease of ${backfillLease(orders, "h")}")
        runOf(run).status shouldBe RunStatus.Abandoned
      case other => fail(s"the run did not lose its lease: $other")
    }
    recordOf(orders, "h").value.progress.map(p => (p.lastCommitted.value, p.updatedBy)) shouldBe
      Some((1L, successor.value.run))

    ingested(backfill(orders, "h", day(1), day(3))).next shouldBe Outcome.Next.Ends
    copiesOf(orders).map(row => (row._1, row._2)) shouldBe Seq((1, 1L), (2, 2L))
    assertLedger(orders)
  }

  // -----------------------------------------------------------------------------------------------
  // The quarantine of a source with a backfill
  // -----------------------------------------------------------------------------------------------

  test("a record of the quarantine counts by its run, in the sequence that the run acted on") {
    // Each batch sets one record apart, which its source lets it: one of two is not beyond half.
    val orders = changes().copy(quality = Quality(0.5))
    stamped(orders, 1 -> day(1).plusSeconds(60), 2 -> day(2).plusSeconds(60), 3 -> day(5))
    val connector = new Rejecting(new JdbcSourceConnector(SecretResolver(passwords.get)))
    def by(hooks: FaultHooks = FaultHooks.Off): IngestionService =
      new IngestionService(
        database,
        ConnectorRegistry(connector),
        spark,
        lakeRoot,
        timing,
        retries,
        Clock.fixed(Now, ZoneOffset.UTC),
        hooks
      )
    val dying = by(hookAt(FaultPoint.AfterQuarantineWrite)(_ => throw new Died))
    def regular(service: IngestionService = by()): Outcome = service.run(orders, versionOf(orders))
    def chunk(service: IngestionService = by()): Outcome =
      backfill(orders, "h", day(1), day(3), by = service)

    /** A run that finds that what the plan it took names changed, and gives the plan up. */
    def changed(run: => Outcome): RunId = {
      connector.changed = true
      try
        run match {
          case givenUp: Outcome.GivenUp => givenUp.run
          case other => fail(s"the batch was not given up: $other")
        }
      finally connector.changed = false
    }

    // The batch 1 of the regular sequence sets its record apart, and its run dies before its
    // data is written: the run after it gives the batch up.
    intercept[Died](regular(dying))
    val dead = holderOf(orders).value
    expire(orders)
    val regularGivenUp = changed(regular())
    // The chunk 1 of a backfill has the number of that batch, and is committed.
    val first = ingested(chunk())
    // Its chunk 2 is given up as the batch 1 was, and the batch 2 of the regular sequence, which
    // has its number, is committed. The chunk 3 reads the window of the chunk 2 again.
    intercept[Died](chunk(dying))
    val deadChunk = holderOfBackfill(orders, "h").value
    expireBackfill(orders, "h")
    val chunkGivenUp = changed(chunk())
    val second = ingested(regular())
    val third = ingested(chunk())
    third.next shouldBe Outcome.Next.Ends

    val app = TxnAppId.of(orders.id, Layer.Bronze).value
    val history = TxnAppId.backfill(orders.id, Layer.Bronze, backfillId("h")).value
    val batches = sequencesOf(orders).map(batch => (batch._1, batch._2, batch._3))
    batches should contain theSameElementsAs Seq(
      (app, 1L, "ABANDONED"),
      (app, 2L, "COMMITTED"),
      (history, 1L, "COMMITTED"),
      (history, 2L, "ABANDONED"),
      (history, 3L, "COMMITTED")
    )

    // The quarantine has every record that a run set apart, under the number of its batch in the
    // sequence of the run: two of each number but the last.
    val reader = new QuarantineReader(database, spark, lakeRoot)
    def recordsIn(records: org.apache.spark.sql.DataFrame): Seq[(String, Long, String)] =
      records
        .select(Quarantine.RunId, Quarantine.BatchSeq, Quarantine.RawRecord)
        .collect()
        .map(row => (row.getString(0), row.getLong(1), row.getString(2)))
        .toSeq
        .sorted
    def record(run: RunId, batch: BatchId): (String, Long, String) =
      (run.toString, batch.seq.value, Rejecting.recordOf(batchOf(batch).plan))
    val regularFirst = batchId(orders, 1)
    val chunkSecond = chunkOf(orders, "h", 2)
    recordsIn(spark.read.format("delta").load(quarantine(orders).uri)) shouldBe Seq(
      record(dead, regularFirst),
      record(first.run, first.batch),
      record(deadChunk, chunkSecond),
      record(second.run, second.batch),
      record(third.run, third.batch)
    ).sorted

    // Read as it counts, it has the records of the batches that were committed, in either
    // sequence: by the number alone, the chunk 1 would be left out with the batch 1, and the
    // chunk 2 kept with the batch 2.
    reader.leftOut(orders.id) should contain theSameElementsAs
      Seq(dead, regularGivenUp, deadChunk, chunkGivenUp)
    recordsIn(reader.records(orders.id).value) shouldBe Seq(
      record(first.run, first.batch),
      record(second.run, second.batch),
      record(third.run, third.batch)
    ).sorted

    // Asked for by its batch, a record is of the batch of that sequence: the batch 2 and the
    // chunk 2 have one number, and the one that was given up is left out, and said to be.
    def askedFor(batch: BatchId): QuarantineReader.Counts =
      reader.counts(orders.id, QuarantineReader.Asked(batch = Some(batch))).value
    def shown(counts: QuarantineReader.Counts) =
      counts.groups.map(group => (group.run, group.batchSeq, group.taken))
    def committed(batch: BatchId) =
      Some(QuarantineReader.Taken(batch, BatchStatus.Committed))
    val one = QuarantineReader.LeftOut(records = 1L, runs = 1L)
    val none = QuarantineReader.LeftOut(0L, 0L)
    shown(askedFor(second.batch)) shouldBe Vector((second.run, 2L, committed(second.batch)))
    askedFor(second.batch).leftOut shouldBe none
    shown(askedFor(chunkSecond)) shouldBe empty
    askedFor(chunkSecond).leftOut shouldBe one
    shown(askedFor(first.batch)) shouldBe Vector((first.run, 1L, committed(first.batch)))
    askedFor(first.batch).leftOut shouldBe none
    shown(askedFor(regularFirst)) shouldBe empty
    askedFor(regularFirst).leftOut shouldBe one
    // In all, three records count, and two do not, of the two runs that set them apart.
    val all = reader.counts(orders.id).value
    all.records shouldBe 3L
    all.leftOut shouldBe QuarantineReader.LeftOut(records = 2L, runs = 2L)
    assertLedger(orders)
  }
}

object BackfillSpec {

  /**
   * The JDBC connector, with the reads of a source of text: one record of each batch could not
   * be parsed, and is set apart, as the record that `recordOf` says of its plan. While `changed`
   * is set, it says that what a plan names changed, as the connector of files says of a file
   * that was written again (ADR-0018): the batch is given up, if none of it is in its table.
   *
   * It plans, and plans the chunks of a backfill, as the JDBC connector does: the ledger, which
   * asks the JDBC connector what a plan commits, is told the same.
   */
  final class Rejecting(jdbc: JdbcSourceConnector) extends SourceConnector[JdbcConnectorConfig] {

    @volatile var changed: Boolean = false

    override def kind: ConnectorKind = jdbc.kind

    override def plan(
        source: Source,
        config: JdbcConnectorConfig,
        context: PlanContext
    ): Option[Json] = jdbc.plan(source, config, context)

    override def read(
        source: Source,
        config: JdbcConnectorConfig,
        plan: Json,
        context: ReadContext
    ): ReadResult = {
      if (changed)
        throw new SourceChangedException(
          "the window of the plan was written again",
          Seq(SourceChangedException.Changed("the window", "was written again"))
        )
      val spark = context.spark
      import spark.implicits._
      val rows = jdbc.read(source, config, plan, context).rows
      ReadResult.Kept(
        spark.createDataFrame(rows.collectAsList(), rows.schema),
        Some(
          Seq((Option.empty[String], Rejecting.recordOf(plan)))
            .toDF(EngineColumns.SourceFile, ReadResult.Record)
        ),
        // What it holds is in the driver, and Spark keeps nothing of it: nothing to let go.
        letGo = () => ()
      )
    }

    override def progress(source: Source, config: JdbcConnectorConfig, plan: Json): Progress =
      jdbc.progress(source, config, plan)

    override def more(source: Source, config: JdbcConnectorConfig, plan: Json): Option[Json] =
      jdbc.more(source, config, plan)

    override def wholeWhenRead(source: Source, config: JdbcConnectorConfig, plan: Json): Boolean =
      jdbc.wholeWhenRead(source, config, plan)

    override def failure(
        source: Source,
        config: JdbcConnectorConfig,
        error: Throwable
    ): Option[RunFailedException] = jdbc.failure(source, config, error)

    override def ranges(source: Source, config: JdbcConnectorConfig): Option[RangePlanner] =
      jdbc.ranges(source, config)
  }

  object Rejecting {

    /** The record that a batch sets apart: one that names where the window of its plan ends. */
    def recordOf(plan: Json): String =
      WatermarkPlan
        .fromJson(plan)
        .fold(
          reason => throw new IllegalStateException(s"the plan is not a window: $reason"),
          window => s"a record up to ${window.upper} that is no row"
        )
  }
}
