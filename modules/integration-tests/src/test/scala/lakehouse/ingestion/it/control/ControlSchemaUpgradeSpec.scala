package lakehouse.ingestion.it.control

import java.sql.Connection
import java.util.UUID

import scala.util.Using

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{
  Batches,
  CompactionsFound,
  ControlSchema,
  Deletions,
  Leases,
  Runs,
  VacuumsFound
}
import lakehouse.ingestion.it.support.{BootstrappedPostgres, ControlPlaneSchema}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.scalatest.{BeforeAndAfterAll, EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The control plane upgraded under a write-ahead log that is in use: batches written by version
 * 2 of the schema, then migration V3 (who gave a batch up, when and why: ADR-0018) and those
 * after it, up to V7 (backfills: ADR-0021 §5), whose rules on a sequence and the kinds of its
 * runs and batches take the rows of before as they are, and V9 (a file that could not be read:
 * ADR-0023), which takes every file of before for one that was taken.
 * `ControlSchemaSpec` has the schema as the migrations build it on an empty database.
 */
final class ControlSchemaUpgradeSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues
    with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()

  override def afterAll(): Unit = pg.stop()

  private val Hash = "0123456789abcdef" * 4

  private def as[T](role: String)(body: Connection => T): T =
    Using.resource(pg.connect(role, Database))(body)

  /** A run and its batch, as the engine of version 2 wrote them. */
  private def batchOfVersion2(c: Connection, source: String, status: String): BatchId = {
    val run = RunId.generate()
    update(
      c,
      """INSERT INTO control.ingestion_run
        |  (run_id, source_id, layer, run_kind, txn_app_id, status, instance_id, app_version,
        |   config_hash, lease_epoch)
        |VALUES (?, ?, 'bronze', 'regular', ?, 'RUNNING', 'host:1:0', '0.1.0', ?, 1)""".stripMargin,
      run.uuid,
      source,
      s"$source/bronze",
      Hash
    ) shouldBe 1
    update(
      c,
      """INSERT INTO control.ingestion_batch
        |  (txn_app_id, batch_seq, source_id, layer, run_kind, plan, planned_by_run)
        |VALUES (?, 1, ?, 'bronze', 'regular', '{"from": 0, "to": 10}'::jsonb, ?)""".stripMargin,
      s"$source/bronze",
      source,
      run.uuid
    ) shouldBe 1
    val ended = status match {
      case "PLANNED" => None
      case "COMMITTED" =>
        Some(
          s"status = 'COMMITTED', committed_at = now(), committed_by_run = '$run', " +
            """outputs = '[{"table": "bronze/t", "version": 4}]'::jsonb"""
        )
      // All that version 2 could say of a batch that was given up: its status.
      case "ABANDONED" => Some("status = 'ABANDONED'")
    }
    ended.foreach { change =>
      update(
        c,
        s"UPDATE control.ingestion_batch SET $change WHERE txn_app_id = ?",
        s"$source/bronze"
      ) shouldBe 1
    }
    BatchId(TxnAppId.parse(s"$source/bronze").value, BatchSeq.First)
  }

  /**
   * What an operator did to the source of `committed` under version 6: a run of each of its
   * kinds, and the batch of the reprocess, which reads the files of the committed batch again.
   *
   * @return each run, with its kind
   */
  private def actionsOfVersion6(c: Connection, committed: BatchId): Seq[(RunId, RunKind)] = {
    val source = committed.app.value.stripSuffix("/bronze")
    val runs = Seq(RunKind.Abandon, RunKind.Reset, RunKind.Reprocess).map(RunId.generate() -> _)
    runs.foreach { case (run, kind) =>
      update(
        c,
        """INSERT INTO control.ingestion_run
          |  (run_id, source_id, layer, run_kind, txn_app_id, status, instance_id, app_version,
          |   config_hash, lease_epoch, requested_by, reason)
          |VALUES (?, ?, 'bronze', ?, ?, 'RUNNING', 'host:1:0', '0.1.0', ?, 1, 'ops', ?)""".stripMargin,
        run.uuid,
        source,
        kind.name,
        committed.app.value,
        Hash,
        s"what an operator did: $kind"
      ) shouldBe 1
    }
    update(
      c,
      """INSERT INTO control.ingestion_batch
        |  (txn_app_id, batch_seq, source_id, layer, run_kind, plan, planned_by_run, reprocess_of)
        |VALUES (?, 2, ?, 'bronze', 'reprocess', '{"from": 0, "to": 10}'::jsonb, ?, 1)""".stripMargin,
      committed.app.value,
      source,
      runs.last._1.uuid
    ) shouldBe 1
    runs
  }

  /**
   * What a deployment of version 12 has that V13 has rules for: a run that holds the lease of
   * its sequence and set records apart by type, a run that was skipped for it, and a batch that
   * the first committed, with a commit that changed its table.
   *
   * @return the lease, the run that holds it, the run that was skipped, and the batch
   */
  private def rowsOfVersion12(c: Connection): (LeaseKey, RunId, RunId, BatchId) = {
    val source = newSource()
    val sequence = s"$source/bronze"
    val (holder, skipped) = (RunId.generate(), RunId.generate())
    def run(id: RunId, more: String, values: String): Unit =
      update(
        c,
        s"""INSERT INTO control.ingestion_run
           |  (run_id, source_id, layer, run_kind, txn_app_id, instance_id, app_version,
           |   config_hash, $more)
           |VALUES (?, ?, 'bronze', 'regular', ?, 'host:1:0', '0.1.0', ?, $values)""".stripMargin,
        id.uuid,
        source,
        sequence,
        Hash
      ) shouldBe 1: Unit
    run(
      holder,
      "status, lease_epoch, rows_rejected, rejected_by_type",
      """'RUNNING', 3, 2, '{"unparsed": 2}'::jsonb"""
    )
    run(skipped, "status, finished_at", "'SKIPPED_LOCKED', now()")
    update(
      c,
      "INSERT INTO control.source_lease " +
        "(lease_key, epoch, holder_run_id, instance_id, acquired_at, expires_at) " +
        "VALUES (?, 3, ?, 'host:1:0', now(), now() + interval '2 minutes')",
      sequence,
      holder.uuid
    ) shouldBe 1
    update(
      c,
      """INSERT INTO control.ingestion_batch
        |  (txn_app_id, batch_seq, source_id, layer, run_kind, plan, planned_by_run, status,
        |   committed_by_run, committed_at, outputs, table_changes)
        |VALUES (?, 1, ?, 'bronze', 'regular', '{"from": 0, "to": 10}'::jsonb, ?, 'COMMITTED',
        |        ?, now(), '[{"table": "bronze/t", "version": 4}]'::jsonb,
        |        '[{"table": "bronze/t", "version": 3, "change": "change_data"}]'::jsonb)""".stripMargin,
      sequence,
      source,
      holder.uuid,
      holder.uuid
    ) shouldBe 1
    (
      LeaseKey.parse(sequence).value,
      holder,
      skipped,
      BatchId(TxnAppId.parse(sequence).value, BatchSeq.First)
    )
  }

  /**
   * A run into Silver of version 13: with no more said of it, one that ended with two changes
   * that its MERGE was given and did not apply, in the column that V11 named for those that
   * came late, as every one of them was then.
   */
  private def silverRunOfVersion13(
      c: Connection,
      status: String = "SUCCEEDED",
      late: Option[Long] = Some(2)
  ): RunId = {
    val source = newSource()
    val run = RunId.generate()
    update(
      c,
      """INSERT INTO control.ingestion_run
        |  (run_id, source_id, layer, run_kind, txn_app_id, instance_id, app_version, config_hash,
        |   status, lease_epoch, finished_at, rows_superseded, rows_late)
        |VALUES (?, ?, 'silver', 'regular', ?, 'host:1:0', '0.1.0', ?, ?, 1,
        |        CASE WHEN ? THEN now() END, ?, ?)""".stripMargin,
      run.uuid,
      source,
      s"$source/silver",
      Hash,
      status,
      java.lang.Boolean.valueOf(status != "RUNNING"),
      late.map(_ => java.lang.Long.valueOf(0)).orNull,
      late.map(java.lang.Long.valueOf(_)).orNull
    ) shouldBe 1
    run
  }

  /**
   * A compaction that died having looked at its table, as the engine of version 13 wrote it: the
   * run, and the table whose lease it held.
   */
  private def deadCompactionOfVersion13(c: Connection): (RunId, LeaseKey) = {
    val source = newSource()
    val run = RunId.generate()
    val lease = LeaseKey.compaction(s"file:/srv/lake/bronze/$source").value
    update(
      c,
      """INSERT INTO control.ingestion_run
        |  (run_id, source_id, layer, run_kind, txn_app_id, instance_id, app_version, config_hash,
        |   status, lease_epoch, finished_at, compaction_table, compaction_lease_key,
        |   compaction_from_version)
        |VALUES (?, ?, 'bronze', 'compact', ?, 'host:1:0', '0.1.0', ?, 'ABANDONED', 1, now(),
        |        ?, ?, 7)""".stripMargin,
      run.uuid,
      source,
      s"$source/bronze",
      Hash,
      s"bronze/$source",
      lease.value
    ) shouldBe 1
    (run, lease)
  }

  private def newSource(): String = s"test.s${UUID.randomUUID().toString.take(8)}"

  test("V3 leaves the batches of version 2 as they were, and each can end as V3 has it") {
    ControlPlaneSchema.migrateUpTo(pg, "2") shouldBe 2
    val (planned, committed, abandoned) = as(Engine) { c =>
      update(
        c,
        "INSERT INTO control.config_snapshot (config_hash, source_id, content) " +
          "VALUES (?, 'test.source', '{}'::jsonb)",
        Hash
      ) shouldBe 1
      (
        batchOfVersion2(c, newSource(), "PLANNED"),
        batchOfVersion2(c, newSource(), "COMMITTED"),
        // Nothing in the application did this. Its role could, by hand, and so could an operator.
        batchOfVersion2(c, newSource(), "ABANDONED")
      )
    }
    // A file that the committed batch took, as version 2 recorded it.
    as(Engine) { c =>
      update(
        c,
        "INSERT INTO control.processed_file " +
          "(source_id, path, size, modified_at, txn_app_id, batch_seq) " +
          "VALUES (?, 'in/a.csv', 10, '2026-11-18T10:00:00.123Z', ?, 1)",
        committed.app.value.stripSuffix("/bronze"),
        committed.app.value
      ) shouldBe 1
    }
    val before = as(Engine)(c => query(c, "SELECT now()::text")).head.head

    // V3 to V6, and what an operator did under version 6 (ADR-0021): a batch given up, a reset,
    // and the files of the committed batch read again, as a batch of the regular sequence.
    ControlPlaneSchema.migrateUpTo(pg, "6") shouldBe 4
    val operators = as(Engine)(c => actionsOfVersion6(c, committed))

    // V7 to V12, and what a deployment of version 12 has that V13 has rules for (P11.10 c): a
    // lease that a run holds, a run that was skipped for it, the records that a run set apart
    // by type and the commits that changed the table of a batch. With none of them there, V13
    // asks its rules of no row, and they cannot fail.
    ControlPlaneSchema.migrateUpTo(pg, "12") shouldBe 6
    val (heldLease, holder, skippedFor12, itsBatch) = as(Engine)(c => rowsOfVersion12(c))

    // V13, and the runs into Silver that V14 has rules for (P12.0): one with changes that its
    // MERGE did not apply, one that failed before it counted any, and one that is running.
    ControlPlaneSchema.migrateUpTo(pg, "13") shouldBe 1
    val (notApplied, countedNone, running) = as(Engine) { c =>
      (
        silverRunOfVersion13(c),
        silverRunOfVersion13(c, status = "ABANDONED", late = None),
        silverRunOfVersion13(c, status = "RUNNING", late = None)
      )
    }
    // And a compaction that died having looked at its table, which V15 has a vacuum share the
    // lease of (P12.3).
    val (deadCompaction, itsLease) = as(Engine)(c => deadCompactionOfVersion13(c))

    // The run that took a lease under version 12 may be going on: nothing is migrated until it
    // ends, or its lease runs out, and its row stays as it left it.
    val refused = ControlPlaneSchema.migrate(pg)
    refused.exit shouldBe Main.Exit.Transient
    refused.err should include(s"$heldLease by the run $holder (host:1:0) until ")
    refused.out shouldBe empty
    as(Migrator) { c =>
      query(c, "SELECT version::text FROM control.schema_version") shouldBe Seq(Seq("13"))
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        heldLease.value
      ) shouldBe 1
    }
    val ran = ControlPlaneSchema.migrate(pg)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    // And what comes after V13 on top of them: the engine works on the schema that it was
    // built for.
    val after = ControlSchema.Version - 13
    ran.lines.head shouldBe
      s"control: version ${ControlSchema.Version}, $after migration${if (after == 1) "" else "s"} " +
      s"applied (${pg.jdbcUrl(Database)})"
    as(Engine) { c =>
      ControlSchema.verify(c) shouldBe Right(())

      // What was planned or committed has nothing to say of being given up, and reads as it did.
      val stillPlanned = Batches.find(c, planned).value
      stillPlanned.status shouldBe BatchStatus.Planned
      stillPlanned.abandoned shouldBe None
      Batches.planned(c, planned.app).value.id shouldBe planned
      // V4: a batch of before says no table of its own, planned or ended, and the run that
      // finishes it asks the one that its source names.
      Seq(planned, committed, abandoned).map(Batches.find(c, _).value.target) shouldBe
        Seq(None, None, None)
      Batches.planned(c, planned.app).value.target shouldBe None
      // V5: a run of before is a regular run, and says neither who asked for it nor why.
      val plannedBy = Batches.find(c, planned).value.plannedBy
      Runs.find(c, plannedBy).value.start.kind shouldBe RunKind.Regular
      Runs.find(c, plannedBy).value.start.request shouldBe None
      // V7: and it acts on the regular sequence of its source, as every run of before does.
      Runs.find(c, plannedBy).value.start.backfill shouldBe None
      Runs.find(c, plannedBy).value.txnAppId shouldBe planned.app
      planned.app.backfill shouldBe None
      // So does what an operator did under version 6, which V7 takes as it was written.
      operators.foreach { case (run, kind) =>
        val found = Runs.find(c, run).value
        found.start.kind shouldBe kind
        found.start.backfill shouldBe None
        found.start.request.value.reason shouldBe s"what an operator did: $kind"
      }
      // V10: every run of before says who asked and why exactly when it did, as it was taken.
      // The compaction that was written under version 13 is of a kind that came after.
      query(
        c,
        "SELECT count(*)::text FROM control.ingestion_run " +
          "WHERE run_id <> ? AND (run_kind = 'regular') <> (reason IS NULL)",
        deadCompaction.uuid
      ) shouldBe Seq(Seq("0"))
      // V11: a run of before says nothing of what its batch took the place of, of what it did
      // not apply (rows_late), of its records set apart by type, nor of what its plan saw.
      // But for the run that was written under version 12, which set records apart by type,
      // and the run into Silver that was written under version 13.
      query(
        c,
        "SELECT count(*)::text FROM control.ingestion_run WHERE run_id NOT IN (?, ?) AND (" +
          "rows_superseded IS NOT NULL OR rows_late IS NOT NULL " +
          "OR rejected_by_type IS NOT NULL OR nothing_planned IS NOT NULL)",
        holder.uuid,
        notApplied.uuid
      ) shouldBe Seq(Seq("0"))
      Runs.find(c, plannedBy).value.counts.rowsSuperseded shouldBe None
      // V14: what a run of before did not apply came late, every change of it, and it says both.
      val before14 = Runs.find(c, notApplied).value.counts
      (before14.rowsNotApplied, before14.rowsLate) shouldBe ((Some(2L), Some(2L)))
      // A run that counted none says none.
      val none14 = Runs.find(c, countedNone).value.counts
      (none14.rowsNotApplied, none14.rowsLate) shouldBe ((None, None))
      // The rule that V14 lifted for its one statement is back: what ended does not change.
      intercept[java.sql.SQLException] {
        update(
          c,
          "UPDATE control.ingestion_run SET rows_not_applied = 3 WHERE run_id = ?",
          notApplied.uuid
        )
      }.getMessage should include("and what ended does not change")
      // A process of version 13 that was not stopped for V14 ends its run as that version does,
      // with what it did not apply as what came late: refused, and the run is as it was.
      val late = intercept[java.sql.SQLException] {
        update(
          c,
          "UPDATE control.ingestion_run SET status = 'SUCCEEDED', finished_at = now(), " +
            "rows_superseded = 0, rows_late = 1 WHERE run_id = ? AND status = 'RUNNING'",
          running.uuid
        )
      }
      late.getSQLState shouldBe "23514"
      late.getMessage should include("late_are_of_those_not_applied")
      Runs.find(c, running).value.status shouldBe RunStatus.Running
      // And the view of the runs says so, for whoever reads it (observability V5): how many were
      // not applied, came late, and had the values of their row.
      as("ingest_reader")(reader =>
        Seq(notApplied, countedNone, running).flatMap(run =>
          query(
            reader,
            "SELECT rows_not_applied::text, rows_late::text, rows_unchanged::text " +
              "FROM observability.runs WHERE run_id = ?",
            run.uuid
          )
        )
      ) shouldBe Seq(Seq("2", "2", "0"), Seq(null, null, null), Seq(null, null, null))
      // V12: a batch of before says nothing of the commits that changed its table, nor of the
      // version that its table had when it was planned: the run that finishes it looks for them
      // from the first commit of the log.
      // But for the batch that was written under version 12, with a commit that changed its
      // table.
      query(
        c,
        "SELECT count(*)::text FROM control.ingestion_batch WHERE txn_app_id <> ? " +
          "AND (table_changes IS NOT NULL OR planned_at_version IS NOT NULL)",
        itsBatch.app.value
      ) shouldBe Seq(Seq("0"))
      Batches.find(c, committed).value.tableChanges shouldBe None
      Batches.planned(c, planned.app).value.plannedAtVersion shouldBe None
      // V13: a run of before is no compaction, and says neither a table to compact nor what a
      // compaction did, nor which run it was skipped for; and no lease of before is waited for
      // by a compaction, nor kept by one. But for the compaction that was written under
      // version 13.
      query(
        c,
        "SELECT count(*)::text FROM control.ingestion_run WHERE run_id <> ? AND (" +
          "compaction_table IS NOT NULL " +
          "OR compaction_lease_key IS NOT NULL OR compacted IS NOT NULL " +
          "OR compaction_from_version IS NOT NULL OR skipped_for_run IS NOT NULL)",
        deadCompaction.uuid
      ) shouldBe Seq(Seq("0"))
      Runs.find(c, plannedBy).value.start.compacts shouldBe None
      Runs.find(c, plannedBy).value.compaction shouldBe None
      Runs.find(c, plannedBy).value.compactionFrom shouldBe None
      query(c, "SELECT count(*)::text FROM control.compaction_found") shouldBe Seq(Seq("0"))
      // V15: a run of before is no vacuum, and says neither a table to vacuum, nor what a
      // vacuum did, nor a run that one deleted nothing for.
      query(
        c,
        "SELECT count(*)::text FROM control.ingestion_run WHERE vacuum_table IS NOT NULL " +
          "OR vacuum_lease_key IS NOT NULL OR vacuumed IS NOT NULL " +
          "OR vacuum_from_version IS NOT NULL OR kept_for_run IS NOT NULL"
      ) shouldBe Seq(Seq("0"))
      val before15 = Runs.find(c, plannedBy).value
      (before15.start.vacuums, before15.vacuum, before15.vacuumFrom, before15.keptFor) shouldBe
        ((None, None, None, None))
      query(c, "SELECT count(*)::text FROM control.vacuum_found") shouldBe Seq(Seq("0"))
      // V16: a run of before is neither an erasure nor an expiry, and says neither how many
      // keys nor a quarantine; and no run of before deleted rows from a table.
      query(
        c,
        "SELECT count(*)::text FROM control.ingestion_run WHERE expire_table IS NOT NULL " +
          "OR expire_lease_key IS NOT NULL OR erasure_keys IS NOT NULL " +
          "OR erasure_keeps_rejected_ms IS NOT NULL"
      ) shouldBe Seq(Seq("0"))
      (before15.start.expires, before15.start.erases) shouldBe ((None, None))
      query(
        c,
        "SELECT (SELECT count(*) FROM control.deletion)::text, " +
          "(SELECT count(*) FROM control.deletion_result)::text"
      ) shouldBe Seq(Seq("0", "0"))
      // V17: the batch of before says the change that it said, and a batch may say that its
      // table was told the columns that it keeps statistics of.
      query(
        c,
        "SELECT (pg_get_constraintdef(oid) LIKE '%\"statistics\"%')::text, " +
          "(pg_get_constraintdef(oid) LIKE '%\"change_data\"%')::text FROM pg_constraint " +
          "WHERE conname = 'ingestion_batch_table_changes_check'"
      ) shouldBe Seq(Seq("true", "true"))
      // V18: a vacuum of before said nothing of the log of its table, and nothing found says it.
      query(
        c,
        "SELECT (SELECT count(*) FROM control.ingestion_run WHERE vacuumed -> 'log' IS NOT NULL)::text, " +
          "(SELECT count(*) FROM pg_constraint " +
          "WHERE conname = 'found_says_nothing_of_the_log')::text"
      ) shouldBe Seq(Seq("0", "1"))
      // V19: the lease of any sequence may be waited for, and that of no compaction.
      query(
        c,
        "SELECT conname::text FROM pg_constraint WHERE conname LIKE 'waited_for_of_%' " +
          "ORDER BY conname"
      ) shouldBe Seq(Seq("waited_for_of_a_sequence"))
      // And the compaction that died under version 13 is the compaction that it was: the next
      // compaction of its table looks for its commit, and a vacuum of the table, which runs
      // under the same lease, looks for nothing of it.
      val dead = Runs.find(c, deadCompaction).value
      (dead.start.kind, dead.start.leaseKey, dead.compactionFrom, dead.start.vacuums) shouldBe
        ((RunKind.Compact, itsLease, Some(7L), None))
      CompactionsFound.unsaid(c, itsLease).map(_.run) shouldBe Seq(deadCompaction)
      VacuumsFound.unsaid(c, itsLease) shouldBe Nil
      Deletions.unsaid(c, itsLease) shouldBe Nil
      query(
        c,
        "SELECT count(*)::text FROM control.source_lease WHERE waiting_run_id IS NOT NULL " +
          "OR waiting_epoch IS NOT NULL OR waiting_until IS NOT NULL OR marked_at IS NOT NULL"
      ) shouldBe Seq(Seq("0"))
      // What was there under version 12 is as it was, and the engine reads it: the lease is its
      // holder's, with no mark; the run that was skipped says no run that it was skipped for;
      // and the two documents that V13 has a rule more for are taken as they were written.
      val held = Leases.find(c, heldLease).value
      (held.epoch, held.holder.map(_.run), held.awaited) shouldBe
        ((3L, Some(holder), None))
      val skipped = Runs.find(c, skippedFor12).value
      (skipped.status, skipped.skippedFor) shouldBe ((RunStatus.SkippedLocked, None))
      Runs.find(c, holder).value.counts.rejectedByType shouldBe
        Some(Map("unparsed" -> 2L))
      Batches.find(c, itsBatch).value.tableChanges.value.map(_.version) shouldBe Seq(3L)
      val reprocess = Batches.find(c, BatchId(committed.app, BatchSeq.First.next)).value
      reprocess.kind shouldBe RunKind.Reprocess
      reprocess.reprocessOf shouldBe Some(BatchSeq.First)
      // V9: the file that it took is a file taken, with nothing to say of an error.
      query(
        c,
        "SELECT status, coalesce(error, 'none') FROM control.processed_file WHERE txn_app_id = ?",
        committed.app.value
      ) shouldBe Seq(Seq("TAKEN", "none"))
      val stillCommitted = Batches.find(c, committed).value
      stillCommitted.status shouldBe BatchStatus.Committed
      stillCommitted.outputs.value.map(_.version) shouldBe Vector(Some(4L))
      stillCommitted.abandoned shouldBe None

      // What was given up by hand says that it was, and that nobody said why.
      val givenUp = Batches.find(c, abandoned).value
      givenUp.status shouldBe BatchStatus.Abandoned
      val said = givenUp.abandoned.value
      said.by shouldBe None
      said.detail shouldBe None
      said.reason shouldBe "abandoned before the control plane kept why (schema version 2); " +
        "the time is that of the migration to version 3"
      query(
        c,
        "SELECT abandoned_at >= ?::timestamptz FROM control.ingestion_batch " +
          "WHERE txn_app_id = ?",
        before,
        abandoned.app.value
      ) shouldBe Seq(Seq("t"))

      // The rule that the migration lifted for one statement is back: what ended does not change.
      intercept[java.sql.SQLException] {
        update(
          c,
          "UPDATE control.ingestion_batch SET abandon_reason = 'said late' WHERE txn_app_id = ?",
          abandoned.app.value
        )
      }.getMessage should include("and what ended does not change")

      // And the batch that was planned under version 2 is given up as version 3 has it.
      val run = stillPlanned.plannedBy
      Batches.abandon(c, planned, run, "a file of it was written again", None) shouldBe true
      val now = Batches.find(c, planned).value
      now.status shouldBe BatchStatus.Abandoned
      now.abandoned.value.by shouldBe Some(run)
      now.plan shouldBe stillPlanned.plan
    }
  }

  test("a control plane migrated from V19 has an identity, and migrate again leaves it") {
    // A database of its own: the test above leaves the one of the suite at the last version.
    val upgraded = BootstrappedPostgres.start()
    try {
      ControlPlaneSchema.migrateUpTo(upgraded, "19") shouldBe 19
      def identity(): Seq[Seq[String]] = {
        val c = upgraded.connect(Engine, Database)
        try query(c, "SELECT id::text, (made_at <= now())::text FROM control.control_plane")
        finally c.close()
      }

      val ran = ControlPlaneSchema.migrate(upgraded)
      withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
      val after = ControlSchema.Version - 19
      ran.lines.head shouldBe
        s"control: version ${ControlSchema.Version}, $after migration${if (after == 1) "" else "s"} " +
        s"applied (${upgraded.jdbcUrl(Database)})"
      // One, made by the migration: a deployment of before is the control plane that it was,
      // and has a name from here on (ADR-0037 §8).
      val made = identity()
      made should have size 1
      UUID.fromString(made.head.head).version() shouldBe 4
      made.head(1) shouldBe "true"

      val again = ControlPlaneSchema.migrate(upgraded)
      withClue(again.err)(again.exit shouldBe Main.Exit.Ok)
      again.lines.head shouldBe
        s"control: version ${ControlSchema.Version}, nothing to apply (${upgraded.jdbcUrl(Database)})"
      identity() shouldBe made
    } finally upgraded.stop()
  }

  test("a control plane migrated from V20 has changes of state that may say what their table had") {
    val upgraded = BootstrappedPostgres.start()
    try {
      ControlPlaneSchema.migrateUpTo(upgraded, "20") shouldBe 20
      def columns(): Seq[Seq[String]] = {
        val c = upgraded.connect(Engine, Database)
        try
          query(
            c,
            "SELECT column_name, is_nullable FROM information_schema.columns " +
              "WHERE table_schema = 'control' AND table_name = 'state_change_log' " +
              "AND column_name LIKE 'table\\_%' ORDER BY column_name"
          )
        finally c.close()
      }
      columns() shouldBe empty

      val ran = ControlPlaneSchema.migrate(upgraded)
      withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
      // Both may be null: a change that was there says nothing of its table, and holds it to
      // nothing (ADR-0037 §7).
      columns() shouldBe Seq(Seq("table_transaction", "YES"), Seq("table_uri", "YES"))
    } finally upgraded.stop()
  }
}
