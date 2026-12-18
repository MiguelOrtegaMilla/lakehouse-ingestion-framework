package lakehouse.ingestion.it.control

import java.sql.SQLException

import io.circe.{Json, JsonObject}

import lakehouse.ingestion.core.config.RelativePath
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{Application, CompactionsFound, Runs, VacuumsFound}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The runs of the audit trail, written by the engine's role on a real PostgreSQL: how a run is
 * opened and ended, and what a run that was ended by another is told.
 */
final class RunsSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {

  private def find(run: RunId): Option[RunRecord] = database.run(Runs.find(_, run))

  test("a run that took its lease is opened running, with who runs it and under which epoch") {
    val start = starting(source(newSourceId().value))
    val before = databaseNow()

    database.run(Runs.open(_, start, epoch(3)))

    val record = find(start.id).value
    record shouldBe RunRecord(
      start = start,
      txnAppId = start.txnAppId,
      batch = None,
      status = RunStatus.Running,
      epoch = Some(epoch(3)),
      startedAt = record.startedAt,
      finishedAt = None,
      counts = RunCounts.Nothing,
      failure = None
    )
    // Who, by the application itself; when, by the clock of the database.
    record.start.instance shouldBe Application.instance
    record.start.appVersion shouldBe Application.version
    record.startedAt should (be >= before and be <= databaseNow())
  }

  test(
    "a run that found the lease taken is recorded as skipped: ended, with no epoch, and for " +
      "which run it was"
  ) {
    val orders = source(newSourceId().value)
    val holder = starting(orders, Layer.Silver)
    database.run(Runs.open(_, holder, epoch(1)))
    val start = starting(orders, Layer.Silver)

    database.run(Runs.skip(_, start, holder.id))

    val record = find(start.id).value
    record.status shouldBe RunStatus.SkippedLocked
    record.epoch shouldBe None
    record.skippedFor shouldBe Some(holder.id)
    // The run that it was skipped for goes on, and was skipped for none.
    find(holder.id).value.status shouldBe RunStatus.Running
    find(holder.id).value.skippedFor shouldBe None
    record.finishedAt shouldBe Some(record.startedAt)
    record.txnAppId.value shouldBe s"${start.source}/silver"
    // It never ran: it is ended by nobody.
    database.run(Runs.end(_, start.id, RunEnd.Succeeded())) shouldBe false
    database.run(Runs.abandon(_, start.id)) shouldBe false
  }

  test("a run that succeeds is ended with what it counted, in one statement") {
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))
    val counts = RunCounts(
      rowsRead = Some(1200),
      rowsWritten = Some(1188),
      rowsRejected = Some(12),
      bytesRead = Some(3L * 1024 * 1024 * 1024),
      retries = Some(2),
      writeConflicts = Some(1),
      commitContention = Some(0)
    )

    database.run(Runs.end(_, start.id, RunEnd.Succeeded(counts))) shouldBe true

    val record = find(start.id).value
    record.status shouldBe RunStatus.Succeeded
    record.counts shouldBe counts
    record.failure shouldBe None
    record.finishedAt.value should be >= record.startedAt
    record.epoch shouldBe Some(epoch(1))
  }

  test("a run into Silver is ended with what its batch took the place of, and did not apply") {
    val start = starting(source(newSourceId().value), Layer.Silver)
    database.run(Runs.open(_, start, epoch(1)))
    val counts = RunCounts(
      rowsRead = Some(9),
      rowsWritten = Some(5),
      rowsRejected = Some(1),
      rowsSuperseded = Some(2),
      rowsNotApplied = Some(3),
      rowsLate = Some(1)
    )

    database.run(Runs.end(_, start.id, RunEnd.Succeeded(counts))) shouldBe true

    find(start.id).value.counts shouldBe counts
  }

  test("a run into Silver that does not know how many changes came late says that it does not") {
    val start = starting(source(newSourceId().value), Layer.Silver)
    database.run(Runs.open(_, start, epoch(1)))
    val counts = RunCounts(rowsWritten = Some(5), rowsNotApplied = Some(3))

    database.run(Runs.end(_, start.id, RunEnd.Succeeded(counts))) shouldBe true

    find(start.id).value.counts shouldBe counts
  }

  test("a run that set records apart says how many of each type, read back as it was written") {
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))
    val counts = RunCounts(
      rowsRead = Some(10),
      rowsWritten = Some(6),
      rowsRejected = Some(4),
      rejectedByType = Some(
        Map(
          Quarantine.ErrorType.Unparsed -> 2L,
          Quarantine.ErrorType.TrailingText -> 1L,
          Quarantine.ErrorType.DuplicateField -> 1L
        )
      )
    )

    database.run(Runs.end(_, start.id, RunEnd.Succeeded(counts))) shouldBe true

    find(start.id).value.counts shouldBe counts
    // A document of one object, each type once.
    database.run(
      query(
        _,
        "SELECT rejected_by_type::text FROM control.ingestion_run WHERE run_id = ?",
        start.id.uuid
      )
    ) shouldBe Seq(Seq("""{"unparsed": 2, "trailing_text": 1, "duplicate_field": 1}"""))
  }

  test("a run that planned nothing says what its plan saw, read back as it was written") {
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))
    val saw = JsonObject(
      "horizon" -> Json.fromString("2026-11-21T11:59:00Z"),
      "watermark" -> Json.fromString("2026-11-21T11:59:30Z"),
      "clock_behind_watermark" -> Json.False
    )

    database.run(Runs.end(_, start.id, RunEnd.Succeeded(nothingPlanned = Some(saw)))) shouldBe
      true

    find(start.id).value.nothingPlanned shouldBe Some(saw)
  }

  /** A compaction of `table`, a table of the lake by its name, by a source of its own. */
  private def compacting(table: String, layer: Layer): RunStart =
    starting(source(newSourceId().value), layer).copy(
      kind = RunKind.Compact,
      compacts = Some(
        CompactedTable(
          RelativePath.stored(table).value,
          LeaseKey.compaction(s"file:/srv/lake/$table").value
        )
      )
    )

  test("a compaction says its table and its lease when it starts, and what it did when it ends") {
    val start = compacting("silver/sales/orders", Layer.Silver)
    database.run(Runs.open(_, start, epoch(2)))

    // ADR-0031 §1: a run of its source and layer, of their regular sequence, with no batch.
    val opened = find(start.id).value
    opened.start shouldBe start
    opened.start.leaseKey.value shouldBe "compaction:file:/srv/lake/silver/sales/orders"
    opened.txnAppId.value shouldBe s"${start.source}/silver"
    opened.batch shouldBe None
    opened.compaction shouldBe None
    opened.compactionFrom shouldBe None

    // P11.8 f: the version that its table has when the run first looks at it, written once:
    // told another, as a run that is tried again after a lost answer is, it keeps the first.
    database.run(Runs.lookedFrom(_, start.id, 11)) shouldBe Some(11)
    database.run(Runs.lookedFrom(_, start.id, 14)) shouldBe Some(11)
    find(start.id).value.compactionFrom shouldBe Some(11)
    // Of a compaction, and of no other run.
    val regular = starting(source(newSourceId().value))
    database.run(Runs.open(_, regular, epoch(1)))
    database.run(Runs.lookedFrom(_, regular.id, 11)) shouldBe None
    find(regular.id).value.compactionFrom shouldBe None

    val did = Compaction(
      whole = false,
      underLeases = false,
      commit = Some(Compaction.Commit(12, filesRemoved = 40, 4096, filesAdded = 1, 4000))
    )
    val counts = RunCounts(writeConflicts = Some(1))
    database.run(Runs.end(_, start.id, RunEnd.Succeeded(counts, compaction = Some(did)))) shouldBe
      true
    val ended = find(start.id).value
    ended.status shouldBe RunStatus.Succeeded
    ended.compaction shouldBe Some(did)
    ended.compactionFrom shouldBe Some(11)
    // The conflicts that it lost and tried again are counted as those of every run.
    ended.counts shouldBe counts
    // And one that ended looks from no other version: nothing is changed.
    database.run(Runs.lookedFrom(_, start.id, 20)) shouldBe None
    find(start.id).value.compactionFrom shouldBe Some(11)
  }

  test(
    "what a compaction that ended with no commit said had committed is said once, by one " +
      "that came after, of each that looked at its table and of no other"
  ) {
    val table = s"silver/sales/${newSourceId()}"
    val lease = LeaseKey.compaction(s"file:/srv/lake/$table").value
    def opened(under: Long, from: Option[Long]): RunStart = {
      val start = compacting(table, Layer.Silver)
      database.run(Runs.open(_, start, epoch(under)))
      from.foreach(version => database.run(Runs.lookedFrom(_, start.id, version)))
      start
    }
    def ended(start: RunStart, end: RunEnd): RunStart = {
      database.run(Runs.end(_, start.id, end)) shouldBe true
      start
    }
    def unsaid = database.run(CompactionsFound.unsaid(_, lease))
    val tried = Compaction(whole = false, underLeases = true, commit = None)
    def committedAt(version: Long) = tried.copy(commit =
      Some(Compaction.Commit(version, filesRemoved = 40, 4096, filesAdded = 1, 4000))
    )

    // Three that held the lease of the table one after another: one that died before it looked
    // at the table, and two that died after.
    val blind = opened(under = 1, from = None)
    val first = opened(under = 2, from = Some(7))
    val second = opened(under = 3, from = Some(9))
    // None is looked for while it runs: what the log says of it may not be all yet.
    unsaid shouldBe Nil
    Seq(blind, first, second).foreach(dead => database.run(Runs.abandon(_, dead.id)) shouldBe true)
    // Two that failed: one that had looked at the table, and says how it tried and no commit,
    // which its OPTIMIZE may have made all the same; and one that had not looked.
    val failed = ended(
      opened(under = 4, from = Some(9)),
      RunEnd.Failed(FailureClass.Conflict, "it lost", compaction = Some(tried))
    )
    val failedBlind =
      ended(opened(under = 5, from = None), RunEnd.Failed(FailureClass.Permanent, "no table"))
    // Two that ended well said what they did, a commit or none; and one of another table is
    // another's.
    val nothing =
      ended(opened(under = 6, from = Some(10)), RunEnd.Succeeded(compaction = Some(tried)))
    val compacted = ended(
      opened(under = 7, from = Some(10)),
      RunEnd.Succeeded(compaction = Some(committedAt(11)))
    )
    val elsewhere = compacting(s"silver/sales/${newSourceId()}", Layer.Silver)
    database.run(Runs.open(_, elsewhere, epoch(1)))
    database.run(Runs.lookedFrom(_, elsewhere.id, 3))
    database.run(Runs.abandon(_, elsewhere.id)) shouldBe true

    // Those that looked at the table and said no commit, the first to run first, each with how
    // it ended and from where it looked.
    unsaid shouldBe Seq(
      CompactionsFound.Unsaid(first.id, RunStatus.Abandoned, 7),
      CompactionsFound.Unsaid(second.id, RunStatus.Abandoned, 9),
      CompactionsFound.Unsaid(failed.id, RunStatus.Failed, 9)
    )

    val next = opened(under = 8, from = None)
    database.run(
      CompactionsFound.found(_, first.id, next.id, Some(committedAt(8)), 8)
    ) shouldBe true
    unsaid.map(_.run) shouldBe Seq(second.id, failed.id)
    // One that committed nothing is said too, and is looked for no more.
    database.run(CompactionsFound.found(_, second.id, next.id, None, 10)) shouldBe true
    // And one that failed after its commit, as one that died after it.
    database.run(CompactionsFound.found(_, failed.id, next.id, Some(committedAt(10)), 10)) shouldBe
      true
    unsaid shouldBe Nil
    def foundOf(run: RunStart) = database.run { c =>
      query(
        c,
        "SELECT found_by_run::text, coalesce(compacted::text, 'none'), " +
          "looked_from_version::text FROM control.compaction_found WHERE run_id = ?",
        run.id.uuid
      )
    }
    foundOf(first) shouldBe Seq(
      Seq(
        next.id.toString,
        """{"whole": false, "commit": {"version": 8, "bytes_added": 4000, "files_added": 1, """ +
          """"bytes_removed": 4096, "files_removed": 40}, "under_leases": true}""",
        "8"
      )
    )
    // With the first version of the log that was read for it.
    foundOf(second) shouldBe Seq(Seq(next.id.toString, "none", "10"))
    foundOf(failed).map(_.head) shouldBe Seq(next.id.toString)

    // Once: said again, by whoever, nothing is written.
    database.run(CompactionsFound.found(_, first.id, next.id, None, 8)) shouldBe false
    database.run(CompactionsFound.found(_, second.id, next.id, Some(committedAt(10)), 10)) shouldBe
      false
    // And of a compaction that looked at its table and said no commit alone: not of one that
    // had not looked, that ended well, that runs, or that is no compaction.
    val regular = starting(source(newSourceId().value))
    database.run(Runs.open(_, regular, epoch(1)))
    database.run(Runs.abandon(_, regular.id)) shouldBe true
    Seq(blind, failedBlind, nothing, compacted, next, regular).foreach { other =>
      withClue(s"${other.id}: ") {
        database.run(
          CompactionsFound.found(_, other.id, next.id, Some(committedAt(12)), 0)
        ) shouldBe
          false
      }
    }
    // What is said to be its commit is one.
    val third = opened(under = 9, from = Some(12))
    database.run(Runs.abandon(_, third.id)) shouldBe true
    intercept[IllegalArgumentException] {
      database.run(CompactionsFound.found(_, third.id, next.id, Some(tried), 13))
    }
    unsaid shouldBe Seq(CompactionsFound.Unsaid(third.id, RunStatus.Abandoned, 12))
    // One that waited for the leases of its writers and did not hold them all says so, apart
    // from having held them (P11.10 c): it is looked for as any that failed having looked.
    val waited = Compaction(whole = true, underLeases = false, None, waitedForLeases = true)
    val unheld = ended(
      opened(under = 10, from = Some(12)),
      RunEnd.Failed(FailureClass.Conflict, "it did not hold them", compaction = Some(waited))
    )
    find(unheld.id).value.compaction shouldBe Some(waited)
    database.run { c =>
      query(c, "SELECT compacted::text FROM control.ingestion_run WHERE run_id = ?", unheld.id.uuid)
    } shouldBe Seq(Seq("""{"whole": true, "under_leases": false, "waited_for_leases": true}"""))
    unsaid.map(_.run) shouldBe Seq(third.id, unheld.id)
    // The rows of the runs say nothing of it, as they ended.
    Seq(first, second).foreach(dead => find(dead.id).value.compaction shouldBe None)
    find(first.id).value.status shouldBe RunStatus.Abandoned
    find(failed.id).value.compaction shouldBe Some(tried)
    find(failed.id).value.status shouldBe RunStatus.Failed
  }

  /** A vacuum of `table`, a table of the lake by its name, by a source of its own. */
  private def vacuuming(table: String, layer: Layer): RunStart =
    starting(source(newSourceId().value), layer).copy(
      kind = RunKind.Vacuum,
      vacuums = Some(
        VacuumedTable(
          RelativePath.stored(table).value,
          LeaseKey.compaction(s"file:/srv/lake/$table").value
        )
      )
    )

  private val Week = 7L * 24 * 3600 * 1000
  private val Horizon = java.time.Instant.parse("2026-12-11T08:00:00Z")

  /** What a vacuum says that it did, with the commits of its start and of its end where said. */
  private def vacuumed(start: Option[Long], ended: Boolean = true): Vacuum =
    Vacuum(
      Week,
      Some(Horizon),
      start.map(Vacuum.Start(_, filesToDelete = 40, bytesToDelete = 4096)),
      start.filter(_ => ended).map(at => Vacuum.End(at + 1, 40, directories = 3, completed = true))
    )

  test("a vacuum says its table and its lease when it starts, and what it did when it ends") {
    val start = vacuuming("silver/sales/orders", Layer.Silver)
    database.run(Runs.open(_, start, epoch(2)))

    // ADR-0034: a run of its source and layer, of their regular sequence, with no batch, under
    // the lease of the compaction of its table.
    val opened = find(start.id).value
    opened.start shouldBe start
    opened.start.leaseKey.value shouldBe "compaction:file:/srv/lake/silver/sales/orders"
    opened.start.compacts shouldBe None
    opened.txnAppId.value shouldBe s"${start.source}/silver"
    opened.batch shouldBe None
    (opened.vacuum, opened.vacuumFrom, opened.keptFor) shouldBe ((None, None, None))

    // The version that its table has when the run looks at it to vacuum it, written once: told
    // another, as a run that is tried again after a lost answer is, it keeps the first.
    database.run(Runs.vacuumsFrom(_, start.id, 11)) shouldBe Some(11)
    database.run(Runs.vacuumsFrom(_, start.id, 14)) shouldBe Some(11)
    find(start.id).value.vacuumFrom shouldBe Some(11)
    // Of a vacuum, and of no other run: nor of a compaction, which looks from a version of its
    // own, and a vacuum from none of that.
    val compaction = compacting("silver/sales/orders", Layer.Silver)
    database.run(Runs.open(_, compaction, epoch(1)))
    database.run(Runs.vacuumsFrom(_, compaction.id, 11)) shouldBe None
    database.run(Runs.lookedFrom(_, start.id, 11)) shouldBe None
    find(compaction.id).value.vacuumFrom shouldBe None
    find(start.id).value.compactionFrom shouldBe None

    val did = vacuumed(start = Some(12))
    database.run(Runs.end(_, start.id, RunEnd.Succeeded(vacuum = Some(did)))) shouldBe true
    val ended = find(start.id).value
    ended.status shouldBe RunStatus.Succeeded
    ended.vacuum shouldBe Some(did)
    ended.vacuumFrom shouldBe Some(11)
    ended.compaction shouldBe None
    // And one that ended looks from no other version: nothing is changed.
    database.run(Runs.vacuumsFrom(_, start.id, 20)) shouldBe None
    find(start.id).value.vacuumFrom shouldBe Some(11)

    // One that was denied the delete of two files says so in its counts, and nowhere else.
    val denied = vacuuming("silver/sales/orders", Layer.Silver)
    database.run(Runs.open(_, denied, epoch(3)))
    database.run(Runs.vacuumsFrom(_, denied.id, 13)) shouldBe Some(13)
    val left = did.copy(
      start = Some(Vacuum.Start(14, 40, 4096)),
      end = Some(Vacuum.End(15, filesDeleted = 38, directories = 3, completed = true))
    )
    database.run(
      Runs.end(_, denied.id, RunEnd.Failed(FailureClass.Permanent, "2 left", vacuum = Some(left)))
    ) shouldBe true
    find(denied.id).value.vacuum.value.filesLeft shouldBe Some(2L)
  }

  test("a vacuum that deleted nothing for a run in flight says which, and by what horizon") {
    val table = s"bronze/sales/${newSourceId()}"
    val inFlight = starting(source(newSourceId().value))
    database.run(Runs.open(_, inFlight, epoch(1)))
    val start = vacuuming(table, Layer.Bronze)
    database.run(Runs.open(_, start, epoch(1)))

    // ADR-0034: it made no commit, and had not looked at its table to vacuum it.
    val end = RunEnd.Failed(
      FailureClass.Transient,
      s"the run ${inFlight.id} writes the table since before its horizon",
      vacuum = Some(vacuumed(start = None)),
      keptFor = Some(inFlight.id)
    )
    database.run(Runs.end(_, start.id, end)) shouldBe true

    val ended = find(start.id).value
    ended.status shouldBe RunStatus.Failed
    ended.keptFor shouldBe Some(inFlight.id)
    ended.vacuum shouldBe Some(Vacuum(Week, Some(Horizon), None, None))
    ended.vacuumFrom shouldBe None
    // It left nothing that another is to look for.
    database.run(VacuumsFound.unsaid(_, start.leaseKey)) shouldBe Nil
  }

  test(
    "what a vacuum that ended with no end said had done is said once, by one that came " +
      "after, of each that looked at its table and of no other"
  ) {
    val table = s"silver/sales/${newSourceId()}"
    val lease = LeaseKey.compaction(s"file:/srv/lake/$table").value
    def opened(under: Long, from: Option[Long]): RunStart = {
      val start = vacuuming(table, Layer.Silver)
      database.run(Runs.open(_, start, epoch(under)))
      from.foreach(version => database.run(Runs.vacuumsFrom(_, start.id, version)))
      start
    }
    def ended(start: RunStart, end: RunEnd): RunStart = {
      database.run(Runs.end(_, start.id, end)) shouldBe true
      start
    }
    def unsaid = database.run(VacuumsFound.unsaid(_, lease))
    // What the commits of a run say, as whoever reads them in the log says it: no horizon.
    def foundAt(start: Long, ended: Boolean): Vacuum =
      vacuumed(Some(start), ended).copy(horizon = None)

    // Three that held the lease of the table one after another: one that died before it looked
    // at the table, and two that died after.
    val blind = opened(under = 1, from = None)
    val first = opened(under = 2, from = Some(7))
    val second = opened(under = 3, from = Some(9))
    // None is looked for while it runs: what the log says of it may not be all yet.
    unsaid shouldBe Nil
    Seq(blind, first, second).foreach(dead => database.run(Runs.abandon(_, dead.id)) shouldBe true)
    // Two that failed: one that had looked at the table, and says by what it went and no
    // commit, which its VACUUM may have made all the same; and one that had not looked.
    val failed = ended(
      opened(under = 4, from = Some(9)),
      RunEnd.Failed(FailureClass.Transient, "it lost its lease", vacuum = Some(vacuumed(None)))
    )
    val failedBlind =
      ended(opened(under = 5, from = None), RunEnd.Failed(FailureClass.Permanent, "no table"))
    // One that ended well said both its commits; one that failed and says the commit of its
    // end said all that there is; and one of another table is another's, as a compaction of
    // this one is.
    val vacuumedWell = ended(
      opened(under = 6, from = Some(10)),
      RunEnd.Succeeded(vacuum = Some(vacuumed(Some(11))))
    )
    val saidItsEnd = ended(
      opened(under = 7, from = Some(12)),
      RunEnd.Failed(FailureClass.Permanent, "2 left", vacuum = Some(vacuumed(Some(13))))
    )
    val elsewhere = vacuuming(s"silver/sales/${newSourceId()}", Layer.Silver)
    database.run(Runs.open(_, elsewhere, epoch(1)))
    database.run(Runs.vacuumsFrom(_, elsewhere.id, 3))
    database.run(Runs.abandon(_, elsewhere.id)) shouldBe true
    val compaction = compacting(table, Layer.Silver)
    database.run(Runs.open(_, compaction, epoch(8)))
    database.run(Runs.lookedFrom(_, compaction.id, 14))
    database.run(Runs.abandon(_, compaction.id)) shouldBe true

    // Those that looked at the table and said no end, the first to run first, each with how it
    // ended and from where it looked.
    unsaid shouldBe Seq(
      VacuumsFound.Unsaid(first.id, RunStatus.Abandoned, 7),
      VacuumsFound.Unsaid(second.id, RunStatus.Abandoned, 9),
      VacuumsFound.Unsaid(failed.id, RunStatus.Failed, 9)
    )
    // And the compaction that died is what the next compaction looks for, and not a vacuum.
    database.run(CompactionsFound.unsaid(_, lease)).map(_.run) shouldBe Seq(compaction.id)

    val next = opened(under = 9, from = None)
    // One that died between its two commits: how many it was to delete, and no more.
    database.run(
      VacuumsFound.found(_, first.id, next.id, Some(foundAt(8, ended = false)), 8)
    ) shouldBe true
    unsaid.map(_.run) shouldBe Seq(second.id, failed.id)
    // One that committed nothing is said too, and is looked for no more.
    database.run(VacuumsFound.found(_, second.id, next.id, None, 10)) shouldBe true
    // And one that failed after both its commits, as one that died after them.
    database.run(
      VacuumsFound.found(_, failed.id, next.id, Some(foundAt(10, ended = true)), 10)
    ) shouldBe true
    unsaid shouldBe Nil
    def foundOf(run: RunStart) = database.run { c =>
      query(
        c,
        "SELECT found_by_run::text, coalesce(vacuumed::text, 'none'), " +
          "looked_from_version::text FROM control.vacuum_found WHERE run_id = ?",
        run.id.uuid
      )
    }
    foundOf(first) shouldBe Seq(
      Seq(
        next.id.toString,
        """{"start": {"version": 8, "bytes_to_delete": 4096, "files_to_delete": 40}, """ +
          """"retention_ms": 604800000}""",
        "8"
      )
    )
    // With the first version of the log that was read for it.
    foundOf(second) shouldBe Seq(Seq(next.id.toString, "none", "10"))
    foundOf(failed).map(_.head) shouldBe Seq(next.id.toString)

    // Once: said again, by whoever, nothing is written.
    database.run(VacuumsFound.found(_, first.id, next.id, None, 8)) shouldBe false
    database.run(
      VacuumsFound.found(_, second.id, next.id, Some(foundAt(10, ended = true)), 10)
    ) shouldBe false
    // And of a vacuum that looked at its table and said no end alone: not of one that had not
    // looked, that said its end, that runs, or that is no vacuum.
    Seq(blind, failedBlind, vacuumedWell, saidItsEnd, next, compaction).foreach { other =>
      withClue(s"${other.id}: ") {
        database.run(
          VacuumsFound.found(_, other.id, next.id, Some(foundAt(15, ended = false)), 0)
        ) shouldBe false
      }
    }
    // What is said to be found has the commit of a start, and no horizon, which no commit says.
    val third = opened(under = 10, from = Some(15))
    database.run(Runs.abandon(_, third.id)) shouldBe true
    Seq(vacuumed(None).copy(horizon = None), vacuumed(Some(16))).foreach { notFound =>
      intercept[IllegalArgumentException] {
        database.run(VacuumsFound.found(_, third.id, next.id, Some(notFound), 16))
      }
    }
    // And it is found by a vacuum of the table: the table itself holds both to one.
    intercept[SQLException] {
      database.run(
        VacuumsFound.found(_, third.id, elsewhere.id, Some(foundAt(16, ended = false)), 16)
      )
    }.getSQLState shouldBe "23503"
    intercept[SQLException] {
      database.run(
        VacuumsFound.found(_, third.id, compaction.id, Some(foundAt(16, ended = false)), 16)
      )
    }.getSQLState shouldBe "23503"
    unsaid.map(_.run) shouldBe Seq(third.id)
  }

  test("a compaction that made no commit says how it tried, and one with no table says nothing") {
    // The quarantine of a source is a table that is compacted too (ADR-0033 §5).
    val lost = compacting(s"_quarantine/bronze/${newSourceId()}", Layer.Bronze)
    database.run(Runs.open(_, lost, epoch(1)))
    val tried = Compaction(whole = true, underLeases = true, commit = None)
    database.run(
      Runs.end(
        _,
        lost.id,
        RunEnd.Failed(
          FailureClass.Conflict,
          "it lost to a change of its table",
          compaction = Some(tried)
        )
      )
    ) shouldBe true
    val failed = find(lost.id).value
    failed.start shouldBe lost
    failed.compaction shouldBe Some(tried)
    failed.failure.value.failure shouldBe FailureClass.Conflict

    // Nothing to put together: no commit, and it ended well.
    val nothing = compacting("bronze/sales/orders", Layer.Bronze)
    database.run(Runs.open(_, nothing, epoch(1)))
    val found = Compaction(whole = true, underLeases = false, commit = None)
    database.run(Runs.end(_, nothing.id, RunEnd.Succeeded(compaction = Some(found)))) shouldBe true
    find(nothing.id).value.compaction shouldBe Some(found)

    // A table that is not there yet: the run says none of it.
    val noTable = compacting("bronze/sales/returns", Layer.Bronze)
    database.run(Runs.open(_, noTable, epoch(1)))
    database.run(Runs.end(_, noTable.id, RunEnd.Succeeded())) shouldBe true
    find(noTable.id).value.compaction shouldBe None

    // And one that found the lease of its table taken says which table it was for.
    val skipped = compacting("silver/sales/orders", Layer.Silver)
    database.run(Runs.skip(_, skipped, lost.id))
    find(skipped.id).value.start shouldBe skipped
    find(skipped.id).value.status shouldBe RunStatus.SkippedLocked
  }

  test("a run of Bronze says none of them: its rows are written or set apart") {
    Seq(
      RunCounts(rowsSuperseded = Some(0)),
      RunCounts(rowsNotApplied = Some(0)),
      RunCounts(rowsLate = Some(0))
    ).foreach { counts =>
      val start = starting(source(newSourceId().value))
      database.run(Runs.open(_, start, epoch(1)))

      withClue(s"$counts: ") {
        intercept[SQLException](
          database.run(Runs.end(_, start.id, RunEnd.Succeeded(counts)))
        ).getSQLState shouldBe "23514"
      }
      find(start.id).value.status shouldBe RunStatus.Running
    }
  }

  test("a run that fails says the class of its failure, and no more than a message of it") {
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))
    val long = "the source did not answer; " * 200

    database.run(
      Runs.end(
        _,
        start.id,
        RunEnd.Failed(FailureClass.Transient, long, RunCounts(retries = Some(5)))
      )
    ) shouldBe true

    val record = find(start.id).value
    record.status shouldBe RunStatus.Failed
    record.failure.value.failure shouldBe FailureClass.Transient
    record.failure.value.message shouldBe long.take(Runs.MaxMessageLength)
    // What it did not get to count is missing, not zero.
    record.counts shouldBe RunCounts(retries = Some(5))
  }

  /** A character outside the first plane: two units of UTF-16, a pair of surrogates. */
  private val Pair = new String(Character.toChars(0x1f600))

  test("a message is cut by its characters, and never inside one") {
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))
    // Its 2000th character is outside the first plane, a pair of surrogates, as a name of a
    // file may have one: a cut of 2000 units of UTF-16 kept half of it, which was written `?`.
    val kept = "x" * (Runs.MaxMessageLength - 1) + Pair
    database.run(
      Runs.end(_, start.id, RunEnd.Failed(FailureClass.Permanent, kept + " and more"))
    ) shouldBe true

    find(start.id).value.failure.value.message shouldBe kept
  }

  test("each class of failure is one that the audit trail takes") {
    FailureClass.All.foreach { failure =>
      val start = starting(source(newSourceId().value))
      database.run(Runs.open(_, start, epoch(1)))
      database.run(Runs.end(_, start.id, RunEnd.Failed(failure, "why"))) shouldBe true
      find(start.id).value.failure shouldBe Some(RunFailure(failure, "why"))
    }
  }

  test("a run that was abandoned by the one that took its lease is told so, and changes nothing") {
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))

    // The run that takes over the lease, which expired.
    database.run(Runs.abandon(_, start.id)) shouldBe true
    val abandoned = find(start.id).value
    abandoned.status shouldBe RunStatus.Abandoned
    abandoned.finishedAt should not be empty

    // The zombie finishes its work, and reports.
    database.run(
      Runs.end(_, start.id, RunEnd.Succeeded(RunCounts(rowsWritten = Some(10))))
    ) shouldBe false
    database.run(
      Runs.end(_, start.id, RunEnd.Failed(FailureClass.Permanent, "late"))
    ) shouldBe false
    find(start.id).value shouldBe abandoned
  }

  test("a run ends once: the second end, and an abandon after it, change nothing") {
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))
    database.run(
      Runs.end(_, start.id, RunEnd.Succeeded(RunCounts(rowsRead = Some(1))))
    ) shouldBe true
    val ended = find(start.id).value

    database.run(Runs.end(_, start.id, RunEnd.Failed(FailureClass.Data, "again"))) shouldBe false
    database.run(Runs.abandon(_, start.id)) shouldBe false
    find(start.id).value shouldBe ended
  }

  test("a run is not opened without its configuration stored, nor twice") {
    val start = starting(source(newSourceId().value))
    val unknown = start.copy(id = RunId.generate(), configHash = "f" * 64)

    intercept[SQLException](
      database.run(Runs.open(_, unknown, epoch(1)))
    ).getSQLState shouldBe "23503"
    find(unknown.id) shouldBe None

    database.run(Runs.open(_, start, epoch(1)))
    intercept[SQLException](
      database.run(Runs.open(_, start, epoch(2)))
    ).getSQLState shouldBe "23505"
    val holder = starting(source(newSourceId().value))
    database.run(Runs.open(_, holder, epoch(1)))
    intercept[SQLException](
      database.run(Runs.skip(_, start, holder.id))
    ).getSQLState shouldBe "23505"
    find(start.id).value.epoch shouldBe Some(epoch(1))
  }

  test("a run is opened in the transaction of whoever opens it: with it, or not at all") {
    val start = starting(source(newSourceId().value))

    intercept[IllegalStateException] {
      database.transaction { c =>
        Runs.open(c, start, epoch(1))
        // Seen by the transaction that wrote it, and by no other.
        Runs.find(c, start.id) should not be empty
        find(start.id) shouldBe None
        throw new IllegalStateException("the lease was not taken after all")
      }
    }
    find(start.id) shouldBe None

    database.transaction { c =>
      Runs.open(c, start, epoch(1))
      Runs.end(c, start.id, RunEnd.Succeeded()) shouldBe true
    }
    find(start.id).value.status shouldBe RunStatus.Succeeded
  }

  test("a run that does not exist is not found, and is ended by nobody") {
    val nobody = RunId.generate()

    find(nobody) shouldBe None
    database.run(Runs.end(_, nobody, RunEnd.Succeeded())) shouldBe false
    database.run(Runs.abandon(_, nobody)) shouldBe false
  }

  test("a row that the model does not know is said, and not read as something else") {
    // A schema and an application that are not each other's: a status of a later version.
    val start = starting(source(newSourceId().value))
    database.run(Runs.open(_, start, epoch(1)))
    asSuperuser { c =>
      update(c, "ALTER TABLE control.ingestion_run DROP CONSTRAINT ingestion_run_layer_check"): Unit
      // With the name of its sequence in that layer, which V7 holds to its layer.
      update(
        c,
        "UPDATE control.ingestion_run SET layer = 'gold', txn_app_id = source_id || '/gold' " +
          "WHERE run_id = ?",
        start.id.uuid
      ) shouldBe 1
    }

    try
      intercept[IllegalStateException](find(start.id)).getMessage shouldBe
        "control.ingestion_run.layer 'gold' must be one of bronze, silver"
    finally
      asSuperuser { c =>
        update(
          c,
          "UPDATE control.ingestion_run SET layer = 'bronze', txn_app_id = source_id || '/bronze' " +
            "WHERE run_id = ?",
          start.id.uuid
        ): Unit
        update(
          c,
          "ALTER TABLE control.ingestion_run ADD CONSTRAINT ingestion_run_layer_check " +
            "CHECK (layer IN ('bronze', 'silver'))"
        ): Unit
      }
    find(start.id).value.start.layer shouldBe Layer.Bronze
  }
}
