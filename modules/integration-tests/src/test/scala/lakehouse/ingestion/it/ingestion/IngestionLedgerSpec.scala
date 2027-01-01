package lakehouse.ingestion.it.ingestion

import java.time.Instant
import java.util.UUID

import scala.concurrent.duration._

import io.circe.Json
import lakehouse.ingestion.core.control.{BatchStatus, Layer, RunId, RunKind, RunStatus}
import lakehouse.ingestion.engine.delta.CommitMetadata
import lakehouse.ingestion.it.ingestion.IngestionLedger._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The rules of the ledger, each on facts made by hand: a source as it should be, and the same
 * source with one thing wrong, which the ledger names and nothing else.
 */
final class IngestionLedgerSpec extends AnyFunSuite with Matchers {

  private val T = "file:/lake/bronze/s"
  private val U = "file:/lake/bronze/other"
  private val Q = "file:/lake/_quarantine/bronze/s"

  private def file(name: String) = TakenFile(s"s/$name", 10, 1000)

  // The runs of the source. r3 wrote batch 3 and died; r4 rolled it forward. r5 gave batch 4
  // up when one of its files changed, after its quarantine was written. Batch 5 had no rows.
  private val r1, r2, r3, r4, r5, r6 = RunId.generate()

  private val clean = Facts(
    batches = Seq(
      Batch(1, BatchStatus.Committed, T, Some(r1), Seq(Output(T, Some(0))), files = Set(file("a"))),
      Batch(
        2,
        BatchStatus.Committed,
        T,
        Some(r2),
        Seq(Output(Q, Some(0)), Output(T, Some(1))),
        files = Set(file("b"))
      ),
      Batch(3, BatchStatus.Committed, T, Some(r4), Seq(Output(T, Some(2))), files = Set(file("c"))),
      Batch(4, BatchStatus.Abandoned, T, files = Set(file("d"))),
      Batch(5, BatchStatus.Committed, T, Some(r6), Nil, files = Set(file("e")))
    ),
    runs = Seq(
      Run(r1, Some(1), RunStatus.Succeeded, Some(2)),
      Run(r2, Some(2), RunStatus.Succeeded, Some(1)),
      Run(r3, Some(3), RunStatus.Abandoned),
      Run(r4, Some(3), RunStatus.Succeeded),
      Run(r5, Some(4), RunStatus.Failed),
      Run(r6, Some(5), RunStatus.Succeeded, Some(0))
    ),
    state = Some(State(None, 5, r6)),
    taken = Set(file("a") -> 1L, file("b") -> 2L, file("c") -> 3L, file("e") -> 5L),
    data = Seq(
      Table(
        T,
        Seq(Commit(0, Seq(1)), Commit(1, Seq(2)), Commit(2, Seq(3))),
        keptFrom = Some(0),
        lastTxn = Some(3),
        rows = Seq(Rows(r1.toString, 1, 2), Rows(r2.toString, 2, 1), Rows(r3.toString, 3, 4))
      )
    ),
    quarantine = Table(
      Q,
      Seq(Commit(0, Seq(2)), Commit(1, Seq(4))),
      keptFrom = Some(0),
      lastTxn = Some(4),
      rows = Seq(Rows(r2.toString, 2, 1), Rows(r5.toString, 4, 3))
    )
  )

  private def rules(facts: Facts): Set[Rule] = IngestionLedger.check(facts).map(_.rule).toSet

  private def batch(facts: Facts, seq: Long)(change: Batch => Batch): Facts =
    facts.copy(batches = facts.batches.map(b => if (b.seq == seq) change(b) else b))

  private def table(facts: Facts)(change: Table => Table): Facts =
    facts.copy(data = facts.data.map(change))

  private def quarantine(facts: Facts)(change: Table => Table): Facts =
    facts.copy(quarantine = change(facts.quarantine))

  private def run(facts: Facts, id: RunId)(change: Run => Run): Facts =
    facts.copy(runs = facts.runs.map(r => if (r.id == id) change(r) else r))

  /** A sixth batch, planned by a run that died; the run that found it ended. */
  private val r7 = RunId.generate()
  private val planned = clean.copy(
    batches = clean.batches :+ Batch(6, BatchStatus.Planned, T, files = Set(file("f"))),
    runs = clean.runs :+ Run(r7, Some(6), RunStatus.Abandoned)
  )

  /** Two resets after batch 5 (ADR-0021 §3): r8 kept the watermark, and r9 set one. */
  private val r8, r9 = RunId.generate()
  private val at = Json.obj("value" -> Json.fromString("2026-11-19T11:00:00Z"))
  private def resetBy(id: RunId) = Run(id, None, RunStatus.Succeeded, kind = RunKind.Reset)
  private val reset = clean.copy(
    runs = clean.runs ++ Seq(resetBy(r8), resetBy(r9)),
    state = Some(State(Some(at), 5, r9)),
    resets = Seq(
      Reset(r8, State(None, 5, r6), State(None, 5, r8)),
      Reset(r9, State(None, 5, r8), State(Some(at), 5, r9))
    )
  )

  /** A sixth batch that read the files of batch 1 again, by a reprocess, with no rows. */
  private val r10 = RunId.generate()
  private val reprocessed = clean.copy(
    batches = clean.batches :+
      Batch(
        6,
        BatchStatus.Committed,
        T,
        Some(r10),
        Nil,
        files = Set(file("a")),
        reprocessOf = Some(1)
      ),
    runs = clean.runs :+ Run(r10, Some(6), RunStatus.Succeeded, Some(0), RunKind.Reprocess),
    state = Some(State(None, 6, r10))
  )
  private def reprocessing(of: Long, files: Set[TakenFile] = Set(file("a"))): Facts =
    batch(reprocessed, 6)(_.copy(reprocessOf = Some(of), files = files))

  // -----------------------------------------------------------------------------------------------
  // What is as it should be
  // -----------------------------------------------------------------------------------------------

  test("a source as it should be breaks no rule, with a batch rolled forward, given up and empty") {
    IngestionLedger.check(clean) shouldBe empty
  }

  test("a planned batch in no table is to be replayed, and breaks no rule") {
    IngestionLedger.check(planned) shouldBe empty
  }

  test("a planned batch that its quarantine has and its data table has not is to be replayed") {
    // What a run that dies at AfterQuarantineWrite leaves: the data table decides, and has not.
    val left = quarantine(planned)(q =>
      q.copy(
        commits = q.commits :+ Commit(2, Seq(6)),
        lastTxn = Some(6),
        rows = q.rows :+ Rows(r7.toString, 6, 2)
      )
    )
    IngestionLedger.check(left) shouldBe empty
  }

  test(
    "a planned batch that its data table has is to be rolled forward, with or without its quarantine"
  ) {
    val written = table(planned)(t =>
      t.copy(
        commits = t.commits :+ Commit(3, Seq(6)),
        lastTxn = Some(6),
        rows = t.rows :+ Rows(r7.toString, 6, 5)
      )
    )
    IngestionLedger.check(written) shouldBe empty
    val withItsQuarantine = quarantine(written)(q =>
      q.copy(commits = q.commits :+ Commit(2, Seq(6)), rows = q.rows :+ Rows(r7.toString, 6, 1))
    )
    IngestionLedger.check(withItsQuarantine) shouldBe empty
  }

  test("a batch whose commit the log no longer keeps is in its table by what Delta says") {
    val cleaned = quarantine(
      table(clean)(t => t.copy(commits = t.commits.drop(2), keptFrom = Some(2)))
    )(q => q.copy(commits = q.commits.drop(1), keptFrom = Some(1)))
    IngestionLedger.check(cleaned) shouldBe empty
    // A version that was not known when the batch was committed (P5.10), the same.
    IngestionLedger.check(batch(cleaned, 1)(_.copy(outputs = Seq(Output(T, None))))) shouldBe empty
    // Delta says that the table has not reached the batch: then it is not there.
    rules(table(cleaned)(_.copy(lastTxn = Some(0)))) shouldBe Set(Rule.RecordedNotInTable)
  }

  test("the state of a source loaded by a watermark is that of the plan of its last batch") {
    val at = Json.obj("value" -> Json.fromString("2026-11-19T11:00:00Z"))
    val loaded = batch(clean, 5)(_.copy(watermark = Some(at)))
    IngestionLedger.check(loaded.copy(state = Some(State(Some(at), 5, r6)))) shouldBe empty
    rules(loaded) shouldBe Set(Rule.StateNotOfLastBatch)
  }

  test("a state reset after the last batch is the reset's, and each reset is of what there was") {
    IngestionLedger.check(reset) shouldBe empty
    // A reset before batch 5, of the state of batch 3; and one after it, of the state of 5.
    val between = clean.copy(
      runs = clean.runs ++ Seq(resetBy(r8), resetBy(r9)),
      state = Some(State(None, 5, r9)),
      resets = Seq(
        Reset(r8, State(None, 3, r4), State(None, 3, r8)),
        Reset(r9, State(None, 5, r6), State(None, 5, r9))
      )
    )
    IngestionLedger.check(between) shouldBe empty
    // And with a batch after both, the state is that batch's again.
    IngestionLedger.check(
      between.copy(state = clean.state, resets = between.resets.take(1))
    ) shouldBe
      empty
  }

  test("a reprocess reads the files of a committed batch again, and takes none") {
    IngestionLedger.check(reprocessed) shouldBe empty
  }

  // -----------------------------------------------------------------------------------------------
  // Each rule, broken alone
  // -----------------------------------------------------------------------------------------------

  test("a committed batch that its table has no commit of") {
    rules(table(clean)(t => t.copy(commits = t.commits.tail))) shouldBe Set(Rule.RecordedNotInTable)
  }

  test("a table that has a committed batch whose commit does not record it") {
    rules(batch(clean, 2)(_.copy(outputs = Seq(Output(T, Some(1)))))) shouldBe
      Set(Rule.InTableNotRecorded)
  }

  test("a batch in two commits of one table") {
    rules(table(clean)(t => t.copy(commits = t.commits :+ Commit(3, Seq(1))))) shouldBe
      Set(Rule.InTwoCommits)
    rules(
      quarantine(planned)(q =>
        q.copy(commits = q.commits ++ Seq(Commit(2, Seq(6)), Commit(3, Seq(6))))
      )
    ) shouldBe
      Set(Rule.InTwoCommits)
  }

  test("a batch that records its table at another version than the one that has it") {
    rules(batch(clean, 1)(_.copy(outputs = Seq(Output(T, Some(1)))))) shouldBe
      Set(Rule.AtAnotherVersion)
  }

  test("a batch in a data table other than the one that it was planned for") {
    val other = clean.copy(data = clean.data :+ Table(U, Seq(Commit(0, Seq(3))), Some(0), Some(3)))
    rules(other) shouldBe Set(Rule.InTableNotRecorded, Rule.InAnotherTable)
    val plannedThere =
      planned.copy(data = planned.data :+ Table(U, Seq(Commit(0, Seq(6))), Some(0), Some(6)))
    rules(plannedThere) shouldBe Set(Rule.InAnotherTable)
  }

  test("a batch that was given up, in its data table") {
    rules(table(clean)(t => t.copy(commits = t.commits :+ Commit(3, Seq(4))))) shouldBe
      Set(Rule.AbandonedInTable)
  }

  test("a planned batch that is not the last of its sequence") {
    rules(batch(clean, 4)(_.copy(status = BatchStatus.Planned))) shouldBe Set(Rule.PlannedNotLast)
  }

  test("a number of the sequence in a table that no batch has") {
    rules(table(clean)(t => t.copy(commits = t.commits :+ Commit(3, Seq(9))))) shouldBe
      Set(Rule.TxnOfNoBatch)
    rules(quarantine(clean)(q => q.copy(commits = q.commits :+ Commit(2, Seq(9))))) shouldBe
      Set(Rule.TxnOfNoBatch)
  }

  test("rows under a run that the source does not have") {
    val stranger = RunId.generate().toString
    rules(table(clean)(t => t.copy(rows = t.rows :+ Rows(stranger, 99, 1)))) shouldBe
      Set(Rule.RowsOfNoRun)
  }

  test("rows under a batch that is not the one that their run took") {
    rules(table(clean)(t => t.copy(rows = t.rows :+ Rows(r1.toString, 7, 1)))) shouldBe
      Set(Rule.RowsOfAnotherBatch)
  }

  test("rows of a batch that was given up, or planned for another table, in a data table") {
    rules(table(clean)(t => t.copy(rows = t.rows :+ Rows(r5.toString, 4, 3)))) shouldBe
      Set(Rule.RowsOfNoWrittenBatch)
    val other = clean.copy(data = clean.data :+ Table(U, rows = Seq(Rows(r1.toString, 1, 1))))
    rules(other) shouldBe Set(Rule.RowsOfNoWrittenBatch)
  }

  test("the rows of one batch under two runs") {
    val again = RunId.generate()
    val twice = table(clean.copy(runs = clean.runs :+ Run(again, Some(2), RunStatus.Abandoned)))(
      t => t.copy(rows = t.rows :+ Rows(again.toString, 2, 1))
    )
    rules(twice) shouldBe Set(Rule.BatchByTwoRuns)
    rules(
      quarantine(clean.copy(runs = clean.runs :+ Run(again, Some(2), RunStatus.Abandoned)))(q =>
        q.copy(rows = q.rows :+ Rows(again.toString, 2, 1))
      )
    ) shouldBe Set(Rule.BatchByTwoRuns)
  }

  test("a run that wrote and committed a batch, and says another number of rows") {
    rules(run(clean, r1)(_.copy(rowsWritten = Some(3)))) shouldBe Set(Rule.RowsNotAsCounted)
  }

  test("a state that is not that of the last committed batch") {
    rules(clean.copy(state = Some(State(None, 3, r6)))) shouldBe Set(Rule.StateNotOfLastBatch)
    rules(clean.copy(state = Some(State(None, 5, r4)))) shouldBe Set(Rule.StateNotOfLastBatch)
    rules(clean.copy(state = None)) shouldBe Set(Rule.StateNotOfLastBatch)
    val nothing = clean.copy(
      batches = clean.batches.filter(_.status != BatchStatus.Committed),
      taken = Set.empty,
      data = Seq(Table(T)),
      quarantine = Table(Q),
      runs = clean.runs.filter(_.id == r5)
    )
    rules(nothing) shouldBe Set(Rule.StateNotOfLastBatch)
    IngestionLedger.check(nothing.copy(state = None)) shouldBe empty
  }

  test("a state that is not what the last reset left") {
    rules(reset.copy(state = Some(State(None, 5, r9)))) shouldBe Set(Rule.StateNotOfLastBatch)
    rules(reset.copy(state = clean.state)) shouldBe Set(Rule.StateNotOfLastBatch)
  }

  test("a reset of a state that was not there, that moves the sequence, or says another run") {
    // Of the state of batch 5, which r8 had reset already.
    rules(
      reset.copy(resets =
        reset.resets.updated(1, reset.resets(1).copy(before = State(None, 5, r6)))
      )
    ) shouldBe
      Set(Rule.ResetNotChained)
    // To batch 1: the sequence started again. What r9 reset is then not what r8 left.
    rules(
      reset.copy(resets = reset.resets.updated(0, reset.resets(0).copy(after = State(None, 1, r8))))
    ) shouldBe
      Set(Rule.ResetNotChained)
    // Moved by a run that is not the reset's.
    rules(
      reset.copy(
        state = Some(State(Some(at), 5, r8)),
        resets = reset.resets.updated(1, reset.resets(1).copy(after = State(Some(at), 5, r8)))
      )
    ) shouldBe Set(Rule.ResetNotChained)
    // Of no committed batch.
    rules(
      reset.copy(resets =
        reset.resets.updated(0, reset.resets(0).copy(before = State(None, 4, r5)))
      )
    ) shouldBe
      Set(Rule.ResetNotChained)
  }

  test("a reset by a run that did not succeed, that does not reset, or that is no run") {
    rules(run(reset, r9)(_.copy(status = RunStatus.Failed))) shouldBe Set(Rule.ResetNotSucceeded)
    rules(run(reset, r9)(_.copy(kind = RunKind.Regular))) shouldBe Set(Rule.ResetNotSucceeded)
    rules(reset.copy(runs = reset.runs.filter(_.id != r9))) shouldBe Set(Rule.ResetNotSucceeded)
    IngestionLedger.check(run(reset, r9)(_.copy(status = RunStatus.Failed))).map(_.message) shouldBe
      Seq(s"the state was reset by the run $r9, of the kind reset, which ended FAILED")
  }

  test("a reprocess of a batch that was not committed, that is not before it, or of other files") {
    rules(reprocessing(4, Set(file("d")))) shouldBe Set(Rule.ReprocessNotOfCommitted)
    rules(reprocessing(9)) shouldBe Set(Rule.ReprocessNotOfCommitted)
    rules(reprocessing(1, Set(file("b")))) shouldBe Set(Rule.ReprocessNotOfCommitted)
    IngestionLedger.check(reprocessing(4, Set(file("d")))).map(_.message) shouldBe
      Seq("batch 6 reprocesses batch 4, which is ABANDONED")
  }

  test("a reprocess whose files were taken again") {
    rules(reprocessed.copy(taken = reprocessed.taken + (file("a") -> 6L))) shouldBe
      Set(Rule.FilesNotAsCommitted)
  }

  test("files taken that are not those of the committed plans") {
    rules(clean.copy(taken = clean.taken - (file("b") -> 2L))) shouldBe Set(
      Rule.FilesNotAsCommitted
    )
    rules(clean.copy(taken = clean.taken + (file("d") -> 4L))) shouldBe Set(
      Rule.FilesNotAsCommitted
    )
    rules(clean.copy(taken = clean.taken - (file("b") -> 2L) + (file("b") -> 3L))) shouldBe
      Set(Rule.FilesNotAsCommitted)
  }

  test("a file that failed is of the plan of the batch given up for it, and nothing took it") {
    // Batch 4 was given up for d, which cannot be read, as a source that skips such files does.
    val skipped = clean.copy(failed = Set(file("d") -> 4L))
    rules(skipped) shouldBe empty

    // Of a batch that was committed (which took it), of one that is no batch, and of a plan that
    // does not have it.
    rules(clean.copy(failed = Set(file("e") -> 5L))) shouldBe Set(Rule.FailedNotOfAbandoned)
    rules(clean.copy(failed = Set(file("d") -> 9L))) shouldBe Set(Rule.FailedNotOfAbandoned)
    rules(clean.copy(failed = Set(file("x") -> 4L))) shouldBe Set(Rule.FailedNotOfAbandoned)
    // And one that a batch took as well, as it is in the plan of a committed batch.
    rules(
      batch(skipped, 5)(_.copy(files = Set(file("d"), file("e"))))
        .copy(taken = skipped.taken + (file("d") -> 5L))
    ) shouldBe Set(Rule.FailedNotOfAbandoned)
    IngestionLedger.check(clean.copy(failed = Set(file("e") -> 5L))).map(_.message) shouldBe Seq(
      "s/e (10 bytes, 1000 ms), failed by batch 5, which is COMMITTED",
      "s/e (10 bytes, 1000 ms), failed by batch 5, and taken"
    )
  }

  test("a run still running, and a batch committed by a run that did not succeed") {
    rules(run(clean, r3)(_.copy(status = RunStatus.Running))) shouldBe Set(Rule.StillRunning)
    rules(run(clean, r1)(_.copy(status = RunStatus.Failed))) shouldBe
      Set(Rule.CommitterNotSucceeded)
  }

  test("each violation says what it found, by batch, table and run") {
    val found = IngestionLedger.check(run(clean, r1)(_.copy(rowsWritten = Some(3))))
    found.map(_.message) shouldBe Seq(
      s"the run $r1 wrote and committed batch 1, and says 3 rows written; $T has 2"
    )
  }

  // -----------------------------------------------------------------------------------------------
  // The sequence of a backfill (P7.6)
  // -----------------------------------------------------------------------------------------------

  private def day(n: Int): Instant = Instant.parse(f"2025-01-$n%02dT00:00:00Z")
  private def reached(at: Instant) = Some(Json.obj("value" -> Json.fromString(at.toString)))

  private def chunk(seq: Long, status: BatchStatus, from: Int, to: Int, by: Option[RunId] = None) =
    Batch(
      seq,
      status,
      T,
      by,
      by.fold(Seq.empty[Output])(_ => Seq(Output(T, Some(2 + seq)))),
      watermark = reached(day(to)),
      window = Some(Window(Some(day(from)), day(to)))
    )

  // The runs of a backfill of (1 January, 4 January], in chunks of a day. b2 died with chunk 2
  // planned, and it was given up: b3 read the same day again. Chunk 4 had no rows.
  private val b1, b2, b3, b4 = RunId.generate()
  private def backfillRun(id: RunId, seq: Long, status: RunStatus, rows: Option[Long] = None) =
    Run(id, Some(seq), status, rows, RunKind.Backfill)

  private val backfilled = Facts(
    batches = Seq(
      chunk(1, BatchStatus.Committed, 1, 2, Some(b1)),
      chunk(2, BatchStatus.Abandoned, 2, 3),
      chunk(3, BatchStatus.Committed, 2, 3, Some(b3)),
      chunk(4, BatchStatus.Committed, 3, 4, Some(b4)).copy(outputs = Nil)
    ),
    runs = Seq(
      backfillRun(b1, 1, RunStatus.Succeeded, Some(2)),
      backfillRun(b2, 2, RunStatus.Failed),
      backfillRun(b3, 3, RunStatus.Succeeded, Some(1)),
      backfillRun(b4, 4, RunStatus.Succeeded, Some(0))
    ),
    state = Some(State(reached(day(4)), 4, b4)),
    taken = Set.empty,
    data = Seq(
      Table(
        T,
        Seq(Commit(3, Seq(1)), Commit(5, Seq(3))),
        keptFrom = Some(0),
        lastTxn = Some(3),
        rows = Seq(Rows(b1.toString, 1, 2), Rows(b3.toString, 3, 1))
      )
    ),
    quarantine = Table(Q),
    backfill = Some(Backfill(day(1), day(4), complete = true))
  )

  /** The same backfill with chunk 4 planned, by a run that died: it is not complete. */
  private val backfilling = backfilled.copy(
    batches = backfilled.batches.init :+ chunk(4, BatchStatus.Planned, 3, 4),
    runs = backfilled.runs.init :+ backfillRun(b4, 4, RunStatus.Abandoned),
    state = Some(State(reached(day(3)), 3, b3)),
    backfill = Some(Backfill(day(1), day(4), complete = false))
  )

  private def window(facts: Facts, seq: Long)(lower: Instant, upper: Instant): Facts =
    batch(facts, seq)(_.copy(window = Some(Window(Some(lower), upper))))

  test("a backfill whose chunks follow each other to the end of its range breaks no rule") {
    IngestionLedger.check(backfilled) shouldBe empty
  }

  test("a backfill with a chunk planned, by a run that died, is not complete, and breaks no rule") {
    IngestionLedger.check(backfilling) shouldBe empty
  }

  test("chunks that leave a gap, read a moment twice, end past the range, or have no window") {
    val gap = window(backfilled, 3)(day(2).plusSeconds(3600), day(3))
    rules(gap) shouldBe Set(Rule.ChunksNotTiled)
    IngestionLedger.check(gap).map(_.message) shouldBe Seq(
      "chunk 3 starts at 2025-01-02T01:00:00Z, and the chunks committed before it read up to " +
        "2025-01-02T00:00:00Z"
    )
    rules(window(backfilled, 3)(day(1), day(3))) shouldBe Set(Rule.ChunksNotTiled)
    // A chunk given up starts where the one before it ended, as the one that reads it again.
    rules(window(backfilled, 2)(day(1), day(3))) shouldBe Set(Rule.ChunksNotTiled)
    rules(window(backfilling, 4)(day(3), day(5))) shouldBe Set(Rule.ChunksNotTiled)
    IngestionLedger.check(window(backfilling, 4)(day(3), day(5))).map(_.message) shouldBe Seq(
      "chunk 4 ends at 2025-01-05T00:00:00Z, outside (2025-01-03T00:00:00Z, 2025-01-04T00:00:00Z]"
    )
    rules(window(backfilling, 4)(day(3), day(3))) shouldBe Set(Rule.ChunksNotTiled)
    rules(batch(backfilling, 4)(_.copy(window = None))) shouldBe Set(Rule.ChunksNotTiled)
  }

  test(
    "a backfill complete short of the end of its range, and one read to its end and not complete"
  ) {
    rules(backfilling.copy(backfill = Some(Backfill(day(1), day(4), complete = true)))) shouldBe
      Set(Rule.CompleteNotAsRead)
    rules(backfilled.copy(backfill = Some(Backfill(day(1), day(4), complete = false)))) shouldBe
      Set(Rule.CompleteNotAsRead)
    IngestionLedger
      .check(backfilling.copy(backfill = Some(Backfill(day(1), day(4), complete = true))))
      .map(_.message) shouldBe Seq(
      "the backfill is complete, and its chunks committed read up to 2025-01-03T00:00:00Z, " +
        "short of 2025-01-04T00:00:00Z"
    )
  }

  test("the progress of a backfill is that of its last chunk committed, by the run that did") {
    rules(backfilled.copy(state = Some(State(reached(day(3)), 3, b3)))) shouldBe
      Set(Rule.StateNotOfLastBatch)
    rules(backfilled.copy(state = Some(State(reached(day(4)), 4, b3)))) shouldBe
      Set(Rule.StateNotOfLastBatch)
    rules(backfilled.copy(state = None)) shouldBe Set(Rule.StateNotOfLastBatch)
  }

  // -----------------------------------------------------------------------------------------------
  // The state that the commit of a batch says (E12)
  // -----------------------------------------------------------------------------------------------

  private val plane = UUID.fromString("7c0e7f0a-52a1-4c7e-8a51-0d1f6f6a2b01")
  private val another = UUID.fromString("7c0e7f0a-52a1-4c7e-8a51-0d1f6f6a2b02")

  private def says(
      watermark: Option[Json],
      backfill: Option[CommitMetadata.State.Backfill] = None,
      of: UUID = plane
  ): Option[CommitMetadata.State] = Some(CommitMetadata.State(of, watermark, backfill))

  /** The same, with each commit of its tables that says no run said by a run of the source. */
  private def byARun(facts: Facts): Facts = {
    def said(of: Table) =
      of.copy(commits = of.commits.map(c => c.copy(run = c.run.orElse(Some(r1)))))
    quarantine(table(facts)(said))(said)
  }

  private def commit(facts: Facts, version: Long)(change: Commit => Commit): Facts =
    table(facts)(t =>
      t.copy(commits = t.commits.map(c => if (c.version == version) change(c) else c))
    )

  /** The source, with commits that say its state: that of a source of files, which has no watermark. */
  private val saying = byARun(table(clean.copy(controlPlane = Some(plane))) { t =>
    t.copy(commits = t.commits.map(_.copy(state = says(None))))
  })

  /** The backfill, with chunk 4 in its table, and commits that say what the backfill is. */
  private def ofTheBackfill(complete: Boolean) =
    Some(CommitMetadata.State.Backfill(day(1), day(4), 1.day, complete))
  private val backfillSaying = backfilled.copy(
    batches = backfilled.batches.init :+ chunk(4, BatchStatus.Committed, 3, 4, Some(b4)),
    data = Seq(
      Table(
        T,
        Seq(
          Commit(3, Seq(1), says(reached(day(2)), ofTheBackfill(complete = false)), Some(b1)),
          Commit(5, Seq(3), says(reached(day(3)), ofTheBackfill(complete = false)), Some(b3)),
          Commit(6, Seq(4), says(reached(day(4)), ofTheBackfill(complete = true)), Some(b4))
        ),
        keptFrom = Some(0),
        lastTxn = Some(4),
        rows = Seq(Rows(b1.toString, 1, 2), Rows(b3.toString, 3, 1))
      )
    ),
    backfill = Some(Backfill(day(1), day(4), complete = true, Some(1.day))),
    controlPlane = Some(plane)
  )

  test("commits that say the state of their batch, of the control plane of the facts") {
    IngestionLedger.check(saying) shouldBe empty
    IngestionLedger.check(backfillSaying) shouldBe empty
    // Nothing is asked of a sequence whose facts name no control plane: its commits say none yet.
    IngestionLedger.check(clean) shouldBe empty
    // The quarantine says no state, and is asked for none.
    saying.quarantine.commits.flatMap(_.state) shouldBe empty
  }

  test("a commit that holds the transaction of a batch and says no state") {
    val silent = commit(saying, 1)(_.copy(state = None))
    rules(silent) shouldBe Set(Rule.CommitWithoutItsState)
    IngestionLedger.check(silent).map(_.message) shouldBe Seq(
      s"the commit of batch 2 at version 1 of $T says no state of its sequence that can be read"
    )
    // A commit of the table that holds no transaction of the sequence says none, and need not.
    rules(table(saying)(t => t.copy(commits = t.commits :+ Commit(3, Nil)))) shouldBe empty
  }

  test("a commit that holds the transaction of a batch under a run that the source does not have") {
    val stranger = RunId.generate()
    val anothers = commit(saying, 1)(_.copy(run = Some(stranger)))
    rules(anothers) shouldBe Set(Rule.CommitOfNoRun)
    IngestionLedger.check(anothers).map(_.message) shouldBe Seq(
      s"the commit of batch 2 at version 1 of $T says the run $stranger, which the source does " +
        "not have"
    )
    rules(commit(saying, 1)(_.copy(run = None))) shouldBe Set(Rule.CommitOfNoRun)
    // In the quarantine of the source alike, which says a run and no state.
    val held = saying.quarantine.commits.filter(_.txns.nonEmpty)
    held should not be empty
    rules(
      quarantine(saying)(q => q.copy(commits = q.commits.map(_.copy(run = Some(stranger)))))
    ) shouldBe Set(Rule.CommitOfNoRun)
    // A commit that holds no transaction of the sequence is of whoever made it.
    rules(table(saying)(t => t.copy(commits = t.commits :+ Commit(3, Nil)))) shouldBe empty
  }

  test("a commit that says the state of another control plane") {
    val anothers = commit(saying, 2)(_.copy(state = says(None, of = another)))
    rules(anothers) shouldBe Set(Rule.StateOfAnotherControlPlane)
    IngestionLedger.check(anothers).map(_.message) shouldBe Seq(
      s"the commit of batch 3 at version 2 of $T says the control plane $another, and this one " +
        s"is $plane"
    )
  }

  test("a commit that says another state than the plan of its batch gives") {
    val moved = commit(saying, 0)(_.copy(state = says(Some(at))))
    rules(moved) shouldBe Set(Rule.StateNotOfItsBatch)
    IngestionLedger.check(moved).map(_.message) shouldBe Seq(
      s"the commit of batch 1 at version 0 of $T says the watermark ${at.noSpaces}, and the " +
        "plan of the batch gives none"
    )
    // A batch that is written and not committed says what its commit will record.
    val written = table(planned.copy(controlPlane = Some(plane))) { t =>
      t.copy(
        commits = t.commits.map(_.copy(state = says(None))) :+ Commit(3, Seq(6), says(None)),
        lastTxn = Some(6)
      )
    }
    rules(byARun(written)) shouldBe empty
    rules(byARun(commit(written, 3)(_.copy(state = says(Some(at)))))) shouldBe
      Set(Rule.StateNotOfItsBatch)
    // The state of the sequence after a reset is not that of its last commit, which says what
    // its batch left (ADR-0037 §9): what an operator sets is said to the table by its action.
    rules(byARun(table(reset.copy(controlPlane = Some(plane))) { t =>
      t.copy(commits = t.commits.map(_.copy(state = says(None))))
    })) shouldBe empty
  }

  test(
    "a commit of a chunk that does not say its backfill as it is, and one of no backfill that says one"
  ) {
    def chunkSays(version: Long, watermark: Instant)(of: CommitMetadata.State.Backfill) =
      commit(backfillSaying, version)(_.copy(state = says(reached(watermark), Some(of))))
    val whole = ofTheBackfill(complete = false).get

    rules(commit(backfillSaying, 5)(_.copy(state = says(reached(day(3)))))) shouldBe
      Set(Rule.StateNotOfItsBatch)
    rules(chunkSays(5, day(3))(whole.copy(to = day(5)))) shouldBe Set(Rule.StateNotOfItsBatch)
    rules(chunkSays(5, day(3))(whole.copy(from = day(2)))) shouldBe Set(Rule.StateNotOfItsBatch)
    rules(chunkSays(5, day(3))(whole.copy(chunk = 2.days))) shouldBe Set(Rule.StateNotOfItsBatch)
    // Whether the chunk ends the range is said, and is as its plan has it.
    rules(chunkSays(5, day(3))(whole.copy(complete = true))) shouldBe Set(Rule.StateNotOfItsBatch)
    rules(chunkSays(6, day(4))(whole)) shouldBe Set(Rule.StateNotOfItsBatch)
    IngestionLedger.check(chunkSays(6, day(4))(whole)).map(_.message) shouldBe Seq(
      s"the commit of batch 4 at version 6 of $T says the backfill (${day(1)},${day(4)},false), " +
        s"and the control plane has (${day(1)},${day(4)},true) for the batch"
    )
    // The regular sequence says nothing of a backfill.
    rules(commit(saying, 0)(_.copy(state = says(None, ofTheBackfill(complete = false))))) shouldBe
      Set(Rule.StateNotOfItsBatch)
  }

  // -----------------------------------------------------------------------------------------------
  // A sequence of Silver (P10.11)
  // -----------------------------------------------------------------------------------------------

  private val S = "file:/lake/silver/s"
  private val SQ = "file:/lake/_quarantine/silver/s"

  private def cursor(at: Long) = Json.obj("bronze_version" -> Json.fromLong(at))

  /** A batch of Silver, committed or not: what it reads says where its commit leaves the cursor. */
  private def ofSilver(
      seq: Long,
      status: BatchStatus,
      reads: Reads,
      by: Option[RunId] = None,
      outputs: Seq[Output] = Nil
  ) = Batch(seq, status, S, by, outputs, watermark = Some(cursor(reads.to)), reads = Some(reads))

  // The runs of the source into Silver. s1 made the table, of four rows. s2 merged a range of
  // two rows, one of them a row of batch 1, set a row apart, and died; s3 rolled it forward. s4
  // planned a reconciliation that was given up; s5 reconciled, and marked a row of batch 1. s6
  // merged a range of two rows, one of them a row of batch 2.
  private val s1, s2, s3, s4, s5, s6 = RunId.generate()

  private val silver = Facts(
    batches = Seq(
      ofSilver(
        1,
        BatchStatus.Committed,
        Reads(Reads.Rebuild, None, 3),
        Some(s1),
        Seq(Output(S, Some(0)))
      ),
      ofSilver(
        2,
        BatchStatus.Committed,
        Reads(Reads.Range, Some(3), 5),
        Some(s3),
        Seq(Output(SQ, Some(0)), Output(S, Some(1)))
      ),
      ofSilver(3, BatchStatus.Abandoned, Reads.reconcile(5)),
      ofSilver(4, BatchStatus.Committed, Reads.reconcile(5), Some(s5), Seq(Output(S, Some(2)))),
      ofSilver(
        5,
        BatchStatus.Committed,
        Reads(Reads.Range, Some(5), 6),
        Some(s6),
        Seq(Output(S, Some(3)))
      )
    ),
    runs = Seq(
      Run(s1, Some(1), RunStatus.Succeeded, Some(4)),
      Run(s2, Some(2), RunStatus.Abandoned),
      Run(s3, Some(2), RunStatus.Succeeded, Some(0)),
      Run(s4, Some(3), RunStatus.Failed, kind = RunKind.Reconcile),
      Run(s5, Some(4), RunStatus.Succeeded, Some(1), RunKind.Reconcile),
      Run(s6, Some(5), RunStatus.Succeeded, Some(2))
    ),
    state = Some(State(Some(cursor(6)), 5, s6)),
    taken = Set.empty,
    data = Seq(
      Table(
        S,
        Seq(Commit(0, Seq(1)), Commit(1, Seq(2)), Commit(2, Seq(4)), Commit(3, Seq(5))),
        keptFrom = Some(0),
        lastTxn = Some(5),
        // Of the four rows of batch 1, batch 2 wrote one again and batch 4 another; of the two
        // of batch 2, batch 5 wrote one again.
        rows = Seq(
          Rows(s1.toString, 1, 2),
          Rows(s2.toString, 2, 1),
          Rows(s5.toString, 4, 1),
          Rows(s6.toString, 5, 2)
        )
      )
    ),
    quarantine = Table(
      SQ,
      Seq(Commit(0, Seq(2))),
      keptFrom = Some(0),
      lastTxn = Some(2),
      rows = Seq(Rows(s2.toString, 2, 1))
    ),
    layer = Layer.Silver
  )

  // An operator gave up a range that s7 planned, and reset the state, by s8, which forgets the
  // cursor. s9 made the rows of the source again, five of them, from all that Bronze had.
  private val s7, s8, s9 = RunId.generate()

  private val rebuilt = silver.copy(
    batches = silver.batches ++ Seq(
      ofSilver(6, BatchStatus.Abandoned, Reads(Reads.Range, Some(6), 7)),
      ofSilver(
        7,
        BatchStatus.Committed,
        Reads(Reads.Rebuild, None, 8),
        Some(s9),
        Seq(Output(S, Some(4)))
      )
    ),
    runs = silver.runs ++ Seq(
      Run(s7, Some(6), RunStatus.Failed),
      Run(s8, None, RunStatus.Succeeded, kind = RunKind.Reset),
      Run(s9, Some(7), RunStatus.Succeeded, Some(5))
    ),
    state = Some(State(Some(cursor(8)), 7, s9)),
    data = silver.data.map { table =>
      table.copy(
        commits = table.commits :+ Commit(4, Seq(7)),
        lastTxn = Some(7),
        rows = Seq(Rows(s9.toString, 7, 5))
      )
    },
    resets = Seq(Reset(s8, State(Some(cursor(6)), 5, s6), State(None, 5, s8)))
  )

  private def rowsOf(facts: Facts)(change: Seq[Rows] => Seq[Rows]): Facts =
    table(facts)(t => t.copy(rows = change(t.rows)))

  private def reading(facts: Facts, seq: Long, reads: Reads): Facts =
    batch(facts, seq)(_.copy(reads = Some(reads)))

  test("a sequence of Silver as it should be breaks no rule, with rows that later batches wrote") {
    IngestionLedger.check(silver) shouldBe empty
  }

  test("a rebuild after a reset has no cursor, and a batch given up was planned before or after") {
    IngestionLedger.check(rebuilt) shouldBe empty
    // The batch given up, planned after the reset: a rebuild with no cursor.
    IngestionLedger.check(reading(rebuilt, 6, Reads(Reads.Rebuild, None, 7))) shouldBe empty
  }

  test("a batch of Silver that was not planned from where its sequence was") {
    // A gap, and a version read twice.
    rules(reading(silver, 5, Reads(Reads.Range, Some(4), 6))) shouldBe Set(Rule.NotFromTheCursor)
    rules(reading(silver, 2, Reads(Reads.Range, Some(4), 5))) shouldBe Set(Rule.NotFromTheCursor)
    // A reconciliation at another cursor than that of its sequence, given up or not.
    rules(reading(silver, 3, Reads.reconcile(3))) shouldBe Set(Rule.NotFromTheCursor)
    // The first batch of a source, from a cursor that nothing left.
    rules(reading(silver, 1, Reads(Reads.Rebuild, Some(1), 3))) shouldBe Set(Rule.NotFromTheCursor)
    // After a reset: a batch that is committed, from the cursor that the reset forgot; and one
    // that was given up, from neither that cursor nor none.
    rules(reading(rebuilt, 7, Reads(Reads.Rebuild, Some(6), 8))) shouldBe
      Set(Rule.NotFromTheCursor)
    rules(reading(rebuilt, 6, Reads(Reads.Range, Some(5), 7))) shouldBe Set(Rule.NotFromTheCursor)
  }

  test("a rebuild with no cursor that no reset came before") {
    // It is planned from no cursor where the sequence had one, and leaves rows of before it.
    rules(reading(silver, 5, Reads(Reads.Rebuild, None, 6))) shouldBe
      Set(Rule.NotFromTheCursor, Rule.RowsBeforeARebuild)
  }

  test("rows of the source under a batch before the last rebuild of their table") {
    rules(rowsOf(rebuilt)(_ :+ Rows(s1.toString, 1, 1))) shouldBe Set(Rule.RowsBeforeARebuild)
    // Under the rebuild itself, and under a batch after it, they are as they should be: a
    // rebuild that is written and not committed took their place too.
    val planned = batch(rebuilt, 7)(_.copy(status = BatchStatus.Planned, committedBy = None))
      .copy(state = Some(State(None, 5, s8)))
    rules(planned) shouldBe empty
    rules(rowsOf(planned)(_ :+ Rows(s6.toString, 5, 1))) shouldBe Set(Rule.RowsBeforeARebuild)

    // Under the batch right before the rebuild: a reset after the range of s6, and the rebuild
    // of s9 next to it, which took the place of the two rows of that range.
    val next = silver.copy(
      batches = silver.batches :+ ofSilver(
        6,
        BatchStatus.Committed,
        Reads(Reads.Rebuild, None, 7),
        Some(s9),
        Seq(Output(S, Some(4)))
      ),
      runs = silver.runs ++ Seq(
        Run(s8, None, RunStatus.Succeeded, kind = RunKind.Reset),
        Run(s9, Some(6), RunStatus.Succeeded, Some(5))
      ),
      state = Some(State(Some(cursor(7)), 6, s9)),
      data = silver.data.map { table =>
        table.copy(
          commits = table.commits :+ Commit(4, Seq(6)),
          lastTxn = Some(6),
          rows = Seq(Rows(s9.toString, 6, 5))
        )
      },
      resets = Seq(Reset(s8, State(Some(cursor(6)), 5, s6), State(None, 5, s8)))
    )
    rules(next) shouldBe empty
    rules(rowsOf(next)(_ :+ Rows(s6.toString, 5, 1))) shouldBe Set(Rule.RowsBeforeARebuild)
  }

  test("a batch of Silver with more rows than its run wrote, or fewer with no batch after it") {
    def of(run: RunId, count: Long)(rows: Seq[Rows]) =
      rows.filterNot(_.run == run.toString) ++
        Option.when(count > 0)(
          Rows(run.toString, silver.runs.find(_.id == run).get.batch.get, count)
        )

    // More than it wrote, of a batch that later ones wrote rows of again.
    rules(rowsOf(silver)(of(s1, 5))) shouldBe Set(Rule.RowsNotAsCounted)
    // Fewer, and none, of the last batch, which no batch wrote a row of again.
    rules(rowsOf(silver)(of(s6, 1))) shouldBe Set(Rule.RowsNotAsCounted)
    rules(rowsOf(silver)(of(s6, 0))) shouldBe Set(Rule.RowsNotAsCounted)
    rules(rowsOf(silver)(of(s6, 3))) shouldBe Set(Rule.RowsNotAsCounted)
    // Fewer, and none, of a batch that one after it is in the table of: it took them.
    rules(rowsOf(silver)(of(s1, 1))) shouldBe empty
    rules(rowsOf(silver)(of(s5, 0))) shouldBe empty
    // A batch that another run wrote is not asked of the run that committed it.
    rules(rowsOf(silver)(of(s2, 7))) shouldBe empty
  }

  test("a key of the source in more than one row of its table of Silver") {
    rules(table(silver)(_.copy(keysTwice = 1))) shouldBe Set(Rule.KeyTwice)
    rules(table(silver)(_.copy(keysTwice = 2))) shouldBe Set(Rule.KeyTwice)
  }

  test("the state of a sequence of Silver is the cursor that the plan of its last batch leaves") {
    rules(silver.copy(state = Some(State(Some(cursor(5)), 5, s6)))) shouldBe
      Set(Rule.StateNotOfLastBatch)
    // A reconciliation leaves the cursor where it was, and is the last batch of the state.
    val reconciled = silver.copy(
      batches = silver.batches.init,
      runs = silver.runs.init,
      state = Some(State(Some(cursor(5)), 4, s5)),
      data = silver.data.map { table =>
        table.copy(
          commits = table.commits.init,
          lastTxn = Some(4),
          rows = Seq(Rows(s1.toString, 1, 2), Rows(s2.toString, 2, 2), Rows(s5.toString, 4, 1))
        )
      }
    )
    IngestionLedger.check(reconciled) shouldBe empty
    rules(reconciled.copy(state = Some(State(Some(cursor(5)), 2, s3)))) shouldBe
      Set(Rule.StateNotOfLastBatch)
  }

  test("a sequence of Bronze is held to no rule of Silver, and keeps the rows of every batch") {
    rules(table(clean)(_.copy(keysTwice = 1))) shouldBe empty
    // A row of a batch that is not there, with batches after it: in Bronze nothing wrote it
    // again, and in Silver a later batch may have.
    val fewer = rowsOf(clean)(_.map(rows => if (rows.batch == 1) rows.copy(count = 1) else rows))
    rules(fewer) shouldBe Set(Rule.RowsNotAsCounted)
    rules(fewer.copy(layer = Layer.Silver)) shouldBe empty
  }

  test("each violation of a sequence of Silver says what it found") {
    IngestionLedger
      .check(reading(silver, 5, Reads(Reads.Range, Some(4), 6)))
      .map(_.message) shouldBe
      Seq(
        "batch 5, a range, was planned from the version 4 of Bronze, and its sequence was at " +
          "the version 5 of Bronze"
      )
    IngestionLedger
      .check(reading(rebuilt, 7, Reads(Reads.Rebuild, Some(6), 8)))
      .map(_.message) shouldBe Seq(
      "batch 7, a rebuild, was planned from the version 6 of Bronze, and its sequence was at " +
        "the version 6 of Bronze, which a reset after batch 5 forgot"
    )
    IngestionLedger
      .check(reading(silver, 1, Reads(Reads.Rebuild, Some(1), 3)))
      .map(_.message) shouldBe
      Seq(
        "batch 1, a rebuild, was planned from the version 1 of Bronze, and its sequence was at " +
          "no cursor"
      )
    IngestionLedger
      .check(rowsOf(rebuilt)(_ :+ Rows(s1.toString, 1, 1)))
      .map(_.message) shouldBe Seq(
      s"1 rows of $S under the run $s1 and batch 1: batch 7 is a rebuild, which took the place " +
        "of every row"
    )
    IngestionLedger
      .check(rowsOf(silver)(_.map(r => if (r.batch == 1) r.copy(count = 5) else r)))
      .map(_.message) shouldBe Seq(
      s"the run $s1 wrote and committed batch 1, and says 4 rows written; $S has 5 under it, " +
        "more than it wrote"
    )
    IngestionLedger
      .check(rowsOf(silver)(_.filterNot(_.batch == 5)))
      .map(_.message) shouldBe Seq(
      s"the run $s6 wrote and committed batch 5, and says 2 rows written; $S has 0 under it, " +
        "and no batch after it is in the table"
    )
    IngestionLedger.check(table(silver)(_.copy(keysTwice = 2))).map(_.message) shouldBe Seq(
      s"$S has 2 keys of the source in more than one row"
    )
  }

  // -----------------------------------------------------------------------------------------------
  // The staging of a sequence of Silver
  // -----------------------------------------------------------------------------------------------

  private val SS = "file:/lake/_staging/silver/s"

  // The batches of the sequence that make rows of Bronze stage them, each in a commit of the
  // staging that carries its number, which a commit that takes them away follows once the batch
  // is in its table; the reconciliations make none, and stage nothing.
  private val staged = silver.copy(
    batches = silver.batches.map { batch =>
      if (batch.reads.exists(_.kind == Reads.Reconcile)) batch else batch.copy(staged = Some(true))
    },
    staging = Some(
      Staging(
        SS,
        2.minutes,
        Seq(
          Commit(0, Seq(1)),
          Commit(1, Nil),
          Commit(2, Seq(2)),
          Commit(3, Nil),
          Commit(4, Seq(5)),
          Commit(5, Nil)
        ),
        keptFrom = Some(0)
      )
    )
  )

  private def ofTheStaging(facts: Facts)(change: Staging => Staging): Facts =
    facts.copy(staging = facts.staging.map(change))

  /** Batch 5 of the sequence, left planned: its rows are staged, and not in its table. */
  private val leftStaged = ofTheStaging(
    batch(staged, 5)(_.copy(status = BatchStatus.Planned, committedBy = None, outputs = Nil))
      .copy(
        state = Some(State(Some(cursor(5)), 4, s5)),
        data = staged.data.map { table =>
          table.copy(
            commits = table.commits.init,
            lastTxn = Some(4),
            rows = Seq(Rows(s1.toString, 1, 2), Rows(s2.toString, 2, 2), Rows(s5.toString, 4, 1))
          )
        }
      )
  )(staging => staging.copy(commits = staging.commits.init, rows = 2))

  private val sweptAt = Instant.parse("2026-12-06T10:00:00Z")

  test("a staging as it should be breaks no rule, nor one that holds the batch that is planned") {
    IngestionLedger.check(staged) shouldBe empty
    IngestionLedger.check(leftStaged) shouldBe empty
  }

  test("a staging that holds rows while no batch is planned") {
    rules(ofTheStaging(staged)(_.copy(rows = 2))) shouldBe Set(Rule.HeldWithNothingPlanned)
  }

  test("a batch that keeps its rows on the disks of its run, and has a commit in the staging") {
    rules(batch(staged, 5)(_.copy(staged = Some(false)))) shouldBe Set(Rule.StagedOfALocalBatch)
    // One that has none breaks no rule.
    val local = ofTheStaging(batch(staged, 5)(_.copy(staged = Some(false))))(staging =>
      staging.copy(commits = staging.commits.map(c => c.copy(txns = c.txns.filterNot(_ == 5))))
    )
    rules(local) shouldBe empty
  }

  test("a batch that stages its rows, is in its table, and has no commit in the staging") {
    val unstaged = ofTheStaging(staged)(staging =>
      staging.copy(commits = staging.commits.map(c => c.copy(txns = c.txns.filterNot(_ == 2))))
    )
    rules(unstaged) shouldBe Set(Rule.WrittenNotStaged)
    // Where the log of the staging no longer keeps every commit that it had, it is not asked.
    rules(ofTheStaging(unstaged)(_.copy(keptFrom = Some(3)))) shouldBe empty
    // Nor of a batch that is not in its table, as one that is planned and not written.
    val notWritten = ofTheStaging(leftStaged)(staging =>
      staging.copy(commits = staging.commits.map(c => c.copy(txns = c.txns.filterNot(_ == 5))))
    )
    rules(notWritten) shouldBe empty
  }

  test("files of a staging written a lease before the operator's action that swept it") {
    val minutesBefore = (minutes: Long) => sweptAt.minusSeconds(minutes * 60)
    def after(files: Instant*): Facts =
      ofTheStaging(staged)(_.copy(files = files, sweptAt = Some(sweptAt)))
    rules(after(minutesBefore(3), minutesBefore(1))) shouldBe Set(Rule.LeftAfterASweep)
    // Those written within a lease of it, which a sweep of a staging with no table keeps.
    rules(after(minutesBefore(1), sweptAt.plusSeconds(5))) shouldBe empty
    // And any, where the run that acted last swept nothing.
    rules(ofTheStaging(staged)(_.copy(files = Seq(minutesBefore(60))))) shouldBe empty
  }

  test("each violation of the staging of a sequence says what it found") {
    IngestionLedger.check(ofTheStaging(staged)(_.copy(rows = 2))).map(_.message) shouldBe Seq(
      s"$SS has 2 rows in its last version, and no batch is planned"
    )
    IngestionLedger.check(batch(staged, 5)(_.copy(staged = Some(false)))).map(_.message) shouldBe
      Seq(s"batch 5 keeps its rows on the disks of its run, and $SS has a commit of it")
    IngestionLedger
      .check(
        ofTheStaging(staged)(staging =>
          staging.copy(commits = staging.commits.map(c => c.copy(txns = c.txns.filterNot(_ == 2))))
        )
      )
      .map(_.message) shouldBe Seq(
      s"batch 2 stages its rows and is in its table, and $SS has no commit of it"
    )
    IngestionLedger
      .check(
        ofTheStaging(staged)(
          _.copy(files = Seq(sweptAt.minusSeconds(600)), sweptAt = Some(sweptAt))
        )
      )
      .map(_.message) shouldBe Seq(
      s"$SS has 1 files written before 2026-12-06T09:58:00Z, a lease before the operator's " +
        "action that acted last on the sequence started, at 2026-12-06T10:00:00Z, and swept it"
    )
  }

  // -----------------------------------------------------------------------------------------------
  // Recoveries, and the state that a table has saved (ADR-0037 §6, §9)
  // -----------------------------------------------------------------------------------------------

  private val mine = UUID.randomUUID()
  private val mark = Json.fromString("2026-11-01T00:00:00Z")
  private val rec, old, next = RunId.generate()

  /**
   * A control plane made anew over a table that had three batches of one before it: the
   * recovery `rec` took the state of the third from its commit, recorded the three files that
   * its rows name, and the next batch, the fourth, was committed by next.
   */
  private val recovered = Facts(
    batches = Seq(
      Batch(4, BatchStatus.Committed, T, Some(next), Seq(Output(T, Some(3))), Some(mark))
    ),
    runs = Seq(
      Run(rec, None, RunStatus.Succeeded, kind = RunKind.Recover),
      Run(next, Some(4), RunStatus.Succeeded, Some(1))
    ),
    state = Some(State(Some(mark), 4, next)),
    taken = Set.empty,
    data = Seq(
      Table(
        T,
        Seq(
          Commit(0, Seq(1), Some(CommitMetadata.State(UUID.randomUUID(), None)), Some(old)),
          Commit(1, Seq(2), Some(CommitMetadata.State(UUID.randomUUID(), None)), Some(old)),
          Commit(2, Seq(3), Some(CommitMetadata.State(UUID.randomUUID(), Some(mark))), Some(old)),
          Commit(3, Seq(4), Some(CommitMetadata.State(mine, Some(mark))), Some(next))
        ),
        keptFrom = Some(0),
        lastTxn = Some(4),
        rows = Seq(Rows(old.toString, 1, 2), Rows(old.toString, 3, 1), Rows(next.toString, 4, 1)),
        saved = Some(Saved(Some(3), CommitMetadata.State(mine, Some(mark)), rec, "recover-state"))
      )
    ),
    quarantine = Table(Q, Seq(Commit(0, Seq(2), run = Some(old))), Some(0), Some(2)),
    controlPlane = Some(mine),
    recoveries = Seq(Recovery(rec, Some("commit"), Some(3), Some(mark), floor = 3, files = 2)),
    recovered = Set(file("a") -> rec, file("b") -> rec)
  )

  /** The same, before any batch was committed after the recovery. */
  private val justRecovered = recovered.copy(
    batches = Nil,
    runs = recovered.runs.filter(_.id == rec),
    state = Some(State(Some(mark), 3, rec)),
    data = recovered.data.map(table =>
      table.copy(
        commits = table.commits.take(3),
        lastTxn = Some(3),
        rows = table.rows.filter(_.batch < 4)
      )
    )
  )

  private def recovery(facts: Facts)(change: Recovery => Recovery): Facts =
    facts.copy(recoveries = facts.recoveries.map(change))

  private def saved(facts: Facts)(change: Saved => Saved): Facts =
    table(facts)(table => table.copy(saved = table.saved.map(change)))

  test("a sequence that was recovered, and went on, is as it should be") {
    IngestionLedger.check(recovered) shouldBe empty
    IngestionLedger.check(justRecovered) shouldBe empty
  }

  test("what a table has of before a recovery is held to nothing, and what came after is") {
    // Without the recovery, the three batches are of no one.
    rules(justRecovered.copy(recoveries = Nil, recovered = Set.empty)) shouldBe Set(
      Rule.StateNotOfLastBatch,
      Rule.TxnOfNoBatch,
      Rule.RowsOfNoRun,
      Rule.CommitOfNoRun,
      Rule.StateOfAnotherControlPlane,
      Rule.SavedNotAsSaid,
      Rule.RecoveryOfNoRun
    )
    // A number under the floor that the control plane committed again: its commit in the
    // table is another's, and Delta wrote nothing under it.
    rules(
      recovered.copy(batches =
        recovered.batches :+ Batch(2, BatchStatus.Committed, T, Some(next), Seq(Output(T, Some(1))))
      )
    ) should contain allOf (Rule.CommitOfNoRun, Rule.StateOfAnotherControlPlane)
    // A commit after the floor by a run that the control plane does not have.
    rules(
      table(recovered)(table =>
        table.copy(commits =
          table.commits.updated(3, table.commits(3).copy(run = Some(RunId.generate())))
        )
      )
    ) shouldBe Set(Rule.CommitOfNoRun)
  }

  test("a recovery by a run that does not recover, did not succeed, or wrote two") {
    rules(run(justRecovered, rec)(_.copy(kind = RunKind.Reset))) should contain(
      Rule.RecoveryOfNoRun
    )
    rules(run(justRecovered, rec)(_.copy(status = RunStatus.Failed))) should contain(
      Rule.RecoveryOfNoRun
    )
    rules(
      justRecovered.copy(recoveries = justRecovered.recoveries ++ justRecovered.recoveries)
    ) should contain(Rule.RecoveryOfNoRun)
    // A run that recovered and succeeded, and wrote nothing down.
    val silent = RunId.generate()
    rules(
      justRecovered.copy(runs =
        justRecovered.runs :+ Run(silent, None, RunStatus.Succeeded, kind = RunKind.Recover)
      )
    ) shouldBe Set(Rule.RecoveryOfNoRun)
  }

  test("a floor below what the table had") {
    rules(recovery(justRecovered)(_.copy(floor = 2))) should contain(Rule.FloorBelowItsTable)
    // The floor of a sequence is the greatest of its recoveries: a later one may find less.
    val again = RunId.generate()
    IngestionLedger.check(
      justRecovered.copy(
        runs = justRecovered.runs :+ Run(again, None, RunStatus.Succeeded, kind = RunKind.Recover),
        recoveries = justRecovered.recoveries :+ Recovery(again, None, Some(1), None, floor = 1)
      )
    ) shouldBe empty
  }

  test("rows of a run of before, under a number that a recovery of another sequence took over") {
    val stranger = RunId.generate().toString
    val beside = table(recovered)(table => table.copy(rows = table.rows :+ Rows(stranger, 6, 2)))
    rules(beside) shouldBe Set(Rule.RowsOfNoRun)
    IngestionLedger.check(beside.copy(othersFloor = 6)) shouldBe empty
  }

  test("a chunk of a backfill that does not start where a recovery left its range") {
    val day = Instant.parse("2026-11-01T00:00:00Z")
    val chunks = Facts(
      batches = Seq(
        Batch(
          3,
          BatchStatus.Committed,
          T,
          Some(next),
          window = Some(Window(Some(day.plusSeconds(20)), day.plusSeconds(30)))
        )
      ),
      runs = Seq(
        Run(rec, None, RunStatus.Succeeded, kind = RunKind.Recover),
        Run(next, Some(3), RunStatus.Succeeded)
      ),
      state = Some(State(None, 3, next)),
      taken = Set.empty,
      data = Seq(Table(T)),
      quarantine = Table(Q),
      backfill = Some(Backfill(day, day.plusSeconds(30), complete = true)),
      recoveries = Seq(
        Recovery(rec, Some("commit"), Some(2), None, floor = 2, reached = Some(day.plusSeconds(20)))
      )
    )
    IngestionLedger.check(chunks) shouldBe empty
    rules(recovery(chunks)(_.copy(reached = Some(day.plusSeconds(10))))) shouldBe
      Set(Rule.ChunksNotTiled)
    // With no chunk after it, the recovery says how far the backfill read.
    val whole = recovery(chunks.copy(batches = Nil, state = None, runs = chunks.runs.take(1)))(
      _.copy(reached = Some(day.plusSeconds(30)))
    )
    IngestionLedger.check(whole) shouldBe empty
    rules(recovery(whole)(_.copy(reached = Some(day.plusSeconds(20))))) shouldBe
      Set(Rule.CompleteNotAsRead)
  }

  test("a state that is not the one that the recovery took") {
    val other = Json.fromString("2026-12-01T00:00:00Z")
    rules(justRecovered.copy(state = Some(State(Some(other), 3, rec)))) shouldBe
      Set(Rule.StateNotOfLastBatch)
    rules(justRecovered.copy(state = Some(State(Some(mark), 2, rec)))) shouldBe
      Set(Rule.StateNotOfLastBatch)
    // A recovery of the numbers alone gives the control plane no state.
    rules(recovery(justRecovered)(_.copy(takenFrom = None))) should contain(
      Rule.StateNotOfLastBatch
    )
  }

  test("the files of a recovery: not as many as it says, of no recovery, or in a plan") {
    rules(recovery(recovered)(_.copy(files = 3))) shouldBe Set(Rule.RecoveredNotAsSaid)
    rules(recovered.copy(recovered = recovered.recovered + (file("z") -> next))) shouldBe
      Set(Rule.RecoveredNotAsSaid)
    // The file of a batch that stays planned, recorded as taken: the batch is never committed.
    rules(
      recovered.copy(batches =
        recovered.batches :+ Batch(5, BatchStatus.Planned, T, files = Set(file("b")))
      )
    ) shouldBe Set(Rule.RecoveredNotAsSaid)
  }

  test("a batch that a recovery gave up or answered for, which the control plane has otherwise") {
    // Given up, with its number in the table under another's commit: as it should be.
    val givenUp = justRecovered.copy(
      batches = Seq(Batch(3, BatchStatus.Abandoned, T)),
      recoveries = justRecovered.recoveries.map(_.copy(abandoned = Some(3)))
    )
    IngestionLedger.check(givenUp) shouldBe empty
    rules(recovery(givenUp)(_.copy(abandoned = None))) shouldBe Set(Rule.AbandonedInTable)
    rules(batch(givenUp, 3)(_.copy(status = BatchStatus.Planned))) should contain(
      Rule.RecoveredNotAsSaid
    )
    // Answered for: the batch stays planned, and is the last that the table had.
    rules(recovery(justRecovered)(_.copy(takenFrom = Some("plan"), answered = Some(3)))) should
      contain(Rule.RecoveredNotAsSaid)
    rules(
      recovery(justRecovered.copy(batches = Seq(Batch(2, BatchStatus.Planned, T))))(
        _.copy(takenFrom = Some("plan"), answered = Some(2))
      )
    ) should contain(Rule.RecoveredNotAsSaid)
  }

  test("a saved state that is not what a recovery, a reset or a commit said") {
    val other = Json.fromString("2026-12-01T00:00:00Z")
    // Of a recovery: another watermark, another batch, another control plane, or no recovery.
    rules(saved(justRecovered)(_.copy(state = CommitMetadata.State(mine, Some(other))))) shouldBe
      Set(Rule.SavedNotAsSaid)
    rules(saved(justRecovered)(_.copy(batch = Some(2)))) shouldBe Set(Rule.SavedNotAsSaid)
    rules(
      saved(justRecovered)(_.copy(state = CommitMetadata.State(UUID.randomUUID(), Some(mark))))
    ) shouldBe Set(Rule.SavedNotAsSaid)
    rules(saved(justRecovered)(_.copy(run = RunId.generate()))) shouldBe Set(Rule.SavedNotAsSaid)
    // Of a recovery that told the table and died: the action asked again finishes it.
    val dead = RunId.generate()
    IngestionLedger.check(
      saved(
        justRecovered.copy(runs =
          justRecovered.runs :+ Run(dead, None, RunStatus.Abandoned, kind = RunKind.Recover)
        )
      )(_.copy(run = dead, state = CommitMetadata.State(mine, Some(other))))
    ) shouldBe empty
    // Of a commit that the log keeps: what that commit says, and its run.
    val ofItsCommit =
      saved(recovered)(_ => Saved(Some(4), CommitMetadata.State(mine, Some(mark)), next, "commit"))
    IngestionLedger.check(ofItsCommit) shouldBe empty
    rules(saved(ofItsCommit)(_.copy(state = CommitMetadata.State(mine, Some(other))))) shouldBe
      Set(Rule.SavedNotAsSaid)
    rules(saved(ofItsCommit)(_.copy(run = rec))) shouldBe Set(Rule.SavedNotAsSaid)
    // Of a commit that the log let go: what the plan of the batch says.
    val outOfTheLog =
      table(ofItsCommit)(table => table.copy(commits = Nil, keptFrom = Some(4), rows = Nil))
    IngestionLedger.check(outOfTheLog) shouldBe empty
    rules(saved(outOfTheLog)(_.copy(state = CommitMetadata.State(mine, Some(other))))) shouldBe
      Set(Rule.SavedNotAsSaid)
    // Of a reset: what the reset left, by its run.
    val rst = RunId.generate()
    val wasReset = saved(
      recovered.copy(
        runs = recovered.runs :+ Run(rst, None, RunStatus.Succeeded, kind = RunKind.Reset),
        state = Some(State(Some(other), 4, rst)),
        resets = Seq(Reset(rst, State(Some(mark), 4, next), State(Some(other), 4, rst)))
      )
    )(_ => Saved(Some(4), CommitMetadata.State(mine, Some(other)), rst, "reset-state"))
    IngestionLedger.check(wasReset) shouldBe empty
    rules(saved(wasReset)(_.copy(state = CommitMetadata.State(mine, Some(mark))))) shouldBe
      Set(Rule.SavedNotAsSaid)
    rules(wasReset.copy(resets = Nil, state = recovered.state)) shouldBe Set(Rule.SavedNotAsSaid)
  }

  test(
    "a change of a state by a recovery is held as one: it may take a later batch, not an earlier"
  ) {
    val again = RunId.generate()
    val changed = justRecovered.copy(
      runs = justRecovered.runs :+ Run(again, None, RunStatus.Succeeded, kind = RunKind.Recover),
      state = Some(State(Some(mark), 5, again)),
      resets = Seq(Reset(again, State(Some(mark), 3, rec), State(Some(mark), 5, again))),
      recoveries = justRecovered.recoveries :+
        Recovery(again, Some("commit"), Some(5), Some(mark), floor = 5),
      data = justRecovered.data.map(table =>
        table.copy(
          commits = table.commits ++ Seq(
            Commit(3, Seq(4), Some(CommitMetadata.State(UUID.randomUUID(), None)), Some(old)),
            Commit(4, Seq(5), Some(CommitMetadata.State(UUID.randomUUID(), Some(mark))), Some(old))
          ),
          lastTxn = Some(5),
          saved = Some(
            Saved(Some(5), CommitMetadata.State(mine, Some(mark)), again, "recover-state")
          )
        )
      )
    )
    IngestionLedger.check(changed) shouldBe empty
    rules(
      changed.copy(
        state = Some(State(Some(mark), 2, again)),
        resets = Seq(Reset(again, State(Some(mark), 3, rec), State(Some(mark), 2, again)))
      )
    ) should contain(Rule.ResetNotChained)
  }
}
