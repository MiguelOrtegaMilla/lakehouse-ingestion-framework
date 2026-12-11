package lakehouse.ingestion.it.demo

import java.time.Instant

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{FailureClass, Layer, RunId, RunKind, RunStatus}
import lakehouse.ingestion.it.demo.MultiInstanceVerifier._
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The rules of the verifier of the demo of several processes, each on facts made by hand: a demo
 * as it should end, and the same demo with one thing wrong, which the verifier names and nothing
 * else.
 */
final class MultiInstanceVerifierSpec extends AnyFunSuite with Matchers with EitherValues {

  private val Shop = SourceId.parse("demo.shop").value
  private val Web = SourceId.parse("demo.web").value

  private val B = "bronze/demo/orders"
  private val S = "silver/demo/orders"
  private val Q = "_quarantine/bronze/demo.shop"

  private val Base = Instant.parse("2026-12-11T10:00:00Z")
  private def at(seconds: Int): Instant = Base.plusSeconds(seconds.toLong)

  // The runs of the demo. shop and web write one table of Bronze and one of Silver, each in
  // processes of its own, and a third process compacts each table. In Bronze, a1 and b1 ran at
  // once, and c1 compacted beside them; a2, after a1 in the same process, found nothing new. In
  // Silver, a3 and b2 ran at once; c2 compacted under their leases, and b3 was skipped for it;
  // c3 compacted and was killed before it ended, and c4, which found nothing to put together,
  // found its commit; d1 failed as a failure that passes.
  private val a1, a2, b1, c1, a3, b2, c2, b3, c3, c4, d1 = RunId.generate()

  /** The process of each run, by its pid, and when the process was started and seen to end. */
  private def instance(pid: Long, launched: Instant): String =
    s"demo-host:$pid:${launched.toEpochMilli + 300}"

  private def run(
      id: RunId,
      source: SourceId,
      layer: Layer,
      pid: Long,
      from: Int,
      to: Int,
      status: RunStatus = RunStatus.Succeeded,
      kind: RunKind = RunKind.Regular,
      failure: Option[FailureClass] = None,
      compaction: Option[Compaction] = None,
      skippedFor: Option[RunId] = None
  ): Run =
    Run(
      id,
      source,
      layer,
      kind,
      status,
      instance(pid, at(from - 1)),
      at(from),
      Some(at(to)),
      failure,
      compaction,
      skippedFor
    )

  private def compaction(
      id: RunId,
      source: SourceId,
      layer: Layer,
      table: String,
      pid: Long,
      from: Int,
      to: Int,
      said: Option[Long],
      underLeases: Boolean,
      status: RunStatus = RunStatus.Succeeded
  ): Run =
    run(
      id,
      source,
      layer,
      pid,
      from,
      to,
      status,
      RunKind.Compact,
      compaction = Some(
        Compaction(
          table,
          said,
          Some(underLeases),
          said.fold[Viewed](Viewed.No)(Viewed.Yes(_))
        )
      )
    )

  private val runs = Seq(
    run(a1, Shop, Layer.Bronze, 101, 0, 10),
    run(a2, Shop, Layer.Bronze, 101, 11, 12),
    run(b1, Web, Layer.Bronze, 102, 2, 12),
    compaction(c1, Shop, Layer.Bronze, B, 103, 5, 14, Some(3), underLeases = false),
    run(a3, Shop, Layer.Silver, 104, 20, 30),
    run(b2, Web, Layer.Silver, 105, 22, 32),
    compaction(c2, Web, Layer.Silver, S, 106, 25, 40, Some(2), underLeases = true),
    run(b3, Web, Layer.Silver, 107, 35, 35, RunStatus.SkippedLocked, skippedFor = Some(c2)),
    compaction(c3, Shop, Layer.Silver, S, 108, 41, 60, Some(3), false, RunStatus.Abandoned),
    compaction(c4, Shop, Layer.Silver, S, 109, 61, 62, None, underLeases = false),
    run(
      d1,
      Shop,
      Layer.Silver,
      110,
      45,
      50,
      RunStatus.Failed,
      failure = Some(FailureClass.Transient)
    )
  )

  /** A table whose commits each have their complete entry, under the run that they say. */
  private def table(name: String, writers: Set[Writer], commits: Commit*): Table =
    Table(
      name,
      commits.map(_.version),
      commits,
      registeredAt = Some(-1),
      entries = commits.map(commit => Entry(commit.version, complete = true, commit.run)),
      writers
    )

  private def write(version: Long, run: RunId, operation: String = "WRITE"): Commit =
    Commit(version, Some(run), Some(operation), changesData = true)

  private def optimize(version: Long, run: RunId): Commit =
    Commit(version, Some(run), Some("OPTIMIZE"), changesData = false)

  private val tables = Seq(
    table(
      B,
      Set(Writer(Shop, Layer.Bronze), Writer(Web, Layer.Bronze)),
      write(0, a1),
      // The commit that turns change data on, for the batch of b1: no row changes.
      Commit(1, Some(b1), Some("SET TBLPROPERTIES"), changesData = false),
      write(2, b1),
      optimize(3, c1)
    ),
    table(Q, Set(Writer(Shop, Layer.Bronze)), write(0, a1)),
    table(
      S,
      Set(Writer(Shop, Layer.Silver), Writer(Web, Layer.Silver)),
      write(0, a3, "CREATE OR REPLACE TABLE AS SELECT"),
      write(1, b2, "MERGE"),
      optimize(2, c2),
      optimize(3, c3)
    )
  )

  private val Rows = Map("""{"id":1,"amount":10}""" -> 1L, """{"id":2,"amount":20}""" -> 2L)

  private val kept = Seq(Kept(B, 3, Rows, Rows), Kept(S, 2, Rows, Rows), Kept(S, 3, Rows, Rows))

  private def invocation(
      role: String,
      pid: Long,
      from: Int,
      to: Int,
      ending: Ending,
      lines: String*
  ): Invocation =
    Invocation(role, Seq("run"), pid, at(from - 1), at(to + 1), ending, lines)

  private def ok = Ending.Exited(Main.Exit.Ok)

  private val invocations = Seq(
    invocation(
      "demo.shop into bronze",
      101,
      0,
      12,
      ok,
      s"The run $a1 of demo.shop committed the batch demo.shop/bronze#1: 4 rows read, 3 " +
        s"written, 1 rejected, into $B at version 0.",
      // A line of the log, which names the run as well, and is no line of the command.
      s"""{"level":"INFO","run_id":"$a1","message":"the run $a1 of demo.shop committed"}""",
      s"The run $a2 of demo.shop found nothing new, and ended well with no batch.",
      "The invocation of demo.shop made 2 runs and committed 1 batch."
    ),
    invocation(
      "demo.web into bronze",
      102,
      2,
      12,
      ok,
      s"The run $b1 of demo.web committed the batch demo.web/bronze#1: 2 rows read, 2 " +
        s"written, 0 rejected, into $B at version 2. Change data was turned on for the table."
    ),
    invocation(
      "compactions of bronze",
      103,
      5,
      14,
      ok,
      s"The run $c1 compacted the table $B, at file:/lake/$B: 2 files (2048 bytes) written " +
        "again as 1 file (1500 bytes), at version 3."
    ),
    invocation(
      "demo.shop into silver",
      104,
      20,
      30,
      ok,
      s"The run $a3 of demo.shop committed the batch demo.shop/silver#1: 3 rows read, 3 " +
        s"written, 0 rejected, into $S at version 0."
    ),
    invocation(
      "demo.web into silver",
      105,
      22,
      32,
      ok,
      s"The run $b2 of demo.web committed the batch demo.web/silver#1: 2 rows read, 2 " +
        s"written, 0 rejected, into $S at version 1."
    ),
    invocation(
      "compactions of silver",
      106,
      25,
      40,
      ok,
      s"The run $c2 compacted the table $S, at file:/lake/$S: 2 files (2048 bytes) written " +
        "again as 1 file (1500 bytes), at version 2."
    ),
    invocation(
      "demo.web into silver",
      107,
      35,
      35,
      Ending.Exited(Main.Exit.SkippedLocked),
      s"The run $b3 of demo.web was skipped: a compaction, the run $c2, waits for the lease " +
        "of the source, until 2026-12-11T10:01:00Z at the latest. Nothing was read or written."
    ),
    // Killed with -9 before it said its run.
    invocation(
      "compactions of silver",
      108,
      41,
      50,
      Ending.Killed,
      s"""{"level":"INFO","run_id":"$c3","message":"the run $c3 compacts $S"}"""
    ),
    invocation(
      "compactions of silver",
      109,
      61,
      62,
      ok,
      s"The run $c4 found nothing to put together in the table $S, at file:/lake/$S: nothing " +
        "was committed."
    ),
    invocation(
      "demo.shop into silver",
      110,
      45,
      50,
      Ending.Exited(Main.Exit.Transient),
      s"error: The run $d1 of demo.shop failed (transient): a commit of another writer took " +
        "a file that the merge read, and the retries are spent."
    )
  )

  private val clean = Facts(tables, runs, kept, invocations)

  private def rules(facts: Facts): Set[Rule] = MultiInstanceVerifier.check(facts).map(_.rule).toSet

  private def ofTable(facts: Facts, name: String)(change: Table => Table): Facts =
    facts.copy(tables = facts.tables.map(t => if (t.name == name) change(t) else t))

  private def ofRun(facts: Facts, id: RunId)(change: Run => Run): Facts =
    facts.copy(runs = facts.runs.map(r => if (r.id == id) change(r) else r))

  private def ofProcess(facts: Facts, pid: Long)(change: Invocation => Invocation): Facts =
    facts.copy(invocations = facts.invocations.map(i => if (i.pid == pid) change(i) else i))

  private def ofCompaction(facts: Facts, id: RunId)(change: Compaction => Compaction): Facts =
    ofRun(facts, id)(r => r.copy(compaction = r.compaction.map(change)))

  /** The commit and the entry of `version` of a table, changed alike. */
  private def ofVersion(facts: Facts, name: String, version: Long)(
      change: Commit => Commit
  ): Facts =
    ofTable(facts, name) { t =>
      val changed = t.commits.map(c => if (c.version == version) change(c) else c)
      t.copy(
        commits = changed,
        entries = t.entries.map { e =>
          changed.find(_.version == e.version).fold(e)(c => e.copy(run = c.run))
        }
      )
    }

  /** A commit more of a table, with its entry. */
  private def adding(facts: Facts, name: String, commit: Commit): Facts =
    ofTable(facts, name) { t =>
      t.copy(
        versions = t.versions :+ commit.version,
        commits = t.commits :+ commit,
        entries = t.entries :+ Entry(commit.version, complete = true, commit.run)
      )
    }

  test("a demo that did what it should breaks no rule") {
    MultiInstanceVerifier.check(clean) shouldBe empty
  }

  // -----------------------------------------------------------------------------------------------
  // The log of each table
  // -----------------------------------------------------------------------------------------------

  test("a table that the registry does not know") {
    rules(ofTable(clean, S)(_.copy(registeredAt = None))) shouldBe Set(Rule.TableNotRegistered)
  }

  test("a table that the registry refuses") {
    rules(ofTable(clean, S)(_.copy(taint = Some("a commit made outside the LogStore")))) shouldBe
      Set(Rule.TaintedTable)
  }

  test("a version of a table with no commit file") {
    val missing = ofTable(clean, B) { t =>
      t.copy(
        versions = t.versions.filterNot(_ == 1),
        commits = t.commits.filterNot(_.version == 1),
        entries = t.entries.filterNot(_.version == 1)
      )
    }
    rules(missing) shouldBe Set(Rule.VersionMissing)
    MultiInstanceVerifier.check(missing).map(_.message).mkString should include("versions 1")
  }

  test("a commit file that is no commit") {
    rules(ofTable(clean, S)(t => t.copy(commits = t.commits.filterNot(_.version == 1)))) shouldBe
      Set(Rule.UnreadableCommit)
  }

  test("a version that the registry has no entry of") {
    rules(ofTable(clean, S)(t => t.copy(entries = t.entries.filterNot(_.version == 1)))) shouldBe
      Set(Rule.CommitWithoutEntry)
  }

  test("a version that a table registered later had before it was registered has no entry") {
    val adopted = ofTable(clean, S) { t =>
      t.copy(registeredAt = Some(1), entries = t.entries.filter(_.version > 1))
    }
    rules(adopted) shouldBe empty
  }

  test("a complete entry whose commit is not in the log") {
    val entry = Entry(4, complete = true, Some(c4))
    rules(ofTable(clean, S)(t => t.copy(entries = t.entries :+ entry))) shouldBe
      Set(Rule.EntryWithoutCommit)
  }

  test("an entry that is not complete") {
    val entry = Entry(4, complete = false, Some(c4))
    rules(ofTable(clean, S)(t => t.copy(entries = t.entries :+ entry))) shouldBe
      Set(Rule.UnfinishedEntry)
  }

  test("a commit that says no run, or one that the control plane does not have") {
    rules(ofVersion(clean, S, 1)(_.copy(run = None))) shouldBe Set(Rule.CommitOfNoRun)
    rules(ofVersion(clean, S, 1)(_.copy(run = Some(RunId.generate())))) shouldBe
      Set(Rule.CommitOfNoRun)
  }

  test("a commit of one run that the registry took under another") {
    val other = ofTable(clean, S) { t =>
      t.copy(entries = t.entries.map(e => if (e.version == 1) e.copy(run = Some(a3)) else e))
    }
    rules(other) shouldBe Set(Rule.RunsDisagree)
  }

  test("a commit of a run that does not write the table") {
    // The quarantine of shop, written by the run of web into Bronze.
    rules(ofVersion(clean, Q, 0)(_.copy(run = Some(b1)))) shouldBe Set(Rule.NotAWriterOfTheTable)
    // The compaction of Bronze, in the quarantine of shop.
    val elsewhere = adding(clean, Q, optimize(1, c1)).copy(kept = kept :+ Kept(Q, 1, Rows, Rows))
    rules(elsewhere) shouldBe Set(Rule.NotAWriterOfTheTable)
  }

  test("a compaction that commits what is no compaction, and a writer that compacts") {
    rules(ofVersion(clean, S, 2)(_.copy(operation = Some("MERGE")))) shouldBe
      Set(Rule.CommitNotOfItsKind)
    rules(ofVersion(clean, S, 2)(_.copy(changesData = true))) shouldBe
      Set(Rule.CommitNotOfItsKind)
    rules(
      ofVersion(clean, B, 2)(_.copy(operation = Some("OPTIMIZE"), changesData = false))
    ) shouldBe
      Set(Rule.CommitNotOfItsKind)
  }

  // -----------------------------------------------------------------------------------------------
  // What a compaction did
  // -----------------------------------------------------------------------------------------------

  test("a compaction with two commits") {
    val twice = adding(clean, B, optimize(4, c1)).copy(kept = kept :+ Kept(B, 4, Rows, Rows))
    rules(twice) shouldBe Set(Rule.CompactedTwice)
  }

  test("a compaction that says another commit than the one that the log has of it") {
    rules(ofCompaction(clean, c2)(_.copy(said = None))) shouldBe Set(Rule.CompactionNotAsSaid)
    rules(ofCompaction(clean, c2)(_.copy(said = Some(3)))) shouldBe Set(Rule.CompactionNotAsSaid)
    rules(ofCompaction(clean, c4)(_.copy(said = Some(4)))) shouldBe Set(Rule.CompactionNotAsSaid)
  }

  test("a compaction that the view does not know of, once every process has ended") {
    rules(ofCompaction(clean, c3)(_.copy(viewed = Viewed.Unknown))) shouldBe
      Set(Rule.CompactionUnknown)
  }

  test("a compaction that the view says otherwise than the log") {
    rules(ofCompaction(clean, c2)(_.copy(viewed = Viewed.No))) shouldBe Set(Rule.ViewNotAsTheLog)
    rules(ofCompaction(clean, c2)(_.copy(viewed = Viewed.Yes(1)))) shouldBe
      Set(Rule.ViewNotAsTheLog)
    rules(ofCompaction(clean, c4)(_.copy(viewed = Viewed.Yes(4)))) shouldBe
      Set(Rule.ViewNotAsTheLog)
  }

  // -----------------------------------------------------------------------------------------------
  // The rows on each side of a compaction
  // -----------------------------------------------------------------------------------------------

  test("a compaction that loses a row, or writes one twice, or changes one") {
    def changed(after: Map[String, Long]) =
      clean.copy(kept =
        kept.map(k => if (k.table == S && k.version == 2) k.copy(after = after) else k)
      )

    val lost = changed(Rows.updated("""{"id":2,"amount":20}""", 1L))
    rules(lost) shouldBe Set(Rule.RowsChangedByCompaction)
    MultiInstanceVerifier.check(lost).head.message should include(
      "1 of version 1 are not at 2, and 0 at 2 were not at 1"
    )

    rules(changed(Rows.updated("""{"id":1,"amount":10}""", 2L))) shouldBe
      Set(Rule.RowsChangedByCompaction)

    val other = changed(Rows - """{"id":1,"amount":10}""" + ("""{"id":1,"amount":11}""" -> 1L))
    MultiInstanceVerifier.check(other).map(_.message) shouldBe Seq(
      s"the compaction at version 2 of $S changed its rows: 1 of version 1 are not at 2, and 1 " +
        """at 2 were not at 1; one that is gone: {"id":1,"amount":10}; one that is new: """ +
        """{"id":1,"amount":11}"""
    )
  }

  test("a commit of a compaction whose rows were not compared") {
    val notCompared = clean.copy(kept = kept.filterNot(k => k.table == S && k.version == 3))
    rules(notCompared) shouldBe Set(Rule.RowsNotCompared)
  }

  // -----------------------------------------------------------------------------------------------
  // What each process said
  // -----------------------------------------------------------------------------------------------

  test("a run that no process of the demo made") {
    val e1 = RunId.generate()
    val stranger = run(e1, Web, Layer.Bronze, 999, 70, 71)
    rules(clean.copy(runs = runs :+ stranger)) shouldBe Set(Rule.RunOfNoInvocation)
    rules(clean.copy(runs = runs :+ stranger.copy(instance = "demo-host"))) shouldBe
      Set(Rule.RunOfNoInvocation)
  }

  test("a run that its process made and did not say") {
    val unsaid =
      ofProcess(clean, 101)(i => i.copy(lines = i.lines.filterNot(_.contains(s"$a2 of"))))
    rules(unsaid) shouldBe Set(Rule.MadeNotSaid)
  }

  test("a process killed with -9 may not have said its last run, and no run before it") {
    // c3 is the last run of the process that was killed, and is not said: as it should be.
    rules(clean) shouldBe empty

    // A run before it, in the same process, that it did not say.
    val c0 = RunId.generate()
    val before = compaction(c0, Shop, Layer.Silver, S, 108, 41, 41, None, underLeases = false)
    val earlier =
      clean.copy(runs = runs.map(r => if (r.id == c3) r.copy(started = at(42)) else r) :+ before)
    rules(earlier) shouldBe Set(Rule.MadeNotSaid)
    MultiInstanceVerifier.check(earlier).head.message should include(c0.toString)
  }

  test("a process that said a run that is not its own") {
    val other = ofProcess(clean, 102)(i => i.copy(lines = i.lines :+ s"The run $c2 compacted it."))
    rules(other) shouldBe Set(Rule.SaidNotMade)
  }

  test("a process that said that a run ended otherwise than the control plane has it") {
    val failed = ofProcess(clean, 102)(
      _.copy(lines = Seq(s"error: The run $b1 of demo.web failed (conflict): it met another."))
    )
    rules(failed) shouldBe Set(Rule.SaidNotAsEnded)

    // The process ended in 0, the code of the run as the control plane has it.
    val skipped = ofProcess(clean, 105)(
      _.copy(lines = Seq(s"The run $b2 of demo.web was skipped: the run $a3 holds the lease."))
    )
    rules(skipped) shouldBe Set(Rule.SaidNotAsEnded)

    val anotherClass = ofRun(clean, d1)(_.copy(failure = Some(FailureClass.Conflict)))
    rules(anotherClass) shouldBe Set(Rule.SaidNotAsEnded)
  }

  test("a run that lost its lease says that it failed, and the run that took it abandoned it") {
    val lost = ofRun(clean, d1)(_.copy(status = RunStatus.Abandoned, failure = None))
    rules(lost) shouldBe empty
  }

  test("a process that ended in another code than its last run") {
    rules(ofProcess(clean, 107)(_.copy(ending = ok))) shouldBe Set(Rule.ExitNotOfItsLastRun)

    val none = invocation("demo.web into bronze", 111, 80, 81, ok)
    rules(clean.copy(invocations = invocations :+ none)) shouldBe Set(Rule.ExitNotOfItsLastRun)
  }

  test("a process that ended in a code that no process of the demo is to end in") {
    val permanent = ofProcess(
      ofRun(clean, d1)(_.copy(failure = Some(FailureClass.Permanent))),
      110
    )(
      _.copy(
        ending = Ending.Exited(Main.Exit.Permanent),
        lines = Seq(s"error: The run $d1 of demo.shop failed (permanent): no such table.")
      )
    )
    rules(permanent) shouldBe Set(Rule.ExitNotAdmitted)
  }

  test("a run still running once every process has ended") {
    val running = ofRun(clean, c3)(_.copy(status = RunStatus.Running, finished = None))
    rules(running) shouldBe Set(Rule.StillRunning)
  }

  test("a pid that two processes had, one after the other, is told apart by when each started") {
    val f1, f2 = RunId.generate()
    def chain(id: RunId, from: Int) =
      invocation(
        "demo.shop into bronze",
        120,
        from,
        from + 10,
        ok,
        s"The run $id of demo.shop found nothing new, and ended well with no batch."
      )
    val reused = clean.copy(
      runs = runs ++ Seq(
        run(f1, Shop, Layer.Bronze, 120, 100, 110),
        run(f2, Shop, Layer.Bronze, 120, 200, 210)
      ),
      invocations = invocations ++ Seq(chain(f1, 100), chain(f2, 200))
    )
    rules(reused) shouldBe empty

    // The JVM of a run that started when neither process was alive is of neither: the second
    // process then said a run that it did not make, and made none.
    val neither = ofRun(reused, f2)(_.copy(instance = instance(120, at(150))))
    rules(neither) shouldBe
      Set(Rule.RunOfNoInvocation, Rule.SaidNotMade, Rule.ExitNotOfItsLastRun)
  }

  // -----------------------------------------------------------------------------------------------
  // What the demo showed
  // -----------------------------------------------------------------------------------------------

  private val Asked = Seq(
    Shown.TwoSourcesAtOnce(B),
    Shown.TwoSourcesAtOnce(S),
    Shown.CompactedBesideAWriter(B),
    Shown.CompactedBesideAWriter(S),
    Shown.CompactedUnderLeases(S),
    Shown.SkippedForACompaction(S)
  )

  test("what a demo showed, of each table") {
    MultiInstanceVerifier.shown(clean) shouldBe Map(
      // a1 and b1, and a2 and b1.
      Shown.TwoSourcesAtOnce(B) -> 2,
      Shown.TwoSourcesAtOnce(S) -> 1,
      Shown.CompactedBesideAWriter(B) -> 1,
      // c2 beside a3 and b2, and c3 beside d1, which failed having run.
      Shown.CompactedBesideAWriter(S) -> 2,
      Shown.CompactedUnderLeases(S) -> 1,
      Shown.SkippedForACompaction(S) -> 1
    )
    MultiInstanceVerifier.notShown(clean, Asked) shouldBe empty
  }

  test("two sources that never wrote a table at one time showed nothing of it") {
    val apart = ofRun(ofRun(clean, b1)(_.copy(started = at(13), finished = Some(at(15)))), c1)(
      _.copy(started = at(16), finished = Some(at(17)))
    )
    MultiInstanceVerifier.notShown(apart, Asked) shouldBe Seq(
      Shown.TwoSourcesAtOnce(B),
      Shown.CompactedBesideAWriter(B)
    )
    rules(apart) shouldBe empty
  }

  test("a compaction that committed nothing, or beside a run that was skipped, showed nothing") {
    // c4 committed nothing, beside a run of shop into Silver.
    val writer = run(RunId.generate(), Shop, Layer.Silver, 104, 61, 62)
    MultiInstanceVerifier.shown(clean.copy(runs = runs :+ writer))(
      Shown.CompactedBesideAWriter(S)
    ) shouldBe 2

    // c1 beside nothing but runs that were skipped.
    val skipped = Seq(a1, a2, b1).foldLeft(clean) { (facts, id) =>
      ofRun(facts, id)(_.copy(status = RunStatus.SkippedLocked))
    }
    MultiInstanceVerifier.shown(skipped).keySet should not contain Shown.CompactedBesideAWriter(B)
  }
}
