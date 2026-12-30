package lakehouse.ingestion.it.demo

import java.time.Instant

import io.circe.Json
import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{FailureClass, Layer, RunId, RunKind, RunStatus}
import lakehouse.ingestion.engine.control.StoredJson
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
      skippedFor: Option[RunId] = None,
      batch: Option[Long] = None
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
      skippedFor,
      batch = batch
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
    run(a1, Shop, Layer.Bronze, 101, 0, 10, batch = Some(1)),
    run(a2, Shop, Layer.Bronze, 101, 11, 12),
    run(b1, Web, Layer.Bronze, 102, 2, 12, batch = Some(1)),
    compaction(c1, Shop, Layer.Bronze, B, 103, 5, 14, Some(3), underLeases = false),
    run(a3, Shop, Layer.Silver, 104, 20, 30, batch = Some(1)),
    run(b2, Web, Layer.Silver, 105, 22, 32, batch = Some(1)),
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
      failure = Some(FailureClass.Transient),
      batch = Some(2)
    )
  )

  /** A table whose commits each have their complete entry, under the run that they say. */
  private def table(name: String, writers: Set[Writer], ofRows: Boolean, commits: Commit*): Table =
    Table(
      name,
      commits.map(_.version),
      commits,
      registeredAt = Some(-1),
      entries = commits.map(commit => Entry(commit.version, complete = true, commit.run)),
      writers,
      ofRows = ofRows
    )

  /** The control plane of the demo, and another. */
  private val Plane = "5d0c1b9e-3c1f-4e0a-8a55-2f1f6d0b7a11"
  private val AnotherPlane = "c2a7e1f4-9b1d-4c7e-b0a3-7e5d4c3b2a19"

  /** The commit of a batch in the table of its rows: its transaction, and its state. */
  private def write(version: Long, run: RunId, operation: String = "WRITE"): Commit =
    Commit(
      version,
      Some(run),
      Some(operation),
      changesData = true,
      batches = Seq("a sequence of the demo"),
      controlPlane = Some(Plane)
    )

  /** The commit of the records that a batch set apart: its transaction, and no state. */
  private def setApart(version: Long, run: RunId): Commit =
    Commit(
      version,
      Some(run),
      Some("WRITE"),
      changesData = true,
      batches = Seq("a sequence of the demo")
    )

  private def optimize(version: Long, run: RunId): Commit =
    Commit(version, Some(run), Some("OPTIMIZE"), changesData = false)

  private val tables = Seq(
    table(
      B,
      Set(Writer(Shop, Layer.Bronze), Writer(Web, Layer.Bronze)),
      ofRows = true,
      write(0, a1),
      // The commit that turns change data on, for the batch of b1: no row changes.
      Commit(1, Some(b1), Some("SET TBLPROPERTIES"), changesData = false),
      write(2, b1),
      optimize(3, c1)
    ),
    table(Q, Set(Writer(Shop, Layer.Bronze)), ofRows = false, setApart(0, a1)),
    table(
      S,
      Set(Writer(Shop, Layer.Silver), Writer(Web, Layer.Silver)),
      ofRows = true,
      write(0, a3, "CREATE OR REPLACE TABLE AS SELECT"),
      write(1, b2, "MERGE"),
      optimize(2, c2),
      optimize(3, c3)
    )
  )

  private val Same = Map("""{"id":1,"amount":10}""" -> 1L, """{"id":2,"amount":20}""" -> 2L)

  private def keptAt(table: String, version: Long): Kept =
    Kept(table, version, Right(Rows(Same, Same)))

  private val kept = Seq(keptAt(B, 3), keptAt(S, 2), keptAt(S, 3))

  private def invocation(
      role: String,
      pid: Long,
      from: Int,
      to: Int,
      ending: Ending,
      errors: String*
  ): Invocation =
    Invocation(role, Seq("run"), pid, at(from - 1), at(to + 1), ending, errors)

  private def ok = Ending.Exited(Main.Exit.Ok)

  /**
   * A line of the log of a process, as its layout writes it (`log-layout.json`), of a run of a
   * source into a layer, and of a batch where one is given: every value a text.
   */
  private def logged(
      run: RunId,
      source: SourceId,
      layer: Layer,
      batch: Option[Long] = None,
      message: String = "a line of the run"
  ): String =
    Json
      .obj(
        Seq(
          "@timestamp" -> Json.fromString("2026-12-11T10:00:00.000Z"),
          "log" -> Json.obj(
            "level" -> Json.fromString("INFO"),
            "logger" -> Json.fromString("lakehouse.ingestion.engine.IngestionService")
          ),
          "process" -> Json.obj("thread" -> Json.obj("name" -> Json.fromString("main"))),
          "message" -> Json.fromString(message),
          "error" -> Json.obj("stack_trace" -> Json.fromString("")),
          "run_id" -> Json.fromString(run.toString),
          "source_id" -> Json.fromString(source.value),
          "layer" -> Json.fromString(layer.name)
        ) ++ batch.map(seq => "batch_seq" -> Json.fromString(seq.toString)): _*
      )
      .noSpaces

  /**
   * The line that ends the log of a run, as `RunEnded` writes it: how it ended, with the status
   * of its row as it learned it, and the class of its failure.
   */
  private def ending(
      run: RunId,
      source: SourceId,
      layer: Layer,
      batch: Option[Long] = None,
      outcome: String = "success",
      status: Option[String] = Some("SUCCEEDED"),
      failure: Option[String] = None
  ): String =
    StoredJson
      .parse(logged(run, source, layer, batch, s"the run $run ended: $outcome"))
      .value
      .deepMerge(
        Json.obj(
          Seq("event" -> Json.obj("outcome" -> Json.fromString(outcome))) ++
            status.map("run_status" -> Json.fromString(_)) ++
            failure.map("error_class" -> Json.fromString(_)): _*
        )
      )
      .noSpaces

  /** `facts` with the line that ends the log of `run`, in the process `pid`, for its own. */
  private def ofEnding(facts: Facts, pid: Long, run: RunId)(said: String): Facts =
    ofProcess(facts, pid)(i =>
      i.copy(errors = i.errors.map(line => if (endsTheLogOf(line, run)) said else line))
    )

  private def endsTheLogOf(line: String, run: RunId): Boolean =
    line.contains(s""""run_id":"$run"""") && line.contains(""""event":""")

  /** A line of the log of the command, before it knows its run. */
  private def ofTheCommand(source: SourceId): String =
    Json
      .obj(
        "log" -> Json.obj("level" -> Json.fromString("INFO")),
        "message" -> Json.fromString("the configuration is valid"),
        "source_id" -> Json.fromString(source.value)
      )
      .noSpaces

  private val invocations = Seq(
    invocation(
      "demo.shop into bronze",
      101,
      0,
      12,
      ok,
      ofTheCommand(Shop),
      // Before the run plans its batch, its lines are of none.
      logged(a1, Shop, Layer.Bronze, message = "the run takes the lease"),
      logged(a1, Shop, Layer.Bronze, Some(1), "the batch is planned"),
      // What the command prints for whoever runs it is not a line of its log.
      s"warning: The run $a1 of demo.shop read a file of no bytes.",
      logged(a1, Shop, Layer.Bronze, Some(1), "the batch is committed"),
      ending(a1, Shop, Layer.Bronze, Some(1)),
      logged(a2, Shop, Layer.Bronze),
      ending(a2, Shop, Layer.Bronze),
      // A line that Spark logs on a thread of its own is of no run.
      """{"log":{"level":"WARN"},"message":"Lost task 0.0 in stage 3.0"}"""
    ),
    invocation(
      "demo.web into bronze",
      102,
      2,
      12,
      ok,
      logged(b1, Web, Layer.Bronze),
      logged(b1, Web, Layer.Bronze, Some(1)),
      ending(b1, Web, Layer.Bronze, Some(1))
    ),
    invocation(
      "compactions of bronze",
      103,
      5,
      14,
      ok,
      logged(c1, Shop, Layer.Bronze),
      ending(c1, Shop, Layer.Bronze)
    ),
    invocation(
      "demo.shop into silver",
      104,
      20,
      30,
      ok,
      logged(a3, Shop, Layer.Silver, Some(1)),
      ending(a3, Shop, Layer.Silver, Some(1))
    ),
    invocation(
      "demo.web into silver",
      105,
      22,
      32,
      ok,
      logged(b2, Web, Layer.Silver, Some(1)),
      ending(b2, Web, Layer.Silver, Some(1))
    ),
    invocation(
      "compactions of silver",
      106,
      25,
      40,
      ok,
      logged(c2, Web, Layer.Silver),
      ending(c2, Web, Layer.Silver)
    ),
    invocation(
      "demo.web into silver",
      107,
      35,
      35,
      Ending.Exited(Main.Exit.SkippedLocked),
      logged(b3, Web, Layer.Silver, message = "the run is skipped"),
      ending(b3, Web, Layer.Silver, outcome = "unknown", status = Some("SKIPPED_LOCKED"))
    ),
    // Killed with -9 while it compacted, with a line of its log half written.
    invocation(
      "compactions of silver",
      108,
      41,
      50,
      Ending.Killed,
      logged(c3, Shop, Layer.Silver),
      logged(c3, Shop, Layer.Silver).take(40)
    ),
    invocation(
      "compactions of silver",
      109,
      61,
      62,
      ok,
      logged(c4, Shop, Layer.Silver),
      ending(c4, Shop, Layer.Silver)
    ),
    invocation(
      "demo.shop into silver",
      110,
      45,
      50,
      Ending.Exited(Main.Exit.Transient),
      logged(d1, Shop, Layer.Silver, Some(2)),
      ending(d1, Shop, Layer.Silver, Some(2), "failure", Some("FAILED"), Some("transient")),
      s"error: The run $d1 of demo.shop failed (transient): the retries are spent."
    )
  )

  private val clean = Facts(tables, runs, kept, invocations, Plane)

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

  test("a commit file that is no commit, with why") {
    val torn = ofTable(clean, S)(t => t.copy(commits = t.commits.filterNot(_.version == 1)))
    rules(torn) shouldBe Set(Rule.UnreadableCommit)
    val why = "its line 3 is no JSON: exhausted input"
    MultiInstanceVerifier
      .check(ofTable(torn, S)(_.copy(unreadable = Map(1L -> why))))
      .map(_.message) shouldBe Seq(s"the file of version 1 of $S is no commit: $why")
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

  test("an entry that is not complete, and why no reader published it") {
    val entry = Entry(4, complete = false, Some(c4))
    val unfinished = ofTable(clean, S)(t => t.copy(entries = t.entries :+ entry))
    rules(unfinished) shouldBe Set(Rule.UnfinishedEntry)

    val why = "java.io.IOException: the coordination database does not answer"
    MultiInstanceVerifier
      .check(ofTable(unfinished, S)(_.copy(notPublished = Some(why))))
      .map(_.message) shouldBe
      Seq(s"the entry of version 4 of $S is not complete: Delta could not read $S, $why")
  }

  test("a commit that says no run, or one that the control plane does not have") {
    rules(ofVersion(clean, S, 1)(_.copy(run = None))) shouldBe Set(Rule.CommitOfNoRun)
    rules(ofVersion(clean, S, 1)(_.copy(run = Some(RunId.generate())))) shouldBe
      Set(Rule.CommitOfNoRun)
  }

  test(
    "a commit of a batch in the table of its rows that says no state of its sequence, and a " +
      "state of another control plane"
  ) {
    rules(ofVersion(clean, S, 1)(_.copy(controlPlane = None))) shouldBe
      Set(Rule.CommitWithoutItsState)
    MultiInstanceVerifier
      .check(ofVersion(clean, B, 2)(_.copy(controlPlane = None)))
      .map(_.message) shouldBe Seq(
      s"version 2 of $B holds the batch of a sequence of the demo, and says no state of its " +
        "sequence"
    )
    // Of another control plane: one made anew over the lake, or a copy that went on.
    MultiInstanceVerifier
      .check(ofVersion(clean, S, 0)(_.copy(controlPlane = Some(AnotherPlane))))
      .map(found => found.rule -> found.message) shouldBe Seq(
      (
        Rule.StateOfAnotherControlPlane,
        s"version 0 of $S says a state of the control plane $AnotherPlane, and that of the " +
          s"demo is $Plane"
      )
    )
    // In whatever table it is said. And a quarantine says none, as a commit that holds no
    // batch does: the one that turns change data on, and a compaction.
    rules(ofVersion(clean, Q, 0)(_.copy(controlPlane = Some(AnotherPlane)))) shouldBe
      Set(Rule.StateOfAnotherControlPlane)
    clean.tables.find(_.name == Q).toSeq.flatMap(_.commits.flatMap(_.controlPlane)) shouldBe empty
    clean.tables.find(_.name == B).toSeq.flatMap(_.commits).filter(_.batches.isEmpty) should
      have size 2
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
    val elsewhere = adding(clean, Q, optimize(1, c1)).copy(kept = kept :+ keptAt(Q, 1))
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
    val twice = adding(clean, B, optimize(4, c1)).copy(kept = kept :+ keptAt(B, 4))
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
        kept.map(k =>
          if (k.table == S && k.version == 2) k.copy(rows = Right(Rows(Same, after))) else k
        )
      )

    val lost = changed(Same.updated("""{"id":2,"amount":20}""", 1L))
    rules(lost) shouldBe Set(Rule.RowsChangedByCompaction)
    MultiInstanceVerifier.check(lost).head.message should include(
      "1 of version 1 are not at 2, and 0 at 2 were not at 1"
    )

    rules(changed(Same.updated("""{"id":1,"amount":10}""", 2L))) shouldBe
      Set(Rule.RowsChangedByCompaction)

    val other = changed(Same - """{"id":1,"amount":10}""" + ("""{"id":1,"amount":11}""" -> 1L))
    MultiInstanceVerifier.check(other).map(_.message) shouldBe Seq(
      s"the compaction at version 2 of $S changed its rows: 1 of version 1 are not at 2, and 1 " +
        """at 2 were not at 1; one that is gone: {"id":1,"amount":10}; one that is new: """ +
        """{"id":1,"amount":11}"""
    )
  }

  test("a commit of a compaction whose rows were not compared, with why") {
    val notCompared = clean.copy(kept = kept.filterNot(k => k.table == S && k.version == 3))
    rules(notCompared) shouldBe Set(Rule.RowsNotCompared)

    val why = "Delta could not read version 2: java.io.FileNotFoundException: part-00000.parquet"
    val unread = clean.copy(kept =
      kept.map(k => if (k.table == S && k.version == 3) k.copy(rows = Left(why)) else k)
    )
    MultiInstanceVerifier.check(unread).map(_.message) shouldBe Seq(
      s"version 3 of $S is of a compaction, and its rows were not compared with those of the " +
        s"version before it: $why"
    )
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

  test("a run that its process made and logged no line of") {
    val unlogged =
      ofProcess(clean, 101)(i => i.copy(errors = i.errors.filterNot(_.contains(a2.toString))))
    rules(unlogged) shouldBe Set(Rule.MadeNotLogged)
  }

  test("a process killed with -9 may have logged nothing of its last run, and no run before it") {
    // c3 is the last run of the process that was killed: with no line of it, as it may be.
    rules(ofProcess(clean, 108)(_.copy(errors = Nil))) shouldBe empty

    // A run before it, in the same process, that it logged nothing of.
    val c0 = RunId.generate()
    val before = compaction(c0, Shop, Layer.Silver, S, 108, 41, 41, None, underLeases = false)
    val earlier =
      clean.copy(runs = runs.map(r => if (r.id == c3) r.copy(started = at(42)) else r) :+ before)
    rules(earlier) shouldBe Set(Rule.MadeNotLogged)
    MultiInstanceVerifier.check(earlier).head.message should include(c0.toString)
  }

  test("a process that logged lines of a run that is not its own") {
    val other =
      ofProcess(clean, 102)(i => i.copy(errors = i.errors :+ logged(c2, Web, Layer.Silver)))
    rules(other) shouldBe Set(Rule.LoggedNotMade)
    MultiInstanceVerifier.check(other).head.message should include("it is of the instance")

    val e1 = RunId.generate()
    val none =
      ofProcess(clean, 102)(i => i.copy(errors = i.errors :+ logged(e1, Web, Layer.Bronze)))
    rules(none) shouldBe Set(Rule.LoggedNotMade)
    MultiInstanceVerifier.check(none).head.message should include(
      "the control plane has no row of it"
    )
  }

  test("a line of a run that says another source, layer or batch than the run has") {
    def withLine(line: String) = ofProcess(clean, 102)(i => i.copy(errors = i.errors :+ line))

    rules(withLine(logged(b1, Shop, Layer.Bronze, Some(1)))) shouldBe
      Set(Rule.LoggedNotAsItsRun)
    rules(withLine(logged(b1, Web, Layer.Silver, Some(1)))) shouldBe
      Set(Rule.LoggedNotAsItsRun)
    val another = withLine(logged(b1, Web, Layer.Bronze, Some(2)))
    MultiInstanceVerifier.check(another).map(_.toString) shouldBe Seq(
      s"LoggedNotAsItsRun: the process 102 (demo.web into bronze) logged lines of the run $b1 " +
        "with the batch 2, and the control plane has it a run of demo.web into bronze, with the " +
        "batch 1"
    )
    // A line of a run with no batch: one that a run logs before it plans its batch.
    rules(withLine(logged(b1, Web, Layer.Bronze))) shouldBe empty

    // A line with a batch, of a run that has none.
    rules(
      ofProcess(clean, 103)(i =>
        i.copy(errors = i.errors :+ logged(c1, Shop, Layer.Bronze, Some(1)))
      )
    ) shouldBe Set(Rule.LoggedNotAsItsRun)
  }

  test("a chain of runs that went on after a run that did not end in 0") {
    val failed = ofEnding(
      ofRun(clean, a1)(_.copy(status = RunStatus.Failed, failure = Some(FailureClass.Conflict))),
      101,
      a1
    )(ending(a1, Shop, Layer.Bronze, Some(1), "failure", Some("FAILED"), Some("conflict")))
    rules(failed) shouldBe Set(Rule.ChainNotStopped)
    MultiInstanceVerifier.check(failed).head.message should include(
      s"made the run $a2 after the run $a1, which is said to end failure, FAILED (conflict)"
    )
    // With no line that ends it, by what its row says.
    val unsaid =
      ofProcess(failed, 101)(i => i.copy(errors = i.errors.filterNot(endsTheLogOf(_, a1))))
    MultiInstanceVerifier.check(unsaid).map(_.rule) shouldBe
      Seq(Rule.EndNotLogged, Rule.ChainNotStopped)
    MultiInstanceVerifier.check(unsaid).last.message should include(
      s"made the run $a2 after the run $a1, which is FAILED (conflict)"
    )
  }

  test("a line that starts as a line of the log and cannot be read as one") {
    def withLine(line: String) = ofProcess(clean, 104)(i => i.copy(errors = i.errors :+ line))

    rules(withLine(s"""{"run_id":"$a3","layer":""")) shouldBe Set(Rule.UnreadableLogLine)
    rules(withLine("""{"run_id":"a run"}""")) shouldBe Set(Rule.UnreadableLogLine)
    rules(withLine(s"""{"run_id":"$a3","batch_seq":1}""")) shouldBe Set(Rule.UnreadableLogLine)
    MultiInstanceVerifier.check(withLine("""{"run_id":"a run"}""")).head.message should include(
      "line 3 of its error output"
    )

    // Half written, and not the last line of a process that was killed.
    val torn = ofProcess(clean, 108)(i => i.copy(errors = i.errors.reverse))
    rules(torn) shouldBe Set(Rule.UnreadableLogLine)
  }

  test("a run that lost its lease, which the run that took it abandoned, ends its process in 3") {
    val lost = ofRun(clean, d1)(_.copy(status = RunStatus.Abandoned, failure = None))
    // It learned that its row was ended so, or it learned nothing of it.
    rules(
      ofEnding(lost, 110, d1)(
        ending(d1, Shop, Layer.Silver, Some(2), "failure", Some("ABANDONED"), Some("transient"))
      )
    ) shouldBe empty
    rules(
      ofEnding(lost, 110, d1)(
        ending(d1, Shop, Layer.Silver, Some(2), "failure", None, Some("transient"))
      )
    ) shouldBe empty
    // And not that it recorded its failure.
    rules(lost) shouldBe Set(Rule.EndedNotAsLogged)
  }

  test("the log of a run ends with one line, as a killed process's last run may not") {
    val unended =
      ofProcess(clean, 101)(i => i.copy(errors = i.errors.filterNot(endsTheLogOf(_, a2))))
    // Its code is then what its row says, which is the code of its process.
    MultiInstanceVerifier.check(unended).map(_.toString) shouldBe Seq(
      s"EndNotLogged: the process 101 (demo.shop into bronze) logged lines of the run $a2, a run " +
        "of demo.shop into bronze, and not the line that ends it"
    )

    val twice = ofProcess(clean, 102)(i =>
      i.copy(errors = i.errors :+ ending(b1, Web, Layer.Bronze, Some(1)))
    )
    rules(twice) shouldBe Set(Rule.EndLoggedTwice)
  }

  test("the line that ends a run says what its row has") {
    // A run that ended well, said to have failed, and the other way round.
    val said =
      ofRun(clean, b2)(_.copy(status = RunStatus.Failed, failure = Some(FailureClass.Transient)))
    rules(said) shouldBe Set(Rule.EndedNotAsLogged)
    MultiInstanceVerifier.check(said).head.message should include(
      s"logged how the run $b2 ended: it says success, SUCCEEDED, and the control plane has it " +
        "FAILED (transient)"
    )
    rules(
      ofEnding(clean, 110, d1)(
        ending(d1, Shop, Layer.Silver, Some(2), "success", Some("SUCCEEDED"))
      )
    ) shouldBe Set(Rule.EndedNotAsLogged, Rule.ExitNotOfItsLastRun)
    // Another class, which is another code for its process too.
    rules(
      ofEnding(clean, 110, d1)(
        ending(d1, Shop, Layer.Silver, Some(2), "failure", Some("FAILED"), Some("permanent"))
      )
    ) shouldBe Set(Rule.EndedNotAsLogged, Rule.ExitNotOfItsLastRun)
    // A failure that did not learn its row: recorded with its class, or abandoned.
    val untold = ending(d1, Shop, Layer.Silver, Some(2), "failure", None, Some("transient"))
    rules(ofEnding(clean, 110, d1)(untold)) shouldBe empty
    rules(
      ofRun(ofEnding(clean, 110, d1)(untold), d1)(
        _.copy(status = RunStatus.Succeeded, failure = None)
      )
    ) shouldBe
      Set(Rule.EndedNotAsLogged)
    // A skip that is said otherwise.
    rules(
      ofEnding(clean, 107, b3)(
        ending(b3, Web, Layer.Silver, outcome = "unknown", status = Some("SUCCEEDED"))
      )
    ) shouldBe Set(Rule.EndedNotAsLogged, Rule.ExitNotOfItsLastRun)
  }

  test("a run that does not know whether it ended well ends its process in 3, whatever its row") {
    // Its commit of the end was made with its answer lost, or not made: the row says which.
    val unknown = ofEnding(clean, 110, d1)(
      ending(d1, Shop, Layer.Silver, Some(2), "unknown", None, Some("transient"))
    )
    rules(ofRun(unknown, d1)(_.copy(status = RunStatus.Succeeded, failure = None))) shouldBe empty
    rules(ofRun(unknown, d1)(_.copy(status = RunStatus.Abandoned, failure = None))) shouldBe empty
    // It was not ending as failed.
    rules(unknown) shouldBe Set(Rule.EndedNotAsLogged)
  }

  test("a line that says how a run ended in fields that are not those of the line that ends it") {
    def withLine(line: String) = ofProcess(clean, 104)(i => i.copy(errors = i.errors :+ line))
    val ofA3 = logged(a3, Shop, Layer.Silver, Some(1))
    def adding(fields: (String, Json)*): String =
      StoredJson.parse(ofA3).value.deepMerge(Json.obj(fields: _*)).noSpaces

    rules(withLine(adding("run_status" -> Json.fromString("SUCCEEDED")))) shouldBe
      Set(Rule.UnreadableLogLine)
    rules(withLine(adding("event" -> Json.obj("outcome" -> Json.fromString("skipped"))))) shouldBe
      Set(Rule.UnreadableLogLine)
  }

  test("a process that ended in another code than its last run") {
    rules(ofProcess(clean, 107)(_.copy(ending = ok))) shouldBe Set(Rule.ExitNotOfItsLastRun)

    val none = invocation("demo.web into bronze", 111, 80, 81, ok)
    rules(clean.copy(invocations = invocations :+ none)) shouldBe Set(Rule.ExitNotOfItsLastRun)
  }

  test("a process that ended in a code that no process of the demo is to end in") {
    val permanent = ofProcess(
      ofEnding(ofRun(clean, d1)(_.copy(failure = Some(FailureClass.Permanent))), 110, d1)(
        ending(d1, Shop, Layer.Silver, Some(2), "failure", Some("FAILED"), Some("permanent"))
      ),
      110
    )(_.copy(ending = Ending.Exited(Main.Exit.Permanent)))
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
        logged(id, Shop, Layer.Bronze),
        ending(id, Shop, Layer.Bronze)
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
    // process then logged a run that it did not make, and made none.
    val neither = ofRun(reused, f2)(_.copy(instance = instance(120, at(150))))
    rules(neither) shouldBe
      Set(Rule.RunOfNoInvocation, Rule.LoggedNotMade, Rule.ExitNotOfItsLastRun)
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
      // a1 and b1: a2 found nothing new, and wrote nothing.
      Shown.TwoSourcesAtOnce(B) -> 1,
      Shown.TwoSourcesAtOnce(S) -> 1,
      Shown.CompactedBesideAWriter(B) -> 1,
      // c2 beside a3 and b2. c3 was killed, and d1, beside it, failed and wrote nothing.
      Shown.CompactedBesideAWriter(S) -> 1,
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
    // c4 committed nothing, beside a run of shop into Silver that wrote its batch.
    val writer = run(RunId.generate(), Shop, Layer.Silver, 104, 61, 62, batch = Some(3))
    MultiInstanceVerifier.shown(
      inTable(clean.copy(runs = runs :+ writer), S)(_ :+ write(4, writer.id, "MERGE"))
    )(Shown.CompactedBesideAWriter(S)) shouldBe 1

    // c1 beside nothing but runs that were skipped.
    val skipped = Seq(a1, a2, b1).foldLeft(clean) { (facts, id) =>
      ofRun(facts, id)(_.copy(status = RunStatus.SkippedLocked))
    }
    MultiInstanceVerifier.shown(skipped).keySet should not contain Shown.CompactedBesideAWriter(B)
  }

  /** `facts`, with the commits of a table changed. */
  private def inTable(facts: Facts, name: String)(commits: Seq[Commit] => Seq[Commit]): Facts =
    facts.copy(tables = facts.tables.map { table =>
      if (table.name == name) table.copy(commits = commits(table.commits)) else table
    })

  test(
    "a run that wrote nothing to a table, or that was killed, is no writer of it beside another"
  ) {
    // Found in review (P11.10 c): any run that was not skipped was a writer for as long as its
    // row said, whether it wrote or not, and a run of a process that was killed runs, by its
    // row, until its lease is taken over.
    def soFar(facts: Facts) = MultiInstanceVerifier.shownSoFar(
      facts.tables.map(table => table.name -> table.writers).toMap,
      facts.runs
    )
    // b1 ran beside a1 and c1, and wrote nothing to the table: the log has no commit of it.
    val wroteNothing = inTable(clean, B)(_.filterNot(_.run.contains(b1)))
    MultiInstanceVerifier.shown(wroteNothing).keySet should not contain Shown.TwoSourcesAtOnce(B)
    MultiInstanceVerifier.shown(wroteNothing)(Shown.CompactedBesideAWriter(B)) shouldBe 1
    // And so far, by the control plane alone: it committed no batch.
    soFar(ofRun(clean, b1)(_.copy(batch = None))).keySet should not contain
      Shown.TwoSourcesAtOnce(B)

    // b1 wrote, and its process was killed: its row ends when its lease was taken over, long
    // after, and says nothing of how long it ran.
    val killed = ofRun(clean, b1)(_.copy(status = RunStatus.Abandoned, finished = Some(at(140))))
    MultiInstanceVerifier.shown(killed).keySet should not contain Shown.TwoSourcesAtOnce(B)
    soFar(killed).keySet should not contain Shown.TwoSourcesAtOnce(B)

    // c3 compacted and was killed: a run that wrote while its row had it running is not beside
    // its commit, which was made at a moment that its row does not say.
    val beside = run(RunId.generate(), Web, Layer.Silver, 111, 45, 50, batch = Some(2))
    val besideC3 = inTable(clean.copy(runs = runs :+ beside), S)(_ :+ write(4, beside.id, "MERGE"))
    MultiInstanceVerifier.shown(besideC3)(Shown.CompactedBesideAWriter(S)) shouldBe 1
    soFar(besideC3)(Shown.CompactedBesideAWriter(S)) shouldBe 1
  }

  test("a compaction skipped for a compaction is no run of a writer skipped for it") {
    // Two compactions of Silver, of the source of each writer, that asked for the lease of the
    // table while c3 held it: skipped for a compaction, and neither of them a run of a writer.
    val waited = Seq(Shop -> 111L, Web -> 112L).map { case (source, pid) =>
      compaction(RunId.generate(), source, Layer.Silver, S, pid, 42, 42, None, false)
        .copy(status = RunStatus.SkippedLocked, skippedFor = Some(c3))
    }
    val facts = clean.copy(runs = runs ++ waited)
    // b3 alone, skipped for c2.
    MultiInstanceVerifier.shown(facts)(Shown.SkippedForACompaction(S)) shouldBe 1
    MultiInstanceVerifier.shown(facts) shouldBe MultiInstanceVerifier.shown(clean)
    MultiInstanceVerifier.shownSoFar(
      facts.tables.map(table => table.name -> table.writers).toMap,
      facts.runs
    ) shouldBe MultiInstanceVerifier.shown(clean)
  }

  test("what a demo has shown so far is what the control plane says, with no log read") {
    def soFar(facts: Facts) = MultiInstanceVerifier.shownSoFar(
      facts.tables.map(table => table.name -> table.writers).toMap,
      facts.runs
    )
    // Where each compaction says the commit that the log has, the same.
    soFar(clean) shouldBe MultiInstanceVerifier.shown(clean)

    // A compaction whose row says no commit has committed nothing so far, and one whose row says
    // a commit has, whatever the log says: the log is read once every process has ended.
    // c2 was the one beside a writer: c3 was killed, and its row does not say when it committed.
    soFar(ofCompaction(clean, c2)(_.copy(said = None))) shouldBe
      MultiInstanceVerifier.shown(clean) - Shown.CompactedUnderLeases(S) -
      Shown.CompactedBesideAWriter(S)
    // c4, beside a run that committed its batch: its row says a commit that the log has not.
    val writer = run(RunId.generate(), Shop, Layer.Silver, 104, 61, 62, batch = Some(3))
    val saidByC4 = ofCompaction(clean.copy(runs = runs :+ writer), c4)(_.copy(said = Some(4)))
    soFar(saidByC4)(Shown.CompactedBesideAWriter(S)) shouldBe 2
    MultiInstanceVerifier.shown(saidByC4)(Shown.CompactedBesideAWriter(S)) shouldBe 1
  }
}
