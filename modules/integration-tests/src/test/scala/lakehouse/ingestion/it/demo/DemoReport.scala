package lakehouse.ingestion.it.demo

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.control.{RunKind, RunStatus}
import lakehouse.ingestion.it.demo.DemoLauncher.Memory
import lakehouse.ingestion.it.demo.MultiInstanceVerifier.{Ending, Facts, Invocation, Run, Shown}
import lakehouse.ingestion.it.stress.StressReport.Setting

/**
 * The demo of several processes as Markdown (discovery §17, P11.9), with what it was run with,
 * what it was to show and what it showed, what is wrong, if anything, and what each process and
 * each run did; and, beside it, a line for each process and for each run, as tab-separated text.
 *
 * The verdict comes first. What is wrong makes the demo '''incorrect''', whatever it showed; a
 * demo with nothing wrong that did not show all it was to show is '''inconclusive''', which is
 * not incorrect: what was not shown was not tried.
 */
object DemoReport {

  sealed abstract class Verdict(val name: String)

  object Verdict {
    case object Correct extends Verdict("correct")
    case object Incorrect extends Verdict("incorrect")
    case object Inconclusive extends Verdict("inconclusive")
  }

  /**
   * Something wrong with the demo, and what found it: the launcher, the verifier, the ledger of a
   * source, or what the generator says a table is to have.
   */
  final case class Wrong(where: String, what: String) {
    override def toString: String = s"$where: $what"
  }

  /**
   * A demo that ran.
   *
   * @param settings what it was run with, each with why, where it is not a default
   * @param load the deliveries that it was given
   * @param stopped why it stopped feeding its sources
   * @param asked what it was to show
   * @param said what it says how often it showed, and does not ask
   * @param covered the test that shows each thing that it was to show or says, at a moment
   *   that the test chooses
   * @param shown what it showed, once every process ended
   * @param left how many deliveries were left for each source
   */
  final case class Ran(
      started: Instant,
      ended: Instant,
      settings: Seq[Setting],
      load: Seq[Setting],
      stopped: String,
      asked: Seq[Shown],
      said: Seq[Shown],
      covered: Map[Shown, String],
      shown: Map[Shown, Int],
      wrong: Seq[Wrong],
      facts: Facts,
      memory: Option[Memory],
      left: Seq[(String, Int)]
  ) {
    def notShown: Seq[Shown] = asked.filterNot(shown.contains)

    def verdict: Verdict =
      if (wrong.nonEmpty) Verdict.Incorrect
      else if (notShown.nonEmpty) Verdict.Inconclusive
      else Verdict.Correct
  }

  /** How many of each are said, before the rest is only counted. */
  private val MaxWrongOfOneKind = 20

  /** Writes the report and the lines of each process and run, and says where the report is. */
  def write(home: Path, ran: Ran): Path = {
    Files.write(home.resolve("invocations.tsv"), invocations(ran).getBytes(UTF_8))
    Files.write(home.resolve("runs.tsv"), runs(ran).getBytes(UTF_8))
    Files.write(home.resolve("report.md"), markdown(ran).getBytes(UTF_8))
  }

  /** A demo that did not get as far as its verdict: what it was run with, and why it did not. */
  def writeUnfinished(home: Path, started: Instant, settings: Seq[Setting], why: String): Path =
    Files.write(
      home.resolve("report.md"),
      document(
        Title,
        s"**It did not end:** $why",
        s"Started at $started. What each process wrote is in `processes/`.",
        "## What it was run with",
        table(settings)
      ).getBytes(UTF_8)
    )

  private val Title = "# The demo of several processes of the engine"

  /**
   * Blocks of Markdown, a blank line between two. A block is never put through `stripMargin`
   * once what it says is in it: a row of a table starts with the margin.
   */
  private def document(blocks: String*): String = blocks.mkString("", "\n\n", "\n")

  def markdown(ran: Ran): String = {
    val took = minutes(Duration.between(ran.started, ran.ended))
    val verdict = ran.verdict match {
      case Verdict.Correct =>
        s"**Correct.** Nothing is wrong, and it showed all it was to show, in $took."
      case Verdict.Incorrect =>
        val things = if (ran.wrong.size == 1) "thing is" else "things are"
        s"**Incorrect.** ${ran.wrong.size} $things wrong (below), in $took."
      case Verdict.Inconclusive =>
        s"**Inconclusive.** Nothing is wrong, but in $took it did not show " +
          ran.notShown.map(said).mkString(", ") +
          ". What it did not show was not tried, and is no failure."
    }
    val about =
      """Two sources of files, one of CSV and one of JSON, write one table of Bronze and one of
        |Silver between them, each run the command line in a process of its own, as a scheduler
        |starts them: each source runs into Bronze and then into Silver, again and again, while
        |a third process compacts both tables and the quarantines of Bronze, and deliveries keep
        |coming. Nothing makes one process meet another at any moment. It ran until it had shown
        |what it was to show, or until its time was up:""".stripMargin +
        s" ${ran.stopped}. " +
        """Then each source was drained, and what the processes left was read and held to the
          |verifier of the demo, the ledger of each source, and what the generator says each
          |table is to have.""".stripMargin
    def timesOf(all: Seq[Shown]): String =
      ("| What | Table | Times | At a moment that it chooses |" +: "|---|---|---|---|" +:
        all.map { shown =>
          s"| ${what(shown)} | `${shown.table}` | ${ran.shown.getOrElse(shown, 0)} | " +
            s"${ran.covered.getOrElse(shown, "")} |"
        }).mkString("\n")
    val left = ran.left.map { case (source, n) =>
      Setting(s"deliveries left for `$source`", n.toString)
    }
    val filesSaid =
      """- `processes/`: what each process wrote, `NNN-role.out` and `NNN-role.err`, its log in
        |  JSON among what its command printed for whoever runs it.
        |- `invocations.tsv`: each process, when it started and ended, and how.
        |- `runs.tsv`: each run, as the control plane has it.
        |- `tables/`: the commits of each table of the demo, as its log has them.""".stripMargin
    document(
      Title,
      verdict,
      about,
      "## What it was to show",
      "The demo shows what came of its processes as they ran. Each thing is shown besides by a " +
        "test, at a moment that the test chooses, named beside it: what a run of the demo did " +
        "not show is that test's.",
      timesOf(ran.asked),
      "## What it showed besides",
      "Said, and not asked: whether a compaction loses to a writer, and whether a run asks for " +
        "its lease in the moments that a compaction holds it, is what the processes make of it.",
      timesOf(ran.said),
      "## What is wrong",
      wrong(ran.wrong),
      "## The load",
      table(ran.load ++ left),
      "## What it was run with",
      table(ran.settings),
      "## The processes",
      processes(ran),
      "## The runs",
      runsTable(ran),
      "## The compactions",
      compactions(ran),
      "## Memory",
      ran.memory.fold("Not measured: this machine has no `/proc`.")(_.toString + "."),
      "## Environment",
      table(lakehouse.ingestion.it.stress.StressReport.environment),
      "## Files",
      filesSaid
    )
  }

  private def what(shown: Shown): String = shown match {
    case _: Shown.TwoSourcesAtOnce => "Runs of the two sources at one time"
    case _: Shown.CompactedBesideAWriter => "A compaction committed while a writer of it ran"
    case _: Shown.CompactedUnderLeases => "A compaction committed under the leases of its writers"
    case _: Shown.SkippedForACompaction => "A run of a writer skipped for a compaction (2)"
  }

  private def said(shown: Shown): String = s"${what(shown).toLowerCase} (`${shown.table}`)"

  private def wrong(all: Seq[Wrong]): String =
    if (all.isEmpty) "Nothing."
    else
      all
        .groupBy(_.where)
        .toSeq
        .sortBy(_._1)
        .map { case (where, found) =>
          val listed = found.take(MaxWrongOfOneKind).map(one => s"- ${one.what}")
          val more = Option.when(found.size > MaxWrongOfOneKind)(
            s"- and ${found.size - MaxWrongOfOneKind} more"
          )
          s"### $where\n\n${(listed ++ more).mkString("\n")}"
        }
        .mkString("\n\n")

  private def table(settings: Seq[Setting]): String =
    ("| Setting | Value | Why |" +: "|---|---|---|" +: settings.map { setting =>
      s"| ${setting.key} | ${setting.value} | ${setting.why} |"
    }).mkString("\n")

  private def minutes(duration: Duration): String = {
    val seconds = duration.getSeconds
    if (seconds < 60) s"$seconds s" else s"${seconds / 60} min ${seconds % 60} s"
  }

  private def endingOf(ending: Ending): String = ending match {
    case Ending.Exited(code) => code.toString
    case Ending.Killed => "killed"
  }

  private def processes(ran: Ran): String = {
    val Codes = Seq(Main.Exit.Ok, Main.Exit.SkippedLocked, Main.Exit.Transient)
    val rows = ran.facts.invocations.groupBy(_.role).toSeq.sortBy(_._1).map { case (role, all) =>
      def ended(code: Int) = all.count(_.ending == Ending.Exited(code))
      val others = all.count(i => !Codes.map(Ending.Exited).contains(i.ending))
      val longest = all.map(i => Duration.between(i.launched, i.ended)).max
      s"| $role | ${all.size} | ${Codes.map(ended).mkString(" | ")} | $others | ${minutes(longest)} |"
    }
    ("| Role | Processes | Ended in 0 | In 2 | In 3 | Otherwise | Longest |" +:
      "|---|---|---|---|---|---|---|" +: rows).mkString("\n")
  }

  private def runsTable(ran: Ran): String = {
    val statuses = Seq(
      RunStatus.Succeeded,
      RunStatus.SkippedLocked,
      RunStatus.Failed,
      RunStatus.Abandoned
    )
    val rows = ran.facts.runs
      .groupBy(run => (run.source.value, run.layer.name, run.kind.name))
      .toSeq
      .sortBy(_._1)
      .map { case ((source, layer, kind), all) =>
        val conflicts = all.map(_.writeConflicts).sum
        s"| `$source` | $layer | $kind | ${all.size} | " +
          statuses.map(status => all.count(_.status == status)).mkString(" | ") +
          s" | $conflicts |"
      }
    ("| Source | Layer | Kind | Runs | Succeeded | Skipped | Failed | Abandoned | Write conflicts |" +:
      "|---|---|---|---|---|---|---|---|---|" +: rows).mkString("\n")
  }

  private def compactions(ran: Ran): String = {
    val all = ran.facts.runs.filter(_.kind == RunKind.Compact)
    val rows = all.groupBy(_.compaction.map(_.table).getOrElse("?")).toSeq.sortBy(_._1).map {
      case (table, ofIt) =>
        val committed = ofIt.count(_.compaction.exists(_.said.nonEmpty))
        val underLeases = ofIt.count(_.compaction.exists(_.underLeases.contains(true)))
        val skipped = ran.facts.runs.count(run => run.skippedFor.exists(ofIt.map(_.id).contains))
        s"| `$table` | ${ofIt.size} | $committed | $underLeases | $skipped |"
    }
    ("| Table | Compactions | Committed | Under the leases | Runs skipped for them |" +:
      "|---|---|---|---|---|" +: rows).mkString("\n")
  }

  private def offset(ran: Ran, at: Instant): String =
    f"${Duration.between(ran.started, at).toMillis / 1000.0}%.1f"

  private def invocations(ran: Ran): String =
    ("n\trole\tpid\tstarted_s\tended_s\tending\targs" +:
      ran.facts.invocations.zipWithIndex.map { case (i: Invocation, n) =>
        Seq(
          (n + 1).toString,
          i.role,
          i.pid.toString,
          offset(ran, i.launched),
          offset(ran, i.ended),
          endingOf(i.ending),
          i.args.mkString(" ")
        ).mkString("\t")
      }).mkString("", "\n", "\n")

  private def runs(ran: Ran): String =
    (("run_id\tsource\tlayer\tkind\tstatus\tfailure\tbatch\tstarted_s\tfinished_s\t" +
      "write_conflicts\tcompacted\tcommit\tunder_leases\tskipped_for\tinstance") +:
      ran.facts.runs.sortBy(_.started).map { (run: Run) =>
        Seq(
          run.id.toString,
          run.source.value,
          run.layer.name,
          run.kind.name,
          run.status.name,
          run.failure.fold("")(_.name),
          run.batch.fold("")(_.toString),
          offset(ran, run.started),
          run.finished.fold("")(offset(ran, _)),
          run.writeConflicts.toString,
          run.compaction.fold("")(_.table),
          run.compaction.flatMap(_.said).fold("")(_.toString),
          run.compaction.flatMap(_.underLeases).fold("")(_.toString),
          run.skippedFor.fold("")(_.toString),
          run.instance
        ).mkString("\t")
      }).mkString("", "\n", "\n")
}
