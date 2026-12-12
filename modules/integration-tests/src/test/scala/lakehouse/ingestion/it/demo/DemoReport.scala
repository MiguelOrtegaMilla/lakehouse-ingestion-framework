package lakehouse.ingestion.it.demo

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.control.{RunKind, RunStatus}
import lakehouse.ingestion.it.demo.DemoLauncher.{Kill, Memory}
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
 *
 * Each process that its plan of kills was to kill is said, killed or not: when, and what it was
 * doing, as the last line that the engine logged and its last run say it; and how to kill the
 * same again.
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
   * @param plan which processes it was to kill, and when; none, for a demo that killed none
   * @param kills each process that its plan was to kill, and what came of it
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
      left: Seq[(String, Int)],
      plan: Option[KillPlan],
      kills: Seq[Kill]
  ) {
    def notShown: Seq[Shown] = asked.filterNot(shown.contains)

    /** The processes that it killed: those of its plan that had not ended first. */
    def killed: Seq[Kill] = kills.filter(_.killed.nonEmpty)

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
    Files.write(home.resolve("kills.tsv"), killsTsv(ran).getBytes(UTF_8))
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
    val killedSaid = ran.killed.size match {
      case 0 => ""
      case 1 => " It killed 1 process with -9 on its way, and started it again (below)."
      case n => s" It killed $n processes with -9 on its way, and started each again (below)."
    }
    val verdict = (ran.verdict match {
      case Verdict.Correct =>
        s"**Correct.** Nothing is wrong, and it showed all it was to show, in $took."
      case Verdict.Incorrect =>
        val things = if (ran.wrong.size == 1) "thing is" else "things are"
        s"**Incorrect.** ${ran.wrong.size} $things wrong (below), in $took."
      case Verdict.Inconclusive =>
        s"**Inconclusive.** Nothing is wrong, but in $took it did not show " +
          ran.notShown.map(said).mkString(", ") +
          ". What it did not show was not tried, and is no failure."
    }) + killedSaid
    val about =
      """Two sources of files, one of CSV and one of JSON, write one table of Bronze and one of
        |Silver between them, each run the command line in a process of its own, as a scheduler
        |starts them: each source runs into Bronze and then into Silver, again and again, while
        |a third process compacts both tables and the quarantines of Bronze, and deliveries keep
        |coming. Nothing makes one process meet another at any moment.""".stripMargin +
        ran.plan.fold("")(_ =>
          " Now and then one of them is killed with -9, as its seed has it, and started again."
        ) +
        " It ran until it had shown what it was to show, or until its time was up: " +
        s"${ran.stopped}. " +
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
        |- `kills.tsv`: each process that its plan of kills was to kill, and what came of it.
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
      "## The processes it killed",
      killsSaid(ran),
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
      val killed = all.count(_.ending == Ending.Killed)
      val others = all.count(i => !(Ending.Killed +: Codes.map(Ending.Exited)).contains(i.ending))
      val longest = all.map(i => Duration.between(i.launched, i.ended)).max
      s"| $role | ${all.size} | ${Codes.map(ended).mkString(" | ")} | $killed | $others | " +
        s"${minutes(longest)} |"
    }
    ("| Role | Processes | Ended in 0 | In 2 | In 3 | Killed | Otherwise | Longest |" +:
      "|---|---|---|---|---|---|---|---|" +: rows).mkString("\n")
  }

  /** What may be in a cell of a table of Markdown: no bar that ends it, and no line feed. */
  private def cell(text: String): String = text.replace("|", "\\|").replaceAll("\\s+", " ")

  /** The last run that a process of the plan of kills made, as the control plane has it. */
  private def lastRunOf(ran: Ran, kill: Kill): Option[Run] =
    ran.facts.invocations
      .find(i => i.pid == kill.pid && i.launched == kill.launched)
      .flatMap(MultiInstanceVerifier.madeBy(ran.facts, _).lastOption)

  private def killsSaid(ran: Ran): String = ran.plan.fold("None: it was given no plan of kills.") {
    plan =>
      val about =
        s"Each process of a role is killed with -9 as the seed has it (`KillPlan`): one in " +
          s"${plan.oneIn} on average, ${plan.from.toSeconds} to ${plan.to.toSeconds} s after it " +
          "was started, where it has not ended by then; and it is started again at once, as a " +
          "scheduler retries a job that died. The same seed kills the same processes: the same " +
          "try of the same step of the same round of each role, as long after its start. Where " +
          "in the engine that falls is of the speed of the machine, and is said here: the last " +
          "line that the engine logged before it was killed, and its last run, as the control " +
          "plane has it " +
          "once the demo is over. A process killed at a point of the engine that a test " +
          "chooses is `KilledRunSpec`'s, `KilledSilverRunSpec`'s and `KilledCompactionSpec`'s " +
          "(the workflow *Kill at every point*)."
      val again =
        s"To kill the same again, with the same deliveries: `DEMO_SEED=${plan.seed} " +
          s"scripts/demo-engine.sh`, or the workflow with the seed ${plan.seed}."
      val rows = ran.kills.map { kill =>
        val at = kill.killed.fold(s"no: it had ended, in ${kill.endedFirst.fold("?")(_.toString)}")(
          killed => s"${minutes(Duration.between(ran.started, killed))} into the demo"
        )
        val doing = kill.killed.fold("")(_ => kill.doing.getOrElse("nothing yet"))
        val run = kill.killed.fold("") { _ =>
          lastRunOf(ran, kill).fold("none: it had made no run") { run =>
            s"`${run.id}`, ${run.kind.name} into ${run.layer.name}" +
              run.batch.fold("")(batch => s", batch $batch") + s": ${run.status.name}"
          }
        }
        val planned = kill.planned
        s"| `${kill.name}` (${kill.pid}) | ${cell(kill.role)} | ${planned.round}, " +
          s"${planned.step}, ${planned.attempt} | ${kill.after.toSeconds} s | $at | " +
          s"${cell(doing)} | ${cell(run)} |"
      }
      val table =
        if (rows.isEmpty) "No process that the plan kills was started in the time that it ran."
        else
          (("| Process | Role | Round, step, try | After | Killed | The engine's last line | " +
            "Its last run |") +: "|---|---|---|---|---|---|---|" +: rows).mkString("\n")
      Seq(about, again, table).mkString("\n\n")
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

  private def killsTsv(ran: Ran): String =
    (("role\tround\tstep\ttry\tafter_s\tprocess\tpid\tstarted_s\tkilled_s\tended_first\t" +
      "last_log_line") +:
      ran.kills.map { kill =>
        Seq(
          kill.planned.role,
          kill.planned.round.toString,
          kill.planned.step.toString,
          kill.planned.attempt.toString,
          kill.after.toSeconds.toString,
          kill.name,
          kill.pid.toString,
          offset(ran, kill.launched),
          kill.killed.fold("")(offset(ran, _)),
          kill.endedFirst.fold("")(_.toString),
          kill.doing.fold("")(_.replaceAll("\\s+", " "))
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
