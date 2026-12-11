package lakehouse.ingestion.it.demo

import java.time.Instant

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{FailureClass, Layer, RunId, RunKind, RunStatus}

/**
 * Holds the demo of several processes of the engine (discovery §17, P11.9) to what they did,
 * once every process has ended: invocations of `run` and of `compact`, each in a process of its
 * own, on tables of Bronze and of Silver that they share, with nothing to make one meet another
 * at any moment.
 *
 * What each sequence of a source leaves is the ledger's (`IngestionLedger`), and what a table is
 * to have of its source is the generator's: both are asked apart. This asks what neither can,
 * since each sees one sequence or one table's rows: whether the log of each table, the registry
 * of the LogStore, the control plane, its views and what each process said agree with each
 * other, whoever wrote what, and in whatever order.
 *
 *  - '''The log of each table''' is read as files, and not through Delta: its versions are
 *    there from 0 with none missing, each has a complete entry in the registry and each entry
 *    its file, and each commit says a run that the control plane has, the same that the
 *    registry took the version under, of a sequence that writes the table or a compaction of
 *    it. A compaction commits an `OPTIMIZE` that changes no data, and nothing else commits one.
 *  - '''What a compaction did''' is in its row, or in what the next compaction of its table
 *    found of it (ADR-0033 §6), and in the view of the compactions: the three say the commit
 *    that the log has of it, or none where the log has none.
 *  - '''A compaction keeps the rows''': its table has the same rows on each side of its commit,
 *    as many times each.
 *  - '''What each process said''' is what the control plane has: the runs that a process said
 *    are those whose instance it is, each ended as the process said, and the process ended in
 *    the code of its last run, which is one that the demo expects (`Admitted`). Every run of
 *    the control plane is of a process of the demo, and none is still running.
 *
 * A process killed with -9 is held to what the verifier of the stress runs holds a killed writer
 * to (P2b): what it had in flight may have been done or not. Here that is its last run, which it
 * may not have said; and whatever that run did is the ledger's to hold, and the log's.
 *
 * What the demo is to have shown is asked apart from what is wrong (`shown`): a demo in which
 * two sources never wrote a table at one time, or no compaction committed while a writer of its
 * table ran, has shown nothing, and says so, without being wrong.
 *
 * It is plain data and pure functions, so that every rule is tested on facts made by hand
 * (`MultiInstanceVerifierSpec`): a check that cannot fail proves nothing.
 */
object MultiInstanceVerifier {

  /**
   * A commit of a table, as its file says, read without Delta.
   *
   * @param run the run that the commit says that it is of (`CommitMetadata`); none, for a
   *   commit that says none
   * @param operation the operation of its `commitInfo`
   * @param changesData whether it adds or removes a file as a change of data: it does not where
   *   it writes the same rows again, as a compaction does, or changes the table and no row of it
   */
  final case class Commit(
      version: Long,
      run: Option[RunId],
      operation: Option[String],
      changesData: Boolean
  )

  /** An entry of the registry of the LogStore, read with plain SQL. */
  final case class Entry(version: Long, complete: Boolean, run: Option[RunId])

  /** A sequence that writes a table: the runs of a source into a layer. */
  final case class Writer(source: SourceId, layer: Layer)

  /**
   * A table of the lake, as its log, the registry and the configuration say.
   *
   * @param name as the configuration names it, relative to the lake: as a compaction says the
   *   table that it compacted
   * @param versions every version that has a commit file, whether it reads as a commit or not
   * @param commits the files that read as commits
   * @param registeredAt the version that the registry registered the table at; none, for a
   *   table that it does not know
   * @param taint why the registry refuses the writes of the table, where it does
   * @param entries every entry of the registry for the table
   * @param writers the sequences whose data, quarantine or staging the table is, by the
   *   configuration
   */
  final case class Table(
      name: String,
      versions: Seq[Long],
      commits: Seq[Commit],
      registeredAt: Option[Long],
      entries: Seq[Entry],
      writers: Set[Writer],
      taint: Option[String] = None
  )

  /** What the view of the compactions says of the commit of one (`observability.compactions`). */
  sealed trait Viewed

  object Viewed {
    final case class Yes(version: Long) extends Viewed
    case object No extends Viewed
    case object Unknown extends Viewed
  }

  /**
   * What a run of the kind `compact` says it did.
   *
   * @param table the table that it compacted, by its name
   * @param said the version of its commit, as its row says it or, where that says none, what the
   *   next compaction of its table found of it; none, where neither says a commit
   * @param underLeases whether it compacted under the leases of the writers of its table, where
   *   it says what it did
   * @param viewed what the view of the compactions says of its commit
   */
  final case class Compaction(
      table: String,
      said: Option[Long],
      underLeases: Option[Boolean],
      viewed: Viewed
  )

  /**
   * A run, as the control plane has it.
   *
   * @param failure the class of its failure, for one that failed
   * @param instance the process that ran it, as the run recorded it: host, pid and when its JVM
   *   started (`InstanceId`)
   * @param started by the clock of the control plane, as every moment of a run
   * @param compaction what it compacted, for a run of the kind `compact`
   * @param skippedFor the run that held the lease that it asked for, or the compaction that
   *   waited for it, for one that was skipped
   */
  final case class Run(
      id: RunId,
      source: SourceId,
      layer: Layer,
      kind: RunKind,
      status: RunStatus,
      instance: String,
      started: Instant,
      finished: Option[Instant],
      failure: Option[FailureClass] = None,
      compaction: Option[Compaction] = None,
      skippedFor: Option[RunId] = None,
      writeConflicts: Int = 0
  )

  /**
   * The rows of a table on each side of the commit of a compaction, at `version - 1` and at
   * `version`: each row as a text, with every column of it, and how many times the table has
   * it.
   */
  final case class Kept(
      table: String,
      version: Long,
      before: Map[String, Long],
      after: Map[String, Long]
  )

  /** How a process of the demo ended. */
  sealed trait Ending

  object Ending {
    final case class Exited(code: Int) extends Ending
    case object Killed extends Ending
  }

  /**
   * A command that the demo started in a process of its own, as its launcher wrote it down.
   *
   * @param role what the process was started for: the runs of a source into a layer, or the
   *   compactions of a table
   * @param launched when the process was started, by the clock of this machine
   * @param ended when it was seen to have ended, by the same clock
   * @param lines what it wrote, on either of its outputs
   */
  final case class Invocation(
      role: String,
      args: Seq[String],
      pid: Long,
      launched: Instant,
      ended: Instant,
      ending: Ending,
      lines: Seq[String]
  )

  /**
   * What the verifier is given, once every process of the demo has ended.
   *
   * @param tables every table of the lake
   * @param runs every run of the control plane
   * @param kept the rows on each side of each commit of a compaction
   * @param invocations every process that the demo started
   */
  final case class Facts(
      tables: Seq[Table],
      runs: Seq[Run],
      kept: Seq[Kept],
      invocations: Seq[Invocation]
  )

  sealed abstract class Rule(val name: String) {
    override def toString: String = name
  }

  object Rule {
    case object TableNotRegistered extends Rule("TableNotRegistered")
    case object TaintedTable extends Rule("TaintedTable")
    case object VersionMissing extends Rule("VersionMissing")
    case object UnreadableCommit extends Rule("UnreadableCommit")
    case object CommitWithoutEntry extends Rule("CommitWithoutEntry")
    case object EntryWithoutCommit extends Rule("EntryWithoutCommit")
    case object UnfinishedEntry extends Rule("UnfinishedEntry")
    case object CommitOfNoRun extends Rule("CommitOfNoRun")
    case object RunsDisagree extends Rule("RunsDisagree")
    case object NotAWriterOfTheTable extends Rule("NotAWriterOfTheTable")
    case object CommitNotOfItsKind extends Rule("CommitNotOfItsKind")
    case object CompactedTwice extends Rule("CompactedTwice")
    case object CompactionNotAsSaid extends Rule("CompactionNotAsSaid")
    case object CompactionUnknown extends Rule("CompactionUnknown")
    case object ViewNotAsTheLog extends Rule("ViewNotAsTheLog")
    case object RowsChangedByCompaction extends Rule("RowsChangedByCompaction")
    case object RowsNotCompared extends Rule("RowsNotCompared")
    case object RunOfNoInvocation extends Rule("RunOfNoInvocation")
    case object MadeNotSaid extends Rule("MadeNotSaid")
    case object SaidNotMade extends Rule("SaidNotMade")
    case object SaidNotAsEnded extends Rule("SaidNotAsEnded")
    case object ExitNotOfItsLastRun extends Rule("ExitNotOfItsLastRun")
    case object ExitNotAdmitted extends Rule("ExitNotAdmitted")
    case object StillRunning extends Rule("StillRunning")
  }

  final case class Violation(rule: Rule, message: String) {
    override def toString: String = s"$rule: $message"
  }

  /**
   * The codes that a process of the demo may end in (discovery §14.1): 0, it did what it was
   * asked, or found nothing to do; 2, a lease that it asked for was another run's, or a
   * compaction waited for it; 3, a failure that passes, such as conflicts beyond the budget of
   * the retries, a compaction that waited for the leases of its writers for longer than it may,
   * or a lease lost. Any other is a defect: the demo makes no configuration that the engine
   * refuses (4), no source beyond its threshold of rejected records (5), and nothing that the
   * engine does not classify (70).
   */
  val Admitted: Set[Int] = Set(Main.Exit.Ok, Main.Exit.SkippedLocked, Main.Exit.Transient)

  /**
   * How far apart the clock of this machine and the start of a JVM may be said to be, where a
   * pid was had by two processes: the start that a run records is that of its JVM, which comes
   * after the process was started, and the clock of a machine may be stepped meanwhile.
   */
  val StartedWithin: FiniteDuration = 5.seconds

  /** Every way in which the facts disagree; none, for a demo that did what it should. */
  def check(facts: Facts): Seq[Violation] =
    logs(facts) ++ compactions(facts) ++ rows(facts) ++ invocations(facts) ++ running(facts)

  // -----------------------------------------------------------------------------------------------
  // The log of each table
  // -----------------------------------------------------------------------------------------------

  private def logs(facts: Facts): Seq[Violation] = {
    val runs = facts.runs.map(run => run.id -> run).toMap
    facts.tables.sortBy(_.name).flatMap { table =>
      registry(table) ++ table.commits.sortBy(_.version).flatMap(commit(table, runs, _))
    }
  }

  private def registry(table: Table): Seq[Violation] = {
    val name = table.name
    val entries = table.entries.map(entry => entry.version -> entry).toMap
    val inLog = table.versions.toSet
    val readable = table.commits.map(_.version).toSet
    val missing = table.versions.maxOption.toSeq.flatMap(last => (0L to last).filterNot(inLog))

    val registration = table.registeredAt match {
      case None =>
        Seq(Violation(Rule.TableNotRegistered, s"the registry has no registration of $name"))
      case Some(at) =>
        // Versions up to the one that a table was registered at were made before it was
        // coordinated.
        table.versions.sorted.collect {
          case version if version > at && !entries.contains(version) =>
            Violation(
              Rule.CommitWithoutEntry,
              s"version $version of $name is in its log, and has no entry in the registry"
            )
        }
    }

    Option
      .when(missing.nonEmpty)(
        Violation(
          Rule.VersionMissing,
          s"$name has no commit file of the versions ${missing.mkString(", ")}"
        )
      )
      .toSeq ++
      table.versions.sorted.filterNot(readable).map { version =>
        Violation(Rule.UnreadableCommit, s"the file of version $version of $name is no commit")
      } ++
      table.taint.map(why => Violation(Rule.TaintedTable, s"the registry refuses $name: $why")) ++
      registration ++
      table.entries.sortBy(_.version).flatMap { entry =>
        if (!entry.complete)
          Some(
            Violation(
              Rule.UnfinishedEntry,
              s"the entry of version ${entry.version} of $name is not complete"
            )
          )
        else
          Option.when(!inLog(entry.version))(
            Violation(
              Rule.EntryWithoutCommit,
              s"version ${entry.version} of $name has a complete entry, and no commit file"
            )
          )
      }
  }

  private val Optimize = "OPTIMIZE"

  private def commit(table: Table, runs: Map[RunId, Run], commit: Commit): Seq[Violation] = {
    val at = s"version ${commit.version} of ${table.name}"
    val entry = table.entries.find(_.version == commit.version)
    val disagree = entry.filter(_.run != commit.run).map { entry =>
      Violation(
        Rule.RunsDisagree,
        s"$at says the run ${said(commit.run)}, and the registry took it under " +
          said(entry.run)
      )
    }
    disagree.toSeq ++ (commit.run match {
      case None =>
        Seq(Violation(Rule.CommitOfNoRun, s"$at says no run"))
      case Some(id) =>
        runs.get(id) match {
          case None =>
            Seq(
              Violation(
                Rule.CommitOfNoRun,
                s"$at says the run $id, which the control plane does not have"
              )
            )
          case Some(run) =>
            val compacts = run.kind == RunKind.Compact
            val writes =
              if (compacts) run.compaction.exists(_.table == table.name)
              else table.writers(Writer(run.source, run.layer))
            val optimizes = commit.operation.contains(Optimize)
            val ofItsKind =
              if (compacts) optimizes && !commit.changesData else !optimizes
            val operation = commit.operation.getOrElse("no operation")
            val changes = if (commit.changesData) "which changes data" else "which changes none"
            Option
              .when(!writes)(
                Violation(
                  Rule.NotAWriterOfTheTable,
                  s"$at is of the run $id, ${of(run)}, which does not write ${table.name}"
                )
              )
              .toSeq ++
              Option.when(!ofItsKind)(
                Violation(
                  Rule.CommitNotOfItsKind,
                  s"$at is of the run $id, ${of(run)}, and is $operation, $changes"
                )
              )
        }
    })
  }

  private def said(run: Option[RunId]): String = run.fold("of none")(id => s"$id")

  private def of(run: Run): String =
    if (run.kind == RunKind.Compact)
      s"a compaction of ${run.compaction.fold("no table")(_.table)}"
    else s"a run of ${run.source} into ${run.layer}"

  // -----------------------------------------------------------------------------------------------
  // What a compaction did, as it says and as the views say
  // -----------------------------------------------------------------------------------------------

  /** The versions of `table` whose commit is of `run`. */
  private def commitsOf(facts: Facts, table: String, run: RunId): Seq[Long] =
    facts.tables
      .filter(_.name == table)
      .flatMap(_.commits)
      .filter(_.run.contains(run))
      .map(_.version)
      .sorted

  private def compactions(facts: Facts): Seq[Violation] =
    facts.runs.sortBy(_.started).flatMap { run =>
      run.compaction.toSeq.flatMap { compaction =>
        val versions = commitsOf(facts, compaction.table, run.id)
        val inLog = versions.headOption
        val name = s"the compaction ${run.id} of ${compaction.table}"
        def log = inLog.fold("the log has no commit of it")(v => s"the log has its commit at $v")

        val twice = Option.when(versions.size > 1)(
          Violation(Rule.CompactedTwice, s"$name is in its log at ${versions.mkString(", ")}")
        )
        val asSaid = Option.when(compaction.said != inLog)(
          Violation(
            Rule.CompactionNotAsSaid,
            s"$name says ${compaction.said.fold("no commit")(v => s"a commit at $v")}, and $log"
          )
        )
        val viewed = compaction.viewed match {
          case Viewed.Unknown =>
            Some(
              Violation(
                Rule.CompactionUnknown,
                s"the view of the compactions does not know whether $name committed, once " +
                  s"every process has ended: $log"
              )
            )
          case Viewed.Yes(version) if !inLog.contains(version) =>
            Some(
              Violation(
                Rule.ViewNotAsTheLog,
                s"the view of the compactions says that $name committed at $version, and $log"
              )
            )
          case Viewed.No if inLog.nonEmpty =>
            Some(
              Violation(
                Rule.ViewNotAsTheLog,
                s"the view of the compactions says that $name committed nothing, and $log"
              )
            )
          case _ => None
        }
        twice.toSeq ++ asSaid ++ viewed
      }
    }

  // -----------------------------------------------------------------------------------------------
  // The rows on each side of a compaction
  // -----------------------------------------------------------------------------------------------

  private def rows(facts: Facts): Seq[Violation] = {
    val compactions = facts.runs.filter(_.kind == RunKind.Compact).map(_.id).toSet
    val compared = facts.kept.map(kept => kept.table -> kept.version).toSet
    val notCompared = for {
      table <- facts.tables.sortBy(_.name)
      commit <- table.commits.sortBy(_.version)
      if commit.run.exists(compactions) && !compared((table.name, commit.version))
    } yield Violation(
      Rule.RowsNotCompared,
      s"version ${commit.version} of ${table.name} is of a compaction, and its rows were not " +
        "compared with those of the version before it"
    )
    notCompared ++ facts.kept.sortBy(kept => (kept.table, kept.version)).flatMap { kept =>
      val lost = difference(kept.before, kept.after)
      val made = difference(kept.after, kept.before)
      Option.when(lost.nonEmpty || made.nonEmpty)(
        Violation(
          Rule.RowsChangedByCompaction,
          s"the compaction at version ${kept.version} of ${kept.table} changed its rows: " +
            s"${lost.values.sum} of version ${kept.version - 1} are not at ${kept.version}, " +
            s"and ${made.values.sum} at ${kept.version} were not at ${kept.version - 1}" +
            lost.keys.minOption.fold("")(row => s"; one that is gone: $row") +
            made.keys.minOption.fold("")(row => s"; one that is new: $row")
        )
      )
    }
  }

  /** What `one` has more times than `other`, row by row. */
  private def difference(one: Map[String, Long], other: Map[String, Long]): Map[String, Long] =
    one.flatMap { case (row, times) =>
      val more = times - other.getOrElse(row, 0L)
      Option.when(more > 0)(row -> more)
    }

  // -----------------------------------------------------------------------------------------------
  // What each process said, and the code it ended in
  // -----------------------------------------------------------------------------------------------

  /** How a line of a process says that one of its runs ended. */
  sealed private trait Said

  private object Said {
    case object Ended extends Said
    case object Skipped extends Said
    final case class Failed(failure: Option[String]) extends Said
  }

  // A line of a command that is of a run starts with the run, after "error: " or "warning: "
  // where it says so: what the command did, said once a run has ended. A line of the log is an
  // object of JSON, and never starts so.
  private val OfARun =
    """^(?:(error|warning): )?[Tt]he run ([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}) (.*)$""".r
  private val SkippedLine = """^(?:of \S+ )?was skipped: .*""".r
  private val FailedLine = """^(?:of \S+ )?failed \(([a-z]+)\):.*""".r

  /** The runs that the lines of a process say, each with how it ended, in the order said. */
  private def saidBy(invocation: Invocation): Seq[(RunId, Said)] = {
    val lines = invocation.lines.flatMap {
      case OfARun(prefix, id, rest) =>
        RunId.parse(id).toOption.map { run =>
          val said =
            if (prefix == "error") rest match {
              case FailedLine(failure) => Said.Failed(Some(failure))
              case _ => Said.Failed(None)
            }
            else
              rest match {
                case SkippedLine() => Said.Skipped
                case _ => Said.Ended
              }
          run -> said
        }
      case _ => None
    }
    // A run may be said by several lines, as one that skipped files is: an error among them is
    // how it ended.
    lines.map(_._1).distinct.map { run =>
      val all = lines.collect { case (`run`, said) => said }
      run -> all.collectFirst { case failed: Said.Failed => failed }.getOrElse(all.last)
    }
  }

  /** The pid and the start of the JVM that an instance is of (`InstanceId`). */
  private def processOf(instance: String): Option[(Long, Long)] =
    instance.split(':').toList.reverse match {
      case millis :: pid :: _ => for (p <- pid.toLongOption; m <- millis.toLongOption) yield (p, m)
      case _ => None
    }

  /**
   * The invocation that a run is of: the one with its pid, or, where two had it one after the
   * other, the one that was alive when the JVM of the run started.
   */
  private def invocationOf(facts: Facts, run: Run): Option[Invocation] =
    processOf(run.instance).flatMap { case (pid, started) =>
      facts.invocations.filter(_.pid == pid) match {
        case Seq(one) => Some(one)
        case several =>
          val margin = StartedWithin.toMillis
          several.find { invocation =>
            invocation.launched.toEpochMilli - margin <= started &&
            started <= invocation.ended.toEpochMilli + margin
          }
      }
    }

  /** The code of a process whose last run is `run` (discovery §14.1); none, for one running. */
  private def codeOf(run: Run): Option[Int] = run.status match {
    case RunStatus.Succeeded => Some(Main.Exit.Ok)
    case RunStatus.SkippedLocked => Some(Main.Exit.SkippedLocked)
    // A run that another marked ABANDONED, having taken its lease, finds that it lost it, and
    // fails as a transient failure.
    case RunStatus.Abandoned => Some(Main.Exit.Transient)
    case RunStatus.Failed =>
      run.failure.map {
        case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
        case FailureClass.Permanent => Main.Exit.Permanent
        case FailureClass.Data => Main.Exit.DataThreshold
        case FailureClass.Internal => Main.Exit.Internal
      }
    case RunStatus.Running => None
  }

  private def asEnded(said: Said, run: Run): Boolean = (said, run.status) match {
    case (Said.Ended, RunStatus.Succeeded) => true
    case (Said.Skipped, RunStatus.SkippedLocked) => true
    case (Said.Failed(failure), RunStatus.Failed) =>
      failure.forall(name => run.failure.exists(_.name == name))
    // A run that lost its lease says that it failed, as a transient failure, and the run that
    // took the lease from it marked it ABANDONED.
    case (Said.Failed(failure), RunStatus.Abandoned) =>
      failure.forall(_ == FailureClass.Transient.name)
    case _ => false
  }

  private def describe(said: Said): String = said match {
    case Said.Ended => "ended well"
    case Said.Skipped => "was skipped"
    case Said.Failed(failure) => s"failed${failure.fold("")(f => s" ($f)")}"
  }

  private def ended(run: Run): String =
    run.status.name + run.failure.fold("")(failure => s" ($failure)")

  private def invocations(facts: Facts): Seq[Violation] = {
    val owner = facts.runs.map(run => run.id -> invocationOf(facts, run)).toMap
    val nobody = facts.runs.sortBy(_.started).collect {
      case run if owner(run.id).isEmpty =>
        Violation(
          Rule.RunOfNoInvocation,
          s"the run ${run.id}, ${of(run)}, is of the instance ${run.instance}, which is no " +
            "process of the demo"
        )
    }
    nobody ++ facts.invocations.sortBy(_.launched).flatMap { invocation =>
      val name = s"the process ${invocation.pid} (${invocation.role})"
      val made = facts.runs.filter(run => owner(run.id).contains(invocation)).sortBy(_.started)
      val said = saidBy(invocation)
      val saidRuns = said.map(_._1).toSet
      val madeRuns = made.map(run => run.id -> run).toMap

      val notMade = said.collect {
        case (run, _) if !madeRuns.contains(run) =>
          Violation(Rule.SaidNotMade, s"$name said the run $run, which is not one of its runs")
      }
      // A process killed with -9 may not have said the run that it had in flight: its last.
      val owed = invocation.ending match {
        case Ending.Killed => made.dropRight(1)
        case _: Ending.Exited => made
      }
      val notSaid = owed.collect {
        case run if !saidRuns(run.id) =>
          Violation(
            Rule.MadeNotSaid,
            s"$name made the run ${run.id}, ${of(run)}, and did not say it"
          )
      }
      val notAsEnded = said.collect {
        case (id, how) if madeRuns.get(id).exists(run => !asEnded(how, run)) =>
          Violation(
            Rule.SaidNotAsEnded,
            s"$name said that the run $id ${describe(how)}, and it is ${ended(madeRuns(id))}"
          )
      }
      val exit = invocation.ending match {
        case Ending.Killed => Nil
        case Ending.Exited(code) =>
          val ofItsLast = made.lastOption match {
            case None =>
              Some(Violation(Rule.ExitNotOfItsLastRun, s"$name made no run, and ended in $code"))
            case Some(last) =>
              Option.when(!codeOf(last).contains(code))(
                Violation(
                  Rule.ExitNotOfItsLastRun,
                  s"$name ended in $code, and its last run, ${last.id}, is ${ended(last)}"
                )
              )
          }
          ofItsLast.toSeq ++ Option.when(!Admitted(code))(
            Violation(
              Rule.ExitNotAdmitted,
              s"$name ended in $code, which no process of the demo is to end in"
            )
          )
      }
      notMade ++ notSaid ++ notAsEnded ++ exit
    }
  }

  private def running(facts: Facts): Seq[Violation] =
    facts.runs.sortBy(_.started).collect {
      case run if run.status == RunStatus.Running =>
        Violation(
          Rule.StillRunning,
          s"the run ${run.id}, ${of(run)}, is still running once every process has ended"
        )
    }

  // -----------------------------------------------------------------------------------------------
  // What the demo showed
  // -----------------------------------------------------------------------------------------------

  /** Something that the demo is to have shown, of one table. */
  sealed trait Shown {
    def table: String
  }

  object Shown {

    /** Runs of two sources that write the table, at one time. */
    final case class TwoSourcesAtOnce(table: String) extends Shown

    /** A compaction of the table that committed while a run of a writer of it ran. */
    final case class CompactedBesideAWriter(table: String) extends Shown

    /** A compaction of the table that committed under the leases of its writers. */
    final case class CompactedUnderLeases(table: String) extends Shown

    /** A run of a writer of the table that was skipped for a compaction of it. */
    final case class SkippedForACompaction(table: String) extends Shown
  }

  /** Whether two runs ran at one time, by the clock of the control plane. */
  private def atOnce(one: Run, other: Run): Boolean =
    one.started.isBefore(other.finished.getOrElse(Instant.MAX)) &&
      other.started.isBefore(one.finished.getOrElse(Instant.MAX))

  /** How many times the demo showed each thing, of each table; a thing not shown is not there. */
  def shown(facts: Facts): Map[Shown, Int] = {
    val byId = facts.runs.map(run => run.id -> run).toMap
    val counted = facts.tables.flatMap { table =>
      val writes = facts.runs.filter { run =>
        run.kind != RunKind.Compact && run.status != RunStatus.SkippedLocked &&
        table.writers(Writer(run.source, run.layer))
      }
      val compactions = facts.runs.filter(_.compaction.exists(_.table == table.name))
      val committed = compactions.filter(run => commitsOf(facts, table.name, run.id).nonEmpty)
      val together = for {
        (one, i) <- writes.zipWithIndex
        other <- writes.drop(i + 1)
        if one.source != other.source && atOnce(one, other)
      } yield ()
      val skipped = facts.runs.filter { run =>
        run.status == RunStatus.SkippedLocked && table.writers(Writer(run.source, run.layer)) &&
        run.skippedFor.flatMap(byId.get).exists(compactions.contains)
      }
      Seq(
        Shown.TwoSourcesAtOnce(table.name) -> together.size,
        Shown.CompactedBesideAWriter(table.name) ->
          committed.count(compaction => writes.exists(atOnce(_, compaction))),
        Shown.CompactedUnderLeases(table.name) ->
          committed.count(_.compaction.exists(_.underLeases.contains(true))),
        Shown.SkippedForACompaction(table.name) -> skipped.size
      )
    }
    counted.filter(_._2 > 0).toMap
  }

  /** What of `asked` the demo did not show. */
  def notShown(facts: Facts, asked: Seq[Shown]): Seq[Shown] = {
    val showed = shown(facts)
    asked.filterNot(showed.contains)
  }
}
