package lakehouse.ingestion.it.demo

import java.time.Instant

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{FailureClass, Layer, RunId, RunKind, RunStatus}
import lakehouse.ingestion.engine.control.StoredJson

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
 *  - '''What each process logged''' is what the control plane has: the runs whose lines a
 *    process logged are those whose instance it is, and each line of a run says the source, the
 *    layer and the batch that the run has; the log of each run ends with one line that says how
 *    it ended, which says what its row has; a run of a chain comes after runs that ended in 0
 *    alone, since a chain stops at any other; and the process ended in the code of its last run,
 *    which is one that the demo expects (`Admitted`). Every run of the control plane is of a
 *    process of the demo, and none is still running.
 *
 * What a process logged is read of the fields of its log that say what a line is of (`run_id`,
 * `source_id`, `layer`, `batch_seq`; discovery §15, P11.6), and of those of the line that ends
 * the log of a run (`event.outcome`, `run_status`, `error_class`; P11.10, `RunEnded`), and not
 * of what its command prints for whoever runs it, whose words are for a person and may change.
 * The code of a run, for the chain and for the code of its process, is the one that the line
 * that ends it says (§14.1), and the one that its row says where it has none. A run that did not
 * learn how its row ended says none, and its row may have ended in either way that it could:
 * the line says what the process knew, and the row what happened.
 *
 * A process killed with -9 is held to what the verifier of the stress runs holds a killed writer
 * to (P2b): what it had in flight may have been done or not. Here that is its last run, of which
 * it may have logged nothing, and the last line of its error output, which it may have left
 * half written; whatever that run did is the ledger's to hold, and the log's.
 *
 * Where the reader of the facts could not read something, it says why, and so does the rule that
 * it leaves broken: a commit file that is no commit, a table that Delta could not read to publish
 * what a writer left, the rows of a version that it could not read.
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
   * @param batches the sequences whose transaction the commit holds, by the id of each (`txn`):
   *   the commit of a batch holds that of its sequence, and no other commit holds any
   * @param controlPlane the control plane that the state of a sequence which the commit says is
   *   of (`CommitMetadata.State`, ADR-0037 §1); none, for a commit that says no state
   */
  final case class Commit(
      version: Long,
      run: Option[RunId],
      operation: Option[String],
      changesData: Boolean,
      batches: Seq[String] = Nil,
      controlPlane: Option[String] = None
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
   * @param unreadable why each commit file that does not read as a commit does not
   * @param notPublished why Delta could not read the table, where it could not: a reader of the
   *   table publishes a commit that a writer took and did not, and this one could not
   * @param ofRows whether it is the table of the rows of a source in a layer, whose commits of a
   *   batch say the state of its sequence; a quarantine and a staging say none
   */
  final case class Table(
      name: String,
      versions: Seq[Long],
      commits: Seq[Commit],
      registeredAt: Option[Long],
      entries: Seq[Entry],
      writers: Set[Writer],
      taint: Option[String] = None,
      unreadable: Map[Long, String] = Map.empty,
      notPublished: Option[String] = None,
      ofRows: Boolean = false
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
   * @param batch the batch that it planned or recovered, for one that has one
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
      writeConflicts: Int = 0,
      batch: Option[Long] = None
  )

  /** The rows of a table at two versions: each row as a text, and how many times it has it. */
  final case class Rows(before: Map[String, Long], after: Map[String, Long])

  /**
   * The rows of a table on each side of the commit of a compaction, at `version - 1` and at
   * `version`, with every column of each; or why they could not be read.
   */
  final case class Kept(table: String, version: Long, rows: Either[String, Rows])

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
   * @param errors its error output, line by line: the lines of its log, each an object of JSON,
   *   among what its command printed there for whoever runs it, which starts with no brace
   */
  final case class Invocation(
      role: String,
      args: Seq[String],
      pid: Long,
      launched: Instant,
      ended: Instant,
      ending: Ending,
      errors: Seq[String]
  )

  /**
   * What the verifier is given, once every process of the demo has ended.
   *
   * @param tables every table of the lake
   * @param runs every run of the control plane
   * @param kept the rows on each side of each commit of a compaction
   * @param invocations every process that the demo started
   * @param controlPlane the identity of the control plane of the demo (`control.control_plane`)
   */
  final case class Facts(
      tables: Seq[Table],
      runs: Seq[Run],
      kept: Seq[Kept],
      invocations: Seq[Invocation],
      controlPlane: String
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
    case object CommitWithoutItsState extends Rule("CommitWithoutItsState")
    case object StateOfAnotherControlPlane extends Rule("StateOfAnotherControlPlane")
    case object CompactedTwice extends Rule("CompactedTwice")
    case object CompactionNotAsSaid extends Rule("CompactionNotAsSaid")
    case object CompactionUnknown extends Rule("CompactionUnknown")
    case object ViewNotAsTheLog extends Rule("ViewNotAsTheLog")
    case object RowsChangedByCompaction extends Rule("RowsChangedByCompaction")
    case object RowsNotCompared extends Rule("RowsNotCompared")
    case object RunOfNoInvocation extends Rule("RunOfNoInvocation")
    case object UnreadableLogLine extends Rule("UnreadableLogLine")
    case object MadeNotLogged extends Rule("MadeNotLogged")
    case object LoggedNotMade extends Rule("LoggedNotMade")
    case object LoggedNotAsItsRun extends Rule("LoggedNotAsItsRun")
    case object EndNotLogged extends Rule("EndNotLogged")
    case object EndLoggedTwice extends Rule("EndLoggedTwice")
    case object EndedNotAsLogged extends Rule("EndedNotAsLogged")
    case object ChainNotStopped extends Rule("ChainNotStopped")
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
      registry(table) ++ table.commits.sortBy(_.version).flatMap { written =>
        commit(table, runs, written) ++ state(table, facts.controlPlane, written)
      }
    }
  }

  /**
   * The state that a commit says (ADR-0037 §1): the commit of a batch, in the table of the rows
   * of its source, says the state of its sequence, and every state that a commit says is of the
   * one control plane of the demo. Whether it is the state of its plan is asked by the ledger of
   * each source.
   */
  private def state(table: Table, controlPlane: String, commit: Commit): Seq[Violation] = {
    val at = s"version ${commit.version} of ${table.name}"
    Option
      .when(table.ofRows && commit.batches.nonEmpty && commit.controlPlane.isEmpty)(
        Violation(
          Rule.CommitWithoutItsState,
          s"$at holds the batch of ${commit.batches.mkString(", ")}, and says no state of " +
            "its sequence"
        )
      )
      .toSeq ++
      commit.controlPlane.filter(_ != controlPlane).map { another =>
        Violation(
          Rule.StateOfAnotherControlPlane,
          s"$at says a state of the control plane $another, and that of the demo is " +
            controlPlane
        )
      }
  }

  private def registry(table: Table): Seq[Violation] = {
    val name = table.name
    val entries = table.entries.map(entry => entry.version -> entry).toMap
    val inLog = table.versions.toSet
    val readable = table.commits.map(_.version).toSet
    val missing = table.versions.maxOption.toSeq.flatMap(last => (0L to last).filterNot(inLog))
    // What an entry left by a writer is waiting for, where no reader could publish it.
    val unpublished = table.notPublished.fold("")(why => s": Delta could not read $name, $why")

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
        Violation(
          Rule.UnreadableCommit,
          s"the file of version $version of $name is no commit: " +
            table.unreadable.getOrElse(version, "the reader of the facts did not read it")
        )
      } ++
      table.taint.map(why => Violation(Rule.TaintedTable, s"the registry refuses $name: $why")) ++
      registration ++
      table.entries.sortBy(_.version).flatMap { entry =>
        if (!entry.complete)
          Some(
            Violation(
              Rule.UnfinishedEntry,
              s"the entry of version ${entry.version} of $name is not complete$unpublished"
            )
          )
        else
          Option.when(!inLog(entry.version))(
            Violation(
              Rule.EntryWithoutCommit,
              s"version ${entry.version} of $name has a complete entry, and no commit file" +
                unpublished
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
    val kept = facts.kept.map(kept => (kept.table, kept.version) -> kept.rows).toMap
    def notCompared(table: String, version: Long, why: String) =
      Violation(
        Rule.RowsNotCompared,
        s"version $version of $table is of a compaction, and its rows were not compared with " +
          s"those of the version before it: $why"
      )
    val unread = for {
      table <- facts.tables.sortBy(_.name)
      commit <- table.commits.sortBy(_.version)
      if commit.run.exists(compactions)
      why <- kept.get((table.name, commit.version)) match {
        case None => Some("the reader of the facts did not read them")
        case Some(Left(why)) => Some(why)
        case Some(Right(_)) => None
      }
    } yield notCompared(table.name, commit.version, why)
    unread ++ facts.kept.sortBy(kept => (kept.table, kept.version)).flatMap { kept =>
      kept.rows.toOption.flatMap { rows =>
        val lost = difference(rows.before, rows.after)
        val made = difference(rows.after, rows.before)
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
  }

  /** What `one` has more times than `other`, row by row. */
  private def difference(one: Map[String, Long], other: Map[String, Long]): Map[String, Long] =
    one.flatMap { case (row, times) =>
      val more = times - other.getOrElse(row, 0L)
      Option.when(more > 0)(row -> more)
    }

  // -----------------------------------------------------------------------------------------------
  // What each process logged, and the code it ended in
  // -----------------------------------------------------------------------------------------------

  /**
   * A line of the log of a process that is of a run: what its fields say it is of, as the log
   * writes them, each a text (`log-layout.json` of the command line).
   */
  final private case class Logged(
      run: RunId,
      source: Option[String],
      layer: Option[String],
      batch: Option[String],
      ended: Option[Ended] = None
  )

  /**
   * What the line that ends the log of a run says of how it ended (`RunEnded`): `event.outcome`
   * of ECS, the status of the row of the run as the run learned it, and the class of its failure.
   */
  final private case class Ended(outcome: String, status: Option[String], failure: Option[String]) {
    override def toString: String =
      outcome + status.fold(", with no status of its row")(status => s", $status") +
        failure.fold("")(failure => s" ($failure)")
  }

  /** The fields of a line of the log that say what it is of (discovery §15, P11.6). */
  private val RunField = "run_id"
  private val SourceField = "source_id"
  private val LayerField = "layer"
  private val BatchField = "batch_seq"

  /** The fields of the line that ends the log of a run (P11.10, `RunEnded`). */
  private val OutcomeField = "event.outcome"
  private val StatusField = "run_status"
  private val ErrorClassField = "error_class"
  private val Outcomes = Set("success", "failure", "unknown")

  /**
   * The lines of the log of a process that are of a run, in the order it wrote them, and those
   * that start as a line of its log and cannot be read as one, each by its number and why. What
   * its command printed for whoever runs it starts with no brace, and is no line of its log; a
   * line of its log with no run is of the command, or of a thread of Spark's own.
   */
  private def loggedBy(invocation: Invocation): (Seq[Logged], Seq[(Int, String)]) = {
    val lines = invocation.errors.zipWithIndex.filter(_._1.startsWith("{"))
    // The last line of a process killed with -9 may be half written.
    val cut = invocation.ending match {
      case Ending.Killed => invocation.errors.indices.lastOption
      case _: Ending.Exited => None
    }
    val read = lines.map { case (line, at) =>
      at -> StoredJson.parse(line).flatMap { json =>
        def text(field: String): Either[String, Option[String]] =
          // `event.outcome` is the field `outcome` of the object `event`, as ECS has it.
          field.split('.').foldLeft[io.circe.ACursor](json.hcursor)(_.downField(_)).focus match {
            case None => Right(None)
            case Some(value) =>
              value.asString.map(Some(_)).toRight(s"its field $field is no text: ${value.noSpaces}")
          }
        for {
          run <- text(RunField)
          source <- text(SourceField)
          layer <- text(LayerField)
          batch <- text(BatchField)
          outcome <- text(OutcomeField)
          status <- text(StatusField)
          failure <- text(ErrorClassField)
          ended <- (outcome, status, failure) match {
            case (None, None, None) => Right(None)
            case (Some(said), _, _) if Outcomes(said) => Right(Some(Ended(said, status, failure)))
            case (Some(said), _, _) => Left(s"its field $OutcomeField is $said, no outcome of ECS")
            case _ => Left(s"it says how a run ended, and has no field $OutcomeField")
          }
          logged <- run.fold[Either[String, Option[Logged]]](Right(None)) { id =>
            RunId
              .parse(id)
              .left
              .map(why => s"its field $RunField is no run: $why")
              .map(run => Some(Logged(run, source, layer, batch, ended)))
          }
        } yield logged
      }
    }
    val logged = read.collect { case (_, Right(Some(line))) => line }
    val unreadable = read.collect { case (at, Left(why)) if !cut.contains(at) => (at + 1) -> why }
    (logged, unreadable)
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

  /** The runs that a process of the demo made, as the control plane has them, by their start. */
  def madeBy(facts: Facts, invocation: Invocation): Seq[Run] =
    facts.runs.filter(run => invocationOf(facts, run).contains(invocation)).sortBy(_.started)

  /** The code of a process whose last run is `run` (discovery §14.1); none, for one running. */
  private def codeOf(run: Run): Option[Int] = run.status match {
    case RunStatus.Succeeded => Some(Main.Exit.Ok)
    case RunStatus.SkippedLocked => Some(Main.Exit.SkippedLocked)
    // A run that another marked ABANDONED, having taken its lease, finds that it lost it, and
    // fails as a transient failure.
    case RunStatus.Abandoned => Some(Main.Exit.Transient)
    case RunStatus.Failed => run.failure.map(codeOf)
    case RunStatus.Running => None
  }

  /** The code of a run that failed with `failure` (§14.1). */
  private def codeOf(failure: FailureClass): Int = failure match {
    case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
    case FailureClass.Permanent => Main.Exit.Permanent
    case FailureClass.Data => Main.Exit.DataThreshold
    case FailureClass.Internal => Main.Exit.Internal
  }

  /** The code of a run as the line that ends its log says how it ended (§14.1). */
  private def codeOf(said: Ended): Option[Int] = said match {
    case Ended("success", _, _) => Some(Main.Exit.Ok)
    case Ended("unknown", Some(status), None) if status == RunStatus.SkippedLocked.name =>
      Some(Main.Exit.SkippedLocked)
    case Ended(_, _, Some(failure)) => FailureClass.parse(failure).toOption.map(codeOf)
    case _ => None
  }

  /**
   * Why the line that ends the log of a run says otherwise than its row; none, where it says
   * what the row has. The line says the status of the row as the run learned it, which the row
   * keeps; where it says none, the row has ended as the run could have: one that failed, as
   * `FAILED` with the class of the line, or `ABANDONED` by the run that took its lease; one that
   * does not know whether it ended as succeeded, as `SUCCEEDED`, or `ABANDONED`.
   */
  private def disagreement(said: Ended, run: Run): Option[String] = {
    val (row, failed) = (run.status.name, run.failure.map(_.name))
    val (succeeded, skipped) = (RunStatus.Succeeded.name, RunStatus.SkippedLocked.name)
    val (failedStatus, abandoned) = (RunStatus.Failed.name, RunStatus.Abandoned.name)
    val agrees = said match {
      case Ended("success", Some(status), None) => status == succeeded && row == status
      case Ended("unknown", Some(status), None) => status == skipped && row == status
      case Ended("unknown", None, Some(_)) => row == succeeded || row == abandoned
      case Ended("failure", Some(status), Some(failure)) =>
        row == status && (status == abandoned || status == failedStatus && failed.contains(failure))
      case Ended("failure", None, Some(failure)) =>
        row == abandoned || row == failedStatus && failed.contains(failure)
      case _ => false
    }
    Option.when(!agrees)(s"it says $said, and the control plane has it ${ended(run)}")
  }

  private def ended(run: Run): String =
    run.status.name + run.failure.fold("")(failure => s" ($failure)")

  /** What a line of a run says otherwise than the control plane has the run; none, if nothing. */
  private def otherwise(line: Logged, run: Run): Seq[String] =
    Seq(
      Option.when(!line.source.contains(run.source.value))(s"the source ${valueOf(line.source)}"),
      Option.when(!line.layer.contains(run.layer.name))(s"the layer ${valueOf(line.layer)}"),
      line.batch
        .filterNot(batch => run.batch.map(_.toString).contains(batch))
        .map(batch => s"the batch $batch")
    ).flatten

  private def valueOf(field: Option[String]): String = field.getOrElse("none")

  private def invocations(facts: Facts): Seq[Violation] = {
    val owner = facts.runs.map(run => run.id -> invocationOf(facts, run)).toMap
    val byId = facts.runs.map(run => run.id -> run).toMap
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
      val (logged, unreadable) = loggedBy(invocation)
      val loggedRuns = logged.map(_.run).distinct
      val madeRuns = made.map(run => run.id -> run).toMap

      val unread = unreadable.map { case (number, why) =>
        Violation(
          Rule.UnreadableLogLine,
          s"$name wrote line $number of its error output as a line of its log, and it cannot " +
            s"be read as one: $why"
        )
      }
      val notMade = loggedRuns.collect {
        case run if !madeRuns.contains(run) =>
          val whose = byId.get(run).fold("the control plane has no row of it") { other =>
            s"it is of the instance ${other.instance}"
          }
          Violation(
            Rule.LoggedNotMade,
            s"$name logged lines of the run $run, which is not one of its runs: $whose"
          )
      }
      // A process killed with -9 may have logged nothing of the run that it had in flight: its
      // last.
      val owed = invocation.ending match {
        case Ending.Killed => made.dropRight(1)
        case _: Ending.Exited => made
      }
      val notLogged = owed.collect {
        case run if !loggedRuns.contains(run.id) =>
          Violation(
            Rule.MadeNotLogged,
            s"$name made the run ${run.id}, ${of(run)}, and logged no line of it"
          )
      }
      val notAsItsRun = loggedRuns.flatMap { id =>
        madeRuns.get(id).toSeq.flatMap { run =>
          val differ = logged.filter(_.run == id).flatMap(otherwise(_, run)).distinct
          Option.when(differ.nonEmpty)(
            Violation(
              Rule.LoggedNotAsItsRun,
              s"$name logged lines of the run $id with ${differ.mkString(", ")}, and the " +
                s"control plane has it ${of(run)}" +
                run.batch.fold(", with no batch")(batch => s", with the batch $batch")
            )
          )
        }
      }
      // How each run ended, as the line that ends its log says it: one line, which says what
      // its row has. A run that the process logged nothing of is `MadeNotLogged`'s.
      val ends = logged.flatMap(line => line.ended.map(line.run -> _)).groupMap(_._1)(_._2)
      val notEnded = owed.collect {
        case run if loggedRuns.contains(run.id) && !ends.contains(run.id) =>
          Violation(
            Rule.EndNotLogged,
            s"$name logged lines of the run ${run.id}, ${of(run)}, and not the line that ends it"
          )
      }
      val twice = made.collect {
        case run if ends.get(run.id).exists(_.size > 1) =>
          Violation(
            Rule.EndLoggedTwice,
            s"$name logged ${ends(run.id).size} lines that end the run ${run.id}, ${of(run)}: " +
              ends(run.id).mkString("; ")
          )
      }
      val notAsLogged = made.flatMap { run =>
        ends.getOrElse(run.id, Nil).flatMap(disagreement(_, run)).distinct.map { why =>
          Violation(Rule.EndedNotAsLogged, s"$name logged how the run ${run.id} ended: $why")
        }
      }
      // The code of a run: what the line that ends it says, else what its row says.
      def codeOfItsRun(run: Run): Option[Int] =
        ends.get(run.id).flatMap(_.headOption).fold(codeOf(run))(codeOf)
      def endedOf(run: Run): String =
        ends.get(run.id).flatMap(_.headOption).fold(ended(run))(said => s"said to end $said")
      // The runs of an invocation are a chain, which goes on after a run that ended in 0 alone
      // (`Chain`): every run but the last of a process ended so.
      val notStopped = made.zip(made.drop(1)).collect {
        case (before, after) if !codeOfItsRun(before).contains(Main.Exit.Ok) =>
          Violation(
            Rule.ChainNotStopped,
            s"$name made the run ${after.id} after the run ${before.id}, which is " +
              s"${endedOf(before)}: a chain of runs stops at a run that does not end in 0"
          )
      }
      val exit = invocation.ending match {
        case Ending.Killed => Nil
        case Ending.Exited(code) =>
          val ofItsLast = made.lastOption match {
            case None =>
              Some(Violation(Rule.ExitNotOfItsLastRun, s"$name made no run, and ended in $code"))
            case Some(last) =>
              Option.when(!codeOfItsRun(last).contains(code))(
                Violation(
                  Rule.ExitNotOfItsLastRun,
                  s"$name ended in $code, and its last run, ${last.id}, is ${endedOf(last)}"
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
      unread ++ notMade ++ notLogged ++ notAsItsRun ++ notEnded ++ twice ++ notAsLogged ++
        notStopped ++ exit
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

    /** Runs of two sources that wrote to the table, at one time. */
    final case class TwoSourcesAtOnce(table: String) extends Shown

    /** A compaction of the table that committed while a run of a writer of it, which wrote, ran. */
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
  def shown(facts: Facts): Map[Shown, Int] =
    shownBy(
      facts.tables.map(table => table.name -> table.writers),
      facts.runs,
      (compaction, table) => commitsOf(facts, table, compaction.id).nonEmpty,
      // A run wrote to a table where the log of the table has a commit of it that changes data.
      (run, table) =>
        facts.tables.exists { one =>
          one.name == table && one.commits.exists(c => c.run.contains(run.id) && c.changesData)
        }
    )

  /**
   * What the demo has shown so far, as the control plane says it while the demo runs, with no
   * log read: a compaction committed where its row says a commit, or what the next compaction
   * of its table found of it. It is what the demo is run until; `shown` is what it showed, once
   * every process has ended.
   *
   * @param writers the sequences that write each table, by its name
   */
  def shownSoFar(writers: Map[String, Set[Writer]], runs: Seq[Run]): Map[Shown, Int] =
    shownBy(
      writers.toSeq,
      runs,
      (compaction, _) => compaction.compaction.exists(_.said.nonEmpty),
      // With no log read, a run wrote where it ended well with a batch: it committed it.
      (run, _) => run.status == RunStatus.Succeeded && run.batch.nonEmpty
    )

  /**
   * @param committed whether a compaction committed to a table
   * @param wrote whether a run of a writer of a table wrote to it. A run that found nothing
   *   new, or that failed before it wrote, ran and is no writer; and neither is one that was
   *   abandoned, whose row ends when its lease was taken over, and not when its process died:
   *   it says nothing of the time for which it ran. So for a compaction that was abandoned,
   *   beside a writer: its commit was made at a moment that its row does not say
   */
  private def shownBy(
      tables: Seq[(String, Set[Writer])],
      runs: Seq[Run],
      committed: (Run, String) => Boolean,
      wrote: (Run, String) => Boolean
  ): Map[Shown, Int] = {
    val byId = runs.map(run => run.id -> run).toMap
    val counted = tables.flatMap { case (table, writers) =>
      // A compaction has the source and the layer of a writer, and is none.
      def ofAWriter(run: Run) =
        run.kind != RunKind.Compact && writers(Writer(run.source, run.layer))
      val writes = runs.filter { run =>
        ofAWriter(run) && run.status != RunStatus.SkippedLocked &&
        run.status != RunStatus.Abandoned && wrote(run, table)
      }
      val compactions = runs.filter(_.compaction.exists(_.table == table))
      val made = compactions.filter(committed(_, table))
      val together = for {
        (one, i) <- writes.zipWithIndex
        other <- writes.drop(i + 1)
        if one.source != other.source && atOnce(one, other)
      } yield ()
      val skipped = runs.filter { run =>
        ofAWriter(run) && run.status == RunStatus.SkippedLocked &&
        run.skippedFor.flatMap(byId.get).exists(compactions.contains)
      }
      Seq(
        Shown.TwoSourcesAtOnce(table) -> together.size,
        Shown.CompactedBesideAWriter(table) ->
          made.count { compaction =>
            compaction.status != RunStatus.Abandoned && writes.exists(atOnce(_, compaction))
          },
        Shown.CompactedUnderLeases(table) ->
          made.count(_.compaction.exists(_.underLeases.contains(true))),
        Shown.SkippedForACompaction(table) -> skipped.size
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
