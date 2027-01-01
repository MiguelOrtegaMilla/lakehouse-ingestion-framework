package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  ConnectorKind,
  Profile,
  SecretResolver,
  SourceId
}
import lakehouse.ingestion.core.control.{FailureClass, LeaseTiming}
import lakehouse.ingestion.engine.Failures
import lakehouse.ingestion.engine.control.{ConfigSnapshots, ControlDatabase, SavedStates}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.operator.OperatorActions.{Outcome, Saving}
import org.apache.spark.sql.SparkSession

/**
 * The command `save-state`: the state of a sequence, which the commit of its last batch says,
 * saved in the table that the sequence writes before Delta cleans that commit out of the log
 * (ADR-0037 §2). It does what a vacuum does first for the sequences of its table, by the same
 * code, and nothing else: it deletes nothing and writes no checkpoint. Each sequence has a run
 * of its own, under the lease of the sequence, and it says neither who asked for it nor why.
 *
 * In two ways:
 *
 *  - `--source <id>`, by hand: every sequence of one source, its Bronze, its Silver and its
 *    backfills, before the source is stopped or disabled for longer than its tables keep their
 *    logs;
 *  - `--due`, day by day, from whatever starts the runs: every sequence of the control plane,
 *    of whichever source, that no run has looked at since its last batch, and whose last
 *    batch was committed longer ago than half the time that its table keeps its log for, or
 *    to a table that no run has looked at yet, which is looked at once for what it keeps its
 *    log for (`SavedStates.due`). The list is read from the control plane, with no table
 *    opened and no session of Spark: a day with nothing due ends there. Each sequence is
 *    saved in the table that its last batch was committed to, as the control plane has it:
 *    the configuration is asked nothing, and a source that it no longer has is saved as any
 *    other (decided 2026-12-31).
 *
 * It reads no source, and saves the state of one that is disabled. A sequence whose lease a
 * run holds is skipped, and said, and the others are saved all the same.
 *
 * '''Its code''' (discovery §14.1) is that of the sequence that ended worst: one that failed,
 * by the class of its failure; then one that was skipped, 2; and 0 where every one ended well.
 * A state that could not be saved because the commit of its batch is out of the log, and that
 * the control plane has, ends well: nothing is lost, and the next batch of the sequence says a
 * state again. One that no place has, or that is no state that the engine reads, is a failure
 * that running again does not mend (4): it is written down as it is found, so it is said by
 * the command that finds it, once, and by the view after that.
 */
private[cli] object SaveStateCommand {

  /** The state of every sequence of one source. */
  def ofSource(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  ): Int =
    SourceCommand(
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      reads = false,
      // As an action of an operator does, it goes on for a source that is disabled.
      operator = true,
      done = "saved",
      waits = waits
    )(ready => saved(ready, out, err))

  /**
   * The state of every sequence of the control plane that is due.
   *
   * @param stop whether the process was asked to stop: the source whose states are being saved
   *   is finished, and no other is started
   */
  def due(
      profilePath: Path,
      sourcesPath: Path,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      stop: Stop = Stop.Never,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  ): Int =
    SourceCommand
      .several[Vector[SavedStates.Due]](
        profilePath,
        sourcesPath,
        secrets,
        err,
        done = "saved",
        waits = waits,
        goesOn = () =>
          stop.requested match {
            case None => true
            case Some(signal) =>
              err.println(
                s"warning: ${Stop.name(signal)} came between two sources: the sequences of the " +
                  "sources after it were not looked at, and are as due as they were."
              )
              false
          }
      ) { (_, database) =>
        try {
          val due = database.run(SavedStates.due(_))
          if (due.isEmpty)
            out.println(
              "No sequence of the control plane is due: none has a last batch that no run has " +
                "looked at, and that was committed longer ago than half the time that its " +
                "table keeps its log for, or to a table that no run has looked at yet. No " +
                "table was opened."
            )
          else
            out.println(
              s"${counted(due.size)} due: no run has looked at the last batch of each, whose " +
                "commit says its state, and that commit is past half the time that its table " +
                "keeps its log for, or no run has looked at its table yet."
            )
          Right(due.groupBy(_.source).toVector.sortBy(_._1.value))
        } catch {
          case Failures.Known(classed) =>
            err.println(s"error: ${Text.printable(classed.getMessage)}")
            err.println("Nothing was saved.")
            Left(exitOf(classed.failure))
        }
      }((among, due) => savedDue(among, due, sourcesPath, out, err))
      .fold(identity, worst)

  private def counted(sequences: Int): String =
    if (sequences == 1) "1 sequence is" else s"$sequences sequences are"

  private def actionsOf(
      profile: Profile,
      database: ControlDatabase,
      spark: SparkSession
  ): OperatorActions =
    new OperatorActions(
      database,
      spark,
      profile.lake.uri,
      LeaseTiming(profile.leases.ttl),
      profile.retries,
      // The kinds that the configuration was read with.
      ConnectorKind.BuiltIn
    )

  /** Saves the states of the sequences of the source of `ready`, and says each. */
  private def saved(ready: SourceCommand.Ready, out: PrintStream, err: PrintStream): Int =
    worst(
      actionsOf(ready.profile, ready.database, ready.spark)
        .save(ready.source, ready.config)
        .map(said(_, ready.source.id, out, err))
    )

  /**
   * Saves the states of the sequences of one source that are due, each in the table that its
   * last batch was committed to, and says each. What says the state is the commit of that
   * batch, and the control plane has where it is: the table, the sequence and the batch. The
   * configuration is asked nothing for it, so a source that it no longer has is saved as any
   * other, and its run is recorded with the configuration that its last batch was committed
   * with.
   */
  private def savedDue(
      among: SourceCommand.Among,
      due: Vector[SavedStates.Due],
      sourcesPath: Path,
      out: PrintStream,
      err: PrintStream
  ): Int = {
    val actions = actionsOf(among.profile, among.database, among.spark)
    if (among.source.isEmpty)
      out.println(
        s"There is no source ${among.id.value} in $sourcesPath: what is due of it is saved " +
          "in the table that its last batch was committed to, as the control plane has it."
      )
    worst(due.map { one =>
      val config = among.source.map(ConfigVersion.of(among.profile, _)).getOrElse {
        val last = among.database.run(ConfigSnapshots.ofRun(_, one.committedBy)).getOrElse {
          throw new IllegalStateException(
            s"the run ${one.committedBy}, which committed #${one.batch} of ${one.sequence}, " +
              "has no configuration"
          )
        }
        ConfigVersion(last.hash, last.content, Vector.empty)
      }
      said(actions.save(one, config), among.id, out, err)
    })
  }

  /** Says how the saving of one sequence ended, and gives its code. */
  private def said(saving: Saving, source: SourceId, out: PrintStream, err: PrintStream): Int =
    saving.outcome match {
      case Outcome.Done(_, message, _) =>
        val notThere = saving.found.filter(one =>
          one.outcome == SavedStates.Outcome.Lost || one.outcome == SavedStates.Outcome.Unreadable
        )
        if (notThere.isEmpty) {
          out.println(s"${capitalized(message)}.")
          Main.Exit.Ok
        } else {
          err.println(s"error: ${Text.printable(message)}.")
          Main.Exit.Permanent
        }
      case Outcome.Skipped(run, holder, until, awaited, compacts, erases) =>
        val why = RunCommand.busy(saving.sequence.value, holder, awaited, compacts, erases)
        out.println(
          s"The run $run of ${source.value} was skipped: $why until $until, unless it is " +
            s"renewed. Nothing of ${saving.sequence} was saved: the batch that the run " +
            "commits says its state, and save-state can be asked again once it has ended."
        )
        Main.Exit.SkippedLocked
      case Outcome.Failed(_, failure, message) =>
        err.println(s"error: ${Text.printable(message)}")
        exitOf(failure)
    }

  private def exitOf(failure: FailureClass): Int = failure match {
    case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
    case FailureClass.Permanent => Main.Exit.Permanent
    case FailureClass.Data => Main.Exit.DataThreshold
    case FailureClass.Internal => Main.Exit.Internal
  }

  // From the one that says most of what is wrong to the one that says least.
  private val Worst: Seq[Int] = Seq(
    Main.Exit.Internal,
    Main.Exit.Permanent,
    Main.Exit.DataThreshold,
    Main.Exit.Transient,
    Main.Exit.SkippedLocked
  )

  /** The code of several endings: that of the one that ended worst, and 0 for none. */
  private[cli] def worst(codes: Seq[Int]): Int =
    Worst.find(codes.contains).orElse(codes.find(_ != Main.Exit.Ok)).getOrElse(Main.Exit.Ok)

  private def capitalized(text: String): String = text.take(1).toUpperCase + text.drop(1)
}
