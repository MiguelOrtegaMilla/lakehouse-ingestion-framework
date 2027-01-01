package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{Configuration, Durations, SecretResolver, SourceId}
import lakehouse.ingestion.core.control.{FailureClass, Layer, LeaseTiming}
import lakehouse.ingestion.engine.{Failures, FaultHooks}
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.engine.vacuum.Vacuums.{DryRun, Outcome}

/**
 * The command `vacuum`: the files of a table that a source writes, deleted once the table has
 * had them no longer for the time that it keeps them, and those that no commit of it names
 * (ADR-0034). The table of the source in a layer, or, with `--quarantine`, its quarantine there:
 * one table for each invocation.
 *
 * It is what whoever schedules a source runs beside it, at the pace that the storage of its
 * table needs, as `compact` is run, and it says neither who asked for it nor why. It reads no
 * source: it needs neither the connector of its source nor the landing zone, and it vacuums the
 * table of a source that is disabled.
 *
 * What comes first is what every command of a source asks (`SourceCommand`). A vacuum in Silver
 * is refused for a source with no table of Silver before anything is opened, with no run
 * recorded (4), as `compact --layer silver` is.
 *
 * The sources that write the table are those that the configuration gives it to
 * (`Configuration.writingTheBronzeOf`, `writingTheSilverOf`): a run in flight of any of them
 * may keep the vacuum from deleting, and so may one of any other source with a batch planned
 * for the table, which the control plane says whatever this configuration does (`VacuumGuard`).
 *
 * With `--dry-run` it is no run (`Vacuums.wouldVacuum`): it reads the table and the control
 * plane, writes to neither, and gives each path that a vacuum would delete on a line of the
 * standard output, and what it says of them on the error output, as `quarantine --records`
 * does with the records that it shows. A path of a partitioned table says values of its
 * source.
 */
private[cli] object VacuumCommand {

  /** Said before the paths of a dry run, to whoever reads its error output. */
  val ValuesOfTheSource: String =
    "The paths that follow, on the standard output, are those of the files of the table: in a " +
      "table that is partitioned they say the values of its partition columns, which are of " +
      "its source. They are written nowhere else."

  /**
   * @param quarantine whether the quarantine of the source in `layer` is vacuumed, and not its
   *   table
   * @param dryRun whether what a vacuum would delete is shown, and nothing is deleted
   * @param stop whether the process was asked to stop: a vacuum that has not started is not,
   *   and ends in 128 + the signal; one that has started goes on to its end, which a second
   *   signal cuts short. A dry run does not ask
   * @param waits the waits of the LogStore that the session is given: none, but where the
   *   launcher of the tests holds the process inside a commit to kill it there
   * @param hooks what the vacuum does at its fault points: nothing, but in the launcher of the
   *   tests
   */
  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      layer: Layer,
      quarantine: Boolean,
      dryRun: Boolean,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      stop: Stop = Stop.Never,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits,
      hooks: FaultHooks = FaultHooks.Off
  ): Int =
    SourceCommand.prepared[Unit](
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      reads = false,
      // As an action of an operator does, it goes on for a source that is disabled.
      operator = true,
      done = if (dryRun) "read" else "deleted",
      waits = waits,
      before = (_, source) =>
        Either.cond(
          layer == Layer.Bronze || source.targets.silver.nonEmpty,
          (),
          Seq(
            s"the source ${source.id.value} has no table of Silver (targets.silver): there is " +
              "no Silver of it to vacuum"
          )
        )
    ) { (ready, _) =>
      val vacuums = new Vacuums(
        ready.database,
        ready.spark,
        ready.profile.lake.uri,
        LeaseTiming(ready.profile.leases.ttl),
        ready.profile.retries,
        ready.profile.vacuum,
        hooks
      )
      val others = layer match {
        case Layer.Bronze => Configuration.writingTheBronzeOf(ready.source, ready.sources)
        case Layer.Silver => Configuration.writingTheSilverOf(ready.source, ready.sources)
      }
      if (dryRun)
        try {
          var said = false
          val dry = vacuums.wouldVacuum(ready.source, layer, quarantine, others) { path =>
            if (!said) {
              err.println(ValuesOfTheSource)
              said = true
            }
            out.println(path)
          }
          out.flush()
          would(id, dry).foreach(err.println)
          Main.Exit.Ok
        } catch {
          // What it says of itself has no value of a row (`Failures`), and so no path.
          case Failures.Known(classed) =>
            err.println(s"error: ${Text.printable(classed.getMessage)}")
            err.println("Nothing was deleted.")
            exitOf(classed.failure)
        }
      else
        stop.requested match {
          case Some(signal) =>
            err.println(s"error: ${Stop.name(signal)} came before the vacuum. Nothing was deleted.")
            128 + signal
          case None =>
            val outcome = vacuums.vacuum(ready.source, ready.config, layer, quarantine, others)
            outcome match {
              case Outcome.Done(_, _, message, _) => out.println(s"${capitalized(message)}.")
              case Outcome.Skipped(run, table, holder, until, holderIs) =>
                out.println(
                  s"The run $run of ${id.value} was skipped: the run $holder, " +
                    s"${holderIs.named} of the table, holds " +
                    s"the lease of the compaction of $table until $until, unless it is " +
                    "renewed. A vacuum and a compaction of a table run one at a time, and so " +
                    "do two vacuums of it, whichever of its sources asked for them" +
                    (if (holderIs == LeasedRun.TableHolder.Expiry)
                       ", and so do a vacuum of a quarantine and an expiry of its records"
                     else "") + ". Nothing was deleted."
                )
              case Outcome.KeptBack(_, _, message, _) =>
                err.println(s"error: ${Text.printable(message)}")
              case Outcome.Failed(_, _, message) =>
                err.println(s"error: ${Text.printable(message)}")
            }
            exitOf(outcome)
        }
    }

  /** What a dry run says of what it found, a line for each thing. */
  private[cli] def would(id: SourceId, dry: DryRun): Seq[String] = dry.found match {
    case None =>
      Seq(
        s"The table ${dry.table} of ${id.value}, at ${dry.at.uri}, is not there yet: no batch " +
          "was written to it, and there is nothing to vacuum."
      )
    case Some(found) =>
      val paths = if (found.paths == 1) "1 path" else s"${found.paths} paths"
      Seq(
        s"A vacuum of ${dry.table}, at ${dry.at.uri}, would delete $paths now: the files that " +
          s"the table has not had for ${Durations.render(found.retention)}, which is what it " +
          "keeps one for, those as old that no commit of it names, and the directories that " +
          "they leave empty. Nothing was deleted, and nothing was recorded."
      ) ++ found.belowTheMargin.map { margin =>
        "warning: no vacuum deletes anything in this table as it is: it keeps a file for " +
          s"${Durations.render(found.retention)} (delta.deletedFileRetentionDuration), which " +
          s"is less than vacuum.guard_margin, ${Durations.render(margin)}."
      } ++ found.keptFor.map { writer =>
        s"warning: a vacuum would delete nothing now: the run ${writer.run} of " +
          s"${writer.source.value} (${writer.kind}) ${writer.writes}, and " +
          (if (writer.abandonedInTurn.isEmpty) "has been in flight since" else "started at") +
          s" ${writer.startedAt}, which is not after the moment from which the table " +
          s"keeps its files, ${found.horizon}, by more than vacuum.guard_margin. " +
          s"${writer.wayOn}."
      }
  }

  /** The code of a vacuum, by how it ended (discovery §14.1). */
  def exitOf(outcome: Outcome): Int = outcome match {
    case _: Outcome.Done => Main.Exit.Ok
    case _: Outcome.Skipped => Main.Exit.SkippedLocked
    // Nothing deleted for a run in flight: one to ask for again, once that run has ended.
    case _: Outcome.KeptBack => Main.Exit.Transient
    case Outcome.Failed(_, failure, _) => exitOf(failure)
  }

  private def exitOf(failure: FailureClass): Int = failure match {
    case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
    case FailureClass.Permanent => Main.Exit.Permanent
    case FailureClass.Data => Main.Exit.DataThreshold
    case FailureClass.Internal => Main.Exit.Internal
  }

  private def capitalized(text: String): String = text.take(1).toUpperCase + text.drop(1)
}
