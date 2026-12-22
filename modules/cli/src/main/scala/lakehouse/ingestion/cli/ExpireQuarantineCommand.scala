package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{SecretResolver, SourceId}
import lakehouse.ingestion.core.control.{FailureClass, Layer, LeaseTiming}
import lakehouse.ingestion.engine.FaultHooks
import lakehouse.ingestion.engine.expiry.Expirations
import lakehouse.ingestion.engine.expiry.Expirations.Outcome

/**
 * The command `expire-quarantine`: the records that a source rejected, deleted from its
 * quarantine in a layer once it has kept them for longer than the source says
 * (`quarantine.retention`; ADR-0035). One quarantine for each invocation.
 *
 * It is what whoever schedules a source runs beside it, as `vacuum` is run, and it says neither
 * who asked for it nor why. It reads no source: it needs neither the connector of its source
 * nor the landing zone, and it goes on for a source that is disabled. What it deletes is in the
 * files that the quarantine had until a vacuum of it that comes after the time that the table
 * keeps a file for: `vacuum --quarantine` is run after it.
 *
 * What comes first is what every command of a source asks (`SourceCommand`). The quarantine of
 * Silver is refused for a source with no table of Silver before anything is opened, with no
 * run recorded (4), as `vacuum --layer silver` is.
 */
private[cli] object ExpireQuarantineCommand {

  /**
   * @param stop whether the process was asked to stop: an expiry that has not started is not,
   *   and ends in 128 + the signal; one that has started goes on to its end
   * @param waits the waits of the LogStore that the session is given: none, but where the
   *   launcher of the tests holds the process inside a commit to kill it there
   * @param hooks what the expiry does at its fault points: nothing, but in the launcher of the
   *   tests
   */
  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      layer: Layer,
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
      done = "deleted",
      waits = waits,
      before = (_, source) =>
        Either.cond(
          layer == Layer.Bronze || source.targets.silver.nonEmpty,
          (),
          Seq(
            s"the source ${source.id.value} has no table of Silver (targets.silver): there is " +
              "no quarantine of its Silver to expire"
          )
        )
    ) { (ready, _) =>
      val expirations = new Expirations(
        ready.database,
        ready.spark,
        ready.profile.lake.uri,
        LeaseTiming(ready.profile.leases.ttl),
        ready.profile.retries,
        hooks
      )
      stop.requested match {
        case Some(signal) =>
          err.println(s"error: ${Stop.name(signal)} came before the expiry. Nothing was deleted.")
          128 + signal
        case None =>
          val outcome = expirations.expire(ready.source, ready.config, layer)
          outcome match {
            case Outcome.Done(_, _, message) => out.println(s"${capitalized(message)}.")
            case Outcome.Skipped(run, table, holder, until, holderIs) =>
              out.println(
                s"The run $run of ${id.value} was skipped: the run $holder, " +
                  s"${holderIs.named} of the table, holds the lease of the compaction of " +
                  s"$table until $until, unless it is renewed. An expiry of a quarantine, a " +
                  "vacuum of it and a compaction of it run one at a time. Nothing was deleted."
              )
            case Outcome.Failed(_, _, message) =>
              err.println(s"error: ${Text.printable(message)}")
          }
          exitOf(outcome)
      }
    }

  private[cli] def exitOf(outcome: Outcome): Int = outcome match {
    case _: Outcome.Done => Main.Exit.Ok
    case _: Outcome.Skipped => Main.Exit.SkippedLocked
    case Outcome.Failed(_, failure, _) =>
      failure match {
        case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
        case FailureClass.Permanent => Main.Exit.Permanent
        case FailureClass.Data => Main.Exit.DataThreshold
        case FailureClass.Internal => Main.Exit.Internal
      }
  }

  private def capitalized(text: String): String = text.take(1).toUpperCase + text.drop(1)
}
