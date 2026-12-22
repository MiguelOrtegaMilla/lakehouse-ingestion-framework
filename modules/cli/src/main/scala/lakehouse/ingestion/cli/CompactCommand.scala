package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import scala.concurrent.duration.FiniteDuration

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{Configuration, SecretResolver, SourceId}
import lakehouse.ingestion.core.control.{FailureClass, Layer, LeaseTiming}
import lakehouse.ingestion.engine.FaultHooks
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.engine.compaction.Compactions.Outcome

/**
 * The command `compact`: the files of a table that a source writes, put together (ADR-0031 §1,
 * ADR-0033). The table of the source in a layer, or, with `--quarantine`, its quarantine there.
 *
 * It is what whoever schedules a source runs beside it, at the pace that the files of its table
 * need, as `run` and `reconcile-deletes` are run, and it says neither who asked for it nor why.
 * It reads no source: it needs neither the connector of its source nor the landing zone, and it
 * compacts the table of a source that is disabled, which nothing writes meanwhile.
 *
 * What comes first is what every command of a source asks (`SourceCommand`). A compaction in
 * Silver is refused for a source with no table of Silver before anything is opened, with no run
 * recorded (4), as `run --layer silver` is.
 *
 * The sources that write the table of Silver of the source are those that the configuration
 * gives it to, as for a rebuild of it (`Configuration.writingTheSilverOf`): the last attempt of
 * a compaction of that table whole takes the lease of each (ADR-0033 §1).
 */
private[cli] object CompactCommand {

  /**
   * @param quarantine whether the quarantine of the source in `layer` is compacted, and not
   *   its table
   * @param leaseHold for how long this compaction may hold the leases of the sources that
   *   write what it compacts, where the command line says so (ADR-0033 §2): what the profile
   *   says, where it does not
   * @param stop whether the process was asked to stop: a compaction that has not started is
   *   not, and one that waits for the leases of its writers stops waiting, gives up what it
   *   has of them, and compacts nothing; either ends in 128 + the signal. One that is
   *   compacting goes on to its end, which a second signal cuts short
   * @param waits the waits of the LogStore that the session is given: none, but where the
   *   launcher of the tests holds the process inside a commit to kill it there
   * @param hooks what the compaction does at its fault points: nothing, but in the launcher of
   *   the tests
   */
  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      layer: Layer,
      quarantine: Boolean,
      leaseHold: Option[FiniteDuration],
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
      done = "compacted",
      waits = waits,
      before = (_, source) =>
        Either.cond(
          layer == Layer.Bronze || source.targets.silver.nonEmpty,
          (),
          Seq(
            s"the source ${source.id.value} has no table of Silver (targets.silver): there is " +
              "no Silver of it to compact"
          )
        )
    ) { (ready, _) =>
      stop.requested match {
        case Some(signal) =>
          err.println(
            s"error: ${Stop.name(signal)} came before the compaction. Nothing was compacted."
          )
          128 + signal
        case None =>
          val compactions = new Compactions(
            ready.database,
            ready.spark,
            ready.profile.lake.uri,
            LeaseTiming(ready.profile.leases.ttl),
            ready.profile.retries,
            ready.profile.compaction,
            hooks
          )
          val outcome = compactions.compact(
            ready.source,
            ready.config,
            layer,
            quarantine,
            Configuration.writingTheSilverOf(ready.source, ready.sources),
            leaseHold,
            () => stop.requested.nonEmpty
          )
          outcome match {
            case Outcome.Done(_, _, message) => out.println(s"${capitalized(message)}.")
            case Outcome.Skipped(run, table, holder, until, holderIs) =>
              // A compaction is what holds that lease, where nothing else is said.
              val another = Option(holderIs).filter(_ != LeasedRun.TableHolder.Compaction)
              out.println(
                s"The run $run of ${id.value} was skipped: the run $holder" +
                  s"${another.fold("")(it => s", ${it.named} of the table,")} holds the lease " +
                  s"of the compaction of $table until $until, unless it is renewed. One " +
                  "compaction of a table runs at a time, whichever of its sources asked for " +
                  s"it${another.fold("")(it => s", and none beside ${it.named} of it")}. " +
                  "Nothing was compacted."
              )
            case Outcome.Failed(_, _, message) =>
              err.println(s"error: ${Text.printable(message)}")
            case Outcome.Stopped(_, message) =>
              err.println(
                s"error: ${stop.requested.fold("a signal")(Stop.name)} came while the " +
                  s"compaction waited: ${Text.printable(message)}."
              )
          }
          exitOf(outcome, stop.requested)
      }
    }

  /**
   * The code of a compaction, by how it ended (discovery §14.1).
   *
   * @param signal the signal that asked the process to stop, if one did: what a compaction
   *   that stopped for it ends in, as one that it came before does
   */
  def exitOf(outcome: Outcome, signal: Option[Int] = None): Int = outcome match {
    case _: Outcome.Done => Main.Exit.Ok
    case _: Outcome.Skipped => Main.Exit.SkippedLocked
    // It stops for a signal alone; with none to say, it is a run to make again.
    case _: Outcome.Stopped => signal.fold(Main.Exit.Transient)(128 + _)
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
