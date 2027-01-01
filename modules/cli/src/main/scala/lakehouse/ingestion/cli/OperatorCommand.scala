package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{ConnectorKind, SecretResolver, SourceId}
import lakehouse.ingestion.core.control.{FailureClass, Layer, LeaseTiming}
import lakehouse.ingestion.engine.FaultHooks
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.operator.OperatorActions.Outcome

/**
 * What the commands of an operator share (ADR-0021): the steps that `run` stands on as well
 * (`SourceCommand`), but for the connector of the source and the landing zone, which an operator
 * does not read, and on a source that is disabled, which an operator acts on; then the action,
 * what is said of how it ended, and its code (discovery §14.1).
 *
 * An action on the sequence of a source in Silver is refused for a source with no table of
 * Silver before anything is opened, with no run recorded (4), as `run --layer silver` is. The key
 * of `hmac` is not read: an action is the way on for a key that is lost (ADR-0028 §13).
 */
private[cli] object OperatorCommand {

  /**
   * @param lease whose lease the action takes, as a line says it of a run that holds it: that
   *   of the source, or of the backfill whose sequence the action is on
   * @param layer the layer of the sequence that the action is on
   * @param waits the waits of the LogStore that the session is given: none, but where the
   *   launcher of the tests holds the process inside a commit to kill it there
   */
  def apply(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      lease: String = "the source",
      layer: Layer = Layer.Bronze,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits,
      hooks: FaultHooks = FaultHooks.Off
  )(act: (OperatorActions, SourceCommand.Ready) => Outcome): Int =
    SourceCommand.prepared[Unit](
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      reads = false,
      operator = true,
      done = "changed",
      waits = waits,
      before = (_, source) =>
        Either.cond(
          layer == Layer.Bronze || source.targets.silver.nonEmpty,
          (),
          Seq(
            s"the source ${source.id.value} has no table of Silver (targets.silver): there is " +
              "no Silver of it to act on"
          )
        )
    ) { (ready, _) =>
      val actions = new OperatorActions(
        ready.database,
        ready.spark,
        ready.profile.lake.uri,
        LeaseTiming(ready.profile.leases.ttl),
        ready.profile.retries,
        // The kinds that the configuration was read with.
        ConnectorKind.BuiltIn,
        hooks
      )
      val outcome = act(actions, ready)
      outcome match {
        case Outcome.Done(_, message, warnings) =>
          out.println(s"${capitalized(message)}.")
          warnings.foreach(warning => err.println(s"warning: $warning."))
        case Outcome.Skipped(run, holder, until, awaited, compacts, erases) =>
          val why = RunCommand.busy(lease.toString, holder, awaited, compacts, erases)
          out.println(
            s"The run $run of ${id.value} was skipped: $why until $until, unless it " +
              "is renewed. Nothing was changed; ask again once it has ended."
          )
        case Outcome.Failed(_, _, message) => err.println(s"error: ${Text.printable(message)}")
      }
      exitOf(outcome)
    }

  /** The lease of the regular sequence of a source in a layer, as a line says it. */
  def leaseOf(layer: Layer): String = layer match {
    case Layer.Bronze => "the source"
    case Layer.Silver => "the source in Silver"
  }

  /** The code of an operator's action, by how it ended (discovery §14.1). */
  def exitOf(outcome: Outcome): Int = outcome match {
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
