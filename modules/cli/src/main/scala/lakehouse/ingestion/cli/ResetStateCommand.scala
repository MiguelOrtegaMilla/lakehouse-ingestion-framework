package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.config.{SecretResolver, SourceId}
import lakehouse.ingestion.core.control.{Layer, OperatorRequest}
import lakehouse.ingestion.engine.FaultHooks
import lakehouse.ingestion.engine.operator.OperatorActions.WatermarkReset

/**
 * The command `reset-state`: an operator resets the state of a source (ADR-0021 §3). In Bronze,
 * its watermark is set to a moment, forgotten or kept, and the configuration that the source has
 * now is the one that later runs are compared with: how a change that Bronze cannot follow is let
 * through. The sequence of its batches goes on, and the files it took stay taken. In Silver
 * (`--layer silver`, ADR-0028 §13), its cursor is forgotten, with the fingerprint of the key that
 * masked its rows: how a change that Silver cannot follow is let through, and how its rows are
 * masked with another key, by the next run into Silver, which makes them all again from Bronze.
 * It is a run of its own, under the lease of the sequence, which says who asked for it and why.
 *
 * Its codes (discovery §14.1): 0 the state was reset, with a warning for each risk of a watermark
 * kept across a change, and for a source of Silver whose deletes are to be reconciled after the
 * next run; 2 a run holds the lease; 3 a database did not answer, or the action lost its lease; 4
 * refused, with nothing changed: a batch is planned, the source has no state, a watermark that the
 * source does not keep, a moment that cannot be its watermark, a source with no table of Silver,
 * or a configuration that is not valid.
 */
object ResetStateCommand {

  /** What is reset, by the layer of the sequence. */
  sealed trait Reset {
    def layer: Layer
  }

  object Reset {

    /** The state of the source in Bronze, with what becomes of its watermark. */
    final case class OfBronze(to: WatermarkReset) extends Reset {
      override val layer: Layer = Layer.Bronze
    }

    /** The state of the source in Silver: its cursor is forgotten. */
    case object OfSilver extends Reset {
      override val layer: Layer = Layer.Silver
    }
  }

  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      reset: Reset,
      request: OperatorRequest,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      hooks: FaultHooks = FaultHooks.Off
  ): Int =
    OperatorCommand(
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      lease = OperatorCommand.leaseOf(reset.layer),
      layer = reset.layer,
      hooks = hooks
    ) { (actions, ready) =>
      reset match {
        case Reset.OfBronze(to) => actions.reset(ready.source, ready.config, to, request)
        case Reset.OfSilver => actions.resetSilver(ready.source, ready.config, request)
      }
    }
}
