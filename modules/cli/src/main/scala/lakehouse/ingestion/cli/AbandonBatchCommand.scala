package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.config.{SecretResolver, SourceId}
import lakehouse.ingestion.core.control.{BackfillId, BatchSeq, Layer, OperatorRequest}

/**
 * The command `abandon-batch`: an operator gives up the batch of a source that is planned, when
 * the table it was planned for does not have it (ADR-0021 §2). It is a run of its own, under the
 * lease of the source, which says who asked for it and why. With `--backfill`, it gives up the
 * chunk of that backfill that is planned, under the lease of the backfill. With `--layer silver`,
 * the batch of the sequence of the source in Silver, under its lease (ADR-0028 §13), which has
 * no backfill.
 *
 * Its codes (discovery §14.1): 0 the batch was given up; 2 a run holds the lease; 3 a database
 * did not answer, the table could not be read, or the action lost its lease; 4 refused, with
 * nothing changed: no batch, another batch, a batch that its table has, a backfill that is not
 * there, a source with no table of Silver, or a configuration that is not valid.
 */
object AbandonBatchCommand {

  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      batch: BatchSeq,
      request: OperatorRequest,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      backfill: Option[BackfillId] = None,
      layer: Layer = Layer.Bronze,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  ): Int =
    OperatorCommand(
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      lease = backfill.fold(OperatorCommand.leaseOf(layer))(of => s"the backfill $of"),
      layer = layer,
      waits = waits
    ) { (actions, ready) =>
      actions.abandon(ready.source, ready.config, batch, request, backfill, layer)
    }
}
