package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.config.{Configuration, SecretResolver, SourceId}
import lakehouse.ingestion.engine.FaultHooks
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.silver.{MaskKey, SilverSequence}

/**
 * The command `reconcile-deletes`: the deletes of one source found by its keys (ADR-0028 §8,
 * ADR-0009), as whoever schedules the source starts it, at the pace that its deletes need. It
 * stands on what `run --layer silver` stands on, and is refused for what that is refused for
 * before anything is opened: a source with no table of Silver, and a key of its masks that cannot
 * be read (4, no run recorded). A source that is disabled is not reconciled (0), as it is not run.
 *
 * Then the runs of the kind `reconcile`, chained as those of `run` are (`Chain`), with no
 * `--max-batches`: a reconciliation is one batch. A run that finds a batch that a run before the
 * invocation left planned finishes it, as a run of the source would, and the next run of the
 * invocation reconciles; one that rolls a batch forward is followed by one that reconciles at the
 * clock of now. Each run either ends the chain or takes out of the way a batch that a run before
 * the invocation left, so the chain ends. Its code is that of its last run, and is that of `run`
 * (discovery §14.1): what the engine refuses a reconciliation for is a permanent failure (4),
 * and 5 is the code of a batch of the source that the invocation finishes first and that sets
 * more rows apart than the source allows.
 */
object ReconcileDeletesCommand {

  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      stop: Stop = Stop.Never,
      hooks: FaultHooks = FaultHooks.Off,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  ): Int =
    SourceCommand.prepared[Option[MaskKey]](
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      // It reads the keys of the source, by its connector.
      reads = true,
      operator = false,
      done = "reconciled",
      waits = waits,
      before = (profile, source) => RunCommand.keyOf(profile, source, secrets)
    ) { (ready, key) =>
      val service = RunCommand.serviceOf(ready, secrets, hooks, err)
      val sequence = SilverSequence.reconciling(
        ready.source,
        Configuration.writingTheSilverOf(ready.source, ready.sources),
        key,
        ready.spark,
        ready.profile.lake.uri,
        ready.database,
        ready.profile.silver,
        RunCommand.connectors(ready.profile, secrets).bind(ready.source)
      )
      Chain(
        Chain.Limits(maxBatches = None, stop),
        Chain.Words(
          invocation = s"The invocation of ${id.value}",
          batch = "batch",
          batches = "batches",
          // No limit stops this chain: neither is said.
          more = "",
          afterAnother = ""
        ),
        out,
        err
      ) { outcome =>
        val (stream, line) = report(id, outcome)
        (if (stream == RunCommand.Stream.Out) out else err).println(line)
      }(_ => service.reconcile(sequence, ready.config))
    }

  /**
   * One line for a run of a reconciliation. A batch that the run committed and that ends the
   * chain is a reconciliation: the batch of the source that a run before left, which is finished
   * first, is followed by another run (`Next.Afresh`), and is said as `run` says it. So is
   * everything else, but a run that had nothing to reconcile: Silver has no cursor of the source,
   * before its first batch or after a reset of its state.
   */
  private[cli] def report(source: SourceId, outcome: Outcome): (RunCommand.Stream, String) = {
    val run = s"The run ${outcome.run} of ${source.value}"
    outcome match {
      case Outcome.NothingNew(_) =>
        RunCommand.Stream.Out -> (s"$run found nothing to reconcile: Silver has no cursor of " +
          "the source, since no batch of it was committed there or its state was reset, and a " +
          "run of the source into Silver comes first. It ended well with no batch.")
      case Outcome.Ingested(_, batch, outputs, counts, Outcome.Next.Ends, _) =>
        // A count that the run did not make is not zero (RunCommand.report).
        def counted(count: Option[Long], one: String, many: String): String =
          count.fold(s"an unknown number of $many")(n => s"$n ${if (n == 1) one else many}")
        RunCommand.Stream.Out -> (s"$run reconciled the deletes of the source by the batch " +
          s"$batch: ${counted(counts.rowsRead, "key", "keys")} of the source read, " +
          s"${counted(counts.rowsWritten, "row", "rows")} of Silver marked deleted or brought " +
          s"back${RunCommand.written(outputs)}.")
      case _ => RunCommand.report(source, outcome)
    }
  }
}
