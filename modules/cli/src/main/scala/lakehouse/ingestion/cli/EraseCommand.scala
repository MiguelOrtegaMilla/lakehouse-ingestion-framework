package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Path

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config.{SecretResolver, SourceId}
import lakehouse.ingestion.core.control.{FailureClass, LeaseTiming, OperatorRequest}
import lakehouse.ingestion.engine.{Failures, FaultHooks}
import lakehouse.ingestion.engine.erasure.Erasures
import lakehouse.ingestion.engine.erasure.Erasures.Outcome
import lakehouse.ingestion.engine.silver.MaskKey

/**
 * The command `erase`: the rows of a person, deleted from the tables of a source by the keys
 * that a file has (`KeysFile`; ADR-0035). One source for each invocation: a person whose rows
 * several sources have is erased from each.
 *
 * It is an action of an operator, recorded with who asked for it and why, and it goes on for a
 * source that is disabled. It reads no source: it needs neither the connector of its source nor
 * the landing zone. What it needs of the secrets is the key that the source masks with, where
 * it masks, as a run of the source into Silver does: a key is told in Silver by its mask.
 *
 * '''Neither a key nor a value of a row is said''', on either output or in the log: what the
 * command says is how many keys it was given, and how many rows each table had of them. Nor is
 * the reason a place for them: it is kept with the run for as long as the control plane is,
 * and says the request by its reference.
 *
 * With `--dry-run` it deletes nothing, holds no lease and is no run: it says how many rows of
 * the keys each table has now.
 */
private[cli] object EraseCommand {

  /**
   * @param request who asks for the erasure and why; none, for a dry run
   * @param stop whether the process was asked to stop: an erasure that has not started, or
   *   that waits for the leases of the sequences that write its tables, stops, and ends in
   *   128 + the signal; one that deletes goes on to its end
   */
  def run(
      profilePath: Path,
      sourcesPath: Path,
      id: SourceId,
      keysFile: Path,
      request: Option[OperatorRequest],
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream,
      stop: Stop = Stop.Never,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits,
      hooks: FaultHooks = FaultHooks.Off
  ): Int =
    SourceCommand.prepared[(Option[MaskKey], Erasures.Keys)](
      profilePath,
      sourcesPath,
      id,
      secrets,
      out,
      err,
      reads = false,
      operator = true,
      done = "deleted",
      waits = waits,
      before = (profile, source) =>
        for {
          keys <- KeysFile.read(keysFile, source).left.map(why => Seq(s"--keys-file $why"))
          // The key of the masks of a source with no table of Silver is nobody's to ask for.
          key <-
            if (source.targets.silver.isEmpty) Right(None)
            else MaskKey.of(source, profile.masks, secrets).left.map(Seq(_))
        } yield (key, keys)
    ) { case (ready, (maskKey, keys)) =>
      val erasures = new Erasures(
        ready.database,
        ready.spark,
        ready.profile.lake.uri,
        LeaseTiming(ready.profile.leases.ttl),
        ready.profile.retries,
        ready.profile.compaction.leaseWait,
        hooks
      )
      request match {
        case None =>
          try {
            out.println(would(id, erasures.wouldErase(ready.source, ready.config, keys, maskKey)))
            Main.Exit.Ok
          } catch {
            // What it says of itself has no value of a row (`Failures`), and so no key.
            case Failures.Known(classed) =>
              err.println(s"error: ${Text.printable(classed.getMessage)}")
              exitOf(classed.failure)
          }
        case Some(asked) =>
          stop.requested match {
            case Some(signal) =>
              err.println(
                s"error: ${Stop.name(signal)} came before the erasure. Nothing was deleted."
              )
              128 + signal
            case None =>
              val outcome = erasures.erase(
                ready.source,
                ready.config,
                asked,
                keys,
                ready.sources,
                maskKey,
                () => stop.requested.nonEmpty
              )
              outcome match {
                case done: Outcome.Done => out.println(s"${capitalized(done.message)}.")
                case skipped: Outcome.Skipped => out.println(skippedFor(id, skipped))
                case Outcome.Failed(_, _, message, _) =>
                  err.println(s"error: ${Text.printable(message)}")
              }
              exitOf(outcome, stop.requested)
          }
      }
    }

  /** What a dry run says: how many rows of the keys each table has, and no more. */
  private[cli] def would(source: SourceId, dry: Erasures.Would): String = {
    def rows(count: Long): String = if (count == 1) "1 row" else s"$count rows"
    val keys = if (dry.keys == 1) "1 key" else s"${dry.keys} keys"
    val tables =
      if (dry.tables.isEmpty) s"${source.value} has no table yet, and there is nothing to delete"
      else dry.tables.map { case (table, _, count) => s"${rows(count)} from $table" }.mkString(", ")
    val untyped =
      if (dry.notOfSilver == 0) ""
      else
        s" ${if (dry.notOfSilver == 1) "1 of the keys is" else s"${dry.notOfSilver} of the keys are"} " +
          "no value of the key as Silver types it, and the key of no row of its table."
    s"An erasure of $keys of ${source.value} would delete now: $tables.$untyped It holds no " +
      "lease, and is no run: an erasure deletes what the tables have when it comes, and " +
      "nothing while a batch of the source is planned or its Silver is behind its Bronze. " +
      "Nothing was deleted."
  }

  private def skippedFor(source: SourceId, skipped: Outcome.Skipped): String = {
    val held = if (skipped.awaited) "waits for" else "holds"
    val what = skipped.table match {
      case Some(table) =>
        s"the run ${skipped.holder}, ${skipped.holderIs.fold("a run")(_.named)} of the table, " +
          s"$held the lease of the compaction of $table"
      case None => s"the run ${skipped.holder} $held the lease of the source"
    }
    s"The run ${skipped.run} of ${source.value} was skipped: $what until ${skipped.until}, " +
      "unless it is renewed. An erasure takes the lease of its source and that of each of " +
      "its tables before it deletes anything, and none of them while one is held. Nothing " +
      "was deleted; ask again once that run has ended."
  }

  /**
   * The code of an erasure, by how it ended (discovery §14.1).
   *
   * @param signal the signal that asked the process to stop, if one did: what an erasure that
   *   stopped for it ends in, as one that it came before does
   */
  private[cli] def exitOf(outcome: Outcome, signal: Option[Int] = None): Int = outcome match {
    case _: Outcome.Done => Main.Exit.Ok
    case _: Outcome.Skipped => Main.Exit.SkippedLocked
    case Outcome.Failed(_, _, _, true) => signal.fold(Main.Exit.Transient)(128 + _)
    case Outcome.Failed(_, failure, _, _) => exitOf(failure)
  }

  private def exitOf(failure: FailureClass): Int = failure match {
    case FailureClass.Transient | FailureClass.Conflict => Main.Exit.Transient
    case FailureClass.Permanent => Main.Exit.Permanent
    case FailureClass.Data => Main.Exit.DataThreshold
    case FailureClass.Internal => Main.Exit.Internal
  }

  private def capitalized(text: String): String = text.take(1).toUpperCase + text.drop(1)
}
