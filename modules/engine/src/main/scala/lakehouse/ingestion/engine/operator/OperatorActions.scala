package lakehouse.ingestion.engine.operator

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import scala.util.control.NonFatal

import io.circe.Json
import lakehouse.ingestion.core.config.ConfigVersion.BreakingChange
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  ConnectorKind,
  Deletes,
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  Source,
  SourceId,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{
  Application,
  Backfills,
  Batches,
  ConfigSnapshots,
  ControlDatabase,
  ControlSchema,
  LeasedRun,
  LeaseLostException,
  ProcessedFiles,
  Recoveries,
  Runs,
  SavedStates,
  SourceStates,
  StateChanges
}
import lakehouse.ingestion.engine.delta.BatchLookup.Found
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.delta.{
  BatchLookup,
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  Lake,
  SequenceState,
  SequenceStates,
  StateSaver
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.{SilverCursor, SilverStaging}
import lakehouse.ingestion.engine.{
  EpochAnnouncement,
  Failures,
  FaultHooks,
  LogContext,
  RecoverPoint,
  ResetPoint,
  RunEnded,
  RunRetries
}
import lakehouse.ingestion.logstore.CommitContext
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/**
 * What an operator does to a source (ADR-0021). Each action is a run of a kind of its own, under
 * the lease of the sequence that it acts on: it takes the lease, or is recorded as skipped while
 * a run holds it; it announces its epoch before it asks a table anything, so that a run that held
 * the lease before commits nothing after; and it changes what it changes in one transaction under
 * that epoch, with the end of its run and the release of its lease.
 *
 * @param lake the root of the lake of the profile, where the configuration of a source names its
 *   table
 * @param retries for how long an action tries again after a failure that may pass, before the
 *   transaction that ends it, and how far apart (ADR-0022 §5): those of the profile
 * @param kinds the kinds of source of the application: what makes a moment into the watermark
 *   of a source
 */
final class OperatorActions(
    database: ControlDatabase,
    spark: SparkSession,
    lake: RootUri,
    timing: LeaseTiming,
    retries: Profile.Retries,
    kinds: Seq[ConnectorKind],
    hooks: FaultHooks = FaultHooks.Off,
    statesOf: (SparkSession, DeltaTableTransactions) => SequenceStates =
      new KernelSequenceStates(_, _)
) {
  import OperatorActions._

  private val locator = new PathTableLocator(lake)
  // The configuration that Delta hands the LogStore: where its coordination store is.
  private val hadoop = spark.sessionState.newHadoopConf()
  private val tables = new DeltaTableTransactions(spark)
  private val lookup = new BatchLookup(tables, () => hadoop)
  private val confinement = new Lake(lake, hadoop)
  // What a table has saved of a sequence, and how a reset says the state that it sets.
  private val states: SequenceStates = statesOf(spark, tables)
  private lazy val controlPlane = database.run(ControlSchema.identity)
  // What saves the state of a sequence in its table, for `save`.
  private val saver = new StateSaver(database, tables, states)

  /**
   * Gives up the batch of a sequence of `source` that is planned, if it is `seq` and the table
   * that it was planned for does not have it (ADR-0021 §2): of the regular sequence, or of that of
   * a backfill, the chunk that is planned, under the lease of the backfill. A backfill that is not
   * there is refused, as having no batch.
   *
   * The table is the one that the batch was planned for (`ingestion_batch.target_table`), wherever
   * the configuration has the table of the source by now. A batch that it has is committed by the
   * next run, never given up. One whose table cannot be read is not given up either: whether its
   * rows are there is not known.
   *
   * A batch of Silver has the staging of its source swept first, wherever its directory is
   * there, under the lease of the action, which is asked for it before anything is deleted, and
   * is given up after (`SilverStaging.swept`): what the batch staged, and the files that a write
   * of it that stopped before its commit left, are deleted with it, and not when a run of the
   * source comes next, which may be long after. An action that stops between the two leaves the
   * batch planned with nothing staged, which no run finishes, and which the action, asked again,
   * gives up. One that fails after it deleted something, by its lease lost or for any other
   * reason, says what it deleted, in place of saying that nothing was changed.
   *
   * @param config the configuration that the run is recorded with. It is not compared with the
   *   one that the batch was planned under: giving up a batch planned under another is what the
   *   action is for
   * @param backfill the backfill whose chunk is given up; none, for the regular sequence
   * @param layer the layer of the sequence: Bronze, unless the batch is one of Silver (ADR-0028
   *   §13), which has no backfill
   */
  def abandon(
      source: Source,
      config: ConfigVersion,
      seq: BatchSeq,
      request: OperatorRequest,
      backfill: Option[BackfillId] = None,
      layer: Layer = Layer.Bronze
  ): Outcome = {
    require(
      backfill.isEmpty || layer == Layer.Bronze,
      s"a backfill is of Bronze, and not of $layer"
    )
    val start =
      starting(source, config, RunKind.Abandon, request, layer).copy(backfill = backfill)
    // What runs next on the sequence: it commits a batch that its table has, or plans anew.
    val next = backfill.fold(nextRunOf(layer))(id => s"the next run of the backfill $id")
    // What the action deleted before the transaction that gives the batch up, at any of its
    // attempts: said however it then fails, in place of that nothing was changed.
    val deleted = new AtomicReference[Option[Deleted]](None)
    held(start, config, () => deleted.get.map(_.changed)) { (leased, retried) =>
      // Its lines are of the batch that it is asked to give up.
      LogContext.batch(Some(seq), spark.sparkContext)
      val missing =
        backfill.filter(id => database.run(Backfills.find(_, source.id, start.layer, id)).isEmpty)
      missing match {
        case Some(id) =>
          refuse(
            leased,
            s"${source.id} has no backfill $id: there is no batch $seq of ${start.txnAppId} to " +
              "give up, and nothing was changed",
            retried
          )
        case None => givenUp(leased, retried, source, seq, request, next, deleted)
      }
    }
  }

  /**
   * The planned batch of the sequence of the run, given up if it is `seq` and not written.
   *
   * @param deleted what the action has deleted, once it has
   */
  private def givenUp(
      leased: LeasedRun,
      retried: RunRetries,
      source: Source,
      seq: BatchSeq,
      request: OperatorRequest,
      next: String,
      deleted: AtomicReference[Option[Deleted]]
  ): Outcome = {
    val start = leased.start
    leased.planned() match {
      case None =>
        refuse(
          leased,
          s"no batch of ${start.txnAppId} is planned: there is no batch $seq to give up, " +
            "and nothing was changed",
          retried
        )
      case Some(planned) if planned.id.seq != seq =>
        refuse(
          leased,
          s"the batch of ${start.txnAppId} that is planned is ${planned.id.seq}, and not " +
            s"$seq: an operator gives up the batch that was looked at, and nothing was changed",
          retried
        )
      case Some(planned) =>
        val table = planned.target.fold(locator.locate(tableOf(source, start.layer))) { uri =>
          TableLocation
            .stored(uri)
            .fold(
              reason => throw new IllegalStateException(s"the batch ${planned.id} names $reason"),
              identity
            )
        }
        lookup.of(table, planned.id) match {
          case Found.Written =>
            refuse(
              leased,
              s"the batch ${planned.id} is in ${table.uri}, which it was planned for: its " +
                "rows are written, and a batch whose rows are written is committed, never " +
                s"given up. Nothing was changed: $next commits it, with nothing read, " +
                "where the commit that has it is of this control plane; the batch of " +
                "another is not taken, and that run says what an operator does about it " +
                "(ADR-0005, ADR-0037 §8)",
              retried
            )
          case Found.Unknown(why) =>
            fail(
              leased,
              FailureClass.Transient,
              s"$why. The batch ${planned.id} was not given up, since its rows may be " +
                "there: once the table can be read, ask again",
              retried
            )
          case Found.NotWritten =>
            // What the staging holds is deleted first, and the batch is given up after: never
            // the other way round, which a run that stops between the two would leave as rows
            // that nothing says are there.
            if (start.layer == Layer.Silver) {
              val staging = stagingOf(source)
              val files = sweptStaging(leased, source)
              if (files > 0) {
                log.info(
                  s"the run ${start.id} deleted what the staging of ${source.id} at " +
                    s"${staging.uri} held ($files files), and gives ${planned.id} up next"
                )
                deleted.set(
                  Some(
                    Deleted(
                      s"What the staging of the source at ${staging.uri} held was deleted",
                      s"the batch ${planned.id} was not given up: it is planned still. Give " +
                        s"it up again (abandon-batch --source ${source.id} --batch " +
                        s"${planned.id.seq} --reason <text> --layer silver)"
                    )
                  )
                )
              }
            }
            // Made for each time the transaction is, with the retries made by then.
            def end = RunEnd.Succeeded(retried.into(RunCounts.Nothing))
            if (leased.abandon(planned.id, request.reason, None, end)) {
              val done = s"the batch ${planned.id} was given up by the run ${start.id}, " +
                s"asked by ${request.requestedBy}: ${request.reason}. ${table.uri} does " +
                s"not have it, and $next plans the next batch from its " +
                (if (start.backfill.isEmpty) "state as it is"
                 else "progress as it is: the window of this one, again") +
                deleted.get.fold("")(_ =>
                  s". What the staging of the source at ${stagingOf(source).uri} held was " +
                    "deleted before the batch was given up"
                )
              log.info(done)
              Outcome.Done(start.id, done)
            } else lost(start, LeaseLoss.TakenOver, deleted.get.map(_.notDone))
        }
    }
  }

  /**
   * Resets the state of the regular sequence of `source` (ADR-0021 §3): its watermark is set,
   * forgotten or kept, as `to` says, and the configuration that it is given is the one that
   * later runs are compared with. That is how a change that Bronze cannot follow is let through.
   *
   * The last batch committed does not move, and the next batch has the next number: a sequence
   * that started again would be skipped by every table that it wrote. The files that were taken
   * stay taken. It is refused while a batch is planned, and for a source that has no state.
   *
   * What it lets through is said with the outcome. When the watermark is kept across such a
   * change, so are its risks: a Bronze table that is another has none of the history, and a
   * watermark kept for another column skips rows if that column does not mean what the old one
   * did.
   */
  def reset(
      source: Source,
      config: ConfigVersion,
      to: WatermarkReset,
      request: OperatorRequest
  ): Outcome = {
    val start = starting(source, config, RunKind.Reset, request, Layer.Bronze)
    resetState(start, source, config, request)(before =>
      watermarkOf(source, before.watermark, to)
    ) { (before, watermark, through) =>
      val said = s"Its watermark was ${shown(before.watermark)} and is ${shown(watermark)}; " +
        "the last batch committed"
      (said, if (to == WatermarkReset.Keep) risks(through) else Nil)
    }
  }

  /**
   * Resets the state of the sequence of `source` in Silver (ADR-0028 §13, ADR-0021 §3): its
   * cursor is forgotten, and with it the fingerprint of the key of `hmac` that masked its rows,
   * and the configuration that it is given is the one that later runs are compared with. That is
   * how a change that Silver cannot follow is let through, and how the rows of a source are
   * masked with another key: the next run into Silver makes them all again from Bronze (a
   * rebuild with no cursor), with the key that it is given, and keeps no mark of a
   * reconciliation (§9). A state with no cursor, as one reset already, is reset again: its
   * configuration is that of this run.
   *
   * The numbers of the sequence go on, as in Bronze. It is refused while a batch is planned, and
   * for a source with no state in Silver. The key of `hmac` is not read: the action is the way
   * on for a key that is lost. For a source whose deletes are found by its keys, the outcome
   * warns that it is to be reconciled after the next run.
   *
   * The staging of the source is swept, wherever its directory is there, under the lease of the
   * action and before the state is reset (`SilverStaging.swept`): what a batch that is no longer
   * planned left there, and the files that a write that stopped before its commit left, are
   * deleted, so that a source that is reset and not run again keeps nothing there. One that
   * fails after it deleted something, whatever it fails for, says what it deleted.
   */
  def resetSilver(source: Source, config: ConfigVersion, request: OperatorRequest): Outcome = {
    val start = starting(source, config, RunKind.Reset, request, Layer.Silver)
    resetState(start, source, config, request)(_ => Right(None)) { (before, _, _) =>
      val cursor = before.watermark.map { json =>
        SilverCursor
          .of(json)
          .fold(
            reason => throw new IllegalStateException(s"the state of ${start.txnAppId} $reason"),
            identity
          )
      }
      val said = cursor.fold("It had no cursor, and has none")(at =>
        s"Silver had the changes of the source up to the version ${at.bronzeVersion} of its " +
          "table of Bronze, and its cursor is forgotten, with the fingerprint of the key that " +
          "masked its rows"
      ) + ": the next run into Silver makes the rows of the source again from all that Bronze " +
        "has, masked with the key that it is given; the last batch committed"
      val reconcile = Option.when(source.deletes.contains(Deletes.KeyReconciliation))(
        s"the deletes of ${source.id} are found by its keys, and what a reconciliation marked " +
          "is in Silver alone: the next run into Silver brings those rows back as they are in " +
          "Bronze, until a reconciliation marks them again. Run reconcile-deletes after it"
      )
      (said, reconcile.toSeq)
    }
  }

  /**
   * Resets the state of the sequence of `start`, under its lease, with the configuration of the
   * run as the one that later runs are compared with.
   *
   * @param watermark the watermark that the reset leaves, of the state as it was; or why it
   *   cannot
   * @param said what is said of the watermark, up to "the last batch committed", and what is
   *   warned of, of the state as it was, the watermark that the reset leaves, and the breaking
   *   changes that it lets through
   */
  private def resetState(
      start: RunStart,
      source: Source,
      config: ConfigVersion,
      request: OperatorRequest
  )(
      watermark: SourceState => Either[String, Option[Json]]
  )(said: (SourceState, Option[Json], Seq[BreakingChange]) => (String, Seq[String])): Outcome = {
    // What the action deleted before the transaction that resets the state, at any of its
    // attempts: said however it then fails, in place of that nothing was changed.
    val deleted = new AtomicReference[Option[Deleted]](None)
    // And what it said to the table of the sequence before that transaction, or may have:
    // said however it then fails, since every run of the source is refused until the control
    // plane has it too (ADR-0037 §9).
    val told = new AtomicReference[Option[String]](None)
    def changed: Option[Changed] = {
      val swept = deleted.get
      told.get.fold(swept.map(_.changed)) { said =>
        Some(
          Changed(
            notDone = s"$said, and the control plane does not have it: every run of the " +
              "source is refused until the action is asked again as it was, which ends in " +
              "the control plane" + swept.fold("")(". " + _.notDone),
            beforeItsEnd = s"$said: where the control plane does not have it, every run of " +
              "the source is refused until the action is asked again as it was" +
              swept.fold("")(". " + _.beforeItsEnd)
          )
        )
      }
    }
    held(start, config, () => changed) { (leased, retried) =>
      leased.planned() match {
        case Some(planned) =>
          refuse(
            leased,
            s"the batch ${planned.id} is planned: the state of a source is not reset while a " +
              "batch is, since that batch is the next run's to finish under the configuration " +
              s"it was planned under, or an operator's to give up first (abandon-batch" +
              s"${layerOption(start.layer)}). Nothing was changed",
            retried
          )
        case None =>
          database.run(SourceStates.find(_, source.id, start.layer)) match {
            case None =>
              refuse(
                leased,
                s"${source.id} has no state in ${start.layer.name}: no batch of it was ever " +
                  "committed, and there is nothing to reset. " +
                  (start.layer match {
                    case Layer.Bronze =>
                      "Where its first batch starts is load.watermark.start. "
                    case Layer.Silver =>
                      "Its first run into Silver makes its rows of all that Bronze has. "
                  }) + "Nothing was changed",
                retried
              )
            case Some(before) =>
              watermark(before) match {
                case Left(why) => refuse(leased, s"$why. Nothing was changed", retried)
                case Right(after) =>
                  val through = database
                    .run(ConfigSnapshots.ofState(_, source.id, start.layer))
                    .toSeq
                    .flatMap(last => ConfigVersion.breakingChanges(last.content, config))
                    .filter(SourceLayer.cannotFollow(_, start.layer))
                  val (ofTheWatermark, warnings) = said(before, after, through)
                  // What the table of the sequence has of it, asked under the lease and before
                  // anything is changed: what later runs hold the table to (ADR-0037 §7). An
                  // operator who resets the state of a source whose table was lost, replaced
                  // or given anew answers for the table as it is, within what this control
                  // plane wrote.
                  val table = locator.locate(tableOf(source, start.layer))
                  confinement.confine(table)
                  val seen = seenOf(start, table)
                  val saved = savedIn(start, table)
                  // Before anything is said anywhere: what the control plane would refuse
                  // to store is not said to the table first.
                  after.foreach(Batches.readable("watermark", _))
                  // No batch is planned: what the staging holds is of none, and is deleted
                  // while the action has the lease, which it gives up with the reset.
                  if (start.layer == Layer.Silver) {
                    val staging = stagingOf(source)
                    val files = sweptStaging(leased, source)
                    if (files > 0) {
                      log.info(
                        s"the run ${start.id} deleted what the staging of ${source.id} at " +
                          s"${staging.uri} held ($files files), of no batch that is planned"
                      )
                      deleted.set(
                        Some(
                          Deleted(
                            s"What the staging of the source at ${staging.uri} held, of no " +
                              "batch that is planned, was deleted",
                            s"the state of ${start.txnAppId} was not reset: ask again"
                          )
                        )
                      )
                    }
                  }
                  // The table first, and then the control plane (ADR-0037 §9): an action that
                  // stops between the two leaves the table ahead of the control plane, which
                  // every run refuses, and which the action asked again as it was finishes.
                  hooks.resetting(ResetPoint.BeforeItsState, start)
                  saved.foreach(sayToItsTable(leased, table, seen, _, after, told))
                  hooks.resetting(ResetPoint.AfterItsState, start)
                  if (leased.reset(before, after, retried.into(RunCounts.Nothing), Some(seen))) {
                    val done = s"the state of ${start.txnAppId} was reset by the run " +
                      s"${start.id}, asked by ${request.requestedBy}: ${request.reason}. " +
                      s"$ofTheWatermark is still ${before.lastCommitted}, and the next one is " +
                      s"${before.lastCommitted.value + 1}. The configuration of this run is " +
                      "the one that later runs are compared with, and it lets " +
                      (if (through.isEmpty) "no breaking change through"
                       else s"through: ${through.map(_.message).mkString("; ")}") +
                      deleted.get.fold("")(_ =>
                        s". What the staging of the source at ${stagingOf(source).uri} held, of " +
                          "no batch that is planned, was deleted"
                      )
                    log.info(done)
                    warnings.foreach(warning => log.warn(warning))
                    Outcome.Done(start.id, done, warnings)
                  } else lost(start, LeaseLoss.TakenOver, changed.map(_.notDone))
              }
          }
      }
    }
  }

  /**
   * What the table of the sequence of a reset has of it: its last batch there, which is one
   * that this control plane committed, or none.
   *
   * A reset is how an operator goes on from a table that has less than the control plane wrote
   * to it, and never how one takes over a table that another wrote (ADR-0037 §7, §10): a table
   * whose last batch of the sequence is one that this control plane gave up, has planned, or
   * never numbered was written under another control plane, or under a copy of this one, and a
   * reset that recorded it as seen would let the next run go on after rows that nobody of this
   * control plane wrote.
   *
   * @throws RunFailedException a permanent failure, for a table with such a batch. Nothing was
   *   changed
   */
  private def seenOf(start: RunStart, table: TableLocation): StateChanges.TableSeen = {
    val has = tables.lastVersion(table, start.txnAppId)
    has.foreach { last =>
      val status = BatchSeq
        .of(last)
        .toOption
        .flatMap(seq => database.run(Batches.find(_, BatchId(start.txnAppId, seq))))
        .map(_.status)
      if (!status.contains(BatchStatus.Committed))
        throw RunFailedException.permanent(
          s"the table at ${table.uri} has the batches of ${start.txnAppId} up to #$last, and " +
            "this control plane " +
            status.fold("has no batch of that number")(is => s"has that batch as ${is.name}") +
            ": it was written there under another control plane, or under a copy of this " +
            "one, which two control planes over one lake are (ADR-0037 §10). A reset goes on " +
            "from a table that has what this control plane committed, or less, and takes over " +
            "nothing that another wrote. Where this control plane is the one that goes on " +
            "with the table, and the other is stopped for good, an operator takes the table " +
            s"over (${recovering(start)}). Nothing was changed"
        )
    }
    StateChanges.TableSeen(table.uri, has)
  }

  /** The command that recovers the state of the sequence of a run, but for its profile. */
  private def recovering(start: RunStart): String = {
    val layer = if (start.layer == Layer.Silver) " --layer silver" else ""
    s"recover-state --source ${start.source}$layer --reason <text>"
  }

  /**
   * What the table of the sequence of a reset has saved of it, which the reset says its state
   * in place of: a state, or none. Nothing at all, where there is no table: the state is then
   * set in the control plane alone (ADR-0037 §9).
   *
   * @throws RunFailedException a permanent failure, for a table that does not keep the state of
   *   its sequences, and for one that has under the name of the sequence what this version
   *   does not read: nothing is said over either. Nothing was changed
   */
  private def savedIn(start: RunStart, table: TableLocation): Option[Option[SequenceState]] =
    states.read(table, start.txnAppId) match {
      case Read.NoTable => None
      case Read.Beginning => Some(None)
      // The state of the sequence, as its table has it: of this control plane and of a run
      // that it has, or the table was taken over, and a reset takes nothing back (§10).
      case Read.Saved(said) =>
        val under = said.batch.fold("before its first batch")(batch => s"under the batch #$batch")
        def takenOver(why: String): Nothing = throw RunFailedException.permanent(
          s"the table at ${table.uri} has a state of ${start.txnAppId} saved $under, and " +
            s"$why (ADR-0037 §10). A reset says its state in place of one of this control " +
            "plane, and takes over nothing that another said. Where this control plane is the " +
            "one that goes on with the table, and the other is stopped for good, an operator " +
            s"takes the table over (${recovering(start)}). Nothing was changed"
        )
        if (said.state.controlPlane != controlPlane)
          takenOver(
            s"it is of the control plane ${said.state.controlPlane}, and this one is " +
              s"$controlPlane: another control plane took the table over"
          )
        if (database.run(Runs.find(_, said.run)).isEmpty)
          takenOver(
            s"it is of the run ${said.run}, which this control plane does not have: a copy of " +
              "this control plane, or the one that this is a copy of, took the table over"
          )
        Some(Some(said))
      case Read.InItsCommit(_, before) => Some(before)
      // A state, of a batch that the table does not have: the reset says its own in its place.
      case Read.Unreadable(_, Some(saved)) => Some(Some(saved))
      case Read.NotKept =>
        throw RunFailedException.permanent(
          s"the table at ${table.uri} does not keep the state of the sequences that write it: " +
            s"it does not have the feature ${KernelSequenceStates.Feature} of Delta, which the " +
            "engine gives a table with its first write (ADR-0037 §5). It was made by a version " +
            "of the engine before this one, or by something else, and this version does not " +
            "write it, nor say a state to it. Give the source a table that this version " +
            "makes. Nothing was changed"
        )
      case Read.Unreadable(why, None) =>
        throw RunFailedException.permanent(
          s"the table at ${table.uri} has no state of ${start.txnAppId} that can be read: " +
            s"$why. It was written by another version of the engine, or by something else, " +
            "and a reset says no state over what it cannot read: the version that wrote it " +
            "reads it. Nothing was changed"
        )
    }

  /**
   * Says to the table of the sequence the state that a reset sets, under the last batch of the
   * sequence that the table has, in place of what the table had saved of it, and in a commit
   * of the run under the epoch of its lease. From then on that is the state of the sequence in
   * its table, over what the commit of that batch says, until the next batch commits
   * (ADR-0037 §3).
   *
   * Nothing is said where the table says that state under that batch already: by this action
   * at an attempt before, or by one that was asked before it and stopped before the control
   * plane had it, which this one, asked as that one was, finishes.
   *
   * @param inPlaceOf what the action read as saved of the sequence
   * @throws RunFailedException a transient failure, where the table has another state saved by
   *   the time of the commit, or other writers took every version asked for: the action reads
   *   the table again
   */
  private def sayToItsTable(
      leased: LeasedRun,
      table: TableLocation,
      seen: StateChanges.TableSeen,
      inPlaceOf: Option[SequenceState],
      watermark: Option[Json],
      told: AtomicReference[Option[String]]
  ): Unit = {
    val start = leased.start
    val state = CommitMetadata.State(controlPlane, watermark)
    val batch = seen.transaction.flatMap(BatchSeq.of(_).toOption)
    val under =
      batch.fold("before the first batch of the sequence there")(last => s"under the batch #$last")
    // What a failure of the action says from here on, in place of that nothing was changed.
    def tells(how: String): Unit = told.set(
      Some(
        s"The table at ${table.uri} $how the state that the action sets for " +
          s"${start.txnAppId}, $under"
      )
    )
    if (inPlaceOf.exists(there => there.batch == batch && there.state == state))
      tells("says")
    else {
      val mine = SequenceState(batch, state, start.id, SequenceState.From.ResetState)
      // What would not be read back as it is said is not said: nothing reads it after.
      if (!SequenceState.parse(SequenceState.render(mine)).contains(mine))
        throw new IllegalStateException(
          s"the state that the run ${start.id} sets for ${start.txnAppId} is not read back as " +
            "it is written, and is not said to its table"
        )
      val by = CommitContext.forRun(
        start.id.uuid,
        WriterEpoch(start.leaseKey.value, leased.epoch.value)
      )
      val answer =
        try states.say(table, start.txnAppId, mine, inPlaceOf, by)
        catch {
          // A commit that failed may be in the table all the same, with its answer lost.
          case NonFatal(failed) =>
            tells("may say")
            throw failed
        }
      answer match {
        case Answer.Said(version, _) =>
          tells("says")
          log.info(
            s"the run ${start.id} said the state that it sets for ${start.txnAppId} to the " +
              s"table at ${table.uri}, at its version $version, $under"
          )
        case Answer.Anothers(_) =>
          throw RunFailedException.transient(
            s"the table at ${table.uri} has another state saved for ${start.txnAppId} than " +
              s"the run ${start.id} read there: it was said meanwhile, and the table is read again"
          )
        case Answer.VersionLost(times) =>
          throw RunFailedException.transient(
            s"the state of ${start.txnAppId} was not said to the table at ${table.uri}: other " +
              s"writers took the version that was asked for, $times times over"
          )
        case Answer.OutOfTurn(refusal) => throw refusal
      }
    }
  }

  // What `recover-state` finds of a sequence: what its action acts on, and what its dry run
  // says.
  private val recovery =
    new StateRecovery(database, tables, states, locator, confinement, () => controlPlane)

  /**
   * What there is of the sequence `of` to recover, with the files that the rows of its table
   * name and the backfills that the table has: what `recover-state --dry-run` says. It takes
   * no lease and is no run: it is a picture of a moment, which a run of the sequence, or an
   * action on it, may change (decided 2027-01-01).
   */
  def wouldRecover(of: StateRecovery.Of): WouldRecover = {
    val look = recovery.look(of)
    val regular = of.backfill.isEmpty
    // The files that a recovery would record: none, where it would record nothing.
    val recording = look match {
      case StateRecovery.Look.Recoverable(_, todo) => Some(todo.staysPlanned)
      case StateRecovery.Look.Lost(_, _, todo, _) => Some(todo.staysPlanned)
      case _: StateRecovery.Look.Well | _: StateRecovery.Look.Refused => None
    }
    WouldRecover(
      look,
      files = if (regular) recording.flatMap(filesOf(of, _)) else None,
      backfills = if (regular) recovery.backfillsIn(of) else Vector.empty
    )
  }

  /**
   * Recovers the state of the sequence `of` from the table that it writes (ADR-0037 §9), for
   * a control plane that does not have what the table has: one that was made anew over the
   * lake, or restored from a copy that is earlier than the table; or for a table that another
   * control plane, which is stopped for good, wrote or took over.
   *
   * Where a run of the sequence would go on as things are there is nothing to recover: it is
   * said, and nothing is touched, with no run (`Recovered.Well`). Where there is, the action
   * is a run of the kind `recover`, under the lease of the sequence, which looks again once
   * it holds it. '''The table first, and then the control plane''': it says the state to the
   * table as that of this control plane and of its own run, under the last batch of the
   * sequence that the table has, and then writes down, in one transaction with the end of
   * its run, the state, the floor of the numbers of the sequence, the files that the rows of
   * the table name, and what it did (`LeasedRun.recover`). An action that stops between the
   * two leaves the table saying a state that the control plane does not have, which every
   * run refuses, and which the action, asked again, finishes.
   *
   * A state that nothing says is '''lost''': the action is refused, with nothing written,
   * unless it is given one (`given`): a watermark, none, or the one that this control plane
   * has, for a source in Bronze; none alone for one in Silver, whose next run then makes its
   * rows again from all that Bronze has. A state that the table says is never given.
   *
   * @param config the configuration that the run is recorded with, which is the one that
   *   later runs are compared with where the state of a source is set
   * @param given the state to go on from, for a state that is lost
   */
  def recover(
      of: StateRecovery.Of,
      config: ConfigVersion,
      request: OperatorRequest,
      given: Option[WatermarkReset] = None
  ): Recovered =
    recovery.look(of) match {
      case StateRecovery.Look.Well(sequence, said) if given.isEmpty =>
        log.info(s"nothing of $sequence is recovered: $said")
        Recovered.Well(sequence, said)
      case _ => Recovered.By(of.sequence, recovered(of, config, request, given))
    }

  /** The run of a recovery, for a sequence that a look found something of. */
  private def recovered(
      of: StateRecovery.Of,
      config: ConfigVersion,
      request: OperatorRequest,
      given: Option[WatermarkReset]
  ): Outcome = {
    import StateRecovery.Look
    val source = of.source
    val start = RunStart(
      RunId.generate(),
      source.id,
      of.layer,
      RunKind.Recover,
      Application.instance,
      Application.version,
      config.hash,
      Some(request),
      backfill = of.backfill
    )
    // What the action said to the table of the sequence before the transaction that ends it,
    // or may have: said however it then fails, since every run of the sequence is refused
    // until the control plane has it too.
    val told = new AtomicReference[Option[String]](None)
    def changed: Option[Changed] = told.get.map { said =>
      Changed(
        notDone = s"$said, and the control plane does not have it: every run of the " +
          "sequence is refused until the action is asked again, which ends in the control plane",
        beforeItsEnd = s"$said: where the control plane does not have it, every run of the " +
          "sequence is refused until the action is asked again"
      )
    }
    val options = of.layer match {
      case Layer.Bronze => "--watermark <time>, --forget-watermark or --keep-watermark"
      case Layer.Silver => "--rebuild"
    }
    held(start, config, () => changed) { (leased, retried) =>
      recovery.look(of) match {
        case Look.Well(_, said) if given.isEmpty =>
          if (leased.finish(RunEnd.Succeeded(retried.into(RunCounts.Nothing)))) {
            val done = s"nothing of ${start.txnAppId} was recovered by the run ${start.id}: " +
              s"$said. Nothing was changed"
            log.info(done)
            Outcome.Done(start.id, done)
          } else lost(start, LeaseLoss.TakenOver, None)
        case Look.Well(_, said) =>
          refuse(
            leased,
            s"$said: there is nothing to recover, and no state to give ($options is for a " +
              "state that is lost). To set the state of a source whose table and control " +
              s"plane say the same, reset it (reset-state --source ${source.id}${of.option}). Nothing " +
              "was changed",
            retried
          )
        case Look.Refused(_, why) => refuse(leased, s"$why. Nothing was changed", retried)
        case Look.Recoverable(_, todo) if given.nonEmpty =>
          // What the table says may be what this action gave: at an attempt before of this
          // run, or by a run of before that said it and did not end. It is then finished as
          // it was asked, and written down as given.
          val gaveIt = todo.saved.filter { there =>
            there.from == SequenceState.From.RecoverState &&
            there.state.controlPlane == controlPlane &&
            todo.taken.exists(_._2 == there.state) &&
            database
              .run(Runs.find(_, there.run))
              .exists(by =>
                by.start.kind == RunKind.Recover && by.txnAppId == start.txnAppId &&
                  by.status != RunStatus.Succeeded
              )
          }
          val asGiven = gaveIt.flatMap { there =>
            givenFor(of, todo.before, given.get, forgottenAlone = false).toOption
              .filter(_ == there.state.watermark && there.state.backfill.isEmpty)
          }
          asGiven match {
            case Some(_) =>
              val state = todo.taken.map(_._2).get
              acted(
                leased,
                retried,
                of,
                request,
                todo.copy(taken = Some(Recoveries.TakenFrom.Given -> state)),
                told
              )
            case None =>
              refuse(
                leased,
                s"${todo.found}. The state of ${start.txnAppId} is said there, and is the one " +
                  s"that is recovered: $options is for a state that is lost, and a state that " +
                  "a table says is not given by hand" +
                  gaveIt.fold("")(there =>
                    s" (it is the one that the run ${there.run} of recover-state gave, and " +
                      "did not end with: asked again without an option, or with the one " +
                      "that it was asked with, the action ends it)"
                  ) + ". Ask again without it; to go on from another state, reset it after " +
                  s"(reset-state --source ${source.id}${of.option}). " +
                  told.get.fold("Nothing was changed")(said => s"$said, by this run"),
                retried
              )
          }
        case Look.Recoverable(_, todo) => acted(leased, retried, of, request, todo, told)
        case Look.Lost(_, why, todo, forgottenAlone) =>
          val wayOn = (of.backfill, of.layer) match {
            case (Some(id), _) =>
              s"A backfill whose state is lost is not gone on with: its range is read again " +
                s"from its start, as a backfill of its own under another id than $id"
            case (None, Layer.Bronze) if forgottenAlone =>
              s"To go on with ${source.id} from its beginning (load.watermark.start), ask " +
                "again with --forget-watermark"
            case (None, Layer.Bronze) =>
              "An operator who knows where the source is to go on from says it: ask again " +
                "with --watermark <time>, with --forget-watermark, which starts again at " +
                "load.watermark.start, or with --keep-watermark, which keeps the one that " +
                "this control plane has. What the table has of the source stays, and the " +
                "files that its rows name are not read again"
            case (None, Layer.Silver) =>
              "Bronze has every row of the source, so its Silver is made again from it: ask " +
                "again with --rebuild, and the next run into Silver (run --source " +
                s"${source.id} --layer silver) makes the rows of the source again from all " +
                "that Bronze has. A row of Bronze whose commit the log of its table no " +
                "longer keeps, and whose batch this control plane does not have, is put " +
                "before every other image of its key, and that run says how many there are: " +
                "where a key has several such rows that the source itself does not order, " +
                "which of them Silver keeps is not decided"
          }
          given match {
            case None =>
              refuse(
                leased,
                s"$why. The state of ${start.txnAppId} is lost, and nothing is deduced. " +
                  s"$wayOn. Nothing was changed",
                retried
              )
            case Some(to) =>
              givenFor(of, todo.before, to, forgottenAlone) match {
                case Left(not) => refuse(leased, s"$why. $not. Nothing was changed", retried)
                case Right(watermark) =>
                  watermark.foreach(Batches.readable("watermark", _))
                  val state = CommitMetadata.State(controlPlane, watermark)
                  acted(leased, retried, of, request, todo.given(state), told)
              }
          }
      }
    }
  }

  /** The state that an operator gives for a sequence whose state is lost, or why not. */
  private def givenFor(
      of: StateRecovery.Of,
      before: Option[SourceState],
      to: WatermarkReset,
      forgottenAlone: Boolean
  ): Either[String, Option[Json]] = (of.backfill, of.layer, to) match {
    case (Some(id), _, _) =>
      Left(
        s"No state is given for a backfill: the range of $id is read again from its start, " +
          "as a backfill of its own under another id"
      )
    case (None, _, WatermarkReset.Forget) => Right(None)
    case (None, Layer.Silver, _) =>
      Left(
        "The state of a source in Silver is how far it has read Bronze, which no operator " +
          "gives: --rebuild is the one state that is given for it"
      )
    case (None, Layer.Bronze, _) if forgottenAlone =>
      Left("--forget-watermark is the one state that is given here")
    case (None, Layer.Bronze, WatermarkReset.Keep) =>
      before
        .map(_.watermark)
        .toRight(
          s"This control plane has no state of ${of.source.id} to keep: give it one " +
            "(--watermark <time>), or none (--forget-watermark)"
        )
    case (None, Layer.Bronze, at: WatermarkReset.At) => watermarkOf(of.source, None, at)
  }

  /** Those of `files` that the control plane has of a source, as taken or as failed. */
  private def knownAmong(
      of: StateRecovery.Of,
      files: Vector[ProcessedFiles.Named]
  ): Set[ProcessedFiles.Named] = database.run { connection =>
    files
      .groupBy(file => file.path.take(file.path.lastIndexOf('/').max(0)))
      .flatMap { case (directory, in) =>
        RelativePath.parse(directory).toOption.toVector.flatMap { at =>
          ProcessedFiles
            .among(connection, of.source.id, at, in.map(_.path.drop(directory.length + 1)))
            .map(file =>
              ProcessedFiles.Named(
                s"$directory/${file.name.value}",
                file.size,
                file.modifiedAt.toEpochMilli
              )
            )
        }
      }
      .toSet
  }

  /**
   * The files that the rows of the table of a source name, and those among them that the
   * control plane does not have: what a recovery records as taken.
   */
  private def namedBy(
      of: StateRecovery.Of,
      leaving: Option[BatchSeq]
  ): (Vector[ProcessedFiles.Named], Vector[ProcessedFiles.Named]) = {
    val named = recovery.filesNamed(of, spark, leaving)
    (named, named.filterNot(knownAmong(of, named)))
  }

  /** The files that the rows of the table of a source name, and those of its landing zone. */
  private def filesOf(of: StateRecovery.Of, leaving: Option[BatchSeq]): Option[FilesNamed] =
    Option.when(of.layer == Layer.Bronze && of.backfill.isEmpty && of.landed.nonEmpty) {
      val (named, unrecorded) = namedBy(of, leaving)
      val landed = of.landed.fold(Vector.empty[ProcessedFiles.Named])(_.apply())
      // What the next run reads is what neither a row names nor the control plane has.
      FilesNamed(
        named = named,
        unrecorded = unrecorded,
        readAgain = landed.filterNot(named.toSet ++ knownAmong(of, landed))
      )
    }

  /**
   * Does what a look under the lease found to do: the table first, and then the control plane.
   */
  private def acted(
      leased: LeasedRun,
      retried: RunRetries,
      of: StateRecovery.Of,
      request: OperatorRequest,
      todo: StateRecovery.Todo,
      told: AtomicReference[Option[String]]
  ): Outcome = {
    val start = leased.start
    val regular = of.backfill.isEmpty
    // What the rows of the table name, recorded as taken: a control plane that does not have
    // the batches that read them would read them again. But for those of a batch that stays
    // planned, which takes its own files when the run that finishes it commits it.
    val files = if (regular) namedBy(of, todo.staysPlanned)._2 else Vector.empty
    // The backfills that the table has and that are not as the control plane has them: said,
    // and written down, and no reason to fail.
    val backfills =
      if (regular) recovery.backfillsIn(of).filterNot(_.isInstanceOf[StateRecovery.Look.Well])
      else Vector.empty
    val sets: Option[LeasedRun.Recovery.State] =
      Option.when(todo.sets)(todo.taken).flatten.map { case (_, state) =>
        state.backfill match {
          case Some(its) =>
            LeasedRun.Recovery.OfBackfill(
              its.from,
              its.to,
              its.chunk,
              progress = state.watermark.getOrElse {
                throw new IllegalStateException(
                  s"the state of ${start.txnAppId} says nothing of how far it has read"
                )
              },
              batch = todo.last.getOrElse {
                throw new IllegalStateException(s"the table has no chunk of ${start.txnAppId}")
              },
              complete = its.complete
            )
          case None =>
            LeasedRun.Recovery.OfSource(
              state.watermark,
              todo.last.orElse(todo.before.map(_.lastCommitted)).getOrElse {
                throw new IllegalStateException(
                  s"${start.txnAppId} has no batch to keep its state under"
                )
              }
            )
        }
      }
    hooks.recovering(RecoverPoint.BeforeItsState, start)
    val said = todo.say.flatMap(sayRecovered(leased, todo, _, told))
    hooks.recovering(RecoverPoint.AfterItsState, start)
    // What the table has saved of the sequence under its last batch, once it says it as this
    // control plane's: written down as a look at the table (`SavedStates`).
    val found = for {
      batch <- todo.last
      (_, state) <- todo.taken if todo.there
      whose <- said
        .map(_ => SavedStates.Whose(SequenceState.From.RecoverState.name, controlPlane, start.id))
        .orElse(
          // Said already, by this action at an attempt before, or by one that did not end.
          todo.saved
            .filter(there =>
              todo.say.isEmpty && there.batch.contains(batch) && there.state == state
            )
            .map(there => SavedStates.Whose(there.from.name, there.state.controlPlane, there.run))
        )
      keepsLog <- tables.keepsLog(todo.table)
    } yield SavedStates.Found(
      todo.name,
      start.txnAppId,
      batch,
      SavedStates.Outcome.Saved,
      Some(whose),
      saidAt = said,
      commitAt = None,
      keepsLog = Some(keepsLog),
      writtenAt = None
    )
    val done = Recoveries.Done(
      todo.seen,
      todo.taken.map { case (from, state) =>
        from -> state.after.deepMerge(
          state.ofItsBackfill.fold(Json.obj())(its => Json.obj("backfill" -> its))
        )
      },
      todo.floor,
      answered = todo.answered,
      backfills = backfills.flatMap(_.sequence.backfill)
    )
    val written = LeasedRun.Recovery(
      done,
      state = sets,
      before = todo.before,
      abandoned = todo.abandoned,
      planned = todo.planned,
      files = files,
      found = found
    )
    if (leased.recover(written, retried.into(RunCounts.Nothing))) {
      val next = todo.floor.max(todo.before.fold(0L)(_.lastCommitted.value)) + 1
      val ofTheState = todo.taken match {
        case Some((Recoveries.TakenFrom.Plan, _)) =>
          s"The batch ${BatchId(start.txnAppId, todo.answered.get)} stays planned, and the " +
            "operator answers that what the table has under its number is the batch of that " +
            "plan: the next run of the sequence commits it with nothing read"
        case Some((from, state)) if todo.sets || todo.say.nonEmpty =>
          s"Its state is the one that " + (from match {
            case Recoveries.TakenFrom.SavedState => "the table has saved"
            case Recoveries.TakenFrom.Commit => "the commit of that batch says"
            case Recoveries.TakenFrom.Given => "was given"
            case _ => "the table says"
          }) + s": ${state.after.noSpaces}" +
            state.backfill.fold("")(its =>
              s", of a backfill from ${its.from} to ${its.to} in chunks of ${its.chunk}"
            )
        case _ if todo.answered.nonEmpty =>
          s"The batch ${BatchId(start.txnAppId, todo.answered.get)} stays planned, and the " +
            "operator answers for what the quarantine has under its number: the next run of " +
            "the sequence takes it"
        case _ => "Its state was not touched"
      }
      val message = s"the state of ${start.txnAppId} was recovered by the run ${start.id}, " +
        s"asked by ${request.requestedBy}: ${request.reason}. ${todo.found.capitalize}. " +
        s"$ofTheState. The next batch of the sequence is #$next" +
        todo.abandoned.fold("")(given =>
          s". The batch #${given._1}, which was planned, was given up"
        ) +
        (files.size match {
          case 0 => ""
          case 1 => ". 1 file that the rows of the table name is recorded as taken"
          case many => s". $many files that the rows of the table name are recorded as taken"
        }) +
        (if (todo.sets && regular)
           ". The configuration of this run is the one that later runs are compared with"
         else "")
      log.info(message)
      val warnings = backfills.map { look =>
        s"the table at ${todo.table.uri} has the backfill ${look.sequence}, which is not " +
          "as this control plane has it: " + (look match {
            case StateRecovery.Look.Refused(_, why) => why
            case StateRecovery.Look.Lost(_, why, _, _) => s"$why. Its state is lost"
            case StateRecovery.Look.Recoverable(_, its) => its.found
            case StateRecovery.Look.Well(_, its) => its
          }) + s". It is recovered on its own: ${of.copy(backfill = look.sequence.backfill).command}"
      }
      warnings.foreach(warning => log.warn(warning))
      Outcome.Done(start.id, message, warnings)
    } else
      lost(
        start,
        LeaseLoss.TakenOver,
        told.get.map(said => s"$said, and the control plane does not have it")
      )
  }

  /**
   * Says to the table of the sequence the state that a recovery takes, as that of this
   * control plane and of the run of the action, in place of what the table has saved of the
   * sequence, and in a commit of the run under the epoch of its lease (ADR-0037 §9).
   *
   * @return the version of the commit that said it
   * @throws RunFailedException a transient failure, where the table has another state saved by
   *   the time of the commit, or other writers took every version asked for: the action looks
   *   again
   */
  private def sayRecovered(
      leased: LeasedRun,
      todo: StateRecovery.Todo,
      say: StateRecovery.Say,
      told: AtomicReference[Option[String]]
  ): Option[Long] = {
    val start = leased.start
    val table = todo.table
    val under = say.batch.fold("before the first batch of the sequence there")(last =>
      s"under the batch #$last"
    )
    def tells(how: String): Unit = told.set(
      Some(
        s"The table at ${table.uri} $how the state that the action recovers for " +
          s"${start.txnAppId}, $under, as that of this control plane"
      )
    )
    val mine = SequenceState(say.batch, say.state, start.id, SequenceState.From.RecoverState)
    // What would not be read back as it is said is not said: nothing reads it after.
    if (!SequenceState.parse(SequenceState.render(mine)).contains(mine))
      throw new IllegalStateException(
        s"the state that the run ${start.id} recovers for ${start.txnAppId} is not read back " +
          "as it is written, and is not said to its table"
      )
    val by = CommitContext.forRun(
      start.id.uuid,
      WriterEpoch(start.leaseKey.value, leased.epoch.value)
    )
    val answer =
      try states.say(table, start.txnAppId, mine, todo.saved, by)
      catch {
        // A commit that failed may be in the table all the same, with its answer lost.
        case NonFatal(failed) =>
          tells("may say")
          throw failed
      }
    answer match {
      case Answer.Said(version, _) =>
        tells("says")
        log.info(
          s"the run ${start.id} said the state that it recovers for ${start.txnAppId} to the " +
            s"table at ${table.uri}, at its version $version, $under"
        )
        Some(version)
      case Answer.Anothers(_) =>
        throw RunFailedException.transient(
          s"the table at ${table.uri} has another state saved for ${start.txnAppId} than " +
            s"the run ${start.id} read there: it was said meanwhile, and the table is read again"
        )
      case Answer.VersionLost(times) =>
        throw RunFailedException.transient(
          s"the state of ${start.txnAppId} was not said to the table at ${table.uri}: other " +
            s"writers took the version that was asked for, $times times over"
        )
      case Answer.OutOfTurn(refusal) => throw refusal
    }
  }

  /**
   * Saves the state of every sequence of `source` in the table that it writes (ADR-0037 §2),
   * as an operator asks before a source is stopped or disabled for longer than its tables
   * keep their logs: its regular sequence in Bronze, that in Silver where it has a table
   * there, and each backfill of it, complete or not.
   *
   * It is what a vacuum of the table does for those sequences, by the same code
   * (`StateSaver`), and nothing else: nothing is deleted, and no checkpoint is written. Each
   * sequence has a run of its own, of the kind `save`, under the lease of the sequence, so
   * that the state that it saves is the last: no batch of it is committed meanwhile. Where a
   * run holds that lease, the run of that sequence is recorded as skipped, and nothing of it
   * is saved; the others are. Asked again, it finds what it saved, and says nothing to any
   * table.
   *
   * It is no action of an operator: it changes nothing of what a sequence is, and says
   * neither who asked for it nor why.
   *
   * @return how the run of each sequence ended, with what it found saved and what it saved, in
   *   the order Bronze, Silver, and the backfills by their ids
   */
  def save(source: Source, config: ConfigVersion): Vector[Saving] = {
    val regular = Layer.All.flatMap { layer =>
      SourceLayer.table(source, layer).map(table => (layer, Option.empty[BackfillId], table))
    }
    val backfills = database.run(Backfills.of(_, source.id)).flatMap { backfill =>
      SourceLayer
        .table(source, backfill.layer)
        .map(table => (backfill.layer, Some(backfill.id), table))
    }
    (regular ++ backfills).toVector.map { case (layer, backfill, name) =>
      saved(source.id, layer, backfill, name, config)
    }
  }

  /**
   * Saves the state of one sequence that is due (`SavedStates.due`), for what saves them day
   * by day, in the table that its last batch was committed to, as the control plane has it:
   * the commit of that batch is what says the state, and it is in that table, whatever the
   * configuration says of the source now, and whether or not it has the source at all
   * (decided 2026-12-31). The table is that name under the lake of the profile.
   *
   * @param config the configuration that the run is recorded with: that of the source now,
   *   or, for a source that the configuration no longer has, the one that its last batch was
   *   committed with
   */
  def save(due: SavedStates.Due, config: ConfigVersion): Saving =
    saved(due.source, due.layer, due.sequence.backfill, due.table, config, Some(due))

  /** A run of the kind `save`, of one sequence, which saves its state in the table `name`. */
  private def saved(
      source: SourceId,
      layer: Layer,
      backfill: Option[BackfillId],
      name: RelativePath,
      config: ConfigVersion,
      due: Option[SavedStates.Due] = None
  ): Saving = {
    val start = RunStart(
      RunId.generate(),
      source,
      layer,
      RunKind.Save,
      Application.instance,
      Application.version,
      config.hash,
      backfill = backfill
    )
    val found = new AtomicReference(Vector.empty[SavedStates.Found])
    val outcome = held(start, config, () => None) { (leased, retried) =>
      val table = locator.locate(name)
      confinement.confine(table)
      val by = CommitContext.forRun(
        start.id.uuid,
        WriterEpoch(start.leaseKey.value, leased.epoch.value)
      )
      found.set(saver.save(start.id, name, table, by, only = Some(Set(start.txnAppId))))
      // A sequence that is due by what the control plane has, and whose table is not there:
      // written down once, so that it is not in what is due every day until its next batch
      // (decided 2027-01-01).
      for (its <- due if found.get.isEmpty && states.read(table, start.txnAppId) == Read.NoTable) {
        val noTable = SavedStates.Found(
          name,
          start.txnAppId,
          its.batch,
          SavedStates.Outcome.NoTable,
          whose = None,
          saidAt = None,
          commitAt = None,
          keepsLog = None,
          writtenAt = None
        )
        if (database.run(SavedStates.record(_, start.id, noTable))) found.set(Vector(noTable))
      }
      if (leased.finish(RunEnd.Succeeded(retried.into(RunCounts.Nothing)))) {
        val done =
          if (found.get.isEmpty)
            s"the run ${start.id} found nothing of ${start.txnAppId} to save in the table " +
              s"at ${table.uri}: no batch of the sequence is in a table there that keeps " +
              "the states of its sequences, or the sequence went on in another table"
          else
            s"the run ${start.id} looked at the table at ${table.uri}" +
              StateSaver.toldAll(found.get)
        log.info(done)
        Outcome.Done(start.id, done)
      } else lost(start, LeaseLoss.TakenOver, None)
    }
    Saving(start.txnAppId, outcome, found.get)
  }

  /** The watermark that a reset leaves, or why it cannot. */
  private def watermarkOf(
      source: Source,
      now: Option[Json],
      to: WatermarkReset
  ): Either[String, Option[Json]] = to match {
    case WatermarkReset.Keep => Right(now)
    case WatermarkReset.Forget =>
      if (now.isEmpty)
        Left(
          s"${source.id} has no watermark to forget: what it took is said by the files that " +
            "were taken, or it is loaded whole. --keep-watermark resets what later runs are " +
            "compared with, and nothing else"
        )
      else Right(None)
    case WatermarkReset.At(moment) =>
      kinds.find(_.name == source.connector.kind).flatMap(_.watermarkAt(source.load)) match {
        case None =>
          Left(
            s"${source.id} keeps no watermark: it is of the kind '${source.connector.kind}', " +
              s"loaded ${source.load.mode.name}, and a moment is no watermark of it. " +
              "--keep-watermark resets what later runs are compared with, and nothing else"
          )
        case Some(make) =>
          make(moment).map(Some(_)).left.map { why =>
            s"the watermark of ${source.id} cannot be set to $moment: $why"
          }
      }
  }

  /**
   * Deletes all that the staging of `source` in Silver holds (`SilverStaging.swept`), whatever
   * its log says, in the context of the run of the action and under the epoch of its lease,
   * which is asked for first, wherever the directory of the staging is there; where it has no
   * table, the files that were written within the time to live of the lease are kept.
   *
   * @return how many files were deleted
   * @throws lakehouse.ingestion.engine.control.LeaseLostException for an action that lost its
   *   lease, with the staging as it was
   */
  private def sweptStaging(leased: LeasedRun, source: Source): Long = {
    val start = leased.start
    val commits =
      CommitContext.forRun(start.id.uuid, WriterEpoch(start.leaseKey.value, leased.epoch.value))
    new SilverStaging(
      spark,
      confinement,
      tables,
      commits,
      SilverStaging.By(start.id, source.id, start.txnAppId)
    ).swept(stagingOf(source), () => leased.verify(), timing.ttl)
  }

  /** The staging of `source` in Silver, where the lake of the profile has it. */
  private def stagingOf(source: Source): TableLocation =
    locator.locate(Staging.table(source.id, Layer.Silver))

  /**
   * The table of `source` in the layer of a run, for a batch that names none.
   *
   * @throws IllegalArgumentException for a source that has no table there, which no run is of
   */
  private def tableOf(source: Source, layer: Layer): RelativePath =
    SourceLayer.table(source, layer).getOrElse {
      throw new IllegalArgumentException(s"${source.id} has no table of $layer")
    }

  /**
   * The run of an action. Its layer is that of the sequence that the action is on, and all
   * that an action asks by its layer is asked by that of its run: its lease, its state, its
   * batches and its table.
   */
  private def starting(
      source: Source,
      config: ConfigVersion,
      kind: RunKind,
      request: OperatorRequest,
      layer: Layer
  ): RunStart =
    RunStart(
      RunId.generate(),
      source.id,
      layer,
      kind,
      Application.instance,
      Application.version,
      config.hash,
      Some(request)
    )

  /**
   * Takes the lease of the run, announces its epoch, and does `body` with it. A failure that may
   * pass has it all done again, after a wait, within the budget of the profile, until the action
   * starts the transaction that ends it (ADR-0022 §4, §5): what comes before it changes nothing.
   * That transaction is settled when it gives no answer (§6): the action reads its own row
   * before it makes it again, within the same budget.
   * A failure that nothing knows the class of ends the run as `internal`, with its lease given
   * up (ADR-0022 §3); a fatal error of the JVM is let through, with the lease left to run out.
   *
   * @param deleted what the action deleted before the transaction that ends it, by the time it
   *   is asked: said by an action that fails after it, whatever it fails for (ADR-0029 §7)
   */
  private def held(
      start: RunStart,
      config: ConfigVersion,
      deleted: () => Option[Changed]
  )(
      body: (LeasedRun, RunRetries) => Outcome
  ): Outcome = LogContext.ofRun(start, spark.sparkContext) {
    val retried = new RunRetries(retries, s"the run ${start.id} of ${start.source}")
    opened(start, config, retried) match {
      case Left(notOpened) => told(None)(notOpened)
      case Right(leased) =>
        told(Some(leased)) {
          try
            retried(leased.lost.isEmpty && !leased.ending) {
              val turn = WriterEpoch(start.leaseKey.value, leased.epoch.value)
              EpochAnnouncement.announce(hadoop, start, turn) match {
                case Left(refused) => refuse(leased, refused, retried)
                case Right(()) => body(leased, retried)
              }
            }
          catch {
            // Before anything else: a commit of the action that was refused for its epoch
            // says that its lease is another's (ADR-0019), whatever wraps it.
            case refused: Throwable if Failures.outOfTurn(refused).nonEmpty =>
              leased.close()
              fenced(
                start,
                Failures.outOfTurn(refused).fold("")(_.getMessage),
                deleted().map(_.notDone)
              )
            case gone: LeaseLostException =>
              stopped(leased, gone.loss, retried, deleted().map(_.notDone))
            case NonFatal(_) if leased.lost.nonEmpty =>
              stopped(leased, leased.lost.get, retried, deleted().map(_.notDone))
            // The transaction that ends the action gave no answer, and it could not learn within
            // its budget whether it was committed (ADR-0022 §6).
            case failure @ Failures.Known(classed)
                if leased.ending && RunRetries.mayPass(classed.failure) =>
              unsettled(leased, classed, failure, deleted().map(_.beforeItsEnd))
            // One that says its class, or one that the classifier knows.
            case Failures.Known(classed) =>
              fail(leased, classed.failure, classed.getMessage, retried, deleted().map(_.notDone))
            // What nothing classified: a mistake of the application (ADR-0022 §3).
            case NonFatal(unclassified) =>
              log.error(
                s"the run ${start.id} of ${start.source} failed with what nothing classified, a " +
                  "mistake of the application",
                unclassified
              )
              fail(
                leased,
                FailureClass.Internal,
                Failures.unclassified(unclassified),
                retried,
                deleted().map(_.notDone)
              )
            case fatal: Throwable =>
              // A fatal error of the JVM: the lease runs out, as that of a process that died.
              leased.close()
              throw fatal
          }
        }
    }
  }

  /**
   * `outcome`, once the line that ends the log of its run says it (`RunEnded`), with its row as
   * the run that held the lease learned it, if one did.
   */
  private def told(leased: Option[LeasedRun])(outcome: Outcome): Outcome = {
    val learned = leased.fold[LeasedRun.Learned](LeasedRun.Learned.NoneMade)(_.learned)
    val said = outcome match {
      case _: Outcome.Skipped => RunEnded.Skipped
      case Outcome.Failed(_, failure, _) if leased.isEmpty => RunEnded.unopened(failure)
      case Outcome.Failed(_, failure, _) => RunEnded.of(Some(failure), learned)
      case _: Outcome.Done => RunEnded.of(None, learned)
    }
    RunEnded.say(outcome.run, said)
    outcome
  }

  /**
   * The lease for `start`, or how the action ended without it: skipped, for a lease that a run
   * holds; failed with its class, for a control plane that could not be asked. Such an action
   * has no row, and nothing is told; unless the database took the lease and its answer was lost,
   * and then the lease runs out, and the run that takes it over ends this one. A failure that may
   * pass is tried again, within the budget of the action (`retried`).
   */
  private def opened(
      start: RunStart,
      config: ConfigVersion,
      retried: RunRetries
  ): Either[Outcome, LeasedRun] =
    try
      retried(may = true)(LeasedRun.open(database, start, config, timing, retried)).left.map {
        skipped =>
          Outcome.Skipped(
            start.id,
            skipped.holder,
            skipped.until,
            skipped.awaited,
            skipped.compacts,
            skipped.erases
          )
      }
    catch {
      // Opened, with its answer lost, and its lease taken over before it was asked for again
      // (`LeasedRun.open`): it lost its lease before it did anything, and it may pass.
      case lost: LeaseLostException =>
        val message = s"the run ${start.id} lost the lease of ${start.leaseKey} before it did " +
          s"anything: ${lost.loss.reason}. The run that holds the lease goes on"
        log.error(message)
        Left(Outcome.Failed(start.id, FailureClass.Transient, message))
      case failure @ Failures.Known(classed) =>
        log.error(
          s"the run ${start.id} of ${start.source} could not take the lease of " +
            s"${start.leaseKey} (${classed.failure})",
          failure
        )
        Left(Outcome.Failed(start.id, classed.failure, classed.getMessage))
    }

  /**
   * An action that could not learn, within its budget, whether the transaction that ends it was
   * committed (ADR-0022 §6): what it did, or did not, is in the control plane, which is told
   * nothing more. Its row is `RUNNING`, with its lease running out, or ended. It may pass: asked
   * again, it is refused for what is done, or does it.
   *
   * @param deleted what it deleted before that transaction, if anything
   */
  private def unsettled(
      leased: LeasedRun,
      classed: RunFailedException,
      failure: Throwable,
      deleted: Option[String]
  ): Outcome = {
    val start = leased.start
    leased.close()
    val message = s"the run ${start.id} could not learn whether the transaction that ends it " +
      s"was committed: ${classed.getMessage}. What happened is in the control plane: its run " +
      "is either ended, or running with its lease running out" + deleted.fold("")(". " + _)
    log.error(message, failure)
    Outcome.Failed(start.id, classed.failure, message)
  }

  /** Refused, with nothing changed: running it again as it is does not mend it. */
  private def refuse(leased: LeasedRun, message: String, retried: RunRetries): Outcome =
    fail(leased, FailureClass.Permanent, message, retried)

  /**
   * Ends the run as failed, with its lease given up, and says so. A control plane that has the
   * run ended already ended it for a run that took the lease over: the action lost its lease.
   *
   * @param changed what the action changed before, said whatever it failed for (ADR-0029 §7)
   */
  private def fail(
      leased: LeasedRun,
      failure: FailureClass,
      why: String,
      retried: RunRetries,
      changed: Option[String] = None
  ): Outcome = {
    val start = leased.start
    val message = why + changed.fold("")(". " + _)
    val told =
      try Right(leased.finish(RunEnd.Failed(failure, message, retried.into(RunCounts.Nothing))))
      catch { case NonFatal(untold) => Left(untold) }
    told match {
      case Right(false) => lost(start, LeaseLoss.TakenOver, changed)
      case Right(true) =>
        log.error(s"the run ${start.id} of ${start.source} failed ($failure): $message")
        Outcome.Failed(start.id, failure, message)
      case Left(untold) =>
        log.warn(
          s"the control plane gave no answer, and may not have been told that the run " +
            s"${start.id} failed ($failure). It is reported as it failed all the same. If it " +
            "was not told, the lease of the run expires, and the run that takes it over ends " +
            "this one",
          untold
        )
        Outcome.Failed(start.id, failure, message)
    }
  }

  /**
   * Ends a run that lost its lease: running again later may do what it did not.
   *
   * @param changed what it changed before, if anything
   */
  private def stopped(
      leased: LeasedRun,
      loss: LeaseLoss,
      retried: RunRetries,
      changed: Option[String]
  ): Outcome = {
    loss match {
      case LeaseLoss.TakenOver => leased.close()
      case _: LeaseLoss.NotRenewed =>
        val end =
          RunEnd.Failed(FailureClass.Transient, loss.reason, retried.into(RunCounts.Nothing))
        try leased.finish(end): Unit
        catch { case NonFatal(_) => () }
    }
    lost(leased.start, loss, changed)
  }

  /**
   * Ends a run whose commit the LogStore refused for its epoch: its lease is another's, and
   * the run that holds it ends this one.
   */
  private def fenced(start: RunStart, refusal: String, changed: Option[String]): Outcome = {
    val message = s"the run ${start.id} lost the lease of ${start.leaseKey}: $refusal. " +
      changed.getOrElse("Nothing was changed")
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /**
   * How a run that lost its lease ended: with nothing changed, or with what it changed before
   * the transaction that would have ended it.
   */
  private def lost(start: RunStart, loss: LeaseLoss, changed: Option[String]): Outcome = {
    val message = s"the run ${start.id} lost the lease of ${start.leaseKey}: ${loss.reason}. " +
      changed.getOrElse("Nothing was changed")
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }
}

object OperatorActions {

  private val log = LoggerFactory.getLogger(classOf[OperatorActions])

  /**
   * What an action changed before the transaction that ends it, said however it then fails.
   *
   * @param notDone where that transaction is known not to be committed, with the way on
   * @param beforeItsEnd where it is not known whether it was
   */
  final private case class Changed(notDone: String, beforeItsEnd: String)

  /**
   * What an action deleted before the transaction that ends it, said however it then fails
   * (ADR-0029 §7): by its lease lost, or by any other failure.
   *
   * @param what what was deleted, a sentence
   * @param undone what the action did not do, and the way on: where that transaction is known
   *   not to be committed
   */
  final private case class Deleted(what: String, undone: String) {

    /** As what an action changed. */
    def changed: Changed = Changed(notDone, beforeItsEnd)

    /** Where the transaction that ends the action was not committed. */
    def notDone: String = s"$what, and $undone"

    /** Where it is not known whether it was. */
    def beforeItsEnd: String = s"$what before that transaction"
  }

  /** What a reset does to the watermark of a source (ADR-0021 §3). */
  sealed trait WatermarkReset

  object WatermarkReset {

    /** Set to a moment, which the kind of the source makes into its watermark. */
    final case class At(moment: Instant) extends WatermarkReset

    /** Forgotten: the next run plans as a source with no watermark does. */
    case object Forget extends WatermarkReset

    /** Kept: only what later runs are compared with is reset. */
    case object Keep extends WatermarkReset
  }

  private def shown(watermark: Option[Json]): String = watermark.fold("none")(_.noSpaces)

  /** What runs next on the regular sequence of a source in a layer. */
  private def nextRunOf(layer: Layer): String = layer match {
    case Layer.Bronze => "the next run of the source"
    case Layer.Silver => "the next run of the source into Silver"
  }

  /** The option of a command of an operator that names a layer, as a message says it. */
  private def layerOption(layer: Layer): String = layer match {
    case Layer.Bronze => ""
    case Layer.Silver => " --layer silver"
  }

  /**
   * What keeping the watermark across the changes `through` may do, that the operator is to
   * know: none, for changes that keeping it is right for.
   */
  private[operator] def risks(through: Seq[BreakingChange]): Seq[String] =
    through.filter(_.movesBronze).map { change =>
      s"the watermark was kept, and ${change.field} of the ${change.of} was ${change.was} and " +
        s"is ${change.is}: the history of the source stays in the table that it was ingested " +
        "to, and the new one receives only what is ingested from now on. It is read into the " +
        "new one only by a reset to an earlier watermark, a backfill or a reprocess"
    } ++ through.filter(_.ofWatermarkColumn).map { change =>
      s"the watermark was kept, and it was a value of ${change.was}: it is taken now as a " +
        s"value of ${change.is}. If ${change.is} does not mean what ${change.was} did, rows " +
        s"whose ${change.is} is at or before the watermark are skipped without a word. Keeping " +
        "it is right for a column that was renamed at the source; for another, reset with " +
        "--watermark or --forget-watermark"
    }

  /**
   * The files of a source that is read from files, for a recovery of its state.
   *
   * @param named those that the rows of its table name, each with its size and its time
   * @param unrecorded of those, the ones that this control plane does not have as taken or
   *   failed: what a recovery records, and what a run would read again without it
   * @param readAgain those of the landing zone that neither a row names nor the control plane
   *   has: files that left no row (empty, skipped as not readable, or with every record set
   *   apart) under a control plane that is lost, and files that no batch took yet. The next
   *   run reads them
   */
  final case class FilesNamed(
      named: Vector[ProcessedFiles.Named],
      unrecorded: Vector[ProcessedFiles.Named],
      readAgain: Vector[ProcessedFiles.Named]
  )

  /** What `recover-state --dry-run` says of a sequence (`wouldRecover`). */
  final case class WouldRecover(
      look: StateRecovery.Look,
      files: Option[FilesNamed],
      backfills: Vector[StateRecovery.Look]
  )

  /** How a recovery of the state of a sequence ended. */
  sealed trait Recovered {
    def sequence: TxnAppId
  }

  object Recovered {

    /** Nothing to recover: a run of the sequence goes on as it is. No run, nothing touched. */
    final case class Well(sequence: TxnAppId, said: String) extends Recovered

    /** A run of the kind `recover`, and how it ended. */
    final case class By(sequence: TxnAppId, outcome: Outcome) extends Recovered
  }

  /**
   * How the saving of the state of one sequence of a source ended (`save`).
   *
   * @param found what its run found saved of the sequence in its table, and saved; nothing,
   *   for a run that was skipped or that failed before it looked
   */
  final case class Saving(sequence: TxnAppId, outcome: Outcome, found: Vector[SavedStates.Found])

  /** How an operator's action ended. */
  sealed trait Outcome {
    def run: RunId
  }

  object Outcome {

    /** It did what it was asked, with what the operator is to know of what it did. */
    final case class Done(run: RunId, message: String, warnings: Seq[String] = Nil) extends Outcome

    /**
     * A run holds the lease of the sequence, or a compaction waits for it (ADR-0033 §1), or
     * an erasure does either (ADR-0035): nothing was done, and the action is recorded.
     *
     * @param holder the run that holds the lease, or the compaction or erasure that waits for it
     * @param awaited whether `holder` waits for the lease, and does not hold it
     * @param compacts the table that `holder` compacts, where it is a compaction
     * @param erases whether `holder` is an erasure
     */
    final case class Skipped(
        run: RunId,
        holder: RunId,
        until: Instant,
        awaited: Boolean = false,
        compacts: Option[RelativePath] = None,
        erases: Boolean = false
    ) extends Outcome

    /** It did nothing, for the reason given, of the class that says what running again does. */
    final case class Failed(run: RunId, failure: FailureClass, message: String) extends Outcome
  }
}
