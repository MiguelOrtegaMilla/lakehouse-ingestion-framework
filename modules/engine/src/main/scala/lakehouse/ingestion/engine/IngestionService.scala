package lakehouse.ingestion.engine

import java.time.{Clock, Instant}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.util.control.NonFatal

import io.circe.{Json, JsonObject}
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  Durations,
  Load,
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  Source,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.watermark.BackfillRange
import lakehouse.ingestion.engine.connector.{
  ConnectorRegistry,
  PlanContext,
  Planned,
  PlanOfAnotherKindException,
  Progress,
  RangePlanner,
  ReadContext,
  ReadResult,
  SourceChangedException,
  UnreadableFilesException
}
import lakehouse.ingestion.engine.control.{
  Application,
  Backfills,
  Batches,
  BatchesNotRememberedException,
  ConfigSnapshots,
  ControlDatabase,
  ControlSchema,
  LeasedRun,
  LeaseLostException,
  ProcessedFiles,
  Runs,
  SavedStates,
  SourceStates,
  StateChanges
}
import lakehouse.ingestion.engine.delta.{
  BatchCommit,
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  Lake,
  SchemaChange,
  SequenceState,
  SequenceStates,
  StateSaver,
  TableWarnings
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.quarantine.{QuarantineBatch, QuarantineWriter}
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.functions.udf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.util.LongAccumulator
import org.slf4j.LoggerFactory

/**
 * One run of a source into a layer: the protocol of ADR-0005 §3 from its lease to its commit.
 * It is the one place that holds the steps to each other, so that what the control plane says
 * of a batch and what its table has are never two stories.
 *
 * What a run reads, and how it writes its rows, are of the sequences of its source in the
 * layer (`LayerSequence`, ADR-0028 §1); the steps are the same for every layer, and are here.
 * Bronze is the layer that this runs, by each of `run`, `reprocess` and `backfill`, and what
 * follows is said of it.
 *
 *  1. The lease of the source, and the run under its epoch; or `SKIPPED_LOCKED`.
 *  1. The configuration of the run, held to the one that the state of the source was last
 *     advanced with: a change that what was ingested cannot follow ends the run, before
 *     anything else is asked (ADR-0007).
 *  1. The epoch of the lease, announced to the LogStore before any table is asked anything
 *     (ADR-0019). From then on a run that held the lease before commits to no table, so what
 *     the tables say of its batch is what they will say.
 *  1. The batch that a run before left planned, if there is one, finished as its table says:
 *     rolled forward, or run again (`Recovery`).
 *  1. Or the plan of the next batch, by the connector of the source, written down before
 *     anything of it is read, with the table that it is to write. A source with nothing new
 *     has no batch, and its run ends well.
 *  1. The read of the plan, by the connector.
 *  1. The records that could not be parsed, appended to the quarantine of the source, and then
 *     the rows, appended to its table of Bronze: each under the number of the batch, which
 *     Delta takes once (`QuarantineWriter`, `BronzeWriter`).
 *  1. One transaction in the control plane, on condition of the epoch: the state of the source
 *     moved, the files of the batch recorded as taken, the batch committed with what it wrote,
 *     the run succeeded, the lease given up (`LeasedRun.commit`).
 *
 * '''A source whose configuration changed in a way that Bronze cannot follow is not run'''
 * (ADR-0007, `ConfigVersion.breakingChanges`): another table of Bronze or another lake, whose
 * state says what was written to the old one; another watermark column; and, for a source
 * loaded by a watermark, another origin of its rows, whose watermark says how far something
 * else was read. The run fails for good, with each change and what it would have done, and
 * the batch that a run left planned, if there is one, stays as it was.
 *  - ''It is asked before a planned batch is looked for.'' A batch that is rolled forward
 *    moves the state under the configuration of the run that does it: asked after, the next
 *    run would be compared with the new configuration, find nothing changed, and go on from a
 *    watermark of what was read before.
 *  - ''What is compared with is the configuration of the run that last advanced the state'',
 *    and not that of the last run, which may be one that was refused for this very change. A
 *    source that has committed nothing has no state to be held to: what holds its first batch
 *    is the point after this one (ADR-0030).
 *  - ''A batch that a run left planned is finished under the configuration that it was planned
 *    under'', by the same changes of each layer, against the configuration of the run that
 *    planned it. It is what holds the first batch of a source, which has no state to be
 *    compared with: what it set apart, and what was kept or written of its rows, are of the
 *    configuration of its plan. The run says each change and the ways on: that configuration
 *    again, or, for a batch whose rows are not in its table, giving it up (`abandon-batch`),
 *    so that the next is planned under the configuration of now.
 *  - ''Only what Bronze cannot follow.'' A key, or the table of Silver and its partitioning,
 *    change nothing of what was ingested: they are for a run into Silver to refuse (P10).
 *  - ''Nothing lets such a change through yet'': the way on is the configuration that the
 *    source had, which the control plane keeps. A reset of the state of a source is P7's.
 *
 * '''A batch with no rows writes nothing''': files that are all empty, or that have a header
 * and no record. Its files are recorded as taken by the commit, and no table is made nor given
 * a version: a table is made by the first batch that has rows, with the columns of its source.
 * A table made from an empty batch would have the columns of the engine alone, and the next
 * batch could not be appended to it. But for a batch that reads its source whole, a snapshot of
 * a table: with no rows it is a commit of its transaction alone, to a table that is there, which
 * says to Silver that the source had none (ADR-0028 §8). And a batch of Silver is a commit of its
 * table whatever it has (ADR-0028 §6).
 *
 * '''Rows that are read from their source each time are gone over once'''
 * (`ReadResult.OnePass`): a table of a database. They are not counted before they are written,
 * which would be a second statement at the source, and one that may see other rows. The run
 * asks for a first row, to know whether the batch writes anything, and then writes: the rows
 * are read by the write, and what the run read and wrote is what the commit of the batch
 * counted.
 *
 * '''What a run wrote is what the commits of its tables say''' (`rows_written`), for every
 * batch that it writes, and not what it counted before. For rows that the run counted as well,
 * the two counts were made apart: where they differ, the run says so, and goes on. What is to
 * come of a batch whose counts differ is not decided here (discovery §20, P11).
 *
 * '''More rejected records than the source allows, and the batch is not committed'''
 * (`quality.max_rejected_ratio`, ADR-0008). The records are in quarantine by then, where
 * whoever owns the source finds them; nothing is written to Bronze, the run ends as a data
 * failure, and the batch stays planned: the same data gives the same result, until the source
 * allows more or the batch is given up. The quarantine is written first so that the table of
 * the data is the last that a batch writes, and the one that says whether the batch is written
 * (`Recovery.of`).
 *
 * '''A plan that the source no longer has is given up''' (ADR-0018). When the connector says
 * that what the plan names changed (`SourceChangedException`), the table is asked whether the
 * batch is in it, as recovery asks. If it is not, the batch is abandoned with the reason and
 * what changed, the run ends as a transient failure, and the next run plans anew
 * (`LeasedRun.abandon`). If it is, nothing is changed and the run ends as an error that nothing
 * classified: a batch that is written is rolled forward, and never given up.
 *
 * '''A batch that a run left planned is finished by the next''' (ADR-0005 §3, step 2). The
 * table that the batch was planned to write its data to is asked whether it has the batch,
 * which is the one question of recovery (`Recovery.of`). The table is the one that the plan
 * was written down with: a source whose configuration names another by now is refused, since
 * the other table has no batch of it, and would be given the rows a second time.
 *  - ''It has the batch'': the state is rolled forward, with nothing read and nothing written.
 *    What the commit records is said by the connector from the plan alone, and the versions
 *    that the batch wrote are read from the logs of its tables; one that a log no longer keeps
 *    is recorded as not known.
 *  - ''It does not'': the plan is run again as it was written. What of it a table has already,
 *    as its quarantine, is skipped by Delta. A file of it that changed since gives the batch
 *    up, as for the run that planned it.
 *
 * '''A run that lost its lease commits nothing more''' (ADR-0019). Every write of a run names
 * the epoch of its lease, and the LogStore takes a commit only while that epoch is the one in
 * force. So a run that is taken over while it works is stopped at its next commit, to any
 * table, and what the run that took over was told by the tables stays true.
 *
 * '''A run that loses its lease stops working''' (ADR-0006). That is what keeps a run from
 * reading what nobody will commit; what keeps it from doing harm is the epoch, above.
 *  - The jobs of Spark that the run is in the middle of are stopped the moment the lease is
 *    lost, by the run's own count or by what the control plane answered (`LeasedRun.onLost`,
 *    `RunJobs`). Who started one is told at once, and no thread is interrupted.
 *  - A job that is not running yet cannot be stopped, so the run asks for its lease before each
 *    step that starts one or writes a table: the read, the counts of what was read, the
 *    quarantine, the data (`LeasedRun.verify`, which asks nobody: it is the run's count).
 *  - The steps of the control plane are not asked for so: each asks the database, in its own
 *    transaction and under the epoch, which is the answer that counts. A run whose count ran
 *    out with its data written, and that the control plane still has as the holder of its
 *    lease, commits its batch.
 *
 * '''A failure that may pass is tried again where the run is durable''' (ADR-0022 §4, §5): a
 * failure of the class `transient`, or a conflict that Delta asks to be retried, has the run
 * wait and run its body again, under its lease and with its id, within the budget of the
 * profile. The body recovers what the run planned before it failed, as it recovers what a run
 * before it left (ADR-0005, step 2). Nothing is tried again once the run has lost its lease,
 * nor once it has started the transaction that ends it (`LeasedRun.ending`), whose answer may
 * be lost with the transaction committed: that transaction is settled instead (ADR-0022 §6,
 * `Settling`), and the run reads its own row before it makes it again. Taking the lease is
 * tried again the same way. What was tried again is counted in the run (`retries`,
 * `write_conflicts`).
 *
 * '''How a run ends.'''
 *  - A failure that says its class (`RunFailedException`) ends the run as `FAILED` with it, and
 *    gives the lease up. The batch, if one was planned, stays planned. If the control plane
 *    gives no answer, the run is reported with that class all the same; if it was not told,
 *    the run is left there as a process that died leaves it.
 *  - A run that finds its lease another's, where it asks the control plane, at its commit, or
 *    by a commit to a table that is refused for its epoch, stops there. It is not tried again
 *    and it says nothing to the control plane, where the run that took over has ended it.
 *  - A run whose lease ran out by its own count stops as well, and reports a transient failure.
 *    It tells the control plane so once: if the lease is still its own there, the run is
 *    `FAILED` and the lease is given up, so that the next run does not wait for it to expire.
 *    If the control plane does not answer, which is most often why the lease ran out, the
 *    lease expires and the run that takes it over marks this one `ABANDONED`.
 *  - Whatever a run fails with once its lease is lost, it ends as a run that lost its lease:
 *    the error of a job that was stopped, in whatever Spark wrapped it, and any other. A run
 *    without its lease has nothing else to say of its source that counts, and what it failed
 *    with is logged whole, as the cause, for the mistake that it may be.
 *  - A run whose last transaction gave no answer, and that could not learn within its budget
 *    whether it was committed, says nothing more to the control plane, and reports a transient
 *    failure: its row is what that transaction left, and the next run finds it.
 *  - Any other failure that the classifier knows (`Failures`: the LogStore, the conflicts of
 *    Delta, a database by its SQLState) ends the run as `FAILED` with its class, as one that
 *    said its class does (ADR-0022 §2). So does a failure to take the lease, which leaves no
 *    run to tell.
 *  - What nothing classified ends the run as `FAILED`, with the class `internal`, and gives
 *    the lease up (ADR-0022 §3). What the run records of it is its type and where it was
 *    thrown; the log has it whole. A failure to take the lease that nothing classified is let
 *    through, with no run to tell.
 *  - A fatal error of the JVM is let through, and nothing is said to the control plane: the
 *    lease is no longer renewed, and what is left is what a process that died leaves. The run
 *    that takes the lease over marks this one `ABANDONED`.
 *
 * '''A backfill is a sequence of its own''' (ADR-0021 §5). Its runs hold its lease, announce its
 * epoch and number its chunks, apart from the regular sequence of the source, which they
 * neither wait for nor touch. Its chunks are planned by the connector (`RangePlanner`), and the
 * commit of each moves the progress of the backfill, and not the state of the source. What is
 * between, the read, the writes and recovery, is that of any batch.
 *
 * @param lake the root of the lake of the profile: every table of a source is under it
 * @param retries for how long a run tries again after a failure that may pass, and how far
 *   apart (ADR-0022 §5): those of the profile
 * @param clock what "now" is for a plan, and when the rows of a batch were read
 * @param hooks what a run does at each fault point: nothing, outside tests
 * @param draw how the wait before a retry is drawn, from 0 to the bound given
 * @param warnings where a write of a run says what whoever started the run is to look at in a
 *   table that it writes to, beside the log: the error output of a command, and nowhere for a
 *   service that no command made
 */
final class IngestionService(
    database: ControlDatabase,
    connectors: ConnectorRegistry,
    spark: SparkSession,
    lake: RootUri,
    timing: LeaseTiming,
    retries: Profile.Retries,
    clock: Clock = Clock.systemUTC(),
    hooks: FaultHooks = FaultHooks.Off,
    draw: Long => Long = RunRetries.Uniform,
    warnings: TableWarnings = TableWarnings.InTheLogAlone,
    statesOf: (SparkSession, DeltaTableTransactions) => SequenceStates =
      new KernelSequenceStates(_, _)
) {
  import IngestionService._

  private val locator = new PathTableLocator(lake)
  // The configuration that Delta hands the LogStore: where its coordination store is.
  private val hadoop = spark.sessionState.newHadoopConf()
  private val confinement = new Lake(lake, hadoop)
  private val tables = new DeltaTableTransactions(spark)
  // Whose the state is that a commit of a batch says (ADR-0037 §10): asked once, by the first
  // batch that is written.
  private lazy val controlPlane = database.run(ControlSchema.identity)
  // What a table has of the state of a sequence that was saved in it (ADR-0037 §2): asked only
  // for a batch that its table has in a commit that its log no longer keeps.
  private lazy val states: SequenceStates = statesOf(spark, tables)
  // What saves the state of a sequence in its table, from the commit of its last batch
  // (ADR-0037 §2): for a run that has no batch and whose last one is old, and for the one that
  // completes a backfill.
  private lazy val saver = new StateSaver(database, tables, states)

  /**
   * Runs `source` once.
   *
   * @param config the configuration that the run is recorded with: that of `source`, under the
   *   profile of this process
   * @throws java.lang.IllegalArgumentException if the application has no connector for the
   *   source. Nothing was started
   * @param horizon how far the invocation reads, as the batch before this run in its chain said
   *   (`Outcome.Next.Within`); none for the first run of an invocation, whose plan fixes it
   * @throws java.lang.Exception what nothing classified as the lease was taken (`Failures`),
   *   with no run to tell; and a fatal error of the JVM, which leaves the run as a process that
   *   died leaves it
   */
  def run(source: Source, config: ConfigVersion, horizon: Option[Json] = None): Outcome =
    run(LayerSequence.bronze(connectors.bind(source)), config, horizon)

  /**
   * Runs once the regular sequence of a source in the layer of `sequence`: what `run` of a
   * source does for Bronze, for a layer that says itself. The layer is never one that is
   * assumed.
   *
   * @param sequence what the run reads and how it writes, with its source
   * @param horizon as for a run into Bronze
   */
  def run(sequence: LayerSequence, config: ConfigVersion, horizon: Option[Json]): Outcome = {
    require(
      sequence.kind == RunKind.Regular,
      s"what plans the batches of a run of the kind ${sequence.kind} is not run as a regular one"
    )
    val source = sequence.source
    val start = RunStart(
      RunId.generate(),
      source.id,
      sequence.layer,
      RunKind.Regular,
      Application.instance,
      Application.version,
      config.hash
    )

    held(start, sequence, config, horizon)(_.run())
  }

  /**
   * Reconciles once the deletes of the source of `sequence` (ADR-0028 §8), by a run of the kind
   * `reconcile` on the regular sequence of the source in its layer, under its lease, so that no
   * batch of the source is written beside it: one batch, which holds the rows that the layer
   * has of the source to the keys that the source has, and leaves the state of the sequence
   * where it was. It is no action of an operator: whoever schedules the source runs it.
   *
   * A batch that a run left planned is finished first, as a run of the source finishes it, and
   * this run then plans none: the next one reconciles. A reconciliation that a run left planned
   * and not written reads its keys again, at the clock of then. A sequence with no state has
   * nothing to reconcile, and the run ends well with no batch.
   *
   * It is refused, as a permanent failure with nothing planned, for what a run of the source is
   * refused for, for a source whose deletes are not found by its keys, and for one whose
   * connector reads none.
   *
   * @param sequence what plans a reconciliation, reads the keys of the source and writes what
   *   they say (`LayerSequence.kind`)
   */
  def reconcile(sequence: LayerSequence, config: ConfigVersion): Outcome = {
    require(
      sequence.kind == RunKind.Reconcile,
      s"what plans the batches of a run of the kind ${sequence.kind} plans no reconciliation"
    )
    val start = RunStart(
      RunId.generate(),
      sequence.source.id,
      sequence.layer,
      RunKind.Reconcile,
      Application.instance,
      Application.version,
      config.hash
    )
    held(start, sequence, config, None)(_.run())
  }

  /**
   * Reads the files of the committed batch `of` again, as a batch of the regular sequence of
   * `source` of the kind `reprocess`, by a run of that kind that `request` asked for (ADR-0021
   * §4). The batch has the next number and the plan of `of`, files, sizes and times, and is
   * written to the table that the configuration names now. From its plan on it is a batch like
   * any other: replayed or rolled forward by the run after one that died, given up if one of its
   * files changed since. Its commit records no file as taken.
   *
   * It is refused, as a permanent failure with nothing planned, while a batch is planned, for a
   * batch that was not committed, and for a source whose batches are no files: a window of a
   * table is read again by a backfill, which moves no watermark back, and a full load reads
   * the whole table at every run.
   *
   * @throws java.lang.IllegalArgumentException if the application has no connector for the
   *   source. Nothing was started
   */
  def reprocess(
      source: Source,
      config: ConfigVersion,
      of: BatchSeq,
      request: OperatorRequest
  ): Outcome = {
    val sequence = LayerSequence.bronze(connectors.bind(source))
    val start = RunStart(
      RunId.generate(),
      source.id,
      sequence.layer,
      RunKind.Reprocess,
      Application.instance,
      Application.version,
      config.hash,
      Some(request)
    )
    held(start, sequence, config, None)(_.reprocess(of))
  }

  /**
   * One run of the backfill `request.id` of `source` (ADR-0021 §5), on the sequence of the
   * backfill, by a run of the kind `backfill` that `operator` asked for: one chunk of its range,
   * read and committed, as `run` reads one batch.
   *
   * The first run under the id creates the backfill, under its lease: its range ends no later
   * than the clock of the source less `safety_margin`, and its chunk is the one asked for, or
   * `max_batch_range` of the source. Each run after it resumes the backfill, held to the
   * configuration that it was created with, and is refused if it asks for another range or
   * another chunk. A chunk that a run left planned is finished first, as a batch of the regular
   * sequence is. A backfill that is complete has nothing more to read, and the run ends well
   * with no batch.
   *
   * It is refused, as a permanent failure with nothing created or planned, for a source whose
   * connector reads no range of it.
   *
   * @throws java.lang.IllegalArgumentException if the application has no connector for the
   *   source. Nothing was started
   */
  def backfill(
      source: Source,
      config: ConfigVersion,
      request: BackfillRequest,
      operator: OperatorRequest
  ): Outcome = {
    val sequence = LayerSequence.bronze(connectors.bind(source))
    val start = RunStart(
      RunId.generate(),
      source.id,
      sequence.layer,
      RunKind.Backfill,
      Application.instance,
      Application.version,
      config.hash,
      Some(operator),
      Some(request.id)
    )
    held(start, sequence, config, None)(_.backfill(request))
  }

  /**
   * Takes the lease for `start`, and does `body` with the run that holds it; a run that does not
   * get the lease is skipped. How the run ends, whatever `body` throws, is said here, for every
   * kind of run that reads a source, and its log ends with the line that says it (`RunEnded`).
   *
   * @param sequence what the run reads and how it writes, which is of the layer of `start`
   */
  private def held(
      start: RunStart,
      sequence: LayerSequence,
      config: ConfigVersion,
      horizon: Option[Json]
  )(
      body: Attempt => Outcome
  ): Outcome = LogContext.ofRun(start, spark.sparkContext) {
    val source = sequence.source
    val retried = new RunRetries(retries, s"the run ${start.id} of ${source.id}", draw)
    opened(start, config, retried) match {
      case Left(notOpened) => told(None)(notOpened)
      case Right(leased) =>
        told(Some(leased)) {
          val jobs = new RunJobs(spark, start.id)
          // Before the first job of the run: what is running when the lease is lost is stopped.
          leased.onLost { loss =>
            jobs.stop(s"the run ${start.id} lost the lease of ${start.leaseKey}: ${loss.reason}")
          }
          val attempt = new Attempt(leased, sequence, config, horizon, retried)
          // Tried again where the run is durable: its body, which recovers what it planned. Each
          // time with no batch, until it plans one or finds one planned.
          try
            jobs.during(retried(leased.lost.isEmpty && !leased.ending) {
              LogContext.batch(None, spark.sparkContext)
              body(attempt)
            })
          catch {
            // Before anything else: whatever it is wrapped in, it says that the lease is lost.
            case refused: Throwable if Failures.outOfTurn(refused).nonEmpty =>
              leased.close()
              fenced(start, Failures.outOfTurn(refused).fold("")(_.getMessage))
            case lost: LeaseLostException =>
              stopped(leased, lost.loss, failedWith = None, retried)
            // Whatever it is, it is of a run that is over: a job that was stopped, most often.
            case NonFatal(failure) if leased.lost.nonEmpty =>
              stopped(leased, leased.lost.get, failedWith = Some(failure), retried)
            // The transaction that ends the run gave no answer, and the run could not learn within
            // its budget whether it was committed (ADR-0022 §6).
            case failure @ Failures.Known(classed)
                if leased.ending && RunRetries.mayPass(classed.failure) =>
              unsettled(leased, classed, failure)
            // One that says its class, or one that the classifier knows (ADR-0022 §2).
            case failure @ Failures.Known(classed) =>
              log.error(s"the run ${start.id} of ${source.id} failed (${classed.failure})", failure)
              ended(leased, RunEnd.Failed(classed.failure, classed.getMessage), retried)
            // What nothing classified: a mistake of the application (ADR-0022 §3). The run says
            // so, and gives its lease up; the log has the failure whole.
            case NonFatal(unclassified) =>
              log.error(
                s"the run ${start.id} of ${source.id} failed with what nothing classified, a " +
                  "mistake of the application",
                unclassified
              )
              ended(
                leased,
                RunEnd.Failed(FailureClass.Internal, Failures.unclassified(unclassified)),
                retried
              )
            case fatal: Throwable =>
              // A fatal error of the JVM: nothing is said of it, and the lease runs out, as that of
              // a process that died.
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
      // Given up for files that changed under its plan: the run failed, and it may pass.
      case _: Outcome.GivenUp => RunEnded.of(Some(FailureClass.Transient), learned)
      case _: Outcome.NothingNew | _: Outcome.Ingested | _: Outcome.RolledForward |
          _: Outcome.FilesSkipped | _: Outcome.LeftToItsKind =>
        RunEnded.of(None, learned)
    }
    RunEnded.say(outcome.run, said)
    outcome
  }

  /**
   * The lease for `start`, or how the run ended without it: skipped, for a lease that another
   * run holds; failed with its class, for a control plane that could not be asked. A run that
   * failed so has no row, and nothing is told; unless the database took the lease and its answer
   * was lost, and then the lease runs out, and the run that takes it over ends this one.
   *
   * A failure that may pass is tried again, within the budget of the run (`retried`), which
   * counts it: the run records it once it has a row.
   *
   * @throws java.lang.Exception what nothing classified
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
   * Ends a run that has lost its lease, as its heartbeat or the control plane told it. It may
   * pass, so it is reported as a transient failure.
   *
   * What the run says to the control plane depends on how the lease was lost, and what comes
   * of it is the database's to decide, as ever (`LeasedRun.finish`):
   *  - ''another run holds it'': nothing. That run has ended this one, as `ABANDONED`;
   *  - ''it ran out by the count of the run'': that it failed, once. A control plane that has
   *    the lease as this run's still takes it, and the lease is given up. One that does not
   *    answer is why the lease ran out, most often: the lease expires then.
   *
   * @param failedWith what the run failed with, if it was not with the loss itself: the error
   *   of a job that was stopped, or anything else. It is logged whole, since a mistake of the
   *   application that happens as a lease is lost is still one to look into
   */
  private def stopped(
      leased: LeasedRun,
      loss: LeaseLoss,
      failedWith: Option[Throwable],
      retried: RunRetries
  ): Outcome = {
    val start = leased.start
    failedWith.foreach { failure =>
      log.error(
        s"the run ${start.id} failed after it lost the lease of ${start.leaseKey} " +
          s"(${loss.reason}), and ends as a run that lost its lease. What it failed with " +
          "follows: the error of a job of Spark that was stopped is expected, and any other " +
          "is to be looked into",
        failure
      )
    }
    loss match {
      case LeaseLoss.TakenOver =>
        leased.close()
        fenced(start, loss.reason)
      case _: LeaseLoss.NotRenewed =>
        val message = s"the run ${start.id} lost the lease of ${start.leaseKey}: " +
          s"${loss.reason}. It stopped working, and committed nothing more: what it left is " +
          "finished by the next run of the source"
        log.error(message)
        val told =
          try
            Right(
              leased.finish(
                RunEnd.Failed(FailureClass.Transient, message, retried.into(RunCounts.Nothing))
              )
            )
          catch { case NonFatal(untold) => Left(untold) }
        told match {
          case Right(true) =>
            log.info(s"the run ${start.id} is recorded as failed, and its lease is given up")
          case Right(false) =>
            log.info(s"the run ${start.id} was ended by the run that took its lease")
          case Left(untold) =>
            log.warn(
              s"the control plane gave no answer, and may not have been told that the run " +
                s"${start.id} stopped. If it was not, the lease of the run expires, and the run " +
                "that takes it over ends this one",
              untold
            )
        }
        Outcome.Failed(start.id, FailureClass.Transient, message)
    }
  }

  /**
   * Says how a run failed, and what the process then reports.
   *
   * What the run failed with is known by then, and it is what the process reports whether or
   * not the control plane was told: a failure to say it is not the failure. One that gives no
   * answer may have been told, with the answer lost, and is not asked (ADR-0022 §6 settles the
   * transactions whose answer changes what the run reports, and this one does not). A run that
   * failed for good, or for its data, and whose word did not reach the control plane would
   * otherwise end as an exception that nothing classified, and whoever started it would not
   * know that running it again mends nothing. Untold, the run is left as a process that died
   * leaves it: its lease is no longer renewed, and the run that takes it over marks this one
   * `ABANDONED`, and finds what this one found.
   */
  private def ended(leased: LeasedRun, end: RunEnd.Failed, retried: RunRetries): Outcome = {
    val start = leased.start
    val told =
      try Right(leased.finish(end.copy(counts = retried.into(end.counts))))
      catch { case NonFatal(untold) => Left(untold) }
    told match {
      case Right(true) => Outcome.Failed(start.id, end.failure, end.message)
      case Right(false) => fenced(start, "another run ended it")
      case Left(untold) =>
        log.warn(
          s"the control plane gave no answer, and may not have been told that the run " +
            s"${start.id} failed (${end.failure}). It is reported as it failed all the same. " +
            "If it was not told, the lease of the run expires, and the run that takes it over " +
            "ends this one",
          untold
        )
        Outcome.Failed(start.id, end.failure, end.message)
    }
  }

  /**
   * A run that could not learn, within its budget, whether the transaction that ends it was
   * committed (ADR-0022 §6). Nothing more is said to the control plane: the row of the run is
   * what that transaction left, `RUNNING` with its lease running out, or ended, and the next run
   * of the source finds it, as it finds what a process that died left. It may pass.
   */
  private def unsettled(
      leased: LeasedRun,
      classed: RunFailedException,
      failure: Throwable
  ): Outcome = {
    val start = leased.start
    leased.close()
    val message = s"the run ${start.id} could not learn whether the transaction that ends it " +
      s"was committed: ${classed.getMessage}. What happened is in the control plane, and the " +
      s"next run of ${start.source} finds it"
    log.error(message, failure)
    Outcome.Failed(start.id, classed.failure, message)
  }

  /**
   * A run whose lease is another's. What it did is not committed, and its row says `ABANDONED`,
   * written by the run that took its place: there is nothing for it to say but to stop. It may
   * pass, so it is reported as a transient failure.
   */
  private def fenced(start: RunStart, how: String): Outcome = {
    val message = s"the run ${start.id} lost the lease of ${start.leaseKey}: $how. Nothing of " +
      "it was committed, and the run that holds the lease goes on with the source"
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /** The steps of one run that holds its lease. */
  final private class Attempt(
      leased: LeasedRun,
      sequence: LayerSequence,
      config: ConfigVersion,
      horizon: Option[Json],
      retried: RunRetries
  ) {
    private val start = leased.start
    // What the run is told of its tables, once for each however often it writes to it: each
    // write has a writer of its own, and so has each time that the run is tried again.
    private val told = TableWarnings.ofARun(warnings)
    private val bound = sequence.reads
    private val source = bound.source
    private val table = locator.locate(sequence.table)
    private val quarantineTable = Quarantine.table(source.id, start.layer)
    private val quarantine = locator.locate(quarantineTable)

    // The turn of this run at its source: the epoch of its lease, under the key of the lease.
    private val turn = WriterEpoch(start.leaseKey.value, leased.epoch.value)

    // One for the run, kept for all its writes: what they lose to other writers is counted in
    // it, and each is held to the epoch of the run.
    private val commits = CommitContext.forRun(start.id.uuid, turn)

    // The jobs of the run, by its tag: for a part of it that is stopped by itself.
    private val jobs = new RunJobs(spark, start.id)

    def run(): Outcome =
      prepared(heldToWhatWasIngested()) { _ =>
        leftPlanned() match {
          case Some(left) => recover(left)
          case None => planNext()
        }
      }

    /** Plans a batch that reads the files of the committed batch `of` again, and ingests it. */
    def reprocess(of: BatchSeq): Outcome =
      prepared(heldToWhatWasIngested()) { _ =>
        leftPlanned() match {
          // Planned by this run, which failed after and is tried again: it is finished.
          case Some(left) if left.plannedBy == start.id => recover(left)
          case Some(left) =>
            throw RunFailedException.permanent(
              s"the batch ${left.id} is planned: no batch is reprocessed while one is, since " +
                "it is the next run's to finish, or an operator's to give up first " +
                "(abandon-batch). Nothing was planned, read or written"
            )
          case None =>
            val earlier = BatchId(start.txnAppId, of)
            val record = database.run(Batches.find(_, earlier)).getOrElse {
              throw RunFailedException.permanent(
                s"there is no batch $earlier to reprocess. Nothing was planned, read or written"
              )
            }
            if (record.status != BatchStatus.Committed)
              throw RunFailedException.permanent(
                s"the batch $earlier is ${record.status.name}, and only a batch that was " +
                  "committed is reprocessed: its files are the ones that were taken. Nothing " +
                  "was planned, read or written"
              )
            if (bound.progress(record.plan).files.isEmpty)
              throw RunFailedException.permanent(
                s"the batch $earlier read no files, and only files are reprocessed: a window " +
                  "of a table is read again by a backfill, which moves no watermark back, and " +
                  "a full load reads the whole table at every run. Nothing was planned, read " +
                  "or written"
              )
            // The files of the batch, read as the source says to read them now (ADR-0024 §3).
            val batch = planned(bound.again(record.plan), Some(of))
            log.info(
              s"the run ${start.id} planned ${batch.id}, which reads the files of $earlier again"
            )
            hooks.at(FaultPoint.AfterPlan, batch)
            ingest(batch)
        }
      }

    /**
     * Reads the next chunk of the backfill of this run's sequence, creating the backfill if it
     * is not there; or finishes the chunk that a run before left planned.
     */
    def backfill(request: BackfillRequest): Outcome =
      prepared(backfillOf(request)) { case (backfill, planner) =>
        // One that is complete reads nothing more, and writes nothing: its table is not asked.
        if (backfill.completedAt.nonEmpty) complete(backfill)
        else
          leftPlanned() match {
            case Some(left) => recover(left)
            case None => nextChunk(backfill, planner)
          }
      }

    /**
     * What every run does before it looks for a batch, and then `next`, unless a later epoch is
     * in force.
     *
     * @param held what holds the run to what its sequence has written: it refuses a
     *   configuration that this cannot follow, and gives what the run goes on with
     */
    private def prepared[A](held: => A)(next: A => Outcome): Outcome = {
      confinement.confine(table)
      confinement.confine(quarantine)
      // Before a batch is looked for: one that is rolled forward moves the state of its
      // sequence under the configuration of this run.
      val holding = held
      // What the commits of the batches of the run say of their sequence is asked of the control
      // plane here, once, before a batch is looked for (ADR-0037 §1): whose the state is, and
      // what the backfill of the sequence is. Asked as a batch is read or written, a control
      // plane that does not answer would be taken for the source that the run was reading, and
      // a run that is cut off from its control plane and fails for a reason of its own would
      // not get to say that reason.
      controlPlane: Unit
      itsBackfill: Unit
      // Before a table is asked anything: what it then says of a batch is not changed behind
      // this run by one that held the lease before.
      announce().getOrElse(next(holding))
    }

    /**
     * The backfill of this run's sequence, and the connector's planner of its chunks: found and
     * held to what it was created with, or created now (ADR-0021 §5.3).
     *
     * @throws RunFailedException a permanent failure, for a source whose connector reads no
     *   range of it, for a backfill that is not what this run asks for or that cannot be
     *   created as it asks, and for a configuration that what the backfill has read cannot
     *   follow, unless it is complete and reads nothing more. Nothing was planned, read or
     *   written
     */
    private def backfillOf(request: BackfillRequest): (BackfillRecord, RangePlanner) = {
      val planner = bound.ranges.getOrElse {
        throw RunFailedException.permanent(
          s"${source.id} is not backfilled: its connector reads no range of it. A backfill " +
            "reads a range of the watermark column of a source that is loaded by one " +
            "(load.mode: incremental), by a connector that says that it can (ADR-0021 §5). " +
            "Nothing was created, planned, read or written"
        )
      }
      val backfill = database.run(Backfills.find(_, source.id, start.layer, request.id)) match {
        case Some(there) => resumed(there, request)
        case None => created(request, planner)
      }
      // A backfill that is complete reads nothing more, under whatever configuration.
      if (backfill.completedAt.isEmpty) heldToItsCreation(backfill)
      (backfill, planner)
    }

    /**
     * Creates the backfill that `request` asks for, under the lease of its sequence: its range
     * ends no later than the horizon of the source now, and its chunk is the one asked for or
     * `max_batch_range` of the source (ADR-0021 §5.4, §5.5).
     */
    private def created(request: BackfillRequest, planner: RangePlanner): BackfillRecord = {
      def refused(problem: String): Nothing =
        throw RunFailedException.permanent(
          s"the backfill ${start.txnAppId} is not created: $problem. Nothing was created, " +
            "planned, read or written"
        )
      val widest = source.load match {
        case incremental: Load.Incremental => incremental.maxBatchRange
        case _ => None
      }
      val chunk = request.chunk.orElse(widest).getOrElse {
        refused(
          "it is given no chunk (--chunk), and the source has no max_batch_range. A backfill " +
            "is read in chunks, since a history read in one statement is what a backfill is " +
            "for avoiding"
        )
      }
      request.range.settledBy(planner.horizon()).left.foreach(refused)
      leased.backfill(request.range.from, request.range.to, chunk) match {
        case LeasedRun.Backfill.Created(backfill) =>
          log.info(
            s"the run ${start.id} created the backfill ${start.txnAppId}, which reads " +
              s"${request.range} in chunks of ${Durations.render(backfill.chunk)}: the rows " +
              s"whose watermark is after ${backfill.from} and not after ${backfill.to}"
          )
          backfill
        // Not while this run holds the lease of its sequence: it is resumed, as any.
        case LeasedRun.Backfill.There(backfill) => resumed(backfill, request)
      }
    }

    /**
     * A backfill that a run before this one created, resumed if this run asks for what it was
     * created with (ADR-0021 §5.3). A run that asks for no chunk takes the backfill's.
     */
    private def resumed(there: BackfillRecord, request: BackfillRequest): BackfillRecord = {
      val other = Seq(
        Option.when(there.from != request.range.from || there.to != request.range.to)(
          s"the range ${request.range}, and it reads (${there.from}, ${there.to}]"
        ),
        request.chunk
          .filter(_ != there.chunk)
          .map(chunk =>
            s"chunks of ${Durations.render(chunk)}, and its chunks are of " +
              Durations.render(there.chunk)
          )
      ).flatten
      if (other.nonEmpty)
        throw RunFailedException.permanent(
          s"the backfill ${start.txnAppId} was created by the run ${there.createdBy} at " +
            s"${there.createdAt}, and this run asks for ${other.mkString(", and for ")}. A " +
            "backfill is resumed with what it was created with, and another range is another " +
            "backfill, under another id. Nothing was planned, read or written"
        )
      log.info(
        s"the run ${start.id} resumes the backfill ${start.txnAppId}, which reads " +
          s"(${there.from}, ${there.to}] in chunks of ${Durations.render(there.chunk)}, " +
          there.progress.fold("from its start")(at => s"after its chunk ${at.lastCommitted}")
      )
      there
    }

    /**
     * Refuses a configuration that changed, since the backfill of this run's sequence was
     * created, in a way that what it has read cannot follow (ADR-0021 §5.9, ADR-0007): against
     * the configuration of the run that created it, which a reset of the source does not change.
     *
     * @throws RunFailedException a permanent failure, with each such change. Nothing was
     *   planned, read or written
     */
    private def heldToItsCreation(backfill: BackfillRecord): Unit =
      database.run(ConfigSnapshots.ofBackfill(_, start.txnAppId)).foreach { created =>
        val broken =
          ConfigVersion.breakingChanges(created.content, config).filter(sequence.cannotFollow)
        if (broken.nonEmpty)
          throw RunFailedException.permanent(
            s"the configuration of ${source.id} changed since the run ${backfill.createdBy} " +
              s"created the backfill ${start.txnAppId}, in a way that what the backfill has " +
              s"read cannot follow: ${broken.map(_.message).mkString("; ")}. Nothing was " +
              "planned, read or written, and a chunk that a run left planned is as it was. A " +
              "backfill is held to the configuration that it was created with, which is in " +
              s"control.config_snapshot under the hash ${created.hash}, and which a reset of " +
              "the state of the source does not change: give the source that one, and run " +
              "the backfill again; or read what is left of its range as a backfill of its " +
              "own, under another id"
          )
      }

    /** A backfill that is complete: there is nothing more of it to read. */
    private def complete(backfill: BackfillRecord): Outcome = {
      log.info(
        s"the backfill ${start.txnAppId} is complete: it has read (${backfill.from}, " +
          s"${backfill.to}], and the run ${start.id} has nothing to read"
      )
      // What its plan saw: the range that the backfill has read whole.
      val saw = JsonObject(
        "backfill_complete" -> Json.fromBoolean(true),
        "from" -> Json.fromString(backfill.from.toString),
        "to" -> Json.fromString(backfill.to.toString)
      )
      if (leased.finish(RunEnd.Succeeded(retried.into(Idle), Some(saw))))
        Outcome.NothingNew(start.id)
      else fenced(start, "another run ended it")
    }

    /** Plans the next chunk of a backfill, from where its last one left it, and ingests it. */
    private def nextChunk(backfill: BackfillRecord, planner: RangePlanner): Outcome = {
      val range = BackfillRange
        .of(backfill.from, backfill.to)
        .fold(
          problem =>
            throw new IllegalStateException(
              s"the backfill ${start.txnAppId} has a range that no backfill is made with: $problem"
            ),
          identity
        )
      planner.chunk(range, backfill.chunk, backfill.progress.map(_.watermark)) match {
        case None =>
          throw new IllegalStateException(
            s"the backfill ${start.txnAppId} has read its range $range, and is not complete: " +
              "the commit of the chunk that ends its range completes it"
          )
        case Some(plan) =>
          // The write-ahead step, as for any batch.
          val batch = planned(plan)
          log.info(s"the run ${start.id} planned ${batch.id}, a chunk of its backfill")
          hooks.at(FaultPoint.AfterPlan, batch)
          ingest(batch)
      }
    }

    /**
     * The batch that a run before this one left planned, if one did, once the table of the
     * sequence is held to what the control plane has of it (`heldToItsTable`).
     */
    private def leftPlanned(): Option[PlannedBatch] = {
      val left = leased.planned()
      heldToItsTable(left)
      left
    }

    /**
     * Holds the table of the sequence to what the control plane has of it, under the lease and
     * before a batch is planned or finished (ADR-0037 §7). The control plane is a copy of what
     * the table says of the sequence, and a run goes on only where the two say the same.
     *
     * '''The numbers.''' The last batch of the sequence that the table has, by its transaction,
     * is the last that the control plane wrote there: the last batch that it committed with an
     * output in the table, or what the table had when an operator last reset the state of the
     * source, if that came after (`StateChanges.TableSeen`); or it is the batch that is planned,
     * which a run wrote and did not commit, and which is rolled forward. A table that has more
     * was written under another control plane, or under a copy of this one. One that has less
     * was lost, replaced or put back from a copy: a run that went on would write the batches
     * that follow to a table that does not have the ones before, with a state that says that
     * it has.
     *
     * '''The state.''' What the table has saved of the sequence, where it names that batch
     * (`SequenceStates.Read.Saved`), is the state that the control plane has, of this control
     * plane and of a run that it has: an action that sets the state says it in the table first
     * (§9), and one that did not end, or another control plane that took the table over (§10),
     * is found here. No commit is read: with the control plane sound, the commit of the last
     * batch may be out of the log, and that stops nothing.
     *
     * The numbers of the quarantine of the source and of where a batch keeps its rows are asked
     * as the plan is written (`planned`), as before.
     *
     * @param left the batch that is planned, if one is
     * @throws RunFailedException a permanent failure, with the command that is the way on.
     *   Nothing was planned, read or written
     */
    private def heldToItsTable(left: Option[PlannedBatch]): Unit =
      // A batch that was planned for another table is refused for that, with its own ways on.
      if (sequence.ownedByItsCommit && left.forall(_.target.forall(_ == table.uri))) {
        val has = tables.lastVersion(table, start.txnAppId)
        val (numbered, committed, reset) = database.run { connection =>
          val committed = Batches.lastWrittenTo(connection, start.txnAppId, sequence.table)
          // The state of the sequence of a backfill is its progress, which no action resets.
          val reset =
            if (start.backfill.nonEmpty) None
            else
              StateChanges.lastTable(connection, source.id, start.layer).collect {
                case (seen, at) if seen.uri == table.uri && committed.forall(_.value <= at.value) =>
                  seen.transaction
              }
          (Batches.last(connection, start.txnAppId), committed.map(_.value), reset)
        }
        val written = reset.getOrElse(committed)
        val planned = left.map(_.id.seq.value)
        if (has != written && !(has.nonEmpty && has == planned)) has match {
          // More than the control plane ever numbered: said as where a batch is planned.
          case Some(more) if more > numbered.fold(0L)(_.value) =>
            throw notRemembered(numbered, beyond(numbered), cause = None)
          case _ => throw notAsItWasLeft(has, written, sinceAReset = reset.nonEmpty, left)
        }
        states.read(table, start.txnAppId) match {
          case SequenceStates.Read.NotKept => throw keepsNoState()
          case SequenceStates.Read.Unreadable(why, saved) => throw saysNoState(why, saved, left)
          case SequenceStates.Read.Saved(saved) => heldToWhatIsSaved(saved, left)
          // Nothing saved, or saved of a batch before: the state is in the control plane.
          case SequenceStates.Read.NoTable | SequenceStates.Read.Beginning |
              _: SequenceStates.Read.InItsCommit =>
            ()
        }
      }

    /** The command that resets the state of the sequence of this run, but for its profile. */
    private def resetting: String = start.layer match {
      case Layer.Bronze =>
        s"reset-state --source ${source.id} --reason <text>, with --keep-watermark, " +
          "--watermark or --forget-watermark"
      case Layer.Silver => s"reset-state --source ${source.id} --layer silver --reason <text>"
    }

    /** What an operator takes the table over with (ADR-0037 §9). */
    private def takingOver: String =
      "Where this control plane is the one that goes on with the table, and the other is " +
        "stopped for good, an operator takes the table over with recover-state, for " +
        s"${source.id}$ofItsSequence and with a reason, and the run after it goes on from what " +
        "the table has"

    private val NothingDone =
      "Nothing was planned, read or written, and a batch that a run left planned is as it was"

    /**
     * Why no batch is planned or finished: the table of the sequence is not at the batch that
     * the control plane left it at, within the numbers that the control plane has.
     *
     * @param has the last batch of the sequence that the table has
     * @param written the last that the control plane has as written there
     * @param sinceAReset whether `written` is what the table had when the state of the source
     *   was last reset, and no batch was written there since
     */
    private def notAsItWasLeft(
        has: Option[Long],
        written: Option[Long],
        sinceAReset: Boolean,
        left: Option[PlannedBatch]
    ): RunFailedException = {
      val there = tables.shapeOf(table).nonEmpty
      val found = has match {
        case Some(last) => s"has the batches of ${start.txnAppId} up to #$last"
        case None if there => s"has no batch of ${start.txnAppId}"
        case None => "is not there"
      }
      val knows =
        (if (sinceAReset)
           written.fold(
             "has that it had no batch of the sequence when the state of the source was last reset"
           )(last =>
             s"has #$last as the last batch of the sequence that it had when the state of the " +
               "source was last reset"
           )
         else
           written.fold("has no batch of the sequence as written there")(last =>
             s"has #$last as the last batch of the sequence that was written there"
           )) + left.fold("")(batch => s", and ${batch.id} as planned and not written")
      val ahead = has.exists(last => written.forall(last > _))
      val givenUp = left.fold("")(batch =>
        s"gives up the batch that is planned (${givingUp(batch)}), which the table does " +
          "not have, and then "
      )
      val resetsIt =
        s"an operator ${givenUp}resets the state of the source ($resetting), each with the " +
          "--profile and the --sources of this command: the reset records what the table " +
          "has, and later runs are held to that (ADR-0037 §7)"
      val wayOn =
        if (ahead && sinceAReset)
          // Within the numbers of this control plane, and more than the reset saw: a table
          // that was put back after it, or whose files came after it.
          "The table has more of the sequence than it had at that reset, and no batch was " +
            s"written there since: it was put back, or given other files, after it. $NothingDone. " +
            s"To go on from the table as it is, $resetsIt. The reset is refused for a batch " +
            "that this control plane did not commit"
        else if (ahead)
          "The table has a batch of the sequence that this control plane did not write there, " +
            "or gave up: it was written under another control plane, or under a copy of this " +
            s"one, which two control planes over one lake are (ADR-0037 §10). $NothingDone. " +
            takingOver
        else
          "What the control plane wrote there is gone: the table was lost, replaced, or put " +
            "back from a copy that is earlier than its last batch. A run that went on would " +
            "write the batches that follow to a table that does not have the ones before, " +
            s"under a state that says that it has. $NothingDone. " +
            ((start.backfill, start.layer) match {
              case (Some(id), _) =>
                s"A backfill has no state to reset: an operator ${givenUp}reads the range of " +
                  s"$id again from its start, as a backfill of its own under another id: the " +
                  "chunks that it had written were in what the table lost (ADR-0037 §7)"
              case (None, Layer.Bronze) =>
                s"To go on from the table as it is, $resetsIt. What the table lost is not " +
                  "read again by it: a source is read from its start into a table of its own"
              case (None, Layer.Silver) =>
                s"To go on, $resetsIt. The run into Silver after it makes the rows of the " +
                  "source again from all that Bronze has"
            })
      RunFailedException.permanent(
        s"the table at ${table.uri} $found, and the control plane of this run $knows. $wayOn"
      )
    }

    /** Why nothing is planned: the table keeps no state of the sequences that write it. */
    private def keepsNoState(): RunFailedException =
      RunFailedException.permanent(
        s"the table at ${table.uri} does not keep the state of the sequences that write it: " +
          s"it does not have the feature ${KernelSequenceStates.Feature} of Delta, which the " +
          "engine gives a table with its first write (ADR-0037 §5). It was made by a version " +
          "of the engine before this one, or by something else, and this version does not " +
          s"write it. $NothingDone. Give the source a table that this version makes " +
          s"(${sequence.tableField})"
      )

    /** Why nothing is planned: what the table has saved of the sequence is no state of it. */
    private def saysNoState(
        why: String,
        saved: Option[SequenceState],
        left: Option[PlannedBatch]
    ): RunFailedException =
      RunFailedException.permanent(
        s"the table at ${table.uri} has no state of ${start.txnAppId} that can be read: $why. " +
          "What a table says of a sequence is not deduced, and not taken from another batch " +
          s"(ADR-0037 §3). $NothingDone. " +
          (saved match {
            // A state, of a batch that the table does not have: said again as the table is.
            case Some(_) if start.backfill.isEmpty && left.isEmpty =>
              s"An operator says the state of the sequence again as the table is ($resetting): " +
                "it is said in place of the one that is there"
            case Some(_) => takingOver
            case None =>
              "What is saved there was written by another version of the engine, or by " +
                "something else: the version that wrote it reads it"
          })
      )

    /**
     * Holds a state that the table has saved under the last batch of the sequence to what the
     * control plane has (ADR-0037 §7, §10): its control plane is this one, its run one that this
     * one has, and its state the one that the control plane has for that batch, which is that of
     * its plan where the batch is planned and that of the sequence where it is committed.
     */
    private def heldToWhatIsSaved(saved: SequenceState, left: Option[PlannedBatch]): Unit = {
      val under = saved.batch.fold("before its first batch")(batch => s"under the batch #$batch")
      def refused(why: String, wayOn: String): Nothing = throw RunFailedException.permanent(
        s"the table at ${table.uri} has a state of ${start.txnAppId} saved $under, and $why. " +
          s"$NothingDone. $wayOn"
      )
      if (saved.state.controlPlane != controlPlane)
        refused(
          s"it is of the control plane ${saved.state.controlPlane}, and this one is " +
            s"$controlPlane: another control plane took the table over (ADR-0037 §10)",
          takingOver
        )
      val said = database.run(Runs.find(_, saved.run)).getOrElse {
        refused(
          s"it is of the run ${saved.run}, which this control plane does not have: a copy of " +
            "this control plane, or the one that this is a copy of, took the table over " +
            "(ADR-0037 §10)",
          takingOver
        )
      }
      val ofThePlan = left.filter(batch => saved.batch.contains(batch.id.seq)).map(stateAfter)
      if (saved.state != ofThePlan.getOrElse(stateNow)) {
        val which = if (ofThePlan.nonEmpty) "that batch, by its plan" else "the sequence"
        val whose =
          s"the run ${saved.run}, a ${said.start.kind} run that is ${said.status.name} " +
            s"(${saved.from.name})"
        refused(
          s"it is another state than the control plane has for $which. " +
            (saved.from match {
              // Saved as the commit of the batch said it (§2): the table is not what moved.
              case SequenceState.From.Commit =>
                s"It is what the commit of that batch said, by $whose, saved from it while " +
                  "that commit was in the log of the table: the control plane has had another " +
                  "state since, which nothing said to this table (ADR-0037 §2, §7)"
              case _ =>
                s"It was said there by $whose: what sets the state of a sequence says it in " +
                  "its table first, and then in the control plane, and this did not get to " +
                  "the second (ADR-0037 §9)"
            }),
          (saved.from match {
            case SequenceState.From.ResetState if start.backfill.isEmpty =>
              s"The action is asked again as it was ($resetting, with the --profile and the " +
                "--sources of this command): it finds what it said in the table, and ends in " +
                "the control plane. Or the state is taken from the table: "
            case SequenceState.From.Commit if start.backfill.isEmpty && ofThePlan.isEmpty =>
              s"An operator says which state the sequence goes on from. From the one that the " +
                s"control plane has, or from one that is given: $resetting, which says it in " +
                "the table in place of the one that is there. Or from what the table has: "
            case _ => ""
          }) + takingOver
        )
      }
    }

    /** The state of the sequence as the control plane has it now (`stateAfter`, of no batch). */
    private def stateNow: CommitMetadata.State =
      itsBackfill match {
        case Some(of) =>
          CommitMetadata.State(
            controlPlane,
            of.progress.map(_.watermark),
            Some(
              CommitMetadata.State.Backfill(of.from, of.to, of.chunk, of.completedAt.nonEmpty)
            )
          )
        case None =>
          CommitMetadata.State(
            controlPlane,
            database.run(SourceStates.find(_, source.id, start.layer)).flatMap(_.watermark)
          )
      }

    /**
     * Refuses a configuration that changed in a way that what Bronze has of the source cannot
     * follow (ADR-0007), against the one that the state of the source was last advanced with.
     * The lease is this run's, so that state is not moved while it is asked.
     *
     * @throws RunFailedException a permanent failure, with each such change and what would go
     *   wrong if the source simply ran on. Nothing was planned, read or written
     */
    private def heldToWhatWasIngested(): Unit =
      database.run(ConfigSnapshots.ofState(_, source.id, start.layer)).foreach { last =>
        val broken =
          ConfigVersion.breakingChanges(last.content, config).filter(sequence.cannotFollow)
        if (broken.nonEmpty)
          throw RunFailedException.permanent(
            s"the configuration of ${source.id} changed in a way that what was ingested of " +
              s"it cannot follow: ${broken.map(_.message).mkString("; ")}. Nothing was " +
              "planned, read or written, and a batch that a run left planned is as it was. " +
              "The configuration that the state of the source was last advanced with is in " +
              s"control.config_snapshot, under the hash ${last.hash}: give the source that " +
              s"one, and run it again${sequence.otherWayOn}"
          )
      }

    /**
     * Says to the LogStore that the epoch of this run is the one in force for its lease, before
     * a table is asked anything (`EpochAnnouncement`).
     *
     * @return how the run ended, if a later epoch is in force; none, if its own is
     */
    private def announce(): Option[Outcome] =
      EpochAnnouncement.announce(hadoop, start, turn).left.toOption.map { message =>
        ended(leased, RunEnd.Failed(FailureClass.Permanent, message), retried) match {
          case refused @ Outcome.Failed(_, FailureClass.Permanent, _) =>
            log.error(s"the run ${start.id} of ${source.id} failed: $message")
            refused
          // Ended by the run that took the lease over: `fenced` said so.
          case lost => lost
        }
      }

    /**
     * Saves the state of the sequence in its table, if it is due (ADR-0037 §2, decided
     * 2026-12-29): the run has no batch, so the commit of the last one is the only thing that
     * says the state, and it leaves the log of its table once it is older than the table keeps
     * its log for. A source that is run day after day and has nothing new would lose it there
     * with every run ending well.
     *
     * '''Not in every run.''' The control plane is asked, in one statement, whether the last
     * batch was committed longer ago than half the time that the table keeps its log for, as
     * the table says it now, and no run has looked at the sequence since (`SavedStates.isDue`).
     * The look writes down what it finds, saved or not, so the runs after it ask and do nothing
     * more: one commit, which says the state and changes nothing else of the table, for each
     * batch that grows old.
     *
     * '''The run ends as it would without it''' (`besideItsEnd`): it found nothing new, which
     * is what it was started for.
     */
    private def savedIfDue(): Unit =
      besideItsEnd("found nothing new") {
        tables.keepsLog(table).exists { keeps =>
          database.run(SavedStates.isDue(_, start.txnAppId, keeps))
        }
      }

    /** Saves the state of the sequence in its table, from the commit of its last batch. */
    private def saved(inTime: () => Boolean): Unit = {
      val found =
        saver.save(start.id, sequence.table, table, commits, Some(Set(start.txnAppId)), inTime)
      // What is told starts with the stop of the sentence before it.
      val told = StateSaver.told(found)
      if (found.exists(_.outcome != SavedStates.Outcome.Saved))
        log.warn(s"the run ${start.id} looked at the table at ${table.uri}$told")
      else if (told.nonEmpty)
        log.info(s"the run ${start.id} looked at the table at ${table.uri}$told")
    }

    /**
     * Saves the state of the sequence where it is `due`, beside what the run was started for,
     * at best (decided 2026-12-31): whatever it fails with, at any of its steps, the question
     * of whether it is due, the read of the table, the commit that says the state and what is
     * written down of it, the run says so with a warning and ends as it would have. What it
     * was started for is done, or is nothing: a state that is not saved today is as due as it
     * was, `save-state --due` and `observability.saved_states` go on listing it, and the next
     * run of the source, a vacuum of its table or `save-state` saves it.
     *
     * '''Once, and within a time.''' Nothing of it is tried again, by itself or by the run:
     * a run that is tried again plans again, and what it failed with here is of nothing that
     * it planned. And it has a third of the time to live of the lease (`LeaseTiming.heartbeat`,
     * 40 s under the lease of two minutes), counted from before the question: once that is
     * past, the jobs of Spark that read the table for it are stopped, and no commit is begun.
     * A lease that was renewed on time is good for half its time to live when the save begins,
     * so the run has a sixth of it left to say its end in, with no renewal since. What is not
     * stopped is a call that is under way when the time is past: one to the control plane or
     * to the database of the LogStore, which has the timeouts of its database, and a commit
     * that had begun, which is one claim of a version.
     *
     * '''A lease that is lost is not of the save.''' What says so is let through, and so is
     * whatever the save fails with once the run knows that it lost its lease: the run ends as
     * one that lost it.
     *
     * @param when what the run did, for the warning: "found nothing new"
     * @param due whether the state is to be saved now: asked within the time, and its failure
     *   is one of the save
     */
    private def besideItsEnd(when: String)(due: => Boolean): Unit = {
      val within = timing.heartbeat
      val stopped = s"the run ${start.id} did not save the state of ${start.txnAppId} within " +
        s"${Durations.render(within)}, the time that a run has for it"
      val time = new AtomicReference(Option.empty[RunJobs.Time])
      val asked = new AtomicBoolean(false)
      try
        jobs.partWithin(SavingItsState, within, stopped) { has =>
          time.set(Some(has))
          if (due) {
            asked.set(true)
            saved(() => !has.past)
          }
        }
      catch {
        case refused: Throwable if Failures.outOfTurn(refused).nonEmpty => throw refused
        case lost: LeaseLostException => throw lost
        case NonFatal(failure) if leased.lost.nonEmpty => throw failure
        case NonFatal(failure) =>
          val why =
            if (time.get.exists(_.past))
              s"it did not fit in the time that a run has for it, ${Durations.render(within)} " +
                "(a third of leases.ttl)"
            else
              failure match {
                case Failures.Known(classed) => classed.getMessage
                case other => Failures.unclassified(other)
              }
          val what =
            if (asked.get) s"did not save the state of ${start.txnAppId} in"
            else s"could not ask whether the state of ${start.txnAppId} is due to be saved in"
          log.warn(
            s"the run ${start.id} $when, and $what the table at ${table.uri}: $why. The run " +
              "ends as it would without it. A state that is due to be saved is as due as it " +
              "was: save-state --due and observability.saved_states list it, and the next " +
              "run of the source that finds it due, a vacuum of the table or save-state " +
              "saves it",
            failure
          )
      }
    }

    /** Plans the next batch of the source, and ingests it. */
    private def planNext(): Outcome = {
      // No batch is planned: nothing that one kept of its rows is of a batch any more.
      sequence.beforeItsPlan(asItsRun)
      val state = database.run(SourceStates.find(_, source.id, start.layer))
      val context = PlanContext(clock.instant(), state.flatMap(_.watermark), leased, horizon)
      bound.planned(context) match {
        // What the plan saw is recorded with the run: why it has no batch (P11.3).
        case Planned.NothingNew(saw) =>
          log.info(s"the run ${start.id} found nothing new in ${source.id}, and has no batch")
          savedIfDue()
          if (leased.finish(RunEnd.Succeeded(retried.into(Idle), Some(saw))))
            Outcome.NothingNew(start.id)
          else fenced(start, "another run ended it")
        case Planned.Batch(plan) =>
          // The write-ahead step: from here on, the plan is what is read, and the table is
          // where it is written.
          val batch = planned(plan)
          log.info(s"the run ${start.id} planned ${batch.id}")
          hooks.at(FaultPoint.AfterPlan, batch)
          ingest(batch)
      }
    }

    /**
     * Finishes the batch that a run before this one left planned, as its table says (ADR-0005
     * §3, step 2).
     */
    private def recover(left: PlannedBatch): Outcome = {
      LogContext.batch(Some(left.id.seq), spark.sparkContext)
      // The table that is asked is the one that the batch was planned for, and no other.
      left.target.filter(_ != table.uri).foreach { planned =>
        throw RunFailedException.permanent(
          s"the batch ${left.id} was planned by the run ${left.plannedBy} to be written to " +
            s"$planned, and the configuration of ${source.id} has its table at ${table.uri} " +
            "now. A batch is finished in the table that it was planned for, where its rows " +
            "may be already: in another it would be written a second time. Nothing was read " +
            s"or written. Give the source the table that it had (${sequence.tableField}, and " +
            "the lake of the profile) and run it again. Or, where the rows of the batch are not " +
            s"in $planned, give it up and run the source again, each with the --profile and " +
            s"the --sources of this command: ${givingUp(left)}, which asks that table, and " +
            s"then $again. The batch after it is planned for the table of now"
        )
      }
      val found = Recovery.of(Some(left), table, tables)
      // Before the batch is committed as it is written, or anything of it is read.
      heldToItsPlan(left, written = found.isInstanceOf[Recovery.RollForward])
      found match {
        case Recovery.RollForward(batch) =>
          log.info(
            s"the run ${start.id} found ${batch.id}, which the run ${batch.plannedBy} planned, " +
              s"written to ${table.uri}: it is committed with nothing read"
          )
          rollForward(batch)
        case _ =>
          log.info(
            s"the run ${start.id} found ${left.id}, which the run ${left.plannedBy} planned, " +
              s"not written to ${table.uri}: its plan is run again as it was written"
          )
          // What the quarantine has under its number is the batch's, whether this run sets
          // records apart or not: whose it is, before anything is read (ADR-0037 §8).
          if (has(quarantine, left)) heldToItsWriter(quarantine, left)
          ingest(left)
      }
    }

    /**
     * Refuses a configuration that changed since the batch that a run left planned was planned,
     * in a way that its layer cannot follow: the changes that `heldToWhatWasIngested` refuses,
     * against the configuration of the run that planned the batch.
     *
     * That one holds a run to what its source has committed, and a source that has committed
     * nothing in its layer has nothing there to be held to: its first batch, left planned, was
     * finished under whatever configuration the next run came with. The records that it had set
     * apart were then of one configuration and its rows of another, where its rows are made
     * again; and where they were kept, or written already, they were of the one and the state
     * that their commit advances of the other, which no later run could tell.
     *
     * A batch that this run planned itself, at an attempt before this one, is under its own.
     *
     * @param written whether the rows of the batch are in its table, which says the ways on: a
     *   batch that is written is committed, and no operator gives it up
     * @throws RunFailedException a permanent failure, with each such change and the ways on:
     *   the configuration of before, and giving the batch up where it is not written. Nothing
     *   was read or written
     */
    private def heldToItsPlan(left: PlannedBatch, written: Boolean): Unit =
      if (left.plannedBy != start.id) {
        val planned = database.run(ConfigSnapshots.ofRun(_, left.plannedBy)).getOrElse {
          throw new IllegalStateException(
            s"the run ${left.plannedBy}, which planned the batch ${left.id}, is not in the " +
              "control plane with its configuration"
          )
        }
        val broken =
          if (planned.hash == config.hash) Vector.empty
          else
            ConfigVersion.breakingChanges(planned.content, config).filter(sequence.cannotFollow)
        if (broken.nonEmpty) {
          val before = "give the source the configuration that the batch was planned under, " +
            s"which is in control.config_snapshot under the hash ${planned.hash}, and run it again"
          val waysOn =
            if (written)
              s"Its rows are in ${table.uri} already, and a batch whose rows are written is " +
                s"committed, never given up: the one way on is to $before, which commits the " +
                "batch with nothing read. The change is then one that what was ingested " +
                s"cannot follow${sequence.otherWayOn}"
            else
              s"There are two ways on. To finish the batch as it was planned, $before. To " +
                "make its rows again under the configuration of now, give the batch up and " +
                "run the source again, each with the --profile and the --sources of this " +
                s"command: ${givingUp(left)}, and then $again. The batch after it reads again what " +
                "this one would have read; the records that this one set apart stay in the " +
                "quarantine as those of a batch that was given up, which the command " +
                "quarantine leaves out"
          throw RunFailedException.permanent(
            s"the configuration of ${source.id} changed since the run ${left.plannedBy} " +
              s"planned the batch ${left.id}, in a way that the batch cannot follow: " +
              s"${broken.map(_.change).mkString("; ")}. A batch is finished under the " +
              "configuration that it was planned under: what it set apart and what was kept " +
              "or written of its rows were made under that one, and its commit would say " +
              "that the source was ingested under this one. Nothing was read or written, " +
              s"and the batch is as it was. $waysOn"
          )
        }
      }

    /** The option that names the sequence of this run, to a command that takes a batch of it. */
    private def ofItsSequence: String =
      start.backfill.fold(start.layer match {
        case Layer.Bronze => ""
        case Layer.Silver => " --layer silver"
      })(id => s" --backfill $id")

    /** The command that gives `batch` up, but for where its profile and its sources are. */
    private def givingUp(batch: PlannedBatch): String =
      s"abandon-batch --source ${source.id} --batch ${batch.id.seq} --reason <text>$ofItsSequence"

    /** The command of this run, but for where its profile and its sources are. */
    private def again: String = start.kind match {
      case RunKind.Backfill =>
        s"backfill --source ${source.id}$ofItsSequence, with the range that it was created with"
      case RunKind.Reconcile => s"reconcile-deletes --source ${source.id}"
      case _ => s"run --source ${source.id}$ofItsSequence"
    }

    /**
     * Writes the plan of a batch down (`LeasedRun.plan`), with the version that its table has,
     * read just before: every commit that a write of the batch makes comes after its plan, and
     * so after that version (`PlannedBatch.plannedAtVersion`). None, where there is no table yet.
     */
    private def planned(plan: Json, reprocessOf: Option[BatchSeq] = None): PlannedBatch = {
      // Asked before the plan is written, of every table that the sequence writes under the
      // number of a batch: a batch that is planned under a number that one of them has is
      // finished by this run, or by the next, as one that was written there.
      val has = underItsBatches.flatMap { written =>
        tables.lastVersion(written.at, start.txnAppId).map(written -> _)
      }
      val batch =
        try
          leased.plan(
            plan,
            table,
            reprocessOf,
            tables.shapeOf(table).map(_.version),
            has.map(_._2).maxOption
          )
        catch {
          case unknown: BatchesNotRememberedException =>
            throw notRemembered(
              unknown.known,
              has.filter(_._2 > unknown.known.fold(0L)(_.value)),
              Some(unknown)
            )
        }
      LogContext.batch(Some(batch.id.seq), spark.sparkContext)
      batch
    }

    /** The tables of `underItsBatches` that have a batch after `known`, each with its last. */
    private def beyond(known: Option[BatchSeq]): Seq[(UnderItsBatches, Long)] =
      underItsBatches.flatMap { written =>
        tables
          .lastVersion(written.at, start.txnAppId)
          .filter(_ > known.fold(0L)(_.value))
          .map(written -> _)
      }

    /**
     * The tables that the sequence writes under the number of a batch (ADR-0005, As built
     * P12.8): its own; the quarantine of its source in the layer, which is of the source
     * whatever table it is given; and the table that it keeps the rows of a batch in, if it
     * keeps them in one. Delta writes nothing under a number that a table has for the
     * sequence, without a word, in any of them.
     */
    private def underItsBatches: Seq[UnderItsBatches] =
      Seq(
        UnderItsBatches("table", table, kept = false),
        UnderItsBatches("quarantine", quarantine, kept = true)
      ) ++ sequence.keepsItsRowsIn.map { staging =>
        UnderItsBatches("staging", locator.locate(staging), kept = false)
      }

    /**
     * The command by which the source makes the rows of its next batch, where a message says
     * that a batch which was given up is read again under another number: that of this run, but
     * for a reconciliation, whose next batch is one more of its own and reads no row.
     */
    private def readAgain: String = start.kind match {
      case RunKind.Reconcile => s"run --source ${source.id}$ofItsSequence"
      case _ => again
    }

    /**
     * Why no batch is planned: a table of the sequence has batches that the control plane does
     * not know, and what to do about each such table.
     *
     * @param known the last batch of the sequence that the control plane has, whatever became
     *   of it
     * @param beyond the tables that have a batch after it, each with the number of its last
     * @param cause what the control plane refused the plan with, where it was that
     */
    private def notRemembered(
        known: Option[BatchSeq],
        beyond: Seq[(UnderItsBatches, Long)],
        cause: Option[Throwable]
    ): RunFailedException = {
      val knows = known.fold("has none of them")(last => s"knows them up to #$last")
      val restore = "Run the source with the control plane that wrote the table, restored " +
        "from a copy that is later than the last batch of the table"
      // What is of the source, and not of the table that it is given: it is there whatever
      // table the source is given, and is put out of the way by hand.
      def outOfTheWay(written: UnderItsBatches): String =
        (if (written.kept)
           s"look at what it has, which the control plane of before set apart (quarantine " +
             s"--source ${source.id} --layer ${start.layer.name}), and delete its directory, " +
             "or move it out of the lake"
         else "delete its directory, which holds nothing that is kept") +
          ", and reset its registry (lakehouse-ingestion maintain-table reset --table " +
          s"${written.at.uri} --profile <file> --password <reference> --reason <text>): the " +
          "next run makes it again"
      val others = beyond.filterNot(_._1.at == table)
      val message = beyond.find(_._1.at == table) match {
        case Some((_, last)) =>
          s"the table at ${table.uri} has the batches of ${start.txnAppId} up to #$last, and " +
            s"the control plane of this run $knows: they were written under another control " +
            "plane, or under this one before it was restored from a copy that is earlier " +
            "than the table. The batch that this run was to plan would take a number that " +
            "the table has: Delta writes no batch under such a number, and its rows would " +
            "be taken for written, so that what the source has that the table does not " +
            s"would be read by no run. Nothing was planned, read or written. $restore; or " +
            s"give the source a table of its own (${sequence.tableField}), which it is read " +
            s"into from its start. $takingOver (ADR-0037 §9)" +
            others.map { case (written, has) =>
              s". The ${written.named} of the source, at ${written.at.uri}, has them up to " +
                s"#$has as well, and a table of its own gives the source no other: " +
                outOfTheWay(written)
            }.mkString
        case None =>
          val (first, last) = others.headOption.getOrElse {
            throw new IllegalStateException(s"no table has a batch after $known")
          }
          s"the ${first.named} at ${first.at.uri} has the batches of ${start.txnAppId} up to " +
            s"#$last, and the control plane of this run $knows: they were written under " +
            "another control plane, or under this one before it was restored from a copy " +
            s"that is earlier than them. It is the ${first.named} of the source, whatever " +
            "table the source is given. The batch that this run was to plan would take a " +
            "number that it has: Delta writes nothing under such a number, without a word, " +
            "and what the batch was to write there would be taken for written. Nothing was " +
            s"planned, read or written. $restore; or ${outOfTheWay(first)}" +
            others
              .drop(1)
              .map { case (written, has) =>
                s". The ${written.named} of the source, at ${written.at.uri}, has them up to " +
                  s"#$has as well: ${outOfTheWay(written)}"
              }
              .mkString
      }
      RunFailedException.permanent(message, cause.orNull)
    }

    /**
     * The commits that changed the table of a batch for it, and not its rows, which come before
     * the commit of its rows (discovery §17, P11.4): read from the log of the table, after the
     * version that the table had when the batch was planned, or from the first commit of the log
     * where it had none, to that of the rows of the batch, each by what it says of itself alone.
     * Those that a run of the batch made before it died are among them. Of the table of the batch
     * alone: its quarantine is appended to and never changed so, and its staging is no table
     * that it writes. None, where the batch wrote no row there, or the version of its rows is not
     * known; and none, accepted, where the table was deleted and made again after the plan, and
     * started its versions again below that of the plan.
     */
    private def tableChangesOf(
        batch: PlannedBatch,
        outputs: Seq[BatchOutput]
    ): Vector[BatchTableChange] = {
      val changed = outputs
        .find(_.table == sequence.table)
        .flatMap(_.version)
        .toVector
        .flatMap { rows =>
          val from = batch.plannedAtVersion.fold(0L)(_ + 1)
          tables.changesWithin(table, batch.id, from, rows - 1).map { case (version, change) =>
            BatchTableChange(sequence.table, version, change)
          }
        }
      if (changed.nonEmpty)
        log.info(
          s"the table at ${table.uri} was changed for ${batch.id} before its rows: " +
            changed.map(done => s"${done.change} at version ${done.version}").mkString(", ")
        )
      changed
    }

    /**
     * Commits a batch whose data a run before this one wrote, with nothing read and nothing
     * written: what that run did not get to say is said.
     */
    private def rollForward(batch: PlannedBatch): Outcome = {
      // Before anything of it is taken: the batch is in its table, and whose it is there is
      // asked of each table that has it.
      heldToItsWriter(table, batch)
      if (has(quarantine, batch)) heldToItsWriter(quarantine, batch)
      // From the plan alone: what the batch read is not there to be read again, and need not be.
      val progress = bound.progress(batch.plan)
      // The quarantine is written before the data, so a batch whose data is written has its
      // quarantine written, if it has one.
      val apart = Option.when(has(quarantine, batch))(
        BatchOutput(quarantineTable, versionOf(quarantine, batch))
      )
      val outputs = apart.toVector :+
        BatchOutput(sequence.table, versionOf(table, batch))
      // The counts of a run are those of the batch that it commits (ADR-0032 §5): what its
      // commits say it wrote and set apart, which the guard held to what the run that wrote it
      // counted, and what it read where that follows; the bytes, of its plan. A commit that the
      // log no longer keeps says nothing, and nothing is recorded of it. What the pass of the
      // batch took the place of is not known: the run makes no pass.
      val ofTheData = tables.commit(table, batch.id)
      val written = ofTheData.flatMap(_.rows)
      val rejected =
        if (apart.isEmpty) Some(0L) else tables.commit(quarantine, batch.id).flatMap(_.rows)
      // How many of the changes that it did not apply came late was counted by the run that wrote
      // it, and is as its commit says.
      val notApplied = sequence.notAppliedOf(
        batch.plan,
        written,
        ofTheData.flatMap(_.rowsGiven),
        lateOf(table, batch.id, ofTheData)
      )
      val read = RunCounts(
        rowsRead = sequence.readOf(batch.plan, written, rejected),
        rowsWritten = written,
        rowsRejected = rejected,
        // Of its records set apart, its commit says how many, and not why: that is in the
        // records, which it does not read.
        bytesRead = progress.bytes,
        rowsNotApplied = notApplied.rows,
        rowsLate = notApplied.late
      )
      // And what the run that wrote it kept of its rows in the lake, and did not get to let go.
      sequence.afterItsRows(asItsRun, batch)
      val changed = tableChangesOf(batch, outputs)

      hooks.at(FaultPoint.BeforeStateCommit, batch)
      val last = completes(batch)
      if (last) savedAtItsEnd()
      // The counts with the retries, for each time the commit is made, and once it is: what the
      // run says is what its row has.
      if (
        leased.commit(
          batch.id,
          progress.watermark,
          outputs,
          retried.into(read),
          progress.files,
          last,
          progress.inputs,
          // What the run that wrote a reconciliation was told the time was, as its commit says.
          tables.commit(table, batch.id).flatMap(_.sourceClock),
          changed
        )
      ) {
        log.info(s"the run ${start.id} committed ${batch.id}, rolled forward${completed(last)}")
        Outcome.RolledForward(start.id, batch.id, outputs, retried.into(read))
      } else fenced(start, "another run holds it")
    }

    /**
     * Whether the commit of a batch completes its sequence: the chunk of a backfill whose plan
     * says that there is no more after it, as it ends the range. The regular sequence is never
     * complete.
     */
    private def completes(batch: PlannedBatch): Boolean =
      start.backfill.nonEmpty && bound.more(batch.plan).isEmpty

    /**
     * Saves in its table the state of a backfill that the batch at hand completes (ADR-0037
     * §2, decided 2026-12-29): no batch of its sequence comes after, so the commit of this
     * one is the last thing that says its state, and it leaves the log in time. What says
     * that a range was read, and with which configuration, then lasts as long as the table.
     *
     * '''Before the control plane has the batch as committed.''' The table has the batch, and
     * its commit says the state, which is all that is saved; and the run is still the one that
     * is running, which is what writes down what it saved. A run that dies between the two
     * leaves the batch planned, and the one that rolls it forward comes by here again and
     * finds the state saved.
     *
     * '''At best''' (`besideItsEnd`, decided 2026-12-31): the rows of the batch are in the
     * table, and what is left of the run is to say so to the control plane. A state that
     * could not be saved does not keep the backfill from being complete: it is said with a
     * warning, and it is as due as that of any sequence that has no batch to come.
     */
    private def savedAtItsEnd(): Unit =
      besideItsEnd("has the last chunk of its backfill in its table")(true)

    private def completed(last: Boolean): String =
      if (last) s", and the backfill ${start.txnAppId} is complete" else ""

    // The backfill whose sequence the run is of, for what the commits of its chunks say of it:
    // its range and its chunk, which the control plane holds as they were when it was created.
    // Asked before the run looks for a batch (`prepared`), and of nothing after.
    private lazy val itsBackfill: Option[BackfillRecord] = start.backfill.map { id =>
      database.run(Backfills.find(_, source.id, start.layer, id)).getOrElse {
        throw new IllegalStateException(s"the backfill ${start.txnAppId} is not there")
      }
    }

    /**
     * The state of the sequence once `batch` is committed, which the commit of the batch in its
     * table says (ADR-0037 §1): what the commit of the batch in the control plane records
     * (`commit`, `rollForward`), by the same plan. It is of the plan alone, so a run that writes
     * the batch that another planned, or wrote and did not commit, says the same.
     */
    private def stateAfter(batch: PlannedBatch): CommitMetadata.State =
      CommitMetadata.State(
        controlPlane,
        bound.progress(batch.plan).watermark,
        itsBackfill.map { of =>
          CommitMetadata.State.Backfill(of.from, of.to, of.chunk, complete = completes(batch))
        }
      )

    private def has(in: TableLocation, batch: PlannedBatch): Boolean =
      tables.lastVersion(in, batch.id.app).exists(_ >= batch.id.seq.value)

    /**
     * Looks at whose the commit is that has `batch` in a table, before the run takes the batch
     * for its sequence's (ADR-0037 §8, §10). Delta skips a write under a number that a table
     * has, and the run commits such a batch in the control plane with nothing written: a batch
     * that a run before it wrote and did not finish, or that a writer of its sequence that lost
     * its lease wrote. It is that only where its commit says a run that this control plane
     * has, and, in the table of the rows, the state of the sequence with this control plane.
     * Another control plane over the lake, or a copy of this one that was restored while the
     * original went on, plans the same numbers, and its batch is not this one's: the same
     * number is other rows. A copy has the runs that the original had when it was taken, so
     * the run is also to be the one that planned the batch or one of its sequence that took the
     * lease after it, by its epoch, and the state that the commit says, the one that the plan
     * of the batch gives.
     *
     * A commit that the log of the table no longer keeps says nothing. For the table of the
     * rows, the state of the sequence that was saved in the table says whose the batch is, if
     * it names the batch (ADR-0037 §2); for a quarantine nothing does. With neither, the run is
     * refused: it is the one commit that cannot be told from another's.
     *
     * Asked where the run learns that its number is there: of a batch that it finds written
     * (`rollForward`), and of a write that Delta skipped (`written`), in the table of the rows
     * and in the quarantine alike; and of rows that a read finds kept for the batch by another
     * run, where a sequence keeps them in a table while the batch is written (`ReadContext.Batch`),
     * which is held as a quarantine is: by the run of its commit.
     *
     * @throws RunFailedException a permanent failure. Nothing was taken, and the batch stays
     *   planned
     */
    private def heldToItsWriter(in: TableLocation, batch: PlannedBatch): Unit =
      if (sequence.ownedByItsCommit) {
        // Where a batch keeps its rows while it is written, which is no table of the source.
        val keptThere = sequence.keepsItsRowsIn.map(locator.locate).contains(in)
        def notTaken(why: String): Nothing = throw RunFailedException.permanent(
          s"the table at ${in.uri} has ${batch.id} already, and $why. The run does not take " +
            "the batch for its own: nothing was committed for it in the control plane, " +
            "nothing was written after it was found, and the batch stays planned. A table has " +
            "the batch of another where two control planes write one lake, which is not " +
            "supported: one made anew over the lake, or a copy of this one that was restored " +
            "while the original went on. " +
            (if (keptThere)
               // Rows that are kept for a batch while it is written are no table of the source:
               // nothing is taken over, and the batch that is given up has them deleted.
               "That table is where a batch keeps its rows while it is written, and what it " +
                 "has under that number is not taken for this source's: the batch is given " +
                 s"up (${givingUp(batch)}), which has what is kept there deleted before the " +
                 s"next batch is planned, and the source is run again ($readAgain): its next " +
                 "batch makes its rows again under another number (ADR-0037 §8)"
             else
               "Where this control plane is the one that goes on " +
                 "with the table, and the other is stopped for good, an operator takes the " +
                 s"table over with recover-state, for ${source.id}$ofItsSequence and with a " +
                 "reason, and the run after it goes on from what the table has (ADR-0037 §8)" +
                 // A quarantine is of records set apart alone: a batch that has nothing in the
                 // table of its rows can be given up, and read again under another number.
                 (if (in == table) ""
                  else
                    ". Or, where what the quarantine has under that number is not to be this " +
                      s"source's, the batch is given up (${givingUp(batch)}) and the source " +
                      s"is run again ($readAgain): its next batch reads the same under " +
                      "another number"))
        )
        val held = tables.commit(in, batch.id)
        val whose = held match {
          case Some(commit) =>
            val at = s"its commit, at version ${commit.version},"
            val run = commit.run.getOrElse(notTaken(s"$at does not say the run that wrote it"))
            if (in == table && commit.state.isEmpty)
              notTaken(s"$at says no state of its sequence that can be read")
            (commit.state.map(_.controlPlane), run)
          case None if in == table =>
            states.read(in, batch.id.app) match {
              case SequenceStates.Read.Saved(saved) if saved.batch.contains(batch.id.seq) =>
                (Some(saved.state.controlPlane), saved.run)
              case _ =>
                notTaken(
                  "no commit that its log still keeps holds it, nor does a state of the " +
                    "sequence that was saved in the table name it: nothing says whose it is"
                )
            }
          case None =>
            notTaken("no commit that its log still keeps holds it: nothing says whose it is")
        }
        whose match {
          case (Some(another), _) if another != controlPlane =>
            notTaken(s"it is of the control plane $another, and this one is $controlPlane")
          case (_, run) =>
            database.run(Runs.find(_, run)) match {
              case None =>
                notTaken(s"it is of the run $run, which this control plane does not have")
              case Some(writer) if writer.start.id == batch.plannedBy => ()
              // A batch is written by a run of its sequence that plans batches: the epoch of
              // any other run is that of another lease, and says nothing here.
              case Some(writer) if writer.txnAppId != batch.id.app || !writer.start.kind.plans =>
                notTaken(
                  s"it is of the run $run, which is no run that writes the batches of " +
                    s"${batch.id.app}: a ${writer.start.kind} run of ${writer.txnAppId}"
                )
              // A copy of a control plane has the runs that the original had when it was
              // taken, and each of the two plans its own batch under the next number. A batch is
              // written by the run that planned it or by one that found it planned, and so took
              // the lease of the sequence after the one that planned: by no run of an epoch
              // before. Each taking of a lease counts one epoch more, and an epoch is never
              // lowered (ADR-0036), so the order is that of the takings, whatever a clock said
              // of when a run started or a batch was planned: a clock steps back.
              case Some(writer) =>
                val planner = database.run(Runs.find(_, batch.plannedBy)).flatMap(_.epoch)
                val after =
                  for (its <- writer.epoch; planned <- planner) yield its.value > planned.value
                if (!after.contains(true))
                  notTaken(
                    s"it is of the run $run, which did not plan the batch and did not take the " +
                      s"lease of its sequence after the run ${batch.plannedBy}, which planned " +
                      s"it (the epochs ${writer.epoch.fold("none")(_.toString)} and " +
                      s"${planner.fold("none")(_.toString)}): what it wrote under this number " +
                      "is a batch of another plan"
                  )
            }
        }
        // And of which plan, where the commit says it: the state after the batch is of its plan
        // alone, and a batch of another plan under this number says another. The control plane
        // would record one state for the batch, and its table say another.
        for {
          commit <- held if in == table
          said <- commit.state if said != stateAfter(batch)
        } notTaken(
          s"its commit, at version ${commit.version}, says another state of its sequence than " +
            "the plan of the batch gives: what was written under this number is a batch of " +
            "another plan"
        )
      }

    /** Where a batch is in a table that has it; none, if its log no longer keeps the commit. */
    private def versionOf(in: TableLocation, batch: PlannedBatch): Option[Long] = {
      val version = tables.committedAt(in, batch.id)
      if (version.isEmpty)
        log.warn(
          s"the table at ${in.uri} has ${batch.id}, and no commit that its log still keeps " +
            "holds it: the batch is recorded with a version that is not known"
        )
      version
    }

    /** Steps 4 to 8, for a batch whose plan is written down. */
    private def ingest(batch: PlannedBatch): Outcome = {
      // Before the read: a plan that says nothing of what its commit records is not read.
      val progress = bound.progress(batch.plan)
      // Nor is anything read by a run that has lost its lease.
      leased.verify()
      // A read that starts jobs beyond those of its plan asks the lease before each, and waits
      // within the budget of the run, while the run may go on.
      val context = ReadContext(
        spark,
        verify = () => leased.verify(),
        pause = wait => retried.pause(wait, leased.lost.isEmpty && !leased.ending): Unit,
        batch = Some(ReadContext.Batch(start.id, batch.id, commits, heldToItsWriter(_, batch)))
      )
      val read =
        try Right(bound.read(batch.plan, context))
        catch {
          case changed: SourceChangedException => Left(changed)
          case cannot: UnreadableFilesException => Left(cannot)
          case another: PlanOfAnotherKindException => Left(another)
        }
      read match {
        case Left(failed) =>
          // A run that lost its lease while it read gives nothing up. A batch is given up by a
          // transaction that the epoch of the lease fences, and not its count: one whose count
          // ran out, and that nobody took, is still the run's. And what a read meets once the
          // lease is lost may be what the loss did: a read of a file stopped for the lease fails
          // as one of a file that cannot be read does.
          leased.verify()
          failed match {
            case changed: SourceChangedException => giveUp(batch, changed)
            case cannot: UnreadableFilesException => skip(batch, progress, cannot)
            case another: PlanOfAnotherKindException => leave(batch, another)
            case other => throw other
          }
        case Right(kept: ReadResult.Kept) => finish(batch, progress, kept)
        case Right(once: ReadResult.OnePass) => finishInOnePass(batch, progress, once)
      }
    }

    /**
     * Writes a batch whose rows are read from their source as they are written, and commits
     * it. The source is asked twice: for a first row, and for the rows.
     */
    private def finishInOnePass(
        batch: PlannedBatch,
        progress: Progress,
        read: ReadResult.OnePass
    ): Outcome = {
      val readAt = clock.instant()
      hooks.at(FaultPoint.AfterRead, batch)

      // The probe is a job of Spark, and a statement at the source: neither is for a run that
      // has lost its lease.
      leased.verify()
      // One row of it is taken. A batch with none leaves in its table what its sequence says,
      // and the source is not asked again.
      val some = overItsRows(read.probe.head(1).nonEmpty)
      hooks.at(FaultPoint.AfterCounts, batch)

      val data =
        // The one pass over the rows, which counts them as it reads them, for the commit to be
        // held to (ADR-0032 §3): whole when the job of the write ends, and counted again from
        // nothing at each attempt of the write, once its rows are shaped.
        if (some) {
          val counter = spark.sparkContext.longAccumulator(s"the rows of ${batch.id} as read")
          val counted = rowsOf(
            batch,
            readAt,
            read.copy(rows = countedInto(read.rows, counter)),
            LayerSequence.Counted.AsWritten(() => counter.sum),
            () => counter.reset()
          )
          Some(writeOf(batch, counted = None)(sequence.write(counted)))
        } else ofNoRows(batch, readAt, read)

      // Rows of such a source are never records to parse: none of them is rejected.
      val known = RunCounts(rowsRejected = Some(0L), bytesRead = progress.bytes)
      val counts = data match {
        case None => known.copy(rowsRead = Some(0L), rowsWritten = Some(0L))
        // Read and written are one pass, and one count: that of the commit, which the guard
        // held to what the write read (ADR-0032). So it is where another writer of the
        // sequence wrote the batch, from the same plan: its commit is the batch's.
        case Some(write) => known.copy(rowsRead = write.rows, rowsWritten = write.rows)
      }
      val outputs =
        data.map(write => BatchOutput(sequence.table, write.version)).toVector
      // What the table has of the batch is what this run read of its source: its rows, or
      // none, where the source had no first row. Not so if another writer wrote the batch.
      commit(batch, progress, outputs, withWrites(counts, data.toSeq), data)
    }

    /**
     * A step that goes over rows that are read from their source as it does. The source may
     * fail in it, long after the connector answered, and what such a failure is for the run is
     * the connector's to say (`SourceConnector.failure`): a failure that it does not know for
     * its source's is let through as it is.
     *
     * So is a step over the rows of a read that is held apart from its source, where they are
     * made only as the step asks for them: what a run into Silver reads of Bronze, a range of
     * its versions that Delta may refuse then (ADR-0028 §2).
     *
     * A failure that has its class already is left alone. One that is said here keeps what it
     * was as its cause, so that a commit that the LogStore refused for its epoch, or the loss
     * of the lease, is still found in it by whatever ends the run.
     */
    private def overItsRows[T](step: => T): T =
      try step
      catch {
        case classed: RunFailedException => throw classed
        case NonFatal(failed) => throw bound.failure(failed).getOrElse(failed)
      }

    /** This run, for what its sequence does of its own beside its batches. */
    private def asItsRun: LayerSequence.Run =
      LayerSequence.Run(start.id, spark, commits, () => leased.verify())

    /**
     * The commit of a batch that is written: step 7.
     *
     * @param data the write of its rows to Bronze, if it had rows: whether what the tables have
     *   of the batch is what this run read of its source, and not what another writer of its
     *   sequence did, and what the write did to the table
     */
    private def commit(
        batch: PlannedBatch,
        progress: Progress,
        outputs: Vector[BatchOutput],
        written: RunCounts,
        data: Option[Written],
        asOf: Option[Instant] = None
    ): Outcome = {
      val readByThisRun = data.forall(_.byThisRun)
      // What the source said the time was before the keys of a reconciliation were read: as this
      // run was told, for a batch that it wrote; as the commit of the batch says, for one that
      // another writer of the sequence wrote from keys of its own.
      val sourceClock =
        if (readByThisRun) asOf
        else asOf.flatMap(_ => tables.commit(table, batch.id).flatMap(_.sourceClock))
      val changed = tableChangesOf(batch, outputs)
      hooks.at(FaultPoint.BeforeStateCommit, batch)
      val last = completes(batch)
      if (last) savedAtItsEnd()
      // As in `rollForward`: the counts are made for each time the commit is, and once it is.
      if (
        leased.commit(
          batch.id,
          progress.watermark,
          outputs,
          retried.into(written),
          progress.files,
          last,
          progress.inputs,
          sourceClock,
          changed
        )
      ) {
        log.info(s"the run ${start.id} committed ${batch.id}${completed(last)}")
        val counts = retried.into(written)
        // What comes after: what the plan says, for a plan of this run's, and for a chunk of a
        // backfill, whose range is the same whoever planned it. For a batch that a run before
        // this one planned, under a horizon that was not this invocation's, a plan made anew;
        // unless the plan is its source whole and this run has just read it, which is what a
        // plan made anew would read.
        val next =
          if (batch.plannedBy == start.id || start.backfill.nonEmpty)
            bound.more(batch.plan).fold[Outcome.Next](Outcome.Next.Ends)(Outcome.Next.Within)
          else if (readByThisRun && bound.wholeWhenRead(batch.plan)) Outcome.Next.Ends
          else Outcome.Next.Afresh
        Outcome.Ingested(
          start.id,
          batch.id,
          outputs,
          counts,
          next,
          data.fold(Outcome.TableChanged.Nothing)(_.changed)
        )
      } else fenced(start, "another run holds it")
    }

    /**
     * Writes what was read of a batch and is held apart from its source, its quarantine and
     * then its data, and commits it; and then lets go of what the read kept of it
     * (`ReadResult.Kept.letGo`), however the attempt ended: after everything that reads the
     * rows, the commit of the batch among it. An attempt that failed is said as it failed, and
     * a read of a copy that is no longer there is told for what it is before anything is let go
     * (`Failures.beforeLettingGo`). A fatal error of the JVM lets go of nothing.
     */
    private def finish(batch: PlannedBatch, progress: Progress, read: ReadResult.Kept): Outcome = {
      val outcome =
        try writeAndCommit(batch, progress, read)
        catch {
          case NonFatal(failed) =>
            val said = Failures.beforeLettingGo(failed)
            letGoOf(read, batch, failed = Some(said))
            throw said
        }
      letGoOf(read, batch, failed = None)
      outcome
    }

    /**
     * Lets go of what the read of a batch kept apart from its source, once the attempt at the
     * batch is over. A failure to let it go fails nothing (Spark lets go of what it keeps when
     * the driver collects it): it is a warning after a batch that the attempt wrote and
     * committed, and it is logged with the failure of an attempt that failed, which is what the
     * run says.
     *
     * @param failed what the attempt failed with, if it did
     */
    private def letGoOf(
        read: ReadResult.Kept,
        batch: PlannedBatch,
        failed: Option[Throwable]
    ): Unit =
      try read.letGo()
      catch {
        case NonFatal(cannot) =>
          failed match {
            case None =>
              log.warn(
                s"the attempt at ${batch.id} is over, and what its read kept of it apart from " +
                  "its source could not be let go: Spark lets go of it when the driver " +
                  "collects it. The batch is as the attempt left it",
                cannot
              )
            case Some(attempt) =>
              log.warn(
                s"the attempt at ${batch.id} failed (${attempt.getClass.getName}), and what its " +
                  "read kept of it apart from its source could not be let go after it: Spark " +
                  "lets go of it when the driver collects it. What the attempt failed with is " +
                  "what the run says",
                cannot
              )
          }
      }

    /**
     * Writes what was read of a batch and is held apart from its source, its quarantine and
     * then its data, and commits it.
     */
    private def writeAndCommit(
        batch: PlannedBatch,
        progress: Progress,
        read: ReadResult.Kept
    ): Outcome = {
      val readAt = clock.instant()
      hooks.at(FaultPoint.AfterRead, batch)

      // A run that lost its lease while it read counts nothing, and writes nothing.
      leased.verify()
      // Of what Spark keeps of the read (`ReadResult`): the files are not read again. A read
      // that counts itself is asked: its rows are not one for each record that it read.
      val ofTheRead = overItsRows {
        read.counts.fold {
          val rows = read.rows.count()
          val apart = read.unparsed.fold(Map.empty[String, Long])(ReadResult.setApartByType)
          ReadResult.Counted(rows + apart.values.sum, rows, apart)
        }(count => count())
      }
      val (rows, unparsed) = (ofTheRead.rows, ofTheRead.unparsed)
      val counted = RunCounts(
        rowsRead = Some(ofTheRead.read),
        rowsWritten = Some(0L),
        rowsRejected = Some(unparsed),
        bytesRead = progress.bytes,
        rowsSuperseded = sequence.supersededOf(batch.plan, ofTheRead),
        rejectedByType = Option.when(unparsed > 0)(ofTheRead.setApart)
      )
      hooks.at(FaultPoint.AfterCounts, batch)

      // The quarantine before the data (ADR-0005 §3, step 5), and whatever becomes of the batch:
      // a record that was rejected is there to be looked at, the more so when there are too many.
      val apart = read.unparsed.filter(_ => unparsed > 0).map { records =>
        // The counts were jobs of Spark: a run that lost its lease in them writes no table.
        leased.verify()
        val written = this.written(quarantine, batch, counted = Some(unparsed)) {
          overItsRows {
            // Held to the records that the run set apart (ADR-0032 §3).
            val held = BatchWrite.Held(
              Some(CommitContext.Expected.exactly(DeltaTableTransactions.RowsWritten, unparsed))
            )
            new QuarantineWriter(confinement, tables, commits, held, told)
              .write(quarantine, QuarantineBatch(start.id, source.id, batch.id, readAt), records)
          }
        }
        hooks.at(FaultPoint.AfterQuarantineWrite, batch)
        written
      }

      if (source.quality.exceededBy(rejected = unparsed, read = ofTheRead.read))
        tooManyRejected(batch, withWrites(counted, apart.toSeq))
      else {
        val data =
          if (rows > 0)
            Some(
              writeOf(batch, counted = Some(rows))(
                sequence.write(rowsOf(batch, readAt, read, LayerSequence.Counted.Before(rows)))
              )
            )
          else ofNoRows(batch, readAt, read)
        // The rows are in their table: what the sequence kept of them in the lake while it
        // wrote is let go, under the lease, before the batch is committed (what the read kept
        // apart from its source is let go once the attempt is over: `finish`). A run that dies
        // from here on leaves a batch that its table has, which is committed with nothing
        // read. The lease is not asked for here: a sequence that deletes what it kept asks,
        // and one that kept nothing leaves the batch to its commit, which a run whose count ran
        // out still makes if the control plane has its lease as its own.
        overItsRows(sequence.afterItsRows(asItsRun, batch))

        val outputs = apart.map(write => BatchOutput(quarantineTable, write.version)).toVector ++
          data.map(write => BatchOutput(sequence.table, write.version))
        val notApplied = sequence.notAppliedOf(
          batch.plan,
          data.fold(Option(0L))(_.rows),
          data.fold(Option(0L))(_.rowsGiven),
          data.flatMap(_.late)
        )
        val counts = withWrites(
          // What the commit of the table counted, and not what the run counted before it. If
          // another writer of this sequence wrote the batch, from the same plan, its rows are
          // there once, and this run wrote none of them.
          counted.copy(
            rowsWritten = data.fold(Option(0L))(_.rows),
            rowsNotApplied = notApplied.rows,
            rowsLate = notApplied.late
          ),
          apart.toSeq ++ data
        )
        commit(batch, progress, outputs, counts, data, read.asOf)
      }
    }

    /**
     * Writes a batch to the table of its sequence, once the lease is looked at a last time.
     *
     * @param counted as for `written`
     */
    private def writeOf(batch: PlannedBatch, counted: Option[Long])(
        write: => BatchWrite.Result
    ): Written = {
      leased.verify()
      val done = this.written(table, batch, counted)(overItsRows(write))
      hooks.at(sequence.afterItsCommit, batch)
      done
    }

    /**
     * What a batch with no rows leaves in the table of its sequence (`LayerSequence.writeNoRows`):
     * a batch of Silver is a commit of its table whatever it has (ADR-0028 §6), and one of
     * Bronze is a commit of its transaction alone, to a table that is there (ADR-0037 §4), so
     * that the table says each batch that is committed. No table is made of no row: a batch
     * of Bronze whose table is not there leaves nothing.
     */
    private def ofNoRows(
        batch: PlannedBatch,
        readAt: Instant,
        read: ReadResult
    ): Option[Written] = {
      leased.verify()
      overItsRows(
        sequence.writeNoRows(rowsOf(batch, readAt, read, LayerSequence.Counted.Before(0L)))
      ).map { result =>
        val done = this.written(table, batch, counted = Some(0L))(result)
        hooks.at(sequence.afterItsCommit, batch)
        done
      }
    }

    /**
     * The rows of a batch as the write of its sequence is given them, with what it writes by.
     *
     * @param counted what the run counted of them, which the commit of the write is held to
     * @param afterShape what the run does once the rows of an attempt of the write are shaped,
     *   before what a test does there: a count of rows as they are written starts again
     */
    private def rowsOf(
        batch: PlannedBatch,
        readAt: Instant,
        read: ReadResult,
        counted: LayerSequence.Counted,
        afterShape: () => Unit = () => ()
    ): LayerSequence.Rows =
      LayerSequence.Rows(
        table,
        start.id,
        batch,
        readAt,
        read,
        confinement,
        tables,
        commits,
        () => { afterShape(); hooks.afterShape(batch) },
        counted,
        rows => hooks.given(batch, rows),
        told,
        stateAfter(batch)
      )

    /**
     * What a write of the batch to one of its tables came to.
     *
     * @param counted how many rows the run counted before it gave them to the write, if it
     *   did: the commit is held to it, and a difference is said
     */
    private def written(to: TableLocation, batch: PlannedBatch, counted: Option[Long])(
        write: => BatchWrite.Result
    ): Written = {
      // What the rows changed of the table, as their commit records it (ADR-0025 §11).
      def recorded(change: SchemaChange, version: Long): Unit =
        if (!change.isEmpty)
          log.info(
            s"the commit of ${batch.id} at version $version of ${to.uri} has what its source " +
              s"changed of the table: ${change.summary}"
          )
      write match {
        case BatchWrite.Written(
              version,
              conflicts,
              rows,
              change,
              widening,
              changeData,
              repartitioned
            ) =>
          recorded(change, version)
          rows match {
            case None =>
              log.warn(
                s"the commit of ${batch.id} at version $version of ${to.uri} does not say how " +
                  "many rows it wrote, and what the run wrote there is recorded as not known. " +
                  s"A session of the engine has Delta say it (${DeltaTableTransactions.RowsWritten})"
              )
            // The commit was held to what the run counted, where it counted (ADR-0032).
            case Some(_) => ()
          }
          Written(
            Some(version),
            byThisRun = true,
            conflicts,
            rows,
            Outcome.TableChanged(change, widening, changeData, repartitioned)
          )
        // The changes of a batch, merged into the rows that the table has (ADR-0028 §4): what the
        // commit counts is the rows that it added or changed, and a change that is not after the
        // row of its key, or that has its values already (P12.0), is none of them. The run
        // counted the changes, and the commit is not held to that count. A merge is given,
        // besides the changes, the rows of the table that the last snapshot of a full load does
        // not have, which it reads and marks (ADR-0028 §8): they are the rows that the commit
        // says it was given and the run did not count. Of the changes that it did not apply,
        // those that came late were counted before it, where they were (`SilverWriter.merge`),
        // and the others have the values of their row; where what was counted is not known to
        // be of the table that the merge read, the two are said as one.
        case BatchWrite.Merged(version, conflicts, rows, change, rowsGiven, notAfter) =>
          recorded(change, version)
          rows match {
            case None =>
              log.warn(
                s"the commit of ${batch.id} at version $version of ${to.uri} does not say how " +
                  "many rows it added or changed, and what the run wrote there is recorded as " +
                  "not known. A session of the engine has Delta say it"
              )
            case Some(said) =>
              val marked = for {
                all <- rowsGiven
                changes <- counted
              } yield all - changes
              marked.filter(_ > 0).foreach { gone =>
                log.info(
                  s"the merge of ${batch.id} into ${to.uri} marked deleted $gone rows that the " +
                    "table had of the source as there, and that the last snapshot of the source " +
                    "in Bronze does not have"
                )
              }
              counted.map(_ + marked.filter(_ > 0).getOrElse(0L)).filter(_ != said).foreach {
                changes =>
                  log.info(
                    s"of the $changes changes of ${batch.id}, the commit at version $version of " +
                      s"${to.uri} added or changed $said rows: " +
                      notAfter.fold(
                        "the others are not after the row that the table has of their key, " +
                          "or have its values already, and changed nothing"
                      ) { late =>
                        s"${late.rows} came late, and are not after the row that the table " +
                          s"has of their key, and ${changes - said - late.rows} have its " +
                          "values already. They changed nothing"
                      }
                  )
              }
          }
          Written(
            Some(version),
            byThisRun = true,
            conflicts,
            rows,
            Outcome.TableChanged(change, typeWideningTurnedOn = false),
            rowsGiven = rowsGiven,
            late = notAfter.map(_.rows)
          )
        // The merge of a reconciliation (ADR-0028 §8): what its commit counts is the rows that
        // it marked or brought back, which the write said before it made it. The run counted
        // the keys that it read, and the commit is not held to that count.
        case BatchWrite.Reconciled(version, conflicts, rows) =>
          if (rows.isEmpty)
            log.warn(
              s"the commit of ${batch.id} at version $version of ${to.uri} does not say how " +
                "many rows it marked or brought back, and what the run wrote there is recorded " +
                "as not known. A session of the engine has Delta say it"
            )
          Written(Some(version), byThisRun = true, conflicts, rows)
        // A run before this one wrote it, or another writer of its sequence did: what its commit
        // counts is the batch's (ADR-0032 §5).
        case BatchWrite.AlreadyThere(version) =>
          // Whose it is, before it is taken (ADR-0037 §8).
          heldToItsWriter(to, batch)
          if (version.isEmpty)
            log.warn(
              s"the table at ${to.uri} has ${batch.id}, and no commit that its log still keeps " +
                "holds it: the batch is recorded with a version that is not known"
            )
          val commit = version.flatMap(_ => tables.commit(to, batch.id))
          Written(
            version,
            byThisRun = false,
            conflicts = 0,
            rows = commit.flatMap(_.rows),
            rowsGiven = commit.flatMap(_.rowsGiven),
            late = lateOf(to, batch.id, commit)
          )
      }
    }

    /**
     * How many changes of a batch that this run did not write came late, as its commit says, by
     * the rule of the run that wrote it (`BatchWrite.stillSo`); none, where it is not known.
     */
    private def lateOf(
        in: TableLocation,
        batch: BatchId,
        commit: Option[BatchCommit]
    ): Option[Long] =
      for {
        of <- commit
        late <- of.late if BatchWrite.stillSo(tables, in, batch, source.id, late, of)
      } yield late.rows

    /**
     * What the writes of the run cost it: how often a table changed under one, and the versions
     * that they lost to other writers. Neither is counted for a run that wrote nothing.
     */
    private def withWrites(counts: RunCounts, writes: Seq[Written]): RunCounts =
      if (writes.isEmpty) counts
      else
        counts.copy(
          writeConflicts = Some(writes.map(_.conflicts).sum),
          commitContention = Some(Math.toIntExact(commits.contention))
        )

    /**
     * More records were rejected than the source allows: the batch is not committed (ADR-0008,
     * exit code 5). Its rejected records are in quarantine, and nothing of it is in Bronze.
     */
    private def tooManyRejected(batch: PlannedBatch, counts: RunCounts): Outcome = {
      val (rejected, read) = (counts.rowsRejected.getOrElse(0L), counts.rowsRead.getOrElse(0L))
      ended(
        leased,
        RunEnd.Failed(
          FailureClass.Data,
          s"$rejected of the $read records of ${batch.id} were set apart, " +
            s"${sequence.setApartAs}, which is more " +
            s"than the share that ${source.id} allows, ${source.quality.maxRejectedRatio} " +
            "(quality.max_rejected_ratio). The batch is not committed, and nothing of it was " +
            s"written to ${sequence.named}: it stays planned. The records are in quarantine, at " +
            quarantine.uri,
          counts
        ),
        retried
      )
    }

    /**
     * Gives up a batch whose plan the source no longer has, if its table does not have the
     * batch (ADR-0018).
     */
    private def giveUp(batch: PlannedBatch, changed: SourceChangedException): Outcome =
      Recovery.of(Some(batch), table, tables) match {
        case Recovery.RollForward(_) =>
          throw new IllegalStateException(
            s"the source of ${batch.id} changed after the batch was planned, and the table at " +
              s"${table.uri} has the batch: another writer of this sequence wrote it. Nothing " +
              "was given up, and nothing was changed: the run after this one recovers the " +
              s"batch as the table says. What changed: ${changed.summary}"
          )
        case _ =>
          val message = s"${batch.id} was given up, and the next run plans anew: " +
            changed.summary
          log.warn(message)
          // Made for each time the transaction is, with the retries made by then.
          def end = RunEnd.Failed(
            FailureClass.Transient,
            message,
            retried.into(RunCounts(rowsWritten = Some(0L)))
          )
          if (leased.abandon(batch.id, changed.summary, Some(changedDetail(changed)), end))
            Outcome.GivenUp(start.id, batch.id, changed.summary)
          else fenced(start, "another run holds it")
      }

    /**
     * Gives up a batch whose plan is not this run's to read, if its table does not have it: the
     * reconciliation that a run left planned, found by a run of the source into Silver, which
     * reads nothing of the source itself (ADR-0028 §8). The run succeeds: nothing is wrong with
     * the source or with it, and the next run plans what this one is for. A reconciliation names
     * nothing that the next one does not read anew.
     */
    private def leave(batch: PlannedBatch, another: PlanOfAnotherKindException): Outcome =
      Recovery.of(Some(batch), table, tables) match {
        case Recovery.RollForward(_) =>
          throw new IllegalStateException(
            s"the plan of ${batch.id} is not this run's to read, and the table at ${table.uri} " +
              "has the batch: another writer of this sequence wrote it. Nothing was given up, " +
              "and nothing was changed: the run after this one recovers the batch as the table " +
              s"says. Why it is not read: ${another.summary}"
          )
        case _ =>
          log.warn(
            s"${batch.id} was given up, with nothing of it written, and the next run plans " +
              s"anew: ${another.summary}"
          )
          // Made for each time the transaction is, with the retries made by then.
          def end = RunEnd.Succeeded(retried.into(RunCounts(rowsWritten = Some(0L))))
          if (leased.abandon(batch.id, another.summary, None, end))
            Outcome.LeftToItsKind(start.id, batch.id, another.summary)
          else fenced(start, "another run holds it")
      }

    /**
     * Gives up a batch with files that cannot be read, under a source that skips them, if its
     * table does not have the batch: the files are recorded as `FAILED`, with why, in the
     * transaction that gives the batch up, and the run succeeds, having done what its source
     * says (ADR-0023 §5). The next plan is made without them.
     *
     * A reprocess skips nothing: its files were taken, by the batch that read them, and an
     * operator named them. One that cannot be read fails it as permanent.
     */
    private def skip(
        batch: PlannedBatch,
        progress: Progress,
        cannot: UnreadableFilesException
    ): Outcome = {
      if (batch.reprocessOf.nonEmpty)
        throw RunFailedException.permanent(
          s"${batch.id} reads again files that were taken, which an operator named, and a " +
            s"reprocess skips none of them: ${cannot.summary}. The batch stays planned, and " +
            "abandon-batch gives it up",
          cannot
        )
      val files = progress.files.getOrElse(
        throw new IllegalStateException(
          s"the read of ${batch.id} says that files of it cannot be read, and its plan names none"
        )
      )
      val byName = files.files.map(file => file.name.value -> file).toMap
      val failed = cannot.unreadable.map { one =>
        ProcessedFiles.FailedFile(
          byName.getOrElse(
            one.item,
            throw new IllegalStateException(
              s"the read of ${batch.id} says that '${one.item}' cannot be read, and its plan " +
                "has no file of that name"
            )
          ),
          one.why
        )
      }
      Recovery.of(Some(batch), table, tables) match {
        case Recovery.RollForward(_) =>
          throw new IllegalStateException(
            s"files of ${batch.id} cannot be read, and the table at ${table.uri} has the " +
              "batch: another writer of this sequence wrote it. Nothing was given up, and " +
              "nothing was changed: the run after this one recovers the batch as the table " +
              s"says. What cannot be read: ${cannot.summary}"
          )
        case _ =>
          log.warn(
            s"${batch.id} was given up, and the next run plans without the files that cannot " +
              s"be read: ${cannot.summary}"
          )
          // Made for each time the transaction is, with the retries made by then.
          def end = RunEnd.Succeeded(retried.into(RunCounts(rowsWritten = Some(0L))))
          if (leased.abandon(batch.id, cannot.summary, Some(unreadableDetail(cannot)), end, failed))
            Outcome.FilesSkipped(start.id, batch.id, cannot.unreadable)
          else fenced(start, "another run holds it")
      }
    }
  }
}

object IngestionService {

  private val log = LoggerFactory.getLogger(classOf[IngestionService])

  /** The part of a run that saves the state of its sequence: what its jobs are stopped by. */
  private val SavingItsState = "saving-its-state"

  /**
   * A table that a sequence writes under the number of a batch.
   *
   * @param named what it is of the source, as a message says it
   * @param kept whether what it has is kept for somebody to look at, as what a run set apart
   */
  final private case class UnderItsBatches(named: String, at: TableLocation, kept: Boolean)

  /** How a run ended, for whoever started it. */
  sealed trait Outcome {
    def run: RunId
  }

  object Outcome {

    /**
     * Another run holds the lease of the source: `SKIPPED_LOCKED`, and not a failure (2). Or
     * nobody does, and a compaction waits for it, which then is busy for every other run
     * (ADR-0033 §1); or an erasure does either, which takes the lease of every sequence that
     * writes its tables (ADR-0035).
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

    /** The source had nothing new. The run succeeded, with no batch (0). */
    final case class NothingNew(run: RunId) extends Outcome

    /**
     * A batch was committed (0): one that this run planned, or one that a run before left
     * planned with its data not written, whose plan this run ran again.
     *
     * @param outputs the tables that it wrote, each with the version of its rows: none, for a
     *   batch that had no rows
     * @param changed what the write of its rows did to the table of Bronze beyond them, which
     *   the run says on its line (ADR-0025 §11)
     */
    final case class Ingested(
        run: RunId,
        batch: BatchId,
        outputs: Seq[BatchOutput],
        counts: RunCounts,
        next: Next = Next.Ends,
        changed: TableChanged = TableChanged.Nothing
    ) extends Outcome

    /**
     * What the write of the rows of a batch did to its table of Bronze beyond its rows: what it
     * changed of the schema, and what of the read went elsewhere, as the commit of the rows
     * records it (`SchemaChange`); and whether it turned type widening on for the table, or
     * change data, for the Silver of its source (ADR-0028 §2), each in a commit of its own,
     * which changes the protocol of the table; and the partitioning that the rebuild of a table
     * of Silver that one source writes gave it, in a commit of its own that wrote every row of
     * it again (ADR-0028 §9). Nothing, for a batch with no rows, and for one that another writer
     * of its sequence wrote, whose change was that writer's to make.
     */
    final case class TableChanged(
        schema: SchemaChange,
        typeWideningTurnedOn: Boolean,
        changeDataTurnedOn: Boolean = false,
        repartitioned: Option[BatchWrite.Repartitioned] = None
    ) {
      def isEmpty: Boolean =
        schema.isEmpty && !typeWideningTurnedOn && !changeDataTurnedOn && repartitioned.isEmpty
    }

    object TableChanged {
      val Nothing: TableChanged = TableChanged(SchemaChange.Unchanged, typeWideningTurnedOn = false)
    }

    /**
     * What an invocation is to do after a batch is committed (discovery §17, P6.10). A batch
     * that a run rolls forward is followed as `Afresh`, whatever its plan: what it has is as
     * old as the run that wrote it.
     */
    sealed trait Next
    object Next {

      /**
       * The invocation has read as far as it may: the plan of the batch says so, for a plan
       * of this invocation's. Or the batch was planned by a run before it, its plan is its
       * source whole (`SourceConnector.wholeWhenRead`), and this run has just read it.
       */
      case object Ends extends Next

      /**
       * The plan says that there is more, and the next run plans against this horizon. For a
       * chunk of a backfill, it is the end of its range, which the next run of the backfill
       * has already.
       */
      final case class Within(horizon: Json) extends Next

      /**
       * The batch was planned by a run before this one, of another invocation, and stops
       * short of what the source has by now: the next run plans as the first of an invocation
       * does, and fixes the horizon.
       */
      case object Afresh extends Next
    }

    /**
     * A batch that a run before this one wrote, and did not get to commit, was committed (0).
     * This run read nothing and wrote nothing: it said what the other could not.
     *
     * @param outputs the tables that the batch wrote, each with the version of its rows where
     *   the log of the table still says it
     */
    final case class RolledForward(
        run: RunId,
        batch: BatchId,
        outputs: Seq[BatchOutput],
        counts: RunCounts
    ) extends Outcome

    /**
     * The source changed under the plan of the batch, and the batch was given up: the next run
     * plans anew (ADR-0018). The run failed, as a transient failure (3).
     */
    final case class GivenUp(run: RunId, batch: BatchId, reason: String) extends Outcome

    /**
     * Files of the batch cannot be read, and the source skips them (ADR-0023): the batch was
     * given up, and each file recorded as `FAILED`, with why. The run succeeded, and the next
     * run plans without them (0).
     */
    final case class FilesSkipped(
        run: RunId,
        batch: BatchId,
        skipped: Seq[UnreadableFilesException.Unreadable]
    ) extends Outcome

    /**
     * The batch that a run before this one left planned is not this run's to read, and was
     * given up with nothing of it written: a reconciliation, found by a run of the source into
     * Silver (ADR-0028 §8). The run succeeded, and the next run plans what this one is for (0).
     */
    final case class LeftToItsKind(run: RunId, batch: BatchId, reason: String) extends Outcome

    /** The run failed, with the class that says what to do next (3, 4 or 5). */
    final case class Failed(run: RunId, failure: FailureClass, message: String) extends Outcome
  }

  /**
   * The rows of a read, each counted into `counter` as the job that reads them reaches it: by a
   * function of no column, which the plan keeps where it is since it is not deterministic, and
   * which is no predicate of the read (`SparkJdbcContractSpec`). Spark applies what a task of an
   * action counts once, and not for a task that failed (ADR-0032 §3).
   */
  private def countedInto(rows: DataFrame, counter: LongAccumulator): DataFrame = {
    val counting = udf { () => counter.add(1L); true }.asNondeterministic()
    rows.where(counting())
  }

  /** What a run that had nothing to do counted: nothing, which it knows. */
  private val Idle = RunCounts(
    rowsRead = Some(0L),
    rowsWritten = Some(0L),
    rowsRejected = Some(0L),
    bytesRead = Some(0L)
  )

  /**
   * A table that has a batch, after a write of it.
   *
   * @param version where the batch is in the table; none, for a batch that the table had
   *   already, in a commit that its log no longer keeps
   * @param byThisRun whether this write put it there; if not, the table had it already
   * @param conflicts how many times the write was made again because the table had changed
   * @param rows how many rows this write put there, as its commit says; none, for a batch that
   *   the table had already, and for a commit that does not say
   * @param changed what this write did to the table beyond its rows
   * @param rowsGiven for the commit of a `MERGE`, the rows that it says that it was given
   * @param late for a `MERGE` that this write made, how many of those came late, where it is
   *   known (`BatchWrite.Merged.notAfter`)
   */
  final private case class Written(
      version: Option[Long],
      byThisRun: Boolean,
      conflicts: Int,
      rows: Option[Long],
      changed: Outcome.TableChanged = Outcome.TableChanged.Nothing,
      rowsGiven: Option[Long] = None,
      late: Option[Long] = None
  )

  /** How many things that changed are kept with a batch that is given up, of however many. */
  val ChangedKept = 1000

  /**
   * The files of a plan that cannot be read, as a batch that is given up for them keeps them
   * (`abandon_detail`): each by its name in the plan, with why, and how many there were. The
   * first `ChangedKept` are kept: each is recorded in `processed_file` too.
   */
  def unreadableDetail(cannot: UnreadableFilesException): Json = Json.obj(
    "unreadable" -> Json.fromValues(cannot.unreadable.take(ChangedKept).map { one =>
      Json.obj("item" -> Json.fromString(one.item), "why" -> Json.fromString(one.why))
    }),
    "total" -> Json.fromInt(cannot.unreadable.size)
  )

  /**
   * What of a plan changed, as a batch that is given up keeps it (`abandon_detail`): each thing
   * by the name the plan has it under, with how it is not as it was planned, and how many there
   * were. The first `ChangedKept` are kept: the plan of the batch names them all.
   */
  def changedDetail(changed: SourceChangedException): Json = Json.obj(
    "changed" -> Json.fromValues(changed.changed.take(ChangedKept).map { one =>
      Json.obj("item" -> Json.fromString(one.item), "change" -> Json.fromString(one.change))
    }),
    "total" -> Json.fromInt(changed.changed.size)
  )
}
