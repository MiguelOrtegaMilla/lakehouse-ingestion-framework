package lakehouse.ingestion.engine.vacuum

import java.io.{FileNotFoundException, IOException, OutputStream}
import java.time.Instant

import scala.concurrent.duration._
import scala.util.control.NonFatal

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  Durations,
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
  ControlDatabase,
  LeasedRun,
  LeaseLostException,
  SavedStates,
  VacuumGuard
}
import lakehouse.ingestion.engine.delta.{
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  Lake,
  SequenceStates,
  StateSaver
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.{
  EpochAnnouncement,
  Failures,
  FaultHooks,
  LogContext,
  RunEnded,
  RunJobs,
  RunRetries,
  VacuumPoint
}
import lakehouse.ingestion.logstore.{CommitContext, EpochNotInForceException, TableMaintenance}
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/**
 * The vacuum of a table that a source writes (ADR-0034): the files that the table has no
 * longer, which a compaction took away, and those that no commit of it names, which a write
 * that died before its commit left, deleted once they are older than the table keeps them.
 *
 * '''A run of its own''', of the kind `vacuum`, of the source that asked for it and of its
 * layer. It takes the lease of the compaction of its table, by the identity of the table, so
 * that one run of the two has the table at a time, or is recorded as skipped while another
 * holds it. It announces its epoch before it asks the table anything, and its commits are held
 * to that epoch by the LogStore (ADR-0019): a `VACUUM` says in the log what it is about to
 * delete before it deletes it, so a vacuum that lost its lease has that refused, and deletes
 * nothing (`PostgresLogStoreVacuumSpec`). Its jobs are the run's, and are stopped the moment
 * the run loses its lease.
 *
 * '''By the time that the table keeps its files for, and by no other'''
 * (`delta.deletedFileRetentionDuration`; a week, where the table says nothing): the `VACUUM` is
 * given no time, and Delta's check of it is on. It is whole, and not one that reads what to
 * delete from the log alone, which would leave the files that no commit names.
 *
 * '''It deletes nothing while a run that writes the table may have a file older than that'''
 * (`VacuumGuard`): a run in flight of a source that writes the table, in its layer, that
 * started before the horizon and the margin of the profile (`vacuum.guard_margin`). A source
 * writes the table if the configuration gives it to it, or if it has a batch planned for it,
 * whatever the configuration says now. The vacuum then ends as one that failed for a reason
 * that passes, and says the run, and how that run is ended if it has died. Two things hold
 * the margin to what it is for:
 *
 *  - ''A table that keeps its files for less than the margin is vacuumed by no run.'' A run
 *    that starts after the vacuum looked is safe from it only by the time that the table keeps
 *    a file for, which is then within what the clocks may differ by.
 *  - ''A `VACUUM` that does not start within half the margin of that look is not started'', and
 *    the vacuum looks again: its `VACUUM` reads its clock when it starts, and a process that
 *    was stopped between the two would go by a later horizon than the one that it asked the
 *    control plane with.
 *
 * '''What it did is what its two commits say''' (`DeltaTableTransactions.vacuumBy`): the
 * versions that they made, the files and the bytes that it was to delete, and the files that it
 * deleted. Each says its run and that it is of a vacuum (`CommitMetadata.vacuum`), and names no
 * batch and no transaction. A `VACUUM` that is denied the delete of a file completes all the
 * same, and says it only in a count of the deleted that is below what it was to delete
 * (`DeltaVacuumContractSpec`): the run then ends as failed, for a reason that may pass, with
 * both its commits said, and a vacuum that is asked for again deletes what is left.
 *
 * '''A vacuum that ended with no end said is said by the next''' (`VacuumsFound`). A run that
 * dies after the commit of its start says nothing of it, and is marked `ABANDONED` by whoever
 * takes the lease of its table over; and one that fails after it says that it failed, and no
 * commit. So a run writes down the version that its table has when it looks at it to vacuum it,
 * once nothing keeps it from deleting; and, before that, with its epoch announced, after which
 * no commit of a vacuum before it can come, it looks in the log of the table for the commits
 * of each vacuum of the table that was abandoned, or failed, having looked at it, and writes
 * what it finds. What such a run deleted was to be deleted; what it left, this one deletes.
 *
 * '''It saves the state of the sequences that write its table before it does anything else
 * to it''' (ADR-0037 §2): the state of a sequence is in the commit of its last batch, which
 * the checkpoint that the vacuum writes may have Delta clean out of the log. Each sequence
 * that has a transaction in the table, and whose state the table has not saved under it, has
 * it saved there, all in one commit of the run, under its lease (`StateSaver`). At each
 * attempt, and whether or not its guard then lets it delete: a table whose vacuum is kept back
 * for long has its states saved all the same. A vacuum that cannot save, for a commit that
 * fails, ends there as any failure of it does, and writes no checkpoint. One that finds a
 * state that it cannot save, with the commit of its last batch out of the log, goes on, and
 * says so with its end (`Outcome.Done.saved`): what is saved is what a commit of the table
 * said, and never what the control plane has. The quarantine of a source has no sequence whose
 * state is its own, and nothing is saved there.
 *
 * '''Asked to stop, it goes on''': a vacuum waits for nothing, and one that has started has
 * said in the log what it deletes. Whoever starts it sees to that.
 *
 * '''What a vacuum would delete is asked with no run''' (`wouldVacuum`): it reads the table
 * and the control plane, and writes to neither.
 *
 * The staging of a sequence of Silver is no table of this: its batch empties it (ADR-0029).
 *
 * @param lake the root of the lake of the profile, where the configuration of a source names
 *   its table
 * @param retries for how long a vacuum tries again after a failure that may pass, and how far
 *   apart (ADR-0022 §5): those of the profile
 * @param settings the margin of its guard
 * @param hooks what a vacuum does at its fault points (`VacuumPoint`): nothing, but in tests
 * @param statesOf what reads and says the state that a table has saved of a sequence: that of
 *   the engine, but in tests
 */
final class Vacuums(
    database: ControlDatabase,
    spark: SparkSession,
    lake: RootUri,
    timing: LeaseTiming,
    retries: Profile.Retries,
    settings: Profile.Vacuum,
    hooks: FaultHooks = FaultHooks.Off,
    statesOf: (SparkSession, DeltaTableTransactions) => SequenceStates =
      new KernelSequenceStates(_, _)
) {
  import Vacuums._

  private val locator = new PathTableLocator(lake)
  // The configuration that Delta hands the LogStore: where its coordination store is.
  private val hadoop = spark.sessionState.newHadoopConf()
  private val tables = new DeltaTableTransactions(spark)
  // What saves the state of the sequences of a table before the vacuum does anything to it.
  private val saver = new StateSaver(database, tables, statesOf(spark, tables))
  private val confinement = new Lake(lake, hadoop)

  /**
   * Vacuums the table of `source` in `layer`, or its quarantine there.
   *
   * @param config the configuration that the run is recorded with
   * @param quarantine whether what is vacuumed is the quarantine of the source in the layer,
   *   and not its table
   * @param others the other sources that the configuration gives the table of the source in
   *   the layer to: with it, those whose runs in flight keep a vacuum of that table from
   *   deleting. The quarantine of a source is written by its runs alone
   * @throws IllegalArgumentException for the table of Silver of a source that has none: whoever
   *   asks has seen to it
   */
  def vacuum(
      source: Source,
      config: ConfigVersion,
      layer: Layer,
      quarantine: Boolean = false,
      others: Seq[SourceId] = Nil
  ): Outcome = {
    val id = RunId.generate()
    val name = named(source, layer, quarantine)
    val table = locator.locate(name)
    val writers = writersOf(source, quarantine, others)
    val batchesFor = plannedFor(table, quarantine)
    leaseOf(table) match {
      // Before anything is opened: there is no lease to ask for, and no run to record.
      case Left(refused) =>
        log.error(s"the table $name of ${source.id} was not vacuumed: ${refused.getMessage}")
        Outcome.Failed(id, refused.failure, refused.getMessage)
      case Right(lease) =>
        val start = RunStart(
          id,
          source.id,
          layer,
          RunKind.Vacuum,
          Application.instance,
          Application.version,
          config.hash,
          vacuums = Some(VacuumedTable(name, lease))
        )
        LogContext.ofRun(start, spark.sparkContext)(
          held(start, config, table, writers, batchesFor, saves = !quarantine)
        )
    }
  }

  /**
   * What a vacuum of the table of `source` in `layer`, or of its quarantine there, would delete
   * now, and what would keep it from deleting: Delta's `VACUUM` of the table as a dry run, and
   * the look of the guard.
   *
   * It is no run. It takes no lease, records nothing in the control plane, and its `VACUUM`
   * makes no commit and writes no file (`DeltaVacuumContractSpec`): nothing says afterwards
   * that it was asked, but the log of its process, which has how many files it found and no
   * path. So it may be asked beside a compaction of the table, or a vacuum of it, and it says
   * what one that started at that moment would find: a vacuum that runs later goes by a later
   * moment, and finds those files and any that have grown old since.
   *
   * A path of a table that is partitioned says the values of its partition columns, which are
   * of its source: the paths are given to `each`, and to nothing else.
   *
   * @param each what is done with each path that a `VACUUM` would delete, a file or a
   *   directory left empty, as Delta gives it: the whole of its location
   * @param others as for `vacuum`
   * @throws RunFailedException for a table that is outside the lake
   * @throws IllegalArgumentException for the table of Silver of a source that has none
   */
  def wouldVacuum(
      source: Source,
      layer: Layer,
      quarantine: Boolean = false,
      others: Seq[SourceId] = Nil
  )(each: String => Unit): DryRun = {
    val name = named(source, layer, quarantine)
    val table = locator.locate(name)
    confinement.confine(table)
    tables.keptFor(table) match {
      case None =>
        log.info(s"there is no table at ${table.uri}: a vacuum of $name would find nothing")
        DryRun(name, table, None)
      case Some(kept) =>
        // The store before the control plane, as a vacuum asks them.
        val inTurn = EpochAnnouncement.inTurn(hadoop)
        val looked = database.run(
          VacuumGuard.look(
            _,
            writersOf(source, quarantine, others),
            layer,
            plannedFor(table, quarantine),
            kept.retention,
            settings.guardMargin,
            inTurn
          )
        )
        val paths = wouldDeleteNow(table)
        paths.foreach(each)
        log.info(
          s"a vacuum of $name, at ${table.uri}, would delete ${files(paths.length.toLong)} " +
            s"now, which the table has not had for ${Durations.render(kept.retention)}" +
            looked.inFlight.fold("")(writer =>
              s"; it would delete none while the run ${writer.run} of ${writer.source} " +
                writer.state
            ) + ". Nothing was deleted, and nothing is recorded"
        )
        DryRun(
          name,
          table,
          Some(
            DryRun.Found(
              paths.length.toLong,
              kept.retention,
              looked.horizon,
              looked.inFlight,
              Option.when(kept.retention < settings.guardMargin)(settings.guardMargin)
            )
          )
        )
    }
  }

  /**
   * Each path that a `VACUUM` of the table would delete now, as Delta says it with one that
   * deletes nothing and commits nothing: every one, however many (`DeltaVacuumContractSpec`).
   */
  private def wouldDeleteNow(table: TableLocation): Seq[String] = {
    val own = spark.newSession()
    own.conf.set(ListedIn, spark.sparkContext.defaultParallelism.toString)
    own.conf.set(Profile.EngineSpark.VacuumLite, "false")
    own.conf.set(Profile.EngineSpark.RetentionCheck, "true")
    // A dry run is of SQL alone. The location is the engine's own, of the profile and of a
    // name that the configuration validated; a backtick in it is written twice.
    val told = Console.withOut(NotPrinted) {
      own.sql(s"VACUUM delta.`${table.uri.replace("`", "``")}` DRY RUN").collect()
    }
    told.toSeq.map(_.getString(0))
  }

  /** The table that is vacuumed, by the name that the configuration of its source gives it. */
  private def named(source: Source, layer: Layer, quarantine: Boolean): RelativePath =
    if (quarantine) Quarantine.table(source.id, layer)
    else
      SourceLayer.table(source, layer).getOrElse {
        throw new IllegalArgumentException(s"${source.id} has no table of $layer")
      }

  /** The sources whose runs write the table: the quarantine of a source, its runs alone. */
  private def writersOf(source: Source, quarantine: Boolean, others: Seq[SourceId]) =
    if (quarantine) Seq(source.id) else (source.id +: others).distinct

  /**
   * The table as the plan of a batch that writes it says it: a run with such a batch writes
   * it, whatever the configuration says of its source now. None, for a quarantine, which no
   * batch is planned for.
   */
  private def plannedFor(table: TableLocation, quarantine: Boolean): Option[String] =
    Option.unless(quarantine)(table.uri)

  /**
   * The lease that a vacuum of a table runs under, which is that of its compaction: by the key
   * that the commits of the table are coordinated under, which is one however its path is
   * spelled (ADR-0011).
   */
  private def leaseOf(table: TableLocation): Either[RunFailedException, LeaseKey] =
    try
      LeaseKey.compaction(confinement.keyOf(table)).left.map { reason =>
        RunFailedException.permanent(
          s"the table at ${table.uri} $reason, and it is vacuumed under the lease of its " +
            "compaction, by that name. Nothing was deleted"
        )
      }
    catch { case refused: RunFailedException => Left(refused) }

  /**
   * Takes the lease of the run, announces its epoch, and vacuums. A failure that may pass has it
   * all done again, after a wait, within the budget of the profile, until the run starts the
   * transaction that ends it (ADR-0022 §4, §5); that transaction is settled when it gives no
   * answer (§6). A failure that nothing knows the class of ends the run as `internal`, with its
   * lease given up (ADR-0022 §3); a fatal error of the JVM is let through, with the lease left
   * to run out.
   */
  private def held(
      start: RunStart,
      config: ConfigVersion,
      table: TableLocation,
      writers: Seq[SourceId],
      batchesFor: Option[String],
      saves: Boolean
  ): Outcome = {
    val retried = new RunRetries(retries, s"the run ${start.id} of ${start.source}")
    opened(start, config, retried) match {
      case Left(notOpened) => told(None)(notOpened)
      case Right(leased) =>
        told(Some(leased)) {
          val jobs = new RunJobs(spark, start.id)
          // From the thread that finds the lease lost: the thread of the run is in a job.
          leased.onLost { loss =>
            jobs.stop(s"the run ${start.id} lost the lease of ${start.leaseKey}: ${loss.reason}")
          }
          val attempt = new Attempt(leased, retried, table, writers, batchesFor, saves)
          try
            jobs.during(retried(leased.lost.isEmpty && !leased.ending) {
              val turn = WriterEpoch(start.leaseKey.value, leased.epoch.value)
              EpochAnnouncement.announce(hadoop, start, turn) match {
                case Left(refused) => fail(leased, FailureClass.Permanent, refused, attempt.ending)
                case Right(()) =>
                  hooks.vacuuming(VacuumPoint.WithItsLease, start)
                  attempt.run(turn)
              }
            })
          catch {
            // Before anything else: whatever it is wrapped in, it says that the lease is lost.
            case refused: Throwable if Failures.outOfTurn(refused).nonEmpty =>
              fenced(leased, Failures.outOfTurn(refused).get)
            case gone: LeaseLostException => stopped(leased, gone.loss, attempt, None)
            // Whatever it is, it is of a run that is over: a job that was stopped, most often.
            case NonFatal(failure) if leased.lost.nonEmpty =>
              stopped(leased, leased.lost.get, attempt, Some(failure))
            // The transaction that ends the run gave no answer, and it could not learn within its
            // budget whether it was committed (ADR-0022 §6).
            case failure @ Failures.Known(classed)
                if leased.ending && RunRetries.mayPass(classed.failure) =>
              unsettled(leased, classed, failure)
            // One that says its class, or one that the classifier knows.
            case Failures.Known(classed) =>
              fail(leased, classed.failure, classed.getMessage, attempt.ending)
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
                attempt.ending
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
      // It deleted nothing for a run in flight: it failed, as one that may pass.
      case _: Outcome.KeptBack => RunEnded.of(Some(FailureClass.Transient), learned)
      case _: Outcome.Done => RunEnded.of(None, learned)
    }
    RunEnded.say(outcome.run, said)
    outcome
  }

  /**
   * The lease for `start`, or how the vacuum ended without it: skipped, for a lease that a
   * compaction of the table holds, or another vacuum of it; failed with its class, for a
   * control plane that could not be asked. A failure that may pass is tried again, within the
   * budget of the run.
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
            nameOf(start),
            skipped.holder,
            skipped.until,
            holderIs = skipped.holderOfTheTable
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
   * The attempts of one vacuum that holds the lease of its table.
   *
   * @param writers the sources that write the table
   * @param batchesFor the table as the plan of a batch that writes it says it; none, for a
   *   quarantine
   * @param saves whether the table is one whose sequences have their state saved in it: that
   *   of the rows of a source, and not its quarantine
   */
  final private class Attempt(
      leased: LeasedRun,
      retried: RunRetries,
      table: TableLocation,
      writers: Seq[SourceId],
      batchesFor: Option[String],
      saves: Boolean
  ) {
    private val start = leased.start
    private val name = nameOf(start)

    // The version that the table had when the run first looked at it to vacuum it, as the
    // control plane has it: every commit of the run is after it, whichever attempt made it.
    private var before = Option.empty[Long]
    // Whether the run has looked for the commits of the vacuums before it that said no end.
    private var saidOfTheOthers = false
    // By what the last attempt went: none, until one looked for the runs in flight.
    private var went = Option.empty[Vacuum]
    // The versions of the table that the commits of its attempts found another writer had
    // taken: none, until an attempt asked for its `VACUUM`.
    private var contention = Option.empty[Long]
    // What the attempts found saved of the sequences of the table, and saved.
    private var saved = Vector.empty[SavedStates.Found]

    /**
     * What the run counted, as its end says it: what its retries count, and the versions that
     * its commits found taken, once an attempt asked for its `VACUUM`.
     */
    def counts: RunCounts =
      retried.into(RunCounts(commitContention = contention.map(Math.toIntExact)))

    /**
     * How a run that failed ends: with by what it went, where it looked, and no commit. Those
     * that its `VACUUM` may have made are in the log of its table, for the next vacuum of it.
     */
    def ending(failure: FailureClass, message: String): RunEnd =
      RunEnd.Failed(failure, message, counts, vacuum = went)

    def run(turn: WriterEpoch): Outcome = {
      leased.verify()
      tables.keptFor(table) match {
        case None =>
          def end = RunEnd.Succeeded(counts)
          ended(end, None) {
            s"the run ${start.id} found no table at ${table.uri}: $name has had no batch " +
              "written to it, and there is nothing to vacuum"
          }
        case Some(kept) =>
          // Before anything else is done to the table, at every attempt, and whatever keeps
          // the run from deleting after it (ADR-0037 §2): its checkpoint comes after this,
          // and a commit that fails here ends the attempt before it.
          if (saves) {
            val found =
              saver.save(start.id, name, table, CommitContext.forRun(start.id.uuid, turn))
            // What an attempt before this one saved is told as saved by this run: this
            // attempt found it there.
            saved = found.map { now =>
              saved
                .find(was =>
                  was.saidAt.nonEmpty && was.sequence == now.sequence && was.batch == now.batch
                )
                .getOrElse(now)
            }
            hooks.vacuuming(VacuumPoint.AfterItsStates, start)
          }
          // Before it deletes anything: what the log says of them now is all that it will say.
          if (!saidOfTheOthers) {
            sayOfTheOthers()
            saidOfTheOthers = true
          }
          // What an attempt of this run did whole before the run failed is not done again.
          // It is held to the time that the attempt looked for the runs in flight with, and
          // not to what the table keeps its files for by now, which may be longer.
          before.flatMap(tables.vacuumBy(table, start.id, _)) match {
            case Some(did) if did.end.exists(_.completed) =>
              settled(
                did.copy(horizon = went.flatMap(_.horizon)),
                went.fold(kept.retention)(_.retentionMillis.millis)
              )
            case _ if kept.retention < settings.guardMargin =>
              fail(leased, FailureClass.Permanent, keptForTooLittle(kept.retention), ending)
            case _ => guarded(turn, kept)
          }
      }
    }

    /**
     * Looks for the runs in flight that write the table, and vacuums it if none keeps it from
     * deleting.
     */
    private def guarded(turn: WriterEpoch, kept: DeltaTableTransactions.Kept): Outcome = {
      // Before the control plane is asked: its clock reads after this.
      val askedAt = System.nanoTime()
      // The store before the control plane: a run that announces after this wrote no file
      // before it, and one that is in turn now and is ended by the time that the control
      // plane is asked counts, as one that it has in flight does.
      val inTurn = EpochAnnouncement.inTurn(hadoop)
      val looked =
        leased.guarded(writers, batchesFor, kept.retention, settings.guardMargin, inTurn)
      went = Some(Vacuum(kept.retention.toMillis, Some(looked.horizon), start = None, end = None))
      looked.inFlight match {
        case Some(writer) => keptBack(writer, looked.horizon, kept.retention)
        case None =>
          val from = before.getOrElse {
            val first = leased.vacuumingFrom(kept.version)
            before = Some(first)
            first
          }
          hooks.vacuuming(VacuumPoint.BeforeItsVacuum, start)
          vacuumed(turn, askedAt)
          hooks.vacuuming(VacuumPoint.AfterItsVacuum, start)
          tables.vacuumBy(table, start.id, from) match {
            case Some(did) => settled(did.copy(horizon = Some(looked.horizon)), kept.retention)
            case None =>
              throw new IllegalStateException(
                s"the VACUUM of the run ${start.id} ended, and the log of $name, at " +
                  s"${table.uri}, has no commit of it after version $from"
              )
          }
      }
    }

    /**
     * Ends the run by what its two commits say: well, where it deleted all that it was to
     * delete, and as failed where it did not.
     *
     * @param retention for how long the table kept its files when the run looked for the runs
     *   in flight
     */
    private def settled(did: Vacuum, retention: FiniteDuration): Outcome = {
      def failed(failure: FailureClass, why: String): Outcome =
        fail(leased, failure, why, RunEnd.Failed(_, _, counts, vacuum = Some(did)))
      val said = did.start.fold("")(started =>
        s"at version ${started.version} it was to delete ${files(started.filesToDelete)} " +
          s"(${started.bytesToDelete} bytes)"
      )
      did.end match {
        // The table was changed between the look of the run and its `VACUUM`, by a writer from
        // outside the engine: the files that it deleted are deleted.
        case Some(_) if did.retentionMillis < retention.toMillis =>
          failed(
            FailureClass.Permanent,
            s"the run ${start.id} vacuumed $name, at ${table.uri}, by another time than the one " +
              s"that it looked for the runs in flight with: the table kept its files for " +
              s"${Durations.render(retention)} then, and its VACUUM went by " +
              s"${Durations.render(did.retentionMillis.millis)}, which the table said by the " +
              s"time it started. What it deleted is deleted: $said. A run that wrote the " +
              "table meanwhile is to be looked at: a file of its write may be among them"
          )
        case Some(end) if end.completed =>
          def notAll =
            s"the run ${start.id} did not delete all that it was to delete in $name, at " +
              s"${table.uri}: $said, and at version ${end.version} it says " +
              s"${files(end.filesDeleted)} deleted. "
          // By how many, and by no path: one under a table has in it the values that the
          // table is partitioned by, which are of the source (D-118). A dry run gives them.
          def toLookAt =
            s"A dry run gives the path of each, on its output alone (vacuum --source " +
              s"${start.source} --layer ${start.layer.name}" +
              s"${if (batchesFor.isEmpty) " --quarantine" else ""} --dry-run). Whether the " +
              "process that vacuums may delete in every directory of the table is to be " +
              "looked at. A vacuum that is asked for again deletes what is left"
          did.filesLeft.map(stillThere) match {
            case Some(there) if there.files.nonEmpty =>
              val left = there.files.size.toLong
              failed(
                FailureClass.Transient,
                notAll + s"${files(left)} that the storage did not let it delete " +
                  (if (left == 1) "is" else "are") + " still there. " + toLookAt
              )
            case Some(there) if there.unexplained > 0 =>
              val empty = there.empty.size.toLong
              failed(
                FailureClass.Transient,
                notAll + "No file that it was to delete is still there, and what Delta " +
                  s"counted is ${there.unexplained} more than the directories that hold a " +
                  "file which the table keeps still" +
                  (if (empty == 0) ""
                   else
                     s": ${directories(empty)} with nothing in " +
                       (if (empty == 1) "it is" else "them are") + " still there") +
                  s". $toLookAt"
              )
            case there => done(did, end, there.fold(0)(_.kept.size))
          }
        case _ =>
          failed(
            FailureClass.Transient,
            s"the VACUUM of the run ${start.id} in $name, at ${table.uri}, ended, and its " +
              s"commits do not say that it completed: $said. A vacuum that is asked for again " +
              "deletes what is left"
          )
      }
    }

    /**
     * Looks at what is under the table of what its `VACUUM` was to delete and says that it did
     * not, which Delta says by two counts and nothing else. The counts are of directories too,
     * and Delta counts one that it cannot delete (`DeltaVacuumContractSpec`): a directory that
     * no file of the table is in, and that holds files which are not old enough to delete. The
     * directory of the change data of a `DELETE` or a `MERGE` is one, for as long as the table
     * keeps a file, and so is that of a partition which a write that has not committed, or
     * that died, wrote the first file of. That is no file left behind.
     *
     * So the table is asked what a `VACUUM` would delete now, which deletes nothing:
     *
     *  - '''a file''' is one that the storage did not let the `VACUUM` delete: it is old
     *    enough, and no version that the table keeps has it;
     *  - '''a directory that holds something''' is one of those that Delta counts and cannot
     *    delete;
     *  - '''a directory that holds nothing''' is one that this `VACUUM` emptied, which the next
     *    deletes, or one that the storage did not let it delete. They are told apart by the
     *    count alone: what the `VACUUM` did not delete, less the directories that hold
     *    something, is what nothing accounts for.
     *
     * It is asked a moment after the `VACUUM`, and so by a later time. A file that became old
     * enough between the two is taken for one left behind, and the run fails for a reason that
     * passes, which is so: it is there, and a vacuum deletes it. A directory that came to hold
     * young files alone between the two accounts for one that it should not; a directory with
     * nothing in it that the storage keeps is then found by the vacuum after this one.
     *
     * @param counted how many fewer the `VACUUM` says that it deleted than it was to delete
     * @throws RunFailedException a failure that may pass, where the storage cannot be looked at
     */
    private def stillThere(counted: Long): StillThere = {
      val root = new HadoopPath(table.uri)
      def under(path: HadoopPath): String = {
        val (whole, base) = (path.toUri.getPath, root.toUri.getPath.stripSuffix("/") + "/")
        if (whole.startsWith(base)) whole.stripPrefix(base) else path.toString
      }
      val found =
        try {
          val fs = root.getFileSystem(hadoop)
          wouldDeleteNow(table).map(new HadoopPath(_)).flatMap { path =>
            // What is there no longer was deleted since: by nobody but a vacuum, which this
            // run holds the lease of.
            try {
              val isDirectory = fs.getFileStatus(path).isDirectory
              Some((under(path), isDirectory, isDirectory && fs.listStatus(path).nonEmpty))
            } catch { case _: FileNotFoundException => None }
          }
        } catch {
          case e: IOException =>
            throw RunFailedException.transient(
              s"what the VACUUM of the run ${start.id} left in $name, at ${table.uri}, could " +
                s"not be looked at: ${e.getMessage}. What it deleted is deleted, and a vacuum " +
                "that is asked for again looks again",
              e
            )
        }
      val there = StillThere(
        counted,
        files = found.collect { case (file, false, _) => file }.sorted,
        kept = found.collect { case (directory, true, true) => directory }.sorted,
        empty = found.collect { case (directory, true, false) => directory }.sorted
      )
      // The paths at DEBUG alone, each of them: the name of a directory of a table says the
      // values that the table is partitioned by, and no log from INFO up has a value of the
      // source (D-118).
      if (log.isDebugEnabled)
        Seq(
          "files that it did not delete" -> there.files,
          "directories that hold files which the table keeps still" -> there.kept,
          "directories with nothing in them" -> there.empty
        ).foreach { case (what, paths) =>
          if (paths.nonEmpty)
            log.debug(
              s"the VACUUM of the run ${start.id} in $name left ${paths.size} $what, under " +
                s"${table.uri}: ${paths.mkString(", ")}"
            )
        }
      if (there.kept.nonEmpty)
        log.info(
          s"the VACUUM of the run ${start.id} in $name counted " +
            s"${directories(there.kept.size.toLong)} that it could not delete, for the files " +
            s"in ${if (there.kept.size == 1) "it" else "them"} that the table keeps still"
        )
      there
    }

    /**
     * Ends the run well, with what it did: as its two commits say it, and what it left of the
     * log of the table after them.
     *
     * @param stayed how many directories its `VACUUM` counted and could not delete, for the
     *   files in them that are not old enough (`stillThere`)
     */
    private def done(did: Vacuum, end: Vacuum.End, stayed: Int): Outcome = {
      val left = logLeft(did)
      hooks.vacuuming(VacuumPoint.AfterItsLog, start)
      val whole = did.copy(log = Some(left))
      def ending = RunEnd.Succeeded(counts, vacuum = Some(whole))
      ended(ending, Some(whole)) {
        val kept = Durations.render(did.retentionMillis.millis)
        val commits = did.start.fold("")(started =>
          s"; its commits are the versions ${started.version} and ${end.version}"
        )
        val deleted = did.start.fold(0L)(_.bytesToDelete)
        val ofTheLog =
          s". Its log has a checkpoint of version ${left.checkpoint} and the commits from " +
            s"version ${left.firstCommit} on, and ${temps(left.tempsRemoved)} of its commits " +
            (if (left.tempsRemoved == 1) "was" else "were") + " collected" +
            (if (left.tempsKept == 0) "" else s" (${left.tempsKept} left)") +
            (if (stayed == 0) ""
             else
               s". ${directories(stayed.toLong)} that Delta counted among what it was to " +
                 s"delete ${if (stayed == 1) "is" else "are"} still there: " +
                 s"${if (stayed == 1) "it holds" else "they hold"} files that the table " +
                 "has had for less than that, and a vacuum deletes a directory once it finds " +
                 "nothing in it")
        (if (end.filesDeleted == 0)
           s"the run ${start.id} found nothing to delete in $name, at ${table.uri}: it has no " +
             s"file that it has not had for $kept, which is what it keeps one for$commits"
         else
           s"the run ${start.id} vacuumed $name, at ${table.uri}: ${files(end.filesDeleted)} " +
             s"($deleted bytes) deleted, which the table had not had for $kept, which is " +
             s"what it keeps one for$commits") + ofTheLog
      }
    }

    /**
     * Looks at the log of the table once its `VACUUM` has ended, under the lease of the run
     * (ADR-0035). A commit says the least and greatest value of the columns of each file that
     * it adds, and stays in the log when the file is deleted; and the LogStore keeps a copy of
     * each commit in a temporary file. A `VACUUM` touches neither. So:
     *
     *  - '''a checkpoint of the table is written''', at which Delta takes out of the log the
     *    commits that the table keeps no longer: by what the table says
     *    (`delta.logRetentionDuration`), which the engine does not set;
     *  - '''the temporary files that nothing needs are collected''': that of a commit that is
     *    published, or that Delta took out of the log; and one that no entry of the registry
     *    points at, where it is older than the moment from which the table keeps its files.
     *    The guard of the run looked for the runs that started before that moment, and found
     *    none: no writer is left that could take a version for such a file. The file of a
     *    commit that is taken and not finished stays, however old (`TableMaintenance`).
     *
     * No commit says any of it. A run that dies here leaves the log as far as it got, which is
     * what nobody needed, and the next vacuum of the table looks at it again; one that fails
     * here is tried again, and does it again, as its `VACUUM` is not.
     *
     * @param did what the `VACUUM` did, with the horizon of the run where it looked for the
     *   runs in flight: with none, no file of no commit is taken for old
     */
    private def logLeft(did: Vacuum): Vacuum.Log = {
      leased.verify()
      val (checkpoint, first) = tables.checkpointed(table).getOrElse {
        throw new IllegalStateException(
          s"the run ${start.id} vacuumed $name, at ${table.uri}, and there is no table there"
        )
      }
      val oldBefore = did.horizon.fold(Long.MinValue)(_.toEpochMilli)
      val fates =
        try TableMaintenance.collectTempsOfARun(hadoop, new HadoopPath(table.uri), oldBefore)
        catch {
          case e: IOException =>
            throw RunFailedException.transient(
              s"the temporary files of the commits of $name, at ${table.uri}, could not be " +
                s"collected after its VACUUM: ${e.getMessage}. What the VACUUM deleted is " +
                "deleted, and a vacuum that is asked for again collects them",
              e
            )
        }
      val (removed, kept) = fates.values.toSeq.partition(_.removed)
      if (kept.nonEmpty)
        log.info(
          s"the run ${start.id} left ${temps(kept.size.toLong)} of the commits of $name: " +
            kept
              .groupBy(_.name)
              .toSeq
              .sortBy(_._1)
              .map { case (fate, of) =>
                s"${of.size} $fate"
              }
              .mkString(", ")
        )
      Vacuum.Log(checkpoint, first, removed.size.toLong, kept.size.toLong)
    }

    /**
     * Ends the run with nothing deleted, for a run in flight that writes the table since before
     * the table keeps its files from. The first time that the run looks, it has not looked at
     * its table to vacuum it, and says the run that it deleted nothing for; one that had, at an
     * attempt before, may have deleted then, and says by what it went and no more, as any that
     * fails having looked. Either says how the run in flight is ended, if it has died: a
     * vacuum is kept back by it for as long as it is running, whether its lease ran out or not.
     */
    private def keptBack(
        writer: VacuumGuard.InFlight,
        horizon: Instant,
        retention: FiniteDuration
    ): Outcome = {
      val message =
        s"the run ${start.id} deleted nothing in $name, at ${table.uri}: the run ${writer.run} " +
          s"of ${writer.source} (${writer.kind}) ${writer.writes}, and started at " +
          s"${writer.startedAt}, which is not after the moment from which the table keeps " +
          s"its files, $horizon (it keeps them for ${Durations.render(retention)}), by more " +
          s"than vacuum.guard_margin, ${Durations.render(settings.guardMargin)}. A file of " +
          "its write that no commit names yet may be older than the table keeps one for, " +
          s"and a VACUUM would delete it. ${writer.wayOn}. A vacuum that is asked for once " +
          s"${writer.gone} deletes what there is to delete" + StateSaver.told(saved)
      def end = RunEnd.Failed(
        FailureClass.Transient,
        message,
        counts,
        vacuum = went,
        keptFor = Option.when(before.isEmpty)(writer.run)
      )
      val told =
        try Right(leased.finish(end))
        catch { case NonFatal(untold) => Left(untold) }
      told match {
        case Right(false) => lostTo(start, LeaseLoss.TakenOver.reason)
        case Right(true) =>
          log.warn(message)
          Outcome.KeptBack(start.id, writer, message, saved)
        case Left(untold) =>
          log.warn(
            s"the control plane gave no answer, and may not have been told that the run " +
              s"${start.id} deleted nothing. If it was not told, the lease of the run " +
              "expires, and the run that takes it over ends this one",
            untold
          )
          Outcome.KeptBack(start.id, writer, message, saved)
      }
    }

    private def keptForTooLittle(retention: FiniteDuration): String =
      s"the run ${start.id} deleted nothing in $name, at ${table.uri}: the table keeps a file " +
        s"that it has no longer for ${Durations.render(retention)} " +
        "(delta.deletedFileRetentionDuration), which is less than vacuum.guard_margin, " +
        s"${Durations.render(settings.guardMargin)}: what a vacuum takes the clocks of the " +
        "control plane, of its process and of the storage to differ by. A run that started " +
        "to write the table after the vacuum looked for the runs in flight would have " +
        "nothing but that time to keep the file of its write from the VACUUM. A table is " +
        "vacuumed once it keeps its files for the margin at the least"

    /**
     * Looks in the log of the table for the commits of each vacuum of it that ended with no end
     * said, abandoned or failed, having looked at it, and writes what it finds: what its
     * commits say, or that there is none (`VacuumsFound`). The epoch of this run is announced:
     * no commit of any of them comes after.
     */
    private def sayOfTheOthers(): Unit =
      leased.unsaidVacuums().foreach { other =>
        val looked = tables.lookedForAVacuum(table, other.run, other.from)
        if (leased.foundOfAVacuum(other.run, looked.found, looked.from)) {
          val did = looked.found.flatMap(found => found.start.map(_ -> found.end)) match {
            case Some((started, Some(end))) =>
              s"had vacuumed it: at version ${started.version} it was to delete " +
                s"${files(started.filesToDelete)} (${started.bytesToDelete} bytes), and at " +
                s"version ${end.version} it says ${files(end.filesDeleted)} deleted" +
                (if (end.completed) "" else ", and that it failed")
            case Some((started, None)) =>
              s"had started to vacuum it: at version ${started.version} it was to delete " +
                s"${files(started.filesToDelete)} (${started.bytesToDelete} bytes), and it " +
                "made no commit of its end. How many of them it deleted is not known: they " +
                "were to be deleted, and what is left of them this vacuum deletes"
            case None if looked.whole =>
              "had committed nothing: the log of the table has no commit of it after version " +
                s"${other.from}, where it looked at the table from. It deleted nothing"
            // The log lets its commits go after a time, at a checkpoint.
            case None =>
              "may have vacuumed it, and that is not known: the log of the table no longer " +
                s"keeps its commits before version ${looked.from}, and it looked at the table " +
                s"from version ${other.from}. No commit of it is among those that the log keeps"
          }
          val ended =
            if (other.ended == RunStatus.Failed) "failed, and said no end"
            else "ended halfway and is marked ABANDONED"
          log.info(
            s"the run ${other.run}, a vacuum of $name that $ended, $did. The run ${start.id} " +
              s"looked for it in the log of the table, at ${table.uri}, and it is recorded"
          )
        }
      }

    /**
     * One `VACUUM` of the table, by the time that the table keeps its files for, in the context
     * of the run.
     *
     * It is run in a session of its own, made of that of the run, with its LogStore and what
     * Delta knows of each table (`DeltaStagingContractSpec`), in which its two commits say what
     * they are, as a `VACUUM` has no option for it; in which the files of the table are listed
     * in as many tasks as the context runs at a time, and not in the ten thousand that a session
     * lists a source in at the most; and in which what makes a `VACUUM` one of the engine is
     * said again, whatever the session of the run was built with: whole, with what it deletes
     * said in the log first, and with Delta's check of the time that it keeps files for.
     *
     * What Delta prints of a `VACUUM`, on the output of the process, is not printed: the run
     * says what it did, by what its commits count.
     *
     * @param askedAt when the run started to look for the runs in flight, by the clock that a
     *   process measures time with
     * @throws RunFailedException a failure that may pass, for a `VACUUM` that would start more
     *   than half the margin of the guard after that look: nothing is deleted
     */
    private def vacuumed(turn: WriterEpoch, askedAt: Long): Unit = {
      leased.verify()
      confinement.confine(table)
      val own = spark.newSession()
      own.conf.set(ListedIn, spark.sparkContext.defaultParallelism.toString)
      own.conf.set(
        Profile.EngineSpark.CommitUserMetadata,
        CommitMetadata.vacuum(start.id, start.source, start.txnAppId)
      )
      own.conf.set(Profile.EngineSpark.VacuumLite, "false")
      own.conf.set(Profile.EngineSpark.VacuumLogged, "true")
      own.conf.set(Profile.EngineSpark.RetentionCheck, "true")
      val context = CommitContext.forRun(start.id.uuid, turn, Nil)
      val asked = DeltaTable.forPath(own, table.uri)
      // The last thing before the `VACUUM`, which reads its clock as it starts.
      val since = (System.nanoTime() - askedAt).nanos
      if (since > settings.guardMargin / 2)
        throw RunFailedException.transient(
          s"the run ${start.id} deleted nothing in $name, at ${table.uri}: it took " +
            s"${since.toMillis} ms from looking for the runs in flight that write the table " +
            "to its VACUUM, which is more than half of vacuum.guard_margin, " +
            s"${Durations.render(settings.guardMargin)}, and the VACUUM would go by a later " +
            "moment than the one that the run looked with. It looks again"
        )
      try context.attribute(Console.withOut(NotPrinted)(asked.vacuum(): Unit))
      finally contention = Some(contention.getOrElse(0L) + context.contention)
    }

    /** Ends the run well, and says `done`; or says that its lease was another's by then. */
    private def ended(end: => RunEnd, did: Option[Vacuum])(done: => String): Outcome =
      if (leased.finish(end)) {
        val all = done + StateSaver.told(saved)
        log.info(all)
        Outcome.Done(start.id, did, all, saved)
      } else lostTo(start, LeaseLoss.TakenOver.reason)
  }

  /**
   * An end that the run could not learn of, within its budget (ADR-0022 §6): what it did, or
   * did not, is in the control plane and in the log of its table, and nothing more is told.
   */
  private def unsettled(
      leased: LeasedRun,
      classed: RunFailedException,
      failure: Throwable
  ): Outcome = {
    val start = leased.start
    leased.close()
    val message = s"the run ${start.id} could not learn whether the transaction that ends it " +
      s"was committed: ${classed.getMessage}. What happened is in the control plane: its run " +
      "is either ended, or running with its lease running out. What it deleted, if anything, " +
      "is said by its commits in the log of its table"
    log.error(message, failure)
    Outcome.Failed(start.id, classed.failure, message)
  }

  /**
   * Ends the run as failed, with its lease given up, and says so. A control plane that has the
   * run ended already ended it for a run that took the lease over: the vacuum lost its lease.
   *
   * @param ending how the run ends, of the class and with the message given
   */
  private def fail(
      leased: LeasedRun,
      failure: FailureClass,
      message: String,
      ending: (FailureClass, String) => RunEnd
  ): Outcome = {
    val start = leased.start
    val told =
      try Right(leased.finish(ending(failure, message)))
      catch { case NonFatal(untold) => Left(untold) }
    told match {
      case Right(false) => lostTo(start, LeaseLoss.TakenOver.reason)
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
   * @param failedWith what the run failed with as it lost the lease, if anything: the error of
   *   a job that was stopped, most often, and any other is one to look into
   */
  private def stopped(
      leased: LeasedRun,
      loss: LeaseLoss,
      attempt: Attempt,
      failedWith: Option[Throwable]
  ): Outcome = {
    val start = leased.start
    failedWith.foreach { failure =>
      log.error(
        s"the run ${start.id} failed after it lost its lease (${loss.reason}), and ends as a " +
          "run that lost its lease. What it failed with follows: the error of a job of Spark " +
          "that was stopped is expected, and any other is to be looked into",
        failure
      )
    }
    val message = lost(start, loss.reason)
    loss match {
      case LeaseLoss.TakenOver => leased.close()
      case _: LeaseLoss.NotRenewed =>
        try leased.finish(attempt.ending(FailureClass.Transient, message)): Unit
        catch { case NonFatal(_) => () }
    }
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /**
   * A vacuum whose commit was refused for its epoch: the lease of its table is another's, a
   * compaction's or a vacuum's. Its row says `ABANDONED`, written by the run that took its
   * place. A commit of its start that was refused deleted nothing; one of its end, what it was
   * to delete, which the next vacuum of the table finds in its log.
   */
  private def fenced(leased: LeasedRun, refused: EpochNotInForceException): Outcome = {
    val start = leased.start
    val message = s"the run ${start.id} lost the lease of ${refused.epoch.key}: " +
      s"${refused.getMessage}. The run that holds the lease goes on with the table"
    leased.close()
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /** What is said of a run that lost its lease, by its command and in its row. */
  private def lost(start: RunStart, reason: String): String =
    s"the run ${start.id} lost the lease of ${start.leaseKey}: $reason. What it had not " +
      "deleted by then is not deleted, and a vacuum that is asked for again deletes it"

  private def lostTo(start: RunStart, reason: String): Outcome = {
    val message = lost(start, reason)
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }
}

object Vacuums {

  private val log = LoggerFactory.getLogger(classOf[Vacuums])

  /** The table that a run vacuums, by its name: every run here is a vacuum. */
  private def nameOf(start: RunStart): RelativePath =
    start.vacuums.map(_.name).getOrElse {
      throw new IllegalStateException(s"the run ${start.id} is no vacuum")
    }

  private def files(count: Long): String = if (count == 1) "1 file" else s"$count files"

  private def directories(count: Long): String =
    if (count == 1) "1 directory" else s"$count directories"

  /**
   * What is under a table of what its `VACUUM` was to delete and says that it did not
   * (`Attempt.stillThere`), by their paths under the table.
   *
   * @param counted how many fewer the `VACUUM` says that it deleted than it was to delete
   * @param files the files that a `VACUUM` would delete now
   * @param kept the directories that one would delete now, and that hold something
   * @param empty the directories that one would delete now, with nothing in them
   */
  final private case class StillThere(
      counted: Long,
      files: Seq[String],
      kept: Seq[String],
      empty: Seq[String]
  ) {

    /** How many of those that were not deleted no directory that holds something accounts for. */
    def unexplained: Long = math.max(0L, counted - kept.size)
  }

  private def temps(count: Long): String =
    if (count == 1) "1 temporary file" else s"$count temporary files"

  /**
   * In how many tasks a session lists the files of a source at the most, which is in how many
   * a `VACUUM` lists those of its table, however few (`DeltaStagingContractSpec`).
   */
  private val ListedIn = "spark.sql.sources.parallelPartitionDiscovery.parallelism"

  /** Where what Delta prints of a `VACUUM` goes. */
  private val NotPrinted: OutputStream = OutputStream.nullOutputStream()

  /**
   * What a vacuum of a table would do now (`Vacuums.wouldVacuum`).
   *
   * @param table the table, by its name, and `at` where it is
   * @param found what was found of it: none, where the table is not there yet
   */
  final case class DryRun(table: RelativePath, at: TableLocation, found: Option[DryRun.Found])

  object DryRun {

    /**
     * @param paths how many files and directories a `VACUUM` of the table would delete
     * @param retention for how long the table keeps a file that it has no longer
     * @param horizon the moment from which it keeps them, by the clock of the control plane
     * @param keptFor the run in flight that a vacuum would delete nothing for, if there is one
     * @param belowTheMargin the margin of the guard, where the table keeps its files for less
     *   than it: no vacuum deletes anything in such a table
     */
    final case class Found(
        paths: Long,
        retention: FiniteDuration,
        horizon: Instant,
        keptFor: Option[VacuumGuard.InFlight],
        belowTheMargin: Option[FiniteDuration]
    )
  }

  /** How a vacuum ended. */
  sealed trait Outcome {
    def run: RunId
  }

  object Outcome {

    /**
     * It ended well.
     *
     * @param vacuum what it did: none, where its table is not there yet
     * @param message what it did, for a person
     * @param saved what it found saved of the state of each sequence that writes the table,
     *   and saved (ADR-0037 §2). One whose state it could not save, with the commit of its
     *   last batch out of the log, is among them, and is said: the vacuum did all that it does
     */
    final case class Done(
        run: RunId,
        vacuum: Option[Vacuum],
        message: String,
        saved: Vector[SavedStates.Found] = Vector.empty
    ) extends Outcome

    /**
     * A compaction of the table holds its lease, or another vacuum of it, or, of a
     * quarantine, an expiry of its records (ADR-0035): nothing was done, and the run is
     * recorded.
     *
     * @param holderIs what the run that holds the lease is
     */
    final case class Skipped(
        run: RunId,
        table: RelativePath,
        holder: RunId,
        until: Instant,
        holderIs: LeasedRun.TableHolder
    ) extends Outcome

    /**
     * It deleted nothing, for a run in flight that writes the table since before the table
     * keeps its files from (`VacuumGuard`). Its run is recorded as one that failed for a reason
     * that passes.
     *
     * @param writer the run that it deleted nothing for
     * @param saved as for `Done`: the states are saved whether or not the vacuum then deletes
     */
    final case class KeptBack(
        run: RunId,
        writer: VacuumGuard.InFlight,
        message: String,
        saved: Vector[SavedStates.Found] = Vector.empty
    ) extends Outcome

    /** It failed, for the reason given, of the class that says what running again does. */
    final case class Failed(run: RunId, failure: FailureClass, message: String) extends Outcome
  }
}
