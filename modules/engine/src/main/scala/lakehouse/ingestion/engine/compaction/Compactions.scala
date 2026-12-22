package lakehouse.ingestion.engine.compaction

import java.time.Instant
import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}

import scala.concurrent.duration._
import scala.util.control.NonFatal

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  Durations,
  EngineColumns,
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
  WriterLeases
}
import lakehouse.ingestion.engine.delta.{CommitMetadata, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.{
  CompactionPoint,
  EpochAnnouncement,
  Failures,
  FaultHooks,
  LogContext,
  RunEnded,
  RunJobs,
  RunRetries
}
import lakehouse.ingestion.logstore.{CommitContext, EpochNotInForceException}
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

/**
 * The compaction of a table that a source writes (ADR-0031, ADR-0033): its files, or those of
 * the partition of the source in it, written again as fewer, in a commit of no row.
 *
 * '''A run of its own''', of the kind `compact`, of the source that asked for it and of its
 * layer. It takes the lease of the compaction of its table, by the identity of the table, or is
 * recorded as skipped while another compaction of the table holds it, whichever of the sources
 * of the table asked for that one. It announces its epoch before it asks the table anything, so
 * that a compaction that held the lease before commits nothing after, and its commit is held to
 * that epoch by the LogStore (ADR-0019). Its jobs are the run's, and are stopped the moment the
 * run loses its lease.
 *
 * '''What it compacts is read from the table at each attempt''': the partition of the source,
 * where the table is partitioned by the column that says the source of a row (`_source_id`),
 * and the table whole where it is not. A table of Bronze is not, and neither is a quarantine.
 *
 * '''A commit of what it compacts fails it''', as Delta has it, and the other way round
 * (`DeltaOptimizeContractSpec`): a `MERGE` of a run of the source into Silver, which takes a
 * file away. An append does not, and so no run into Bronze and no write of a quarantine does.
 *
 *  - ''A table of Silver'': the compaction is tried again at once, on the table as it is then,
 *    as many times as the profile says (`compaction.attempts_without_lease`), with no lease of
 *    the sources that write what it compacts. One that loses them all has one attempt more,
 *    under the leases of those sources (below).
 *  - ''A table of Bronze, and a quarantine'': nothing that the engine writes there fails it but
 *    a change of the table itself, and what is left is a writer from outside the engine. A
 *    conflict is tried again as that of any run is, within the budget of the profile
 *    (ADR-0022 §5).
 *
 * '''What it did is what its commit says''': the version that it made, and the files and bytes
 * that it took away and added (`DeltaTableTransactions.compactionBy`). The commit says its run,
 * that it is a compaction, and how it compacted (`CommitMetadata.compaction`), and names no
 * batch and no transaction: nothing that asks a table for a batch takes it for one. An
 * `OPTIMIZE` that finds nothing to put together commits nothing, and the run ends well all the
 * same. A run that compacted and failed before its end finds its commit when it is tried again,
 * and compacts nothing more.
 *
 * '''A compaction that ended with no commit said is said by the next''' (`CompactionsFound`).
 * A run that dies after its commit says nothing of it, and is marked `ABANDONED` by whoever
 * takes a lease of its over, while its table is compacted; and one that fails after its commit,
 * as where it cannot read the log of its table once its `OPTIMIZE` has ended, or loses its
 * lease between its commit and its end, says that it failed, and no commit. So a run writes
 * down the version that its table has when it first looks at it, before it compacts anything;
 * and, before that, with its epoch announced, after which no commit of a compaction before it
 * can come, it looks in the log of the table for the commit of each compaction of the table
 * that was abandoned, or failed, having looked at it, from the version that that one looked
 * from, and writes what it finds: what its commit says, or that it made none.
 *
 * '''The last attempt of a compaction of Silver is under the leases of its writers'''
 * (ADR-0033 §1 to §3): those of the runs into Silver of the sources that write what it compacts,
 * which is its own source, for a partition, and every source that the configuration gives the
 * table to, for a table whole.
 *
 *  - ''It marks them all, and takes each as it comes free'' (`WriterLeases`), within
 *    `compaction.lease_wait` from its first mark. While a lease is marked or held, a run of that
 *    source into Silver is skipped, and so is an action of an operator on that sequence. One
 *    that does not hold them all by then gives up what it has, and ends as a conflict.
 *  - ''It announces the epoch of each'', as the run of the source that takes a lease does, so
 *    that a run that lost its lease to it commits nothing after; and its commit is held to the
 *    epoch of every one, besides its own: a compaction that lost the lease of a source, which a
 *    run of the source took, is refused at its commit.
 *  - ''It has `compaction.lease_hold` to commit'', from the moment it holds them all, or what
 *    whoever asked for it gave that one compaction. Past that its jobs are stopped, again and
 *    again until its `OPTIMIZE` has failed on its thread, it commits nothing, and it ends as a
 *    conflict; a commit that was being made by then is made, and stands. So, before it says
 *    that it committed nothing, it looks in the log of the table for its commit: one that
 *    failed with its commit made, as the answer to it was lost, has compacted, and says by how
 *    much it went past its time.
 *  - ''It gives the leases up right after its commit'', or as soon as it gives the attempt up,
 *    before the run ends.
 *  - ''It is made once.'' Whatever it fails with ends the run with the class of that failure,
 *    and is not tried again within the budget of the run: the pause of a source is one wait and
 *    one compaction, and no more.
 *  - ''Asked to stop while it waits for the leases, it stops'': it has compacted nothing yet,
 *    and its marks keep its sources out. It gives up what it took, takes its marks away, and
 *    says that it was stopped. Once it holds them all it goes on to its commit, which the time
 *    that it has bounds, as a batch in course is finished.
 *
 * The files that a compaction took away stay where they are until a `VACUUM` deletes them
 * (ADR-0031 §5).
 *
 * @param lake the root of the lake of the profile, where the configuration of a source names
 *   its table
 * @param retries for how long a compaction tries again after a failure that may pass, and how
 *   far apart (ADR-0022 §5): those of the profile
 * @param settings how many attempts it has with no lease of the writers of its table, for how
 *   long it waits for their leases, and for how long it holds them
 * @param hooks what a compaction does at its fault points (`CompactionPoint`): nothing, but in
 *   tests
 */
final class Compactions(
    database: ControlDatabase,
    spark: SparkSession,
    lake: RootUri,
    timing: LeaseTiming,
    retries: Profile.Retries,
    settings: Profile.Compaction,
    hooks: FaultHooks = FaultHooks.Off
) {
  import Compactions._

  private val locator = new PathTableLocator(lake)
  // The configuration that Delta hands the LogStore: where its coordination store is.
  private val hadoop = spark.sessionState.newHadoopConf()
  private val tables = new DeltaTableTransactions(spark)
  private val confinement = new Lake(lake, hadoop)

  /**
   * Compacts the table of `source` in `layer`, or its quarantine there.
   *
   * @param config the configuration that the run is recorded with
   * @param quarantine whether what is compacted is the quarantine of the source in the layer,
   *   and not its table (ADR-0033 §5)
   * @param others the other sources that the configuration gives the table of Silver of the
   *   source to (`Configuration.writingTheSilverOf`): with it, those whose leases a compaction
   *   of that table whole takes for its last attempt
   * @param leaseHold for how long this compaction may hold the leases of its writers, where
   *   whoever asked for it said so; else what the profile says (`compaction.lease_hold`)
   * @param stopAsked whether whoever started the compaction has asked it to stop: looked at
   *   while it waits for the leases of its writers, and nowhere else (ADR-0033 §2)
   * @throws IllegalArgumentException for the table of Silver of a source that has none: whoever
   *   asks has seen to it
   */
  def compact(
      source: Source,
      config: ConfigVersion,
      layer: Layer,
      quarantine: Boolean = false,
      others: Seq[SourceId] = Nil,
      leaseHold: Option[FiniteDuration] = None,
      stopAsked: () => Boolean = () => false
  ): Outcome = {
    val id = RunId.generate()
    val name =
      if (quarantine) Quarantine.table(source.id, layer)
      else
        SourceLayer.table(source, layer).getOrElse {
          throw new IllegalArgumentException(s"${source.id} has no table of $layer")
        }
    val table = locator.locate(name)
    leaseOf(table) match {
      // Before anything is opened: there is no lease to ask for, and no run to record.
      case Left(refused) =>
        log.error(s"the table $name of ${source.id} was not compacted: ${refused.getMessage}")
        Outcome.Failed(id, refused.failure, refused.getMessage)
      case Right(lease) =>
        val start = RunStart(
          id,
          source.id,
          layer,
          RunKind.Compact,
          Application.instance,
          Application.version,
          config.hash,
          compacts = Some(CompactedTable(name, lease))
        )
        LogContext.ofRun(start, spark.sparkContext) {
          held(start, config, table, others, leaseHold.getOrElse(settings.leaseHold), stopAsked)
        }
    }
  }

  /**
   * The lease of the compaction of a table: by the key that the commits of the table are
   * coordinated under, which is one however its path is spelled (ADR-0011).
   */
  private def leaseOf(table: TableLocation): Either[RunFailedException, LeaseKey] =
    try
      LeaseKey.compaction(confinement.keyOf(table)).left.map { reason =>
        RunFailedException.permanent(
          s"the table at ${table.uri} $reason, and it is compacted under the lease of its " +
            "compaction, by that name. Nothing was compacted"
        )
      }
    catch { case refused: RunFailedException => Left(refused) }

  /**
   * Takes the lease of the run, announces its epoch, and compacts. A failure that may pass has
   * it all done again, after a wait, within the budget of the profile, until the run starts the
   * transaction that ends it (ADR-0022 §4, §5); that transaction is settled when it gives no
   * answer (§6). A failure that nothing knows the class of ends the run as `internal`, with its
   * lease given up (ADR-0022 §3); a fatal error of the JVM is let through, with the lease left
   * to run out.
   */
  private def held(
      start: RunStart,
      config: ConfigVersion,
      table: TableLocation,
      others: Seq[SourceId],
      leaseHold: FiniteDuration,
      stopAsked: () => Boolean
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
          val attempt = new Attempt(leased, retried, table, jobs, others, leaseHold, stopAsked)
          try
            // Not once its last attempt has failed: that one is made once (ADR-0033 §2).
            jobs.during(retried(leased.lost.isEmpty && !leased.ending && !attempt.spent) {
              val turn = WriterEpoch(start.leaseKey.value, leased.epoch.value)
              EpochAnnouncement.announce(hadoop, start, turn) match {
                case Left(refused) => fail(leased, FailureClass.Permanent, refused, attempt)
                case Right(()) =>
                  hooks.compacting(CompactionPoint.WithItsLease, start)
                  attempt.run(turn)
              }
            })
          catch {
            // Before anything else: whatever it is wrapped in, it says that the lease is lost.
            case refused: Throwable if Failures.outOfTurn(refused).nonEmpty =>
              fenced(leased, Failures.outOfTurn(refused).get, attempt)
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
              fail(leased, classed.failure, classed.getMessage, attempt)
            // What nothing classified: a mistake of the application (ADR-0022 §3).
            case NonFatal(unclassified) =>
              log.error(
                s"the run ${start.id} of ${start.source} failed with what nothing classified, a " +
                  "mistake of the application",
                unclassified
              )
              fail(leased, FailureClass.Internal, Failures.unclassified(unclassified), attempt)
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
      // Asked to stop while it waited for the leases of its writers: it failed, as one that
      // may pass.
      case _: Outcome.Stopped => RunEnded.of(Some(FailureClass.Transient), learned)
      case _: Outcome.Done => RunEnded.of(None, learned)
    }
    RunEnded.say(outcome.run, said)
    outcome
  }

  /**
   * The lease for `start`, or how the compaction ended without it: skipped, for a lease that
   * another compaction of the table holds; failed with its class, for a control plane that
   * could not be asked. A failure that may pass is tried again, within the budget of the run.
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
   * The attempts of one compaction that holds the lease of its table.
   *
   * @param jobs the jobs of the run, which the bound of its last attempt stops
   * @param others the other sources of its table of Silver
   * @param leaseHold for how long its last attempt may hold the leases of its writers
   * @param stopAsked whether whoever started the run has asked it to stop
   */
  final private class Attempt(
      leased: LeasedRun,
      retried: RunRetries,
      table: TableLocation,
      jobs: RunJobs,
      others: Seq[SourceId],
      leaseHold: FiniteDuration,
      stopAsked: () => Boolean
  ) {
    private val start = leased.start
    private val name = nameOf(start)
    // No lease of a writer is asked for where no writer fails a compaction (ADR-0031 §2).
    private val meetsItsWriters = start.layer == Layer.Silver && name != quarantineOf(start)

    // The version that the table had when the run first looked at it, as the control plane has
    // it: every commit of the run is after it, whichever of its attempts made it.
    private var before = Option.empty[Long]
    // Whether the run has looked for the commits of the compactions before it that said none.
    private var saidOfTheOthers = false
    // Whether the last attempt was at the table whole: none, until one was made.
    private var whole = Option.empty[Boolean]
    // The attempts that a commit of what was compacted failed, and that were made again at once.
    private var lost = 0
    // The versions of the table that commits of its attempts found another writer had taken,
    // whether the attempt then committed or failed: none, until an attempt asked for one.
    private var contention = Option.empty[Long]
    // The leases of the writers, from the moment the last attempt asks for them.
    @volatile private var writers = Option.empty[WriterLeases]
    // Whether the last attempt came to hold every one of them: it then compacts under them.
    @volatile private var heldThemAll = false
    // Whether the last attempt ended, and how: made, or failed.
    private var made = false
    @volatile private var failed = false

    /** Whether the last attempt of the run was made and failed: nothing is tried after it. */
    def spent: Boolean = failed

    /** The lease of a writer that the run held, or waited for, and lost, if it lost one. */
    def lostOfAWriter: Option[WriterLeases.Lost] = writers.flatMap(_.lost)

    /**
     * How the run tried, said by one that ends with no commit: none, if it tried nothing. One
     * whose last attempt asked for the leases of its writers says whether it held them all, or
     * waited for them and did not: the one is not the other.
     */
    def tried: Option[Compaction] =
      whole.map { ofTheTable =>
        Compaction(
          ofTheTable,
          underLeases = heldThemAll,
          commit = None,
          // Asked for, and not all held: its wait ran out, it was asked to stop, or it lost one.
          waitedForLeases = writers.nonEmpty && !heldThemAll
        )
      }

    /**
     * What the run counted, as its end says it: the attempts that it lost and made again at
     * once, with what its retries count, after a failure that passed and after a conflict; and
     * the versions that its commits found taken, once an attempt asked for its `OPTIMIZE`.
     */
    def counts: RunCounts =
      retried.into(
        RunCounts(
          writeConflicts = Option.when(lost > 0)(lost),
          commitContention = contention.map(Math.toIntExact)
        )
      )

    def run(turn: WriterEpoch): Outcome = {
      leased.verify()
      tables.shapeOf(table) match {
        case None =>
          def end = RunEnd.Succeeded(counts)
          ended(end) {
            s"the run ${start.id} found no table at ${table.uri}: $name has had no batch " +
              "written to it, and there is nothing to compact"
          }
        case Some(shape) =>
          // Before it compacts anything: what the log says of them now is all that it will say.
          if (!saidOfTheOthers) {
            sayOfTheOthers()
            saidOfTheOthers = true
          }
          val from = before.getOrElse {
            val first = leased.lookingFrom(shape.version)
            before = Some(first)
            first
          }
          // What an attempt of this run committed before it failed is not made again; nor is
          // the attempt under the leases, which ended with nothing to put together.
          tables.compactionBy(table, start.id, from) match {
            case committed @ Some(_) => done(committed)
            case None if made => done(None)
            case None =>
              compacted(turn) match {
                // Ended by the run itself, and not tried again as a conflict of any run is: it
                // has had the attempts that a compaction has.
                case Some(Unmade.Lost(why)) => fail(leased, FailureClass.Conflict, why, this)
                // What failed it past its time may be the answer to its commit, made all the
                // same: the log of the table says whether it was, before the run says not.
                case Some(Unmade.OutOfTime(why, held)) =>
                  tables.compactionBy(table, start.id, from) match {
                    case committed @ Some(found) if found.commit.nonEmpty =>
                      overran(held, found)
                      done(committed)
                    case _ => fail(leased, FailureClass.Conflict, why, this)
                  }
                case Some(Unmade.Asked(why)) => stoppedAsAsked(leased, why, this)
                case None => done(tables.compactionBy(table, start.id, from))
              }
          }
      }
    }

    /**
     * Looks in the log of the table for the commit of each compaction of it that ended with no
     * commit said, abandoned or failed, having looked at it, and writes what it finds: what the
     * commit says, or that there is none (`CompactionsFound`). The epoch of this run is
     * announced: no commit of any of them comes after.
     */
    private def sayOfTheOthers(): Unit =
      leased.unsaid().foreach { other =>
        val looked = tables.lookedFor(table, other.run, other.from)
        if (leased.found(other.run, looked.found, looked.from)) {
          val did = looked.found.flatMap(_.commit) match {
            case Some(commit) =>
              s"had compacted it at version ${commit.version}: ${files(commit.filesRemoved)} " +
                s"(${commit.bytesRemoved} bytes) written again as ${files(commit.filesAdded)} " +
                s"(${commit.bytesAdded} bytes)"
            case None if looked.whole =>
              "had committed nothing: the log of the table has no commit of it after version " +
                s"${other.from}, where it looked at the table from"
            // The log lets its commits go after a time, at a checkpoint.
            case None =>
              "may have compacted it, and that is not known: the log of the table no longer " +
                s"keeps its commits before version ${looked.from}, and it looked at the table " +
                s"from version ${other.from}. No commit of it is among those that the log keeps"
          }
          val ended =
            if (other.ended == RunStatus.Failed) "failed, and said no commit"
            else "ended halfway and is marked ABANDONED"
          log.info(
            s"the run ${other.run}, a compaction of $name that $ended, $did. The run " +
              s"${start.id} looked for it in the log of the table, at ${table.uri}, and it is " +
              "recorded"
          )
        }
      }

    /**
     * Says that the compaction failed past the time that it has under the leases of its writers
     * and found its commit all the same: it stands, and the compaction took longer than it was
     * given, by as much as this says.
     *
     * @param held for how long it had held the leases when it failed
     */
    private def overran(held: FiniteDuration, found: Compaction): Unit = {
      val past = (held - leaseHold).max(Duration.Zero)
      log.warn(
        s"the run ${start.id} failed under the leases of the sources that write $name once the " +
          "time that it has under them had run out, and found its commit in the log of the " +
          s"table, at ${table.uri}: the compaction was made" +
          found.commit.fold("")(commit => s", at version ${commit.version}") +
          s", and stands. It held the leases for ${held.toMillis} ms, ${past.toMillis} ms past " +
          s"the time that it has, ${Durations.render(leaseHold)} (compaction.lease_hold, or " +
          s"--lease-hold): a compaction of $name that takes as long is given more time with " +
          "--lease-hold"
      )
    }

    /** Ends the run well, with what it did: as its commit says it, where it made one. */
    private def done(committed: Option[Compaction]): Outcome = {
      val did = committed.getOrElse(
        Compaction(whole.getOrElse(true), underLeases = heldThemAll, commit = None)
      )
      def end = RunEnd.Succeeded(counts, compaction = Some(did))
      ended(end) {
        val what =
          if (did.whole) s"the table $name" else s"the partition of ${start.source} in $name"
        did.commit match {
          case Some(commit) =>
            s"the run ${start.id} compacted $what, at ${table.uri}: " +
              s"${files(commit.filesRemoved)} (${commit.bytesRemoved} bytes) written again " +
              s"as ${files(commit.filesAdded)} (${commit.bytesAdded} bytes), at version " +
              s"${commit.version}"
          case None =>
            s"the run ${start.id} found nothing to put together in $what, at ${table.uri}: " +
              "nothing was committed"
        }
      }
    }

    /**
     * Compacts, on the table as it is at each attempt. In a table of Silver, an attempt that a
     * commit of what it compacts fails is made again at once, for as many attempts as the
     * profile gives a compaction with no lease of its writers, and then once more, under their
     * leases.
     *
     * @return why nothing was compacted, for a compaction of Silver whose last attempt did not
     *   come to hold the leases of its writers, did not fit in the time that it has under
     *   them, or was asked to stop while it waited for them; none, for one that was made
     */
    private def compacted(turn: WriterEpoch): Option[Unmade] =
      if (!meetsItsWriters) {
        attempted(turn, None)
        None
      } else {
        var done = false
        while (!done && lost < settings.attemptsWithoutLease)
          try {
            attempted(turn, None)
            done = true
          } catch {
            case failure @ Failures.Known(classed)
                if classed.failure == FailureClass.Conflict && leased.lost.isEmpty =>
              lost += 1
              log.warn(
                s"the run ${start.id} lost an attempt to compact $name to a commit of what it " +
                  s"compacts ($lost of ${settings.attemptsWithoutLease} with no lease of its " +
                  s"writers): ${classed.getMessage}",
                failure
              )
          }
        if (done) None else underLeases(turn)
      }

    /** Whether the table says that what the run compacts is the partition of its source. */
    private def ofTheSource: Boolean =
      tables.shapeOf(table).exists(_.partitionColumns.contains(EngineColumns.SourceId))

    /**
     * The last attempt: under the leases of the sequences that write what is compacted, marked,
     * waited for and taken, with their epochs announced and the commit held to each, within
     * the bound that the compaction has under them (ADR-0033 §1 to §3). The leases are given up
     * as soon as it ends, however it ends.
     *
     * @return why nothing was compacted, where the leases were not all held in time, the
     *   compaction did not fit under them, or it was asked to stop while it waited; none, once
     *   it was made
     * @throws java.lang.Exception whatever else it fails with: the run is not tried again
     */
    private def underLeases(turn: WriterEpoch): Option[Unmade] = {
      // What it compacts decides whose leases it takes: its own source's, for a partition.
      val partition = ofTheSource
      whole = Some(!partition)
      val sources = if (partition) Seq(start.source) else (start.source +: others).distinct
      val asked = leased.writers(sources.map(LeaseKey.of(_, Layer.Silver)))
      writers = Some(asked)
      val attempts = s"compaction.attempts_without_lease: ${settings.attemptsWithoutLease}"
      log.info(
        s"the run ${start.id} " +
          (if (lost == 0) s"has no attempt with no lease of the sources that write $name"
           else s"lost every attempt that it has with no lease of the sources that write $name") +
          s" ($attempts): it takes the leases of ${asked.keys.mkString(", ")} for one more"
      )
      try {
        val outcome = awaited(asked).flatMap { held =>
          heldThemAll = true
          val epochs = held.map(one => WriterEpoch(one.key.value, one.epoch.value))
          hooks.compacting(CompactionPoint.WithTheLeasesOfItsWriters, start)
          within(asked) {
            // A table that changed how it is partitioned while its leases were waited for is
            // written by sources whose leases were not asked for.
            if (partition && !ofTheSource)
              throw new RunFailedException(
                FailureClass.Conflict,
                s"the run ${start.id} did not compact $name, at ${table.uri}: the table was " +
                  s"partitioned by ${EngineColumns.SourceId} when the run asked for the lease " +
                  s"of ${start.source}, and is not now, so every source of the table writes " +
                  "what it would compact. Nothing was compacted: a compaction that is asked " +
                  "for again takes the leases of them all"
              )
            try attempted(turn, Some(epochs))
            catch {
              // No run of the engine commits under these leases: what failed it is a writer
              // that the configuration does not give the table to, or one from outside.
              case failure @ Failures.Known(classed)
                  if classed.failure == FailureClass.Conflict && leased.lost.isEmpty =>
                throw new RunFailedException(
                  FailureClass.Conflict,
                  s"the run ${start.id} did not compact $name, at ${table.uri}: a commit of " +
                    "what it compacts failed it under the leases of the sources that write " +
                    s"it (${asked.keys.mkString(", ")}), which no run of them commits under. " +
                    "It is of a source that the configuration does not give the table to, " +
                    s"or of a writer from outside the engine: ${classed.getMessage}. Nothing " +
                    "was compacted",
                  failure
                )
            }
          }
        }
        outcome match {
          case Right(()) =>
            made = true
            None
          case Left(unmade) =>
            failed = true
            Some(unmade)
        }
      } catch {
        case failure: Throwable =>
          failed = true
          throw failure
      } finally givenUp(asked)
    }

    /**
     * Marks the leases, and takes each as it comes free, announcing its epoch: until it holds
     * them all, or `compaction.lease_wait` has passed since the first mark was asked for.
     *
     * Whoever started the run may ask it to stop meanwhile, and it does: it has compacted
     * nothing, and what it waits with keeps its sources out (ADR-0033 §2). It is asked before
     * each look at the leases, the first among them, and no more once they are all held.
     *
     * @return the leases, held; or why they are not
     */
    private def awaited(asked: WriterLeases): Either[Unmade, Seq[WriterLeases.Held]] = {
      val since = System.nanoTime()
      var last = Seq.empty[WriterLeases.Waiting]
      var answer = Option.empty[Either[Unmade, Seq[WriterLeases.Held]]]
      while (answer.isEmpty) if (stopAsked()) {
        answer = Some(
          Left(
            Unmade.Asked(
              s"the run ${start.id} was asked to stop while it waited for the leases of the " +
                s"sources that write $name (${asked.keys.mkString(", ")}), and stopped: it " +
                "gave up the leases that it held, and took its marks away. Nothing was " +
                "compacted: a compaction that is asked for again tries again"
            )
          )
        )
      } else {
        leased.verify()
        val progress = asked.ask()
        progress.taken.foreach { one =>
          log.info(
            s"the run ${start.id} holds the lease of ${one.key} under epoch ${one.epoch}" +
              one.tookOver.fold("")(previous =>
                s"; it expired for the run $previous, which ended halfway and is marked ABANDONED"
              )
          )
          // Before the table is asked anything under it: a run of the source that lost its
          // lease to this one commits nothing from here on (ADR-0019).
          val announced = WriterEpoch(one.key.value, one.epoch.value)
          EpochAnnouncement.announce(hadoop, start, announced, ofAWriter = true) match {
            case Left(refused) => throw RunFailedException.permanent(refused)
            case Right(()) => ()
          }
        }
        if (progress.waiting.isEmpty) answer = Some(Right(progress.held))
        else {
          val waited = (System.nanoTime() - since).nanos
          if (waited >= settings.leaseWait)
            answer = Some(Left(Unmade.Lost(notHeld(asked, progress.waiting))))
          else {
            if (progress.waiting != last)
              log.info(
                s"the run ${start.id} waits for ${progress.waiting.map(said).mkString("; ")}"
              )
            last = progress.waiting
            Thread.sleep(Look.min(settings.leaseWait - waited).toMillis.max(1L))
          }
        }
      }
      answer.get
    }

    /** What a lease that is not held is waited for, for a person. */
    private def said(waiting: WriterLeases.Waiting): String = waiting match {
      case WriterLeases.Waiting.ForItsHolder(key, holder) =>
        s"the lease of $key, which the run $holder holds"
      case WriterLeases.Waiting.ForAMark(key, mark) =>
        s"the lease of $key, which another compaction, the run ${mark.run}, waits for"
      case WriterLeases.Waiting.NotMarked(key) =>
        s"the lease of $key, which it has not asked for yet"
    }

    private def notHeld(asked: WriterLeases, waiting: Seq[WriterLeases.Waiting]): String =
      s"the run ${start.id} did not compact $name, at ${table.uri}: it did not come to hold " +
        s"the leases of the sources that write it (${asked.keys.mkString(", ")}) within " +
        s"compaction.lease_wait, ${Durations.render(settings.leaseWait)}. It waited for " +
        s"${waiting.map(said).mkString("; ")}. It gave up the leases that it held, and took " +
        "its marks away. Nothing was compacted in this attempt: a compaction that is asked " +
        "for again tries again"

    /**
     * `compact`, with the time that a compaction has under the leases of its writers: once it
     * is past, the jobs of the run are stopped, and stopped again until `compact` has ended,
     * since an `OPTIMIZE` starts a job for each part of what it puts together.
     *
     * @return why nothing was compacted, for one that was stopped and failed, with its commit
     *   left to be looked for; nothing, for one that was made, in time or with its commit under
     *   way as the time ran out
     */
    private def within(asked: WriterLeases)(compact: => Unit): Either[Unmade, Unit] = {
      val reason = s"the run ${start.id} did not commit its compaction of $name within " +
        s"${Durations.render(leaseHold)} of holding the leases of the sources that write it"
      // The time that it has is counted from here, as the timer counts it.
      val since = System.nanoTime()
      @volatile var toldAt = Option.empty[Long]
      val timer = Executors.newSingleThreadScheduledExecutor(Daemon)
      timer.scheduleWithFixedDelay(
        () => {
          if (toldAt.isEmpty) toldAt = Some(System.nanoTime())
          jobs.stopPart(UnderLeases, reason)
        },
        leaseHold.toMillis,
        StopAgain.toMillis,
        TimeUnit.MILLISECONDS
      ): Unit
      try {
        // The jobs of this attempt alone are stopped: Spark may hear the last request once
        // the attempt is over, and the run has jobs to start after it.
        jobs.part(UnderLeases)(compact)
        Right(())
      } catch {
        // Whatever it is, it is of a compaction whose jobs were stopped; but one that lost a
        // lease meanwhile says that, and nothing else.
        case NonFatal(stoppedWith)
            if toldAt.nonEmpty && leased.lost.isEmpty &&
              Failures.outOfTurn(stoppedWith).isEmpty =>
          val failedAt = System.nanoTime()
          val took = (failedAt - toldAt.get).nanos
          log.warn(
            s"$reason: its jobs were stopped, and it failed ${took.toMillis} ms after",
            stoppedWith
          )
          val why =
            s"the run ${start.id} did not compact $name, at ${table.uri}: what it compacts did " +
              "not fit in the time that a compaction has under the leases of the sources " +
              s"that write it (${asked.keys.mkString(", ")}): ${Durations.render(leaseHold)} " +
              "(compaction.lease_hold, or --lease-hold). Its jobs were stopped, which took " +
              s"${took.toMillis} ms, and nothing was committed; the file that it was writing " +
              "is named by no commit, and is a VACUUM's to delete. It will not fit at another " +
              "attempt either: a table that is partitioned by its source " +
              "(targets.silver.partition_by) is compacted a partition at a time, and where " +
              "it is a partition that does not fit, the command takes a longer time for that " +
              "compaction (--lease-hold)"
          Left(Unmade.OutOfTime(why, held = (failedAt - since).nanos))
      } finally {
        timer.shutdown()
        // What a part of the compaction started after its jobs were last stopped.
        if (toldAt.nonEmpty) jobs.stopPart(UnderLeases, reason)
      }
    }

    /** Gives the leases of the writers up, and their marks: what cannot be runs out by itself. */
    private def givenUp(asked: WriterLeases): Unit =
      try {
        asked.giveUp()
        log.info(
          s"the run ${start.id} gave up the leases of the sources that write $name " +
            s"(${asked.keys.mkString(", ")})"
        )
      } catch {
        case NonFatal(untold) =>
          log.warn(
            s"the run ${start.id} could not give up the leases of ${asked.keys.mkString(", ")}, " +
              "nor take its marks away: they are renewed no more, and run out by themselves " +
              "within the time to live of a lease",
            untold
          )
      }

    /**
     * One `OPTIMIZE`, of what the table says is the source's, in the context of the run.
     *
     * @param heldTo the epochs of the leases of the writers that the commit is held to, besides
     *   that of the run; none, for an attempt with no lease of a writer
     */
    private def attempted(turn: WriterEpoch, heldTo: Option[Seq[WriterEpoch]]): Unit = {
      leased.verify()
      val ofTheSource = this.ofTheSource
      whole = Some(!ofTheSource)
      confinement.confine(table)
      // In a session of its own, made of that of the run, in which its commit says what it is:
      // an `OPTIMIZE` has no option for it, and what a session says its commits say is said by
      // every commit of the session (`DeltaOptimizeContractSpec`).
      val own = spark.newSession()
      own.conf.set(
        Profile.EngineSpark.CommitUserMetadata,
        CommitMetadata.compaction(
          start.id,
          start.source,
          start.txnAppId,
          whole = !ofTheSource,
          underLeases = heldTo.nonEmpty
        )
      )
      val context = CommitContext.forRun(start.id.uuid, turn, heldTo.getOrElse(Nil))
      try
        context.attribute {
          val all = DeltaTable.forPath(own, table.uri).optimize()
          val asked =
            if (ofTheSource) all.where(s"${EngineColumns.SourceId} = '${start.source.value}'")
            else all
          asked.executeCompaction(): Unit
        }
      // What an attempt that a conflict failed lost to the writer that won is counted too.
      finally contention = Some(contention.getOrElse(0L) + context.contention)
      hooks.compacting(CompactionPoint.AfterItsCommit, start)
    }

    /** Ends the run well, and says `done`; or says that its lease was another's by then. */
    private def ended(end: => RunEnd)(done: => String): Outcome =
      if (leased.finish(end)) {
        log.info(done)
        Outcome.Done(start.id, end.compaction, done)
      } else lostTo(start, start.leaseKey, LeaseLoss.TakenOver.reason)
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
      "is either ended, or running with its lease running out. What it compacted, if anything, " +
      "is committed, and says its run in the log of its table"
    log.error(message, failure)
    Outcome.Failed(start.id, classed.failure, message)
  }

  /**
   * Ends the run as failed, with its lease given up, and says so. A control plane that has the
   * run ended already ended it for a run that took the lease over: the compaction lost its lease.
   */
  private def fail(
      leased: LeasedRun,
      failure: FailureClass,
      message: String,
      attempt: Attempt
  ): Outcome = {
    val start = leased.start
    val told =
      try Right(leased.finish(ending(failure, message, attempt)))
      catch { case NonFatal(untold) => Left(untold) }
    told match {
      case Right(false) => lostTo(start, start.leaseKey, LeaseLoss.TakenOver.reason)
      case Right(true) =>
        log.error(s"the run ${start.id} of ${start.source} failed ($failure): $message")
        Outcome.Failed(start.id, failure, message)
      case Left(untold) =>
        log.warn(
          s"the control plane gave no answer, and may not have been told that the run " +
            s"${start.id} failed ($failure). It is reported as it failed all the same. If it " +
            "was not told, the lease of the run expires, and the compaction that takes it over " +
            "ends this one",
          untold
        )
        Outcome.Failed(start.id, failure, message)
    }
  }

  /**
   * Ends a run that whoever started it asked to stop while it waited for the leases of its
   * writers, and says so. It did not do what it was asked for, and so it is recorded as one that
   * failed for a reason that passes: asked for again, it tries again.
   */
  private def stoppedAsAsked(leased: LeasedRun, message: String, attempt: Attempt): Outcome = {
    val start = leased.start
    val told =
      try Right(leased.finish(ending(FailureClass.Transient, message, attempt)))
      catch { case NonFatal(untold) => Left(untold) }
    told match {
      case Right(false) => lostTo(start, start.leaseKey, LeaseLoss.TakenOver.reason)
      case Right(true) =>
        log.warn(message)
        Outcome.Stopped(start.id, message)
      case Left(untold) =>
        log.warn(
          s"the control plane gave no answer, and may not have been told that the run " +
            s"${start.id} stopped. If it was not told, the lease of the run expires, and the " +
            "compaction that takes it over ends this one",
          untold
        )
        Outcome.Stopped(start.id, message)
    }
  }

  /** How a run that failed ends: with how it tried, and the conflicts that it counted. */
  private def ending(failure: FailureClass, message: String, attempt: Attempt): RunEnd =
    RunEnd.Failed(failure, message, attempt.counts, compaction = attempt.tried)

  /**
   * Ends a run that lost a lease: running again later may do what it did not. Its row says
   * which lease, and why, as what its command says does: the lease of its table, or that of a
   * writer, which a run of that source took once it had run out, or which the run waited for
   * with a mark that ran out before it was renewed, and that nobody holds for it.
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
        s"the run ${start.id} failed after it lost a lease (${loss.reason}), and ends as a run " +
          "that lost its lease. What it failed with follows: the error of a job of Spark that " +
          "was stopped is expected, and any other is to be looked into",
        failure
      )
    }
    val message = attempt.lostOfAWriter match {
      case Some(WriterLeases.Lost(writer, true)) =>
        lost(
          start,
          writer,
          "its mark on it ran out before it was renewed, and nothing waits for it"
        )
      case Some(WriterLeases.Lost(writer, false)) => lost(start, writer, loss.reason)
      case None => lost(start, start.leaseKey, loss.reason)
    }
    (attempt.lostOfAWriter, loss) match {
      // The lease of its table is still its own: given up, with its run ended.
      case (Some(_), _) => letGo(leased, attempt, message)
      case (None, LeaseLoss.TakenOver) => leased.close()
      case (None, _: LeaseLoss.NotRenewed) =>
        try leased.finish(ending(FailureClass.Transient, message, attempt)): Unit
        catch { case NonFatal(_) => () }
    }
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /**
   * A compaction whose commit was refused for an epoch: a lease that it held is another's.
   * Nothing of it was committed. For its own lease, of its table, its row says `ABANDONED`,
   * written by the compaction that took its place. For that of a writer, which a run of that
   * source took, so it says too, written by that run; and the lease of the table, which is
   * still the compaction's, is given up.
   */
  private def fenced(
      leased: LeasedRun,
      refused: EpochNotInForceException,
      attempt: Attempt
  ): Outcome = {
    val start = leased.start
    val ofItsTable = refused.epoch.key == start.leaseKey.value
    val message = s"the run ${start.id} lost the lease of ${refused.epoch.key}: " +
      s"${refused.getMessage}. Nothing of it was committed, and " +
      (if (ofItsTable) "the compaction that holds the lease goes on with the table"
       else "the run of the source that holds the lease goes on with its batch")
    if (ofItsTable) leased.close() else letGo(leased, attempt, message)
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  /**
   * Gives up the lease of the table of a compaction that lost that of a writer, and ends its
   * run if the control plane still has it running: the run that took the lease of the writer
   * ended it, as abandoned, where that lease had run out.
   *
   * @param reason what its row says of it: which lease it lost, and why
   */
  private def letGo(leased: LeasedRun, attempt: Attempt, reason: String): Unit =
    try leased.finish(ending(FailureClass.Transient, reason, attempt)): Unit
    catch {
      case NonFatal(untold) =>
        log.warn(
          s"the control plane gave no answer, and the lease of ${leased.start.leaseKey} may " +
            "not have been given up: it runs out by itself",
          untold
        )
    }

  /** What is said of a run that lost a lease, by its command and in its row. */
  private def lost(start: RunStart, lease: LeaseKey, reason: String): String =
    s"the run ${start.id} lost the lease of $lease: $reason. What it had not committed by then " +
      "is not compacted, and a compaction that is asked for again does it"

  private def lostTo(start: RunStart, lease: LeaseKey, reason: String): Outcome = {
    val message = lost(start, lease, reason)
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }
}

object Compactions {

  private val log = LoggerFactory.getLogger(classOf[Compactions])

  /** The table that a run compacts, by its name: every run here is a compaction. */
  private def nameOf(start: RunStart): RelativePath =
    start.compacts.map(_.name).getOrElse {
      throw new IllegalStateException(s"the run ${start.id} is no compaction")
    }

  private def quarantineOf(start: RunStart): RelativePath =
    Quarantine.table(start.source, start.layer)

  private def files(count: Long): String = if (count == 1) "1 file" else s"$count files"

  /** How often a compaction that waits for the leases of its writers asks for them. */
  private val Look = 200.millis

  /**
   * How often the jobs of a compaction whose time under the leases has run out are stopped
   * again, until it has failed on its thread.
   */
  private val StopAgain = 200.millis

  /** The part of a run that its attempt under the leases is: what its jobs are stopped by. */
  private val UnderLeases = "under-leases"

  /** The thread that sees the time of a compaction under the leases run out. */
  private val Daemon: ThreadFactory = work => {
    val thread = new Thread(work, "compaction-lease-hold")
    thread.setDaemon(true)
    thread
  }

  /** How a compaction ended. */
  sealed trait Outcome {
    def run: RunId
  }

  object Outcome {

    /**
     * It ended well.
     *
     * @param compaction what it did: none, where its table is not there yet
     * @param message what it did, for a person
     */
    final case class Done(run: RunId, compaction: Option[Compaction], message: String)
        extends Outcome

    /**
     * Another compaction of the table holds its lease, or a vacuum of it (ADR-0034), or, of a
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
        holderIs: LeasedRun.TableHolder = LeasedRun.TableHolder.Compaction
    ) extends Outcome

    /** It compacted nothing, for the reason given, of the class that says what running again does. */
    final case class Failed(run: RunId, failure: FailureClass, message: String) extends Outcome

    /**
     * Whoever started it asked it to stop while it waited for the leases of its writers, and
     * it did (ADR-0033 §2): it gave them up, with its marks, and compacted nothing. Its run is
     * recorded as one that failed for a reason that passes.
     */
    final case class Stopped(run: RunId, message: String) extends Outcome
  }

  /** Why the last attempt of a compaction was not made, with nothing of it failed. */
  sealed private trait Unmade

  private object Unmade {

    /** It lost to its writers: it did not come to hold their leases in time. A conflict. */
    final case class Lost(why: String) extends Unmade

    /**
     * It did not fit in the time that it has under their leases: its jobs were stopped, and it
     * failed. A conflict, unless what failed it was the answer to its commit, which was made all
     * the same, as the time ran out: the log of its table says which.
     *
     * @param held for how long it had held the leases when it failed, counted as the time that
     *   it has is
     */
    final case class OutOfTime(why: String, held: FiniteDuration) extends Unmade

    /** Whoever started it asked it to stop while it waited for the leases. */
    final case class Asked(why: String) extends Unmade
  }
}
