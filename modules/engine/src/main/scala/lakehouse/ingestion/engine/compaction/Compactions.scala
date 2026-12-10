package lakehouse.ingestion.engine.compaction

import java.time.Instant

import scala.util.control.NonFatal

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{
  ConfigVersion,
  EngineColumns,
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  Source,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{
  Application,
  ControlDatabase,
  LeasedRun,
  LeaseLostException
}
import lakehouse.ingestion.engine.delta.{CommitMetadata, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.{EpochAnnouncement, Failures, LogContext, RunJobs, RunRetries}
import lakehouse.ingestion.logstore.CommitContext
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
 *    the sources that write what it compacts. One that loses them all ends as a conflict, with
 *    nothing compacted.
 *  - ''A table of Bronze, and a quarantine'': nothing that the engine writes there fails it but
 *    a change of the table itself, and what is left is a writer from outside the engine. A
 *    conflict is tried again as that of any run is, within the budget of the profile
 *    (ADR-0022 §5).
 *
 * '''What it did is what its commit says''': the version that it made, and the files and bytes
 * that it took away and added (`DeltaTableTransactions.compactionBy`). The commit says its run
 * and that it is a compaction (`CommitMetadata.compaction`), and names no batch and no
 * transaction: nothing that asks a table for a batch takes it for one. An `OPTIMIZE` that finds
 * nothing to put together commits nothing, and the run ends well all the same. A run that
 * compacted and failed before its end finds its commit when it is tried again, and compacts
 * nothing more.
 *
 * The files that a compaction took away stay where they are until a `VACUUM` deletes them
 * (ADR-0031 §5).
 *
 * @param lake the root of the lake of the profile, where the configuration of a source names
 *   its table
 * @param retries for how long a compaction tries again after a failure that may pass, and how
 *   far apart (ADR-0022 §5): those of the profile
 * @param settings how many attempts it has with no lease of the writers of its table
 */
final class Compactions(
    database: ControlDatabase,
    spark: SparkSession,
    lake: RootUri,
    timing: LeaseTiming,
    retries: Profile.Retries,
    settings: Profile.Compaction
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
   * @throws IllegalArgumentException for the table of Silver of a source that has none: whoever
   *   asks has seen to it
   */
  def compact(
      source: Source,
      config: ConfigVersion,
      layer: Layer,
      quarantine: Boolean = false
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
        LogContext.ofRun(start, spark.sparkContext)(held(start, config, table))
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
  private def held(start: RunStart, config: ConfigVersion, table: TableLocation): Outcome = {
    val retried = new RunRetries(retries, s"the run ${start.id} of ${start.source}")
    opened(start, config, retried) match {
      case Left(notOpened) => notOpened
      case Right(leased) =>
        val jobs = new RunJobs(spark, start.id)
        // From the thread that finds the lease lost: the thread of the run is in a job.
        leased.onLost { loss =>
          jobs.stop(s"the run ${start.id} lost the lease of ${start.leaseKey}: ${loss.reason}")
        }
        val attempt = new Attempt(leased, retried, table)
        try
          jobs.during(retried(leased.lost.isEmpty && !leased.ending) {
            val turn = WriterEpoch(start.leaseKey.value, leased.epoch.value)
            EpochAnnouncement.announce(hadoop, start, turn) match {
              case Left(refused) => fail(leased, FailureClass.Permanent, refused, attempt)
              case Right(()) => attempt.run(turn)
            }
          })
        catch {
          // Before anything else: whatever it is wrapped in, it says that the lease is lost.
          case refused: Throwable if Failures.outOfTurn(refused).nonEmpty =>
            leased.close()
            fenced(start, Failures.outOfTurn(refused).fold("")(_.getMessage))
          case gone: LeaseLostException => stopped(leased, gone.loss, attempt)
          // Whatever it is, it is of a run that is over: a job that was stopped, most often.
          case NonFatal(_) if leased.lost.nonEmpty => stopped(leased, leased.lost.get, attempt)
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
        skipped => Outcome.Skipped(start.id, nameOf(start), skipped.holder, skipped.until)
      }
    catch {
      case failure @ Failures.Known(classed) =>
        log.error(
          s"the run ${start.id} of ${start.source} could not take the lease of " +
            s"${start.leaseKey} (${classed.failure})",
          failure
        )
        Left(Outcome.Failed(start.id, classed.failure, classed.getMessage))
    }

  /** The attempts of one compaction that holds the lease of its table. */
  final private class Attempt(leased: LeasedRun, retried: RunRetries, table: TableLocation) {
    private val start = leased.start
    private val name = nameOf(start)
    // No lease of a writer is asked for where no writer fails a compaction (ADR-0031 §2).
    private val meetsItsWriters = start.layer == Layer.Silver && name != quarantineOf(start)

    // The version that the table had when the run first looked at it: every commit of the run
    // is after it, whichever of its attempts made it.
    private var before = Option.empty[Long]
    // Whether the last attempt was at the table whole: none, until one was made.
    private var whole = Option.empty[Boolean]
    // The attempts that a commit of what was compacted failed, and that were made again at once.
    private var lost = 0

    /** How the run tried, said by one that ends with no commit: none, if it tried nothing. */
    def tried: Option[Compaction] = whole.map(Compaction(_, underLeases = false, commit = None))

    /**
     * What the run counted, as its end says it: the attempts that it lost and made again at
     * once, with what its retries count, after a failure that passed and after a conflict.
     */
    def counts: RunCounts =
      retried.into(RunCounts(writeConflicts = Option.when(lost > 0)(lost)))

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
          val from = before.getOrElse {
            before = Some(shape.version)
            shape.version
          }
          // What an attempt of this run committed before it failed is not made again.
          tables.compactionBy(table, start.id, from) match {
            case made @ Some(_) => done(made)
            case None =>
              compacted(turn) match {
                // Ended by the run itself, and not tried again as a conflict of any run is: it
                // has had the attempts that a compaction has.
                case Some(spent) => fail(leased, FailureClass.Conflict, spent, this)
                case None => done(tables.compactionBy(table, start.id, from))
              }
          }
      }
    }

    /** Ends the run well, with what it did: its commit, where it made one. */
    private def done(made: Option[Compaction.Commit]): Outcome = {
      val did = Compaction(whole.getOrElse(true), underLeases = false, made)
      def end = RunEnd.Succeeded(counts, compaction = Some(did))
      ended(end) {
        val what =
          if (did.whole) s"the table $name" else s"the partition of ${start.source} in $name"
        made match {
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
     * profile gives a compaction with no lease of its writers.
     *
     * @return why nothing was compacted, for a compaction of Silver that has no attempt left
     *   with no lease of its writers; none, for one that was made
     */
    private def compacted(turn: WriterEpoch): Option[String] =
      if (!meetsItsWriters) {
        attempted(turn)
        None
      } else {
        var made = false
        var last = Option.empty[RunFailedException]
        while (!made && lost < settings.attemptsWithoutLease)
          try {
            attempted(turn)
            made = true
          } catch {
            case failure @ Failures.Known(classed)
                if classed.failure == FailureClass.Conflict && leased.lost.isEmpty =>
              lost += 1
              last = Some(classed)
              log.warn(
                s"the run ${start.id} lost an attempt to compact $name to a commit of what it " +
                  s"compacts ($lost of ${settings.attemptsWithoutLease} with no lease of its " +
                  s"writers): ${classed.getMessage}",
                failure
              )
          }
        Option.unless(made) {
          val attempts = s"compaction.attempts_without_lease: ${settings.attemptsWithoutLease}"
          s"the run ${start.id} did not compact $name, at ${table.uri}: " +
            (if (lost == 0)
               s"it has no attempt with no lease of the sources that write it ($attempts)"
             else
               s"every attempt that it has with no lease of the sources that write it " +
                 s"($attempts) was lost to a commit of what it compacts") +
            last.fold("")(of => s". The last: ${of.getMessage}") + ". Nothing was compacted"
        }
      }

    /** One `OPTIMIZE`, of what the table says is the source's, in the context of the run. */
    private def attempted(turn: WriterEpoch): Unit = {
      leased.verify()
      val ofTheSource = tables
        .shapeOf(table)
        .exists(_.partitionColumns.contains(EngineColumns.SourceId))
      whole = Some(!ofTheSource)
      confinement.confine(table)
      // In a session of its own, made of that of the run, in which its commit says what it is:
      // an `OPTIMIZE` has no option for it, and what a session says its commits say is said by
      // every commit of the session (`DeltaOptimizeContractSpec`).
      val own = spark.newSession()
      own.conf.set(
        Profile.EngineSpark.CommitUserMetadata,
        CommitMetadata.compaction(start.id, start.source, start.txnAppId)
      )
      CommitContext.forRun(start.id.uuid, turn).attribute {
        val all = DeltaTable.forPath(own, table.uri).optimize()
        val asked =
          if (ofTheSource) all.where(s"${EngineColumns.SourceId} = '${start.source.value}'")
          else all
        asked.executeCompaction(): Unit
      }
    }

    /** Ends the run well, and says `done`; or says that its lease was another's by then. */
    private def ended(end: => RunEnd)(done: => String): Outcome =
      if (leased.finish(end)) {
        log.info(done)
        Outcome.Done(start.id, end.compaction, done)
      } else lostTo(start, LeaseLoss.TakenOver)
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
      case Right(false) => lostTo(start, LeaseLoss.TakenOver)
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

  /** How a run that failed ends: with how it tried, and the conflicts that it counted. */
  private def ending(failure: FailureClass, message: String, attempt: Attempt): RunEnd =
    RunEnd.Failed(failure, message, attempt.counts, compaction = attempt.tried)

  /** Ends a run that lost its lease: running again later may do what it did not. */
  private def stopped(leased: LeasedRun, loss: LeaseLoss, attempt: Attempt): Outcome = {
    loss match {
      case LeaseLoss.TakenOver => leased.close()
      case _: LeaseLoss.NotRenewed =>
        try leased.finish(ending(FailureClass.Transient, loss.reason, attempt)): Unit
        catch { case NonFatal(_) => () }
    }
    lostTo(leased.start, loss)
  }

  /**
   * A compaction whose commit was refused for its epoch: its lease is another's. Nothing of it
   * was committed, and its row says `ABANDONED`, written by the run that took its place.
   */
  private def fenced(start: RunStart, how: String): Outcome = {
    val message = s"the run ${start.id} lost the lease of ${start.leaseKey}: $how. Nothing of " +
      "it was committed, and the compaction that holds the lease goes on with the table"
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }

  private def lostTo(start: RunStart, loss: LeaseLoss): Outcome = {
    val message = s"the run ${start.id} lost the lease of ${start.leaseKey}: ${loss.reason}. " +
      "What it had not committed by then is not compacted, and a compaction that is asked for " +
      "again does it"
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
     * Another compaction of the table holds its lease: nothing was done, and the run is
     * recorded.
     */
    final case class Skipped(run: RunId, table: RelativePath, holder: RunId, until: Instant)
        extends Outcome

    /** It compacted nothing, for the reason given, of the class that says what running again does. */
    final case class Failed(run: RunId, failure: FailureClass, message: String) extends Outcome
  }
}
