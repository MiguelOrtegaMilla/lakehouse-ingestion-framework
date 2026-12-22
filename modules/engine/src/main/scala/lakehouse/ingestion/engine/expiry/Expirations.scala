package lakehouse.ingestion.engine.expiry

import java.sql.Timestamp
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
import lakehouse.ingestion.engine.{
  EpochAnnouncement,
  ExpiryPoint,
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
import org.apache.spark.sql.functions.{col, lit}
import org.slf4j.LoggerFactory

/**
 * The expiry of a quarantine (ADR-0035): the records that a source rejected, deleted from its
 * quarantine in a layer once they were rejected longer ago than the source keeps one
 * (`quarantine.retention`). A record that was rejected is kept whole, as it came, with whatever
 * it has of a person, and no command reads it by a key: it goes by its age.
 *
 * '''A run of its own''', of the kind `expire`, of the source that asked for it and of its
 * layer, and no action of an operator: whoever schedules the source runs it, as a vacuum. It
 * takes the lease of the compaction of the quarantine, so that one run of a compaction, a
 * vacuum and an expiry has the table at a time, or is recorded as skipped while another holds
 * it. It announces its epoch before it asks the table anything, and its commits are held to
 * that epoch by the LogStore (ADR-0019): an expiry that lost its lease deletes nothing.
 *
 * '''By the clock of the control plane''': the moment before which a record was rejected for
 * it to be deleted is that clock's now less the retention, read once, when the run first looks
 * at its table, and written down with how the table stood then (`Deletions`): an attempt that
 * comes after a failure deletes by that same moment. The moment of a record is that of the
 * instance that rejected it (`quarantined_at`); what the two clocks differ by is nothing to a
 * retention of days.
 *
 * '''One `DELETE`, in one commit''', which says its run and that it is of an expiry
 * (`CommitMetadata.deletion`), and counts the rows that it deleted. A `DELETE` that no record
 * is for commits nothing (`DeltaErasureContractSpec`). A run of the source that sets records
 * apart meanwhile makes it fail, as an append under a `DELETE` does whatever it deletes by and
 * whether it takes whole files away or writes one again: a conflict, which is tried again
 * within the budget of the profile. Then, where a file of the quarantine has a deletion vector,
 * the files in which one hides a row are written again without it (`REORG … APPLY (PURGE)`): a
 * quarantine that the engine made has no vectors, and one that somebody gave them would
 * otherwise keep each record in its file for ever.
 *
 * '''The records are then in the files that the quarantine had''', until a vacuum of it that
 * comes after the time that it keeps them for (`vacuum --quarantine`), which also cleans its
 * log. What the run says is by when: for how long the quarantine keeps a file, and its log.
 *
 * '''A run that ended without saying what it did is said by the next''' (`Deletions.found`): a
 * run that dies after its commit says nothing of it, and one that fails says that it failed.
 * So a run writes down how its table stood before it deletes anything, and then, with its
 * epoch announced, looks in the log of the table for the commits of each expiry of it that was
 * abandoned, or failed, having looked at it, and writes what it finds.
 *
 * '''Asked to stop, it goes on''': it waits for nothing, and its `DELETE` is short.
 *
 * @param lake the root of the lake of the profile
 * @param retries for how long an expiry tries again after a failure that may pass, and how far
 *   apart (ADR-0022 §5): those of the profile
 * @param hooks what an expiry does at its fault points (`ExpiryPoint`): nothing, but in tests
 */
final class Expirations(
    database: ControlDatabase,
    spark: SparkSession,
    lake: RootUri,
    timing: LeaseTiming,
    retries: Profile.Retries,
    hooks: FaultHooks = FaultHooks.Off
) {
  import Expirations._

  private val locator = new PathTableLocator(lake)
  // The configuration that Delta hands the LogStore: where its coordination store is.
  private val hadoop = spark.sessionState.newHadoopConf()
  private val tables = new DeltaTableTransactions(spark)
  private val confinement = new Lake(lake, hadoop)

  /**
   * Deletes from the quarantine of `source` in `layer` the records that it has kept for longer
   * than the source says (`quarantine.retention`).
   *
   * @param config the configuration that the run is recorded with
   */
  def expire(source: Source, config: ConfigVersion, layer: Layer): Outcome = {
    val id = RunId.generate()
    val name = Quarantine.table(source.id, layer)
    val table = locator.locate(name)
    leaseOf(table) match {
      // Before anything is opened: there is no lease to ask for, and no run to record.
      case Left(refused) =>
        log.error(s"the quarantine $name of ${source.id} was not looked at: ${refused.getMessage}")
        Outcome.Failed(id, refused.failure, refused.getMessage)
      case Right(lease) =>
        val start = RunStart(
          id,
          source.id,
          layer,
          RunKind.Expire,
          Application.instance,
          Application.version,
          config.hash,
          expires = Some(ExpiredTable(name, lease))
        )
        LogContext.ofRun(start, spark.sparkContext)(
          held(start, config, table, source.quarantine.retention)
        )
    }
  }

  /**
   * The lease that an expiry of a quarantine runs under, which is that of its compaction: by
   * the key that the commits of the table are coordinated under (ADR-0011).
   */
  private def leaseOf(table: TableLocation): Either[RunFailedException, LeaseKey] =
    try
      LeaseKey.compaction(confinement.keyOf(table)).left.map { reason =>
        RunFailedException.permanent(
          s"the table at ${table.uri} $reason, and its records expire under the lease of its " +
            "compaction, by that name. Nothing was deleted"
        )
      }
    catch { case refused: RunFailedException => Left(refused) }

  /**
   * Takes the lease of the run, announces its epoch, and deletes. A failure that may pass has
   * it all done again, after a wait, within the budget of the profile, until the run starts
   * the transaction that ends it (ADR-0022 §4, §5); that transaction is settled when it gives
   * no answer (§6). A failure that nothing knows the class of ends the run as `internal`, with
   * its lease given up (ADR-0022 §3); a fatal error of the JVM is let through, with the lease
   * left to run out.
   */
  private def held(
      start: RunStart,
      config: ConfigVersion,
      table: TableLocation,
      retention: FiniteDuration
  ): Outcome = {
    val retried = new RunRetries(retries, s"the run ${start.id} of ${start.source}")
    opened(start, config, retried) match {
      case Left(notOpened) => told(None)(notOpened)
      case Right(leased) =>
        told(Some(leased)) {
          val jobs = new RunJobs(spark, start.id)
          leased.onLost { loss =>
            jobs.stop(s"the run ${start.id} lost the lease of ${start.leaseKey}: ${loss.reason}")
          }
          val attempt = new Attempt(leased, retried, table, retention)
          try
            jobs.during(retried(leased.lost.isEmpty && !leased.ending) {
              val turn = WriterEpoch(start.leaseKey.value, leased.epoch.value)
              EpochAnnouncement.announce(hadoop, start, turn) match {
                case Left(refused) => fail(leased, FailureClass.Permanent, refused, attempt.ending)
                case Right(()) =>
                  hooks.expiring(ExpiryPoint.WithItsLease, start)
                  attempt.run(turn)
              }
            })
          catch {
            case refused: Throwable if Failures.outOfTurn(refused).nonEmpty =>
              fenced(leased, Failures.outOfTurn(refused).get)
            case gone: LeaseLostException => stopped(leased, gone.loss, attempt, None)
            case NonFatal(failure) if leased.lost.nonEmpty =>
              stopped(leased, leased.lost.get, attempt, Some(failure))
            case failure @ Failures.Known(classed)
                if leased.ending && RunRetries.mayPass(classed.failure) =>
              unsettled(leased, classed, failure)
            case Failures.Known(classed) =>
              fail(leased, classed.failure, classed.getMessage, attempt.ending)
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
              leased.close()
              throw fatal
          }
        }
    }
  }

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
            skipped.holderOfTheTable
          )
      }
    catch {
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

  final private class Attempt(
      leased: LeasedRun,
      retried: RunRetries,
      table: TableLocation,
      retention: FiniteDuration
  ) {
    private val start = leased.start
    private val name = nameOf(start)
    private val lease = start.leaseKey

    // Whether the run has looked for the commits of the expiries before it that said nothing.
    private var saidOfTheOthers = false
    // The versions of the table that the commits of its attempts found another writer had
    // taken: none, until an attempt asked for its `DELETE`.
    private var contention = Option.empty[Long]

    /** What the run counted, as its end says it: its retries, and the versions found taken. */
    def counts: RunCounts =
      retried.into(RunCounts(commitContention = contention.map(Math.toIntExact)))

    /**
     * How a run that failed ends: with no commit said. Those that it may have made are in the
     * log of its table, for the next expiry of it.
     */
    def ending(failure: FailureClass, message: String): RunEnd =
      RunEnd.Failed(failure, message, counts)

    def run(turn: WriterEpoch): Outcome = {
      leased.verify()
      tables.standing(table) match {
        case None =>
          def end = RunEnd.Succeeded(counts)
          ended(end, None, Nil) {
            s"the run ${start.id} found no table at ${table.uri}: $name has had no record " +
              "set apart in it, and there is nothing to delete"
          }
        case Some(stands) =>
          // Once, whichever attempt: the version that every commit of the run is after, and
          // the moment that every attempt deletes by.
          val looked = leased.deletingFrom { now =>
            Deletion(
              name,
              lease,
              stands.version,
              stands.keepsFiles.toMillis,
              stands.keepsLog.toMillis,
              stands.deletionVectors,
              rejectedBefore = Some(now.minusMillis(retention.toMillis))
            )
          }
          val before = looked.rejectedBefore.getOrElse {
            throw new IllegalStateException(
              s"the run ${start.id}, an expiry, has no moment that it deletes the records of " +
                s"$name before"
            )
          }
          // Once it has looked at the table itself, which is what lets it say what another
          // did there, and before it deletes anything: what the log says of them now is all
          // that it will say.
          if (!saidOfTheOthers) {
            sayOfTheOthers()
            saidOfTheOthers = true
          }
          hooks.expiring(ExpiryPoint.BeforeItsDelete, start)
          // What an attempt of this run committed before the run failed is not done again.
          def did = tables.deletedBy(table, start.id, looked.from).found.getOrElse(Deleted.Nothing)
          if (did.delete.isEmpty)
            inItsCommits(turn)(
              _.delete(col(Quarantine.QuarantinedAt) < lit(Timestamp.from(before)))
            )
          // Asked of a table that has a vector alone: a purge is not nothing in every table
          // that has none (`DeltaErasureContractSpec`).
          if (did.purge.isEmpty && tables.hidesRows(table)) inItsCommits(turn)(purged)
          hooks.expiring(ExpiryPoint.AfterItsDelete, start)
          done(looked, before, did)
      }
    }

    /**
     * Writes again, without them, the files in which a deletion vector hides a row
     * (`DeltaErasureContractSpec`).
     */
    private def purged(asked: DeltaTable): Unit =
      // Of SQL alone. The location is the engine's own, of the profile and of the name of a
      // source; a backtick in it is written twice.
      asked.toDF.sparkSession
        .sql(s"REORG TABLE delta.`${table.uri.replace("`", "``")}` APPLY (PURGE)")
        .collect(): Unit

    /**
     * Does `what` to the table in a session of its own, made of that of the run, with its
     * LogStore, in which each commit says its run and that it is of an expiry, under the epoch
     * of the run.
     */
    private def inItsCommits(turn: WriterEpoch)(what: DeltaTable => Unit): Unit = {
      leased.verify()
      confinement.confine(table)
      val own = spark.newSession()
      own.conf.set(
        Profile.EngineSpark.CommitUserMetadata,
        CommitMetadata.deletion(start.id, start.source, start.txnAppId, RunKind.Expire)
      )
      val context = CommitContext.forRun(start.id.uuid, turn, Nil)
      try context.attribute(what(DeltaTable.forPath(own, table.uri)))
      finally contention = Some(contention.getOrElse(0L) + context.contention)
    }

    /** Ends the run well, with what its commits say that it did. */
    private def done(looked: Deletion, before: Instant, did: Deleted): Outcome = {
      def ending = RunEnd.Succeeded(counts)
      ended(ending, Some(Expired(looked, before, did)), Seq(lease -> did)) {
        val kept = Durations.render(retention)
        val until =
          s"They are in the files that the table had until a vacuum of it " +
            s"(vacuum --quarantine) that comes ${Durations.render(looked.keepsFilesMillis.millis)} " +
            "after this, which is for how long the table keeps a file"
        did.delete match {
          case None =>
            s"the run ${start.id} found nothing to delete in $name, at ${table.uri}: it has " +
              s"no record that was rejected before $before, which is $kept ago, for how long " +
              "its source keeps one (quarantine.retention)"
          case Some(deleted) =>
            s"the run ${start.id} deleted ${records(deleted.rows)} from $name, at " +
              s"${table.uri}, in its version ${deleted.version}: those that were rejected " +
              s"before $before, which is $kept ago, for how long its source keeps one " +
              s"(quarantine.retention). $until" +
              did.purge.fold("")(purged =>
                s". The table deletes rows by vectors, and the files of those records were " +
                  s"written again without them in its version ${purged.version}"
              )
        }
      }
    }

    private def sayOfTheOthers(): Unit =
      leased.unsaidDeletions(lease).foreach { other =>
        val looked = tables.deletedBy(table, other.run, other.from)
        val found = looked.found.getOrElse(Deleted.Nothing)
        if (leased.foundOfADeletion(other.run, lease, found, looked.from)) {
          val did = found.delete match {
            case Some(deleted) =>
              s"had deleted ${records(deleted.rows)} from it, in its version ${deleted.version}"
            case None if looked.whole =>
              "had committed nothing: the log of the table has no commit of it after version " +
                s"${other.from}, where it looked at the table from. It deleted nothing"
            // The log lets its commits go after a time, at a checkpoint.
            case None =>
              "may have deleted from it, and that is not known: the log of the table no " +
                s"longer keeps its commits before version ${looked.from}, and it looked at " +
                s"the table from version ${other.from}. No commit of it is among those that " +
                "the log keeps"
          }
          val ended =
            if (other.ended == RunStatus.Failed) "failed, and said nothing of what it did"
            else "ended halfway and is marked ABANDONED"
          log.info(
            s"the run ${other.run}, an expiry of $name that $ended, $did. The run ${start.id} " +
              s"looked for it in the log of the table, at ${table.uri}, and it is recorded"
          )
        }
      }

    /** Ends the run well, and says `done`; or says that its lease was another's by then. */
    private def ended(end: => RunEnd, did: Option[Expired], deleted: Seq[(LeaseKey, Deleted)])(
        done: => String
    ): Outcome =
      if (leased.finish(end, deleted)) {
        log.info(done)
        Outcome.Done(start.id, did, done)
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
      "is said by its commit in the log of its table"
    log.error(message, failure)
    Outcome.Failed(start.id, classed.failure, message)
  }

  /**
   * Ends the run as failed, with its lease given up, and says so. A control plane that has the
   * run ended already ended it for a run that took the lease over: the expiry lost its lease.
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

  /** Ends a run that lost its lease: running again later may do what it did not. */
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
   * An expiry whose commit was refused for its epoch: the lease of its table is another's. Its
   * row says `ABANDONED`, written by the run that took its place. A commit that was refused
   * deleted nothing.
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
      "deleted by then is not deleted, and an expiry that is asked for again deletes it"

  private def lostTo(start: RunStart, reason: String): Outcome = {
    val message = lost(start, reason)
    log.error(message)
    Outcome.Failed(start.id, FailureClass.Transient, message)
  }
}

object Expirations {
  private val log = LoggerFactory.getLogger(classOf[Expirations])

  /** The quarantine that a run expires the records of, by the name that its source gives it. */
  private def nameOf(start: RunStart): RelativePath =
    start.expires.map(_.name).getOrElse {
      throw new IllegalArgumentException(s"the run ${start.id} is no expiry: ${start.kind}")
    }

  private def records(count: Long): String = if (count == 1) "1 record" else s"$count records"

  /**
   * What an expiry did in its quarantine.
   *
   * @param looked how the quarantine stood when the run first looked at it
   * @param before the moment before which a record was rejected for it to be deleted, by the
   *   clock of the control plane
   * @param deleted the commits that it made: none, where no record was that old
   */
  final case class Expired(looked: Deletion, before: Instant, deleted: Deleted)

  sealed trait Outcome {
    def run: RunId
  }

  object Outcome {

    /**
     * The run ended well.
     *
     * @param expired what it did; none, where the quarantine is not there yet
     */
    final case class Done(run: RunId, expired: Option[Expired], message: String) extends Outcome

    /**
     * A compaction of the quarantine holds its lease, or a vacuum of it, or another expiry:
     * nothing was done, and the run is recorded.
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

    /** The run failed: as its row says, where it has one. */
    final case class Failed(run: RunId, failure: FailureClass, message: String) extends Outcome
  }
}
