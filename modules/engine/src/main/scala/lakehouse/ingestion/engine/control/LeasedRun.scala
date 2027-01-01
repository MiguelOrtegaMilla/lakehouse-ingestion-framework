package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import io.circe.Json
import lakehouse.ingestion.core.config.{ConfigVersion, RelativePath, SourceId, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.files.{FilePlan, LandedFile}
import lakehouse.ingestion.engine.connector.FileRegistry
import org.slf4j.LoggerFactory

/**
 * A run that holds the lease of its source (ADR-0006): what the engine has in its hands from
 * the moment it may work to the moment it says how it ended.
 *
 * It is made by `LeasedRun.open`, which takes the lease and writes the run in one transaction.
 * From then on the lease is renewed behind it (`LeaseHeartbeat`), and the run asks `verify`
 * before each thing it must not do without its lease.
 *
 * @param epoch the epoch of the lease: what every statement that advances the state of the
 *   source names, so that a run whose lease was taken changes nothing
 * @param tookOver the run whose lease this one took after it expired, if there was one: it is
 *   marked `ABANDONED`, and what it left halfway is this run's to recover
 * @param settling how a transaction that ends the run is settled when it gives no answer
 *   (ADR-0022 §6): `commit`, `abandon`, `reset`, and `finish` of a run that succeeds
 * @param renewedWith what the heartbeat renews with the lease, in one transaction, once the run
 *   says so (`writers`)
 * @param tables the leases of the compaction of the tables that the run was started with,
 *   besides its own, each under its epoch: those of an erasure (ADR-0035), taken with its own
 *   or not at all, renewed with it and given up with it. None, for every other run
 */
final class LeasedRun private (
    database: ControlDatabase,
    val start: RunStart,
    val epoch: Epoch,
    val tookOver: Option[RunId],
    heartbeat: LeaseHeartbeat,
    settling: Settling,
    timing: LeaseTiming,
    renewedWith: AtomicReference[Option[WriterLeases]],
    val tables: Seq[LeasedRun.Table]
) extends AutoCloseable
    with FileRegistry {

  /** Why the lease is lost, if it is. */
  def lost: Option[LeaseLoss] = heartbeat.lost

  /** @throws LeaseLostException if the run has lost its lease, and must stop */
  @throws[LeaseLostException]
  def verify(): Unit = heartbeat.verify()

  /** What to do the moment the lease is lost: stop what the run is in the middle of. */
  def onLost(callback: LeaseLoss => Unit): Unit = heartbeat.onLost(callback)

  /**
   * The leases of the sequences that write what this run compacts, for it to mark and to take
   * (ADR-0033 §1). From here on they are renewed with the lease of the run, by its heartbeat
   * and in one transaction: a run that loses one of them has lost its lease (`lost`, `verify`,
   * `onLost`), and which one it was is theirs to say.
   *
   * @param keys the keys of those leases, in any order
   * @throws java.lang.IllegalStateException if the run has asked for them before: it takes the
   *   leases of its writers once
   */
  def writers(keys: Seq[LeaseKey]): WriterLeases = {
    val leases = new WriterLeases(
      database,
      start,
      epoch,
      timing,
      keys.sortBy(_.value),
      () => {
        heartbeat.taken()
        throw new LeaseLostException(start.leaseKey.value, LeaseLoss.TakenOver)
      }
    )
    if (!renewedWith.compareAndSet(None, Some(leases)))
      throw new IllegalStateException(s"the run ${start.id} has the leases of its writers already")
    leases
  }

  @volatile private var endingStarted = false

  /**
   * Whether the run has started the transaction that ends it: the commit of its batch, the
   * batch given up, the state reset, or how it ended said (`commit`, `abandon`, `reset`,
   * `finish`). Each stops renewing the lease first. From then on the run is not tried again
   * where it is durable (ADR-0022 §4): a transaction whose answer is lost may have been
   * committed, and only what the control plane has says so (§6).
   */
  def ending: Boolean = endingStarted

  @volatile private var learnedOf: LeasedRun.Learned = LeasedRun.Learned.NoneMade

  /**
   * What the transactions that end the run have learned of its row, the last of them: how the
   * row was ended, that the answer ended nothing, or that no answer came. What the line that
   * ends the log of the run says of its row (`RunEnded`).
   */
  def learned: LeasedRun.Learned = learnedOf

  /**
   * `transaction`, a transaction that ends the run as `ends`, with what it learned of the row
   * kept: ended so, where it says it did; `otherwise`, where it says it did not; ended nothing,
   * where it refused with nothing changed (`IllegalStateException`); and no answer, where it
   * gave none that settled it.
   */
  private def ending(ends: RunStatus, otherwise: => LeasedRun.Learned)(
      transaction: => Boolean
  ): Boolean = {
    val done =
      try transaction
      catch {
        case refused: IllegalStateException =>
          learnedOf = LeasedRun.Learned.NotEnded
          throw refused
        case unanswered: Throwable =>
          learnedOf = LeasedRun.Learned.NoAnswer(ends)
          throw unanswered
      }
    learnedOf = if (done) LeasedRun.Learned.Ended(ends) else otherwise
    done
  }

  /** The transaction that ends the run starts: the lease is no longer renewed. */
  private def toEnd(): Unit = {
    endingStarted = true
    heartbeat.close()
  }

  /**
   * `transaction`, settled: when it gives no answer, the row of the run says whether it was
   * committed, and it is made again only if it was not (`Settling`). The run ends as `ends` once
   * it is committed.
   */
  private def settled(ends: RunStatus)(transaction: => Boolean): Boolean =
    settling.settle(ends, standing())(transaction)

  /** How the run stands in the control plane: its own row, read now. */
  @throws[SQLException]
  private def standing(): RunStatus =
    database
      .run(Runs.find(_, start.id))
      .getOrElse(throw new IllegalStateException(s"the run ${start.id} has no row"))
      .status

  /**
   * The batch that a run before this one planned and did not commit, if there is one (ADR-0005
   * §3, step 2). It is this run's to finish: to run again, or only to account for, as the
   * table says (`Recovery`).
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def planned(): Option[PlannedBatch] = holding { connection =>
    val found = Batches.planned(connection, start.txnAppId)
    found.foreach(batch => Runs.took(connection, start.id, batch.id))
    found
  }

  /**
   * Writes the plan of the next batch down, before anything of it is read: the write-ahead
   * step. Whatever happens to this run from here on, the next one finds the plan and reads
   * what it says, no more and no less.
   *
   * @param target the table that the batch is to write its data to: the one that the run that
   *   finishes the batch asks whether it has it
   * @param reprocessOf the batch whose files it reads again, for a run of the kind `reprocess`
   * @param tableAt the version that `target` had, read just before: every commit that a write
   *   of the batch makes comes after it (`PlannedBatch.plannedAtVersion`); none, where there is
   *   no table there yet
   * @param tableHas the number of the last batch of the sequence that `target` has, read just
   *   before; none, where it has none. A table that has a batch after the last that the
   *   control plane knows of the sequence was written under another control plane, or under
   *   this one before it was restored from an earlier copy: the batch that is planned now
   *   would take a number that the table has, which Delta skips the write of without a word,
   *   and whoever finished it would take its rows for written. No plan is written for it
   * @throws LeaseLostException if the lease is another run's by now
   * @throws BatchesNotRememberedException if the table has a batch that the control plane does
   *   not know: nothing was planned
   * @throws java.sql.SQLException with state 23505 if a batch is planned already: it is to be
   *   finished first (`planned`)
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  @throws[BatchesNotRememberedException]
  def plan(
      plan: Json,
      target: TableLocation,
      reprocessOf: Option[BatchSeq] = None,
      tableAt: Option[Long] = None,
      tableHas: Option[Long] = None
  ): PlannedBatch = holding { connection =>
    // Under the lease, and in the transaction of the plan: no other run numbers a batch of
    // the sequence between the look and the plan.
    val known = Batches.last(connection, start.txnAppId)
    tableHas.filter(_ > known.fold(0L)(_.value)).foreach { has =>
      throw new BatchesNotRememberedException(start.txnAppId, known, has)
    }
    val batch = Batches.plan(connection, start, plan, target, reprocessOf, tableAt)
    Runs.took(connection, start.id, batch.id)
    batch
  }

  /**
   * Creates the backfill whose sequence this run acts on, as its first run (ADR-0021 §5.3),
   * unless it is there already: what is there is said, and nothing is written. Under the lease of
   * the backfill, so that two runs of one backfill do not both create it.
   *
   * Its range is the caller's to check against the clock of the source before (`BackfillRange`);
   * whether what is there is what this run was asked for is the caller's to say after.
   *
   * @return the backfill that this run created, or the one that was there
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def backfill(from: Instant, to: Instant, chunk: FiniteDuration): LeasedRun.Backfill =
    holding { connection =>
      val id = start.backfill.getOrElse(
        throw new IllegalArgumentException(s"the run ${start.id} is not of a backfill")
      )
      Backfills.find(connection, start.source, start.layer, id) match {
        case Some(there) => LeasedRun.Backfill.There(there)
        case None =>
          LeasedRun.Backfill.Created(Backfills.create(connection, start, from, to, chunk))
      }
    }

  /**
   * Records the version that the table of this compaction has, the first time that the run looks
   * at it: every commit of the run is after it, and a compaction that comes after one that ended
   * with no commit said looks for its commit from there (`CompactionsFound`).
   *
   * @return the version that the run looks from: `version`, or the one that it had recorded
   *   already
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def lookingFrom(version: Long): Long = holding { connection =>
    Runs.lookedFrom(connection, start.id, version).getOrElse {
      throw new IllegalStateException(
        s"the run ${start.id} holds the lease of ${start.leaseKey}, and is no compaction that " +
          "is running"
      )
    }
  }

  /**
   * The compactions of the table of this one that ended with no commit said, abandoned or
   * failed, having looked at it, and whose commit nobody has looked for yet
   * (`CompactionsFound.unsaid`).
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def unsaid(): Seq[CompactionsFound.Unsaid] =
    holding(CompactionsFound.unsaid(_, start.leaseKey))

  /**
   * Writes what this compaction found, in the log of its table, of one that ended with no commit
   * said: what its commit says, or that it made none. Its to say once its epoch is announced,
   * after which no commit of that run can come.
   *
   * @param lookedFrom the first version of the log that was read for it
   * @return false if it was said already
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def found(of: RunId, compacted: Option[Compaction], lookedFrom: Long): Boolean =
    holding(CompactionsFound.found(_, of, start.id, compacted, lookedFrom))

  /**
   * Records the version that the table of this vacuum has when the run looks at it to vacuum it,
   * the first time: every commit of the run is after it, and a vacuum that comes after one that
   * ended with no end said looks for its commits from there (`VacuumsFound`). From here on the
   * control plane has the run as a vacuum that may have deleted.
   *
   * @return the version that the run looks from: `version`, or the one that it had recorded
   *   already
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def vacuumingFrom(version: Long): Long = holding { connection =>
    Runs.vacuumsFrom(connection, start.id, version).getOrElse {
      throw new IllegalStateException(
        s"the run ${start.id} holds the lease of ${start.leaseKey}, and is no vacuum that is " +
          "running"
      )
    }
  }

  /**
   * The vacuums of the table of this one that ended with no end said, abandoned or failed,
   * having looked at it, and whose commits nobody has looked for yet (`VacuumsFound.unsaid`).
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def unsaidVacuums(): Seq[VacuumsFound.Unsaid] =
    holding(VacuumsFound.unsaid(_, start.leaseKey))

  /**
   * Writes what this vacuum found, in the log of its table, of one that ended with no end said:
   * what its commits say, or that it made none. Its to say once its epoch is announced, after
   * which no commit of that run can come.
   *
   * @param lookedFrom the first version of the log that was read for it
   * @return false if it was said already
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def foundOfAVacuum(of: RunId, vacuumed: Option[Vacuum], lookedFrom: Long): Boolean =
    holding(VacuumsFound.found(_, of, start.id, vacuumed, lookedFrom))

  /**
   * Records how a table stood when this run looked at it to delete rows from it, the first
   * time (ADR-0035): every commit of the run there is after that version, and a run that comes
   * after one that ended without saying what it did looks for its commits from there
   * (`Deletions`). A run that is told a table again keeps what it had.
   *
   * @param deletion the table as it stands, given the clock of the control plane, which is the
   *   one that the expiry of a quarantine says its records are old by
   * @return how the table stood when the run first looked at it
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def deletingFrom(deletion: Instant => Deletion): Deletion = holding { connection =>
    Deletions.looked(connection, start.id, deletion(Deletions.clock(connection))).getOrElse {
      throw new IllegalStateException(
        s"the run ${start.id} holds the lease of ${start.leaseKey}, and is no run that is " +
          "running"
      )
    }
  }

  /**
   * The runs that looked at the table of `lease` to delete rows from it, ended without saying
   * what they did there, abandoned or failed, and whose commits nobody has looked for yet
   * (`Deletions.unsaid`).
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def unsaidDeletions(lease: LeaseKey): Seq[Deletions.Unsaid] =
    holding(Deletions.unsaid(_, lease))

  /**
   * Writes what this run found, in the log of a table that it has looked at to delete from it,
   * of a run that ended without saying what it did there: what its commits say, or that it made
   * none. Its to say once its epoch is announced, after which no commit of that run can come.
   *
   * @param lookedFrom the first version of the log that was read for it
   * @return false if it was said already
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def foundOfADeletion(of: RunId, lease: LeaseKey, deleted: Deleted, lookedFrom: Long): Boolean =
    holding(Deletions.found(_, of, start.id, lease, deleted, lookedFrom))

  /**
   * What an erasure asks of the sequences of its source before it deletes anything (ADR-0035),
   * with the lease of each in its hands: the batches that are planned and not committed, of
   * whatever sequence, and where the sequence of Silver is, as its state says it.
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def sequencesOf(source: SourceId): LeasedRun.Sequences = holding { connection =>
    LeasedRun.Sequences(
      Batches.plannedOf(connection, source),
      SourceStates.find(connection, source, Layer.Silver).flatMap(_.watermark)
    )
  }

  /**
   * The backfills of `sources` that are not complete: those whose sequences may write still.
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def openBackfills(sources: Seq[SourceId]): Seq[BackfillRecord] =
    holding(connection => sources.flatMap(Backfills.open(connection, _)))

  /**
   * The leases of the backfills of `sources` that a run is in flight for, created or not yet.
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def backfillsInFlight(sources: Seq[SourceId]): Seq[LeaseKey] =
    holding(connection => sources.flatMap(Backfills.inFlight(connection, _)))

  /**
   * What keeps this vacuum from deleting, as the control plane has it now (`VacuumGuard`): the
   * horizon of a table that keeps its files for `retention`, and the run in flight that writes
   * the table, in the layer of this run, since before the horizon and `margin`, if there is
   * one: for one of `sources`, or with a batch planned for `table`. One that another run ended
   * counts while it is among `inTurn`.
   *
   * @param table where the table is, as the plan of a batch says it; none, for a quarantine
   * @param inTurn the runs that the coordination store has in turn, as it said before this
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def guarded(
      sources: Seq[SourceId],
      table: Option[String],
      retention: FiniteDuration,
      margin: FiniteDuration,
      inTurn: Seq[VacuumGuard.InTurn]
  ): VacuumGuard.Looked =
    holding(VacuumGuard.look(_, sources, start.layer, table, retention, margin, inTurn))

  /**
   * The files of `directory` with these names that batches of the source have taken: what a
   * file source plans its next batch without (`FilePlanner`).
   */
  @throws[SQLException]
  override def processed(directory: RelativePath, names: Seq[String]): Set[LandedFile] =
    database.run(ProcessedFiles.among(_, start.source, directory, names))

  /**
   * Commits a batch whose data is in its tables (ADR-0005 §3, steps 7 and 8): moves the state
   * of its sequence past it, records the files it took, marks the batch committed with what it
   * wrote, ends the run as succeeded, and gives the lease up. All of it in one transaction, on
   * condition that the lease is still this run's under its epoch, or none of it.
   *
   * The state of the sequence is that of the source, for its regular sequence, and the progress
   * of the backfill, for a chunk of one (ADR-0021 §5.6): a backfill does not touch the state of
   * its source.
   *
   * @param watermark where the next batch starts from; none, for a source that has none. A chunk
   *   of a backfill has one: it is where the next chunk starts
   * @param files the plan of the batch, for a file source: its files are recorded as taken,
   *   unless the batch reads again those of another. It must be the plan that was written down
   *   for the batch
   * @param counts what the run counted, made anew for each time the transaction is made, so
   *   that it has the retries made settling it (`Settling`)
   * @param completes whether the batch is the last chunk of a backfill, which is then complete;
   *   false for the regular sequence, which is never complete
   * @param inputs the versions of Bronze that the batch read, for a batch of Silver: they are
   *   recorded with the batch (`ingestion_batch.input_bronze_versions`)
   * @param sourceClock what the source said the time was before the keys of a reconciliation
   *   were read: recorded with the batch (`ingestion_batch.source_clock`, ADR-0028 §8)
   * @param tableChanges the commits that changed the table of the batch for it and not its rows:
   *   recorded with the batch (`ingestion_batch.table_changes`, discovery §17, P11.4)
   * @return false if the lease is another run's: this process was a zombie, and nothing was
   *   changed. The batch is the other run's to finish, and the data that this one wrote is
   *   in the table once all the same, by the number of the batch
   * @throws java.lang.IllegalStateException if the lease is this run's and the batch cannot be
   *   committed: it is not the planned one, the state is past it, `files` is not its plan, or a
   *   file of it was taken already. Nothing was changed
   * @throws java.lang.Exception a failure that may pass, once the run could not learn within its
   *   budget whether the transaction was committed
   */
  @throws[SQLException]
  def commit(
      batch: BatchId,
      watermark: Option[Json],
      outputs: Seq[BatchOutput],
      counts: => RunCounts = RunCounts.Nothing,
      files: Option[FilePlan] = None,
      completes: Boolean = false,
      inputs: Option[Json] = None,
      sourceClock: Option[Instant] = None,
      tableChanges: Seq[BatchTableChange] = Nil
  ): Boolean = {
    require(batch.app == start.txnAppId, s"the batch $batch is not of ${start.txnAppId}")
    inputs.foreach(Batches.readable("input_bronze_versions", _))
    // Before the lease stops being renewed: a watermark that cannot be stored is a mistake of
    // whoever gave it, and no reason to let the lease go.
    watermark.foreach(Batches.readable("watermark", _))
    require(
      start.backfill.isEmpty || watermark.nonEmpty,
      s"the chunk $batch of a backfill records where the next one starts"
    )
    require(!completes || start.backfill.nonEmpty, "only a backfill is complete")
    toEnd()
    ending(RunStatus.Succeeded, LeasedRun.Learned.NotEnded)(
      settled(RunStatus.Succeeded)(
        database.transaction { connection =>
          Leases.holds(connection, start.leaseKey, start.id, epoch) && {
            // Each says whether it did. One that did not is a state that is not what this run
            // took it for, and the transaction ends with nothing done.
            def must(done: Boolean, what: String): Unit =
              if (!done)
                throw new IllegalStateException(s"the batch $batch was not committed: $what")

            start.backfill match {
              case None =>
                must(
                  SourceStates
                    .advance(connection, start.source, start.layer, watermark, batch.seq, start.id),
                  s"the state of ${start.txnAppId} is at this batch already, or past it"
                )
              case Some(_) =>
                must(
                  Backfills.advance(connection, batch, watermark.get, start.id, completes),
                  s"the backfill ${start.txnAppId} is at this chunk already, past it, or complete"
                )
            }
            files.foreach { plan =>
              // The files that are recorded are those that the batch read: the plan that was
              // written down for it, and not what a caller says it was.
              val written = Batches.planned(connection, start.txnAppId).filter(_.id == batch)
              must(written.nonEmpty, "it is not a planned batch")
              must(
                written.exists(planned => FilePlan.fromJson(planned.plan) == Right(plan)),
                "the files given are not those of its plan"
              )
              // A batch that reads again the files of another records none: that batch took them,
              // and the plan of this one is the record that they were read again (ADR-0021 §4).
              if (written.forall(_.reprocessOf.isEmpty))
                must(
                  ProcessedFiles.record(connection, start.source, batch, plan),
                  "a file of its plan was taken by a batch already"
                )
            }
            must(
              Batches
                .commit(connection, batch, start.id, outputs, inputs, sourceClock, tableChanges),
              "it is not a planned batch"
            )
            must(
              Runs.end(connection, start.id, RunEnd.Succeeded(counts)),
              s"the run ${start.id} is not running"
            )
            must(
              Leases.release(connection, start.leaseKey, start.id, epoch),
              "its lease could not be given up"
            )
            true
          }
        }
      )
    )
  }

  /**
   * Gives a planned batch up, when the source no longer has what its plan names and nothing of
   * the batch is in its tables (ADR-0018): marks the batch abandoned, with who, when and why,
   * ends the run as failed, and gives the lease up. All of it in one transaction, on condition
   * that the lease is still this run's under its epoch, or none of it.
   *
   * The files of the batch are not recorded as taken, the state of the source does not move,
   * and the number of the batch is not used again. The next run finds nothing planned, and
   * plans anew from what the source has by then. Files of its plan that could not be read,
   * under a source that skips them, are recorded as such in the same transaction (`failed`,
   * ADR-0023), and the next plan leaves them out.
   *
   * That nothing of the batch is in its tables is the caller's to ask first, of the table
   * (`TableTransactions`): a batch whose data is written is rolled forward, and never given up.
   *
   * @param reason why, for a person: it is kept with the batch
   * @param detail what of the plan could not be run, in a form of the engine's own
   * @param end how the run ends. A run that was to ingest the batch did not do what it was
   *   asked, and does not succeed; an operator's run that was asked to give it up does
   *   (ADR-0021 §2). It is made anew for each time the transaction is made, as the counts of
   *   `commit` are
   * @param failed the files of its plan that could not be read, each with why, to be recorded
   *   as `FAILED`; none, but for a batch given up for them
   * @return false if the lease is another run's: this process was a zombie, and nothing was
   *   changed. The batch is the other run's, to finish or to give up
   * @throws java.lang.IllegalStateException if the lease is this run's and the batch cannot be
   *   given up: it is not the planned one, or a file said to have failed is not of its plan or
   *   is recorded already. Nothing was changed, and the lease is no longer renewed
   * @throws java.lang.IllegalArgumentException if the reason says nothing, or the detail could
   *   not be stored. Nothing was changed, and the lease is still renewed
   * @throws java.lang.Exception a failure that may pass, once the run could not learn within its
   *   budget whether the transaction was committed
   */
  @throws[SQLException]
  def abandon(
      batch: BatchId,
      reason: String,
      detail: Option[Json],
      end: => RunEnd,
      failed: Seq[ProcessedFiles.FailedFile] = Nil
  ): Boolean = {
    require(batch.app == start.txnAppId, s"the batch $batch is not of ${start.txnAppId}")
    // Before the lease stops being renewed, as the watermark of a commit: what cannot be
    // stored is a mistake of whoever gave it, and no reason to let the lease go.
    Batches.abandonable(reason, detail)
    val ends = end.status
    toEnd()
    ending(ends, LeasedRun.Learned.NotEnded)(settled(ends)(database.transaction { connection =>
      Leases.holds(connection, start.leaseKey, start.id, epoch) && {
        def must(done: Boolean, what: String): Unit =
          if (!done) throw new IllegalStateException(s"the batch $batch was not given up: $what")

        if (failed.nonEmpty) {
          // The files that are recorded are of the plan that was written down for the batch,
          // and not what a caller says it was, as the files that a commit records are.
          val plan = Batches
            .planned(connection, start.txnAppId)
            .filter(_.id == batch)
            .flatMap(planned => FilePlan.fromJson(planned.plan).toOption)
          must(plan.nonEmpty, "it is not a planned batch of files")
          must(
            failed.forall(one => plan.exists(_.files.contains(one.file))),
            "a file said to have failed is not of its plan"
          )
          must(
            ProcessedFiles.fail(connection, start.source, batch, plan.get.directory, failed),
            "a file of its plan was recorded already"
          )
        }
        must(
          Batches.abandon(connection, batch, start.id, reason, detail),
          "it is not a planned batch"
        )
        must(Runs.end(connection, start.id, end), s"the run ${start.id} is not running")
        must(
          Leases.release(connection, start.leaseKey, start.id, epoch),
          "its lease could not be given up"
        )
        true
      }
    }))
  }

  /**
   * Resets the state of the source (ADR-0021 §3): sets its watermark to `watermark`, makes this
   * run the one that last moved it, writes the change to `state_change_log`, ends the run as
   * succeeded, and gives the lease up. All of it in one transaction, on condition that the lease
   * is still this run's under its epoch, or none of it.
   *
   * The last batch committed does not move, and no file taken is forgotten. That no batch is
   * planned is the caller's to have asked, under this lease; it is asked again here, in the
   * transaction, as `finish` asks it.
   *
   * @param before the state that the reset is of, as it was read under this lease
   * @param counts what the run counted: the retries that it made before, if any. Made anew for
   *   each time the transaction is made, as those of `commit` are
   * @param table what the table of the sequence had of it, asked under this lease: written with
   *   the change, and what later runs hold the table to (`StateChanges.TableSeen`)
   * @return false if the lease is another run's: this process was a zombie, and nothing was
   *   changed
   * @throws java.lang.IllegalStateException if the lease is this run's and the state is not
   *   `before`, or a batch is planned. Nothing was changed, and the lease is no longer renewed
   * @throws java.lang.IllegalArgumentException if the watermark could not be stored. Nothing
   *   was changed, and the lease is still renewed
   * @throws java.lang.Exception a failure that may pass, once the run could not learn within its
   *   budget whether the transaction was committed
   */
  @throws[SQLException]
  def reset(
      before: SourceState,
      watermark: Option[Json],
      counts: => RunCounts = RunCounts.Nothing,
      table: Option[StateChanges.TableSeen] = None
  ): Boolean = {
    require(
      before.source == start.source && before.layer == start.layer,
      s"the state of ${before.source}/${before.layer} is not of ${start.leaseKey}"
    )
    watermark.foreach(Batches.readable("watermark", _))
    toEnd()
    ending(RunStatus.Succeeded, LeasedRun.Learned.NotEnded)(
      settled(RunStatus.Succeeded)(
        database.transaction { connection =>
          Leases.holds(connection, start.leaseKey, start.id, epoch) && {
            def must(done: Boolean, what: String): Unit =
              if (!done)
                throw new IllegalStateException(
                  s"the state of ${start.txnAppId} was not reset: $what"
                )

            Batches.planned(connection, start.txnAppId).foreach { batch =>
              must(done = false, s"the batch ${batch.id} is planned")
            }
            must(
              SourceStates.reset(connection, before, watermark, start.id),
              "it is not the state that was read"
            )
            StateChanges.record(
              connection,
              start.id,
              before,
              StateChanges.document(watermark, before.lastCommitted, start.id),
              table
            )
            must(
              Runs.end(connection, start.id, RunEnd.Succeeded(counts)),
              s"the run ${start.id} is not running"
            )
            must(
              Leases.release(connection, start.leaseKey, start.id, epoch),
              "its lease could not be given up"
            )
            true
          }
        }
      )
    )
  }

  /**
   * The batch of the sequence that is planned, if one is, read under the lease and not taken:
   * for an action that looks at it and finishes none (`recover`). A `recover` run takes no
   * batch.
   *
   * @throws LeaseLostException if the lease is another run's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def leftPlanned(): Option[PlannedBatch] = holding(Batches.planned(_, start.txnAppId))

  /**
   * Writes down what a recovery took of the state of its sequence from the table (ADR-0037
   * §9): the state, the floor of the numbers of its batches, the files that the rows of the
   * table name, the planned batch that the table has of another as given up, and what the
   * action did; then ends the run as succeeded, and gives the lease up. All of it in one
   * transaction, on condition that the lease is still this run's under its epoch, or none of
   * it.
   *
   * @param counts what the run counted: the retries that it made before, if any. Made anew for
   *   each time the transaction is made, as those of `commit` are
   * @return false if the lease is another run's: this process was a zombie, and nothing was
   *   changed
   * @throws java.lang.IllegalStateException if the lease is this run's and the control plane
   *   is not as the action read it: the state of the sequence, its backfill, or the batch that
   *   is planned. Nothing was changed, and the lease is no longer renewed
   * @throws java.lang.IllegalArgumentException if the state could not be stored. Nothing was
   *   changed, and the lease is still renewed
   * @throws java.lang.Exception a failure that may pass, once the run could not learn within its
   *   budget whether the transaction was committed
   */
  @throws[SQLException]
  def recover(recovery: LeasedRun.Recovery, counts: => RunCounts = RunCounts.Nothing): Boolean = {
    require(start.kind == RunKind.Recover, s"a ${start.kind} run recovers no state")
    recovery.state.foreach {
      case LeasedRun.Recovery.OfSource(watermark, _) =>
        require(start.backfill.isEmpty, "the state of a source is not that of a backfill")
        watermark.foreach(Batches.readable("watermark", _))
      case of: LeasedRun.Recovery.OfBackfill =>
        require(start.backfill.nonEmpty, "the state of a backfill is of its own sequence")
        Batches.readable("progress of a backfill", of.progress)
    }
    recovery.done.taken.foreach { case (_, state) =>
      Batches.readable("state that was recovered", state)
    }
    toEnd()
    ending(RunStatus.Succeeded, LeasedRun.Learned.NotEnded)(
      settled(RunStatus.Succeeded)(
        database.transaction { connection =>
          Leases.holds(connection, start.leaseKey, start.id, epoch) && {
            def must(done: Boolean, what: String): Unit =
              if (!done)
                throw new IllegalStateException(
                  s"the state of ${start.txnAppId} was not recovered: $what"
                )

            // The batch that is planned is the one that the action found so: the one that it
            // gives up or answers for, if it does either.
            val planned = Batches.planned(connection, start.txnAppId).map(_.id.seq)
            must(
              planned == recovery.planned,
              s"the batch that is planned is ${planned.fold("none")(_.toString)}, and the " +
                s"action found ${recovery.planned.fold("none")(_.toString)}"
            )
            recovery.abandoned.foreach { case (seq, why) =>
              must(
                Batches.abandon(connection, BatchId(start.txnAppId, seq), start.id, why, None),
                s"the batch $seq is not planned"
              )
            }
            recovery.state.foreach {
              case LeasedRun.Recovery.OfSource(watermark, batch) =>
                must(
                  SourceStates.recover(
                    connection,
                    start.source,
                    start.layer,
                    recovery.before,
                    watermark,
                    batch,
                    start.id
                  ),
                  "the state of the source is not the one that was read"
                )
                // A state that there was is changed, and the change is written down as that
                // of a reset is. Where there was none, nothing is changed: the recovery is
                // the first thing that the control plane has of the sequence, and its own
                // row says what it saw of the table (`Recoveries.lastSeen`).
                recovery.before.foreach { before =>
                  val last = Some(before.lastCommitted).filter(_.value > batch.value)
                  StateChanges.record(
                    connection,
                    start.id,
                    before,
                    StateChanges.document(watermark, last.getOrElse(batch), start.id),
                    Some(recovery.done.table)
                  )
                }
              case of: LeasedRun.Recovery.OfBackfill =>
                must(
                  Backfills.recover(
                    connection,
                    start,
                    of.from,
                    of.to,
                    of.chunk,
                    of.progress,
                    of.batch,
                    of.complete
                  ),
                  s"the backfill ${start.txnAppId} is not as it was read"
                )
            }
            val files = ProcessedFiles
              .recover(connection, start.source, start.txnAppId, start.id, recovery.files)
            Recoveries.record(
              connection,
              start.id,
              start.txnAppId,
              recovery.done.copy(abandoned = recovery.abandoned.map(_._1), files = files)
            )
            recovery.found.foreach { found =>
              must(
                SavedStates.record(connection, start.id, found),
                s"the run ${start.id} is not running"
              )
            }
            must(
              Runs.end(connection, start.id, RunEnd.Succeeded(counts)),
              s"the run ${start.id} is not running"
            )
            must(
              Leases.release(connection, start.leaseKey, start.id, epoch),
              "its lease could not be given up"
            )
            true
          }
        }
      )
    )
  }

  /**
   * Runs `body` in a transaction that has the lease locked, and found it to be this run's. What
   * `body` writes is then written by the holder of the lease, whatever happens next.
   */
  private def holding[T](body: Connection => T): T = {
    val done = database.transaction { connection =>
      Option.when(Leases.holds(connection, start.leaseKey, start.id, epoch))(body(connection))
    }
    done.getOrElse {
      heartbeat.taken()
      throw new LeaseLostException(start.leaseKey.value, LeaseLoss.TakenOver)
    }
  }

  /**
   * Ends the run, and gives its lease up, in one transaction. The lease is no longer renewed,
   * whatever the answer.
   *
   * What decides is the database, not what this process believes of its lease: the run is
   * ended only if it is still `RUNNING`, which it is not once another run has taken its lease.
   *
   * A run that ends as succeeded is settled (`Settling`): what it reports depends on whether it
   * did. One that ends as failed is told once, and reports its failure whatever the answer, so
   * a control plane that is away costs it no wait.
   *
   * @param end made anew for each time the transaction is made, as the counts of `commit` are
   * @return false if another run ended this one, as `ABANDONED`: this process was a zombie,
   *   and nothing was changed
   * @throws java.sql.SQLException if the control plane gave no answer to a run that fails: it
   *   may not have been told, or may have been with its answer lost. If it was not, the run
   *   stays `RUNNING` and its lease expires: the next run of the source takes it over
   * @throws java.lang.IllegalStateException if it is to end as succeeded with a batch of its
   *   sequence planned and not committed: the only way past a batch is `commit`. Nothing was
   *   changed, and the lease is no longer renewed. Not for a compaction nor for a vacuum, which
   *   hold the lease of their table and not that of the sequence: the batch is of a run of its
   *   source
   * @throws java.lang.Exception a failure that may pass, once a run that succeeds could not
   *   learn within its budget whether the transaction was committed
   */
  @throws[SQLException]
  def finish(end: => RunEnd): Boolean = finish(end, Nil)

  /**
   * `finish`, of a run that deleted rows (ADR-0035): what it did in each table that it looked
   * at is written in the transaction that ends it, before its end, by the lease of the
   * compaction of the table. A run that ends well says it of every table that it looked at, or
   * the control plane refuses its end.
   */
  @throws[SQLException]
  def finish(end: => RunEnd, deleted: Seq[(LeaseKey, Deleted)]): Boolean = {
    val ends = end.status
    toEnd()
    ending(ends, asItsRowSays()) {
      if (ends == RunStatus.Succeeded) settled(ends)(ended(end, deleted))
      else ended(end, deleted)
    }
  }

  /**
   * How the row of a run that `finish` did not end has ended, read of the row: by the run that
   * took its lease over, as `ABANDONED`, almost always; and as its own transaction left it,
   * where that one was committed with its answer lost and never settled, which the run then
   * does not take for a lease that it lost (''found in review, P11.10 c''). Where the row
   * cannot be read, nothing is learned of it.
   */
  private def asItsRowSays(): LeasedRun.Learned =
    try
      standing() match {
        case RunStatus.Running => LeasedRun.Learned.NotEnded
        case ended => LeasedRun.Learned.Ended(ended)
      }
    catch { case NonFatal(_) => LeasedRun.Learned.NotEnded }

  /** The transaction of `finish`. */
  private def ended(end: RunEnd, deleted: Seq[(LeaseKey, Deleted)]): Boolean =
    database.transaction { connection =>
      // The lease first, as in every transaction that touches both it and the run. A run that
      // takes the lease over locks the lease and then ends this run; this one, ending itself
      // first and giving the lease up after, would wait for it while it waits for this.
      // Those of its tables before it, as the transaction that took them and its renewal lock
      // them: every one is asked, so that every one is locked before the run is ended.
      val ofItsTables =
        tables.map(table => Leases.holds(connection, table.key, start.id, table.epoch))
      val held =
        Leases.holds(connection, start.leaseKey, start.id, epoch) && ofItsTables.forall(identity)
      // A compaction holds the lease of its table, and not that of the sequence that it is seen
      // beside (ADR-0031 §1): a batch that a run of its source has planned there is that run's
      // to commit, and is in the way of no compaction. Nor of a vacuum, which holds that lease
      // too (ADR-0034).
      if (held && end.status == RunStatus.Succeeded && !start.holdsATable)
        Batches.planned(connection, start.txnAppId).foreach { batch =>
          throw new IllegalStateException(
            s"the run ${start.id} cannot end as succeeded: the batch ${batch.id} is planned and " +
              "not committed. A run succeeds past a batch by committing it"
          )
        }
      // What the control plane has of the run on the leases of its writers, where it took
      // any: given up as its attempt ended, and here for what could not be then, or was taken
      // with its answer lost. Before its row, as the run that takes one of them over locks the
      // lease and then ends this run.
      renewedWith.get().foreach(_.letGo(connection))
      // Of a run that is running still: one that another run ended says nothing.
      if (held) deleted.foreach { case (lease, did) =>
        Deletions.said(connection, start.id, lease, did): Unit
      }
      val done = Runs.end(connection, start.id, end)
      // Each on condition that it is the run's still: one that another run took is that run's.
      tables.foreach(table => Leases.release(connection, table.key, start.id, table.epoch): Unit)
      Leases.release(connection, start.leaseKey, start.id, epoch): Unit
      done
    }

  /**
   * Stops renewing the lease, and tells the control plane nothing: what is left of a process
   * that died. The run stays `RUNNING`, and its lease expires.
   */
  override def close(): Unit = heartbeat.close()
}

object LeasedRun {

  /**
   * What a recovery writes down in the control plane (`LeasedRun.recover`).
   *
   * @param done what the action did, as its row says it. How many files were recorded, and
   *   the batch that was given up, are filled in by the transaction
   * @param state the state that the control plane has from here on; none, where the state of
   *   the sequence is not touched: only the floor of its numbers, or a batch that is answered
   *   for
   * @param before the state of the source as the action read it under its lease, for a state
   *   of a source that is set
   * @param abandoned the planned batch that is given up, with why
   * @param planned the batch of the sequence that the action found planned
   * @param files the files that the rows of the table name, to be recorded as taken
   * @param found what the action found saved in the table once it had said its own, to be
   *   written down as a look at the table
   */
  final case class Recovery(
      done: Recoveries.Done,
      state: Option[Recovery.State] = None,
      before: Option[SourceState] = None,
      abandoned: Option[(BatchSeq, String)] = None,
      planned: Option[BatchSeq] = None,
      files: Seq[ProcessedFiles.Named] = Nil,
      found: Option[SavedStates.Found] = None
  ) {
    require(
      (abandoned.map(_._1) ++ done.answered).forall(planned.contains),
      "a batch that is given up or answered for is the one that is planned"
    )
  }

  object Recovery {

    /** The state that a recovery sets. */
    sealed trait State

    /**
     * That of the regular sequence of a source in a layer.
     *
     * @param batch the last batch of the sequence that the table has
     */
    final case class OfSource(watermark: Option[Json], batch: BatchSeq) extends State

    /** That of a backfill: what it is, how far it has read, and whether it is complete. */
    final case class OfBackfill(
        from: Instant,
        to: Instant,
        chunk: FiniteDuration,
        progress: Json,
        batch: BatchSeq,
        complete: Boolean
    ) extends State
  }

  /** What `backfill` found: the backfill that it created, or the one that was there. */
  sealed trait Backfill {
    def record: BackfillRecord
  }

  object Backfill {
    final case class Created(record: BackfillRecord) extends Backfill
    final case class There(record: BackfillRecord) extends Backfill
  }

  private val logger = LoggerFactory.getLogger(classOf[LeasedRun])

  /** What the transactions that end a run have learned of its row (`LeasedRun.learned`). */
  sealed trait Learned

  object Learned {

    /** No transaction that ends the run was made: the run stopped before one. */
    case object NoneMade extends Learned

    /**
     * The row of the run is ended, with this status: by the run, or by another, as `ABANDONED`,
     * which the run reads of its row.
     */
    final case class Ended(status: RunStatus) extends Learned

    /** The transaction answered, and ended nothing: the run did not hold its lease. */
    case object NotEnded extends Learned

    /**
     * The transaction that was to end the run as `ends` gave no answer that settled it: the row
     * may be ended so, or still `RUNNING`, until the run that takes its lease over ends it.
     */
    final case class NoAnswer(ends: RunStatus) extends Learned
  }

  /**
   * The lease was taken, and the run was recorded as `SKIPPED_LOCKED`: nothing was read or
   * written, and it is not a failure (exit code 2).
   *
   * @param holder the run that holds the lease; or, for a lease that nobody holds, the
   *   compaction that waits for it (ADR-0033 §1)
   * @param until when its lease expires, or its mark runs out, unless it is renewed
   * @param awaited whether `holder` is a compaction that waits for the lease, and does not
   *   hold it
   * @param compacts the table that `holder` compacts, where it is a compaction: one that holds
   *   the lease of a sequence that writes what it compacts, or waits for it (ADR-0033 §1), or
   *   that holds the lease of its table
   * @param vacuums the table that `holder` vacuums, where it is a vacuum: it holds the lease of
   *   the compaction of its table, and no other (ADR-0034)
   * @param expires the quarantine that `holder` deletes the old records of, where it is an
   *   expiry: it holds the lease of the compaction of that quarantine, and no other (ADR-0035)
   * @param erases whether `holder` is an erasure, which holds the leases of the sequences that
   *   write the tables that it deletes from, or waits for them, and those of the compaction of
   *   each (ADR-0035)
   * @param lease the lease that `holder` holds, where it is not that of the run itself but
   *   that of the compaction of one of the tables that the run was started with
   */
  final case class Skipped(
      start: RunStart,
      holder: RunId,
      instance: InstanceId,
      until: Instant,
      awaited: Boolean = false,
      compacts: Option[RelativePath] = None,
      vacuums: Option[RelativePath] = None,
      expires: Option[RelativePath] = None,
      erases: Boolean = false,
      lease: Option[LeaseKey] = None
  ) {

    /**
     * What `holder` is, for a run that was skipped for the lease of the compaction of a table:
     * one of the runs that hold that lease, and a compaction where it says nothing else.
     */
    def holderOfTheTable: TableHolder =
      if (vacuums.nonEmpty) TableHolder.Vacuum
      else if (expires.nonEmpty) TableHolder.Expiry
      else if (erases) TableHolder.Erasure
      else TableHolder.Compaction

    /** The lease that the run was skipped for. */
    def busy: LeaseKey = lease.getOrElse(start.leaseKey)
  }

  /**
   * The sequences of a source, for an erasure of it.
   *
   * @param planned the batches of them that are planned and not committed
   * @param silver the state of the sequence of Silver; none, before its first batch and after
   *   a reset
   */
  final case class Sequences(planned: Vector[BatchId], silver: Option[Json])

  /**
   * The lease of the compaction of a table that a run was started with, besides its own.
   *
   * @param tookOver the run that held it and let it expire, if one did: it ended halfway, and
   *   is marked `ABANDONED`
   */
  final case class Table(key: LeaseKey, epoch: Epoch, tookOver: Option[RunId] = None) {
    require(key.ofACompaction, s"$key is the lease of a sequence, and of no table")
  }

  /** What the transaction that starts a run took: its lease, and those of its tables. */
  final private case class Taken(own: Leases.Acquisition.Acquired, tables: Seq[Table])

  /** A run that holds the lease of the compaction of a table, by what it does there. */
  sealed abstract class TableHolder(val named: String)

  object TableHolder {
    case object Compaction extends TableHolder("a compaction")
    case object Vacuum extends TableHolder("a vacuum")

    /** Of the records that a quarantine has kept long enough (ADR-0035). */
    case object Expiry extends TableHolder("an expiry")

    /** Of the rows of the keys that it was given, in the tables of its source (ADR-0035). */
    case object Erasure extends TableHolder("an erasure")
  }

  /**
   * What the transaction that opened `start` did, for whoever did not hear its answer: the run
   * is in the control plane as `written`.
   */
  private def heard(
      connection: Connection,
      start: RunStart,
      written: RunRecord,
      timing: LeaseTiming,
      tables: Seq[LeaseKey]
  ): Either[Skipped, Taken] = {
    def lease = Leases
      .find(connection, start.leaseKey)
      .getOrElse(throw new IllegalStateException(s"the lease ${start.leaseKey} has no row"))
    written.status match {
      case RunStatus.Running =>
        val epoch = written.epoch.getOrElse {
          throw new IllegalStateException(s"the run ${start.id} is running under no epoch")
        }
        // Those of its tables first, as they were taken, under the epoch that each has for
        // the run: one that is another run's by now is a lease that the run has lost.
        val ofItsTables = tables.map { key =>
          val under = Leases
            .find(connection, key)
            .filter(_.holder.exists(_.run == start.id))
            .flatMap(found => Epoch.of(found.epoch).toOption)
            .filter(Leases.renew(connection, key, start.id, _, timing.ttl))
          Table(key, under.getOrElse(throw new LeaseLostException(key.value, LeaseLoss.TakenOver)))
        }
        // Locked, and renewed: the lease is good for its time to live from this asking, which
        // is what the run that is given it counts from.
        if (
          Leases.holds(connection, start.leaseKey, start.id, epoch) &&
          Leases.renew(connection, start.leaseKey, start.id, epoch, timing.ttl)
        ) {
          logger.info(
            s"the run ${start.id} holds the lease of ${start.leaseKey} already: it was given " +
              "it, and the answer was lost"
          )
          val expiresAt = lease.holder.fold(Instant.EPOCH)(_.expiresAt)
          Right(Taken(Leases.Acquisition.Acquired(epoch, expiresAt, tookOver = None), ofItsTables))
        } else throw new LeaseLostException(start.leaseKey.value, LeaseLoss.TakenOver)
      case RunStatus.SkippedLocked =>
        val busyFor = written.skippedFor.getOrElse {
          throw new IllegalStateException(s"the run ${start.id} was skipped for no run")
        }
        val other = Runs
          .find(connection, busyFor)
          .map(_.start)
          .getOrElse(throw new IllegalStateException(s"the run $busyFor has no row"))
        // The lease that it was skipped for: the first of those that it asked for that the
        // other run holds by now, or waits for. None, where that run is gone from them all, and
        // its own then has no row if no run ever took it: a run that is skipped for the lease
        // of a table takes none.
        val asked = (tables.sortBy(_.value) :+ start.leaseKey).flatMap(Leases.find(connection, _))
        val now = asked.find { one =>
          one.holder.exists(_.run == busyFor) || one.awaited.exists(_.run == busyFor)
        }
        // Until when, as the lease says it now; where that run is gone from it, the moment at
        // which this one was skipped.
        val held = now.flatMap(_.holder).filter(_.run == busyFor).map(_.expiresAt)
        val waited = now.flatMap(_.awaited).filter(_.run == busyFor).map(_.until)
        val awaited = held.isEmpty && waited.nonEmpty
        Left(
          Skipped(
            start,
            busyFor,
            other.instance,
            held.orElse(waited).getOrElse(written.startedAt),
            awaited,
            compacts = other.compacts.map(_.name),
            vacuums = other.vacuums.map(_.name),
            expires = other.expires.map(_.name),
            erases = other.kind == RunKind.Erase,
            lease = now.map(_.key).filter(_ != start.leaseKey)
          )
        )
      // Ended by the run that took its lease over, between the two askings.
      case RunStatus.Abandoned =>
        throw new LeaseLostException(start.leaseKey.value, LeaseLoss.TakenOver)
      case other =>
        throw new IllegalStateException(
          s"the run ${start.id} is asked to start, and the control plane has it $other"
        )
    }
  }

  /**
   * Starts a run: stores its configuration, takes the lease of its source and writes the run,
   * `RUNNING` under the epoch of the lease, or `SKIPPED_LOCKED` if another run holds it.
   *
   * The lease and the run are one transaction. So are the lease and the end of the run that
   * held it before and let it expire: no moment has a lease whose holder is not a run that is
   * running.
   *
   * '''Asked again for a run that it wrote, it says what it did.''' The transaction may be
   * committed with its answer lost, and whoever started the run then asks again, with the same
   * run (ADR-0022 §4). The row of the run says what became of it: it holds its lease, which is
   * renewed here, so that what the run counts its lease good by is counted from this asking;
   * it was skipped, and is skipped; or another run took its lease over meanwhile and ended it,
   * and it has lost its lease before it did anything (''found in review, P11.10 c'': made
   * again, the transaction took the lease of its own run for one that another holds).
   *
   * @param config the configuration that `start` names by its hash
   * @param settling how the run settles a transaction that ends it and gives no answer: its
   *   retries, within their budget
   * @param tables the leases of the compaction of the tables that the run is started with,
   *   besides its own: those of the tables that an erasure deletes from (ADR-0035). They are
   *   taken with its own, all or none: where one of them is another run's, or waited for, the
   *   run takes none, its own neither, and is skipped for that run. They are asked for before
   *   its own, in the order of their keys, and locked so by every transaction of the run that
   *   has them and its own, so that no two runs that ask for one table wait for each other
   * @throws LeaseLostException for a run that was opened, with its answer lost, and whose lease
   *   another run took over before it was asked for again
   */
  @throws[SQLException]
  def open(
      database: ControlDatabase,
      start: RunStart,
      config: ConfigVersion,
      timing: LeaseTiming,
      settling: Settling,
      tables: Seq[LeaseKey] = Nil
  ): Either[Skipped, LeasedRun] = {
    require(
      tables.forall(_.ofACompaction) && tables.distinct == tables &&
        !tables.contains(start.leaseKey),
      s"a run is started with the leases of the compaction of other tables than its own, each " +
        s"once: ${tables.mkString(", ")}"
    )
    val inOrder = tables.sortBy(_.value)
    require(
      start.configHash == config.hash,
      "the run names another configuration than the one given"
    )
    // By itself: it is the same whoever stores it, and a run that then does not start leaves
    // nothing wrong behind. Inside the transaction it would make every run wait on the first.
    database.run(ConfigSnapshots.store(_, start.source, config)): Unit

    // Said before the lease is asked for, and not after: a process that has logged nothing yet
    // sets its logging up here, and not on the time of a lease that it already holds.
    logger.info(s"asking for the lease of ${start.leaseKey}, for the run ${start.id}")

    // Before the lease is asked for: what the run counts from runs out before the lease does.
    val askedAt = System.nanoTime()
    val taken = database.transaction { connection =>
      // A run that has a row was opened already, by this very transaction, made before with
      // its answer lost: whoever asks again is told what that one did, and nothing is written.
      Runs.find(connection, start.id) match {
        case Some(written) =>
          // Under the lock of the migrations, as an asking that takes a lease: the lease that
          // the first asking took may have run out since, with nothing then in the way of a
          // migration, and a run goes on by the schemas that its process was built for.
          MigrationLock.enterAgain(connection, start.id)
          heard(connection, start, written, timing, inOrder)
        case None =>
          // What is taken before a lease that is busy is not taken: the leases, and the end of
          // the runs that had let them expire. The migrations are kept out from before it, so
          // that the run that is skipped is written with them kept out still.
          MigrationLock.enter(connection)
          val before = connection.setSavepoint()
          def busy(skipped: Skipped): Left[Skipped, Taken] = {
            connection.rollback(before)
            Runs.skip(connection, start, skipped.holder)
            Left(skipped)
          }
          def of(key: LeaseKey): Option[LeaseKey] = Some(key).filter(_ != start.leaseKey)
          @scala.annotation.tailrec
          def take(left: List[LeaseKey], held: Vector[Table]): Either[Skipped, Taken] = {
            val key = left.headOption.getOrElse(start.leaseKey)
            Leases.acquire(connection, key, start.id, start.instance, timing.ttl) match {
              case acquired: Leases.Acquisition.Acquired =>
                // It held the lease and let it expire: it ended halfway, and said nothing.
                acquired.tookOver.foreach(Runs.abandon(connection, _))
                left match {
                  case _ :: rest =>
                    take(rest, held :+ Table(key, acquired.epoch, acquired.tookOver))
                  case Nil =>
                    Runs.open(connection, start, acquired.epoch)
                    Right(Taken(acquired, held))
                }
              case Leases.Acquisition.Busy(holder, compacts, vacuums, expires, erases) =>
                busy(
                  Skipped(
                    start,
                    holder.run,
                    holder.instance,
                    holder.expiresAt,
                    compacts = compacts,
                    vacuums = vacuums,
                    expires = expires,
                    erases = erases,
                    lease = of(key)
                  )
                )
              case Leases.Acquisition.Awaited(by, instance, compacts, erases) =>
                busy(
                  Skipped(
                    start,
                    by.run,
                    instance,
                    by.until,
                    awaited = true,
                    compacts,
                    erases = erases,
                    lease = of(key)
                  )
                )
            }
          }
          // A backfill is not started while an erasure holds the lease of its source or waits
          // for it: an erasure asks for the leases of the backfills that there are when it
          // comes, and one that started after that would write beside it. The row of that
          // lease is locked from here to the end of the transaction that writes this run: an
          // erasure takes it before, and is found here, or after, and finds this run
          // (ADR-0035).
          val erasure =
            if (start.kind != RunKind.Backfill) None
            else Leases.ofAnErasure(connection, LeaseKey.of(start.source, Layer.Bronze))
          val ofItsSource = Some(LeaseKey.of(start.source, Layer.Bronze))
          erasure match {
            case Some(Leases.Acquisition.Busy(holder, _, _, _, erases)) =>
              busy(
                Skipped(
                  start,
                  holder.run,
                  holder.instance,
                  holder.expiresAt,
                  erases = erases,
                  lease = ofItsSource
                )
              )
            case Some(Leases.Acquisition.Awaited(by, instance, _, erases)) =>
              busy(
                Skipped(
                  start,
                  by.run,
                  instance,
                  by.until,
                  awaited = true,
                  erases = erases,
                  lease = ofItsSource
                )
              )
            case _ => take(inOrder.toList, Vector.empty)
          }
      }
    }

    taken.left.foreach { skipped =>
      // A run that waits for a lease is a compaction, whether or not its table is known, or an
      // erasure.
      val compaction = skipped.compacts
        .map(table => s"a compaction of $table, ")
        .orElse(skipped.vacuums.map(table => s"a vacuum of $table, "))
        .orElse(skipped.expires.map(table => s"an expiry of $table, "))
        .orElse(Option.when(skipped.erases)("an erasure, "))
        .getOrElse(if (skipped.awaited) "a compaction, " else "")
      logger.info(
        s"the lease of ${skipped.busy} is ${if (skipped.awaited) "waited for" else "held"} " +
          s"by ${compaction}the run ${skipped.holder} (${skipped.instance})" +
          s"${if (compaction.isEmpty) "" else ","} until ${skipped.until}, unless it is " +
          s"renewed: the run ${start.id} is skipped"
      )
    }
    taken.map { case Taken(acquired, ofItsTables) =>
      def expired(previous: Option[RunId]): String = previous.fold("")(previous =>
        s"; it expired for the run $previous, which ended halfway and is marked ABANDONED"
      )
      logger.info(
        s"the run ${start.id} holds the lease of ${start.leaseKey} under epoch ${acquired.epoch}" +
          expired(acquired.tookOver)
      )
      ofItsTables.foreach { table =>
        logger.info(
          s"the run ${start.id} holds the lease of ${table.key} under epoch ${table.epoch}" +
            expired(table.tookOver)
        )
      }
      // Those of its tables first, every one, as the transaction that took them locked them.
      def renew(connection: Connection): Boolean = {
        val ofTheTables = ofItsTables.map { table =>
          Leases.renew(connection, table.key, start.id, table.epoch, timing.ttl)
        }
        Leases.renew(connection, start.leaseKey, start.id, acquired.epoch, timing.ttl) &&
        ofTheTables.forall(identity)
      }
      // Nothing more than the lease, for every run but a compaction at its last attempt.
      val renewedWith = new AtomicReference(Option.empty[WriterLeases])
      val heartbeat = new LeaseHeartbeat(
        start.leaseKey.value,
        timing,
        askedAt,
        () =>
          renewedWith.get() match {
            case None => database.run(renew)
            // All of them or none seen renewed: what the run counts its lease good by is one.
            case Some(writers) =>
              writers.unchanged {
                database.transaction(connection => renew(connection) && writers.renew(connection))
              }
          }
      )
      new LeasedRun(
        database,
        start,
        acquired.epoch,
        acquired.tookOver,
        heartbeat,
        settling,
        timing,
        renewedWith,
        ofItsTables
      )
    }
  }
}
