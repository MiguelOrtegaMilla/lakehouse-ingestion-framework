package lakehouse.ingestion.engine

import java.io.IOException

import lakehouse.ingestion.core.control.RunStart
import lakehouse.ingestion.engine.control.VacuumGuard
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.WriterEpochs
import lakehouse.ingestion.logstore.coordination.{
  CoordinationSchemaException,
  EpochInForce,
  WriterEpoch
}
import org.apache.hadoop.conf.Configuration

/**
 * Says to the LogStore that the epoch of a run is the one in force for its lease (ADR-0019), for
 * every run that holds a lease: one that ingests, and an operator's (ADR-0021 §1). Once it has, a
 * commit of a run under an earlier epoch is in its table, where the run finds it, or will never
 * be.
 *
 * A later epoch in force has one of two authors. A run of this control plane that took the lease
 * over: it ended this run, as `ABANDONED`, in the transaction that took the lease. Or another
 * control plane, whose epochs the coordination store remembers, as it does when this one was
 * made anew over it (ADR-0019): then the lease is still this run's, nobody ended it, and every
 * run of the source will be told the same until an operator raises the epoch of its lease to
 * the one in force (ADR-0036; `control.EpochAlignment`). The control
 * plane tells the two apart: the run asks it to record that it failed for good, with the message
 * that this gives. Taken over, the run was ended already, and it has lost its lease (3); not
 * taken over, the run is recorded as failed, its lease is given up, and it reports a failure that
 * running again does not mend (4).
 *
 * A compaction announces the epoch of its own lease, of its table, and, at its last attempt, that
 * of each lease of a writer that it takes (ADR-0033 §1): under the key of that lease, as the run
 * of the source that takes it would, so that a run that lost it to the compaction commits nothing
 * after. A vacuum announces the epoch of its own lease, which is that of the compaction of its
 * table (ADR-0034): the one that lost it, a compaction or a vacuum, commits nothing after.
 */
private[engine] object EpochAnnouncement {

  /**
   * The runs that the coordination store has in turn: each the one that announced the epoch in
   * force of a lease, which the store takes a commit of, whatever the control plane says of the
   * run. For a vacuum, which asks who may commit a file yet (`VacuumGuard`), before it asks the
   * control plane. An epoch that was announced before the store kept who announces one is of
   * no run, and no commit is taken under it.
   *
   * @throws RunFailedException a transient failure, if the coordination store did not answer;
   *   a permanent one, if its schema is not at the version that this process was built for
   */
  def inTurn(hadoop: Configuration): Seq[VacuumGuard.InTurn] = {
    val read =
      "the runs that are in turn were not read from the coordination store, and nothing was deleted"
    try
      WriterEpochs.inForce(hadoop).toSeq.sortBy(_._1).collect {
        case (key, EpochInForce(epoch, Some(by))) => VacuumGuard.InTurn(by, key, epoch)
      }
    catch {
      // As an announcement that finds another version: a later one is mended by no migration.
      case schema: CoordinationSchemaException =>
        throw RunFailedException.permanent(
          s"$read: ${schema.getMessage.stripSuffix(".")}" +
            (if (schema.state == CoordinationSchemaException.State.Newer) ""
             else s". ${Failures.MigrateIt}"),
          schema
        )
      case e: IOException => throw RunFailedException.transient(s"$read: ${e.getMessage}", e)
    }
  }

  /**
   * @param turn the epoch of a lease that the run holds, under the key of that lease: its own,
   *   or that of a writer of the table that it compacts
   * @param ofAWriter whether the lease is of a writer of the table that the run compacts, and
   *   not its own
   * @return why the run cannot go on, if a later epoch is in force: what it is to fail for good
   *   with, unless the control plane says that it was ended already
   * @throws RunFailedException a transient failure, if the coordination store could not be told;
   *   a permanent one, if its schema is not at the version that this process was built for
   */
  def announce(
      hadoop: Configuration,
      start: RunStart,
      turn: WriterEpoch,
      ofAWriter: Boolean = false
  ): Either[String, Unit] = {
    require(
      ofAWriter || turn.key == start.leaseKey.value,
      s"the run ${start.id} announces the epoch of its lease, ${start.leaseKey}, not $turn"
    )
    val inForce =
      try WriterEpochs.announce(hadoop, turn, start.id.uuid)
      catch {
        // The store reads the version of its schema with each announcement (ADR-0036, As built
        // P12.8), and found another than the one of this process. Running again as this process
        // does not mend it. A version that is later is of a migration that was applied while
        // the process went on; what is said of the others is what the store says of them.
        case schema: CoordinationSchemaException =>
          val said = schema.getMessage.stripSuffix(".")
          throw RunFailedException.permanent(
            s"the epoch of the lease of ${turn.key} was not announced to the coordination " +
              "store, and the run did nothing after that: " +
              (if (schema.state == CoordinationSchemaException.State.Newer)
                 s"the schema of the store was migrated while this process went on: $said"
               else s"$said. ${Failures.MigrateIt}"),
            schema
          )
        case e: IOException =>
          throw RunFailedException.transient(
            s"the epoch of the lease of ${turn.key} could not be announced to the " +
              s"coordination store, and this attempt read and wrote nothing: ${e.getMessage}",
            e
          )
      }
    if (inForce.isOf(turn, start.id.uuid)) Right(())
    else if (inForce.epoch == turn.epoch)
      // The number of this run, and of another writer: no control plane numbers two runs alike.
      Left(
        s"the coordination store has the epoch ${inForce.epoch} in force for ${turn.key}, as " +
          "the epoch of another writer (" +
          inForce.announcedBy.fold("which announced it before the store kept who announces one")(
            by => s"the run $by, which announced it"
          ) + "), and this run holds its lease under the same number: the store has an " +
          "epoch that this control plane did not give, as it does when this one was made " +
          "anew over it, or restored from an earlier copy. An epoch is of the run that " +
          "announced it, and this run commits nothing under it (ADR-0036). The lease is at " +
          "the epoch in force by now, so nothing is left to raise: the next " +
          s"${nextOf(start, ofAWriter)} takes the epoch after it. This attempt read and wrote nothing"
      )
    else
      Left(
        s"the coordination store has the epoch ${inForce.epoch} in force for ${turn.key}, and " +
          s"this run holds its lease under ${turn.epoch}, which no run of this control plane " +
          "gave up to a later one: the store remembers the epochs of another control plane, " +
          s"as it does when this one was made anew over it. Every ${refusedOf(start, ofAWriter)} " +
          "is refused until an operator raises the epoch of its lease to the one in force, " +
          "with the maintenance role (ADR-0036): lakehouse-ingestion maintain-table " +
          s"align-epochs --key ${turn.key} --profile <file> --password <reference> --reason " +
          "<text>, or with --all in place of --key for every key that the store has an epoch " +
          "of. This attempt read and wrote nothing"
      )
  }

  private def nextOf(start: RunStart, ofAWriter: Boolean): String =
    if (ofAWriter || start.holdsATable) "run that takes that lease" else "run of the source"

  private def refusedOf(start: RunStart, ofAWriter: Boolean): String =
    if (ofAWriter) "run of that sequence, and every compaction that takes its lease,"
    else if (start.holdsATable) "compaction of the table, and every vacuum of it,"
    else "run of the source"
}
