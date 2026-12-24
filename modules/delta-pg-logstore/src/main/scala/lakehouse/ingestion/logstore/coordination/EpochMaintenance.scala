package lakehouse.ingestion.logstore.coordination

import java.io.IOException

/**
 * What an application that numbers its writers again asks of the epochs that the store has in
 * force, as the maintenance role (ADR-0036).
 *
 * An epoch in force is never taken away: a writer of before that holds it, or one below it,
 * would be in turn again once the new numbers came to its own. The application raises its own
 * numbers to the epoch in force under each key instead, and goes on from there, so that every
 * writer of before holds an epoch below the one in force for good. It asks which epochs those
 * are, and has what it does recorded.
 */
trait EpochMaintenance {

  /** The epoch in force under each key that the store has one of, in the order of the keys. */
  @throws[IOException]
  def epochs(): Seq[WriterEpoch]

  /**
   * Records, in the maintenance log, that the application numbers the writers of the key of
   * `epoch` from it. It changes nothing of the epochs. To be called before the application
   * changes its numbers, which are not the store's to change: one that then fails has its row,
   * and no change of numbers is without one.
   *
   * @param numberedFrom the number that the application had come to under the key, below
   *   `epoch`
   */
  @throws[IOException]
  def takenUp(epoch: WriterEpoch, numberedFrom: Long, request: MaintenanceRequest): Unit
}
