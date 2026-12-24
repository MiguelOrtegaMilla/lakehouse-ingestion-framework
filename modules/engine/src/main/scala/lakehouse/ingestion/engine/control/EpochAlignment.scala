package lakehouse.ingestion.engine.control

import lakehouse.ingestion.core.control.LeaseKey
import lakehouse.ingestion.logstore.coordination.{EpochMaintenance, MaintenanceRequest, WriterEpoch}

/**
 * The epochs of the leases of a control plane, raised to those that the coordination store has
 * in force (ADR-0036).
 *
 * A control plane that is made anew over a coordination store numbers the epochs of its leases
 * from 1, and the store has later ones in force, of the control plane of before: every run is
 * refused (`EpochAnnouncement`), which is fail closed. What mends it takes nothing away from the
 * store. A writer of before that was stopped inside a commit holds an epoch that the store had
 * in force, and one of this control plane that was stopped before it announced its epoch holds
 * one below it: forgetting the epochs would let either write, the first once the new numbers
 * came to its own. Raising the lease keeps both out for good: the next run takes an epoch after
 * every one that the store has seen under the key, and so does every run after it.
 *
 * What it cannot tell is a control plane of before that still gives leases: two that number
 * the writers of the same keys over one store are one writer to it. The one of before is gone,
 * or nothing is run against it, before this is asked for.
 */
object EpochAlignment {

  /** What became of a key that the store has an epoch of. */
  sealed trait Fate

  object Fate {

    /** The lease of the key was at `from`, and is at the epoch in force. */
    final case class Raised(from: Long) extends Fate

    /** The lease was at the epoch in force or beyond it, at `at`: nothing was changed. */
    final case class AlreadyThere(at: Long) extends Fate

    /** The lease is held, and has not run out: nothing was changed. */
    final case class Held(by: Leases.Holder) extends Fate

    /** The key is of no lease of the engine: nothing was changed. */
    final case class OfNoLease(why: String) extends Fate
  }

  /** A key, with the epoch that the store has in force under it. */
  final case class Aligned(inForce: WriterEpoch, fate: Fate)

  /**
   * Raises the lease of each key that the store has an epoch of, where it is below that epoch
   * and nobody holds it.
   *
   * Each key in a transaction of its own of the control plane, under the lock of its lease.
   * The row of the maintenance log of a key is written, in the coordination database, before
   * its lease is raised, and the two are not one transaction: a failure between them leaves a
   * row with no change behind it, and asking again raises the lease and writes another. No
   * lease is raised without its row.
   *
   * @param only the one key to align, or every key that the store has an epoch of
   * @param said called with each key as it is dealt with: what was done before a failure
   * @return each key that was looked at, in the order of the keys: none, if the store has no
   *   epoch of what was asked for
   * @throws java.io.IOException the coordination database could not be asked, or written to
   * @throws java.sql.SQLException the control plane could not
   * @throws lakehouse.ingestion.engine.failure.RunFailedException while the schemas are migrated
   */
  def align(
      database: ControlDatabase,
      store: EpochMaintenance,
      request: MaintenanceRequest,
      only: Option[LeaseKey]
  )(said: Aligned => Unit): Seq[Aligned] =
    store.epochs().filter(epoch => only.forall(_.value == epoch.key)).map { inForce =>
      val fate = LeaseKey.parse(inForce.key) match {
        case Left(why) => Fate.OfNoLease(why)
        case Right(key) =>
          database.transaction { connection =>
            Leases.raise(connection, key, inForce.epoch)(store.takenUp(inForce, _, request))
          } match {
            case Leases.Raising.Raised(from) => Fate.Raised(from)
            case Leases.Raising.AlreadyThere(at) => Fate.AlreadyThere(at)
            case Leases.Raising.Held(by) => Fate.Held(by)
          }
      }
      val aligned = Aligned(inForce, fate)
      said(aligned)
      aligned
    }
}
