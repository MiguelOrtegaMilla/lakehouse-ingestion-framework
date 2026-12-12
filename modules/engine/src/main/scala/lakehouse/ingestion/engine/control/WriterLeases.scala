package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}

import lakehouse.ingestion.core.control.{Epoch, LeaseKey, LeaseTiming, RunId, RunStart}

/**
 * The leases of the sequences that write what a compaction compacts, as its last attempt takes
 * them (ADR-0033 §1): those of the runs of its sources into Silver.
 *
 * '''Marked first, every one, and then taken as they come free''' (`ask`). The marks are set in
 * the order of the keys, each in a transaction of its own, and none is set past a lease that
 * another compaction keeps a mark on: that mark is waited for, and what is waited for is then in
 * one order for every compaction. A lease that is marked is taken the moment whoever holds it
 * gives it up or lets it expire, in whatever order they come: the run that let one expire is
 * ended as abandoned, in the transaction that takes its lease, as `LeasedRun.open` ends it.
 * Nothing waits here: whoever asks decides how often, and for how long.
 *
 * '''Renewed with the lease of the run''', by its heartbeat and in the transaction of its
 * renewal (`LeasedRun.writers`): the leases that it holds, each under its own epoch, and the
 * marks that it still waits with. One that is no longer the run's says that the run has lost
 * its lease, as its own would, and which it was is kept (`lost`).
 *
 * '''Given up together''' (`giveUp`), the leases and the marks, each on condition that it is
 * still the run's: right after the commit of the compaction, or as soon as it gives the attempt
 * up. A compaction that dies gives up nothing, and they run out by themselves.
 *
 * It is used on the thread of the run and on that of its heartbeat. What it has is read and
 * changed under its lock, and so is every transaction that changes a lease or a mark made, so
 * that no renewal looks for a mark that a taking has just turned into a lease, nor for a lease
 * that has just been given up.
 *
 * @param start the run that compacts
 * @param epoch the epoch of the lease of that run, of its table: what its marks are set under
 * @param keys the leases, in the order of their keys
 */
final class WriterLeases private[control] (
    database: ControlDatabase,
    start: RunStart,
    epoch: Epoch,
    timing: LeaseTiming,
    val keys: Seq[LeaseKey]
) {
  import WriterLeases._

  require(keys.nonEmpty, s"the run ${start.id} takes the lease of no writer")
  require(
    keys.forall(!_.ofACompaction) && keys.map(_.value).sorted == keys.map(_.value) &&
      keys.distinct == keys,
    s"the leases of the writers of a table are of sequences, each once, in the order of their " +
      s"keys: ${keys.mkString(", ")}"
  )

  private var marked = Vector.empty[LeaseKey]
  private var held = Vector.empty[Held]
  private var gone = Option.empty[LeaseKey]

  /**
   * Sets the marks that are not set, as far as the first lease that another compaction keeps a
   * mark on, and takes every marked lease that is free.
   *
   * @throws java.sql.SQLException if the control plane could not be asked. What was marked and
   *   taken before stays so, and is asked for no more
   */
  @throws[SQLException]
  def ask(): Progress = synchronized {
    var waiting = Vector.empty[Waiting]
    var kept = Option.empty[Leases.Mark]
    keys.filterNot(key => marked.contains(key) || held.exists(_.key == key)).foreach { key =>
      kept match {
        case Some(_) => waiting :+= Waiting.NotMarked(key)
        case None =>
          database.transaction(Leases.mark(_, key, start.id, epoch, timing.ttl)) match {
            case None => marked :+= key
            case other @ Some(mark) =>
              kept = other
              waiting :+= Waiting.ForAMark(key, mark)
          }
      }
    }

    var taken = Vector.empty[Held]
    marked.foreach { key =>
      val asked = database.transaction { connection =>
        Leases.acquire(connection, key, start.id, start.instance, timing.ttl) match {
          case acquired: Leases.Acquisition.Acquired =>
            // It held the lease and let it expire: it ended halfway, and said nothing.
            acquired.tookOver.foreach(Runs.abandon(connection, _))
            Right(Held(key, acquired.epoch, acquired.tookOver))
          case Leases.Acquisition.Busy(holder) => Left(Waiting.ForItsHolder(key, holder.run))
          // The mark of this run ran out, and another compaction set its own.
          case Leases.Acquisition.Awaited(by, _) => Left(Waiting.ForAMark(key, by))
        }
      }
      asked match {
        case Right(one) =>
          held :+= one
          marked = marked.filterNot(_ == key)
          taken :+= one
        case Left(still) => waiting :+= still
      }
    }
    Progress(taken, held, waiting.sortBy(_.key.value))
  }

  /** The lease, or the mark, that a renewal found to be no longer the run's, if one did. */
  def lost: Option[LeaseKey] = synchronized(gone)

  /**
   * Gives up every lease that the run holds and takes away every mark that it set, in one
   * transaction, each on condition that it is still the run's. Whatever the control plane
   * answers, none of them is renewed from here on: what could not be given up runs out.
   *
   * @throws java.sql.SQLException if the control plane could not be told
   */
  @throws[SQLException]
  def giveUp(): Unit = synchronized {
    val (leases, marks) = (held, marked)
    held = Vector.empty
    marked = Vector.empty
    if (leases.nonEmpty || marks.nonEmpty)
      database.transaction { connection =>
        // In the order of the keys, as every transaction that locks more than one of them.
        keys.foreach { key =>
          leases.find(_.key == key).foreach { one =>
            Leases.release(connection, key, start.id, one.epoch): Unit
          }
          if (marks.contains(key)) Leases.unmark(connection, key, start.id, epoch): Unit
        }
      }
  }

  /**
   * Renews what the run holds and waits with, in the transaction of the renewal of its own
   * lease.
   *
   * @return false if one of them is not the run's any more: the run has lost its lease
   */
  @throws[SQLException]
  private[control] def renew(connection: Connection): Boolean = synchronized {
    val notRenewed = held
      .find(one => !Leases.renew(connection, one.key, start.id, one.epoch, timing.ttl))
      .map(_.key)
      .orElse(
        marked.find(key => !Leases.renewMark(connection, key, start.id, epoch, timing.ttl))
      )
    notRenewed.foreach(key => gone = Some(key))
    notRenewed.isEmpty
  }
}

object WriterLeases {

  /**
   * A lease that the compaction holds.
   *
   * @param epoch the epoch that it holds it under: what it announces, and what its commit is
   *   held to (ADR-0033 §3)
   * @param tookOver the run that held it and let it expire, which the taking ended as abandoned
   */
  final case class Held(key: LeaseKey, epoch: Epoch, tookOver: Option[RunId])

  /** A lease that the compaction does not hold yet, and why. */
  sealed trait Waiting {
    def key: LeaseKey
  }

  object Waiting {

    /** It is marked, and a run holds it: one of the source, in the middle of its batch. */
    final case class ForItsHolder(key: LeaseKey, holder: RunId) extends Waiting

    /** Another compaction keeps a mark on it, which is in force: no mark is set past it. */
    final case class ForAMark(key: LeaseKey, mark: Leases.Mark) extends Waiting

    /** It comes after one that another compaction keeps a mark on, and is not marked yet. */
    final case class NotMarked(key: LeaseKey) extends Waiting
  }

  /**
   * How far a compaction has got with the leases of its writers.
   *
   * @param taken the leases that this asking took
   * @param held every lease that the run holds
   * @param waiting those that it does not, in the order of their keys: none, once it holds all
   */
  final case class Progress(taken: Seq[Held], held: Seq[Held], waiting: Seq[Waiting])
}
