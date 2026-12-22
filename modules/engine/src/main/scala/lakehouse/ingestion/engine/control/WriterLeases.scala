package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}

import lakehouse.ingestion.core.control.{Epoch, LeaseKey, LeaseTiming, RunId, RunStart}

/**
 * The leases of the sequences that write what a compaction compacts, as its last attempt takes
 * them (ADR-0033 §1): those of the runs of its sources into Silver. And those of the sequences
 * that write the tables that an erasure deletes from, as it takes them before it deletes
 * anything (ADR-0035): every other sequence of its source, and those of the other sources of
 * its tables, into Bronze, of their backfills and into Silver.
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
 * the run's: right after the commit of the compaction, or as soon as it gives the attempt up,
 * and again with the end of the run, for what could not be given up then. By what the control
 * plane has of the run, and not by what this knows of. A compaction that dies gives up
 * nothing, and they run out by themselves.
 *
 * It is used on the thread of the run and on that of its heartbeat. What it has is read and
 * changed under its lock, and so is every transaction that changes a lease or a mark made, so
 * that no renewal looks for a mark that a taking has just turned into a lease, nor for a lease
 * that has just been given up. The lock is taken before any row is: by `ask`, and by the
 * heartbeat (`unchanged`), which both lock the row of the lease of the run first.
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
    val keys: Seq[LeaseKey],
    lostItsOwn: () => Nothing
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
  private var gone = Option.empty[Lost]

  /**
   * Sets the marks that are not set, as far as the first lease that another compaction keeps a
   * mark on, and takes every marked lease that is free.
   *
   * Each transaction asks first whether the lease of the run is still its own, of the table
   * that it compacts, with its row locked (ADR-0006): a run whose lease was taken over, and
   * that does not know it yet, marks and takes nothing, and is told.
   *
   * @throws java.sql.SQLException if the control plane could not be asked. What was marked and
   *   taken before stays so, and is asked for no more; and so does what a transaction marked or
   *   took with its answer lost, which `giveUp` gives up all the same
   * @throws LeaseLostException if the lease of the run is another's by now
   */
  @throws[SQLException]
  @throws[LeaseLostException]
  def ask(): Progress = synchronized {
    var waiting = Vector.empty[Waiting]
    var kept = Option.empty[Leases.Mark]
    keys.filterNot(key => marked.contains(key) || held.exists(_.key == key)).foreach { key =>
      kept match {
        case Some(_) => waiting :+= Waiting.NotMarked(key)
        case None =>
          holding(Leases.mark(_, key, start.id, epoch, timing.ttl)) match {
            case None => marked :+= key
            case other @ Some(mark) =>
              kept = other
              waiting :+= Waiting.ForAMark(key, mark)
          }
      }
    }

    var taken = Vector.empty[Held]
    marked.foreach { key =>
      val asked = holding { connection =>
        Leases.acquire(connection, key, start.id, start.instance, timing.ttl) match {
          case acquired: Leases.Acquisition.Acquired =>
            // It held the lease and let it expire: it ended halfway, and said nothing.
            acquired.tookOver.foreach(Runs.abandon(connection, _))
            Right(Held(key, acquired.epoch, acquired.tookOver))
          case busy: Leases.Acquisition.Busy => Left(Waiting.ForItsHolder(key, busy.holder.run))
          // The mark of this run ran out, and another run set its own.
          case awaited: Leases.Acquisition.Awaited => Left(Waiting.ForAMark(key, awaited.by))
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

  /**
   * `body`, in a transaction that has the lease of the run locked, and found it to be the
   * run's: of its table first, and then of a writer, as its renewal locks them.
   */
  private def holding[T](body: Connection => T): T =
    database
      .transaction { connection =>
        Option.when(Leases.holds(connection, start.leaseKey, start.id, epoch))(body(connection))
      }
      .getOrElse(lostItsOwn())

  /** The lease, or the mark, that a renewal found to be no longer the run's, if one did. */
  def lost: Option[Lost] = synchronized(gone)

  /**
   * Gives up every lease of a writer that the run holds and takes away every mark that it set,
   * in one transaction: by what the control plane has of the run on each of its keys, and not
   * by what this knows of, since a lease may have been taken, or a mark set, by a transaction
   * whose answer was lost (''found in review, P11.10 c''). Whatever the control plane answers,
   * none of them is renewed from here on: what could not be given up is given up with the end
   * of the run (`LeasedRun.finish`), or runs out.
   *
   * @throws java.sql.SQLException if the control plane could not be told
   */
  @throws[SQLException]
  def giveUp(): Unit = synchronized {
    held = Vector.empty
    marked = Vector.empty
    database.transaction(letGo)
  }

  /**
   * Gives up and unmarks, on a connection of whoever ends the run: every key, in their order.
   * A renewal locks those that the run holds in the order in which it took them, and then those
   * that it marks (`renew`): no other compaction of the table runs meanwhile, which its lease
   * keeps out (ADR-0033, As built P11.10).
   */
  @throws[SQLException]
  private[control] def letGo(connection: Connection): Unit =
    keys.foreach(key => Leases.letGoOf(connection, key, start.id): Unit)

  /**
   * `body`, with nothing of this changed meanwhile: what the heartbeat renews the leases in,
   * so that it takes this before the row of the lease of the run, as `ask` does, and neither
   * waits for the other with what the other waits for in its hands.
   */
  private[control] def unchanged[T](body: => T): T = synchronized(body)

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
      .map(one => Lost(one.key, ofAMark = false))
      .orElse(
        marked
          .find(key => !Leases.renewMark(connection, key, start.id, epoch, timing.ttl))
          .map(Lost(_, ofAMark = true))
      )
    notRenewed.foreach(one => gone = Some(one))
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

  /**
   * What a renewal found to be no longer the run's.
   *
   * @param ofAMark whether it is a mark that the run waited with, which ran out before it was
   *   renewed: nobody holds anything of the run then. Otherwise it is a lease that it held,
   *   which another run took once it had run out
   */
  final case class Lost(key: LeaseKey, ofAMark: Boolean)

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
