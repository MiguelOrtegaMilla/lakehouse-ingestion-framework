package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}
import java.time.{Instant, OffsetDateTime}
import java.util.UUID

import scala.concurrent.duration.FiniteDuration
import scala.util.Using

import lakehouse.ingestion.core.config.RelativePath
import lakehouse.ingestion.core.control.{Epoch, InstanceId, LeaseKey, RunId}

/**
 * The leases of sources (ADR-0006): who may advance the state of a source in a layer, now.
 *
 * A lease is a row. It is taken with a time at which it expires, and renewed by whoever holds
 * it; a holder that dies renews nothing, and its lease is there to be taken when it expires.
 * Every time is the database's: no two instances have to agree on a clock.
 *
 * Each taking counts one more epoch, and what a holder does to its lease it does on condition
 * of its epoch. A holder whose lease was taken by another changes nothing, and is told so.
 *
 * '''A lease may be waited for''' (ADR-0033 §1). The last attempt of a compaction takes the
 * leases of the sequences that write what it compacts, and a chain of runs gives its lease up for
 * milliseconds at a time: so the compaction marks each lease that it waits for (`mark`), and
 * while the mark is in force the lease is busy for every run but the one that set it. A mark is
 * set for the time to live of a lease and renewed with the leases of its compaction; one that is
 * not runs out, and is then anybody's to replace. The run that holds a marked lease is not
 * touched: it renews it and gives it up as it would. No run waits for a lease but a compaction,
 * and no lease is marked but that of a sequence into Silver. Since when a lease has been marked
 * is kept with it, and stays while the compaction that marked it holds it: it is for whoever
 * looks at why a source is skipped, by the views of the control plane, and nothing here reads
 * it.
 *
 * Every method runs on the connection it is given, so that the caller decides what is one
 * transaction: a lease is taken together with the run that takes it (`LeasedRun`).
 */
object Leases {

  /** Who holds a lease, and until when. */
  final case class Holder(run: RunId, instance: InstanceId, acquiredAt: Instant, expiresAt: Instant)

  /**
   * A compaction that waits for a lease.
   *
   * @param run the run that waits
   * @param epoch the epoch of the lease of that run, which is that of the table that it
   *   compacts: what the run renews its mark on condition of
   * @param until when the mark runs out, unless it is renewed
   */
  final case class Mark(run: RunId, epoch: Epoch, until: Instant)

  /**
   * A lease as the database has it.
   *
   * @param epoch how many times it has been taken; 0 for one that never was
   * @param holder none, for one that was released or never taken. A holder is still there after
   *   its lease expired, until another takes it
   * @param awaited the mark of a compaction that waits for it, if it has one. A mark is still
   *   there after it ran out, until another is set or the lease is taken
   */
  final case class Lease(
      key: LeaseKey,
      epoch: Long,
      holder: Option[Holder],
      awaited: Option[Mark] = None
  )

  sealed trait Acquisition

  object Acquisition {

    /**
     * The lease is the run's, under this epoch.
     *
     * @param tookOver the run that held it and let it expire, if one did: it died, or stopped
     *   renewing, and ended halfway
     */
    final case class Acquired(epoch: Epoch, expiresAt: Instant, tookOver: Option[RunId])
        extends Acquisition

    /**
     * Another run holds the lease, and it has not expired. Nothing was changed.
     *
     * @param compacts the table that the holder compacts, by the name that its source gives it,
     *   where the holder is a compaction: one that holds the lease of a sequence that writes
     *   what it compacts (ADR-0033 §1), or that of its table
     * @param vacuums the table that the holder vacuums, by that name, where the holder is a
     *   vacuum: the lease is then that of the compaction of its table, the only one that a
     *   vacuum holds (ADR-0034)
     * @param expires the quarantine that the holder deletes the old records of, by that name,
     *   where the holder is an expiry: the lease is then that of the compaction of that
     *   quarantine, the only one that an expiry holds (ADR-0035)
     * @param erases whether the holder is an erasure, which holds the lease of every sequence
     *   that writes the tables that it deletes from, and that of the compaction of each
     *   (ADR-0035)
     */
    final case class Busy(
        holder: Holder,
        compacts: Option[RelativePath],
        vacuums: Option[RelativePath] = None,
        expires: Option[RelativePath] = None,
        erases: Boolean = false
    ) extends Acquisition

    /**
     * Nobody holds the lease, or who held it let it expire, and a compaction waits for it, or
     * an erasure: it is that run's to take, and busy for every other (ADR-0033 §1). Nothing was
     * changed.
     *
     * @param instance the instance of the run that waits
     * @param compacts the table that the run that waits compacts, by the name that its source
     *   gives it, where it is a compaction
     * @param erases whether the run that waits is an erasure (ADR-0035)
     */
    final case class Awaited(
        by: Mark,
        instance: InstanceId,
        compacts: Option[RelativePath],
        erases: Boolean = false
    ) extends Acquisition
  }

  /**
   * Takes the lease of `key` for `run`, if it is free or has expired, and no other run waits
   * for it with a mark that is in force. A mark of `run` itself, or one that ran out, goes with
   * the taking: a lease is waited for or held, and not both.
   *
   * The row of the lease is locked from the moment it is looked at to the end of the
   * transaction, so of the runs that ask at the same moment one is answered `Acquired`, and
   * the others wait for it and are answered `Busy`.
   *
   * Whether a lease has expired is judged by the time at which the transaction started. A
   * transaction that waited for the row then judges by an earlier time than the real one, and
   * may find busy a lease that has just expired: it errs on the side of not taking it.
   *
   * To be called in a transaction that also writes the run: the holder of a lease is a run that
   * exists when the transaction ends.
   *
   * No lease is taken while the schemas are migrated, nor by a process that was built for
   * another version of them than the one that is there by now (`MigrationLock.enter`).
   *
   * @throws lakehouse.ingestion.engine.failure.RunFailedException for either of the two
   */
  @throws[SQLException]
  def acquire(
      connection: Connection,
      key: LeaseKey,
      run: RunId,
      instance: InstanceId,
      ttl: FiniteDuration
  ): Acquisition = {
    MigrationLock.enter(connection)
    // The row is made the first time a key is asked for, by whoever asks first.
    Using.resource(
      connection.prepareStatement(
        "INSERT INTO control.source_lease (lease_key) VALUES (?) ON CONFLICT (lease_key) DO NOTHING"
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.executeUpdate(): Unit
    }

    val (free, awaited, found) = Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns, (holder_run_id IS NULL OR expires_at < now()) AS free,
           |       ($InForce AND waiting_run_id <> ?) AS awaited
           |  FROM control.source_lease WHERE lease_key = ? FOR UPDATE""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      statement.setString(2, key.value)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next())
          throw new IllegalStateException(s"the lease $key is gone from under its lock")
        (row.getBoolean("free"), row.getBoolean("awaited"), lease(row))
      }
    }

    (found.holder, found.awaited) match {
      case (Some(other), _) if !free =>
        val (compacts, vacuums, expires, erases) = tablesOf(connection, other.run)
        Acquisition.Busy(other, compacts, vacuums, expires, erases)
      case (_, Some(mark)) if awaited =>
        val (compacts, _, _, erases) = tablesOf(connection, mark.run)
        Acquisition.Awaited(mark, instanceOf(connection, mark.run), compacts, erases)
      case (previous, _) =>
        Using.resource(
          connection.prepareStatement(
            """UPDATE control.source_lease
              |   SET holder_run_id = ?, instance_id = ?, epoch = epoch + 1,
              |       acquired_at = now(), expires_at = now() + (? * interval '1 millisecond'),
              |       waiting_run_id = NULL, waiting_epoch = NULL, waiting_until = NULL,
              |       marked_at = CASE WHEN waiting_run_id = ? THEN marked_at END
              | WHERE lease_key = ?
              |RETURNING epoch, expires_at""".stripMargin
          )
        ) { statement =>
          statement.setObject(1, run.uuid)
          statement.setString(2, instance.value)
          statement.setLong(3, ttl.toMillis)
          // Since when it has kept the lease from the runs of its sequence, if it is this run
          // that waited for it: it goes on keeping it from them.
          statement.setObject(4, run.uuid)
          statement.setString(5, key.value)
          Using.resource(statement.executeQuery()) { row =>
            if (!row.next())
              throw new IllegalStateException(s"the lease $key is gone from under its lock")
            Acquisition.Acquired(
              epoch = known(key, "epoch", Epoch.of(row.getLong("epoch"))),
              expiresAt = row.getObject("expires_at", classOf[OffsetDateTime]).toInstant,
              tookOver = previous.map(_.run)
            )
          }
        }
    }
  }

  /**
   * Holds the lease for its time to live again, counted from now, if it is still `run`'s under
   * `epoch`.
   *
   * @return false if it is not: it expired and another run took it, or it was released. The
   *   run that asked is a zombie, and is told so
   */
  @throws[SQLException]
  def renew(
      connection: Connection,
      key: LeaseKey,
      run: RunId,
      epoch: Epoch,
      ttl: FiniteDuration
  ): Boolean =
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.source_lease SET expires_at = now() + (? * interval '1 millisecond')
          | WHERE lease_key = ? AND holder_run_id = ? AND epoch = ?""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, ttl.toMillis)
      statement.setString(2, key.value)
      statement.setObject(3, run.uuid)
      statement.setLong(4, epoch.value)
      statement.executeUpdate() == 1
    }

  /**
   * Whether the lease is `run`'s under `epoch`, with its row locked until the transaction ends.
   *
   * It is how a statement that advances the state of a source is made conditional on the epoch
   * (ADR-0005 §3, step 7): asked first in the transaction, it holds for everything that the
   * transaction then does. A run that would take the lease over waits for the transaction to
   * end, and one that already took it has changed the epoch, so the answer is no.
   *
   * A lease that has expired and that nobody took is still its holder's: what keeps two runs
   * apart is whose the row is, and no time.
   */
  @throws[SQLException]
  def holds(connection: Connection, key: LeaseKey, run: RunId, epoch: Epoch): Boolean =
    Using.resource(
      connection.prepareStatement(
        """SELECT 1 FROM control.source_lease
          | WHERE lease_key = ? AND holder_run_id = ? AND epoch = ? FOR UPDATE""".stripMargin
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.setObject(2, run.uuid)
      statement.setLong(3, epoch.value)
      Using.resource(statement.executeQuery())(_.next())
    }

  /**
   * Gives the lease up, if it is still `run`'s under `epoch`: the next run has it at once, and
   * does not wait for it to expire. Its epoch stays, for the next taking to count from.
   *
   * @return false if it was not this run's to give up, and nothing was changed
   */
  @throws[SQLException]
  def release(connection: Connection, key: LeaseKey, run: RunId, epoch: Epoch): Boolean =
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.source_lease
          |   SET holder_run_id = NULL, instance_id = NULL, acquired_at = NULL, expires_at = NULL,
          |       marked_at = CASE WHEN waiting_run_id IS NOT NULL THEN marked_at END
          | WHERE lease_key = ? AND holder_run_id = ? AND epoch = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.setObject(2, run.uuid)
      statement.setLong(3, epoch.value)
      statement.executeUpdate() == 1
    }

  /**
   * Says that `run` waits for the lease of `key` (ADR-0033 §1), for the time to live of a lease
   * from now: from here on the lease is busy for every other run, and `run` takes it once who
   * holds it gives it up or lets it expire (`acquire`). Unless another run waits for it with a
   * mark that is in force: then nothing is changed, and that mark is to be waited for.
   *
   * To be called in a transaction that the run exists at the end of, as the holder of a lease
   * does.
   *
   * @param epoch the epoch of the lease of `run`: that of the table that it compacts
   * @return the mark of another run that is in force, with nothing changed; none, once the
   *   mark of `run` is set
   */
  @throws[SQLException]
  def mark(
      connection: Connection,
      key: LeaseKey,
      run: RunId,
      epoch: Epoch,
      ttl: FiniteDuration
  ): Option[Mark] = {
    // A sequence that no run has asked for the lease of yet has no row, and is waited for all
    // the same: its first run may ask while the compaction is at its table.
    Using.resource(
      connection.prepareStatement(
        "INSERT INTO control.source_lease (lease_key) VALUES (?) ON CONFLICT (lease_key) DO NOTHING"
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.executeUpdate(): Unit
    }
    val other = Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns, ($InForce AND waiting_run_id <> ?) AS awaited
           |  FROM control.source_lease WHERE lease_key = ? FOR UPDATE""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      statement.setString(2, key.value)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next())
          throw new IllegalStateException(s"the lease $key is gone from under its lock")
        lease(row).awaited.filter(_ => row.getBoolean("awaited"))
      }
    }
    // The source has been paused since the first of the marks that kept it out with no gap:
    // that of a mark in force, which this one replaces, or that of the compaction that holds
    // the lease, which it took as the run that waited for it, kept, and keeps it out with. A
    // compaction that died holding it keeps it until the lease runs out, and this mark waits
    // for that. One that took it with its mark run out, after a run of the source, has kept the
    // source out since it took it (P12.2 c).
    if (other.isEmpty)
      Using.resource(
        connection.prepareStatement(
          s"""UPDATE control.source_lease
             |   SET waiting_run_id = ?, waiting_epoch = ?,
             |       waiting_until = now() + (? * interval '1 millisecond'),
             |       marked_at = CASE WHEN $InForce THEN marked_at
             |                        WHEN $HeldByACompaction THEN coalesce(marked_at, acquired_at)
             |                        ELSE now() END
             | WHERE lease_key = ?""".stripMargin
        )
      ) { statement =>
        statement.setObject(1, run.uuid)
        statement.setLong(2, epoch.value)
        statement.setLong(3, ttl.toMillis)
        statement.setString(4, key.value)
        statement.executeUpdate(): Unit
      }
    other
  }

  /**
   * Holds the mark of `run` on the lease of `key` for the time to live of a lease again, counted
   * from now, if it is in force.
   *
   * @return false if it is not: it ran out, and whether or not another run set its own since,
   *   `run` is no longer the one that the lease is kept for
   */
  @throws[SQLException]
  def renewMark(
      connection: Connection,
      key: LeaseKey,
      run: RunId,
      epoch: Epoch,
      ttl: FiniteDuration
  ): Boolean =
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.source_lease
          |   SET waiting_until = now() + (? * interval '1 millisecond')
          | WHERE lease_key = ? AND waiting_run_id = ? AND waiting_epoch = ?
          |   AND waiting_until >= now()""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, ttl.toMillis)
      statement.setString(2, key.value)
      statement.setObject(3, run.uuid)
      statement.setLong(4, epoch.value)
      statement.executeUpdate() == 1
    }

  /**
   * Gives up the lease of `key` if `run` holds it, under whatever epoch, and takes away the mark
   * of `run` on it if it has one: all that the control plane has of the run on that lease, for
   * a run that may not know all of it. A transaction that took a lease, or set a mark, may have
   * been committed with its answer lost, and then the run has neither the epoch nor the word of
   * it. A run holds a lease once, and waits for it once, so its name is condition enough.
   *
   * Since when the source has been paused goes with the mark, unless a compaction holds the
   * lease: that one goes on keeping the source out, since the same moment (P12.2 c).
   *
   * @return whether it held the lease, and whether it had a mark on it
   */
  @throws[SQLException]
  def letGoOf(connection: Connection, key: LeaseKey, run: RunId): (Boolean, Boolean) = {
    val unmarked = Using.resource(
      connection.prepareStatement(
        s"""UPDATE control.source_lease
           |   SET waiting_run_id = NULL, waiting_epoch = NULL, waiting_until = NULL,
           |       marked_at = CASE WHEN $HeldByACompaction THEN marked_at END
           | WHERE lease_key = ? AND waiting_run_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.setObject(2, run.uuid)
      statement.executeUpdate() == 1
    }
    val released = Using.resource(
      connection.prepareStatement(
        """UPDATE control.source_lease
          |   SET holder_run_id = NULL, instance_id = NULL, acquired_at = NULL, expires_at = NULL,
          |       marked_at = CASE WHEN waiting_run_id IS NOT NULL THEN marked_at END
          | WHERE lease_key = ? AND holder_run_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.setObject(2, run.uuid)
      statement.executeUpdate() == 1
    }
    (released, unmarked)
  }

  /**
   * The erasure that holds the lease of `key`, or waits for it, with the row of the lease
   * locked until the transaction ends, and made if nobody had asked for it: an erasure that
   * takes the lease takes it after this transaction, with what it wrote there to be read, or
   * took it before, and is found here (ADR-0035). Nothing else is changed.
   *
   * @return the lease as busy for the erasure that holds it, or as awaited by the one that
   *   waits for it; none, where no erasure does either
   */
  @throws[SQLException]
  def ofAnErasure(connection: Connection, key: LeaseKey): Option[Acquisition] = {
    MigrationLock.enter(connection)
    Using.resource(
      connection.prepareStatement(
        "INSERT INTO control.source_lease (lease_key) VALUES (?) ON CONFLICT (lease_key) DO NOTHING"
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.executeUpdate(): Unit
    }
    val (held, awaited, found) = Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns, (holder_run_id IS NOT NULL AND expires_at >= now()) AS held,
           |       $InForce AS awaited
           |  FROM control.source_lease WHERE lease_key = ? FOR UPDATE""".stripMargin
      )
    ) { statement =>
      statement.setString(1, key.value)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next())
          throw new IllegalStateException(s"the lease $key is gone from under its lock")
        (row.getBoolean("held"), row.getBoolean("awaited"), lease(row))
      }
    }
    val holder = found.holder.filter(_ => held).flatMap { other =>
      val (compacts, vacuums, expires, erases) = tablesOf(connection, other.run)
      Option.when(erases)(Acquisition.Busy(other, compacts, vacuums, expires, erases))
    }
    holder.orElse(found.awaited.filter(_ => awaited).flatMap { mark =>
      val (compacts, _, _, erases) = tablesOf(connection, mark.run)
      Option.when(erases)(
        Acquisition.Awaited(mark, instanceOf(connection, mark.run), compacts, erases)
      )
    })
  }

  /** What became of a lease whose epoch was to be raised (`raise`). */
  sealed trait Raising

  object Raising {

    /** The epoch of the lease is the one asked for: its next holder takes the one after it. */
    final case class Raised(from: Long) extends Raising

    /** The lease was at the epoch asked for or beyond it, and is as it was. */
    final case class AlreadyThere(at: Long) extends Raising

    /** The lease is held, and has not run out: nothing was changed. */
    final case class Held(by: Holder) extends Raising
  }

  /**
   * Raises the epoch of the lease of `key` to `to`, if it is below it, so that the next run
   * that takes the lease takes an epoch after `to`: what a control plane does about the epochs
   * that the coordination store has in force of another, which it was made anew over
   * (ADR-0036). An epoch is never lowered: a lease at `to` or beyond it is left as it is.
   *
   * Under the lock of the row, as a lease is taken: no run takes the lease between the look and
   * the change. A lease that is held and has not run out is not touched: its holder would lose
   * it at its next renewal, for an epoch that it did not take. One that has run out is: whoever
   * held it holds an epoch below the one that the next holder takes, as it did before.
   *
   * To be called in a transaction, and not while the schemas are migrated (`MigrationLock.enter`).
   *
   * @param record called before the change with the epoch that the lease is at, and once
   *   only if the lease is to be raised: what it throws leaves the lease as it was
   */
  @throws[SQLException]
  def raise(connection: Connection, key: LeaseKey, to: Long)(record: Long => Unit): Raising = {
    require(to >= 1, s"an epoch is 1 or more, not $to")
    MigrationLock.enter(connection)
    // A key that no run of this control plane has asked for the lease of has no row, and is
    // raised all the same: its first run is to take an epoch after those of before.
    Using.resource(
      connection.prepareStatement(
        "INSERT INTO control.source_lease (lease_key) VALUES (?) ON CONFLICT (lease_key) DO NOTHING"
      )
    ) { statement =>
      statement.setString(1, key.value)
      statement.executeUpdate(): Unit
    }
    val (free, found) = Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns, (holder_run_id IS NULL OR expires_at < now()) AS free
           |  FROM control.source_lease WHERE lease_key = ? FOR UPDATE""".stripMargin
      )
    ) { statement =>
      statement.setString(1, key.value)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next())
          throw new IllegalStateException(s"the lease $key is gone from under its lock")
        (row.getBoolean("free"), lease(row))
      }
    }
    found.holder match {
      case Some(holder) if !free => Raising.Held(holder)
      case _ if found.epoch >= to => Raising.AlreadyThere(found.epoch)
      case _ =>
        record(found.epoch)
        // Never down, whatever was read: the greater of the two.
        Using.resource(
          connection.prepareStatement(
            "UPDATE control.source_lease SET epoch = greatest(epoch, ?) WHERE lease_key = ?"
          )
        ) { statement =>
          statement.setLong(1, to)
          statement.setString(2, key.value)
          statement.executeUpdate(): Unit
        }
        Raising.Raised(found.epoch)
    }
  }

  /** The lease of `key`, if it was ever asked for. */
  @throws[SQLException]
  def find(connection: Connection, key: LeaseKey): Option[Lease] =
    Using.resource(
      connection.prepareStatement(s"SELECT $Columns FROM control.source_lease WHERE lease_key = ?")
    ) { statement =>
      statement.setString(1, key.value)
      Using.resource(statement.executeQuery())(row => Option.when(row.next())(lease(row)))
    }

  /**
   * The leases that are held and have not run out, by the clock of the database: those of the
   * runs that are going on, and of the ones that died less than a time to live ago. It is asked
   * by whoever migrates the schema, of one at any version: none, if it has no leases yet.
   */
  @throws[SQLException]
  def live(connection: Connection): Seq[Lease] =
    Using.resource(connection.createStatement()) { statement =>
      val there = Using.resource(
        statement.executeQuery("SELECT to_regclass('control.source_lease') IS NOT NULL")
      )(row => row.next() && row.getBoolean(1))
      if (!there) Nil
      else
        Using.resource(
          // The columns that the table has had since its first version, and so no mark.
          statement.executeQuery(
            s"""SELECT $HeldColumns, NULL::uuid AS waiting_run_id
               |  FROM control.source_lease
               | WHERE holder_run_id IS NOT NULL AND expires_at >= now()
               | ORDER BY lease_key""".stripMargin
          )
        )(rows => Iterator.continually(rows).takeWhile(_.next()).map(lease).toVector)
    }

  private val HeldColumns =
    "lease_key, epoch, holder_run_id, instance_id, acquired_at, expires_at"

  private val Columns = HeldColumns + ", waiting_run_id, waiting_epoch, waiting_until"

  /** Whether a row has a mark that has not run out, by the clock of the database. */
  private val InForce = "(waiting_run_id IS NOT NULL AND waiting_until >= now())"

  /**
   * Whether a row is held, in force, by a compaction: one that has kept the source out since
   * the moment that the row keeps, of its mark or of a mark before it with no gap, or since it
   * took the lease if the row keeps none. A lease that a run of the sequence holds may keep the
   * moment of a mark that ran out, which paused nothing after it.
   */
  private val HeldByACompaction =
    """(holder_run_id IS NOT NULL AND expires_at >= now()
      |  AND EXISTS (SELECT 1 FROM control.ingestion_run r
      |               WHERE r.run_id = source_lease.holder_run_id
      |                 AND r.run_kind = 'compact'))""".stripMargin

  /**
   * The table that a run that holds a lease compacts, if it is a compaction, the table that it
   * vacuums, if it is a vacuum, and the quarantine that it deletes the old records of, if it is
   * an expiry: one of the three at the most, as the table of the runs sees to. And whether it
   * is an erasure, which is of the tables of its source and says none.
   */
  private def tablesOf(
      connection: Connection,
      run: RunId
  ): (Option[RelativePath], Option[RelativePath], Option[RelativePath], Boolean) =
    Using.resource(
      connection.prepareStatement(
        "SELECT compaction_table, vacuum_table, expire_table, run_kind = 'erase' AS erases " +
          "FROM control.ingestion_run WHERE run_id = ?"
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next())
          throw new IllegalStateException(s"the run $run, which a lease is kept for, has no row")
        def table(column: String): Option[RelativePath] =
          Option(row.getString(column)).map { table =>
            RelativePath
              .stored(table)
              .fold(
                reason =>
                  throw new IllegalStateException(
                    s"control.ingestion_run.$column of $run $reason"
                  ),
                identity
              )
          }
        (
          table("compaction_table"),
          table("vacuum_table"),
          table("expire_table"),
          row.getBoolean("erases")
        )
      }
    }

  /** The instance of a run that waits for a lease: a run that exists, as the table sees to. */
  private def instanceOf(connection: Connection, run: RunId): InstanceId =
    Using.resource(
      connection.prepareStatement("SELECT instance_id FROM control.ingestion_run WHERE run_id = ?")
    ) { statement =>
      statement.setObject(1, run.uuid)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next()) throw new IllegalStateException(s"the run $run, which waits, has no row")
        InstanceId
          .parse(row.getString("instance_id"))
          .fold(
            reason =>
              throw new IllegalStateException(s"control.ingestion_run.instance_id of $run $reason"),
            identity
          )
      }
    }

  private def lease(row: java.sql.ResultSet): Lease = {
    val key = LeaseKey
      .parse(row.getString("lease_key"))
      .fold(
        reason => throw new IllegalStateException(s"control.source_lease.lease_key $reason"),
        identity
      )
    def instant(column: String) = row.getObject(column, classOf[OffsetDateTime]).toInstant

    // Held whole or not at all: the table sees to it.
    val holder = Option(row.getObject("holder_run_id", classOf[UUID])).map { run =>
      Holder(
        run = known(key, "holder_run_id", RunId.of(run)),
        instance = known(key, "instance_id", InstanceId.parse(row.getString("instance_id"))),
        acquiredAt = instant("acquired_at"),
        expiresAt = instant("expires_at")
      )
    }
    // Waited for whole or not at all, too.
    val awaited = Option(row.getObject("waiting_run_id", classOf[UUID])).map { run =>
      Mark(
        run = known(key, "waiting_run_id", RunId.of(run)),
        epoch = known(key, "waiting_epoch", Epoch.of(row.getLong("waiting_epoch"))),
        until = instant("waiting_until")
      )
    }
    Lease(key, row.getLong("epoch"), holder, awaited)
  }

  private def known[A](key: LeaseKey, column: String, value: Either[String, A]): A =
    value.fold(
      reason => throw new IllegalStateException(s"control.source_lease.$column of $key $reason"),
      identity
    )
}
