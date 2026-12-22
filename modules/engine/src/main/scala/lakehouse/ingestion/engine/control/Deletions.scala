package lakehouse.ingestion.engine.control

import java.sql.{Connection, ResultSet, SQLException, Types}
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.UUID

import scala.util.Using

import lakehouse.ingestion.core.config.RelativePath
import lakehouse.ingestion.core.control.{Deleted, Deletion, LeaseKey, RunId, RunStatus}

/**
 * The tables that a run deletes rows from, and what it did in each (ADR-0035): of an erasure,
 * and of the expiry of a quarantine.
 *
 * A run writes how a table stood when it looked at it, once, under its leases and before it
 * deletes anything there (`looked`), and says the commits that it made there with its end
 * (`said`). A run that dies says nothing, and one that fails may have committed in a table
 * before what failed it, and not know. What ended stays as it ended, while its commits may be in
 * the table, saying its run.
 *
 * So the next run that deletes from the table looks in the log of the table for the commits of
 * each run that ended so (`unsaid`), and writes what it finds, once (`found`). It does it under
 * the lease of the compaction of the table, and after it has announced its epoch to the LogStore
 * (ADR-0019). No commit of a run that held the lease before can come after that, so what the
 * log says of it then is all that it will ever say.
 *
 * No key and no value of a row is written here: how many rows, by which commits, and when.
 *
 * Every method runs on the connection it is given, as those of `Runs` do.
 */
object Deletions {

  /**
   * What is said of what a run did in a table.
   *
   * @param foundBy the run that found it in the log of the table; none where the run that did
   *   it said it, with its end
   * @param lookedFrom the first version of the log that the run that found it read. Past the
   *   version after the one that the run looked at its table from, the log no longer kept the
   *   commits between, and no commit found says that what the run did is not known, and not
   *   that it did nothing
   */
  final case class Said(
      deleted: Deleted,
      foundBy: Option[RunId],
      lookedFrom: Option[Long],
      at: Instant
  )

  /**
   * A table that a run looked at to delete from it, with what is said of what it did there.
   *
   * @param result none where nothing is said yet: the run is running, or it ended without
   *   saying it and no run has deleted from the table since
   */
  final case class Record(deletion: Deletion, lookedAt: Instant, result: Option[Said])

  /**
   * A run that ended without saying what it did in a table that it had looked at.
   *
   * @param ended how it ended: abandoned, or failed
   * @param from the version that the table had when it looked at it: its commits, if it made
   *   any, are after it
   */
  final case class Unsaid(run: RunId, ended: RunStatus, from: Long)

  /**
   * The moment that the control plane says it is: that of the transaction that asks. The
   * expiry of a quarantine says which records are old by it, as a vacuum says its horizon.
   */
  @throws[SQLException]
  def clock(connection: Connection): Instant =
    Using.resource(connection.prepareStatement("SELECT now()")) { statement =>
      Using.resource(statement.executeQuery()) { row =>
        row.next()
        row.getObject(1, classOf[OffsetDateTime]).toInstant
      }
    }

  private val Columns =
    """deletion.table_name, deletion.lease_key, deletion.from_version, deletion.keeps_files_ms,
      |deletion.keeps_log_ms, deletion.deletion_vectors, deletion.rejected_before,
      |deletion.looked_at""".stripMargin

  /**
   * Writes how a table stood when `run` looked at it to delete from it, once, while the run is
   * running. A run that is told a table again, as one that is tried again after an answer that
   * was lost, keeps what it had: a version that moved forward would leave a commit behind it.
   *
   * @return how the table stood when the run first looked at it: `deletion`, or the one that it
   *   had already; none if the run is not `RUNNING`, and nothing was changed
   * @throws java.sql.SQLException with state 23514 if the run is neither an erasure nor an
   *   expiry, if it is an expiry of another table, or if what is said is not what its kind says:
   *   an expiry says before when a record was rejected, and an erasure does not
   */
  @throws[SQLException]
  def looked(connection: Connection, run: RunId, deletion: Deletion): Option[Deletion] = {
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.deletion
          |  (run_id, run_kind, table_name, lease_key, from_version, keeps_files_ms, keeps_log_ms,
          |   deletion_vectors, rejected_before)
          |SELECT run.run_id, run.run_kind, ?, ?, ?, ?, ?, ?, ?
          |  FROM control.ingestion_run run
          | WHERE run.run_id = ? AND run.status = 'RUNNING'
          |ON CONFLICT (run_id, lease_key) DO NOTHING""".stripMargin
      )
    ) { statement =>
      statement.setString(1, deletion.table.value)
      statement.setString(2, deletion.lease.value)
      statement.setLong(3, deletion.from)
      statement.setLong(4, deletion.keepsFilesMillis)
      statement.setLong(5, deletion.keepsLogMillis)
      statement.setBoolean(6, deletion.deletionVectors)
      setInstant(statement, 7, deletion.rejectedBefore)
      statement.setObject(8, run.uuid)
      statement.executeUpdate(): Unit
    }
    Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns
           |  FROM control.deletion deletion
           |  JOIN control.ingestion_run run ON run.run_id = deletion.run_id
           | WHERE deletion.run_id = ? AND deletion.lease_key = ? AND run.status = 'RUNNING'
           |""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      statement.setString(2, deletion.lease.value)
      Using.resource(statement.executeQuery())(rows => Option.when(rows.next())(read(rows)))
    }
  }

  /**
   * Writes what `run` did in a table that it looked at, as the run itself says it: to be called
   * in the transaction that ends the run, before its end. A run that ends well says it of every
   * table that it looked at, and the control plane refuses the end of one that does not.
   *
   * @return false if nothing was written: the run is not `RUNNING`, it did not look at the
   *   table, or it is said already
   * @throws java.sql.SQLException with state 23514 for a commit that is not after the version
   *   that the run looked at the table from
   */
  @throws[SQLException]
  def said(connection: Connection, run: RunId, lease: LeaseKey, deleted: Deleted): Boolean =
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.deletion_result
          |  (run_id, lease_key, from_version, delete_version, rows_deleted, deleted_at,
          |   purge_version, purged_at)
          |SELECT deletion.run_id, deletion.lease_key, deletion.from_version, ?, ?, ?, ?, ?
          |  FROM control.deletion deletion
          |  JOIN control.ingestion_run run ON run.run_id = deletion.run_id
          | WHERE deletion.run_id = ? AND deletion.lease_key = ? AND run.status = 'RUNNING'
          |ON CONFLICT (run_id, lease_key) DO NOTHING""".stripMargin
      )
    ) { statement =>
      setCommits(statement, 1, deleted)
      statement.setObject(6, run.uuid)
      statement.setString(7, lease.value)
      statement.executeUpdate() == 1
    }

  // The runs that looked at a table and ended without saying what they did there: asked for by
  // the same words where they are listed and where one is written of.
  private val EndedUnsaid = "run.status IN ('ABANDONED', 'FAILED')"

  /**
   * The runs that looked at the table of `lease` to delete from it, ended without saying what
   * they did there, and whose commits nobody has looked for yet, the first to run first.
   */
  @throws[SQLException]
  def unsaid(connection: Connection, lease: LeaseKey): Seq[Unsaid] =
    Using.resource(
      connection.prepareStatement(
        s"""SELECT deletion.run_id, run.status, deletion.from_version
           |  FROM control.deletion deletion
           |  JOIN control.ingestion_run run ON run.run_id = deletion.run_id
           | WHERE deletion.lease_key = ?
           |   AND $EndedUnsaid
           |   AND NOT EXISTS (
           |       SELECT 1 FROM control.deletion_result result
           |        WHERE result.run_id = deletion.run_id
           |          AND result.lease_key = deletion.lease_key)
           | ORDER BY deletion.from_version, deletion.looked_at, deletion.run_id""".stripMargin
      )
    ) { statement =>
      statement.setString(1, lease.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            Unsaid(
              known("ingestion_run.run_id", RunId.of(row.getObject("run_id", classOf[UUID]))),
              known("ingestion_run.status", RunStatus.parse(row.getString("status"))),
              row.getLong("from_version")
            )
          }
          .toVector
      }
    }

  /**
   * Writes what the commits of a run that ended without saying what it did in a table say, as
   * `by` found them in the log of the table; or that it made none.
   *
   * @param deleted what its commits say; `Deleted.Nothing`, if the log that was read has no
   *   commit of it
   * @param lookedFrom the first version of the log that was read
   * @return false if nothing was written: it is said already, or `of` is no run that looked at
   *   the table and was abandoned or failed
   * @throws java.sql.SQLException with state 23503 if `by` has not looked at the table to
   *   delete from it: the table holds both to one (`found_by_a_run_that_deletes_from_the_table`);
   *   and with state 23514 if `by` is not running, or for a commit that is not of the log that
   *   was read
   */
  @throws[SQLException]
  def found(
      connection: Connection,
      of: RunId,
      by: RunId,
      lease: LeaseKey,
      deleted: Deleted,
      lookedFrom: Long
  ): Boolean =
    Using.resource(
      connection.prepareStatement(
        s"""INSERT INTO control.deletion_result
           |  (run_id, lease_key, from_version, delete_version, rows_deleted, deleted_at,
           |   purge_version, purged_at, found_by_run, looked_from_version)
           |SELECT deletion.run_id, deletion.lease_key, deletion.from_version, ?, ?, ?, ?, ?, ?, ?
           |  FROM control.deletion deletion
           |  JOIN control.ingestion_run run ON run.run_id = deletion.run_id
           | WHERE deletion.run_id = ? AND deletion.lease_key = ? AND $EndedUnsaid
           |ON CONFLICT (run_id, lease_key) DO NOTHING""".stripMargin
      )
    ) { statement =>
      setCommits(statement, 1, deleted)
      statement.setObject(6, by.uuid)
      statement.setLong(7, lookedFrom)
      statement.setObject(8, of.uuid)
      statement.setString(9, lease.value)
      statement.executeUpdate() == 1
    }

  /** The tables that `run` looked at to delete from them, with what is said of each, by name. */
  @throws[SQLException]
  def of(connection: Connection, run: RunId): Seq[Record] =
    Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns, result.run_id AS said, result.delete_version, result.rows_deleted,
           |       result.deleted_at, result.purge_version, result.purged_at, result.found_by_run,
           |       result.looked_from_version, result.recorded_at
           |  FROM control.deletion deletion
           |  LEFT JOIN control.deletion_result result
           |    ON result.run_id = deletion.run_id AND result.lease_key = deletion.lease_key
           | WHERE deletion.run_id = ?
           | ORDER BY deletion.table_name, deletion.lease_key""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            val result = Option(row.getObject("said", classOf[UUID])).map { _ =>
              Said(
                Deleted(
                  long(row, "delete_version").map { version =>
                    Deleted
                      .Delete(version, row.getLong("rows_deleted"), instant(row, "deleted_at").get)
                  },
                  long(row, "purge_version").map(Deleted.Purge(_, instant(row, "purged_at").get))
                ),
                foundBy = Option(row.getObject("found_by_run", classOf[UUID])).map { uuid =>
                  known("deletion_result.found_by_run", RunId.of(uuid))
                },
                lookedFrom = long(row, "looked_from_version"),
                at = instant(row, "recorded_at").get
              )
            }
            Record(read(row), instant(row, "looked_at").get, result)
          }
          .toVector
      }
    }

  private def read(row: ResultSet): Deletion =
    Deletion(
      table = known("deletion.table_name", RelativePath.stored(row.getString("table_name"))),
      lease = known("deletion.lease_key", LeaseKey.parse(row.getString("lease_key"))),
      from = row.getLong("from_version"),
      keepsFilesMillis = row.getLong("keeps_files_ms"),
      keepsLogMillis = row.getLong("keeps_log_ms"),
      deletionVectors = row.getBoolean("deletion_vectors"),
      rejectedBefore = instant(row, "rejected_before")
    )

  /** The five values of the commits of a run in a table, from the parameter `first` on. */
  private def setCommits(
      statement: java.sql.PreparedStatement,
      first: Int,
      deleted: Deleted
  ): Unit = {
    setLong(statement, first, deleted.delete.map(_.version))
    setLong(statement, first + 1, deleted.delete.map(_.rows))
    setInstant(statement, first + 2, deleted.delete.map(_.at))
    setLong(statement, first + 3, deleted.purge.map(_.version))
    setInstant(statement, first + 4, deleted.purge.map(_.at))
  }

  private def setLong(
      statement: java.sql.PreparedStatement,
      index: Int,
      value: Option[Long]
  ): Unit =
    value.fold(statement.setNull(index, Types.BIGINT))(statement.setLong(index, _))

  private def setInstant(
      statement: java.sql.PreparedStatement,
      index: Int,
      value: Option[Instant]
  ): Unit =
    value.fold(statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE)) { instant =>
      statement.setObject(index, OffsetDateTime.ofInstant(instant, ZoneOffset.UTC))
    }

  private def long(row: ResultSet, column: String): Option[Long] = {
    val value = row.getLong(column)
    Option.unless(row.wasNull())(value)
  }

  private def instant(row: ResultSet, column: String): Option[Instant] =
    Option(row.getObject(column, classOf[OffsetDateTime])).map(_.toInstant)

  // What the database holds was written through the model and is held to it by its
  // constraints: a value that the model does not know is said, and not read as something else.
  private def known[A](column: String, parsed: Either[String, A]): A =
    parsed.fold(reason => throw new IllegalStateException(s"control.$column $reason"), identity)
}
