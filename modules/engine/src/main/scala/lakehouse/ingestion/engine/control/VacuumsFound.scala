package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}
import java.util.UUID

import scala.util.Using

import lakehouse.ingestion.core.control.{LeaseKey, RunId, RunStatus, Vacuum}

/**
 * What was found of a vacuum that ended with no end said (ADR-0034), as `CompactionsFound` has
 * what was found of a compaction.
 *
 * A vacuum makes two commits, one before it deletes anything and one after. A run that dies
 * between them, or after them, says nothing: the run that takes its lease over marks it
 * `ABANDONED`. And one that fails says by what horizon it went and no commit, while its `VACUUM`
 * may have made one of them or both before what failed it. What ended stays as it ended, so
 * neither row says what the run deleted, while its commits may be in the table, saying its run.
 *
 * So the next vacuum of the table looks in the log of the table for the commits of each run
 * that ended so, having looked at the table, and writes here what it finds, once. It does it
 * under the lease of the table, as the run that holds it, and after it has announced its epoch
 * to the LogStore (ADR-0019). No commit of a run that held the lease before can come after
 * that, so what the log says of it then is all that it will ever say.
 *
 * Every method runs on the connection it is given, as those of `Runs` do.
 */
object VacuumsFound {

  /**
   * A vacuum that ended with no end said, and may have deleted.
   *
   * @param ended how it ended: abandoned, or failed
   * @param from the version that its table had when it looked at it to vacuum it: its commits,
   *   if it made any, are after it
   */
  final case class Unsaid(run: RunId, ended: RunStatus, from: Long)

  // The runs that may have deleted and do not say so: asked for by the same words where they
  // are listed and where one is written of, and by the index of them.
  private val MayHaveDeleted =
    """run.run_kind = 'vacuum' AND run.status IN ('ABANDONED', 'FAILED')
      |   AND run.vacuum_from_version IS NOT NULL
      |   AND (run.vacuumed -> 'end') IS NULL""".stripMargin

  /**
   * The vacuums under `lease` that ended with no end said, having looked at their table, and
   * whose commits nobody has looked for yet, the first to run first.
   */
  @throws[SQLException]
  def unsaid(connection: Connection, lease: LeaseKey): Seq[Unsaid] =
    Using.resource(
      connection.prepareStatement(
        s"""SELECT run.run_id, run.status, run.vacuum_from_version
           |  FROM control.ingestion_run run
           | WHERE run.vacuum_lease_key = ?
           |   AND $MayHaveDeleted
           |   AND NOT EXISTS (
           |       SELECT 1 FROM control.vacuum_found found WHERE found.run_id = run.run_id)
           | ORDER BY run.lease_epoch, run.started_at""".stripMargin
      )
    ) { statement =>
      statement.setString(1, lease.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            def known[A](column: String, parsed: Either[String, A]): A = parsed.fold(
              reason => throw new IllegalStateException(s"control.ingestion_run.$column $reason"),
              identity
            )
            Unsaid(
              known("run_id", RunId.of(row.getObject("run_id", classOf[UUID]))),
              known("status", RunStatus.parse(row.getString("status"))),
              row.getLong("vacuum_from_version")
            )
          }
          .toVector
      }
    }

  /**
   * Writes what the commits of a vacuum that ended with no end said say, as `by` found them in
   * the log of its table; or that it made none.
   *
   * @param vacuumed what its commits say: that of its start, and that of its end where it made
   *   one. None, if the log that was read has no commit of it
   * @param lookedFrom the first version of the log that was read. Past the version after the one
   *   that `of` looked at its table from, the log no longer kept the commits between, and none
   *   found says that what it deleted is not known, and not that it deleted nothing
   * @return false if nothing was written: it is said already, or `of` is no vacuum that ended so
   * @throws java.sql.SQLException with state 23503 if `by` is no vacuum of the table of `of`:
   *   the table holds both to one (`found_by_a_vacuum_of_the_table`)
   * @throws IllegalArgumentException for what is said to be found and has no commit of a start,
   *   or says a horizon, which no commit says
   */
  @throws[SQLException]
  def found(
      connection: Connection,
      of: RunId,
      by: RunId,
      vacuumed: Option[Vacuum],
      lookedFrom: Long
  ): Boolean = {
    require(
      vacuumed.forall(vacuum => vacuum.start.nonEmpty && vacuum.horizon.isEmpty),
      s"what the vacuum $of is found to have done says the commit of its start, and no horizon"
    )
    Using.resource(
      connection.prepareStatement(
        s"""INSERT INTO control.vacuum_found
           |  (run_id, found_by_run, vacuumed, looked_from_version, vacuum_lease_key)
           |SELECT run.run_id, ?, ?::jsonb, ?, run.vacuum_lease_key
           |  FROM control.ingestion_run run
           | WHERE run.run_id = ?
           |   AND $MayHaveDeleted
           |ON CONFLICT (run_id) DO NOTHING""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, by.uuid)
      statement.setString(2, vacuumed.map(Runs.vacuumed(_).noSpaces).orNull)
      statement.setLong(3, lookedFrom)
      statement.setObject(4, of.uuid)
      statement.executeUpdate() == 1
    }
  }
}
