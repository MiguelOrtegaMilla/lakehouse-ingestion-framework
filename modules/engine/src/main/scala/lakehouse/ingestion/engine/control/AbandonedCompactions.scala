package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}
import java.util.UUID

import scala.util.Using

import lakehouse.ingestion.core.control.{Compaction, LeaseKey, RunId}

/**
 * The compactions that ended halfway, and what each had committed (discovery §17, P11.8 f).
 *
 * A compaction that dies says nothing, and the run that takes its lease over marks it
 * `ABANDONED`: what ended stays as it ended, and so its row says nothing of what it compacted,
 * while its commit may be in the table, saying its run. The control plane and a table may not
 * disagree for good about it: a compaction of the table that comes after looks in the log of the
 * table for the commit of each such run, and what it finds is written here, once, in a row of
 * its own (`control.abandoned_compaction`): the commit, or that there is none.
 *
 * '''Which runs are looked for''': those of the lease of the table that were abandoned having
 * looked at the table (`Runs.lookedFrom`), and that nobody has looked for yet. One that did not
 * get as far as its table committed nothing, and is not. Whoever abandoned it, a compaction that
 * took the lease of the table over or a run of a source that took the lease of a writer from it
 * (ADR-0033 §1), and however many compactions died after it before they looked: it is found by
 * what the control plane says of it, and not by who took what from whom.
 *
 * '''Who looks''': a compaction that holds the lease of the table, once it has announced its
 * epoch to the LogStore (ADR-0019). No commit of a compaction that held the lease before can
 * come after that, so what the log says of it then is all that it will ever say.
 *
 * Every method runs on the connection it is given, as those of `Runs` do.
 */
object AbandonedCompactions {

  /**
   * A compaction that ended halfway and may have committed.
   *
   * @param from the version that its table had when it first looked at it: its commit, if it
   *   made one, is after it
   */
  final case class Unsaid(run: RunId, from: Long)

  /**
   * The compactions under `lease` that were abandoned having looked at their table, and whose
   * commit nobody has looked for yet, the first to run first.
   */
  @throws[SQLException]
  def unsaid(connection: Connection, lease: LeaseKey): Seq[Unsaid] =
    Using.resource(
      connection.prepareStatement(
        """SELECT run.run_id, run.compaction_from_version
          |  FROM control.ingestion_run run
          | WHERE run.compaction_lease_key = ? AND run.status = 'ABANDONED'
          |   AND run.compaction_from_version IS NOT NULL
          |   AND NOT EXISTS (
          |       SELECT 1 FROM control.abandoned_compaction found WHERE found.run_id = run.run_id)
          | ORDER BY run.lease_epoch, run.started_at""".stripMargin
      )
    ) { statement =>
      statement.setString(1, lease.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            val id = RunId
              .of(row.getObject("run_id", classOf[UUID]))
              .fold(
                reason => throw new IllegalStateException(s"control.ingestion_run.run_id $reason"),
                identity
              )
            Unsaid(id, row.getLong("compaction_from_version"))
          }
          .toVector
      }
    }

  /**
   * Writes what the commit of a compaction that was abandoned says, as `by` found it in the log
   * of its table; or that it made none.
   *
   * @param compacted what its commit says; none, if the log has no commit of it
   * @return false if nothing was written: it is said already, or `dead` is no compaction that
   *   was abandoned
   * @throws IllegalArgumentException for what is said to be a commit and has none
   */
  @throws[SQLException]
  def found(
      connection: Connection,
      dead: RunId,
      by: RunId,
      compacted: Option[Compaction]
  ): Boolean = {
    require(
      compacted.forall(_.commit.nonEmpty),
      s"what the compaction $dead is found to have committed says its commit"
    )
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.abandoned_compaction (run_id, found_by_run, compacted)
          |SELECT run.run_id, ?, ?::jsonb
          |  FROM control.ingestion_run run
          | WHERE run.run_id = ? AND run.run_kind = 'compact' AND run.status = 'ABANDONED'
          |ON CONFLICT (run_id) DO NOTHING""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, by.uuid)
      statement.setString(2, compacted.map(Runs.compacted(_).noSpaces).orNull)
      statement.setObject(3, dead.uuid)
      statement.executeUpdate() == 1
    }
  }
}
