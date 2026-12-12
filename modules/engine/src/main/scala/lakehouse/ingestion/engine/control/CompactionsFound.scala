package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}
import java.util.UUID

import scala.util.Using

import lakehouse.ingestion.core.control.{Compaction, LeaseKey, RunId, RunStatus}

/**
 * What was found of the compactions that ended with no commit said, in the log of their table
 * (discovery §17, P11.8 f; ADR-0033 §6).
 *
 * A compaction that ends well says what it did, as its commit has it. One that does not may
 * have committed all the same, and its row does not say so:
 *
 *  - ''one that died'' says nothing, and the run that takes a lease of its over marks it
 *    `ABANDONED`;
 *  - ''one that failed'' says how it tried, and no commit: its `OPTIMIZE` may have committed
 *    before what failed it, as where the log could not be read after it, or its lease was lost
 *    between its commit and its end.
 *
 * What ended stays as it ended, so neither row is changed, while the commit may be in the table,
 * saying its run. The control plane and a table may not disagree for good about it: a compaction
 * of the table that comes after looks in the log of the table for the commit of each such run,
 * and what it finds is written here, once, in a row of its own (`control.compaction_found`): the
 * commit, or that there is none, with how far back the log was read. A log lets its commits go
 * after a time: a look that could not read every commit after the version that the run looked
 * from, and found none, says that what the run committed is not known.
 *
 * '''Which runs are looked for''': those of the lease of the table that were abandoned, or
 * failed, having looked at the table (`Runs.lookedFrom`), whose row says no commit, and that
 * nobody has looked for yet. One that did not get as far as its table committed nothing, and is
 * not. Whoever abandoned it, a compaction that took the lease of the table over or a run of a
 * source that took the lease of a writer from it (ADR-0033 §1), and however many compactions
 * died after it before they looked: it is found by what the control plane says of it, and not
 * by who took what from whom.
 *
 * '''Who looks''': a compaction that holds the lease of the table, once it has announced its
 * epoch to the LogStore (ADR-0019). No commit of a compaction that held the lease before can
 * come after that, so what the log says of it then is all that it will ever say.
 *
 * Every method runs on the connection it is given, as those of `Runs` do.
 */
object CompactionsFound {

  /**
   * A compaction that ended with no commit said, and may have committed.
   *
   * @param ended how it ended: abandoned, or failed
   * @param from the version that its table had when it first looked at it: its commit, if it
   *   made one, is after it
   */
  final case class Unsaid(run: RunId, ended: RunStatus, from: Long)

  // The runs that may have committed and do not say so: asked for by the same words where they
  // are listed and where one is written of, and by the index of them.
  private val MayHaveCommitted =
    """run.run_kind = 'compact' AND run.status IN ('ABANDONED', 'FAILED')
      |   AND run.compaction_from_version IS NOT NULL
      |   AND (run.compacted -> 'commit') IS NULL""".stripMargin

  /**
   * The compactions under `lease` that ended with no commit said, having looked at their table,
   * and whose commit nobody has looked for yet, the first to run first.
   */
  @throws[SQLException]
  def unsaid(connection: Connection, lease: LeaseKey): Seq[Unsaid] =
    Using.resource(
      connection.prepareStatement(
        s"""SELECT run.run_id, run.status, run.compaction_from_version
           |  FROM control.ingestion_run run
           | WHERE run.compaction_lease_key = ?
           |   AND $MayHaveCommitted
           |   AND NOT EXISTS (
           |       SELECT 1 FROM control.compaction_found found WHERE found.run_id = run.run_id)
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
              row.getLong("compaction_from_version")
            )
          }
          .toVector
      }
    }

  /**
   * Writes what the commit of a compaction that ended with none said says, as `by` found it in
   * the log of its table; or that it made none.
   *
   * @param compacted what its commit says; none, if the log that was read has no commit of it
   * @param lookedFrom the first version of the log that was read. Past the version after the one
   *   that `of` looked at its table from, the log no longer kept the commits between, and none
   *   found says that what it committed is not known, and not that it committed nothing
   * @return false if nothing was written: it is said already, or `of` is no compaction that
   *   ended so
   * @throws java.sql.SQLException with state 23503 if `by` is no compaction of the table of
   *   `of`: the table holds both to one (`found_by_a_compaction_of_the_table`)
   * @throws IllegalArgumentException for what is said to be a commit and has none
   */
  @throws[SQLException]
  def found(
      connection: Connection,
      of: RunId,
      by: RunId,
      compacted: Option[Compaction],
      lookedFrom: Long
  ): Boolean = {
    require(
      compacted.forall(_.commit.nonEmpty),
      s"what the compaction $of is found to have committed says its commit"
    )
    Using.resource(
      connection.prepareStatement(
        s"""INSERT INTO control.compaction_found
           |  (run_id, found_by_run, compacted, looked_from_version, compaction_lease_key)
           |SELECT run.run_id, ?, ?::jsonb, ?, run.compaction_lease_key
           |  FROM control.ingestion_run run
           | WHERE run.run_id = ?
           |   AND $MayHaveCommitted
           |ON CONFLICT (run_id) DO NOTHING""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, by.uuid)
      statement.setString(2, compacted.map(Runs.compacted(_).noSpaces).orNull)
      statement.setLong(3, lookedFrom)
      statement.setObject(4, of.uuid)
      statement.executeUpdate() == 1
    }
  }
}
