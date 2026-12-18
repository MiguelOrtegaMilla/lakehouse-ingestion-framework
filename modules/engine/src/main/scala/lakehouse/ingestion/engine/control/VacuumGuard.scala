package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}
import java.time.{Instant, OffsetDateTime}
import java.time.temporal.ChronoUnit.MILLIS
import java.util.UUID

import scala.concurrent.duration.FiniteDuration
import scala.util.Using

import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{Layer, LeaseKey, RunId, RunKind}

/**
 * What keeps a vacuum from deleting the file of a write that has not committed yet (ADR-0034).
 *
 * A `VACUUM` deletes a file that no commit of its table names once the file is older than the
 * table keeps a file that it has no longer (`DeltaVacuumContractSpec`). The file of a write in
 * course is such a file until its commit, so a write that takes longer than that has it deleted,
 * commits all the same, and leaves a table that names a file that is not there. With the week
 * that a table keeps its files for unless it says otherwise, no write does; a table that says
 * an hour is another matter.
 *
 * So a vacuum looks here, before it deletes anything, for the '''runs in flight that write its
 * table''': those of the sources that write it, in its layer, of whatever sequence, the regular
 * one and those of backfills, that the control plane has as running. One that '''started before
 * the horizon''', the moment from which the table keeps its files, may have written a file that
 * is older than that, and the vacuum deletes nothing while it is there. A run writes a file
 * only after it started, so the file of one that started after the horizon is younger than it.
 *
 * '''A run whose lease ran out counts for as long as it is running.''' Nothing has taken its
 * lease over, so nothing has announced a later epoch, and a process that was stopped for as long
 * as that and goes on commits what it wrote (ADR-0019): a lease that ran out says that a run may
 * be taken over, and not that it is gone. The run of its source that takes the lease over ends
 * it, and so does an action of an operator on its sequence.
 *
 * '''Neither a compaction nor a vacuum is looked for''': the two hold the lease of the table,
 * which the vacuum that asks holds.
 *
 * '''All of it is by the clock of the control plane''', which says when a run started. The
 * `VACUUM` goes by the clock of its process and by the time that the storage gives a file, and
 * it reads its clock after this is asked: so a run counts if it started before the horizon and
 * a margin (`Profile.Vacuum`), which is what the three clocks and that delay are taken to
 * differ by.
 */
object VacuumGuard {

  /**
   * A run in flight that keeps a vacuum from deleting.
   *
   * @param lease the lease that it holds: that of its sequence
   * @param leaseRanOut whether its lease ran out, with no run taking it over: it may have died
   */
  final case class InFlight(
      run: RunId,
      source: SourceId,
      kind: RunKind,
      startedAt: Instant,
      lease: LeaseKey,
      leaseRanOut: Boolean
  )

  /**
   * What the control plane said.
   *
   * @param horizon the moment from which the table keeps its files, by the clock of the control
   *   plane, to the millisecond: its time when it was asked, less the time that the table
   *   keeps a file for
   * @param inFlight the run that keeps the vacuum from deleting: of those that do, the one that
   *   started first
   */
  final case class Looked(horizon: Instant, inFlight: Option[InFlight])

  /**
   * @param sources the sources that write the table
   * @param layer the layer of the table: a run of another layer of a source does not write it
   * @param retention for how long the table keeps a file that it has no longer
   * @param margin how far after the horizon a run may have started, and count
   */
  @throws[SQLException]
  def look(
      connection: Connection,
      sources: Seq[SourceId],
      layer: Layer,
      retention: FiniteDuration,
      margin: FiniteDuration
  ): Looked = {
    require(sources.nonEmpty, "a table is written by one source at the least")
    Using.resource(
      connection.prepareStatement(
        s"""WITH asked AS (SELECT now() - (? * interval '1 millisecond') AS horizon)
           |SELECT asked.horizon, writer.*
           |  FROM asked
           |  LEFT JOIN LATERAL (
           |       SELECT run.run_id, run.source_id, run.run_kind, run.started_at,
           |              held.lease_key, held.expires_at < now() AS ran_out
           |         FROM control.ingestion_run run
           |         JOIN control.source_lease held ON held.holder_run_id = run.run_id
           |        WHERE run.status = 'RUNNING'
           |          AND run.layer = ?
           |          AND run.source_id IN (${sources.map(_ => "?").mkString(", ")})
           |          AND run.run_kind NOT IN ('compact', 'vacuum')
           |          AND run.started_at < asked.horizon + (? * interval '1 millisecond')
           |        ORDER BY run.started_at, run.run_id
           |        LIMIT 1) writer ON true""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, retention.toMillis)
      statement.setString(2, layer.name)
      sources.zipWithIndex.foreach { case (source, at) =>
        statement.setString(3 + at, source.value)
      }
      statement.setLong(3 + sources.size, margin.toMillis)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next()) throw new IllegalStateException("the control plane said no horizon")
        def known[A](column: String, parsed: Either[String, A]): A = parsed.fold(
          reason => throw new IllegalStateException(s"control.ingestion_run.$column $reason"),
          identity
        )
        // To the millisecond, as a run says it.
        val horizon =
          row.getObject("horizon", classOf[OffsetDateTime]).toInstant.truncatedTo(MILLIS)
        val inFlight = Option(row.getObject("run_id", classOf[UUID])).map { run =>
          InFlight(
            known("run_id", RunId.of(run)),
            known("source_id", SourceId.parse(row.getString("source_id"))),
            known("run_kind", RunKind.parse(row.getString("run_kind"))),
            row.getObject("started_at", classOf[OffsetDateTime]).toInstant,
            known("lease_key", LeaseKey.parse(row.getString("lease_key"))),
            row.getBoolean("ran_out")
          )
        }
        Looked(horizon, inFlight)
      }
    }
  }
}
