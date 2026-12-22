package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}
import java.time.{Instant, OffsetDateTime}
import java.time.temporal.ChronoUnit.MILLIS
import java.util.UUID

import scala.concurrent.duration.FiniteDuration
import scala.util.Using

import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{BatchSeq, Layer, LeaseKey, RunId, RunKind}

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
 * '''The sources that write a table are those that the configuration gives it to, and whichever
 * has a batch planned for it.''' The configuration is that of the vacuum, as it is now; a run
 * goes by the one that it started with, which may have given the table to a source that has
 * another now, or that is no longer there. So a run counts as well if the sequence whose lease
 * it holds has a batch that is planned for the table: the plan of a batch says where the batch
 * writes, as the run that planned it had it (`ingestion_batch.target_table`), and it is written
 * before anything of the batch is (ADR-0005), so no run has a file in a table with no batch
 * planned for it. The quarantine of a source is no table of a batch: it is written by the runs
 * of its source alone, by its id, whatever the configuration says.
 *
 * '''A run whose lease ran out counts for as long as it is running.''' Nothing has taken its
 * lease over, so nothing has announced a later epoch, and a process that was stopped for as long
 * as that and goes on commits what it wrote (ADR-0019): a lease that ran out says that a run may
 * be taken over, and not that it is gone. The run of its source that takes the lease over ends
 * it, and so does an action of an operator on its sequence.
 *
 * '''Neither a compaction nor a vacuum is looked for''': the two hold the lease of the table,
 * which the vacuum that asks holds. '''Nor is the expiry of a quarantine''' (ADR-0035): it
 * writes its quarantine and no other table, under the lease of the compaction of the
 * quarantine, which a vacuum of the quarantine holds; and it is no writer of the table of its
 * source, which a vacuum of that table asks for.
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
   * @param planned the batch of its sequence that is planned, whichever run planned it: the one
   *   that it is writing, or that it would be
   * @param byItsBatchAlone whether it counts for that batch alone, which was planned for the
   *   table: its source is none of those that the vacuum was told write it
   */
  final case class InFlight(
      run: RunId,
      source: SourceId,
      kind: RunKind,
      startedAt: Instant,
      lease: LeaseKey,
      leaseRanOut: Boolean,
      planned: Option[BatchSeq] = None,
      byItsBatchAlone: Boolean = false
  ) {

    /** What it has to do with the table. */
    def writes: String = planned match {
      case Some(batch) if byItsBatchAlone =>
        s"writes the table, which its batch $batch was planned for, though the configuration " +
          s"does not give the table to $source now"
      case _ => "writes the table"
    }

    /**
     * What it holds, and how it is ended where it has died, so that a vacuum deletes: by a run
     * of its sequence, which takes its lease over, or by giving its batch up. The commands are
     * said but for where their profile and their sources are.
     */
    def wayOn: String = {
      val (again, ofItsSequence) = lease.sequence match {
        case Some((_, _, Some(backfill))) =>
          (
            s"backfill --source $source --backfill $backfill, with the range that it was " +
              "created with",
            s" --backfill $backfill"
          )
        case Some((_, Layer.Silver, None)) =>
          (s"run --source $source --layer silver", " --layer silver")
        case _ => (s"run --source $source", "")
      }
      val ended = planned match {
        case Some(batch) =>
          s"a run of its sequence ($again), which takes the lease over, ends it and finishes " +
            s"its batch $batch, or by giving that batch up (abandon-batch --source $source " +
            s"--batch $batch --reason <text>$ofItsSequence)"
        case None => s"a run of its sequence ($again), which takes the lease over and ends it"
      }
      if (leaseRanOut)
        s"Its lease, of $lease, ran out, and no run has taken it over: it may have died. It " +
          s"is ended by $ended"
      else
        s"It holds the lease of $lease. If it has died, its lease runs out, and it is ended " +
          s"then by $ended"
    }
  }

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
   * @param sources the sources that write the table, as whoever asks has it
   * @param layer the layer of the table: a run of another layer of a source does not write it
   * @param table where the table is, as the plan of a batch that writes it says it
   *   (`TableLocation.uri`): a run of another source counts if the sequence whose lease it
   *   holds has a batch planned for it. None, for a table that no batch is planned for: a
   *   quarantine
   * @param retention for how long the table keeps a file that it has no longer
   * @param margin how far after the horizon a run may have started, and count
   */
  @throws[SQLException]
  def look(
      connection: Connection,
      sources: Seq[SourceId],
      layer: Layer,
      table: Option[String],
      retention: FiniteDuration,
      margin: FiniteDuration
  ): Looked = {
    require(sources.nonEmpty, "a table is written by one source at the least")
    val among = s"run.source_id IN (${sources.map(_ => "?").mkString(", ")})"
    Using.resource(
      connection.prepareStatement(
        s"""WITH asked AS (SELECT now() - (? * interval '1 millisecond') AS horizon)
           |SELECT asked.horizon, writer.*
           |  FROM asked
           |  LEFT JOIN LATERAL (
           |       SELECT run.run_id, run.source_id, run.run_kind, run.started_at,
           |              held.lease_key, held.expires_at < now() AS ran_out,
           |              planned.batch_seq AS planned, NOT ($among) AS by_its_batch
           |         FROM control.ingestion_run run
           |         JOIN control.source_lease held ON held.holder_run_id = run.run_id
           |         LEFT JOIN control.ingestion_batch planned
           |           ON planned.txn_app_id = held.lease_key AND planned.status = 'PLANNED'
           |        WHERE run.status = 'RUNNING'
           |          AND run.layer = ?
           |          AND ($among OR planned.target_table = ?)
           |          AND run.run_kind NOT IN ('compact', 'vacuum', 'expire', 'erase')
           |          AND run.started_at < asked.horizon + (? * interval '1 millisecond')
           |        ORDER BY run.started_at, run.run_id
           |        LIMIT 1) writer ON true""".stripMargin
      )
    ) { statement =>
      // The sources are given twice: to say whether a run is of one of them, and to find it.
      val given = sources.map(_.value)
      statement.setLong(1, retention.toMillis)
      given.zipWithIndex.foreach { case (source, at) => statement.setString(2 + at, source) }
      statement.setString(2 + given.size, layer.name)
      given.zipWithIndex.foreach { case (source, at) =>
        statement.setString(3 + given.size + at, source)
      }
      // No batch is planned for no table: a comparison with NULL is of no row.
      statement.setString(3 + 2 * given.size, table.orNull)
      statement.setLong(4 + 2 * given.size, margin.toMillis)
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
            row.getBoolean("ran_out"),
            Option(row.getObject("planned", classOf[java.lang.Long])).map { batch =>
              BatchSeq
                .of(batch)
                .fold(
                  reason =>
                    throw new IllegalStateException(s"control.ingestion_batch.batch_seq $reason"),
                  identity
                )
            },
            row.getBoolean("by_its_batch")
          )
        }
        Looked(horizon, inFlight)
      }
    }
  }
}
