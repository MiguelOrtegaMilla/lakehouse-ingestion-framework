package lakehouse.ingestion.engine.control

import java.sql.{Connection, ResultSet, SQLException}
import java.time.{Instant, OffsetDateTime}
import java.util.UUID

import scala.concurrent.duration._
import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control._

/**
 * The backfills of the control plane (`control.backfill`, ADR-0021 §5): what each reads, fixed
 * when it is created, and how far it has read.
 *
 * A backfill is created by a run of its sequence, under its lease, and moved by the commit of
 * each chunk, in the transaction of the commit (`LeasedRun`). The database holds what it can of
 * it by itself: its range and its chunk are written once, a run of another sequence neither
 * creates it nor moves it, and one that is complete does not change.
 *
 * The moments of its range reach the database as text in UTC and are made times there, exactly:
 * a number of microseconds since the epoch would pass through a `double precision`, which does
 * not hold the years of a range to the microsecond. A chunk is a number of milliseconds, as a
 * duration of a configuration is.
 */
object Backfills {

  private val Columns =
    """source_id, layer, backfill_id, range_from, range_to,
      |(extract(epoch FROM chunk) * 1000)::bigint AS chunk_ms, created_by_run, created_at,
      |progress::text AS progress, last_committed_batch_seq, updated_by_run, updated_at,
      |completed_at""".stripMargin

  /**
   * The backfills of a source that are not complete, of whatever layer, in the order of their
   * ids: those whose sequences may write to the table of the source still, which is what an
   * erasure asks, to hold the lease of each (ADR-0035).
   */
  @throws[SQLException]
  def open(connection: Connection, source: SourceId): Vector[BackfillRecord] =
    Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns FROM control.backfill
           | WHERE source_id = ? AND completed_at IS NULL
           | ORDER BY layer, backfill_id""".stripMargin
      )
    ) { statement =>
      statement.setString(1, source.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(record).toVector
      }
    }

  /**
   * Every backfill of a source, complete or not, of whatever layer, in the order of their ids:
   * the sequences of the source besides its regular ones, which is what `save-state` asks, to
   * save the state of each (ADR-0037 §2).
   */
  @throws[SQLException]
  def of(connection: Connection, source: SourceId): Vector[BackfillRecord] =
    Using.resource(
      connection.prepareStatement(
        s"SELECT $Columns FROM control.backfill WHERE source_id = ? ORDER BY layer, backfill_id"
      )
    ) { statement =>
      statement.setString(1, source.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(record).toVector
      }
    }

  /**
   * The leases of the backfills of a source that a run is in flight for, by what the control
   * plane has of its runs: a run of a backfill holds the lease of its sequence from before the
   * backfill is created, and one that is new is in `open` only once its first run has created
   * it. An erasure asks for both (ADR-0035).
   */
  @throws[SQLException]
  def inFlight(connection: Connection, source: SourceId): Vector[LeaseKey] =
    Using.resource(
      connection.prepareStatement(
        """SELECT DISTINCT txn_app_id FROM control.ingestion_run
          | WHERE source_id = ? AND run_kind = 'backfill' AND status = 'RUNNING'
          | ORDER BY txn_app_id""".stripMargin
      )
    ) { statement =>
      statement.setString(1, source.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            val sequence = row.getString("txn_app_id")
            // The lease of a sequence is named as the sequence is.
            LeaseKey
              .parse(sequence)
              .fold(
                reason =>
                  throw new IllegalStateException(
                    s"control.ingestion_run.txn_app_id of a backfill of $source $reason"
                  ),
                identity
              )
          }
          .toVector
      }
    }

  /** The backfill of a source in a layer by its id, if there is one. */
  @throws[SQLException]
  def find(
      connection: Connection,
      source: SourceId,
      layer: Layer,
      id: BackfillId
  ): Option[BackfillRecord] =
    Using.resource(
      connection.prepareStatement(
        s"SELECT $Columns FROM control.backfill WHERE source_id = ? AND layer = ? AND backfill_id = ?"
      )
    ) { statement =>
      statement.setString(1, source.value)
      statement.setString(2, layer.name)
      statement.setString(3, id.value)
      Using.resource(statement.executeQuery())(row => Option.when(row.next())(record(row)))
    }

  /**
   * Creates the backfill whose sequence `start` acts on, as `start` is the run that creates it.
   * Its range is not checked here, but for what the database refuses: that is the caller's,
   * which has the clock of the source (`BackfillRange`).
   *
   * @throws IllegalArgumentException if `start` is not a run of a backfill, or the chunk is no
   *   stretch of whole milliseconds
   * @throws java.sql.SQLException if the backfill is there already, or the database refuses it
   */
  @throws[SQLException]
  def create(
      connection: Connection,
      start: RunStart,
      from: Instant,
      to: Instant,
      chunk: FiniteDuration
  ): BackfillRecord = {
    require(start.kind == RunKind.Backfill, s"a backfill is created by a run of a backfill")
    val id = start.backfill.getOrElse(
      throw new IllegalArgumentException("a backfill is created by a run of its own sequence")
    )
    require(
      chunk.toNanos > 0 && chunk.toNanos % 1000000 == 0,
      s"a chunk of $chunk is no stretch of whole milliseconds"
    )
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.backfill
          |  (source_id, layer, backfill_id, range_from, range_to, chunk, created_by_run)
          |VALUES (?, ?, ?, ?::timestamptz, ?::timestamptz, ? * interval '1 millisecond', ?)
          |RETURNING created_at""".stripMargin
      )
    ) { statement =>
      statement.setString(1, start.source.value)
      statement.setString(2, start.layer.name)
      statement.setString(3, id.value)
      statement.setString(4, from.toString)
      statement.setString(5, to.toString)
      statement.setLong(6, chunk.toMillis)
      statement.setObject(7, start.id.uuid)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next())
          throw new IllegalStateException(s"no backfill was written for ${start.txnAppId}")
        BackfillRecord(
          start.source,
          start.layer,
          id,
          from,
          to,
          chunk,
          start.id,
          row.getObject("created_at", classOf[OffsetDateTime]).toInstant,
          progress = None,
          completedAt = None
        )
      }
    }
  }

  /**
   * Moves the progress of a backfill to the watermark that the commit of its chunk `batch`
   * records, and marks it complete if that chunk is its last. It is one statement of the
   * transaction of the commit.
   *
   * @return false if the backfill is past this chunk already, at it, or complete: the progress
   *   is not what the run that commits took it for, and nothing was written
   */
  @throws[SQLException]
  def advance(
      connection: Connection,
      batch: BatchId,
      watermark: Json,
      run: RunId,
      completes: Boolean
  ): Boolean = {
    Batches.readable("progress of a backfill", watermark)
    Using.resource(
      connection.prepareStatement(
        """UPDATE control.backfill
          |   SET progress = ?::jsonb, last_committed_batch_seq = ?, updated_by_run = ?,
          |       updated_at = now(), completed_at = CASE WHEN ? THEN now() END
          | WHERE txn_app_id = ? AND completed_at IS NULL
          |   AND (last_committed_batch_seq IS NULL OR last_committed_batch_seq < ?)""".stripMargin
      )
    ) { statement =>
      statement.setString(1, watermark.noSpaces)
      statement.setLong(2, batch.seq.value)
      statement.setObject(3, run.uuid)
      statement.setBoolean(4, completes)
      statement.setString(5, batch.app.value)
      statement.setLong(6, batch.seq.value)
      statement.executeUpdate() == 1
    }
  }

  /**
   * Makes a backfill again in a control plane that does not have it, or moves the one that it
   * has to where its table has it, as the state that a recovery took from the table says it
   * (ADR-0037 §9): its range and its chunk as they were fixed when it was created, how far it
   * has read, and whether it has read its range whole. The run of the recovery stands for
   * the one that created it, and for the one that moved it.
   *
   * @param start the run of the recovery, of the sequence of the backfill
   * @param progress where its next chunk starts, as its last chunk in the table says
   * @param batch that chunk, by its number
   * @param complete whether that chunk ended its range
   * @return false if the control plane has the backfill otherwise than the table says it
   *   and did not move: past that chunk, complete where the table is not, or with another
   *   range or chunk. True where it has it exactly so already, with nothing changed: a
   *   recovery that takes over what the table has saved of a backfill that it knows
   */
  @throws[SQLException]
  def recover(
      connection: Connection,
      start: RunStart,
      from: Instant,
      to: Instant,
      chunk: FiniteDuration,
      progress: Json,
      batch: BatchSeq,
      complete: Boolean
  ): Boolean = {
    require(start.kind == RunKind.Recover, "a backfill is made again by a run of a recovery")
    val id = start.backfill.getOrElse(
      throw new IllegalArgumentException("a backfill is made again by a run of its own sequence")
    )
    require(
      chunk.toNanos > 0 && chunk.toNanos % 1000000 == 0,
      s"a chunk of $chunk is no stretch of whole milliseconds"
    )
    Batches.readable("progress of a backfill", progress)
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.backfill AS backfill
          |  (source_id, layer, backfill_id, range_from, range_to, chunk, created_by_run,
          |   progress, last_committed_batch_seq, updated_by_run, updated_at, completed_at)
          |VALUES (?, ?, ?, ?::timestamptz, ?::timestamptz, ? * interval '1 millisecond', ?,
          |        ?::jsonb, ?, ?, now(), CASE WHEN ? THEN now() END)
          |ON CONFLICT (source_id, layer, backfill_id) DO UPDATE
          |   SET progress = EXCLUDED.progress,
          |       last_committed_batch_seq = EXCLUDED.last_committed_batch_seq,
          |       updated_by_run = EXCLUDED.updated_by_run,
          |       updated_at = now(), completed_at = EXCLUDED.completed_at
          | WHERE backfill.completed_at IS NULL
          |   AND backfill.range_from = EXCLUDED.range_from
          |   AND backfill.range_to = EXCLUDED.range_to
          |   AND backfill.chunk = EXCLUDED.chunk
          |   AND (backfill.last_committed_batch_seq IS NULL
          |        OR backfill.last_committed_batch_seq < EXCLUDED.last_committed_batch_seq)""".stripMargin
      )
    ) { statement =>
      statement.setString(1, start.source.value)
      statement.setString(2, start.layer.name)
      statement.setString(3, id.value)
      statement.setString(4, from.toString)
      statement.setString(5, to.toString)
      statement.setLong(6, chunk.toMillis)
      statement.setObject(7, start.id.uuid)
      statement.setString(8, progress.noSpaces)
      statement.setLong(9, batch.value)
      statement.setObject(10, start.id.uuid)
      statement.setBoolean(11, complete)
      statement.executeUpdate() == 1
    } || Using.resource(
      connection.prepareStatement(
        """SELECT EXISTS (
          |  SELECT 1 FROM control.backfill
          |   WHERE source_id = ? AND layer = ? AND backfill_id = ?
          |     AND range_from = ?::timestamptz AND range_to = ?::timestamptz
          |     AND chunk = ? * interval '1 millisecond'
          |     AND progress = ?::jsonb AND last_committed_batch_seq = ?
          |     AND (completed_at IS NOT NULL) = ?)""".stripMargin
      )
    ) { statement =>
      statement.setString(1, start.source.value)
      statement.setString(2, start.layer.name)
      statement.setString(3, id.value)
      statement.setString(4, from.toString)
      statement.setString(5, to.toString)
      statement.setLong(6, chunk.toMillis)
      statement.setString(7, progress.noSpaces)
      statement.setLong(8, batch.value)
      statement.setBoolean(9, complete)
      Using.resource(statement.executeQuery()) { row =>
        row.next()
        row.getBoolean(1)
      }
    }
  }

  private def record(row: ResultSet): BackfillRecord = {
    def known[A](column: String, value: Either[String, A]): A =
      value.fold(
        reason =>
          throw new IllegalStateException(
            s"control.backfill.$column '${row.getString(column)}' $reason"
          ),
        identity
      )
    def instant(column: String): Option[Instant] =
      Option(row.getObject(column, classOf[OffsetDateTime])).map(_.toInstant)
    def run(column: String): Option[RunId] =
      Option(row.getObject(column, classOf[UUID])).map(uuid => known(column, RunId.of(uuid)))

    val source = known("source_id", SourceId.parse(row.getString("source_id")))
    val layer = known("layer", Layer.parse(row.getString("layer")))
    val id = known("backfill_id", BackfillId.parse(row.getString("backfill_id")))
    val progress = Option(row.getString("progress")).map { text =>
      val seq = row.getLong("last_committed_batch_seq")
      BackfillProgress(
        watermark = known("progress", StoredJson.parse(text)),
        lastCommitted = known("last_committed_batch_seq", BatchSeq.of(seq)),
        updatedBy = run("updated_by_run").get,
        updatedAt = instant("updated_at").get
      )
    }
    BackfillRecord(
      source,
      layer,
      id,
      from = instant("range_from").get,
      to = instant("range_to").get,
      chunk = row.getLong("chunk_ms").millis,
      createdBy = run("created_by_run").get,
      createdAt = instant("created_at").get,
      progress = progress,
      completedAt = instant("completed_at")
    )
  }
}
