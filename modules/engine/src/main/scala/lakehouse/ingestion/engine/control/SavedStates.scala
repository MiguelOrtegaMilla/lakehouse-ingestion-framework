package lakehouse.ingestion.engine.control

import java.sql.{Connection, ResultSet, SQLException, Types}
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.UUID

import scala.concurrent.duration.{DurationLong, FiniteDuration}
import scala.util.Using

import lakehouse.ingestion.core.config.{RelativePath, SourceId}
import lakehouse.ingestion.core.control.{BatchSeq, Layer, RunId, TxnAppId}

/**
 * What the runs that save found of the state of a sequence in the table that it writes
 * (ADR-0037 §2): one row for each time that a run looked at a sequence of a table, under the
 * last batch that the table had of it.
 *
 * The state itself is not here: it is in the table, and in the row of the sequence in the
 * control plane. This is what says that it is saved, by whom and from where, and what was not
 * saved and why, for the views of `observability` and for what lists the sequences that are
 * due to be saved (`due`).
 *
 * Every method runs on the connection it is given, as those of `Runs` do.
 */
object SavedStates {

  /** What a run found of a sequence in a table. */
  sealed abstract class Outcome(val name: String)

  object Outcome {

    /** The table has the state of the sequence saved under its last batch. */
    case object Saved extends Outcome("saved")

    /**
     * Nothing saved: the commit of the batch is out of the log, and the control plane has the
     * batch as the last of the sequence. Its state is in the control plane, and nowhere else.
     */
    case object ControlPlaneOnly extends Outcome("control plane only")

    /** Nothing saved: the commit of the batch is out of the log, and no place has its state. */
    case object Lost extends Outcome("lost")

    /** Nothing saved: what the table has saved of the sequence is no state of its batch. */
    case object Unreadable extends Outcome("unreadable")

    val All: Seq[Outcome] = Seq(Saved, ControlPlaneOnly, Lost, Unreadable)

    def parse(name: String): Either[String, Outcome] =
      All.find(_.name == name).toRight(s"must be one of ${All.map(_.name).mkString(", ")}")
  }

  /**
   * Whose a state that is saved is, as its table says it.
   *
   * @param from where it was taken from, by the name that the table gives it
   *   (`SequenceState.From`)
   */
  final case class Whose(from: String, controlPlane: UUID, run: RunId)

  /**
   * What a run found of a sequence in a table.
   *
   * @param table the table, by the name that its source gives it
   * @param batch the last batch of the sequence that the table had
   * @param whose for a state that is saved, whose it is; none, for every other outcome
   * @param saidAt the version that the commit of the run that saved it made; none, for a state
   *   that the run found saved
   * @param commitAt the version of the commit of the batch, where the run read it in the log
   * @param keepsLog for how long the table said that it keeps its log
   * @param writtenAt when the table says that the transaction of the batch was written
   */
  final case class Found(
      table: RelativePath,
      sequence: TxnAppId,
      batch: BatchSeq,
      outcome: Outcome,
      whose: Option[Whose],
      saidAt: Option[Long],
      commitAt: Option[Long],
      keepsLog: FiniteDuration,
      writtenAt: Option[Instant]
  ) {
    require(
      (outcome == Outcome.Saved) == whose.nonEmpty,
      s"what is ${outcome.name} says whose it is exactly when it is saved"
    )
    require(saidAt.isEmpty || outcome == Outcome.Saved, "a commit says only a state that is saved")
  }

  /**
   * Writes what `run` found, while the run is running.
   *
   * @return false if nothing was written: the run is not `RUNNING`
   */
  @throws[SQLException]
  def record(connection: Connection, run: RunId, found: Found): Boolean =
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.saved_state
          |  (run_id, table_name, txn_app_id, batch_seq, outcome, taken_from,
          |   state_control_plane, state_run, said_at_version, commit_version, keeps_log_ms,
          |   written_at)
          |SELECT run.run_id, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
          |  FROM control.ingestion_run run
          | WHERE run.run_id = ? AND run.status = 'RUNNING'""".stripMargin
      )
    ) { statement =>
      def setLong(index: Int, value: Option[Long]): Unit = value match {
        case Some(number) => statement.setLong(index, number)
        case None => statement.setNull(index, Types.BIGINT)
      }
      statement.setString(1, found.table.value)
      statement.setString(2, found.sequence.value)
      statement.setLong(3, found.batch.value)
      statement.setString(4, found.outcome.name)
      statement.setString(5, found.whose.map(_.from).orNull)
      statement.setObject(6, found.whose.map(_.controlPlane).orNull, Types.OTHER)
      statement.setObject(7, found.whose.map(_.run.uuid).orNull, Types.OTHER)
      setLong(8, found.saidAt)
      setLong(9, found.commitAt)
      statement.setLong(10, found.keepsLog.toMillis)
      found.writtenAt match {
        case Some(at) => statement.setObject(11, OffsetDateTime.ofInstant(at, ZoneOffset.UTC))
        case None => statement.setNull(11, Types.TIMESTAMP_WITH_TIMEZONE)
      }
      statement.setObject(12, run.uuid)
      statement.executeUpdate() == 1
    }

  private val Columns =
    """table_name, txn_app_id, batch_seq, outcome, taken_from, state_control_plane, state_run,
      |said_at_version, commit_version, keeps_log_ms, written_at""".stripMargin

  /**
   * What was last said of a batch of a sequence in a table, by any run; none, if no run looked
   * at the sequence there under that batch.
   */
  @throws[SQLException]
  def last(
      connection: Connection,
      table: RelativePath,
      sequence: TxnAppId,
      batch: BatchSeq
  ): Option[Found] =
    Using.resource(
      connection.prepareStatement(
        s"""SELECT $Columns FROM control.saved_state
           | WHERE txn_app_id = ? AND batch_seq = ? AND table_name = ?
           | ORDER BY saved_state_id DESC LIMIT 1""".stripMargin
      )
    ) { statement =>
      statement.setString(1, sequence.value)
      statement.setLong(2, batch.value)
      statement.setString(3, table.value)
      Using.resource(statement.executeQuery())(row => Option.when(row.next())(read(row)))
    }

  /**
   * For how long a table is taken to keep its log where no run has said how long it does: what
   * Delta gives a table that says nothing (`delta.logRetentionDuration`), which the engine
   * does not set.
   */
  val LogKeptUnlessSaid: FiniteDuration = 30L.days.toMillis.millis

  /**
   * A sequence whose state is due to be saved: the commit of its last batch, which is what
   * says its state, is past half the time that its table keeps its log for, and no run has
   * looked at what the table has saved of it since that batch.
   *
   * @param batch the last batch that the control plane has committed of the sequence
   * @param committedAt when the control plane committed that batch, by its own clock
   * @param keepsLog for how long its table is taken to keep its log: what the last run that
   *   looked at the states of that table found, or `LogKeptUnlessSaid` where none has
   */
  final case class Due(
      sequence: TxnAppId,
      source: SourceId,
      layer: Layer,
      batch: BatchSeq,
      committedAt: Instant,
      keepsLog: FiniteDuration
  )

  /**
   * The sequences of the control plane whose state is due to be saved, in the order of their
   * sources: those of every source, or `of` alone (ADR-0037 §2).
   *
   * It is read from the control plane, and no table is opened for it: the last batch of each
   * sequence that was committed with an output, by when it was; for how long its table keeps
   * its log, as the last run that looked at the states of that table wrote it down, and
   * thirty days where none has; and whether a run has looked at the sequence since that batch,
   * whatever it found, since what a look finds of a batch does not change: its state is saved,
   * or its commit is out of the log.
   *
   * What it cannot know is a table whose log is kept for a shorter time than it was when a run
   * last looked at it, or than Delta gives it, with no look since: the guide has the vacuum of
   * such a table more often than half that time, and a vacuum looks.
   */
  @throws[SQLException]
  def due(connection: Connection, of: Option[TxnAppId] = None): Vector[Due] =
    Using.resource(connection.prepareStatement(DueQuery)) { statement =>
      statement.setLong(1, LogKeptUnlessSaid.toMillis)
      statement.setString(2, of.map(_.value).orNull)
      statement.setString(3, of.map(_.value).orNull)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            Due(
              sequence = known("txn_app_id", TxnAppId.parse(row.getString("txn_app_id"))),
              source = known("source_id", SourceId.parse(row.getString("source_id"))),
              layer = known("layer", Layer.parse(row.getString("layer"))),
              batch = known("batch_seq", BatchSeq.of(row.getLong("batch_seq"))),
              committedAt = row.getObject("committed_at", classOf[OffsetDateTime]).toInstant,
              keepsLog = row.getLong("keeps_log_ms").millis
            )
          }
          .toVector
      }
    }

  // The last batch of each sequence, regular or of a backfill; what its tables were last said
  // to keep their logs for, the least of them; and no look at the sequence since that batch.
  private val DueQuery =
    """WITH sequence AS (
      |    SELECT source_id || '/' || layer AS txn_app_id,
      |           last_committed_batch_seq AS batch_seq
      |      FROM control.source_state
      |    UNION ALL
      |    SELECT txn_app_id, last_committed_batch_seq
      |      FROM control.backfill
      |     WHERE last_committed_batch_seq IS NOT NULL
      |), last AS (
      |    SELECT batch.txn_app_id, batch.source_id, batch.layer, batch.batch_seq,
      |           batch.committed_at,
      |           COALESCE((
      |               SELECT min(known.keeps_log_ms)
      |                 FROM jsonb_array_elements(batch.outputs) AS output
      |                CROSS JOIN LATERAL (
      |                    SELECT said.keeps_log_ms
      |                      FROM control.saved_state said
      |                     WHERE said.table_name = output ->> 'table'
      |                     ORDER BY said.saved_state_id DESC
      |                     LIMIT 1
      |                ) known
      |           ), ?) AS keeps_log_ms
      |      FROM sequence
      |      JOIN control.ingestion_batch batch USING (txn_app_id, batch_seq)
      |     WHERE batch.status = 'COMMITTED'
      |       AND jsonb_array_length(COALESCE(batch.outputs, '[]'::jsonb)) > 0
      |       AND (?::text IS NULL OR batch.txn_app_id = ?)
      |       AND NOT EXISTS (
      |           SELECT FROM control.saved_state saved
      |            WHERE saved.txn_app_id = batch.txn_app_id
      |              AND saved.batch_seq >= batch.batch_seq)
      |)
      |SELECT txn_app_id, source_id, layer, batch_seq, committed_at, keeps_log_ms
      |  FROM last
      | WHERE committed_at < now() - (keeps_log_ms / 2) * interval '1 millisecond'
      | ORDER BY source_id, txn_app_id""".stripMargin

  private def known[A](column: String, value: Either[String, A]): A =
    value.fold(
      reason => throw new IllegalStateException(s"the $column of a saved state $reason"),
      identity
    )

  private def read(row: ResultSet): Found = {
    def long(column: String): Option[Long] = {
      val value = row.getLong(column)
      Option.when(!row.wasNull())(value)
    }
    val whose = Option(row.getString("taken_from")).map { from =>
      Whose(
        from,
        row.getObject("state_control_plane", classOf[UUID]),
        known("state_run", RunId.of(row.getObject("state_run", classOf[UUID])))
      )
    }
    Found(
      table = known("table_name", RelativePath.stored(row.getString("table_name"))),
      sequence = known("txn_app_id", TxnAppId.parse(row.getString("txn_app_id"))),
      batch = known("batch_seq", BatchSeq.of(row.getLong("batch_seq"))),
      outcome = known("outcome", Outcome.parse(row.getString("outcome"))),
      whose = whose,
      saidAt = long("said_at_version"),
      commitAt = long("commit_version"),
      keepsLog = row.getLong("keeps_log_ms").millis,
      writtenAt = Option(row.getObject("written_at", classOf[OffsetDateTime])).map(_.toInstant)
    )
  }
}
