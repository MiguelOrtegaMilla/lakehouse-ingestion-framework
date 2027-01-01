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

    /**
     * Nothing saved: the control plane has the last batch of the sequence as committed to the
     * table, and no table is there. Written once, so that the sequence is not due again until
     * its next batch (decided 2027-01-01).
     */
    case object NoTable extends Outcome("no table")

    val All: Seq[Outcome] = Seq(Saved, ControlPlaneOnly, Lost, Unreadable, NoTable)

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
   * @param keepsLog for how long the table said that it keeps its log; none, where there is
   *   no table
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
      keepsLog: Option[FiniteDuration],
      writtenAt: Option[Instant]
  ) {
    require(
      (outcome == Outcome.NoTable) == keepsLog.isEmpty,
      "a table that is there says for how long it keeps its log, and no other"
    )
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
      setLong(10, found.keepsLog.map(_.toMillis))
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
   * A sequence whose state is due to be saved: no run has looked at what its table has saved
   * of it since its last batch, and either the commit of that batch, which is what says its
   * state, is past half the time that its table keeps its log for, or nothing is known of how
   * long that is.
   *
   * @param batch the last batch that the control plane has committed of the sequence
   * @param table the table that the batch wrote its rows to, by the name that its source gave
   *   it then: where its commit is, whatever the configuration says now
   * @param committedBy the run that committed it, whose configuration is the last that the
   *   control plane has of the sequence
   * @param committedAt when the control plane committed that batch, by its own clock
   * @param keepsLog for how long that table keeps its log, as the last run that looked at the
   *   states of the table found; none, where no run has looked at it
   */
  final case class Due(
      sequence: TxnAppId,
      source: SourceId,
      layer: Layer,
      batch: BatchSeq,
      table: RelativePath,
      committedBy: RunId,
      committedAt: Instant,
      keepsLog: Option[FiniteDuration]
  )

  /**
   * The sequences of the control plane whose state is due to be saved, of every source, in
   * the order of their sources (ADR-0037 §2).
   *
   * It is read from the control plane, and no table is opened for it: the last batch of each
   * sequence that was committed, by when it was and to which table; for how long that table
   * keeps its log, as the last run that looked at its states wrote it down; and whether a run
   * has looked at the sequence since that batch, whatever it found, since what a look finds
   * of a batch does not change: its state is saved, or its commit is out of the log.
   *
   * '''A table that no run has looked at is due at once''' (decided 2026-12-31). Nothing here
   * says for how long it keeps its log, and what Delta gives a table that says nothing,
   * thirty days, is no bound for one that says seven: by half of thirty its commit is out of
   * the log. It is looked at once, which writes down what it keeps its log for, and its
   * sequences are due by that from then on.
   *
   * What it cannot know is a table whose log is kept for a shorter time than it was when a run
   * last looked at it, with no look since: the guide has `save-state --source` after the time
   * that a table keeps its log for is made shorter.
   */
  @throws[SQLException]
  def due(connection: Connection): Vector[Due] = asked(connection, None, None)

  /**
   * Whether the state of one sequence is due to be saved, for a run of the sequence, which
   * has its table at hand and says for how long the table keeps its log now: its last batch
   * was committed longer ago than half of that, and no run has looked at the sequence since.
   */
  @throws[SQLException]
  def isDue(connection: Connection, sequence: TxnAppId, keepsLog: FiniteDuration): Boolean =
    asked(connection, Some(sequence), Some(keepsLog)).nonEmpty

  private def asked(
      connection: Connection,
      of: Option[TxnAppId],
      keepsLog: Option[FiniteDuration]
  ): Vector[Due] =
    Using.resource(connection.prepareStatement(DueQuery)) { statement =>
      keepsLog match {
        case Some(kept) => statement.setLong(1, kept.toMillis)
        case None => statement.setNull(1, Types.BIGINT)
      }
      statement.setString(2, of.map(_.value).orNull)
      statement.setString(3, of.map(_.value).orNull)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator
          .continually(rows)
          .takeWhile(_.next())
          .map { row =>
            val kept = row.getLong("keeps_log_ms")
            Due(
              sequence = known("txn_app_id", TxnAppId.parse(row.getString("txn_app_id"))),
              source = known("source_id", SourceId.parse(row.getString("source_id"))),
              layer = known("layer", Layer.parse(row.getString("layer"))),
              batch = known("batch_seq", BatchSeq.of(row.getLong("batch_seq"))),
              table = known("table_name", RelativePath.stored(row.getString("table_name"))),
              committedBy = known(
                "committed_by_run",
                RunId.of(row.getObject("committed_by_run", classOf[UUID]))
              ),
              committedAt = row.getObject("committed_at", classOf[OffsetDateTime]).toInstant,
              keepsLog = Option.when(!row.wasNull())(kept.millis)
            )
          }
          .toVector
      }
    }

  // The last batch of each sequence, regular or of a backfill, with the table that it wrote
  // its rows to: the one of its outputs that is where it was planned for, and not the
  // quarantine of its source, which keeps no state. For how long that table keeps its log:
  // what whoever asks says, or what the last look at the table found, or nothing. And no look
  // at the sequence since that batch.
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
      |           batch.committed_by_run, batch.committed_at, data.table_name,
      |           COALESCE(?::bigint, (
      |               SELECT said.keeps_log_ms
      |                 FROM control.saved_state said
      |                WHERE said.table_name = data.table_name
      |                ORDER BY said.saved_state_id DESC
      |                LIMIT 1
      |           )) AS keeps_log_ms
      |      FROM sequence
      |      JOIN control.ingestion_batch batch USING (txn_app_id, batch_seq)
      |     CROSS JOIN LATERAL (
      |         SELECT output ->> 'table' AS table_name
      |           FROM jsonb_array_elements(batch.outputs) AS output
      |          WHERE right(batch.target_table, length(output ->> 'table') + 1)
      |                    = '/' || (output ->> 'table')
      |          LIMIT 1
      |     ) data
      |     WHERE batch.status = 'COMMITTED'
      |       AND (?::text IS NULL OR batch.txn_app_id = ?)
      |       AND NOT EXISTS (
      |           SELECT FROM control.saved_state saved
      |            WHERE saved.txn_app_id = batch.txn_app_id
      |              AND saved.batch_seq >= batch.batch_seq)
      |)
      |SELECT txn_app_id, source_id, layer, batch_seq, table_name, committed_by_run,
      |       committed_at, keeps_log_ms
      |  FROM last
      | WHERE keeps_log_ms IS NULL
      |    OR committed_at < now() - (keeps_log_ms / 2) * interval '1 millisecond'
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
      keepsLog = long("keeps_log_ms").map(_.millis),
      writtenAt = Option(row.getObject("written_at", classOf[OffsetDateTime])).map(_.toInstant)
    )
  }
}
