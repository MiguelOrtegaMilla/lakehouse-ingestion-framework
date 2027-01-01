package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}

import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{BatchSeq, Layer, RunId, SourceState}

/**
 * The changes of the state of a source that are not the commit of a batch: the resets of an
 * operator (`state_change_log`, ADR-0021 §3). One row for each, written in the transaction that
 * makes the change, by the run that makes it; who asked and why are that run's. A row is written
 * and never changed: the engine has no grant to.
 *
 * Every method runs on the connection it is given.
 */
object StateChanges {

  /** The state of a source as a row of the log keeps it, before or after a change. */
  def document(watermark: Option[Json], lastCommitted: BatchSeq, updatedBy: RunId): Json =
    Json.obj(
      "watermark" -> watermark.getOrElse(Json.Null),
      "last_committed_batch_seq" -> Json.fromLong(lastCommitted.value),
      "updated_by_run" -> Json.fromString(updatedBy.toString)
    )

  def document(state: SourceState): Json =
    document(state.watermark, state.lastCommitted, state.updatedBy)

  /**
   * What the table of a sequence had of it when its state was set (ADR-0037 §7): the last batch
   * of the sequence in the table, as its transaction says, by the action that set the state,
   * under its lease. Later runs hold the table to it: an operator who resets the state of a
   * source whose table was lost, replaced or given anew answers for the table as it is.
   *
   * @param uri where the table is
   * @param transaction the last batch of the sequence that the table had; none, for a table that
   *   had none of it, or that was not there
   */
  final case class TableSeen(uri: String, transaction: Option[Long]) {
    require(transaction.forall(_ >= 1), s"a table has no batch ${transaction.getOrElse(0L)}")
  }

  /**
   * What the table of a sequence had when its state was last set by an action, and the last
   * batch that was committed by then: of the last change of the state that the log has, which is
   * the one that counts. None, for a sequence whose state no action set, or whose last change
   * says nothing of its table.
   *
   * @throws java.lang.IllegalStateException if the row cannot be read as one that `record` wrote
   */
  @throws[SQLException]
  def lastTable(
      connection: Connection,
      source: SourceId,
      layer: Layer
  ): Option[(TableSeen, BatchSeq)] =
    Using.resource(
      connection.prepareStatement(
        """SELECT change_id, table_uri, table_transaction,
          |       (after ->> 'last_committed_batch_seq')::bigint
          |  FROM control.state_change_log
          | WHERE source_id = ? AND layer = ?
          | ORDER BY change_id DESC LIMIT 1""".stripMargin
      )
    ) { statement =>
      statement.setString(1, source.value)
      statement.setString(2, layer.name)
      Using.resource(statement.executeQuery()) { row =>
        if (!row.next()) None
        else
          Option(row.getString(2)).map { uri =>
            val transaction = Some(row.getLong(3)).filterNot(_ => row.wasNull())
            val committed = BatchSeq.of(row.getLong(4)).getOrElse {
              throw new IllegalStateException(
                s"the change ${row.getLong(1)} of the state of $source/${layer.name} says no " +
                  "last batch committed"
              )
            }
            (TableSeen(uri, transaction), committed)
          }
      }
    }

  /**
   * Whether an action ever set the state of a source in a layer: a reset, or a recovery in a
   * control plane that had a state of it. A recovery in one that had none writes no change,
   * since there was no state to change, and is the first thing that the control plane has of
   * the sequence (`Recoveries.lastSeen`).
   */
  @throws[SQLException]
  def any(connection: Connection, source: SourceId, layer: Layer): Boolean =
    Using.resource(
      connection.prepareStatement(
        "SELECT EXISTS (SELECT 1 FROM control.state_change_log WHERE source_id = ? AND layer = ?)"
      )
    ) { statement =>
      statement.setString(1, source.value)
      statement.setString(2, layer.name)
      Using.resource(statement.executeQuery()) { row =>
        row.next()
        row.getBoolean(1)
      }
    }

  /**
   * Whether the last change of the state of a source in a layer was made by a recovery, and
   * not by a reset: how a message names the action that a run holds its table to. False,
   * where the log has no change.
   */
  @throws[SQLException]
  def lastByARecovery(connection: Connection, source: SourceId, layer: Layer): Boolean =
    Using.resource(
      connection.prepareStatement(
        """SELECT run.run_kind = 'recover'
          |  FROM control.state_change_log change
          |  JOIN control.ingestion_run run ON run.run_id = change.run_id
          | WHERE change.source_id = ? AND change.layer = ?
          | ORDER BY change.change_id DESC LIMIT 1""".stripMargin
      )
    ) { statement =>
      statement.setString(1, source.value)
      statement.setString(2, layer.name)
      Using.resource(statement.executeQuery())(row => row.next() && row.getBoolean(1))
    }

  /**
   * Writes down that the run `run` changed the state of its source from `before` to `after`.
   *
   * @param table what the table of the sequence had when the change was made, if it was asked
   */
  @throws[SQLException]
  def record(
      connection: Connection,
      run: RunId,
      before: SourceState,
      after: Json,
      table: Option[TableSeen] = None
  ): Unit =
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.state_change_log
          |  (run_id, source_id, layer, before, after, table_uri, table_transaction)
          |VALUES (?, ?, ?, ?::jsonb, ?::jsonb, ?, ?)""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, run.uuid)
      statement.setString(2, before.source.value)
      statement.setString(3, before.layer.name)
      statement.setString(4, document(before).noSpaces)
      statement.setString(5, after.noSpaces)
      statement.setString(6, table.map(_.uri).orNull)
      table.flatMap(_.transaction) match {
        case Some(last) => statement.setLong(7, last)
        case None => statement.setNull(7, java.sql.Types.BIGINT)
      }
      statement.executeUpdate(): Unit
    }
}
