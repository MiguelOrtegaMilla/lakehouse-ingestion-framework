package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException, Types}

import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{BackfillId, BatchId, BatchSeq, Layer, RunId, TxnAppId}

/**
 * What `recover-state` did to the sequences of a control plane (ADR-0037 §9): one row of
 * `control.state_recovery` for each run of the kind `recover` that changed something, written
 * in the transaction that changed it.
 *
 * Three things are read back from it. '''The floor of the numbers of a sequence''': a table,
 * a quarantine or where a batch keeps its rows may have batches of the sequence that this
 * control plane never numbered, and the next batch is numbered after them (`Batches.last`,
 * `Batches.plan`). '''What the table of a sequence had''' when its state was recovered, which
 * later runs of the sequence hold the table to until a batch is written there or a later
 * action sets its state (`lastSeen`).
 * '''The batch that an operator answered for''' (`answered`): one that is planned, and whose
 * commits no longer say whose they are.
 *
 * Every method runs on the connection it is given, as those of `Runs` do.
 */
object Recoveries {

  /** Where the state that a recovery left was taken from. */
  sealed abstract class TakenFrom(val name: String)

  object TakenFrom {

    /** What the table has saved of the sequence under its last batch. */
    case object SavedState extends TakenFrom("saved state")

    /** What the commit of the last batch of the sequence says, read in the log of the table. */
    case object Commit extends TakenFrom("commit")

    /** The plan of the batch, which this control plane has as planned (ADR-0037 §8). */
    case object Plan extends TakenFrom("plan")

    /** An operator gave it: nothing has the state after the last batch. */
    case object Given extends TakenFrom("given")

    /** The table has no batch of the sequence, and nothing of its state. */
    case object Beginning extends TakenFrom("beginning")

    val All: Seq[TakenFrom] = Seq(SavedState, Commit, Plan, Given, Beginning)

    def parse(name: String): Either[String, TakenFrom] =
      All.find(_.name == name).toRight(s"must be one of ${All.map(_.name).mkString(", ")}")
  }

  /**
   * What a recovery did.
   *
   * @param table what the table of the sequence had of it, asked under the lease of the action
   * @param taken where the state that the control plane has from here on was taken from, and
   *   that state as a commit says one; none, where the state was not touched
   * @param floor the greatest number of a batch of the sequence that a table has
   * @param abandoned the planned batch that the transaction gave up
   * @param answered the planned batch that the operator answered for, which stays planned
   * @param files how many files the transaction recorded as taken
   * @param backfills the backfills of the source that the table has and that are not complete,
   *   or not in this control plane, as the action said them
   */
  final case class Done(
      table: StateChanges.TableSeen,
      taken: Option[(TakenFrom, Json)],
      floor: Long,
      abandoned: Option[BatchSeq] = None,
      answered: Option[BatchSeq] = None,
      files: Long = 0,
      backfills: Seq[BackfillId] = Nil
  ) {
    require(floor >= 0, s"no batch has the number $floor")
    require(
      table.transaction.forall(_ <= floor),
      s"the floor $floor is below the batch ${table.transaction.getOrElse(0L)} of the table"
    )
    require(
      answered.forall(batch => table.transaction.contains(batch.value)),
      "a batch that is answered for is the one that the table has"
    )
    require(abandoned.isEmpty || answered.isEmpty, "a batch is given up, or answered for")
    require(files >= 0, s"$files files")
  }

  /**
   * Writes down what the run `run` of `sequence` recovered, while the run is running.
   *
   * @throws java.sql.SQLException with state 23514 if the run is not a `recover` run that is
   *   running
   */
  @throws[SQLException]
  def record(connection: Connection, run: RunId, sequence: TxnAppId, done: Done): Unit = {
    done.taken.foreach { case (_, state) => Batches.readable("state that was recovered", state) }
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO control.state_recovery
          |  (run_id, txn_app_id, table_uri, table_transaction, taken_from, state, batch_floor,
          |   abandoned_batch, answered_batch, files_recorded, unfinished_backfills)
          |VALUES (?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?, ?, ?::jsonb)""".stripMargin
      )
    ) { statement =>
      def setLong(index: Int, value: Option[Long]): Unit = value match {
        case Some(number) => statement.setLong(index, number)
        case None => statement.setNull(index, Types.BIGINT)
      }
      statement.setObject(1, run.uuid)
      statement.setString(2, sequence.value)
      statement.setString(3, done.table.uri)
      setLong(4, done.table.transaction)
      statement.setString(5, done.taken.map(_._1.name).orNull)
      statement.setString(6, done.taken.map(_._2.noSpaces).orNull)
      statement.setLong(7, done.floor)
      setLong(8, done.abandoned.map(_.value))
      setLong(9, done.answered.map(_.value))
      statement.setLong(10, done.files)
      statement.setString(
        11,
        if (done.backfills.isEmpty) null
        else Json.fromValues(done.backfills.map(id => Json.fromString(id.value))).noSpaces
      )
      statement.executeUpdate(): Unit
    }
  }

  /**
   * The floor of the numbers of a sequence: the greatest number that a recovery found a table
   * to have for it. None, for a sequence that no recovery set one for.
   */
  @throws[SQLException]
  def floor(connection: Connection, sequence: TxnAppId): Option[Long] =
    Using.resource(
      connection.prepareStatement(
        "SELECT max(batch_floor) FROM control.state_recovery WHERE txn_app_id = ?"
      )
    ) { statement =>
      statement.setString(1, sequence.value)
      Using.resource(statement.executeQuery()) { row =>
        row.next()
        val floor = row.getLong(1)
        Option.when(!row.wasNull() && floor >= 1)(floor)
      }
    }

  /**
   * What the table of a sequence had when its state was last recovered, with the floor that
   * the recovery left: of the last recovery of the sequence that took a state. None, for a
   * sequence whose state no recovery took.
   *
   * A batch that is committed after it with an output in the table has a number above that
   * floor, and is what counts then (`lastSeen`).
   */
  @throws[SQLException]
  private def lastTable(
      connection: Connection,
      sequence: TxnAppId
  ): Option[(StateChanges.TableSeen, Long)] =
    Using.resource(
      connection.prepareStatement(
        """SELECT table_uri, table_transaction, batch_floor FROM control.state_recovery
          | WHERE txn_app_id = ? AND taken_from IS NOT NULL
          | ORDER BY recovery_id DESC LIMIT 1""".stripMargin
      )
    ) { statement =>
      statement.setString(1, sequence.value)
      Using.resource(statement.executeQuery()) { row =>
        Option.when(row.next()) {
          val transaction = Some(row.getLong(2)).filterNot(_ => row.wasNull())
          (StateChanges.TableSeen(row.getString(1), transaction), row.getLong(3))
        }
      }
    }

  /**
   * What the table at `uri` had of a sequence when an action last set the state of the
   * sequence, where no batch was written there since: what a run holds the table to, in place
   * of the last batch that the control plane committed there (ADR-0037 §7). None, where no
   * action said anything of that table, or a batch was written to it after.
   *
   * The action that counts is the last. For the regular sequence of a source it is the last
   * change of its state that the log has (`StateChanges.lastTable`), which a reset writes,
   * and a recovery too in a control plane that had a state of the source. A recovery in one
   * that had none changes no state, and writes no change: it is then the first thing that the
   * control plane has of the sequence, so it counts only while the log has no change, and
   * every change of the log is after it. The sequence of a backfill has its progress for a
   * state, which no reset acts on: what counts is its last recovery.
   *
   * @param regular the source and the layer of a regular sequence; none, for a backfill
   * @param committed the last batch that the control plane committed with an output there
   */
  @throws[SQLException]
  def lastSeen(
      connection: Connection,
      sequence: TxnAppId,
      regular: Option[(SourceId, Layer)],
      uri: String,
      committed: Option[BatchSeq]
  ): Option[Option[Long]] = {
    val ofAChange = regular.collect {
      case (source, layer) if StateChanges.any(connection, source, layer) =>
        StateChanges.lastTable(connection, source, layer).map { case (seen, at) =>
          (seen, at.value)
        }
    }
    ofAChange.getOrElse(lastTable(connection, sequence)).collect {
      case (seen, at) if seen.uri == uri && committed.forall(_.value <= at) => seen.transaction
    }
  }

  /**
   * Whether an operator answered for `batch` with a recovery (ADR-0037 §8): the batch was
   * planned by this control plane, its table had it, and its commits no longer said whose they
   * were. The run that finds the batch written takes it for its sequence's by this.
   */
  @throws[SQLException]
  def answered(connection: Connection, batch: BatchId): Boolean =
    Using.resource(
      connection.prepareStatement(
        """SELECT EXISTS (SELECT FROM control.state_recovery
          |                WHERE txn_app_id = ? AND answered_batch = ?)""".stripMargin
      )
    ) { statement =>
      statement.setString(1, batch.app.value)
      statement.setLong(2, batch.seq.value)
      Using.resource(statement.executeQuery()) { row =>
        row.next()
        row.getBoolean(1)
      }
    }
}
