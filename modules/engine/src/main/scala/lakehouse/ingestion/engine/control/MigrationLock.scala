package lakehouse.ingestion.engine.control

import java.sql.{Connection, SQLException}

import scala.util.Using

import lakehouse.ingestion.core.control.RunId
import lakehouse.ingestion.engine.failure.RunFailedException

/**
 * What keeps runs and migrations apart (ADR-0003): the schemas are migrated with every run
 * stopped, and a run goes on by one version of them.
 *
 * It is an advisory lock of the database of the control plane, where the leases are. `migrate`
 * has it alone from before it looks for a lease that is held until the last schema is migrated,
 * whichever database that one is in (`takeAlone`). A run has it shared for the transaction that
 * takes its lease, and looks at the version of the schema under it (`enter`). So a lease is
 * either there for `migrate` to see, or is asked for while it migrates, which is refused, or
 * after it, when a process that was started before finds the version that it was not built for.
 *
 * '''A run does not wait for it.''' The transaction that takes a lease may have read a table
 * that a migration is to alter: were it to wait for the migration, and the migration for it,
 * neither would end, and the database would not see it, as the migration and the lock are on
 * two connections. What is refused may pass, and the run tries again within its budget.
 *
 * '''It is no lock on the table of the leases''', which a migration may have to alter itself,
 * from another connection.
 *
 * What it does not stop is a run that has its lease already and does not renew it, as a process
 * that is frozen: its lease runs out, and `migrate` takes it for one that died.
 */
object MigrationLock {

  /** The lock, among those of the database: the letters of "lakehous", which are 8 bytes. */
  val Key: Long = 0x6c616b65686f7573L

  /**
   * Holds the migrations off until the transaction of `connection` ends, and finds the schema
   * to be the one that this application was built for.
   *
   * @throws lakehouse.ingestion.engine.failure.RunFailedException a transient failure, while the
   *   schemas are being migrated; a permanent one, if they were migrated after this process
   *   checked their version, as it started
   */
  @throws[SQLException]
  def enter(connection: Connection): Unit =
    entered(connection)(
      "This one took none, and did nothing",
      "No lease was taken, and nothing was done"
    )

  /**
   * As `enter`, for a run that asks again what an asking of its own did, whose answer it did not
   * hear (`LeasedRun.open`): it has a row, and may have a lease, which it has done nothing
   * under. The lease may have run out since, and a migration started with no lease in its way,
   * or ended: the run is told nothing of its lease then, as a run that asks for one is given
   * none. What its first asking wrote stands, and the run that takes the lease next ends it.
   *
   * @throws lakehouse.ingestion.engine.failure.RunFailedException as `enter`
   */
  @throws[SQLException]
  def enterAgain(connection: Connection, run: RunId): Unit = {
    val nothing = s"The run $run asked before, and did not hear what it was given: it has " +
      "read and written nothing, and is told of no lease"
    entered(connection)(
      s"$nothing until then",
      s"$nothing. What its first asking left is ended by the run that takes its lease next"
    )
  }

  private def entered(connection: Connection)(whileMigrated: String, onceMigrated: String): Unit = {
    val entered = Using.resource(
      connection.prepareStatement("SELECT pg_try_advisory_xact_lock_shared(?)")
    ) { statement =>
      statement.setLong(1, Key)
      Using.resource(statement.executeQuery())(row => row.next() && row.getBoolean(1))
    }
    if (!entered)
      throw RunFailedException.transient(
        "the schemas of the control plane are being migrated (the command migrate), and no run " +
          s"takes a lease until that has ended. $whileMigrated"
      )
    // A statement of its own, after the lock: it sees what a migration that has ended left.
    ControlSchema.verify(connection).left.foreach { problem =>
      throw RunFailedException.permanent(
        s"the control plane was migrated after this process started: $problem. $onceMigrated"
      )
    }
  }

  /**
   * Has the lock alone for as long as `connection` is open, once the transactions that are
   * taking a lease have ended. It is of the connection and of no transaction, so that nothing
   * is left open while the schemas are migrated on others.
   */
  @throws[SQLException]
  def takeAlone(connection: Connection): Unit =
    Using.resource(connection.createStatement()) { statement =>
      // The connection says nothing more until every schema is migrated, however long it takes.
      statement.execute("SET idle_session_timeout = 0")
      // A transaction that takes a lease is a moment, and another `migrate` may be long.
      statement.execute("SET lock_timeout = '60s'")
      statement.execute(s"SELECT pg_advisory_lock($Key)"): Unit
    }
}
