package lakehouse.ingestion.logstore.coordination

import java.io.IOException
import java.sql.SQLException

import scala.concurrent.duration._
import scala.util.Using

import lakehouse.ingestion.it.support.{CoordinationSchema, CoordinationStores, ProxiedPostgres}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The transactions of the coordination store, which the operations of maintenance run in, when
 * the connection is lost in the middle of one, for real: a proxy between the store and
 * PostgreSQL is cut while the transaction is open. What broke the transaction is what the store
 * reports, and what its rollback and its return to auto-commit then said is under it.
 *
 * And the bound of a claim (`claimIdleTimeout`), which is of the transaction of the claim alone:
 * a transaction after it on the same connection, as maintenance runs, has none. That the bound
 * holds inside a claim, against a process that is frozen there, is `FrozenClaimSpec`'s.
 *
 * It is in the package of the store, whose transactions are its own (`transaction` is not part
 * of `CoordinationStore`), and beside the integration tests, where the proxy is.
 */
final class TransactionFaultSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private lazy val pg = ProxiedPostgres.start()

  override def beforeAll(): Unit = CoordinationSchema.migrate(pg.postgres): Unit

  override def afterAll(): Unit = pg.stop()

  private def store(): PostgresCoordinationStore =
    new PostgresCoordinationStore(
      CoordinationStores.settings(
        pg.faultyJdbcUrl(CoordinationSchema.Database),
        pg.postgres,
        connectTimeout = 2.seconds,
        statementTimeout = 2.seconds,
        role = CoordinationSchema.MaintenanceRole
      )
    )

  test("a transaction whose connection is lost reports what lost it, and not its rollback") {
    Using.resource(store()) { store =>
      val failure =
        try
          intercept[IOException] {
            store.transaction("read the registry") { connection =>
              // The transaction is open, and the connection under it goes.
              pg.faulty.disable()
              Using.resource(connection.createStatement()) {
                _.execute("SELECT count(*) FROM delta_coordination.coordinated_table")
              }
            }
          }
        finally pg.faulty.enable()

      // The statement is what failed, and what it said is what the store says.
      failure.getMessage should startWith("coordination store: cannot read the registry: ")
      val first = failure.getCause
      first shouldBe a[SQLException]
      failure.getMessage should include(first.getMessage)
      // What the driver says of a connection that went in the middle of a statement.
      first.getMessage should include("An I/O error occurred while sending to the backend")
      // The rollback and the return to auto-commit failed on the same lost connection, and are
      // said with it.
      val suppressed = first.getSuppressed.toSeq
      suppressed should have size 2
      all(suppressed.map(_.getMessage)) should include("closed")
    }
  }

  test("a claim bounds how long its process may keep it waiting, and no transaction after it") {
    val settings = CoordinationStores.settings(
      pg.postgres.jdbcUrl(CoordinationSchema.Database),
      pg.postgres,
      // One connection: the transaction after the claim is on the connection that it had.
      poolMaxSize = 1,
      claimIdleTimeout = 1.second
    )
    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      val table = CoordinationStoreContract.newTable()
      store.register(table, Registration.NotYetCreated, deltaTableId = None): Unit
      val epoch = WriterEpoch(CoordinationStoreContract.newKey(), 1)
      store.announce(epoch, CoordinationStoreContract.Writer).epoch shouldBe 1
      // Under an epoch: the claim that is a transaction of its own.
      val claim = CoordinationStoreContract.claim(store, table, 0).copy(epoch = Some(epoch))
      store.take(claim) shouldBe TakeResult.Taken

      // A transaction that waits for its process for longer than a claim may, as one of
      // maintenance may while it looks at the storage, is let wait: the bound went with the
      // claim, and the connection went back to the pool as it came.
      store.transaction("wait for longer than a claim may") { connection =>
        def first(sql: String) =
          PostgresCoordinationStore.query(connection, sql)(_ => ())(_.getString(1))
        // The driver begins the transaction with its first statement.
        val bound = first("SHOW idle_in_transaction_session_timeout")
        // Idle in the transaction, between two of its statements.
        Thread.sleep(3.seconds.toMillis)
        first("SELECT 'still here'") shouldBe Some("still here")
        bound
      } shouldBe Some("0")
    }
  }
}
