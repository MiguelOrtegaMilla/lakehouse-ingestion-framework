package lakehouse.ingestion.it.logstore

import scala.util.Using

import lakehouse.ingestion.it.support.{BootstrappedPostgres, CoordinationSchema, CoordinationStores}
import lakehouse.ingestion.logstore.coordination.{
  Claim,
  CoordinationSchemaException,
  CoordinationStoreContract,
  PostgresCoordinationStore
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Scenario F13 (ADR-0004 §7.1): a coordination schema that is missing or at another version
 * stops the store before it reads or writes anything. The data path never creates or alters the
 * schema (deviation 10); it only refuses to run on one it does not know.
 */
final class CoordinationSchemaCheckSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()
  private lazy val settings =
    CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)

  override def beforeAll(): Unit = { pg; () }

  override def afterAll(): Unit = pg.stop()

  private def setVersion(version: Int): Unit =
    Using.resource(pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database)) { c =>
      Using.resource(
        c.prepareStatement("UPDATE delta_coordination.schema_version SET version = ?")
      ) { statement =>
        statement.setInt(1, version)
        statement.executeUpdate() shouldBe 1: Unit
      }
    }

  test("F13: without the coordination schema, the store refuses to work and says what to do") {
    CoordinationSchema.drop(pg)
    val table = CoordinationStoreContract.newTable()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      val failure = the[CoordinationSchemaException] thrownBy store.registration(table)
      failure.getMessage should include("migrations")
      failure.state shouldBe CoordinationSchemaException.State.Missing

      // Not remembered: once the migrator has run, the same store works.
      CoordinationSchema.migrate(pg)
      store.registration(table) shouldBe None
    }
  }

  test("F13: with the schema at another version, the store refuses to work, and says what to do") {
    CoordinationSchema.migrate(pg)
    val table = CoordinationStoreContract.newTable()
    val built = PostgresCoordinationStore.SchemaVersion
    // A claim as a writer makes one. Nothing of it is looked at: the schema comes first.
    val claim = Claim(table, 0L, ".tmp/0.json.a", "host:1:app", runId = None, generation = 1L)
    def refusal(version: Int): (CoordinationSchemaException.State, String) = {
      setVersion(version)
      try
        Using.resource(new PostgresCoordinationStore(settings)) { store =>
          val failure = the[CoordinationSchemaException] thrownBy store.take(claim)
          (failure.state, failure.getMessage)
        }
      finally setVersion(built)
    }

    // Behind the code: the migrations are what is missing.
    refusal(built - 1) shouldBe ((
      CoordinationSchemaException.State.Behind,
      s"the coordination schema is at version ${built - 1}, and this LogStore needs version " +
        s"$built. Apply the migrations of delta-pg-logstore."
    ))
    // Ahead of it: the process is behind, and a migration would change nothing.
    refusal(built + 1) shouldBe ((
      CoordinationSchemaException.State.Newer,
      s"the coordination schema is at version ${built + 1}, and this LogStore was built for " +
        s"version $built: it is older than the database. Run the version of the application " +
        "that the schema was migrated for."
    ))

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      store.registration(table) shouldBe None
    }
  }
}
