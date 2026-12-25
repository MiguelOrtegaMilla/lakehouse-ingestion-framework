package lakehouse.ingestion.it.logstore

import java.sql.Connection
import java.util.UUID

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Try, Using}

import lakehouse.ingestion.it.support.{BootstrappedPostgres, CoordinationSchema, CoordinationStores}
import lakehouse.ingestion.logstore.coordination.CoordinationSchemaException.State
import lakehouse.ingestion.logstore.coordination.{
  Claim,
  CoordinationSchemaException,
  CoordinationStoreContract,
  EpochInForce,
  PostgresCoordinationStore,
  WriterEpoch
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Scenario F13 (ADR-0004 §7.1): a coordination schema that is missing or at another version
 * stops the store before it reads or writes anything. The data path never creates or alters the
 * schema (deviation 10); it only refuses to run on one it does not know.
 *
 * A store reads the version once, as it opens, and again with each epoch that it is asked to
 * announce (ADR-0036, As built P12.8): a process that opened its store before a migration
 * announces no epoch after it, and so has no turn at any work from then on.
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

  private def asMigrator[T](body: Connection => T): T =
    Using.resource(pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database))(body)

  private def execute(connection: Connection, sql: String): Unit =
    Using.resource(connection.createStatement())(_.execute(sql): Unit)

  /** The epoch in force under `key` and the run that announced it, as the owner reads them. */
  private def inForce(key: String): Option[(Long, Option[UUID])] = asMigrator { c =>
    Using.resource(
      c.prepareStatement(
        "SELECT epoch, announced_by FROM delta_coordination.writer_epoch WHERE epoch_key = ?"
      )
    ) { statement =>
      statement.setString(1, key)
      Using.resource(statement.executeQuery()) { row =>
        Option.when(row.next())(
          (row.getLong(1), Option(row.getObject(2, classOf[UUID])))
        )
      }
    }
  }

  /** How many statements of the store are waiting for a lock. */
  private def waitingForALock(): Int =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      Using.resource(
        c.prepareStatement(
          "SELECT count(*) FROM pg_stat_activity " +
            "WHERE application_name = ? AND wait_event_type = 'Lock'"
        )
      ) { statement =>
        statement.setString(1, PostgresCoordinationStore.ApplicationName)
        Using.resource(statement.executeQuery()) { row => row.next(); row.getInt(1) }
      }
    }

  private def waitUntil(what: String)(condition: => Boolean): Unit = {
    val deadline = 60.seconds.fromNow
    while (!condition) {
      require(deadline.hasTimeLeft(), s"not in a minute: $what")
      Thread.sleep(20)
    }
  }

  private def newKey(): String = s"schema-check/${UUID.randomUUID()}"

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

  test("a store whose schema was migrated after it opened announces no epoch") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val (first, second) = (UUID.randomUUID(), UUID.randomUUID())
    val table = CoordinationStoreContract.newTable()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      // The store opens, and finds the version that it was built for.
      store.announce(WriterEpoch(key, 1L), first) shouldBe EpochInForce(1L, Some(first))

      /** With the schema at `version`, under a store that last found its own. */
      def refusedAt(version: Int)(announce: => EpochInForce): CoordinationSchemaException = {
        store.registration(table) shouldBe None
        setVersion(version)
        try {
          // The statement that announces is what reads the version: nothing before it does.
          val refused = the[CoordinationSchemaException] thrownBy announce
          inForce(key) shouldBe Some((1L, Some(first)))
          // And the store answers nothing else from then on.
          (the[CoordinationSchemaException] thrownBy store.registration(table)).state shouldBe
            refused.state
          refused
        } finally setVersion(built)
      }

      Seq(built + 1 -> State.Newer, built - 1 -> State.Behind).foreach { case (version, state) =>
        withClue(s"with the schema at version $version: ") {
          val later = refusedAt(version)(store.announce(WriterEpoch(key, 2L), second))
          later.state shouldBe state
          later.getMessage should include(s"is at version $version")
          // Nor is the writer of the epoch in force answered that it is: nothing is said on a
          // schema that is not the store's own.
          refusedAt(version)(store.announce(WriterEpoch(key, 1L), first)).state shouldBe state
        }
      }

      // Not remembered: at its own version again, the store announces.
      store.announce(WriterEpoch(key, 2L), second) shouldBe EpochInForce(2L, Some(second))
    }
  }

  test("a schema that says no version has no epoch announced on it") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      store.registration(CoordinationStoreContract.newTable()) shouldBe None
      asMigrator(execute(_, "DELETE FROM delta_coordination.schema_version"))
      try {
        val refused = the[CoordinationSchemaException] thrownBy
          store.announce(WriterEpoch(key, 1L), UUID.randomUUID())
        refused.state shouldBe State.Behind
        refused.getMessage should include("is at version none")
        inForce(key) shouldBe None
      } finally
        asMigrator(
          execute(_, s"INSERT INTO delta_coordination.schema_version (version) VALUES ($built)")
        )
    }
  }

  test("an announcement that a migration left behind has the store read its version again") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()
    val column = "UPDATE (announced_by) ON delta_coordination.writer_epoch"

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      store.announce(WriterEpoch(key, 1L), run) shouldBe EpochInForce(1L, Some(run))
      // A migration that takes from the statement of before something that it needs, as one
      // that renames a column does: the database refuses the statement before it reads a
      // version.
      asMigrator { c =>
        c.setAutoCommit(false)
        execute(c, s"REVOKE $column FROM ${CoordinationSchema.CommitPathRole}")
        execute(c, s"UPDATE delta_coordination.schema_version SET version = ${built + 1}")
        c.commit()
      }
      try {
        // What the database says, which says nothing of a version, and may be a failure that
        // passes for all that the store knows.
        val refused = the[java.io.IOException] thrownBy store.announce(WriterEpoch(key, 2L), run)
        refused should not be a[CoordinationSchemaException]
        // The operation after it is told why.
        (the[CoordinationSchemaException] thrownBy
          store.announce(WriterEpoch(key, 2L), run)).state shouldBe State.Newer
        inForce(key) shouldBe Some((1L, Some(run)))
      } finally {
        asMigrator(execute(_, s"GRANT $column TO ${CoordinationSchema.CommitPathRole}"))
        setVersion(built)
      }
    }
  }

  test("an announcement that waited for a migration of its table finds the version it left") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      // Announced often enough, on the one connection that a store keeps for calls made one
      // after another, for the driver to have the statement prepared in the server, as a run
      // of some length has it: the statement then waits where it is bound, and not parsed.
      val warm = newKey()
      (1L to 8L).foreach(epoch =>
        store.announce(WriterEpoch(warm, epoch), run).epoch shouldBe epoch
      )
      val migration = pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database)
      try {
        // A migration that changes the table of the epochs, as V7 did, and has not ended.
        migration.setAutoCommit(false)
        execute(migration, "LOCK TABLE delta_coordination.writer_epoch IN ACCESS EXCLUSIVE MODE")
        execute(migration, s"UPDATE delta_coordination.schema_version SET version = ${built + 1}")

        val announcing =
          Future(Try(store.announce(WriterEpoch(key, 1L), run)))(ExecutionContext.global)
        waitUntil("the announcement waits for the migration")(waitingForALock() == 1)
        migration.commit()

        // The statement that announces read the version once it had its table: after the
        // migration, and not as it was when the statement was sent.
        val refused = Await.result(announcing, 1.minute).failed.get
        refused shouldBe a[CoordinationSchemaException]
        refused.asInstanceOf[CoordinationSchemaException].state shouldBe State.Newer
        inForce(key) shouldBe None
      } finally {
        Try(migration.rollback())
        migration.close()
        setVersion(built)
      }
    }
  }

  test("an announcement beside a migration that has not ended is one made before it") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      val migration = pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database)
      try {
        // A migration that does not touch the table of the epochs: nothing of it is seen until
        // it commits, and the announcement does not wait for it.
        migration.setAutoCommit(false)
        execute(migration, s"UPDATE delta_coordination.schema_version SET version = ${built + 1}")

        store.announce(WriterEpoch(key, 1L), run) shouldBe EpochInForce(1L, Some(run))
        migration.commit()

        // An announcement that is sent after the commit is refused.
        a[CoordinationSchemaException] shouldBe thrownBy(
          store.announce(WriterEpoch(key, 2L), run)
        )
        inForce(key) shouldBe Some((1L, Some(run)))
      } finally {
        Try(migration.rollback())
        migration.close()
        setVersion(built)
      }
    }
  }
}
