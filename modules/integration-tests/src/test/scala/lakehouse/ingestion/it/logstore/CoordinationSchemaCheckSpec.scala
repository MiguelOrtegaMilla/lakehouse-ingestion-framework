package lakehouse.ingestion.it.logstore

import java.sql.Connection
import java.util.UUID

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Try, Using}

import lakehouse.ingestion.it.support.{BootstrappedPostgres, CoordinationSchema, CoordinationStores}
import lakehouse.ingestion.logstore.coordination.CoordinationSchemaException.State
import lakehouse.ingestion.logstore.coordination.RegisterResult.Registered
import lakehouse.ingestion.logstore.coordination.{
  Claim,
  CoordinationMigrationFiles,
  CoordinationSchemaException,
  CoordinationStoreContract,
  EpochInForce,
  PostgresCoordinationStore,
  Registration,
  TableUri,
  TakeResult,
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
 * announce and with each version that it is asked to take (ADR-0036, As built P12.8): a process
 * that opened its store before a migration announces no epoch after it, and so has no turn at
 * any work from then on, and the turn that it had takes no version more.
 *
 * '''A migration that locks the version first''' (`CoordinationMigrationFiles`), as every one
 * after V7 does, waits for the claims and the announcements that are in flight, and is waited
 * for by those that come after it: the tests make one by hand, a transaction of the owner of
 * the schema that starts with that statement.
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

  /**
   * How many times a statement is run before the one that is looked at: past where the driver
   * prepares it in the server (5) and where the server stops planning it each time (5 more).
   */
  private val Warm = 12L

  /** A table that `store` has registered, with no version taken. */
  private def registered(store: PostgresCoordinationStore): TableUri = {
    val table = CoordinationStoreContract.newTable()
    store.register(table, Registration.NotYetCreated, deltaTableId = None) shouldBe a[Registered]
    table
  }

  /** The versions of a table that have an entry, as the owner of the schema reads them. */
  private def taken(table: TableUri): Seq[Long] = asMigrator { c =>
    Using.resource(
      c.prepareStatement(
        "SELECT version FROM delta_coordination.commit_entry WHERE table_uri = ? ORDER BY version"
      )
    ) { statement =>
      statement.setString(1, table.value)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(_.getLong(1)).toVector
      }
    }
  }

  /**
   * The kinds of claim that the store makes in different ways, each as what it adds to a claim
   * of a version: one that names neither an epoch nor a base, which is one statement; one under
   * the epoch 1 of `key`, and one on a base, which are a transaction each.
   */
  private def kindsOfClaim(key: String): Seq[(String, Claim => Claim)] = Seq(
    "a claim that names no epoch and no base" -> ((claim: Claim) => claim),
    "a claim under an epoch" -> ((claim: Claim) => claim.copy(epoch = Some(WriterEpoch(key, 1L)))),
    "a claim on a base" -> ((claim: Claim) => claim.copy(base = Some(claim.version - 1)))
  )

  /** Whether a session waits for the lock that a migration starts with, and has not got it. */
  private def migrationWaits(): Boolean =
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      Using.resource(
        c.prepareStatement(
          "SELECT count(*) FROM pg_locks l JOIN pg_class t ON t.oid = l.relation " +
            "WHERE t.relname = 'schema_version' AND l.mode = 'AccessExclusiveLock' " +
            "AND NOT l.granted"
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { row => row.next(); row.getInt(1) == 1 }
      }
    }

  /** A migration that is being made: a transaction of the owner of the schema. */
  final private class Migrating(connection: Connection) {

    /**
     * Asks for the tables of the commit path to itself, as a migration that alters them does,
     * after the version: it has them at once, unless something that waits for the version
     * holds one of them, and then the two wait for each other.
     */
    def takesItsTables(): Unit = {
      execute(connection, "SET LOCAL lock_timeout = '20s'")
      execute(
        connection,
        "LOCK TABLE delta_coordination.writer_epoch, delta_coordination.commit_entry, " +
          "delta_coordination.coordinated_table IN ACCESS EXCLUSIVE MODE"
      )
    }

    def commit(): Unit = connection.commit()
  }

  /**
   * A migration that starts as the rule has it, and sets the version to `version`: made by
   * `body` while it holds the version to itself.
   */
  private def migratingTo[T](version: Int)(body: Migrating => T): T = {
    val migration = pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database)
    try {
      migration.setAutoCommit(false)
      execute(migration, CoordinationMigrationFiles.LockFirst)
      execute(migration, s"UPDATE delta_coordination.schema_version SET version = $version")
      body(new Migrating(migration))
    } finally {
      Try(migration.rollback())
      migration.close()
      setVersion(PostgresCoordinationStore.SchemaVersion)
    }
  }

  /**
   * Holds every claim of `version` of `table` where it inserts its entry, while `body` runs:
   * an entry of that version is being inserted by another session, which then gives it up.
   */
  private def heldAtItsEntry[T](table: TableUri, version: Long)(body: (() => Unit) => T): T = {
    val holder = pg.connectAsSuperuser(CoordinationSchema.Database)
    try {
      holder.setAutoCommit(false)
      Using.resource(
        holder.prepareStatement(
          "INSERT INTO delta_coordination.commit_entry " +
            "(table_uri, version, temp_path, writer_instance, generation, changes_metadata) " +
            "SELECT table_uri, ?, '.tmp/held', 'held', generation, false " +
            "FROM delta_coordination.coordinated_table WHERE table_uri = ?"
        )
      ) { statement =>
        statement.setLong(1, version)
        statement.setString(2, table.value)
        statement.executeUpdate() shouldBe 1
      }
      body(() => holder.rollback())
    } finally {
      Try(holder.rollback())
      holder.close()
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

  // ---------------------------------------------------------------------------------------------
  // A claim reads the version too (P12.8)
  // ---------------------------------------------------------------------------------------------

  test("a store whose schema was migrated after it opened takes no version, of any kind of claim") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      // The turn that the writer has from before the migration: its epoch is in force.
      store.announce(WriterEpoch(key, 1L), run) shouldBe EpochInForce(1L, Some(run))

      kindsOfClaim(key).foreach { case (kind, of) =>
        withClue(s"$kind: ") {
          val table = registered(store)
          def claim(version: Long): Claim =
            of(CoordinationStoreContract.claim(store, table, version).copy(runId = Some(run)))
          store.take(CoordinationStoreContract.claim(store, table, 0L)) shouldBe TakeResult.Taken
          store.take(claim(1L)) shouldBe TakeResult.Taken

          Seq(built + 1 -> State.Newer, built - 1 -> State.Behind).foreach {
            case (version, state) =>
              withClue(s"with the schema at version $version: ") {
                // Made while the schema is the store's own, which last found it so.
                val next = claim(2L)
                setVersion(version)
                try {
                  // The claim is what reads the version: nothing before it does.
                  val refused = the[CoordinationSchemaException] thrownBy store.take(next)
                  refused.state shouldBe state
                  refused.getMessage should include(s"is at version $version")
                  taken(table) shouldBe Seq(0L, 1L)
                  // And the store answers nothing else from then on.
                  (the[CoordinationSchemaException] thrownBy
                    store.registration(table)).state shouldBe state
                } finally setVersion(built)
              }
          }

          // Not remembered: at its own version again, the turn goes on.
          store.take(claim(2L)) shouldBe TakeResult.Taken
        }
      }
    }
  }

  test("a schema that says no version has no version taken on it") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      store.announce(WriterEpoch(key, 1L), run) shouldBe EpochInForce(1L, Some(run))
      kindsOfClaim(key).foreach { case (kind, of) =>
        withClue(s"$kind: ") {
          val table = registered(store)
          store.take(CoordinationStoreContract.claim(store, table, 0L)) shouldBe TakeResult.Taken
          val claim =
            of(CoordinationStoreContract.claim(store, table, 1L).copy(runId = Some(run)))
          asMigrator(execute(_, "DELETE FROM delta_coordination.schema_version"))
          try {
            val refused = the[CoordinationSchemaException] thrownBy store.take(claim)
            refused.state shouldBe State.Behind
            refused.getMessage should include("is at version none")
            taken(table) shouldBe Seq(0L)
          } finally
            asMigrator(
              execute(_, s"INSERT INTO delta_coordination.schema_version (version) VALUES ($built)")
            )
          store.take(claim) shouldBe TakeResult.Taken
        }
      }
    }
  }

  /** Each kind of claim, sent while a migration holds the version: it waits, and is refused. */
  private def aClaimThatWaitedIsRefused(): Unit = {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    kindsOfClaim(key).foreach { case (kind, of) =>
      withClue(s"$kind: ") {
        Using.resource(new PostgresCoordinationStore(settings)) { store =>
          store.announce(WriterEpoch(key, 1L), run).epoch shouldBe 1L
          val table = registered(store)
          def claim(version: Long): Claim =
            of(CoordinationStoreContract.claim(store, table, version).copy(runId = Some(run)))
          store.take(CoordinationStoreContract.claim(store, table, 0L)) shouldBe TakeResult.Taken
          // Often enough, on the one connection that a store keeps for calls made one after
          // another, for the driver to have its statements prepared in the server and for the
          // server to plan them once for all, as a run of some length has them.
          (1L to Warm).foreach(version => store.take(claim(version)) shouldBe TakeResult.Taken)
          val next = claim(Warm + 1)

          val refused = migratingTo(built + 1) { migration =>
            val claiming = Future(Try(store.take(next)))(ExecutionContext.global)
            waitUntil("the claim waits for the migration, or went past it") {
              waitingForALock() == 1 || claiming.isCompleted
            }
            withClue("the claim did not wait for the migration: ") {
              claiming.isCompleted shouldBe false
            }
            // The claim waits with nothing of its own: the migration has every table that it
            // goes on to alter, and neither waits for the other.
            migration.takesItsTables()
            migration.commit()
            val answered = Await.result(claiming, 1.minute)
            withClue(s"the claim was answered $answered after the migration: ") {
              answered.isFailure shouldBe true
            }
            answered.failed.get
          }

          // It read the version once it had the table of the version: after the migration.
          refused shouldBe a[CoordinationSchemaException]
          refused.asInstanceOf[CoordinationSchemaException].state shouldBe State.Newer
          taken(table) shouldBe (0L to Warm)
        }
      }
    }
  }

  /** An announcement, sent while a migration holds the version: it waits, and is refused. */
  private def anAnnouncementThatWaitedIsRefused(): Unit = {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      (1L to Warm).foreach(epoch =>
        store.announce(WriterEpoch(key, epoch), run).epoch shouldBe epoch
      )

      val refused = migratingTo(built + 1) { migration =>
        val announcing =
          Future(Try(store.announce(WriterEpoch(key, Warm + 1), run)))(ExecutionContext.global)
        waitUntil("the announcement waits for the migration, or went past it") {
          waitingForALock() == 1 || announcing.isCompleted
        }
        withClue("the announcement did not wait for the migration: ") {
          announcing.isCompleted shouldBe false
        }
        migration.takesItsTables()
        migration.commit()
        val answered = Await.result(announcing, 1.minute)
        withClue(s"the announcement was answered $answered after the migration: ") {
          answered.isFailure shouldBe true
        }
        answered.failed.get
      }

      refused shouldBe a[CoordinationSchemaException]
      refused.asInstanceOf[CoordinationSchemaException].state shouldBe State.Newer
      inForce(key) shouldBe Some((Warm, Some(run))): Unit
    }
  }

  test("a claim that waited for a migration, which locks the version first, finds what it left") {
    aClaimThatWaitedIsRefused()
  }

  test("an announcement that waited for a migration, which locks the version first, does too") {
    anAnnouncementThatWaitedIsRefused()
  }

  test("and so do both in a database whose sessions are given another isolation than the store's") {
    // A statement reads what was committed before it had its tables only at READ COMMITTED: at
    // the levels above it, what was committed before its transaction began. The store asks
    // for its level, whatever the database or the role says for the sessions that do not.
    def sessions(set: String, to: String): Unit =
      Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
        execute(
          c,
          s"ALTER DATABASE ${CoordinationSchema.Database} $set default_transaction_isolation$to"
        )
      }
    sessions("SET", " = 'repeatable read'")
    try {
      Using.resource(pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database)) { c =>
        Using.resource(c.createStatement()) { statement =>
          Using.resource(statement.executeQuery("SHOW default_transaction_isolation")) { row =>
            row.next()
            row.getString(1) shouldBe "repeatable read"
          }
        }
      }
      aClaimThatWaitedIsRefused()
      anAnnouncementThatWaitedIsRefused()
    } finally sessions("RESET", "")
  }

  test("a migration that locks the version first waits for a claim in flight, made before it") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    kindsOfClaim(key).foreach { case (kind, of) =>
      withClue(s"$kind: ") {
        Using.resource(new PostgresCoordinationStore(settings)) { store =>
          store.announce(WriterEpoch(key, 1L), run).epoch shouldBe 1L
          val table = registered(store)
          def claim(version: Long): Claim =
            of(CoordinationStoreContract.claim(store, table, version).copy(runId = Some(run)))
          store.take(CoordinationStoreContract.claim(store, table, 0L)) shouldBe TakeResult.Taken
          val inFlight = claim(1L)

          val migration = pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database)
          try
            heldAtItsEntry(table, 1L) { letGo =>
              // The claim read the version, and is held where it inserts its entry.
              val claiming = Future(Try(store.take(inFlight)))(ExecutionContext.global)
              waitUntil("the claim waits for its entry")(waitingForALock() == 1)

              // The migration asks for the version to itself, and waits: the claim holds the
              // table of the version from where it read it until it ends.
              migration.setAutoCommit(false)
              val migrating = Future(Try {
                execute(migration, CoordinationMigrationFiles.LockFirst)
                execute(
                  migration,
                  s"UPDATE delta_coordination.schema_version SET version = ${built + 1}"
                )
                migration.commit()
              })(ExecutionContext.global)
              waitUntil("the migration waits for the claim, or went past it") {
                migrationWaits() || migrating.isCompleted
              }
              withClue("the migration did not wait for the claim in flight: ") {
                migrating.isCompleted shouldBe false
              }

              // The claim ends first, on the schema that it found: it is one made before the
              // migration. Then the migration, and nothing after it is taken by this store.
              letGo()
              Await.result(claiming, 1.minute).get shouldBe TakeResult.Taken
              Await.result(migrating, 1.minute).get
              taken(table) shouldBe Seq(0L, 1L)
              a[CoordinationSchemaException] shouldBe thrownBy(store.take(claim(2L)))
              taken(table) shouldBe Seq(0L, 1L)
            }
          finally {
            Try(migration.rollback())
            migration.close()
            setVersion(built)
          }
        }
      }
    }
  }

  test("and it waits for an announcement in flight, which is one made before it too") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      store.announce(WriterEpoch(key, 1L), run).epoch shouldBe 1L
      val holder = pg.connectAsSuperuser(CoordinationSchema.Database)
      val migration = pg.connect(CoordinationSchema.Migrator, CoordinationSchema.Database)
      try {
        // The announcement waits for the row of its key, as it does for a claim under it.
        holder.setAutoCommit(false)
        Using.resource(
          holder.prepareStatement(
            "SELECT 1 FROM delta_coordination.writer_epoch WHERE epoch_key = ? FOR SHARE"
          )
        ) { statement =>
          statement.setString(1, key)
          statement.executeQuery().next() shouldBe true
        }
        val announcing =
          Future(Try(store.announce(WriterEpoch(key, 2L), run)))(ExecutionContext.global)
        waitUntil("the announcement waits for its row")(waitingForALock() == 1)

        migration.setAutoCommit(false)
        val migrating = Future(Try {
          execute(migration, CoordinationMigrationFiles.LockFirst)
          execute(migration, s"UPDATE delta_coordination.schema_version SET version = ${built + 1}")
          migration.commit()
        })(ExecutionContext.global)
        waitUntil("the migration waits for the announcement, or went past it") {
          migrationWaits() || migrating.isCompleted
        }
        withClue("the migration did not wait for the announcement in flight: ") {
          migrating.isCompleted shouldBe false
        }

        holder.commit()
        Await.result(announcing, 1.minute).get shouldBe EpochInForce(2L, Some(run))
        Await.result(migrating, 1.minute).get
        a[CoordinationSchemaException] shouldBe thrownBy(
          store.announce(WriterEpoch(key, 3L), run)
        )
        inForce(key) shouldBe Some((2L, Some(run)))
      } finally {
        Try(holder.rollback())
        holder.close()
        Try(migration.rollback())
        migration.close()
        setVersion(built)
      }
    }
  }

  test("a claim that took its version is told so, whatever the store finds before it answers") {
    CoordinationSchema.migrate(pg)
    val built = PostgresCoordinationStore.SchemaVersion
    val key = newKey()
    val run = UUID.randomUUID()

    Using.resource(new PostgresCoordinationStore(settings)) { store =>
      store.announce(WriterEpoch(key, 1L), run).epoch shouldBe 1L
      val table = registered(store)
      def claim(version: Long): Claim = CoordinationStoreContract
        .claim(store, table, version)
        .copy(runId = Some(run), epoch = Some(WriterEpoch(key, 1L)))
      store.take(claim(0L)) shouldBe TakeResult.Taken
      val inFlight = claim(1L)

      try
        heldAtItsEntry(table, 1L) { letGo =>
          // The claim read the version, and is held where it inserts its entry.
          val claiming = Future(Try(store.take(inFlight)))(ExecutionContext.global)
          waitUntil("the claim waits for its entry")(waitingForALock() == 1)
          // A migration that does not start with the lock, and so does not wait for the claim.
          // Another thread of the process finds what it left, and the store with it.
          setVersion(built + 1)
          a[CoordinationSchemaException] shouldBe thrownBy(
            store.announce(WriterEpoch(newKey(), 1L), run)
          )

          // The entry of the claim is committed: the version is its own, and it is told so. A
          // refusal here would be of a commit that the table has, or will have.
          letGo()
          Await.result(claiming, 1.minute).get shouldBe TakeResult.Taken
          taken(table) shouldBe Seq(0L, 1L)
        }
      finally setVersion(built)
    }
  }
}
