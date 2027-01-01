package lakehouse.ingestion.it.control

import java.net.ServerSocket
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.sql.Connection

import scala.util.Using

import lakehouse.ingestion.cli.{Main, Migrations}
import lakehouse.ingestion.core.config.{ConfigLoader, Secret, SqlIdentifier}
import lakehouse.ingestion.engine.control.{ControlSchema, DatabaseFailure, ObservabilitySchema}
import lakehouse.ingestion.it.support.{BootstrappedPostgres, ControlPlaneSchema}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.logstore.coordination.PostgresCoordinationStore
import org.scalatest.{BeforeAndAfterAll, EitherValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `migrate` against a database as the bootstrap leaves it: schemas that are there
 * and empty, and the roles of ADR-0013 §3, each with its own password.
 *
 * The tests are the life of one database, in the order they are written: before it is
 * migrated, migrated, migrated again, and at a version that is not the application's.
 */
final class MigrateCommandSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()

  /**
   * The versions of the two schemas that the application was built for, as the application has
   * them: a test that wrote them down would be broken by the next migration, and pin nothing more.
   */
  private val Control = ControlSchema.Version
  private val Coordination = PostgresCoordinationStore.SchemaVersion
  private val Observability = ObservabilitySchema.Version

  /** How many migrations the command says it applied. */
  private def applied(migrations: Int): String =
    if (migrations == 1) "1 migration applied" else s"$migrations migrations applied"

  override def beforeAll(): Unit = pg.jdbcUrl(Database): Unit

  override def afterAll(): Unit = pg.stop()

  private def as[T](role: String)(body: Connection => T): T =
    Using.resource(pg.connect(role, Database))(body)

  private def tables(schema: String): Seq[String] = as(BootstrappedPostgres.Superuser) { c =>
    query(c, "SELECT tablename FROM pg_tables WHERE schemaname = ? ORDER BY 1", schema).map(_.head)
  }

  private def migrateAs(user: String, password: String): Ran =
    command(Map(PasswordVariable -> password))(
      "migrate",
      "--profile",
      profile(pg).toString,
      "--password",
      s"env:$PasswordVariable",
      "--user",
      user
    )

  test("before it is migrated, the engine finds no schema it can work on, and says what to do") {
    as(Engine) { c =>
      ControlSchema.verify(c).left.value shouldBe
        "the schema control has no version that this role can read: apply the migrations " +
        "(the command migrate) before the application runs"
    }
  }

  test("a password that is not the migrator's ends in 4, and nothing is made") {
    val ran = migrateAs(Migrator, "not-the-password-0f3a")

    ran.exit shouldBe Main.Exit.Permanent
    ran.errors.head should startWith("error: the schema control was not migrated: ")
    ran.err should include("password authentication failed")
    ran.err should include("28P01")
    (ran.out + ran.err) should not include "not-the-password-0f3a"
    ran.out shouldBe empty
    tables("control") shouldBe empty
    tables("delta_coordination") shouldBe empty
  }

  test("a role that does not own the schemas migrates nothing") {
    // The engine's own role, with its own password: it is let in, and may define nothing.
    val ran = migrateAs(Engine, pg.password(Engine))

    ran.exit shouldBe Main.Exit.Permanent
    ran.errors.head should startWith("error: the schema control was not migrated: ")
    ran.err should include("42501")
    tables("control") shouldBe empty
  }

  test("a database that is not there ends in 3: running again may do") {
    val closed = Using.resource(new ServerSocket(0))(_.getLocalPort)
    val nowhere = profile(pg, url = Some(s"jdbc:postgresql://localhost:$closed/ingestion_control"))

    val ran = command(Map(PasswordVariable -> pg.password(Migrator)))(
      "migrate",
      "--profile",
      nowhere.toString,
      "--password",
      s"env:$PasswordVariable"
    )

    ran.exit shouldBe Main.Exit.Transient
    ran.errors.head should startWith("error: the schema control was not migrated: ")
    ran.err should include("08001")
    ran.out shouldBe empty
  }

  test("migrate brings the schemas to the versions that the application needs") {
    val ran = ControlPlaneSchema.migrate(pg)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    // One migration for each version, from the first: an empty schema has them all applied. The
    // views of observability last, as they are over the two others (P11.5).
    ran.lines shouldBe Seq(
      s"control: version $Control, ${applied(Control)} (${pg.jdbcUrl(Database)})",
      s"delta_coordination: version $Coordination, ${applied(Coordination)} " +
        s"(${pg.jdbcUrl(Database)})",
      s"observability: version $Observability, ${applied(Observability)} " +
        s"(${pg.jdbcUrl(Database)})"
    )
    (ran.out + ran.err) should not include pg.password(Migrator)

    tables("control") shouldBe Seq(
      "backfill",
      "compaction_found",
      "config_snapshot",
      "control_plane",
      "deletion",
      "deletion_result",
      "flyway_schema_history",
      "ingestion_batch",
      "ingestion_run",
      "processed_file",
      "saved_state",
      "schema_version",
      "source_lease",
      "source_state",
      "state_change_log",
      "state_recovery",
      "vacuum_found"
    )
    // What the engine checks, and what the LogStore checks, each as its own role.
    as(Engine)(c => ControlSchema.verify(c) shouldBe Right(()))
    as("ingest_coordination") { c =>
      query(c, "SELECT version FROM delta_coordination.schema_version") shouldBe
        Seq(Seq(PostgresCoordinationStore.SchemaVersion.toString))
    }
    // The version that the application was built for is that of the last of its migrations.
    as(Migrator) { c =>
      query(
        c,
        "SELECT max(version::int)::text, count(*)::text FROM control.flyway_schema_history " +
          "WHERE success"
      ) shouldBe Seq(Seq(Control.toString, Control.toString))
    }
  }

  test("migrating again changes nothing, with the password in a file as a deployment has it") {
    val secret = Files.createTempFile("migrator-", ".secret")
    secret.toFile.deleteOnExit()
    // As `echo` leaves it: with a line break that is not the password's.
    Files.write(secret, (pg.password(Migrator) + "\n").getBytes(UTF_8))

    val ran =
      command(Map.empty)(
        "migrate",
        "--profile",
        profile(pg).toString,
        "--password",
        s"file:$secret"
      )

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.lines shouldBe Seq(
      s"control: version $Control, nothing to apply (${pg.jdbcUrl(Database)})",
      s"delta_coordination: version $Coordination, nothing to apply (${pg.jdbcUrl(Database)})",
      s"observability: version $Observability, nothing to apply (${pg.jdbcUrl(Database)})"
    )
  }

  test("a migration that changed after it was applied is refused in 4, by its version") {
    // What a database migrated from a branch meets when the branch changes a migration that it
    // had applied, if only in a comment: Flyway keeps a checksum of each, and its file has
    // another. The guide says what to do (running-a-source.md), and quotes this.
    val kept = as(Migrator)(c =>
      query(
        c,
        "SELECT checksum::text FROM control.flyway_schema_history WHERE version = ?",
        Control.toString
      )
    ).head.head
    def checksum(to: String): Int = as(Migrator)(c =>
      update(
        c,
        s"UPDATE control.flyway_schema_history SET checksum = $to WHERE version = ?",
        Control.toString
      )
    )

    try {
      checksum("checksum # 1") shouldBe 1

      val ran = migrateAs(Migrator, pg.password(Migrator))

      withClue(ran.err)(ran.exit shouldBe Main.Exit.Permanent)
      ran.errors.head should startWith("error: the schema control was not migrated: ")
      ran.err should include(s"Migration checksum mismatch for migration version $Control")
      // The checksum of the file, which a change of its comments alone may be given (the guide).
      ran.err should include(s"-> Resolved locally    : $kept")
      ran.out shouldBe empty
    } finally (checksum(kept) shouldBe 1): Unit
  }

  test("the engine refuses a schema that is behind it, and one that is ahead of it") {
    def at(version: Int): Either[String, Unit] = {
      as(Migrator)(c =>
        update(c, s"UPDATE control.schema_version SET version = $version")
      ) shouldBe 1
      as(Engine)(ControlSchema.verify)
    }

    try {
      at(Control - 1).left.value shouldBe
        s"the schema control is at version ${Control - 1}, and this application needs version " +
        s"$Control: apply the " +
        "migrations (the command migrate) before it runs"
      at(Control + 1).left.value shouldBe
        s"the schema control is at version ${Control + 1}, and this application was built for " +
        s"version $Control: " +
        "it is older than the database, and must be upgraded before it runs"
    } finally (at(ControlSchema.Version) shouldBe Right(())): Unit
  }

  test("migrations that do not make the version the application needs are refused") {
    // An application put together from a LogStore and an engine of two different builds.
    val loaded = ConfigLoader.loadProfile(profile(pg)).value.value
    val control = Migrations.targets(loaded).head.copy(version = Control + 1)

    val refused = Migrations
      .migrate(control, SqlIdentifier.parse(Migrator).value, new Secret(pg.password(Migrator)))

    refused.left.value shouldBe DatabaseFailure.Refused(
      s"the schema control is at version '$Control' with every migration applied, and this " +
        s"application needs version ${Control + 1}: it was not built whole"
    )
  }

  test(
    "a schema that the bootstrap did not make is not made, until the SQL of the guide makes it"
  ) {
    // A database as the bootstrap left it before P11.5, which made neither the schema
    // observability nor its reader (D-213), in a server of its own: the roles are the server's.
    val old = BootstrappedPostgres.start()
    def superuser[T](body: Connection => T): T =
      Using.resource(old.connectAsSuperuser(Database))(body)
    def observability: Seq[Seq[String]] = superuser(c =>
      query(c, "SELECT nspname::text FROM pg_namespace WHERE nspname = 'observability'")
    )

    try {
      superuser { c =>
        update(c, "DROP SCHEMA observability")
        update(c, "REVOKE CONNECT ON DATABASE ingestion_control FROM ingest_reader")
        update(c, "DROP ROLE ingest_reader")
        // The bootstrap gives the migrator no schema of its own making, and Flyway would be
        // refused one. With it, what makes no schema is migrate, as D-213 says, and not the
        // privileges of a database that another deployment may give otherwise.
        update(c, "GRANT CREATE ON DATABASE ingestion_control TO ingest_migrator")
      }: Unit

      val refused = ControlPlaneSchema.migrate(old)

      // The two schemas that the bootstrap made are migrated, before the views, which are over
      // them; Flyway is refused the table of its history in the schema that is not there.
      withClue(refused.err)(refused.exit shouldBe Main.Exit.Permanent)
      refused.lines shouldBe Seq(
        s"control: version $Control, ${applied(Control)} (${old.jdbcUrl(Database)})",
        s"delta_coordination: version $Coordination, ${applied(Coordination)} " +
          s"(${old.jdbcUrl(Database)})"
      )
      refused.errors.head should startWith("error: the schema observability was not migrated: ")
      refused.err should include("3F000")
      refused.err should include("schema \"observability\" does not exist")
      observability shouldBe empty

      // What the guide gives to whoever keeps the database (running-a-source.md), as it gives it:
      // psql as the superuser in the container, with the password of the reader from its secret.
      val made = old.exec(
        "bash",
        "-c",
        """psql -v ON_ERROR_STOP=1 -U postgres -d ingestion_control \
          |  -v pw="$(cat /run/secrets/ingest_reader_password)" 2>&1 <<'SQL'
          |CREATE ROLE ingest_reader LOGIN PASSWORD :'pw';
          |GRANT CONNECT ON DATABASE ingestion_control TO ingest_reader;
          |CREATE SCHEMA observability AUTHORIZATION ingest_migrator;
          |SQL""".stripMargin
      )
      made shouldBe "CREATE ROLE\nGRANT\nCREATE SCHEMA"

      val ran = ControlPlaneSchema.migrate(old)

      withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
      ran.lines shouldBe Seq(
        s"control: version $Control, nothing to apply (${old.jdbcUrl(Database)})",
        s"delta_coordination: version $Coordination, nothing to apply (${old.jdbcUrl(Database)})",
        s"observability: version $Observability, ${applied(Observability)} " +
          s"(${old.jdbcUrl(Database)})"
      )
      // The reader of the views, as the guide made it, reads them.
      Using.resource(old.connect("ingest_reader", Database))(c =>
        query(c, "SELECT count(*)::text FROM observability.runs")
      ) shouldBe Seq(Seq("0"))
    } finally old.stop()
  }

  test("the schemas of the profile are those of a deployment, each in its database") {
    val loaded = ConfigLoader.loadProfile(profile(pg)).value.value

    Migrations.targets(loaded).map(target => (target.schema, target.version)) shouldBe
      Seq(
        "control" -> ControlSchema.Version,
        "delta_coordination" -> PostgresCoordinationStore.SchemaVersion,
        "observability" -> ObservabilitySchema.Version
      )
    // The views are in the database of the control plane, wherever the coordination is.
    Migrations.targets(loaded).map(_.connection) shouldBe
      Seq(loaded.databases.control, loaded.databases.coordination, loaded.databases.control)
  }
}
