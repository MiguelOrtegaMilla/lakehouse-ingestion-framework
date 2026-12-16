package lakehouse.ingestion.cli

import java.sql.SQLException

import scala.util.Using

import lakehouse.ingestion.core.config.{DatabaseConnection, Profile, Secret, SqlIdentifier}
import lakehouse.ingestion.engine.control.{
  ControlSchema,
  DatabaseFailure,
  Leases,
  MigrationLock,
  ObservabilitySchema,
  PostgresJdbc
}
import lakehouse.ingestion.logstore.coordination.PostgresCoordinationStore
import org.flywaydb.core.Flyway
import org.flywaydb.core.api.FlywayException
import org.postgresql.ds.PGSimpleDataSource

/**
 * Applies the migrations of the schemas of a deployment: the control plane's, which the engine
 * ships, and the commit coordination's, which the LogStore ships (ADR-0003, ADR-0004); and then
 * those of the views of lineage and observability over them, which the engine ships too, in the
 * database of the control plane (discovery §17, P11.5).
 *
 * It is the one place that runs DDL, and it runs it as the role that owns the schemas, which no
 * other part of the application connects as (ADR-0013 §3). The engine and the LogStore only
 * check the version they find, and refuse to work on another.
 *
 * Each schema has its own history, kept by Flyway in the schema itself, so each is migrated
 * apart, whether the control plane and the coordination are in one database or in two.
 *
 * '''They are migrated with every run stopped''' (ADR-0003): a process that was started before
 * works by the version that it found. Where there is anything to apply, a lease that is held has
 * the whole refused, before any schema is touched, and no run takes one until the last schema is
 * migrated (`MigrationLock`).
 */
object Migrations {

  /**
   * A schema to migrate.
   *
   * @param migrations where its migrations are, on the classpath
   * @param version the version that this application needs it at: that of its last migration
   * @param connection where it is. The role and the password of the profile are not used
   */
  final case class Target(
      schema: String,
      migrations: String,
      version: Int,
      connection: DatabaseConnection
  )

  /** The schemas of a deployment, in the databases that its profile says. */
  def targets(profile: Profile): Seq[Target] = Seq(
    Target(
      ControlSchema.Name,
      ControlSchema.Migrations,
      ControlSchema.Version,
      profile.databases.control
    ),
    Target(
      "delta_coordination",
      "classpath:db/migration/delta_coordination",
      PostgresCoordinationStore.SchemaVersion,
      profile.databases.coordination
    ),
    // Last, as its views are over the two others.
    Target(
      ObservabilitySchema.Name,
      ObservabilitySchema.Migrations,
      ObservabilitySchema.Version,
      profile.databases.control
    )
  )

  /**
   * @param applied how many migrations were applied now; none, if the schema was up to date
   * @param version the version the schema is at
   */
  final case class Migrated(schema: String, applied: Int, version: String)

  /** Why the schemas of a deployment were not all migrated. */
  sealed trait Stopped {
    def message: String
  }

  /** A schema was not migrated, or a database could not be asked. Those before it were. */
  final case class Failed(failure: DatabaseFailure) extends Stopped {
    override def message: String = failure.message
  }

  /** A run holds a lease, or died and left it to run out: nothing was migrated. */
  final case class RunsGoingOn(leases: Seq[Leases.Lease]) extends Stopped {
    override def message: String = {
      val held =
        for (lease <- leases; holder <- lease.holder)
          yield s"${lease.key} by the run ${holder.run} (${holder.instance}) until " +
            holder.expiresAt
      "nothing was migrated: the schemas are migrated with every run stopped, and a run that " +
        s"may be going on holds a lease: ${held.mkString("; ")}. Stop the runs, and run " +
        "migrate again. The lease of a run that died runs out by itself at that time, by the " +
        "clock of the database"
    }
  }

  /**
   * Brings every schema of a deployment to the version of this application, in their order. The
   * first that fails ends it, and what was migrated before it stays migrated, which running it
   * again finds.
   *
   * Where there is nothing to apply, no run is in the way, and none is kept from its lease.
   *
   * @param migrated told of each schema once it is migrated
   */
  def migrateAll(profile: Profile, user: SqlIdentifier, password: Secret)(
      migrated: (Target, Migrated) => Unit
  ): Either[Stopped, Unit] = {
    val all = targets(profile)
    def each(stillAlone: Target => Either[DatabaseFailure, Unit]): Either[Stopped, Unit] =
      inOrder(all) { target =>
        for {
          _ <- stillAlone(target)
          done <- migrate(target, user, password)
        } yield migrated(target, done)
      }.map(_ => ())

    inOrder(all)(hasPending(_, user, password)).flatMap { pending =>
      if (pending.contains(true)) withNoRun(profile.databases.control, user, password)(each)
      else each(_ => Right(()))
    }
  }

  /** `body` of each target in turn, up to the first that fails. */
  private def inOrder[A](
      targets: Seq[Target]
  )(body: Target => Either[DatabaseFailure, A]): Either[Stopped, Vector[A]] =
    targets.foldLeft[Either[Stopped, Vector[A]]](Right(Vector.empty)) {
      case (Right(done), target) => body(target).map(done :+ _).left.map(Failed(_))
      case (failed, _) => failed
    }

  /**
   * Runs `body` with no run holding a lease and none able to take one, by a lock that a
   * connection of its own has for as long as `body` takes (`MigrationLock`).
   *
   * @param body is given what to ask before each schema: whether the connection, and the lock
   *   with it, is still there
   */
  private def withNoRun(control: DatabaseConnection, user: SqlIdentifier, password: Secret)(
      body: (Target => Either[DatabaseFailure, Unit]) => Either[Stopped, Unit]
  ): Either[Stopped, Unit] = {
    val source = sourceOf(control, user, password)
    source.setTcpKeepAlive(true)
    try
      Using.resource(source.getConnection) { connection =>
        MigrationLock.takeAlone(connection)
        val held = Leases.live(connection)
        if (held.nonEmpty) Left(RunsGoingOn(held))
        else
          body { target =>
            Either.cond(
              connection.isValid(StillThereSeconds),
              (),
              DatabaseFailure.Unreachable(
                s"the schema ${target.schema} was not migrated: the connection that keeps runs " +
                  "from starting meanwhile was lost. Run migrate again"
              )
            )
          }
      }
    catch {
      case e: SQLException =>
        val what = s"the schema ${ControlSchema.Name} was not migrated: it could not be asked " +
          "for the runs that are going on"
        Left(Failed(DatabaseFailure.of(what, e, DatabaseFailure.said(e))))
    }
  }

  private val StillThereSeconds = 10

  /** Whether a schema has a migration to apply. */
  private def hasPending(
      target: Target,
      user: SqlIdentifier,
      password: Secret
  ): Either[DatabaseFailure, Boolean] =
    try Right(flyway(target, user, password).info().pending().nonEmpty)
    catch { case e: FlywayException => Left(failure(target, e)) }

  /**
   * Brings a schema to the version of this application.
   *
   * A migration is applied whole or not at all: PostgreSQL runs DDL in a transaction, and Flyway
   * gives each migration one. Two runs at once do no harm either, since Flyway takes a lock of
   * the database for the time it works.
   *
   * @param user the role that owns the schema
   */
  def migrate(
      target: Target,
      user: SqlIdentifier,
      password: Secret
  ): Either[DatabaseFailure, Migrated] =
    try {
      val result = flyway(target, user, password).migrate()

      val version = Option(result.targetSchemaVersion)
        .orElse(Option(result.initialSchemaVersion))
        .getOrElse("")
      if (version == target.version.toString)
        Right(Migrated(target.schema, result.migrationsExecuted, version))
      else
        Left(
          DatabaseFailure.Refused(
            s"the schema ${target.schema} is at version '$version' with every migration applied, " +
              s"and this application needs version ${target.version}: it was not built whole"
          )
        )
    } catch {
      case e: FlywayException => Left(failure(target, e))
    }

  private def flyway(target: Target, user: SqlIdentifier, password: Secret): Flyway =
    Flyway
      .configure(getClass.getClassLoader)
      .dataSource(sourceOf(target.connection, user, password))
      .locations(target.migrations)
      .defaultSchema(target.schema)
      // The schema is the bootstrap's, with its owner. One that is not there is a deployment
      // that was not bootstrapped, and is not to be made here with whatever owner this is.
      .createSchemas(false)
      .failOnMissingLocations(true)
      // The command is run again when it fails; it does not wait on its own.
      .connectRetries(0)
      .load()

  private def sourceOf(
      connection: DatabaseConnection,
      user: SqlIdentifier,
      password: Secret
  ): PGSimpleDataSource = {
    val source = new PGSimpleDataSource()
    source.setUrl(connection.url.value)
    PostgresJdbc.forMigrations(connection).foreach { case (name, value) =>
      source.setProperty(name, value)
    }
    source.setUser(user.value)
    source.setPassword(password.reveal)
    source
  }

  private def failure(target: Target, e: FlywayException): DatabaseFailure = {
    // Flyway's message has the database's own, the state, and the statement of a migration that
    // failed. Its rules of dashes are for a terminal that this is not.
    val said = Option(e.getMessage)
      .getOrElse(e.getClass.getSimpleName)
      .linesIterator
      .map(_.trim)
      .filter(line => line.nonEmpty && !line.forall(_ == '-'))
      .mkString("\n  ")
    DatabaseFailure.of(s"the schema ${target.schema} was not migrated", e, said)
  }
}
