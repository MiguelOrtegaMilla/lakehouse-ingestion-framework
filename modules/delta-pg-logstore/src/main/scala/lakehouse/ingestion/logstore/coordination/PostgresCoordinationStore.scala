package lakehouse.ingestion.logstore.coordination

import java.io.IOException
import java.sql.{Connection, PreparedStatement, ResultSet, SQLException, Types}
import java.util.{Objects, UUID}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.duration._
import scala.util.Using

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}

/**
 * The coordination schema is missing, cannot be read, or is not the version this LogStore was
 * built for (ADR-0004, deviation 10). Nothing was read or written. It is a deployment error:
 * retrying does not help. Applying the migrations does, unless the schema is newer than the
 * LogStore, and the process is what is behind.
 *
 * @param state which of those it is, for a caller to say what mends it
 */
final class CoordinationSchemaException(
    val state: CoordinationSchemaException.State,
    message: String,
    cause: Throwable = null
) extends IOException(message, cause)

object CoordinationSchemaException {

  /** What the schema is to the LogStore. */
  sealed trait State

  object State {

    /** Missing, or not readable by the role of the LogStore: the migrations make it, and grant it. */
    case object Missing extends State

    /** At a version before the one that the LogStore was built for: the migrations bring it to it. */
    case object Behind extends State

    /** At a version after it: a migration changes nothing, and the application is to be newer. */
    case object Newer extends State
  }
}

/**
 * The `CoordinationStore` in PostgreSQL, on schema `delta_coordination` (ADR-0004 §3.1).
 *
 * '''Every operation but one is one statement, or an insert that does nothing on conflict
 * followed by a read.''' Each runs in its own transaction, at `READ COMMITTED`, which the
 * pool asks for. That is enough: an `INSERT … ON CONFLICT DO NOTHING` waits for a concurrent
 * insert of the same key to commit or roll back before it answers, so the primary key
 * linearises the claims, and nothing on this path deletes the row that the following read looks
 * for. No operation needs two rows to change together. Registering a table and taking its first
 * version are two operations: a registered table without entries is a harmless state, and the
 * foreign key rules out the opposite order.
 *
 * '''A claim that names an epoch or a base is the one: a transaction of its own.''' Under an
 * epoch (ADR-0019), it locks the row of its key, shared, reads the epoch in force there, and
 * inserts its entry only if that epoch is its own. An announcement updates that row, so the two
 * wait for each other: an announcement returns once every claim that read the epoch before it
 * has committed its entry or given up, and a claim that waited for an announcement reads what
 * it announced. Claims of one key do not wait for each other. A claim that names no epoch locks
 * nothing. One that is held to the epochs of other keys as well (ADR-0033 §3) locks the row of
 * each, its own among them, in the order of the keys, and inserts its entry only if every epoch
 * is the one in force: an announcement locks one row and waits for no other, and the claims
 * take theirs in one order, so none waits for another that waits for it.
 *
 * '''A claim that names a base''' (ADR-0026), once its INSERT has taken the version, looks at
 * the entries between its base and its version, by the primary key, and undoes the INSERT if
 * one may have changed the table. It locks nothing for that: a version
 * is claimed only once the one before it is taken, and the commit path cannot rewrite what an
 * entry says, so those entries are what they will be. A claim that names neither an epoch nor
 * a base is the one statement that it was.
 *
 * '''A claim and an operator's change exclude each other in the database.''' An entry refers to
 * its table's registration by generation. The foreign key check of the `INSERT` waits for a
 * change of that registration that is in flight, and fails if the change commits: no statement
 * here locks a registration, and the role of the commit path could not.
 *
 * '''A claim that is a transaction bounds how long its process may keep it waiting.''' Between
 * two of its statements its session is idle in the transaction, holding what it locked and
 * inserted: the epochs of its keys, which every announcement of them waits for, and its version,
 * which every other claim of it waits for. No statement bounds that, and a process that stops
 * there (`SIGSTOP`, a JVM that the machine suspends, a network cut with no reset) would keep
 * them for as long as its session lasts. So the transaction says, as its first statement and
 * for itself alone, how long the server lets it be idle (`claimIdleTimeout`): past that the
 * server ends the session, and the transaction is rolled back. Nothing of the claim is left: a
 * claim is its INSERT, and the INSERT is undone with the rest. The process that comes back
 * finds its connection gone and the claim failed, and makes it again, with its epochs asked
 * again (`RetryPolicy`). It is bound by `SET LOCAL` and not for the session: a connection of
 * the pool goes back to it unbounded, and the transactions of maintenance, which are of this
 * class too, have no such bound.
 *
 * '''Fail closed.''' Every SQL error becomes an `IOException`. Waiting is bounded four times
 * over: for a connection, for a lock or a slow statement (by the server), for a server or a
 * network that stops answering (by the socket), and for a process that stops in the middle of a
 * claim (by the server).
 *
 * '''Nothing is opened until the first operation.''' Delta creates LogStores freely, and in
 * tasks that never touch a `_delta_log` (ADR-0004 §3.9). The first operation opens the pool,
 * resolves the password reference in this JVM, and checks the schema version.
 *
 * '''The schema version is read again with each epoch that is announced and with each version
 * that is claimed''' (ADR-0036, As built P12.8): by the statement that announces, and by the
 * first statement of a claim, which is its only one for a claim that names no epoch and no
 * base. Neither does anything on a schema of another version. A process lives longer than its
 * first operation, and the schema may be migrated under one that was not stopped for it,
 * against the rule: such a process takes no turn at any work from then on, since a writer
 * announces its epoch before it asks a table anything, and the turn that it had takes no
 * version more. A store that found another version, or whose statement the database refused,
 * reads the version again before its next operation, and that one answers nothing on a version
 * that is not its own.
 *
 * '''Each of the two holds the table of the version, shared, until it ends''': the announcement
 * for its statement, the claim for its transaction. A migration of this schema starts by asking
 * for that table to itself (`CoordinationMigrationFilesSpec` holds every one after V7 to it),
 * so it waits for the claims and the announcements in flight, which are of the schema of
 * before, and those that come after it wait for it, with nothing else locked, and read the
 * version that it left: at `READ COMMITTED`, a statement reads what was committed before it had
 * its tables. So this code takes no version and announces no epoch on the schema that a
 * migration which keeps to that left. A claim whose entry was committed before the migration
 * is one made before it, and is published and marked after: what reads no version each time is
 * what takes no turn and no version, a read, a registration, the mark of an entry that was
 * published, a taint. A process of a build that has no such statements is held by none of
 * this (ADR-0036, As built P12.8).
 *
 * @param environment how the password reference looks up a variable
 */
final class PostgresCoordinationStore(
    settings: CoordinationSettings,
    environment: String => Option[String] = sys.env.get
) extends CoordinationStore
    with AutoCloseable {

  import PostgresCoordinationStore._

  // Not cached if opening fails, for instance on a secret that cannot be read yet: the next
  // operation tries again.
  private lazy val pool: HikariDataSource = openPool(settings, environment)
  @volatile private var poolOpened = false
  // The schema was found at the version of this code, and nothing has put that in doubt since
  // it was read: the two counts are equal. A statement that puts it in doubt counts one more
  // (`readTheVersionAgain`), so a read of the version that was under way when it did, on
  // another thread, and found the version of before, leaves the store to read it again.
  private val versionDoubted = new AtomicLong(0L)
  private val versionFoundAt = new AtomicLong(-1L)

  override def registration(table: TableUri): Option[Registration] =
    run(s"read the registration of $table")(readRegistration(_, table))

  override def register(
      table: TableUri,
      registeredVersion: Long,
      deltaTableId: Option[String]
  ): RegisterResult = {
    require(
      registeredVersion >= Registration.NotYetCreated,
      s"not a registered version: $registeredVersion"
    )
    run(s"register $table") { connection =>
      val generation = query(connection, Register) { statement =>
        statement.setString(1, table.value)
        statement.setLong(2, registeredVersion)
        deltaTableId match {
          case Some(id) => statement.setString(3, id)
          case None => statement.setNull(3, Types.VARCHAR)
        }
      }(_.getLong("generation"))
      generation match {
        case Some(assigned) =>
          RegisterResult.Registered(
            Registration(table, registeredVersion, deltaTableId, taintReason = None, assigned)
          )
        case None =>
          RegisterResult.AlreadyRegistered(readRegistration(connection, table).getOrElse {
            // Only maintenance deletes registrations, and not while writers are running.
            throw new IOException(s"the registration of $table was deleted while it was being read")
          })
      }
    }
  }

  override def entry(table: TableUri, version: Long): Option[CommitEntry] =
    run(s"read entry $version of $table")(readEntry(_, table, version))

  override def latestEntry(table: TableUri): Option[CommitEntry] =
    run(s"read the latest entry of $table") { connection =>
      query(connection, LatestEntry)(_.setString(1, table.value))(toEntry(table, _))
    }

  override def take(claim: Claim): TakeResult = {
    val action = s"take version ${claim.version} of ${claim.table}"
    if (claim.epoch.isEmpty && claim.base.isEmpty)
      run(action)(connection => settled(connection, claim, insertAtItsVersion(connection, claim)))
    else {
      // The lock on the epoch, the INSERT and the look at the entries after the base are one
      // transaction. An announcement of a later epoch waits for it to end, and finds the entry
      // there; one that got to the row first is waited for, and what it announced is what the
      // lock reads.
      val attempt = transactionUnless[Attempt](action) { connection =>
        // First, for this transaction alone: the server ends it if its process stops in it.
        // And the version of the schema, which the transaction holds as it is until it ends.
        onItsVersion {
          query(connection, BoundIdleClaim)(
            _.setString(1, settings.claimIdleTimeout.toMillis.toString)
          )(row => Option(row.getObject(2, classOf[Integer])).map(_.intValue)).flatten
        }
        // Every epoch that the claim is held to, in the order of the keys. The first that is
        // not in force ends the claim: no row after it is locked for a claim that takes nothing.
        val outOfTurn = (claim.epoch.toSeq ++ claim.alsoHeldTo)
          .sortBy(_.key)
          .iterator
          .map { epoch =>
            val inForce = query(connection, LockEpoch)(_.setString(1, epoch.key))(inForceOf)
            // In force, and this run's: an epoch is of the writer that announced it.
            val itsOwn = inForce.exists(held => claim.runId.exists(held.isOf(epoch, _)))
            Option.when(!itsOwn)(OutOfTurn(epoch, inForce))
          }
          .collectFirst { case Some(refused) => refused }
        outOfTurn.toLeft(()).flatMap { _ =>
          insert(connection, claim) match {
            // The foreign key ended the transaction: there is nothing to keep.
            case None => Left(Inserted(None))
            // The entry is this claim's, and goes only if nothing changed after the base: the
            // entries below the version are what they will be (ADR-0026 §7).
            case inserted @ Some(1) =>
              changedSinceBase(connection, claim).map(Changed(_)).toLeft(Inserted(inserted))
            case rows => Right(Inserted(rows))
          }
        }
      }
      attempt match {
        // The entry is committed, and the version is this claim's: it is told so as it is,
        // with nothing more asked of the store, which may have found another version of its
        // schema meanwhile and would refuse a commit that the table has.
        case Inserted(Some(1)) => TakeResult.Taken
        case Inserted(rows) => run(action)(settled(_, claim, rows))
        // Unless the version is this claim's already: an earlier call took it while its epoch
        // was in force, and its reply was lost. The commit exists, and its writer is told so,
        // whatever was announced since.
        case OutOfTurn(epoch, inForce) =>
          val owned = run(action)(readEntry(_, claim.table, claim.version))
            .exists(_.tempPath == claim.tempPath)
          if (owned) TakeResult.Taken
          else
            inForce match {
              // The number is the one in force, and so the writer is another.
              case Some(held) if held.epoch == epoch.epoch =>
                TakeResult.EpochOfAnotherWriter(epoch, held.announcedBy)
              case _ if claim.epoch.contains(epoch) =>
                TakeResult.EpochNotInForce(inForce.map(_.epoch))
              case _ => TakeResult.OtherEpochNotInForce(epoch, inForce.map(_.epoch))
            }
        // The INSERT was this call's: an earlier one would have left it nothing to insert.
        case Changed(version) => TakeResult.ChangedSinceBase(version)
      }
    }
  }

  override def announce(epoch: WriterEpoch, by: UUID): EpochInForce = {
    Objects.requireNonNull(by, "an epoch is announced by a run")
    run(s"announce $epoch") { connection =>
      // The version of the schema as the statement that announces finds it, and what that
      // statement announced, which is nothing on a schema of another version.
      var announced = Option.empty[EpochInForce]
      onItsVersion {
        query(connection, Announce) { statement =>
          statement.setString(1, epoch.key)
          statement.setLong(2, epoch.epoch)
          statement.setObject(3, by)
          statement.setInt(4, SchemaVersion)
        } { row =>
          announced = Option(row.getObject(2, classOf[java.lang.Long])).map { inForce =>
            EpochInForce(inForce.longValue, Option(row.getObject(3, classOf[UUID])))
          }
          row.getInt(1)
        }
      }
      // Nothing announced: the epoch in force is this one or a later one, and stays, with the
      // writer that it is of. Which may be this one, in a call whose reply was lost.
      announced
        .orElse(query(connection, ReadEpoch)(_.setString(1, epoch.key))(inForceOf))
        .getOrElse {
          // Nobody but the owner of the schema deletes an epoch (V7), and not while its
          // writers are running.
          throw new IOException(s"the epoch of ${epoch.key} was deleted while it was announced")
        }
    }
  }

  override def epochsInForce(): Map[String, EpochInForce] =
    run("read the epochs in force") { connection =>
      queryAll(connection, ReadEpochs)(_ => ())(row => row.getString(3) -> inForceOf(row)).toMap
    }

  override def complete(table: TableUri, version: Long, tempPath: String): Boolean =
    run(s"complete entry $version of $table") { connection =>
      update(connection, Complete) { statement =>
        statement.setString(1, table.value)
        statement.setLong(2, version)
        statement.setString(3, tempPath)
      } == 1
    }

  override def taint(table: TableUri, reason: String): Unit =
    run(s"taint $table") { connection =>
      try
        update(connection, Taint) { statement =>
          statement.setString(1, table.value)
          statement.setString(2, reason)
        }: Unit
      catch {
        case e: SQLException if e.getSQLState == ForeignKeyViolation =>
          throw new IOException(s"cannot taint $table: it is not registered", e)
      }
    }

  /** Closes this store's pool. A store shared by the JVM is never closed; tests close theirs. */
  override def close(): Unit = if (poolOpened) pool.close()

  /** Runs `body` on a pooled connection; every failure leaves as an `IOException`. */
  private def run[T](action: String)(body: Connection => T): T =
    try
      Using.resource(connect()) { connection =>
        verifySchema(connection)
        body(connection)
      }
    catch {
      case e: IOException => throw e
      case e: SQLException =>
        throw new IOException(s"coordination store: cannot $action: ${e.getMessage}", e)
    }

  /**
   * Runs `body` in one transaction of its own: all of what it changes, or none. For the
   * operations of this package that change more than one row at a time, which the commit path
   * never does.
   */
  private[coordination] def transaction[T](action: String)(body: Connection => T): T =
    transactionUnless(action)(connection => Right(body(connection)))

  /**
   * As `transaction`, for a change that `body` may call off once it has looked: `Right` keeps
   * what it changed, `Left` takes all of it back.
   *
   * What broke the transaction is what is reported. A connection that was lost fails its
   * rollback and the return to auto-commit as well, and those are said with it, as suppressed:
   * thrown from a `finally`, the last would have taken the place of the first.
   */
  private[coordination] def transactionUnless[T](
      action: String
  )(body: Connection => Either[T, T]): T =
    run(action) { connection =>
      connection.setAutoCommit(false)
      val outcome =
        try {
          val outcome = body(connection)
          if (outcome.isRight) connection.commit() else connection.rollback()
          outcome.merge
        } catch {
          case failure: Throwable =>
            try connection.rollback()
            catch { case rollback: SQLException => failure.addSuppressed(rollback) }
            try connection.setAutoCommit(true)
            catch { case restore: SQLException => failure.addSuppressed(restore) }
            throw failure
        }
      connection.setAutoCommit(true)
      outcome
    }

  private def connect(): Connection = {
    val opened = pool
    poolOpened = true
    opened.getConnection
  }

  /**
   * Nothing is read or written on a schema of another version. It is read once per store, and
   * again once an announcement or a claim, which read it each time, has found another or was
   * refused by the database (`onItsVersion`).
   */
  private def verifySchema(connection: Connection): Unit =
    if (versionFoundAt.get != versionDoubted.get) {
      val asOf = versionDoubted.get
      val found =
        try query(connection, SchemaVersionQuery)(_ => ())(_.getInt(1))
        catch {
          case e: SQLException if SchemaNotReadable.contains(e.getSQLState) =>
            throw new CoordinationSchemaException(
              CoordinationSchemaException.State.Missing,
              s"the coordination schema is missing or ${settings.user} cannot read it. " +
                "Apply the migrations of delta-pg-logstore, as the migrator role.",
              e
            )
        }
      if (!found.contains(SchemaVersion)) throw notItsVersion(found)
      versionFoundAt.set(asOf)
    }

  /** What the store found of its schema no longer holds: its next operation reads the version. */
  private def readTheVersionAgain(): Unit = versionDoubted.incrementAndGet(): Unit

  /**
   * A statement that reads the version of the schema as it does its work, and does the work
   * only on the version of this code: the statement that announces an epoch, and the one that
   * a claim starts with. `statement` answers the version that it found; none, if the schema
   * says none.
   *
   * On another version the schema was migrated under this store, and what the store found as it
   * opened no longer holds, for this operation or for the next: the store reads the version
   * again before whatever it is asked after. So it does after a statement that the database
   * refuses, which may be one that a migration left behind, by a column that it renamed or a
   * grant that it took: the operation after it is refused by the version, if that is what
   * happened.
   */
  private def onItsVersion(statement: => Option[Int]): Unit = {
    val found =
      try statement
      catch {
        case e: SQLException =>
          readTheVersionAgain()
          throw e
      }
    if (!found.contains(SchemaVersion)) {
      readTheVersionAgain()
      throw notItsVersion(found)
    }
  }

  /**
   * The refusal of a schema at a version that is not the one of this code.
   *
   * @param found the version that the schema says; none, if it says none
   */
  private def notItsVersion(found: Option[Int]): CoordinationSchemaException =
    found match {
      // Migrated past what this code was built for: what is behind is the process, and a
      // migration would change nothing.
      case Some(newer) if newer > SchemaVersion =>
        new CoordinationSchemaException(
          CoordinationSchemaException.State.Newer,
          s"the coordination schema is at version $newer, and this LogStore was built for " +
            s"version $SchemaVersion: it is older than the database. Run the version of the " +
            "application that the schema was migrated for."
        )
      case _ =>
        new CoordinationSchemaException(
          CoordinationSchemaException.State.Behind,
          s"the coordination schema is at version ${found.getOrElse("none")}, and this " +
            s"LogStore needs version $SchemaVersion. Apply the migrations of delta-pg-logstore."
        )
    }

  /**
   * The INSERT that takes a version.
   *
   * @return how many rows it inserted, one or none; nothing at all, if the database refused it
   *   by the foreign key to the registration. It waited for an operator's change of the
   *   registration, if one was in flight
   */
  private def insert(connection: Connection, claim: Claim): Option[Int] =
    try Some(update(connection, Take)(entryOf(claim, _)))
    catch { case e: SQLException if e.getSQLState == ForeignKeyViolation => None }

  /**
   * As `insert`, for the claim that is one statement: the statement reads the version of the
   * schema, and inserts only on the version of this code (`onItsVersion`). A refusal by the
   * foreign key is of an INSERT that was tried, and so of a schema at that version.
   */
  private def insertAtItsVersion(connection: Connection, claim: Claim): Option[Int] = {
    var rows = Option.empty[Int]
    onItsVersion {
      try
        query(connection, TakeAtItsVersion) { statement =>
          entryOf(claim, statement)
          statement.setInt(11, SchemaVersion)
        } { row =>
          rows = Some(row.getInt(2))
          row.getInt(1)
        }
      catch { case e: SQLException if e.getSQLState == ForeignKeyViolation => Some(SchemaVersion) }
    }
    rows
  }

  /** The entry of a claim, as the ten values of the statements that insert one. */
  private def entryOf(claim: Claim, statement: PreparedStatement): Unit = {
    statement.setString(1, claim.table.value)
    statement.setLong(2, claim.version)
    statement.setString(3, claim.tempPath)
    statement.setString(4, claim.writerInstance)
    claim.runId match {
      case Some(run) => statement.setObject(5, run)
      case None => statement.setNull(5, Types.OTHER)
    }
    statement.setLong(6, claim.generation)
    claim.epoch match {
      case Some(epoch) =>
        statement.setString(7, epoch.key)
        statement.setLong(8, epoch.epoch)
      case None =>
        statement.setNull(7, Types.VARCHAR)
        statement.setNull(8, Types.BIGINT)
    }
    statement.setBoolean(9, claim.changesMetadata)
    claim.base match {
      case Some(base) => statement.setLong(10, base)
      case None => statement.setNull(10, Types.BIGINT)
    }
  }

  /**
   * The first version after the base of the claim, and before its version, whose entry says
   * that its commit may change the metadata or the protocol of the table, says nothing, or is
   * not there (ADR-0026 §3). None, if the claim names no base or no version is in between, and
   * then nothing is read.
   */
  private def changedSinceBase(connection: Connection, claim: Claim): Option[Long] =
    claim.base.filter(_ + 1 < claim.version).flatMap { base =>
      query(connection, ChangedSinceBase) { statement =>
        statement.setLong(1, base + 1)
        statement.setLong(2, claim.version - 1)
        statement.setString(3, claim.table.value)
      }(row => Option(row.getObject(1, classOf[java.lang.Long])).map(_.longValue)).flatten
    }

  /** What an INSERT that took a version or did not means for its claim. */
  private def settled(connection: Connection, claim: Claim, inserted: Option[Int]): TakeResult =
    inserted match {
      // No registration of that generation. Which of the two it is only words the refusal.
      case None =>
        if (readRegistration(connection, claim.table).isEmpty) TakeResult.NotRegistered
        else TakeResult.RegistrationChanged
      case Some(1) => TakeResult.Taken
      case Some(_) =>
        val owner = readEntry(connection, claim.table, claim.version).getOrElse {
          throw new IOException(
            s"entry ${claim.version} of ${claim.table} was deleted while it was being read"
          )
        }
        // An earlier call of this same claim, whose reply was lost, already took the version.
        if (owner.tempPath == claim.tempPath) TakeResult.Taken else TakeResult.TakenBy(owner)
    }

  private def readRegistration(connection: Connection, table: TableUri): Option[Registration] =
    query(connection, ReadRegistration)(_.setString(1, table.value)) { row =>
      Registration(
        table,
        registeredVersion = row.getLong("registered_version"),
        deltaTableId = Option(row.getString("delta_table_id")),
        taintReason = Option(row.getString("taint_reason")),
        generation = row.getLong("generation")
      )
    }

  private def readEntry(
      connection: Connection,
      table: TableUri,
      version: Long
  ): Option[CommitEntry] =
    query(connection, ReadEntry) { statement =>
      statement.setString(1, table.value)
      statement.setLong(2, version)
    }(toEntry(table, _))
}

object PostgresCoordinationStore {

  /** The version of schema `delta_coordination` this code works with: its migrations up to V7. */
  val SchemaVersion = 7

  /** How far a claim that names an epoch got, in its transaction. */
  sealed private trait Attempt

  /** @param rows what the INSERT said: `insert` */
  final private case class Inserted(rows: Option[Int]) extends Attempt

  /** An epoch that the claim is held to is not the one in force, and nothing was inserted. */
  final private case class OutOfTurn(epoch: WriterEpoch, inForce: Option[EpochInForce])
      extends Attempt

  private def inForceOf(row: ResultSet): EpochInForce =
    EpochInForce(row.getLong(1), Option(row.getObject(2, classOf[UUID])))

  /** A commit after the base of the claim may have changed the table: the INSERT is undone. */
  final private case class Changed(version: Long) extends Attempt

  /** What a session of this store calls itself in `pg_stat_activity`. */
  val ApplicationName = "delta-pg-logstore"

  /** An unused connection is closed after this long: an idle JVM holds none. */
  private val IdleTimeout = 1.minute

  /**
   * How much longer than a statement the socket waits, so that the server's own timeout, which
   * reports what happened, fires first when the server is alive.
   */
  private val SocketGrace = 2.seconds

  private val ForeignKeyViolation = "23503"
  // undefined_table, invalid_schema_name, insufficient_privilege
  private val SchemaNotReadable = Set("42P01", "3F000", "42501")

  // SQL text is constant: values go in as bind parameters only (ADR-0013 §1).
  private val SchemaVersionQuery = "SELECT version FROM delta_coordination.schema_version"

  private val ReadRegistration =
    """SELECT c.registered_version, c.delta_table_id, c.generation, t.reason AS taint_reason
      |FROM delta_coordination.coordinated_table c
      |LEFT JOIN delta_coordination.table_taint t ON t.table_uri = c.table_uri
      |WHERE c.table_uri = ?""".stripMargin

  private val Register =
    """INSERT INTO delta_coordination.coordinated_table (table_uri, registered_version, delta_table_id)
      |VALUES (?, ?, ?)
      |ON CONFLICT DO NOTHING
      |RETURNING generation""".stripMargin

  /** The columns that an entry is read from (`toEntry`). */
  private[coordination] val EntryColumns =
    "version, temp_path, complete, writer_instance, run_id, changes_metadata, based_on"

  private val ReadEntry =
    s"""SELECT $EntryColumns FROM delta_coordination.commit_entry
       |WHERE table_uri = ? AND version = ?""".stripMargin

  // Served by the primary key, read backwards.
  private val LatestEntry =
    s"""SELECT $EntryColumns FROM delta_coordination.commit_entry
       |WHERE table_uri = ? ORDER BY version DESC LIMIT 1""".stripMargin

  private val Take =
    """INSERT INTO delta_coordination.commit_entry
      |  (table_uri, version, temp_path, writer_instance, run_id, generation, epoch_key, epoch,
      |   changes_metadata, based_on)
      |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      |ON CONFLICT DO NOTHING""".stripMargin

  // The claim that is one statement, which says the version of the schema that it found and
  // inserts only on the one that it is given, as `Announce` does. The version is the first
  // table that the statement names, and so the first that it asks for: a statement that waits
  // for a migration, which holds the version to itself, waits with nothing that the migration
  // goes on to ask for. It answers one row, or none on a schema that says no version.
  private val TakeAtItsVersion =
    """WITH found AS (SELECT version FROM delta_coordination.schema_version),
      |taken AS (
      |  INSERT INTO delta_coordination.commit_entry
      |    (table_uri, version, temp_path, writer_instance, run_id, generation, epoch_key, epoch,
      |     changes_metadata, based_on)
      |  SELECT ?::text, ?::bigint, ?::text, ?::text, ?::uuid, ?::bigint, ?::text, ?::bigint,
      |         ?::boolean, ?::bigint
      |  FROM found WHERE found.version = ?
      |  ON CONFLICT DO NOTHING
      |  RETURNING 1)
      |SELECT found.version, (SELECT count(*) FROM taken)::int FROM found""".stripMargin

  // Each version between the base and the claim, looked for by the primary key. A version
  // whose entry is not there has nothing in `e`, and is one that may have changed the table, as
  // is one whose entry says nothing (made before V6).
  private val ChangedSinceBase =
    """SELECT min(v) FROM generate_series(?::bigint, ?::bigint) AS between_them(v)
      |LEFT JOIN delta_coordination.commit_entry e ON e.table_uri = ? AND e.version = v
      |WHERE e.changes_metadata IS DISTINCT FROM false""".stripMargin

  // `SET LOCAL`, with the value as a parameter: it lasts until the transaction ends, however it
  // ends. In milliseconds.
  //
  // And the version of the schema, in the same statement: no round trip is added. It is the
  // first statement of the transaction of a claim, which so holds the table of the version,
  // shared, from here to its end: a migration that starts by asking for that table to itself
  // (`CoordinationMigrationFilesSpec`) waits for the claim, and a claim that comes after the
  // migration waits here, with nothing locked, and reads the version that it left. Null, on a
  // schema that says no version.
  private val BoundIdleClaim =
    "SELECT set_config('idle_in_transaction_session_timeout', ?, true), " +
      "(SELECT version FROM delta_coordination.schema_version)"

  // Shared: claims of one key do not wait for each other, and an announcement, which updates
  // the row, waits for every one of them and is waited for by the ones that come after it.
  private val LockEpoch =
    "SELECT epoch, announced_by FROM delta_coordination.writer_epoch " +
      "WHERE epoch_key = ? FOR SHARE"

  private val ReadEpoch =
    "SELECT epoch, announced_by FROM delta_coordination.writer_epoch WHERE epoch_key = ?"

  // Every one: a row for each key that had a writer, which is a lease of the application.
  private val ReadEpochs =
    "SELECT epoch, announced_by, epoch_key FROM delta_coordination.writer_epoch"

  // The row is locked whether or not it is updated, so an announcement that changes nothing
  // has also waited for the claims that were in flight. The time is the database's. The writer
  // of the row changes only with a later epoch: the same number is of whoever announced it.
  //
  // One statement, which says the version of the schema that it found and announces only on
  // the one that it is given: the two are of one snapshot, and no round trip is added. At
  // READ COMMITTED the snapshot is taken once the statement has its tables, so one that waited for a migration,
  // for the version that it holds to itself or for the table of the epochs that it altered,
  // reads the version that the migration left (`CoordinationSchemaCheckSpec`). The version is
  // the first table that it names, as in `TakeAtItsVersion`. It answers one row, or none on a
  // schema that says no version.
  private val Announce =
    """WITH found AS (SELECT version FROM delta_coordination.schema_version),
      |announced AS (
      |  INSERT INTO delta_coordination.writer_epoch AS held (epoch_key, epoch, announced_by)
      |  SELECT ?::text, ?::bigint, ?::uuid FROM found WHERE found.version = ?
      |  ON CONFLICT (epoch_key) DO UPDATE
      |     SET epoch = EXCLUDED.epoch, announced_at = now(),
      |         announced_by = EXCLUDED.announced_by
      |   WHERE held.epoch < EXCLUDED.epoch
      |  RETURNING epoch, announced_by)
      |SELECT found.version, announced.epoch, announced.announced_by
      |FROM found LEFT JOIN announced ON true""".stripMargin

  // The completion time is the database's, and the first one stays.
  private val Complete =
    """UPDATE delta_coordination.commit_entry
      |SET complete = true, completed_at = COALESCE(completed_at, now())
      |WHERE table_uri = ? AND version = ? AND temp_path = ?""".stripMargin

  private val Taint =
    """INSERT INTO delta_coordination.table_taint (table_uri, reason)
      |VALUES (?, ?)
      |ON CONFLICT DO NOTHING""".stripMargin

  private val shared = new ConcurrentHashMap[CoordinationSettings, PostgresCoordinationStore]

  /**
   * The store that every LogStore instance of this JVM with these settings uses, and so one
   * connection pool for all of them (ADR-0004 §3.9). Calling this opens nothing.
   */
  def shared(settings: CoordinationSettings): PostgresCoordinationStore =
    shared.computeIfAbsent(settings, new PostgresCoordinationStore(_))

  private def openPool(
      settings: CoordinationSettings,
      environment: String => Option[String]
  ): HikariDataSource = {
    val config = new HikariConfig
    config.setPoolName(ApplicationName)
    config.setJdbcUrl(settings.jdbcUrl)
    config.setUsername(settings.user)
    config.setPassword(settings.password.resolve(environment))
    config.setMaximumPoolSize(settings.poolMaxSize)
    config.setMinimumIdle(0)
    config.setIdleTimeout(IdleTimeout.toMillis)
    // The pool exists even while PostgreSQL is down, and works again when it is back.
    config.setInitializationFailTimeout(-1)
    config.setAutoCommit(true)
    // The level that every statement of this store is written for, whatever the database or
    // the role gives a session that does not ask: a statement reads what was committed before
    // it had its tables, and so what a migration or an announcement that it waited for left.
    // At the levels above it, it would read what was there before its transaction began.
    config.setTransactionIsolation("TRANSACTION_READ_COMMITTED")

    val connect = settings.connectTimeout
    val statement = settings.statementTimeout.toMillis
    config.setConnectionTimeout(connect.toMillis)
    config.setValidationTimeout(connect.toMillis)
    config.addDataSourceProperty("connectTimeout", wholeSeconds(connect).toString)
    config.addDataSourceProperty("loginTimeout", wholeSeconds(connect).toString)
    // A statement that runs too long is cancelled by the server. That includes waiting for a
    // lock, such as another writer's uncommitted claim on the same version: a lock_timeout of
    // the same length would never fire first.
    config.setConnectionInitSql(s"SET statement_timeout = $statement")
    // A server or a network that stops answering is given up on by the socket.
    config.addDataSourceProperty(
      "socketTimeout",
      wholeSeconds(settings.statementTimeout + SocketGrace).toString
    )
    config.addDataSourceProperty("tcpKeepAlive", "true")
    config.addDataSourceProperty("ApplicationName", ApplicationName)
    new HikariDataSource(config)
  }

  /** The driver takes timeouts in whole seconds; zero would mean no timeout. */
  private def wholeSeconds(duration: FiniteDuration): Long =
    math.max(1L, math.ceil(duration.toMillis / 1000.0).toLong)

  private[coordination] def update(connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  ): Int =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
    }

  /** Every row of a query. */
  private[coordination] def queryAll[T](connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  )(read: ResultSet => T): Seq[T] =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      Using.resource(statement.executeQuery()) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(read).toList
      }
    }

  /** The first row of a query, if it has one. */
  private[coordination] def query[T](connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  )(read: ResultSet => T): Option[T] =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      Using.resource(statement.executeQuery())(rows => Option.when(rows.next())(read(rows)))
    }

  private[coordination] def toEntry(table: TableUri, row: ResultSet): CommitEntry =
    CommitEntry(
      table,
      version = row.getLong("version"),
      tempPath = row.getString("temp_path"),
      complete = row.getBoolean("complete"),
      writerInstance = row.getString("writer_instance"),
      runId = Option(row.getObject("run_id", classOf[UUID])),
      changesMetadata =
        Option(row.getObject("changes_metadata", classOf[java.lang.Boolean])).map(_.booleanValue),
      basedOn = Option(row.getObject("based_on", classOf[java.lang.Long])).map(_.longValue)
    )
}
