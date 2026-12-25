package lakehouse.ingestion.it.control

import java.sql.Connection
import java.util.UUID

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.Using

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.{
  ControlSchema,
  LeasedRun,
  Leases,
  MigrationLock,
  ObservabilitySchema,
  Runs
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.it.support.{ControlPlaneSchema, TakenAtItsWord}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.logstore.coordination.PostgresCoordinationStore
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The schemas are migrated with every run stopped, and `migrate` sees to it (ADR-0003): it
 * applies nothing while a lease is held, no run takes one from then until the last schema is
 * migrated, and a process that was started before takes none after it.
 *
 * The tests are the life of one database, in the order they are written: a deployment whose
 * control plane and whose views are behind, which runs use, until it is migrated.
 */
final class MigrateBesideRunsSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {

  /** This suite has a deployment that is behind, and migrates it in its tests. */
  override protected def migratedFirst: Boolean = false

  /**
   * The deployment that is behind, as one was: the control plane of P11 and the views that
   * were written for it. A version of the views reads the control plane of its time, so one
   * less than each of the versions of today is not a deployment that there ever was: the fifth
   * of the views reads what the fourteenth of the control plane added. Both have something to
   * apply from here, whatever is added after.
   */
  private val Behind = 13
  private val ViewsBehind = 4
  private val Timing = LeaseTiming(2.minutes)

  override def beforeAll(): Unit = {
    super.beforeAll()
    ControlPlaneSchema.migrateUpTo(pg, Behind.toString): Unit
    ControlPlaneSchema.migrateUpTo(
      pg,
      PostgresCoordinationStore.SchemaVersion.toString,
      "delta_coordination",
      "classpath:db/migration/delta_coordination"
    ): Unit
    ControlPlaneSchema.migrateUpTo(
      pg,
      ViewsBehind.toString,
      ObservabilitySchema.Name,
      ObservabilitySchema.Migrations
    ): Unit
  }

  private def versions(): (Int, Int) = asSuperuser { c =>
    def of(schema: String) =
      query(c, s"SELECT max(version::int)::text FROM $schema.flyway_schema_history").head.head.toInt
    (of("control"), of("observability"))
  }

  private def waitUntil(what: String)(condition: => Boolean): Unit = {
    val deadline = 60.seconds.fromNow
    while (!condition) {
      require(deadline.hasTimeLeft(), s"not in a minute: $what")
      Thread.sleep(20)
    }
  }

  private def answer(ran: Future[Ran]): Ran = Await.result(ran, 2.minutes)

  /** A run that takes the lease of a source of its own, as a process of the version behind does. */
  private def takesALease(c: Connection): (LeaseKey, RunId) = {
    val source = s"test.s${UUID.randomUUID().toString.take(8)}"
    val (key, run) = (LeaseKey.parse(s"$source/bronze").value, RunId.generate())
    update(
      c,
      "INSERT INTO control.config_snapshot (config_hash, source_id, content) " +
        "VALUES (?, 'test.source', '{}'::jsonb) ON CONFLICT DO NOTHING",
      "0123456789abcdef" * 4
    ): Unit
    update(
      c,
      """INSERT INTO control.ingestion_run
        |  (run_id, source_id, layer, run_kind, txn_app_id, status, instance_id, app_version,
        |   config_hash, lease_epoch)
        |VALUES (?, ?, 'bronze', 'regular', ?, 'RUNNING', 'host:1:0', '0.1.0', ?, 1)""".stripMargin,
      run.uuid,
      source,
      key.value,
      "0123456789abcdef" * 4
    ) shouldBe 1
    update(
      c,
      "INSERT INTO control.source_lease " +
        "(lease_key, epoch, holder_run_id, instance_id, acquired_at, expires_at) " +
        "VALUES (?, 1, ?, 'host:1:0', now(), now() + interval '2 minutes')",
      key.value,
      run.uuid
    ) shouldBe 1
    (key, run)
  }

  /** The run died, and its lease ran out: its row says that it is running, as it was left. */
  private def runsOut(key: LeaseKey): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
        "WHERE lease_key = ?",
      key.value
    ) shouldBe 1: Unit
  }

  private def refusedFor(ran: Ran, key: LeaseKey, run: RunId): Unit = {
    ran.exit shouldBe Main.Exit.Transient
    ran.out shouldBe empty
    ran.errors should have size 1
    ran.err should startWith("error: nothing was migrated: the schemas are migrated with every run")
    ran.err should include(s"$key by the run $run (host:1:0) until ")
    // None of the three, whichever has something to apply.
    versions() shouldBe ((Behind, ViewsBehind)): Unit
  }

  test("while a run holds a lease nothing is migrated, and it is said who holds it") {
    val (key, run) = asSuperuser(takesALease)

    refusedFor(ControlPlaneSchema.migrate(pg), key, run)

    // The run goes on: nothing was done to its lease.
    asSuperuser { c =>
      query(
        c,
        "SELECT holder_run_id::text FROM control.source_lease WHERE lease_key = ?",
        key.value
      )
    } shouldBe Seq(Seq(run.toString))
    runsOut(key)
  }

  test("a lease that is being taken as migrate starts is waited for, and seen") {
    Using.resource(pg.connect(Engine, Database)) { c =>
      c.setAutoCommit(false)
      // What the transaction that takes a lease does first. The version that it finds is the
      // one behind, which a process of that version takes for its own: here it is refused,
      // with the lock taken, which the transaction keeps until it ends.
      the[RunFailedException] thrownBy MigrationLock.enter(c): Unit
      val (key, run) = takesALease(c)

      val migrating = Future(ControlPlaneSchema.migrate(pg))
      waitUntil("migrate waits for the transaction that takes the lease") {
        asSuperuser { other =>
          query(
            other,
            "SELECT count(*)::text FROM pg_locks WHERE locktype = 'advisory' AND NOT granted " +
              "AND mode = 'ExclusiveLock' AND (classid::bigint << 32) + objid::bigint = ?",
            java.lang.Long.valueOf(MigrationLock.Key)
          ) == Seq(Seq("1"))
        }
      }
      migrating.isCompleted shouldBe false
      c.commit()

      refusedFor(answer(migrating), key, run)
      runsOut(key)
    }
  }

  test("no run takes a lease until the last schema is migrated, and the next one does") {
    val orders = source(newSourceId().value)
    // The views are the last, and their migration is held at what it writes down of itself.
    val (refused, ran) = Using.resource(pg.connectAsSuperuser(Database)) { held =>
      held.setAutoCommit(false)
      update(held, "LOCK TABLE observability.flyway_schema_history IN SHARE MODE"): Unit
      // The leases that the tests before left have run out: runs that died, and no more.
      val migrating = Future(ControlPlaneSchema.migrate(pg))
      waitUntil("the migration of the views waits") {
        migrating.isCompleted || asSuperuser { c =>
          query(
            c,
            "SELECT count(*)::text FROM pg_locks WHERE NOT granted AND locktype = 'relation' " +
              "AND relation = 'observability.flyway_schema_history'::regclass"
          ) != Seq(Seq("0"))
        }
      }
      withClue(migrating.value)(migrating.isCompleted shouldBe false)
      versions() shouldBe ((ControlSchema.Version, ViewsBehind))

      // The control plane is at the version of this process, which starts, and asks for a lease.
      val start = starting(orders)
      val refused = the[RunFailedException] thrownBy
        LeasedRun.open(database, start, versionOf(orders), Timing, TakenAtItsWord)
      database.run(Runs.find(_, start.id)) shouldBe None
      database.run(Leases.find(_, start.leaseKey)) shouldBe None
      held.rollback()
      (refused, answer(migrating))
    }
    refused.failure shouldBe FailureClass.Transient
    refused.getMessage should startWith("the schemas of the control plane are being migrated")
    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    versions() shouldBe ((ControlSchema.Version, ObservabilitySchema.Version))

    val leased =
      LeasedRun.open(database, starting(orders), versionOf(orders), Timing, TakenAtItsWord).value
    leased.epoch shouldBe epoch(1)
    leased.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("with nothing to apply, migrate says so beside a run that goes on") {
    val orders = source(newSourceId().value)
    val leased =
      LeasedRun.open(database, starting(orders), versionOf(orders), Timing, TakenAtItsWord).value

    val ran = ControlPlaneSchema.migrate(pg)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.lines should have size 3
    ran.lines.foreach(_ should include("nothing to apply"))
    leased.finish(RunEnd.Succeeded()) shouldBe true
  }

  test("a process that was started before a migration takes no lease after it") {
    val orders = source(newSourceId().value)
    def at(version: Int): Unit = Using.resource(pg.connect(Migrator, Database)) { c =>
      update(c, s"UPDATE control.schema_version SET version = $version") shouldBe 1: Unit
    }
    val start = starting(orders)
    // `database` was opened, and found its version, before this.
    at(ControlSchema.Version + 1)
    val refused =
      try
        the[RunFailedException] thrownBy
          LeasedRun.open(database, start, versionOf(orders), Timing, TakenAtItsWord)
      finally at(ControlSchema.Version)

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should startWith(
      "the control plane was migrated after this process started: the schema control is at " +
        s"version ${ControlSchema.Version + 1}, and this application was built for version " +
        s"${ControlSchema.Version}"
    )
    database.run(Runs.find(_, start.id)) shouldBe None
    database.run(Leases.find(_, start.leaseKey)) shouldBe None
  }

  test("a run that asks again for a lease whose answer it lost is held to the migrations too") {
    val orders = source(newSourceId().value)
    def at(version: Int): Unit = Using.resource(pg.connect(Migrator, Database)) { c =>
      update(c, s"UPDATE control.schema_version SET version = $version") shouldBe 1: Unit
    }
    val start = starting(orders)
    // The transaction that opened the run was made, and its answer was lost: the process has
    // no lease in its hands, and asks again, as its retry does.
    LeasedRun.open(database, start, versionOf(orders), Timing, TakenAtItsWord).value
    def leaseOf = database.run(Leases.find(_, start.leaseKey)).map(lease => lease.epoch)
    leaseOf shouldBe Some(1L)

    // While the schemas are migrated: its lease ran out before, or migrate would have seen it.
    val whileMigrating = Using.resource(pg.connect(Migrator, Database)) { migrating =>
      MigrationLock.takeAlone(migrating)
      the[RunFailedException] thrownBy
        LeasedRun.open(database, start, versionOf(orders), Timing, TakenAtItsWord)
    }
    whileMigrating.failure shouldBe FailureClass.Transient
    whileMigrating.getMessage should startWith(
      "the schemas of the control plane are being migrated"
    )

    // And once they were: the process was built for another version than the one that is there.
    at(ControlSchema.Version + 1)
    val after =
      try
        the[RunFailedException] thrownBy
          LeasedRun.open(database, start, versionOf(orders), Timing, TakenAtItsWord)
      finally at(ControlSchema.Version)
    after.failure shouldBe FailureClass.Permanent
    after.getMessage should startWith(
      "the control plane was migrated after this process started: the schema control is at " +
        s"version ${ControlSchema.Version + 1}"
    )
    // The lease is as the first asking left it.
    leaseOf shouldBe Some(1L)

    // With the schemas as the process was built for, it is told what its first asking did.
    val heard =
      LeasedRun.open(database, start, versionOf(orders), Timing, TakenAtItsWord).value
    heard.epoch shouldBe epoch(1)
    heard.finish(RunEnd.Succeeded()) shouldBe true
  }
}
