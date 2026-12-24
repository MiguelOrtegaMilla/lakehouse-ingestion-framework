package lakehouse.ingestion.it.logstore

import java.io.IOException
import java.sql.{Connection, SQLException}

import scala.util.Using

import lakehouse.ingestion.core.control.FailureClass
import lakehouse.ingestion.engine.Failures
import lakehouse.ingestion.it.support.{BootstrappedPostgres, CoordinationSchema, CoordinationStores}
import lakehouse.ingestion.logstore.coordination.CoordinationStoreContract.{claim, newTable, Writer}
import lakehouse.ingestion.logstore.coordination.{
  CoordinationStore,
  EpochInForce,
  MaintenanceRequest,
  PostgresCoordinationStore,
  PostgresRegistryMaintenance,
  Readoption,
  Registration,
  RegistryChange,
  TableUri,
  TakeResult,
  WriterEpoch
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The coordination schema upgraded under a registry that is in use: tables and entries made by
 * version 2 of the schema, then migration V3 (the generation of a registration, ADR-0004 §3.5)
 * and migration V4 (the epoch of a writer, ADR-0019); and entries made by version 5, then
 * migration V6 (what a commit may change, and the base that it names, ADR-0026).
 * `CoordinationSchemaSpec` has the schema as the migrations build it on an empty database.
 */
final class CoordinationSchemaUpgradeSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()

  private val asked = MaintenanceRequest("ops.oncall", "its log was looked at, and it is right")

  private val CheckViolation = "23514"

  override def afterAll(): Unit = pg.stop()

  private def asCommitPath[T](body: Connection => T): T =
    Using.resource(pg.connect(CoordinationSchema.CommitPathRole, CoordinationSchema.Database))(body)

  private def update(c: Connection, sql: String, parameters: AnyRef*): Int =
    Using.resource(c.prepareStatement(sql)) { statement =>
      parameters.zipWithIndex.foreach { case (value, i) => statement.setObject(i + 1, value) }
      statement.executeUpdate()
    }

  /** A table with complete entries for versions 0 and 1 and a taken version 2, as V2 stored it. */
  private def tableOfVersion2(c: Connection): TableUri = {
    val table = newTable()
    update(
      c,
      "INSERT INTO delta_coordination.coordinated_table (table_uri, registered_version) " +
        "VALUES (?, -1)",
      table.value
    ) shouldBe 1
    (0L to 2L).foreach { version =>
      update(
        c,
        "INSERT INTO delta_coordination.commit_entry " +
          "(table_uri, version, temp_path, writer_instance) VALUES (?, ?, ?, 'host:1:app')",
        table.value,
        Long.box(version),
        s".tmp/$version.json.of-version-2"
      ) shouldBe 1
    }
    update(
      c,
      "UPDATE delta_coordination.commit_entry SET complete = true, completed_at = now() " +
        "WHERE table_uri = ? AND version < 2",
      table.value
    ) shouldBe 2
    table
  }

  /**
   * A table with complete entries for versions 0 and 1 and a taken version 2, as V5 stored them:
   * with the generation of the registration, and nothing of what each commit may change.
   *
   * @return the table, and the temporary path of version 2
   */
  private def tableOfVersion5(c: Connection): (TableUri, String) = {
    val table = newTable()
    update(
      c,
      "INSERT INTO delta_coordination.coordinated_table (table_uri, registered_version) " +
        "VALUES (?, -1)",
      table.value
    ) shouldBe 1
    (0L to 2L).foreach { version =>
      update(c, TakeOfVersion5, Long.box(version), tempOfVersion5(version), table.value) shouldBe 1
    }
    update(
      c,
      "UPDATE delta_coordination.commit_entry SET complete = true, completed_at = now() " +
        "WHERE table_uri = ? AND version < 2",
      table.value
    ) shouldBe 2
    (table, tempOfVersion5(2L))
  }

  private def tempOfVersion5(version: Long): String = s".tmp/$version.json.of-version-5"

  /** The INSERT that the commit path of version 5 took a version with. */
  private val TakeOfVersion5 =
    """INSERT INTO delta_coordination.commit_entry
      |  (table_uri, version, temp_path, writer_instance, generation)
      |SELECT table_uri, ?, ?, 'host:1:app', generation
      |FROM delta_coordination.coordinated_table WHERE table_uri = ?""".stripMargin

  test("V3 gives the registrations and entries of version 2 their generations, and they go on") {
    CoordinationSchema.migrate(pg, upTo = "2").migrationsExecuted shouldBe 2
    val (one, other) = asCommitPath(c => (tableOfVersion2(c), tableOfVersion2(c)))

    // V3, and V4 to V7 on top of it: the store works with the schema that it was built for.
    CoordinationSchema.migrate(pg).migrationsExecuted shouldBe 5

    val commitPath = CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)
    val operator = CoordinationStores.settings(
      pg.jdbcUrl(CoordinationSchema.Database),
      pg,
      role = CoordinationSchema.MaintenanceRole
    )
    Using.resources(
      new PostgresCoordinationStore(commitPath),
      new PostgresRegistryMaintenance(operator)
    ) { (store, maintenance) =>
      // Each registration has a generation of its own, and its entries were taken under it.
      val generations = Seq(one, other).map(store.registration(_).map(_.generation))
      generations.flatten.distinct should have size 2
      Seq(one, other).foreach { table =>
        store.latestEntry(table).map(entry => (entry.version, entry.complete)) shouldBe
          Some((2L, false))
        // The writer that had taken version 2 finishes it; the next version is taken and
        // finished by a writer that reads the generation the migration gave the table.
        store.complete(table, 2L, ".tmp/2.json.of-version-2") shouldBe true
        val next = claim(store, table, 3L)
        store.take(next) shouldBe TakeResult.Taken
        store.complete(table, 3L, next.tempPath) shouldBe true
      }

      // An operator's change holds a writer of that registry to what it read, like any other.
      val stalled = claim(store, one, 4L)
      maintenance.readopt(one, 3L, None, maintenance.contradicted(one, 3L), asked) shouldBe
        RegistryChange.Applied(Readoption(None, Nil))
      store.take(stalled) shouldBe TakeResult.RegistrationChanged
      store.take(claim(store, other, 4L)) shouldBe TakeResult.Taken

      // V4: the entries that were there name no epoch, and a table of then is written under
      // one from now on, and under none as before.
      asCommitPath { c =>
        Using.resource(
          c.prepareStatement(
            "SELECT count(*) FROM delta_coordination.commit_entry " +
              "WHERE epoch_key IS NOT NULL OR epoch IS NOT NULL"
          )
        ) { statement =>
          Using.resource(statement.executeQuery()) { rows =>
            rows.next()
            rows.getInt(1) shouldBe 0
          }
        }
      }
      val turn = WriterEpoch("upgraded.orders/bronze", 1L)
      store.take(claim(store, other, 5L).copy(epoch = Some(turn))) shouldBe
        TakeResult.EpochNotInForce(None)
      store.announce(turn, Writer).epoch shouldBe 1L
      store.take(claim(store, other, 5L).copy(epoch = Some(turn))) shouldBe TakeResult.Taken
      store.take(claim(store, other, 6L)) shouldBe TakeResult.Taken
    }
  }

  test(
    "V6: an entry of before says nothing, a claim with a base after it is refused once, and taken shaped again"
  ) {
    CoordinationSchema.drop(pg)
    CoordinationSchema.migrate(pg, upTo = "5").migrationsExecuted shouldBe 5
    val (table, takenAtVersion5) = asCommitPath(tableOfVersion5)

    // V6, and V7 on top of it.
    CoordinationSchema.migrate(pg).migrationsExecuted shouldBe 2

    val commitPath = CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)
    Using.resource(new PostgresCoordinationStore(commitPath)) { store =>
      // What the commits of then may change is not known: their entries say nothing.
      (0L to 2L).map(store.entry(table, _).map(_.changesMetadata)) shouldBe Seq.fill(3)(Some(None))
      // The entry that was taken and not finished is finished now, as any other is.
      store.complete(table, 2L, takenAtVersion5) shouldBe true

      // The first writer that names a base after the migration, against version 1: version 2
      // may have changed the table. It is refused, and takes nothing.
      store.take(claimOf(store, table, 3L, base = 1L)) shouldBe TakeResult.ChangedSinceBase(2L)
      store.entry(table, 3L) shouldBe None
      // Shaped again, against the table as it is now: taken. And from there on the entries say
      // what their commits may change, and the next writer is held to them alone.
      store.take(claimOf(store, table, 3L, base = 2L)) shouldBe TakeResult.Taken
      store.take(claimOf(store, table, 4L, base = 2L)) shouldBe TakeResult.Taken
      store.entry(table, 3L).map(e => (e.changesMetadata, e.basedOn)) shouldBe
        Some((Some(false), Some(2L)))
    }

    // A LogStore of version 5 that is still running once V6 is applied takes no version: its
    // INSERT says nothing of what its commit may change, and is refused (ADR-0026).
    val refused = intercept[SQLException] {
      asCommitPath(update(_, TakeOfVersion5, Long.box(5L), tempOfVersion5(5L), table.value))
    }
    refused.getSQLState shouldBe CheckViolation
    refused.getMessage should include("changes_metadata_said")

    // And what its run ends in. The store of then wraps the refusal as it wraps every failure of
    // its database, and the run classifies it as `Failures` does now, unchanged since: a failure
    // that running again does not mend (4), which names the constraint. Restarting the process
    // at the version of the schema does.
    val wrapped =
      new IOException(
        s"coordination store: cannot take version 5 of $table: ${refused.getMessage}",
        refused
      )
    val classified = Failures.classify(wrapped).getOrElse(fail("the failure has no class"))
    classified.failure shouldBe FailureClass.Permanent
    classified.getMessage should startWith(
      "the LogStore could not have a commit of the run coordinated by its database: ERROR: new " +
        "row for relation \"commit_entry\" violates check constraint \"changes_metadata_said\""
    )
    classified.getMessage should endWith("(SQLState 23514)")
  }

  test(
    "V7: the rows of the log of before stay as they were, an epoch of then is in force and " +
      "read, of no writer that asks from now on, and maintenance forgets none"
  ) {
    CoordinationSchema.drop(pg)
    CoordinationSchema.migrate(pg, upTo = "6").migrationsExecuted shouldBe 6
    val forget = "DELETE FROM delta_coordination.writer_epoch WHERE epoch_key = ?"
    val announce = "INSERT INTO delta_coordination.writer_epoch (epoch_key, epoch) VALUES (?, ?)"
    asCommitPath { c =>
      update(c, announce, "sales.forgotten/bronze", Long.box(3)) shouldBe 1
      update(c, announce, "sales.orders/bronze", Long.box(12)) shouldBe 1
    }
    Using.resource(pg.connect(CoordinationSchema.MaintenanceRole, CoordinationSchema.Database)) {
      c =>
        // As V4 let it, and as an operator was told to until V7.
        update(c, forget, "sales.forgotten/bronze") shouldBe 1
        update(
          c,
          "INSERT INTO delta_coordination.maintenance_log " +
            "(table_uri, operation, requested_by, reason, detail) " +
            "VALUES ('file:/lake/of-before', 'collect_temps', 'ops.oncall', 'the weekly clean', '{}')"
        ) shouldBe 1
    }

    CoordinationSchema.migrate(pg).migrationsExecuted shouldBe 1

    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      Using.resource(c.createStatement()) { statement =>
        Using.resource(
          statement.executeQuery(
            "SELECT table_uri, operation, epoch_key IS NULL FROM delta_coordination.maintenance_log"
          )
        ) { rows =>
          rows.next() shouldBe true
          (rows.getString(1), rows.getString(2), rows.getBoolean(3)) shouldBe
            (("file:/lake/of-before", "collect_temps", true))
          rows.next() shouldBe false
        }
      }
    }
    Using.resource(pg.connect(CoordinationSchema.MaintenanceRole, CoordinationSchema.Database)) {
      c =>
        intercept[SQLException](update(c, forget, "sales.orders/bronze")).getSQLState shouldBe
          "42501"
    }
    val operator = CoordinationStores.settings(
      pg.jdbcUrl(CoordinationSchema.Database),
      pg,
      role = CoordinationSchema.MaintenanceRole
    )
    Using.resource(new PostgresRegistryMaintenance(operator)) { maintenance =>
      val inForce = WriterEpoch("sales.orders/bronze", 12)
      maintenance.epochs() shouldBe Seq(inForce)
      maintenance.takenUp(inForce, numberedFrom = 2, asked)
      // Of the epoch that is in force, and of no other: a row says what the store has.
      intercept[IOException](maintenance.takenUp(inForce.copy(epoch = 11), 2, asked))
    }
    Using.resource(pg.connectAsSuperuser(CoordinationSchema.Database)) { c =>
      Using.resource(c.createStatement()) { statement =>
        Using.resource(
          statement.executeQuery(
            "SELECT count(*), min(detail::text) FROM delta_coordination.maintenance_log " +
              "WHERE epoch_key = 'sales.orders/bronze' AND operation = 'align_epochs'"
          )
        ) { rows =>
          rows.next() shouldBe true
          (rows.getLong(1), rows.getString(2)) shouldBe
            ((1L, """{"epoch": 12, "numbered_from": 2}"""))
        }
      }
    }
    // The epoch of then says no writer, and is of none: not of a run that names its number,
    // at an announcement or at a claim, whether it is the writer of then or another that was
    // numbered like it. The next epoch is of the run that announces it, as any is from here.
    val commitPath = CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)
    Using.resource(new PostgresCoordinationStore(commitPath)) { store =>
      val table = newTable()
      store.register(table, Registration.NotYetCreated, None): Unit
      val ofThen = WriterEpoch("sales.orders/bronze", 12)
      store.announce(ofThen, Writer) shouldBe EpochInForce(12, None)
      store.take(claim(store, table, 0L).copy(epoch = Some(ofThen))) shouldBe
        TakeResult.EpochOfAnotherWriter(ofThen, None)
      val next = ofThen.copy(epoch = 13)
      store.announce(next, Writer) shouldBe EpochInForce(13, Some(Writer))
      store.take(claim(store, table, 0L).copy(epoch = Some(next))) shouldBe TakeResult.Taken
    }
  }

  /** A claim of a writer that read the registration just now, and whose commit is an append. */
  private def claimOf(store: CoordinationStore, table: TableUri, version: Long, base: Long) =
    claim(store, table, version).copy(base = Some(base), changesMetadata = false)
}
