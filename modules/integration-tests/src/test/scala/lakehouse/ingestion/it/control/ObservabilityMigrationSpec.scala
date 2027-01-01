package lakehouse.ingestion.it.control

import java.sql.Connection

import scala.util.Using

import lakehouse.ingestion.cli.Migrations
import lakehouse.ingestion.core.config.{ConfigLoader, Secret, SqlIdentifier}
import lakehouse.ingestion.engine.control.{ControlSchema, ObservabilitySchema}
import lakehouse.ingestion.it.support.BootstrappedPostgres
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.logstore.coordination.PostgresCoordinationStore
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, EitherValues, OptionValues}

/**
 * The views of lineage and observability in a deployment whose coordination of commits is in a
 * database of its own (ADR-0004), as one whose database of the control plane has none of it
 * (discovery §17, P11.5): every view of the control plane is made, and the one that joins a
 * commit of the LogStore with its run is not, and is not made either once the coordination is
 * migrated into the same database afterwards.
 */
final class ObservabilityMigrationSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues
    with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()

  override def beforeAll(): Unit = pg.jdbcUrl(Database): Unit

  override def afterAll(): Unit = pg.stop()

  private def as[T](role: String)(body: Connection => T): T =
    Using.resource(pg.connect(role, Database))(body)

  /** One schema of the profile migrated alone, as `migrate` migrates each. */
  private def migrated(schema: String): Migrations.Migrated = {
    val loaded = ConfigLoader.loadProfile(profile(pg)).value.value
    val target = Migrations.targets(loaded).find(_.schema == schema).value
    Migrations
      .migrate(target, SqlIdentifier.parse(Migrator).value, new Secret(pg.password(Migrator)))
      .value
  }

  /** The views of the control plane alone, by their names. */
  private val EveryViewButCommits =
    Seq(
      "batches",
      "compactions",
      "deletions",
      "files",
      "freshness",
      "paused_sources",
      "runs",
      "runs_in_flight",
      "saved_states",
      "table_versions",
      "vacuums"
    )

  private def views: Seq[String] = as(Migrator) { c =>
    query(
      c,
      "SELECT table_name FROM information_schema.views " +
        "WHERE table_schema = 'observability' ORDER BY 1"
    ).map(_.head)
  }

  test("a control plane with no coordination of commits beside it has every view but commits") {
    migrated(ControlSchema.Name).version shouldBe ControlSchema.Version.toString
    migrated(ObservabilitySchema.Name).version shouldBe ObservabilitySchema.Version.toString

    views shouldBe EveryViewButCommits
    as("ingest_reader")(c => query(c, "SELECT count(*)::text FROM observability.batches")) shouldBe
      Seq(Seq("0"))

    // Made once, as the migration was applied: the coordination migrated into this database
    // afterwards does not bring it, and whoever reads joins the two by run_id.
    migrated("delta_coordination").version shouldBe
      PostgresCoordinationStore.SchemaVersion.toString
    migrated(ObservabilitySchema.Name).applied shouldBe 0
    views shouldBe EveryViewButCommits
  }
}
