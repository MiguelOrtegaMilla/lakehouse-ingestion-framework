package lakehouse.ingestion.it.cli

import java.nio.file.Files
import java.sql.Connection
import java.time.Instant

import scala.collection.mutable
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  ControlPlaneSchema,
  CoordinationSchema,
  DeploymentFiles,
  LocalSparkSuite
}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.Suite
import org.scalatest.matchers.should.Matchers

/**
 * The commands of a deployment whose control plane is lost and brought back (ADR-0037 §9), for
 * the suites that run `recover-state` by its command line: each test has a deployment of its
 * own, since `--all` is every source of the configuration, and the ledger reads the one of the
 * test that runs.
 */
trait RecoverStateCommands extends RunCommandQueries with CommandLedger {
  this: Suite with Matchers =>

  protected val deployments = mutable.Buffer.empty[DeploymentFiles]

  protected def deployed(): DeploymentFiles = {
    val files = new DeploymentFiles(pg, Files.createTempDirectory("recover-state-"))
    deployments += files
    files
  }

  /** The deployment of the test that runs, which the ledger reads. */
  override protected def deployment: DeploymentFiles = deployments.last

  override def afterAll(): Unit =
    try deployments.foreach(_.close())
    finally super.afterAll()

  protected lazy val maintenancePassword =
    Map("MAINTENANCE_PASSWORD" -> pg.password(CoordinationSchema.MaintenanceRole))

  /** A command of the deployment, and what it said that is no warning of its profile. */
  protected def ran(files: DeploymentFiles, command: String, more: String*): Ran = {
    val ended = ControlPlaneSchema.command(Map.empty)(
      Seq(command, "--profile", files.validProfile.toString, "--sources", files.sources.toString) ++
        more: _*
    )
    // The command leaves the JVM as it found it.
    SparkSession.getDefaultSession shouldBe empty
    ended.copy(err =
      ended.errors.filterNot(_.startsWith("warning: the profile")).map(_ + "\n").mkString
    )
  }

  protected def ok(ended: Ran): Ran = {
    withClue(ended.err + ended.out)(ended.exit shouldBe Main.Exit.Ok)
    ended
  }

  protected def run(files: DeploymentFiles, of: Source, more: String*): Ran =
    ran(files, "run", Seq("--source", of.id.value) ++ more: _*)

  protected def recover(files: DeploymentFiles, more: String*): Ran =
    ran(files, "recover-state", more: _*)

  protected val Reason = Seq("--reason", "the control database was lost")

  /** The control plane is lost, and made anew by `migrate`: empty, and another. */
  protected def planeLost(): Unit = {
    asSuperuser { c =>
      Seq(
        "DROP SCHEMA control CASCADE",
        "DROP SCHEMA observability CASCADE",
        "CREATE SCHEMA control AUTHORIZATION ingest_migrator",
        "CREATE SCHEMA observability AUTHORIZATION ingest_migrator"
      ).foreach(update(c, _))
    }
    val migrated = ControlPlaneSchema.migrate(pg)
    withClue(migrated.err)(migrated.exit shouldBe Main.Exit.Ok): Unit
  }

  protected def alignEpochs(files: DeploymentFiles): Ran =
    ControlPlaneSchema.command(maintenancePassword)(
      "maintain-table",
      "align-epochs",
      "--profile",
      files.validProfile.toString,
      "--password",
      "env:MAINTENANCE_PASSWORD",
      "--reason",
      "the control plane was made anew",
      "--all"
    )

  protected def ownerOfSales(): Connection = pg.connect("sales_owner", "sales")

  protected def inSales(statements: String*): Unit =
    Using.resource(ownerOfSales())(c =>
      Using.resource(c.createStatement())(s => statements.foreach(s.execute(_): Unit))
    )

  /** The clock of the source, which the windows of an incremental source are of. */
  protected def salesNow(): Instant = Using.resource(ownerOfSales()) { c =>
    Using.resource(c.createStatement()) { statement =>
      val result = statement.executeQuery("SELECT now()")
      result.next()
      result.getTimestamp(1).toInstant
    }
  }

  /** What a table of the source has now: each id with its time, as text of the source. */
  protected def inSource(table: String): Seq[(Int, Instant)] = Using.resource(ownerOfSales()) { c =>
    Using.resource(c.createStatement()) { statement =>
      val result = statement.executeQuery(s"SELECT id, updated_at FROM $table ORDER BY id")
      Iterator
        .continually(result)
        .takeWhile(_.next())
        .map(row => (row.getInt(1), row.getTimestamp(2).toInstant))
        .toVector
    }
  }

  /** What a table of the lake has, read by a session of Spark that is closed once it is read. */
  protected def read[T](files: DeploymentFiles, table: String)(rows: DataFrame => T): T = {
    val session = LocalSparkSuite
      .baseConf(Files.createTempDirectory("recover-state-read-"), "recover-state-read")
      .foldLeft(SparkSession.builder()) { case (builder, (key, value)) =>
        builder.config(key, value)
      }
      .getOrCreate()
    try rows(session.read.format("delta").load(files.lake.resolve(table).toUri.toString))
    finally RunSession.close(session)
  }

  protected def tableOf(of: Source, layer: String = "bronze"): String =
    s"$layer/${of.id.value.replace('.', '/')}"

  /** The rows of a source of files in a table, as (id, name), each as many times as it is there. */
  protected def named(files: DeploymentFiles, table: String, of: Source): Seq[(String, String)] =
    read(files, table) {
      _.where(s"_source_id = '${of.id.value}'")
        .selectExpr("cast(id as string)", "cast(name as string)")
        .collect()
        .toSeq
        .map(row => (row.getString(0), row.getString(1)))
        .sorted
    }

  /** The rows of a source that reads a table, as (id, updated_at), each as often as it is there. */
  protected def stamped(files: DeploymentFiles, table: String, of: Source): Seq[(Int, Instant)] =
    read(files, table) {
      _.where(s"_source_id = '${of.id.value}'")
        .select("id", "updated_at")
        .collect()
        .toSeq
        .map(row => (row.getInt(0), row.getTimestamp(1).toInstant))
        .sortBy(row => (row._1, row._2))
    }

  protected def day(n: Int): Instant = Instant.parse(f"2025-01-$n%02dT00:00:00Z")

  protected def sequencesIn(table: String): Seq[String] = asSuperuser { c =>
    query(c, s"SELECT DISTINCT txn_app_id FROM control.$table ORDER BY 1").map(_.head)
  }

  /** How many runs of the kind `recover` the control plane has. */
  protected def recoveries(): Int = asSuperuser { c =>
    query(
      c,
      "SELECT count(*)::text FROM control.ingestion_run WHERE run_kind = 'recover'"
    ).head.head.toInt
  }
}
