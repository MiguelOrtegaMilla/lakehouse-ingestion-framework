package lakehouse.ingestion.it.cli

import java.nio.file.Files
import java.sql.Connection
import java.time.Instant

import scala.collection.mutable
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  ControlPlaneSchema,
  CoordinationSchema,
  DeploymentFiles,
  LocalSparkSuite
}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `recover-state` from end to end (ADR-0037 §9), as an operator gives it after a
 * control plane is lost: the files of a deployment, a real PostgreSQL, real Delta tables on the
 * coordinated LogStore, and each command through `Main.run`.
 *
 * The control plane is lost for real: its schemas are dropped, with every run, batch, state,
 * lease and file that it had, and made again empty by `migrate`, with an identity of its own.
 * The lake and the coordination store stay. What brings it back is what the guide says, in its
 * order: `migrate`, `maintain-table align-epochs --all`, `recover-state --all`, and the runs
 * of each source as they were scheduled.
 *
 * '''The oracle is the source.''' Once the runs after the recovery have ended, Bronze has each
 * row that a source gave exactly once, and Silver has the rows that the source has now: none
 * is missing, which a state taken too far ahead would leave, and none is there twice, which a
 * state taken too far behind, or a file read again, would leave. `RecoverStateSpec` has each
 * case of the recovery by itself.
 *
 * Each test has a deployment of its own: `--all` is every source of the configuration.
 */
final class RecoverStateCommandSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {

  private val deployments = mutable.Buffer.empty[DeploymentFiles]

  private def deployment(): DeploymentFiles = {
    val files = new DeploymentFiles(pg, Files.createTempDirectory("recover-state-"))
    deployments += files
    files
  }

  override def afterAll(): Unit =
    try deployments.foreach(_.close())
    finally super.afterAll()

  private lazy val maintenancePassword =
    Map("MAINTENANCE_PASSWORD" -> pg.password(CoordinationSchema.MaintenanceRole))

  /** A command of the deployment, and what it said that is no warning of its profile. */
  private def ran(files: DeploymentFiles, command: String, more: String*): Ran = {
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

  private def ok(ended: Ran): Ran = {
    withClue(ended.err + ended.out)(ended.exit shouldBe Main.Exit.Ok)
    ended
  }

  private def run(files: DeploymentFiles, of: Source, more: String*): Ran =
    ran(files, "run", Seq("--source", of.id.value) ++ more: _*)

  private def recover(files: DeploymentFiles, more: String*): Ran =
    ran(files, "recover-state", more: _*)

  private val Reason = Seq("--reason", "the control database was lost")

  /** The control plane is lost, and made anew by `migrate`: empty, and another. */
  private def planeLost(): Unit = {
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

  private def alignEpochs(files: DeploymentFiles): Ran =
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

  private def ownerOfSales(): Connection = pg.connect("sales_owner", "sales")

  private def inSales(statements: String*): Unit =
    Using.resource(ownerOfSales())(c =>
      Using.resource(c.createStatement())(s => statements.foreach(s.execute(_): Unit))
    )

  /** The clock of the source, which the windows of an incremental source are of. */
  private def salesNow(): Instant = Using.resource(ownerOfSales()) { c =>
    Using.resource(c.createStatement()) { statement =>
      val result = statement.executeQuery("SELECT now()")
      result.next()
      result.getTimestamp(1).toInstant
    }
  }

  /** What a table of the source has now: each id with its time, as text of the source. */
  private def inSource(table: String): Seq[(Int, Instant)] = Using.resource(ownerOfSales()) { c =>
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
  private def read[T](files: DeploymentFiles, table: String)(rows: DataFrame => T): T = {
    val session = LocalSparkSuite
      .baseConf(Files.createTempDirectory("recover-state-read-"), "recover-state-read")
      .foldLeft(SparkSession.builder()) { case (builder, (key, value)) =>
        builder.config(key, value)
      }
      .getOrCreate()
    try rows(session.read.format("delta").load(files.lake.resolve(table).toUri.toString))
    finally RunSession.close(session)
  }

  private def tableOf(of: Source, layer: String = "bronze"): String =
    s"$layer/${of.id.value.replace('.', '/')}"

  /** The rows of a source of files in a table, as (id, name), each as many times as it is there. */
  private def named(files: DeploymentFiles, table: String, of: Source): Seq[(String, String)] =
    read(files, table) {
      _.where(s"_source_id = '${of.id.value}'")
        .selectExpr("cast(id as string)", "cast(name as string)")
        .collect()
        .toSeq
        .map(row => (row.getString(0), row.getString(1)))
        .sorted
    }

  /** The rows of a source that reads a table, as (id, updated_at), each as often as it is there. */
  private def stamped(files: DeploymentFiles, table: String, of: Source): Seq[(Int, Instant)] =
    read(files, table) {
      _.where(s"_source_id = '${of.id.value}'")
        .select("id", "updated_at")
        .collect()
        .toSeq
        .map(row => (row.getInt(0), row.getTimestamp(1).toInstant))
        .sortBy(row => (row._1, row._2))
    }

  private def day(n: Int): Instant = Instant.parse(f"2025-01-$n%02dT00:00:00Z")

  private def sequencesIn(table: String): Seq[String] = asSuperuser { c =>
    query(c, s"SELECT DISTINCT txn_app_id FROM control.$table ORDER BY 1").map(_.head)
  }

  /** How many runs of the kind `recover` the control plane has. */
  private def recoveries(): Int = asSuperuser { c =>
    query(
      c,
      "SELECT count(*)::text FROM control.ingestion_run WHERE run_kind = 'recover'"
    ).head.head.toInt
  }

  test(
    "a control plane that is lost is brought back by migrate, align-epochs --all and " +
      "recover-state --all, and the runs after it leave every row of every source once: a " +
      "source of a table, one of files with Silver, two that share a table, and a backfill " +
      "that was half done"
  ) {
    val files = deployment()
    import files.{connection, drop}

    // A table of changes, read from the tenth of January on, with Silver; its history before
    // that is what a backfill reads, a day a chunk.
    val changesId = newSourceId()
    val sales = changesId.value.replace('.', '_')
    val history = Seq(1 -> day(2), 2 -> day(3), 3 -> day(4), 4 -> day(5))
    val early = Seq(10 -> day(11), 11 -> day(12))
    inSales(
      s"CREATE TABLE $sales (id int PRIMARY KEY, updated_at timestamptz NOT NULL)",
      (history ++ early)
        .map { case (id, at) => s"($id, '$at')" }
        .mkString(s"INSERT INTO $sales VALUES ", ", ", "")
    )
    val changes = files.tableSource(
      changesId,
      s"public.$sales",
      connection("sales_ro", pg.password("sales_ro"), url = pg.jdbcUrl("sales")),
      load = "{ mode: incremental, watermark: { column: updated_at, safety_margin: 2s, " +
        s"""start: "${day(10)}" } }""",
      silver = Seq("id")
    )
    // Files with a table of Silver of their own.
    val returns = files.mergedSource(newSourceId())
    // Two sources of files in one table of Bronze.
    val shared = s"bronze/shared/t${newSourceId().value.takeRight(8)}"
    val north = files.fileSource(newSourceId(), table = Some(shared))
    val south = files.fileSource(newSourceId(), table = Some(shared))
    val backfill = Seq(
      "--source",
      changes.id.value,
      "--backfill",
      "history",
      "--from",
      day(1).toString,
      "--to",
      day(5).toString
    )

    // ---- Before: each source ran, and the backfill is half done.
    drop(returns, "a.csv", "id,name,amount\n1,ann,10\n2,bob,20\n")
    drop(north, "a.csv", "id,name\n1,n1\n")
    drop(south, "a.csv", "id,name\n1,s1\n2,s2\n")
    Seq(changes, returns, north, south).foreach(of => ok(run(files, of)))
    ok(
      ran(
        files,
        "backfill",
        backfill ++ Seq("--chunk", "1d", "--max-batches", "2", "--reason", "the history"): _*
      )
    ).lines.last should include("the backfill has more to read")
    Seq(changes, returns).foreach(of => ok(run(files, of, "--layer", "silver")))
    // A file that landed and that no run took before the control plane was lost.
    drop(returns, "b.csv", "id,name,amount\n2,bob,21\n3,cy,30\n")
    stamped(files, tableOf(changes), changes) shouldBe (history.take(2) ++ early)

    planeLost()

    // ---- Fail closed: the epochs first, then the state of each sequence.
    val byEpoch = run(files, north)
    withClue(byEpoch.err)(byEpoch.exit shouldBe Main.Exit.Permanent)
    // The store has the epochs of the writers of before, and refuses the first of this one.
    byEpoch.err should include("the coordination store has the epoch")
    withClue(alignEpochs(files).err)(alignEpochs(files).exit shouldBe Main.Exit.Ok)
    Seq(changes, returns, north, south).foreach { of =>
      val refused = run(files, of)
      withClue(refused.err + refused.out)(refused.exit shouldBe Main.Exit.Permanent)
      refused.err should include(s"recover-state --source ${of.id.value}")
    }
    val silverRefused = run(files, returns, "--layer", "silver")
    withClue(silverRefused.err)(silverRefused.exit shouldBe Main.Exit.Permanent)
    silverRefused.err should include(s"recover-state --source ${returns.id.value} --layer silver")
    sequencesIn("ingestion_batch") shouldBe empty

    // ---- The dry run: the summary to decide by. Nothing is written, and no run is recorded.
    val picture = ok(recover(files, "--all", "--dry-run"))
    val all = Seq(
      s"${changes.id.value}/bronze",
      s"${changes.id.value}/bronze/backfill/history",
      s"${changes.id.value}/silver",
      s"${returns.id.value}/bronze",
      s"${returns.id.value}/silver",
      s"${north.id.value}/bronze",
      s"${south.id.value}/bronze"
    )
    all.foreach { sequence =>
      withClue(picture.out)(
        picture.lines.exists(_.startsWith(s"$sequence: would be recovered.")) shouldBe true
      )
    }
    val summary = picture.lines.find(_.startsWith("Of 7 sequences:")).value
    summary should include("0 with nothing to recover; 7 that would be recovered")
    summary should include("0 whose state is lost; 0 not recovered.")
    summary should include("1 backfill not as the control plane has it")
    // a.csv of three sources is named by rows, and b.csv is what the next run reads.
    summary should include(
      "3 files that rows name and the control plane does not have, which a recovery " +
        "records; 1 file of the landing zones that the next runs would read."
    )
    picture.lines.last should include("It is a picture of a moment")
    recoveries() shouldBe 0

    // ---- The recovery.
    val recovered = ok(recover(files, Seq("--all") ++ Reason: _*))
    withClue(recovered.out)(
      recovered.lines.last should startWith(
        "Of 7 sequences: 0 with nothing to recover; 7 recovered"
      )
    )
    sequencesIn("state_recovery").sorted shouldBe all.sorted

    // Asked again, everything is well, and nothing is touched: no run more.
    recoveries() shouldBe 7
    val again = ok(recover(files, Seq("--all") ++ Reason: _*))
    again.lines.last should startWith("Of 7 sequences: 7 with nothing to recover; 0 recovered")
    recoveries() shouldBe 7
    ok(recover(files, "--all", "--dry-run")).lines
      .find(_.startsWith("Of 7 sequences:"))
      .value should include("7 with nothing to recover; 0 that would be recovered")

    // ---- After: the sources go on, and the backfill is finished by its command.
    val now = salesNow()
    inSales(
      s"UPDATE $sales SET updated_at = '$now' WHERE id = 10",
      s"INSERT INTO $sales VALUES (12, '$now')"
    )
    while (!salesNow().isAfter(now.plusSeconds(4))) Thread.sleep(500)
    drop(north, "b.csv", "id,name\n2,n2\n")
    drop(south, "b.csv", "id,name\n3,s3\n")
    Seq(changes, returns, north, south).foreach(of => ok(run(files, of)))
    // The two chunks that were left, and no more: it went on from where it had read to.
    ok(ran(files, "backfill", backfill ++ Seq("--reason", "the history"): _*)).lines.last shouldBe
      s"The invocation of the backfill history of ${changes.id.value} made 2 runs and " +
      "committed 2 chunks."
    Seq(changes, returns).foreach(of => ok(run(files, of, "--layer", "silver")))

    // ---- The oracle: every row that a source gave, once, and Silver as the source is now.
    val inSalesNow = inSource(sales)
    stamped(files, tableOf(changes), changes) shouldBe
      (history ++ early ++ inSalesNow.filter(_._2 == inSalesNow.find(_._1 == 12).value._2))
        .sortBy(row => (row._1, row._2))
    stamped(files, tableOf(changes, "silver"), changes) shouldBe inSalesNow
    named(files, tableOf(returns), returns) shouldBe
      Seq(("1", "ann"), ("2", "bob"), ("2", "bob"), ("3", "cy"))
    read(files, tableOf(returns, "silver")) {
      _.selectExpr("id", "amount").collect().toSeq.map(row => (row.getString(0), row.getInt(1)))
    }.sorted shouldBe Seq(("1", 10), ("2", 21), ("3", 30))
    named(files, shared, north) shouldBe Seq(("1", "n1"), ("2", "n2"))
    named(files, shared, south) shouldBe Seq(("1", "s1"), ("2", "s2"), ("3", "s3"))

    // A run more of each reads nothing: nothing is left behind, and nothing is read twice.
    Seq(changes, returns, north, south).foreach(of => ok(run(files, of)))
    named(files, shared, south).size shouldBe 3
    named(files, tableOf(returns), returns).size shouldBe 4
  }

  test(
    "recover-state of one source says what it does, and its dry run changes nothing; a state " +
      "that is lost ends in 4 with the ways on, and goes on from the one that is given"
  ) {
    val files = deployment()
    import files.drop
    val orders = files.fileSource(newSourceId())
    drop(orders, "a.csv", "id,name\n1,a\n")
    ok(run(files, orders))
    val of = Seq("--source", orders.id.value)

    // With its control plane, there is nothing to recover.
    val well = ok(recover(files, of ++ Reason: _*))
    well.lines.head should startWith(s"Nothing of ${orders.id.value}/bronze is to be recovered")
    well.lines.head should endWith("Nothing was changed.")

    planeLost()
    withClue(alignEpochs(files).err)(alignEpochs(files).exit shouldBe Main.Exit.Ok)

    val picture = ok(recover(files, of :+ "--dry-run": _*))
    picture.lines.head should startWith(s"${orders.id.value}/bronze: would be recovered.")
    picture.lines.last should include("no lease was taken and nothing was written")
    recoveries() shouldBe 0

    val done = ok(recover(files, of ++ Reason: _*))
    done.lines.head should startWith(
      s"The state of ${orders.id.value}/bronze was recovered by the run"
    )
    sequencesIn("state_recovery") shouldBe Seq(s"${orders.id.value}/bronze")
    drop(orders, "b.csv", "id,name\n2,b\n")
    ok(run(files, orders))
    named(files, tableOf(orders), orders) shouldBe Seq(("1", "a"), ("2", "b"))
  }

  test("what a command line of recover-state may not say is a usage error, with nothing opened") {
    val files = deployment()
    def usage(more: String*): String = {
      val ended = recover(files, more: _*)
      withClue(ended.err)(ended.exit shouldBe Main.Exit.Usage)
      ended.errors.head
    }
    usage("--reason", "x") should include("--source or --all must be given")
    usage("--source", "a.b", "--all", "--dry-run") should include(
      "--source and --all are two ways to say which sequences"
    )
    usage("--all") should include("one of --reason and --dry-run must be given")
    usage("--all", "--dry-run", "--reason", "x") should include(
      "--reason is given with --dry-run"
    )
    usage("--all", "--layer", "silver", "--dry-run") should include("--layer is given with --all")
    usage("--all", "--forget-watermark", "--reason", "x") should include(
      "--forget-watermark is given with --all"
    )
    usage("--source", "a.b", "--rebuild", "--reason", "x") should include(
      "--rebuild is given without --layer silver"
    )
    usage("--source", "a.b", "--layer", "silver", "--keep-watermark", "--reason", "x") should
      include("--rebuild is the one state that is given for it")
    usage("--source", "a.b", "--backfill", "h", "--forget-watermark", "--reason", "x") should
      include("none is given for it")
    usage("--source", "a.b", "--forget-watermark", "--dry-run") should include(
      "--forget-watermark is given with --dry-run"
    )
    usage("--source", "a.b", "--backfill", "h", "--layer", "silver", "--dry-run") should include(
      "a backfill is a sequence of Bronze"
    )
  }
}
