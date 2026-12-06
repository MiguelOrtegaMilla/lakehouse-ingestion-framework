package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{EngineColumns, RootUri, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import lakehouse.ingestion.it.support.TableGenerator._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles}
import org.apache.spark.sql.functions.col
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the suites that take a table of a database to Silver by the commands of a deployment
 * share (`GeneratedSilverCommandSpec`, `GeneratedSilverFullLoadCommandSpec`): the deployment,
 * whose lake the suite reads, in each way that a batch of Silver keeps its rows (ADR-0029); a
 * command in a process of its own; and what Silver has of a source, with the staging of the
 * source as the way of the deployment leaves it after each command.
 */
trait GeneratedSilverCommands extends JdbcIngestionSuite with SilverRunsSuite {
  this: TestSuite with Matchers =>

  // The lake that the suite reads is the one of the processes.
  protected lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  // Each case asks the ledger of its source, once its last command has ended.
  override protected def asksTheLedgerItself: Boolean = true

  protected lazy val stagingProfile: Path =
    files.profileFile(silver = Some("{ staging: { from_rows: 0 } }"))

  /** The two ways that a deployment keeps the rows of a batch of Silver: staged or not. */
  protected val Ways =
    Seq("their rows on the disks of their run" -> false, "their rows staged" -> true)

  protected val Start = Instant.parse("2026-01-01T00:00:00Z")

  /** The window of the `n`th batch of a source loaded by its watermark: the `n`th day of 2026. */
  protected def day(n: Int): Window =
    Window(Start.plus((n - 1).toLong, ChronoUnit.DAYS), Start.plus(n.toLong, ChronoUnit.DAYS))

  protected val ByItsWatermark =
    s"""{ mode: incremental, watermark: { column: updated_at, safety_margin: 1m, start: "$Start" }, max_batch_range: 1d }"""

  protected val Everything =
    Mix(
      inserts = 6,
      updates = 3,
      deletes = 2,
      ties = 3,
      replaced = 2,
      moved = 2,
      lost = 2,
      early = 2
    )

  /** The changes of the first round, which has nothing to update or delete. */
  protected val First = Everything.copy(updates = 0, deletes = 0)

  /** A source of a table of orders, read as `sales_ro`, with a table of Silver by its key. */
  protected def ordersSource(table: String, load: String, more: String = ""): Source =
    files.tableSource(
      newSourceId(),
      s"public.$table",
      files.connection("sales_ro", pg.password("sales_ro"), url = pg.jdbcUrl("sales")),
      load = load,
      silver = Seq("order_id"),
      more = more
    )

  // ---------------------------------------------------------------------------------------------
  // The commands, each in a process of its own
  // ---------------------------------------------------------------------------------------------

  /** A command of the deployment of a way, which is to end in 0. */
  protected def command(staged: Boolean)(arguments: Seq[String]): String = {
    val profile = if (staged) stagingProfile else files.validProfile
    val line = (arguments.head +: Seq("--profile", profile.toString)) ++ arguments.tail
    val ended = CommandProcess.start(line, files.newLog()).await(3.minutes)
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    ended.log
  }

  /** The arguments of a command on a source, but for the profile, which `command` gives. */
  protected def on(of: Source, name: String, more: String*): Seq[String] =
    Seq(name, "--sources", files.sources.toString, "--source", of.id.value) ++ more

  /** One batch of the source into Bronze: the next window, or the table whole. */
  protected def intoBronze(staged: Boolean, of: Source): String =
    command(staged)(on(of, "run", "--max-batches", "1"))

  /** One run of the source into Silver, which is to commit a batch, and what the deployment holds. */
  protected def intoSilver(staged: Boolean, of: Source): String = {
    val said = command(staged)(on(of, "run", "--layer", "silver"))
    said should include(s"committed the batch ${app(of)}#")
    stagingAsItsWay(staged, of)
    said
  }

  // ---------------------------------------------------------------------------------------------
  // What Silver has, and the staging
  // ---------------------------------------------------------------------------------------------

  /** A row of Silver of a source: what the generator gives a row, and whether it is marked. */
  protected type Kept = (Row, Boolean)

  /** The rows of the source in its table of Silver, by key. */
  protected def silverOf(of: Source): Vector[Kept] = {
    val table = spark.read.format("delta").load(silver(of).uri)
    val channel = table.columns.contains("channel")
    table
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select(
        Seq(
          col("order_id"),
          col("customer_email"),
          col("amount"),
          col("status"),
          col("updated_at"),
          col(EngineColumns.IsDeleted)
        ) ++ Option.when(channel)(col("channel")): _*
      )
      .collect()
      .toVector
      .map { row =>
        Row(
          row.getLong(0),
          Option(row.getString(1)),
          BigDecimal(row.getDecimal(2)),
          row.getString(3),
          row.getAs[Timestamp](4).toInstant,
          if (channel) Option(row.getString(6)) else None
        ) -> row.getBoolean(5)
      }
      .sortBy(_._1.orderId)
  }

  /** The last image of each key that `images` has, by its moment, none of them marked. */
  protected def lastOf(images: Vector[Row]): Vector[Kept] =
    images
      .groupBy(_.orderId)
      .values
      .map(of => of.maxBy(_.updatedAt) -> false)
      .toVector
      .sortBy(_._1.orderId)

  protected def staging(of: Source): TableLocation =
    locator.locate(Staging.table(of.id, Layer.Silver))

  protected def stagingDirectory(of: Source): java.nio.file.Path =
    Paths.get(URI.create(staging(of).uri))

  /**
   * The batches of Silver of a source keep their rows as the profile of the deployment says. A
   * deployment that stages them has the staging of the source empty once a command has ended,
   * with no file of a row in it; one that does not has no staging at all.
   */
  protected def stagingAsItsWay(staged: Boolean, of: Source): Unit = {
    val last = statuses(of).last._1
    SilverPlan.keepsOf(batch(of, last).plan) shouldBe
      Right(if (staged) SilverPlan.Keeps.Staged else SilverPlan.Keeps.Local)
    if (!staged) (Files.exists(stagingDirectory(of)) shouldBe false): Unit
    else {
      spark.read.format("delta").load(staging(of).uri).count() shouldBe 0L
      Using.resource(Files.list(stagingDirectory(of))) {
        _.iterator.asScala.map(_.getFileName.toString).filterNot(_.startsWith("_")).toVector
      } shouldBe empty: Unit
    }
  }

}
