package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.engine.LogContext
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  CapturedLogs,
  CoordinationSchema,
  CoordinationStores,
  DeploymentFiles,
  LocalSparkSuite
}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.SparkSession
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.Matcher
import org.scalatest.matchers.should.Matchers

/**
 * A table that asks Delta to compact it after each write to it (`delta.autoOptimize.autoCompact`),
 * written by the command `run` as it is deployed (ADR-0031 §3; discovery §17, P11.8): the
 * session of a run says that Delta compacts nothing after a write, and a session that says is
 * obeyed whatever its table says (`DeltaOptimizeContractSpec`). So the table is written as any
 * other, batch after batch, and its run says once that it asks for what the engine does not do,
 * and that the command `compact` is what puts its files together: in its log, as a warning of
 * the run, and on the error output of its command, as what its configuration is warned of is
 * said, once for an invocation however many runs it makes (ADR-0033 §4).
 *
 * The commands are in this JVM, through `Main.run`, each with the session that it opens for
 * itself; what they left is read from the logs of their tables on disk. The property is set by
 * a session of another writer of the lake, on its LogStore, as an operator would set it.
 */
final class TableThatAsksToBeCompactedSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with ControlPlaneSuite {

  import TableThatAsksToBeCompactedSpec._

  private lazy val files =
    new DeploymentFiles(pg, Files.createTempDirectory("asks-to-be-compacted-"))
  import files.{arguments, drop}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  /** A source of CSV files into Bronze and Silver, each row of a key of its own. */
  private def intoBothLayers(): Source = {
    val id = newSourceId()
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |targets:
         |  bronze: { table: bronze/${id.value.replace('.', '/')} }
         |  silver: { table: silver/${id.value.replace('.', '/')} }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  private def tableOf(of: Source, layer: String): Path =
    files.lake.resolve(s"$layer/${of.id.value.replace('.', '/')}")

  /** The operation of each commit of a table, in their order, as the files of its log say them. */
  private def operationsOf(table: Path): Seq[String] =
    Using
      .resource(Files.list(table.resolve("_delta_log")))(
        _.iterator.asScala.filter(_.getFileName.toString.endsWith(".json")).toVector.sorted
      )
      .map { commit =>
        val info = Files.readAllLines(commit, UTF_8).asScala.head
        Operation.findFirstMatchIn(info).map(_.group(1)).getOrElse(info)
      }

  /** What an operator does to the tables of the lake, in a session of their own on its LogStore. */
  private def asAnOperator(statements: String*): Unit = {
    val scratch = Files.createTempDirectory("an-operator-")
    val settings = LocalSparkSuite.baseConf(scratch, "an-operator") ++
      CoordinationStores.sparkSettings(
        CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)
      )
    val session = settings
      .foldLeft(SparkSession.builder()) { case (builder, (key, value)) =>
        builder.config(key, value)
      }
      .getOrCreate()
    try statements.foreach(statement => session.sql(statement).collect(): Unit)
    finally {
      RunSession.close(session)
      LocalSparkSuite.deleteRecursively(scratch)
    }
  }

  /**
   * One invocation of `run` on a source into a layer, and what it warned of a table that asks
   * to be compacted.
   */
  private def run(of: Source, layer: String): Told = {
    val (ran, logged) = CapturedLogs.under("lakehouse.ingestion", Level.WARN) {
      command(Map.empty)(arguments(of) ++ Seq("--layer", layer): _*)
    }
    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    Told(
      logged.filter(_.message.contains("asks to be compacted")),
      ran.errors.filter(_.contains("asks to be compacted"))
    )
  }

  /** The table, what asks, that the engine does not, and what does: what every warning says. */
  private def sayIt(table: Path): Matcher[String] =
    include("asks to be compacted after each write to it") and
      include(table.getFileName.toString) and
      include(Property) and
      include("the engine does not") and
      include("compact --source <id> --layer <layer>")

  test("a run compacts no table after it writes to it, one that asks for it among them") {
    val of = intoBothLayers()
    val (bronze, silver) = (tableOf(of, "bronze"), tableOf(of, "silver"))
    drop(of, "f1.csv", "id,name\n1,a\n")
    // The tables are made, and say nothing of it: no run is told anything.
    run(of, "bronze") shouldBe Told(Nil, Nil)
    run(of, "silver") shouldBe Told(Nil, Nil)
    asAnOperator(
      Seq(bronze, silver).map(table =>
        s"ALTER TABLE delta.`${table.toUri}` SET TBLPROPERTIES ('$Property' = 'true')"
      ): _*
    )
    val (madeBronze, madeSilver) = (operationsOf(bronze), operationsOf(silver))

    // Three batches more, each of a key of its own: a file more in each table, at each.
    val told = (2 to 4).map { n =>
      drop(of, s"f$n.csv", s"id,name\n$n,a\n")
      (run(of, "bronze"), run(of, "silver"))
    }

    // Nothing was compacted: each table has the commits of its batches after what it had, and
    // no other. Delta would have compacted each at the second batch after the property.
    operationsOf(bronze).drop(madeBronze.size) shouldBe Seq.fill(3)("WRITE")
    operationsOf(silver).drop(madeSilver.size) shouldBe Seq.fill(3)("MERGE")
    (operationsOf(bronze) ++ operationsOf(silver)) should not contain "OPTIMIZE"

    // And each run said so once, of its table: what asks, that the engine does not, and what does.
    told.foreach { case (ofBronze, ofSilver) =>
      Seq(ofBronze -> bronze, ofSilver -> silver).foreach { case (said, table) =>
        withClue(s"$table: ${said.logged.map(_.message)}: ") {
          said.logged should have size 1
          val line = said.logged.head
          line.level shouldBe Level.WARN
          line.message should sayIt(table)
          // It is of its run, as every line of one is.
          line.context.get(LogContext.Source) shouldBe Some(of.id.value)
          line.context.get(LogContext.Run) should not be empty
        }
        // And to whoever started it, on the error output of the command, as a warning.
        withClue(s"$table: ${said.onTheErrorOutput}: ") {
          said.onTheErrorOutput should have size 1
          said.onTheErrorOutput.head should (startWith("warning: the table at ") and sayIt(table))
        }
      }
    }
  }

  test("a quarantine that asks to be compacted is warned of with the command that compacts one") {
    val of = files.fileSource(newSourceId(), rejected = Some("0.9"))
    val quarantine = files.lake.resolve(s"_quarantine/bronze/${of.id.value}")
    drop(of, "f1.csv", "id,name\n1,a\n91,b,one value too many\n")
    run(of, "bronze") shouldBe Told(Nil, Nil)
    asAnOperator(
      s"ALTER TABLE delta.`${quarantine.toUri}` SET TBLPROPERTIES ('$Property' = 'true')"
    )
    val made = operationsOf(quarantine)
    drop(of, "f2.csv", "id,name\n2,a\n92,b,one value too many\n")

    val said = run(of, "bronze")

    // It is written as any other, and nothing compacts it (ADR-0033 §4, §5).
    operationsOf(quarantine).drop(made.size) shouldBe Seq("WRITE")
    withClue(s"${said.onTheErrorOutput}: ") {
      said.onTheErrorOutput should have size 1
      said.onTheErrorOutput.head should (startWith("warning: the table at ") and sayIt(quarantine))
      // The command, as it is told that what it compacts is the quarantine of the source.
      said.onTheErrorOutput.head should include(
        "the source that the quarantine is of and its layer (compact --source <id> --layer " +
          "<layer> --quarantine)"
      )
    }
    // And in the log of its run, once: with nothing logged, nothing was held to it.
    said.logged should have size 1
    said.logged.head.message should include("--layer <layer> --quarantine")
  }

  test("an invocation that makes several runs warns of its table once, and each run in its log") {
    val id = newSourceId()
    val of = files.fileSource(id, options = ", max_files_per_batch: 1")
    val bronze = tableOf(of, "bronze")
    drop(of, "f1.csv", "id\n1\n")
    run(of, "bronze") shouldBe Told(Nil, Nil)
    asAnOperator(s"ALTER TABLE delta.`${bronze.toUri}` SET TBLPROPERTIES ('$Property' = 'true')")
    val made = operationsOf(bronze)
    (2 to 4).foreach(n => drop(of, s"f$n.csv", s"id\n$n\n"))

    // One invocation, a run for each file.
    val said = run(of, "bronze")

    operationsOf(bronze).drop(made.size) shouldBe Seq.fill(3)("WRITE")
    said.logged.map(_.context.get(LogContext.Run)).distinct should have size 3
    said.logged.foreach(_.message should sayIt(bronze))
    withClue(s"${said.onTheErrorOutput}: ") {
      said.onTheErrorOutput should have size 1
      said.onTheErrorOutput.head should (startWith("warning: the table at ") and sayIt(bronze))
    }
  }
}

object TableThatAsksToBeCompactedSpec {

  /**
   * What an invocation warned of a table that asks to be compacted.
   *
   * @param logged the lines of its log, each of a run
   * @param onTheErrorOutput the lines of its error output
   */
  final private case class Told(logged: Seq[CapturedLogs.Logged], onTheErrorOutput: Seq[String])

  /** The property of a table that asks Delta to compact it after each write to it. */
  private val Property = "delta.autoOptimize.autoCompact"

  /** The operation of a commit, in the line that says what the commit is. */
  private val Operation = """"operation":"([^"]*)"""".r
}
