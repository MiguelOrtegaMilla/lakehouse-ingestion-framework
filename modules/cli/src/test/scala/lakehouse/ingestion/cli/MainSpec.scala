package lakehouse.ingestion.cli

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import java.io.IOException
import java.sql.SQLException
import java.time.Instant
import java.util.TimeZone

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{
  ConfigLoader,
  ConnectorKind,
  Profile,
  RelativePath,
  SecretResolver,
  SourceId
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.connector.ConnectorRegistry
import lakehouse.ingestion.engine.delta.{BatchWrite, SchemaChange}
import lakehouse.ingestion.engine.files.{FileSourceConnector, Landing}
import lakehouse.ingestion.logstore.coordination.CoordinationSettings
import lakehouse.ingestion.logstore.{
  FaultHooks,
  FaultPoint,
  PostgresLogStore,
  StartupGuard,
  StartupRefusedException
}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField}
import org.scalatest.{BeforeAndAfterAll, EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The command line: what `validate` prints, and the code each way of ending gives the process. */
final class MainSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues
    with BeforeAndAfterAll {

  import MainSpec.Ran

  /** The usage as words: what it says, whatever lines its sentences are broken into. */
  private lazy val usage: String = Main.Usage.replaceAll("\\s+", " ")

  private def run(args: String*): Ran = runWith(Map.empty)(args: _*)

  /** With an environment of the test's own: no command of a test reads that of the build. */
  private def runWith(environment: Map[String, String])(args: String*): Ran = {
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)
    val exit = Main.run(
      args,
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      environment.get
    )
    Ran(exit, out.toString("UTF-8"), err.toString("UTF-8"))
  }

  private val repository: Path =
    Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(dir => Files.isDirectory(dir.resolve("conf/sources")))
      .getOrElse(fail("conf/sources was not found above the working directory"))

  private val exampleProfile = repository.resolve("conf/app/local.example.yaml").toString
  private val exampleSources = repository.resolve("conf/sources").toString

  private val work: Path = Files.createTempDirectory("main-spec")

  override def afterAll(): Unit = {
    def delete(path: Path): Unit = {
      if (Files.isDirectory(path))
        Option(path.toFile.listFiles()).toSeq.flatten.foreach(f => delete(f.toPath))
      Files.deleteIfExists(path): Unit
    }
    delete(work)
  }

  private def write(file: Path, text: String): Path = {
    Files.createDirectories(file.getParent)
    Files.write(file, text.getBytes(UTF_8))
  }

  private def example(file: String): String =
    new String(Files.readAllBytes(repository.resolve(file)), UTF_8)

  test("validate: the examples of the repository are valid, and each source has its version") {
    val ran = run("validate", "--profile", exampleProfile, "--sources", exampleSources)

    ran.exit shouldBe Main.Exit.Ok
    ran.err shouldBe empty
    val lines = ran.out.linesIterator.toVector
    lines.head shouldBe s"The configuration is valid: $exampleProfile, and 2 sources."
    lines(1) shouldBe "The lake is file:///home/CHANGE_ME/lakehouse-data/lake."
    lines(2) should fullyMatch regex
      """  sales\.orders   enabled  jdbc  incremental  bronze/sales/orders, silver/sales/orders  [0-9a-f]{12}"""
    lines(3) should fullyMatch regex
      """  sales\.returns  enabled  file  new_files    bronze/sales/returns                      [0-9a-f]{12}"""
    lines should have size 4
  }

  test("validate: what the README and the guide show for the examples is what the command prints") {
    // The documentation shows the output for the examples of the repository. If the examples
    // change, or the way a configuration is hashed, this fails and says what to show instead.
    val printed = run("validate", "--profile", exampleProfile, "--sources", exampleSources).out
      .replace(s"$repository/", "")
      .trim

    Seq("README.md", "docs/configuration/adding-a-source.md").foreach { document =>
      withClue(s"$document should show:\n$printed\n") {
        example(document) should include(s"```text\n$printed\n```")
      }
    }
  }

  test("validate: the options are taken in any order") {
    run(
      "validate",
      "--sources",
      exampleSources,
      "--profile",
      exampleProfile
    ).exit shouldBe Main.Exit.Ok
  }

  test(
    "validate: a configuration that is not valid ends in 4, with every error on a line of its own"
  ) {
    val profile = write(
      work.resolve("invalid/profile.yaml"),
      example("conf/app/local.example.yaml")
        .replace("deployment: single-machine", "deployment: laptop")
    )
    val sources = work.resolve("invalid/sources")
    val orders = write(
      sources.resolve("sales.orders.yaml"),
      example("conf/sources/sales.orders.yaml").replace("column: updated_at", "colum: updated_at")
    )
    write(sources.resolve("sales.returns.yaml"), example("conf/sources/sales.returns.yaml"))

    val ran = run("validate", "--profile", profile.toString, "--sources", sources.toString)

    ran.exit shouldBe 4
    ran.out shouldBe empty
    ran.errors shouldBe Seq(
      s"$profile: lake.deployment must be one of single-machine, cluster",
      s"$orders: load.watermark.column is missing",
      s"$orders: load.watermark.colum is not a field that is known here: did you mean 'column'?",
      "3 errors in 2 files. The configuration is not valid."
    )
  }

  test("validate: files that are not there end in 4 as well, and say which") {
    val ran = run("validate", "--profile", "no/such/profile.yaml", "--sources", "no/such/sources")

    ran.exit shouldBe Main.Exit.Permanent
    ran.errors shouldBe Seq(
      "no/such/profile.yaml: does not exist",
      "no/such/sources: is not a directory: it is where the sources are, one file for each",
      "2 errors in 2 files. The configuration is not valid."
    )
  }

  test("validate: a warning is said, and the configuration is valid all the same") {
    val profile = write(
      work.resolve("warned/profile.yaml"),
      example("conf/app/local.example.yaml")
        .replace("file:///home/CHANGE_ME/lakehouse-data/lake", "file:///tmp/lake")
    )

    val ran = run("validate", "--profile", profile.toString, "--sources", exampleSources)

    ran.exit shouldBe Main.Exit.Ok
    ran.errors should have size 1
    ran.errors.head should startWith(s"warning: $profile: lake.uri is under /tmp")
    ran.out should include("The configuration is valid")
  }

  test("validate: one error in one file is counted as one") {
    val profile = write(work.resolve("one/profile.yaml"), "lake: [unclosed")

    run("validate", "--profile", profile.toString, "--sources", exampleSources).errors.last shouldBe
      "1 error in 1 file. The configuration is not valid."
  }

  test("the exit codes are those of the contract with the orchestrator, one meaning each") {
    // Discovery §14.1. The numbers are what an orchestrator is configured with: they are
    // pinned here by their value, and not by the name that the code calls them.
    Main.Exit.All shouldBe Seq(
      0 -> "ok",
      2 -> "skipped: locked",
      3 -> "transient failure",
      4 -> "permanent failure",
      5 -> "data threshold exceeded",
      64 -> "usage error",
      70 -> "internal error"
    )
    Main.Exit.All.map(_._1).distinct should have size Main.Exit.All.size.toLong
    // A command line that is wrong must not look like a lease that is taken, which an
    // orchestrator answers by trying again at its next trigger.
    Main.Exit.Usage should not be Main.Exit.SkippedLocked
    (Main.Exit.Ok, Main.Exit.SkippedLocked, Main.Exit.Transient) shouldBe ((0, 2, 3))
    (Main.Exit.Permanent, Main.Exit.DataThreshold, Main.Exit.Usage) shouldBe ((4, 5, 64))
    // Decided for P8, and here already so that nothing else takes the number.
    Main.Exit.Internal shouldBe 70
  }

  test("the usage says which code is which") {
    usage should include("exit codes: 0 the configuration is valid, the schemas are at")
    usage should include("2 another run holds the lease of the source")
    usage should include("3 a database could not be reached, the run lost its lease")
    usage should include("4 the configuration is not valid, a database refused")
    usage should include("5 more records were rejected than the source allows")
    usage should include("64 the command line is not one")
  }

  test("the warning of the first signal says what the command does with it") {
    // The commands that ask before each run of a chain (P6.10), as they said before.
    Seq("run", "backfill", "reconcile-deletes").foreach { command =>
      Main.onASignal(Seq(command, "--profile", "p.yaml")) shouldBe
        "the batch in course finishes, and no other starts"
    }
    // A compaction asks before it starts and while it waits for the leases of its writers,
    // and nowhere else (ADR-0033 §2): it has no batch.
    Main.onASignal(Seq("compact", "--layer", "silver")) shouldBe
      "a compaction that has not started, or that waits for the leases of the sources that " +
      "write its table, stops, and gives up what it holds; one that compacts goes on to its commit"
    // A vacuum asks before it starts, and one that has started goes on (ADR-0034); its dry run
    // is no run, and does not ask.
    Main.onASignal(Seq("vacuum", "--layer", "silver")) shouldBe
      "a vacuum that has not started stops; one that has started goes on to its end"
    Main.onASignal(Seq("vacuum", "--source", "s.o", "--dry-run")) shouldBe
      "the command goes on to its end"
    // What saves the states that are due asks between two sources (ADR-0037 §2).
    Main.onASignal(Seq("save-state", "--due")) shouldBe
      "the states of the source in course are saved, and no other source is started"
    Main.onASignal(Seq("save-state", "--source", "s.o")) shouldBe "the command goes on to its end"
    // An expiry of a quarantine asks before it starts too (ADR-0035).
    Main.onASignal(Seq("expire-quarantine", "--source", "s.o")) shouldBe
      "an expiry that has not started stops; one that has started goes on to its end"
    // An erasure asks before it starts and while it waits for its leases (ADR-0035); its dry
    // run is no run, and does not ask.
    Main.onASignal(Seq("erase", "--source", "s.o")) shouldBe
      "an erasure that has not started, or that waits for the leases of the sequences that " +
      "write its tables, stops, and deletes nothing; one that deletes goes on to its end"
    Main.onASignal(Seq("erase", "--source", "s.o", "--dry-run")) shouldBe
      "the command goes on to its end"
    // No other command asks.
    Seq(
      "validate",
      "migrate",
      "abandon-batch",
      "reprocess",
      "reset-state",
      "quarantine",
      "maintain-table",
      "ingest"
    ).foreach { command =>
      Main.onASignal(Seq(command)) shouldBe "the command goes on to its end"
    }
    Main.onASignal(Nil) shouldBe "the command goes on to its end"
  }

  test("a command line that is not one ends in 64, with what is wrong and how it is written") {
    val wrong = Seq(
      Seq.empty[String] -> "error: no command",
      Seq("ingest") -> "error: 'ingest' is not a command",
      Seq("run") -> "error: --profile, --source and --sources must be given",
      Seq("validate") -> "error: --profile and --sources must be given",
      Seq("validate", "--profile", exampleProfile) -> "error: --sources must be given",
      Seq("validate", "--profile") -> "error: --profile has no value after it",
      Seq(
        "validate",
        "--profile",
        "a",
        "--profile",
        "b",
        "--sources",
        "c"
      ) -> "error: --profile is given twice",
      Seq(
        "validate",
        "--profile",
        "a",
        "--sources",
        "c",
        "--verbose"
      ) -> "error: '--verbose' is not an option of this command",
      Seq(
        "validate",
        "conf/app/local.yaml"
      ) -> "error: 'conf/app/local.yaml' is not an option of this command"
    )

    wrong.foreach { case (args, problem) =>
      withClue(args.mkString(" ")) {
        val ran = run(args: _*)
        ran.exit shouldBe 64
        ran.out shouldBe empty
        ran.errors.head shouldBe problem
        ran.err should include(
          "usage: lakehouse-ingestion validate --profile <file> --sources <directory>"
        )
      }
    }
  }

  test("what was typed is shown without what a terminal would obey") {
    val ran = run("\u001B[2Jvalidate\u0007")

    ran.exit shouldBe Main.Exit.Usage
    ran.errors.head shouldBe "error: '[2Jvalidate' is not a command"
  }

  // What `migrate` does to a database is tested against one (MigrateCommandSpec, in the
  // integration tests). Here is what it refuses before it opens a connection.

  test("migrate: a command line that is not one ends in 64, before anything is read") {
    val wrong = Seq(
      Seq("migrate") -> "error: --password and --profile must be given",
      Seq("migrate", "--profile", exampleProfile) -> "error: --password must be given",
      Seq("migrate", "--password", "env:P") -> "error: --profile must be given",
      Seq("migrate", "--profile", exampleProfile, "--password", "env:P", "--sources", "x") ->
        "error: '--sources' is not an option of this command",
      Seq("migrate", "--profile", exampleProfile, "--password", "env:P", "--user") ->
        "error: --user has no value after it",
      Seq("migrate", "--profile", exampleProfile, "--password", "env:") ->
        "error: --password has env: without the name of an environment variable after it"
    )

    wrong.foreach { case (args, problem) =>
      withClue(args.mkString(" ")) {
        val ran = run(args: _*)
        ran.exit shouldBe Main.Exit.Usage
        ran.errors.head shouldBe problem
        ran.out shouldBe empty
      }
    }
  }

  test("migrate: a password that is written out is refused, and is not said again") {
    val ran = run("migrate", "--profile", exampleProfile, "--password", "s3cr3t-Pa55word")

    ran.exit shouldBe Main.Exit.Usage
    ran.errors.head shouldBe
      "error: --password is not a reference: write env:NAME or file:/absolute/path, never the secret"
    ran.err should not include "s3cr3t"
    ran.out shouldBe empty
  }

  test("migrate: a role that is not the name of one is refused, and is not said again") {
    val ran =
      run("migrate", "--profile", exampleProfile, "--password", "env:P", "--user", "x; DROP ROLE y")

    ran.exit shouldBe Main.Exit.Usage
    ran.errors.head should startWith("error: --user ")
    ran.errors.head should not include "DROP"
  }

  test("migrate: a profile that is not valid ends in 4, and no connection is opened") {
    val missing =
      run("migrate", "--profile", work.resolve("none.yaml").toString, "--password", "env:P")
    missing.exit shouldBe Main.Exit.Permanent
    missing.errors.head should endWith("none.yaml: does not exist")
    missing.errors.last shouldBe "The profile is not valid, and nothing was migrated."

    val profile = write(
      work.resolve("migrate/profile.yaml"),
      example("conf/app/local.example.yaml").replace("tls: { mode: disable }", "tls: { mode: off }")
    )
    val wrong = run("migrate", "--profile", profile.toString, "--password", "env:P")
    wrong.exit shouldBe Main.Exit.Permanent
    wrong.errors.count(_.contains(".tls.mode")) shouldBe 2
    wrong.errors.last shouldBe "The profile is not valid, and nothing was migrated."
    wrong.out shouldBe empty
  }

  test(
    "what nothing classified, in any command, ends in 70: its type and where, not what it said"
  ) {
    // A lookup of the environment that fails as nothing expects: the command reads the password
    // of migrate through it, before it opens a connection.
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)
    val exit = Main.run(
      Seq("migrate", "--profile", exampleProfile, "--password", "env:MIGRATOR_PASSWORD"),
      new PrintStream(out, true, "UTF-8"),
      new PrintStream(err, true, "UTF-8"),
      _ => throw new IllegalStateException("a mistake that holds what it was handed: s3cr3t")
    )
    val errors = err.toString("UTF-8")

    exit shouldBe Main.Exit.Internal
    errors.linesIterator.toSeq.last should startWith(
      "error: nothing classified the failure, a mistake of the application: " +
        "java.lang.IllegalStateException at lakehouse.ingestion.cli.MainSpec"
    )
    errors should endWith("The log of the instance has it whole\n")
    errors should not include "s3cr3t"
    out.toString("UTF-8") shouldBe empty
    usage should include("70 a failure that nothing classified, a mistake of the application")
  }

  test("migrate: a password that is not where the command was told ends in 4") {
    val unset = run("migrate", "--profile", exampleProfile, "--password", "env:MIGRATOR_PASSWORD")
    unset.exit shouldBe Main.Exit.Permanent
    unset.errors.last shouldBe
      "error: --password cannot read the secret env:MIGRATOR_PASSWORD: the variable is not set"

    val noFile = run("migrate", "--profile", exampleProfile, "--password", "file:/run/secrets/none")
    noFile.exit shouldBe Main.Exit.Permanent
    noFile.errors.last should startWith(
      "error: --password cannot read the secret file:/run/secrets/none: "
    )
    noFile.out shouldBe empty
  }

  // What `maintain-table` does is tested against a database and a lake (MaintainTableCommandSpec,
  // in the integration tests). Here is what it refuses before it opens a connection.

  private def maintain(operation: String*)(more: String*): Ran =
    run(
      Seq("maintain-table") ++ operation ++ Seq(
        "--profile",
        exampleProfile,
        "--password",
        "env:MAINTENANCE_PASSWORD"
      ) ++ more: _*
    )

  test("maintain-table: a command line that is not one ends in 64, before anything is read") {
    val table = Seq("--table", "file:/data/lake/bronze/sales_orders")
    val reason = Seq("--reason", "its log was looked at")
    val wrong = Seq(
      run("maintain-table") ->
        ("error: maintain-table needs its operation first: adopt, readopt, reset, " +
          "collect-temps, align-epochs"),
      maintain()(table ++ reason: _*) ->
        ("error: maintain-table needs its operation first: adopt, readopt, reset, " +
          "collect-temps, align-epochs"),
      maintain("drop")(table ++ reason: _*) ->
        ("error: 'drop' is not an operation of maintain-table: adopt, readopt, reset, " +
          "collect-temps, align-epochs"),
      // align-epochs is of the leases of the control plane: of a key, or of all, and of no table.
      maintain("align-epochs")(reason: _*) -> "error: --key or --all must be given",
      maintain("align-epochs")(Seq("--all", "--key", "sales.orders/bronze") ++ reason: _*) ->
        "error: --key and --all are not given together",
      maintain("align-epochs")("--all") -> "error: --reason must be given",
      maintain("align-epochs")(Seq("--all") ++ table ++ reason: _*) ->
        "error: '--table' is not an option of this command",
      maintain("align-epochs")(Seq("--key", "sales.orders") ++ reason: _*) ->
        ("error: --key 'sales.orders' is not the key of a lease, as the error of a run names " +
          "it: " + LeaseKey.parse("sales.orders").swap.toOption.get),
      maintain("align-epochs")(Seq("--all", "--reason", " "): _*) ->
        "error: --reason says nothing: an operator's action says why it was asked for",
      maintain("readopt")(table: _*) -> "error: --reason must be given",
      maintain("readopt")(reason: _*) -> "error: --table must be given",
      maintain("readopt")(table ++ reason ++ Seq("--source", "sales.orders"): _*) ->
        "error: '--source' is not an option of this command",
      maintain("readopt")(Seq("--table", "bronze/sales_orders") ++ reason: _*) ->
        ("error: --table 'bronze/sales_orders' is not the location of a table: an absolute " +
          "URI with a path, as the error of a run names it"),
      maintain("readopt")(table ++ Seq("--reason", "  "): _*) ->
        "error: --reason says nothing: an operator's action says why it was asked for"
    )

    wrong.foreach { case (ran, problem) =>
      withClue(problem) {
        ran.exit shouldBe Main.Exit.Usage
        ran.errors.head shouldBe problem
        ran.out shouldBe empty
      }
    }
  }

  test("maintain-table: a password that is not where the command was told ends in 4") {
    val unset =
      maintain("reset")("--table", "file:/data/lake/bronze/sales_orders", "--reason", "dropped")

    unset.exit shouldBe Main.Exit.Permanent
    unset.errors.last shouldBe
      "error: --password cannot read the secret env:MAINTENANCE_PASSWORD: the variable is not set"
    unset.out shouldBe empty

    val ofEpochs = maintain("align-epochs")("--all", "--reason", "the control plane was made anew")
    ofEpochs.exit shouldBe Main.Exit.Permanent
    ofEpochs.errors.last shouldBe unset.errors.last
    ofEpochs.out shouldBe empty
  }

  test("maintain-table: a failure ends in the code of its class, as a run does") {
    MaintainTableCommand.exitOf(FailureClass.Transient) shouldBe Main.Exit.Transient
    MaintainTableCommand.exitOf(FailureClass.Conflict) shouldBe Main.Exit.Transient
    MaintainTableCommand.exitOf(FailureClass.Permanent) shouldBe Main.Exit.Permanent
    MaintainTableCommand.exitOf(FailureClass.Internal) shouldBe Main.Exit.Internal
    usage should include("maintain-table (adopt | readopt | reset | collect-temps)")
    usage should include("maintain-table align-epochs --profile <file>")
    usage should include("--password <reference> (--key <lease key> | --all)")
  }

  // What `run` does is tested against a database and a lake (RunCommandSpec, in the integration
  // tests). Here is what it refuses, or ends, before it opens a connection or a session.

  /** A profile whose roots are under `work`, made unless said, and whose databases are nowhere. */
  private def runProfile(name: String, makeRoots: Boolean = true): Path = {
    val lake = work.resolve(s"$name/lake")
    val landing = work.resolve(s"$name/landing")
    if (makeRoots) Seq(lake, landing).foreach(Files.createDirectories(_))
    write(
      work.resolve(s"$name/profile.yaml"),
      example("conf/app/local.example.yaml")
        .replace("file:///home/CHANGE_ME/lakehouse-data/lake", lake.toUri.toString)
        .replace("file:///home/CHANGE_ME/lakehouse-data/landing", landing.toUri.toString)
        // `.invalid` never resolves (RFC 6761): a command that connected would end in 3.
        .replace("localhost:5432", "db.unreachable.invalid:5432")
    )
  }

  /** The example sources, with what a test changes in the text of one of them. */
  private def runSources(name: String, change: (String, String => String)*): Path = {
    val directory = work.resolve(s"$name/sources")
    Seq("sales.orders", "sales.returns").foreach { id =>
      val text = change.foldLeft(example(s"conf/sources/$id.yaml")) {
        case (text, (`id`, edit)) => edit(text)
        case (text, _) => text
      }
      write(directory.resolve(s"$id.yaml"), text)
    }
    directory
  }

  /**
   * `run`, with the warnings of the profile left out of what it said: its lake is under /tmp and
   * its databases on another machine without TLS, which is warned of and valid.
   */
  private def runOf(profile: Path, sources: Path, source: String): Ran = {
    val ran =
      run("run", "--profile", profile.toString, "--sources", sources.toString, "--source", source)
    ran.copy(err = ran.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
  }

  test("run: a command line that is not one ends in 64, before anything is read") {
    val noSource = run("run", "--profile", "p.yaml", "--sources", "conf/sources")
    noSource.exit shouldBe Main.Exit.Usage
    noSource.errors.head shouldBe "error: --source must be given"

    val notAnId =
      run("run", "--profile", "p.yaml", "--sources", "conf/sources", "--source", "Sales.Orders")
    notAnId.exit shouldBe Main.Exit.Usage
    notAnId.errors.head shouldBe "error: --source must be words of lower-case letters, digits " +
      "and underscores, each starting with a letter and joined by dots, as sales.orders"
    notAnId.out shouldBe empty
  }

  test("run: --max-batches is a number of batches from 1, given once") {
    def refused(value: String): Unit = {
      val ran = run(
        "run",
        "--profile",
        "p.yaml",
        "--sources",
        "conf/sources",
        "--source",
        "sales.orders",
        "--max-batches",
        value
      )
      ran.exit shouldBe Main.Exit.Usage
      ran.errors.head shouldBe s"error: --max-batches '$value' is not a number of batches, from 1": Unit
    }
    Seq("0", "-1", "two", "01", "+2", "2147483648").foreach(refused)
    run(
      "run",
      "--profile",
      "p.yaml",
      "--sources",
      "conf/sources",
      "--source",
      "sales.orders",
      "--max-batches",
      "1",
      "--max-batches",
      "2"
    ).errors.head shouldBe "error: --max-batches is given twice"
  }

  test(
    "run: --layer is one of the layers of a source, given once, and nothing is run for another"
  ) {
    def layered(layers: String*): Ran =
      run(
        Seq(
          "run",
          "--profile",
          "p.yaml",
          "--sources",
          "conf/sources",
          "--source",
          "sales.orders"
        ) ++
          layers.flatMap(layer => Seq("--layer", layer)): _*
      )
    Seq("gold", "Silver", "SILVER", "", "bronze,silver").foreach { layer =>
      withClue(layer) {
        val ran = layered(layer)
        ran.exit shouldBe Main.Exit.Usage
        ran.errors.head shouldBe s"error: --layer '$layer' must be one of bronze, silver"
      }
    }
    layered("bronze", "silver").errors.head shouldBe "error: --layer is given twice"
    run(
      "run",
      "--profile",
      "p.yaml",
      "--sources",
      "conf/sources",
      "--source",
      "sales.orders",
      "--layer"
    ).errors.head shouldBe "error: --layer has no value after it"
    // A layer that is one is a command line that is one: what it is refused for is its files.
    Seq("bronze", "silver").foreach(layer => layered(layer).exit shouldBe Main.Exit.Permanent)
  }

  test("run: a configuration that is not valid ends in 4, and nothing is run") {
    val sources =
      runSources("invalid", "sales.returns" -> (_.replace("format: csv", "format: xls")))

    val ran = runOf(runProfile("invalid"), sources, "sales.returns")

    ran.exit shouldBe Main.Exit.Permanent
    ran.errors.head should include("connector.format")
    ran.errors.last shouldBe "The configuration is not valid, and nothing was run."
    ran.out shouldBe empty
  }

  test("run: a source that is not in the configuration ends in 4, and says which are") {
    val sources = runSources("unknown")

    val ran = runOf(runProfile("unknown"), sources, "sales.refunds")

    ran.exit shouldBe Main.Exit.Permanent
    ran.errors shouldBe Seq(
      s"error: there is no source sales.refunds in $sources, and nothing was run. The sources " +
        "are: sales.orders, sales.returns"
    )
  }

  test("run: a source that is disabled ends well, and nothing is opened") {
    val sources = runSources(
      "disabled",
      "sales.returns" -> (_.replace("id: sales.returns\n", "id: sales.returns\nenabled: false\n"))
    )
    // Its roots are not there and its databases are nowhere: a pause needs none of them.
    val ran = runOf(runProfile("disabled", makeRoots = false), sources, "sales.returns")

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.err shouldBe empty
    ran.out.trim shouldBe "The source sales.returns is disabled (enabled: false), and was not " +
      "run: nothing was opened, read or recorded. Set enabled to true to run it again."
    SparkSession.getDefaultSession shouldBe empty
  }

  test("run: the application has a connector for every kind of source that it reads") {
    val loaded = ConfigLoader.load(runProfile("kinds"), runSources("kinds")).value.value
    val profile = loaded.profile
    val registry = RunCommand.connectors(profile, SecretResolver(_ => None))

    registry.kinds.map(_.name).toSet shouldBe ConnectorKind.BuiltIn.map(_.name).toSet
    loaded.sources.foreach(RunCommand.withoutConnector(_, registry) shouldBe None)
    // One that was put together with a kind left out says so of a source of that kind.
    val orders = loaded.sources.find(_.id.value == "sales.orders").value
    val filesOnly = ConnectorRegistry(new FileSourceConnector(new Landing(profile.landing.root)))
    RunCommand.withoutConnector(orders, filesOnly).value shouldBe
      "the source sales.orders is of kind 'jdbc', and this version of the application has no " +
      "connector for it: it has 'file'"
  }

  test("run: the JVM is set to UTC, and one that cannot be set so is refused") {
    val before = TimeZone.getDefault
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("Europe/Madrid"))
      // A JVM that does not take the zone, as one would not that has a rule against it.
      RunSession.jvmToUtc(set = _ => ()).left.value shouldBe
        "the time zone of the JVM is Europe/Madrid, and could not be set to UTC. A time with " +
        "no zone would mean one thing to the engine and another to a source, and rows would " +
        "be read twice, or not at all. Start the JVM with -Duser.timezone=UTC"
      RunSession
        .jvmToUtc(set = _ => throw new SecurityException("setDefault is not allowed"))
        .left
        .value should include("could not be set to UTC (setDefault is not allowed). A time")
      TimeZone.getDefault.getID shouldBe "Europe/Madrid"

      RunSession.jvmToUtc() shouldBe Right(())
      TimeZone.getDefault.getID shouldBe "UTC"
      java.time.ZoneId.systemDefault().getId shouldBe "UTC"
      // A JVM that is in UTC already is left as it is.
      RunSession.jvmToUtc(set = _ => ()) shouldBe Right(())
    } finally TimeZone.setDefault(before)
  }

  test("run: roots that are not there end in 4, each said, before any database") {
    val profile = runProfile("roots", makeRoots = false)
    val ran = runOf(profile, runSources("roots"), "sales.returns")

    ran.exit shouldBe Main.Exit.Permanent
    ran.errors should have size 3
    ran.errors.head should startWith(
      s"error: the root of lake.uri, ${work.resolve("roots/lake").toUri.toString.stripSuffix("/")}, is not a directory"
    )
    ran.errors(1) should startWith("error: the root of landing.root, ")
    ran.errors(1) should endWith(
      "The engine does not make it, since a root that is missing is more often a disk that is " +
        "not mounted: make it once, by hand"
    )
    ran.errors.last shouldBe "Nothing was run."

    // A file where a root is to be is not a root either.
    Files.createDirectories(work.resolve("roots/landing"))
    write(work.resolve("roots/lake"), "not a directory")
    val file = runOf(profile, runSources("roots"), "sales.returns")
    file.exit shouldBe Main.Exit.Permanent
    file.errors should have size 2
    file.errors.head should include("roots/lake, is not a directory")
  }

  test("run: a batch of another kind that is given up ends its run well, and the chain goes on") {
    val orders = SourceId.parse("sales.orders").value
    val run = RunId.generate()
    val batch = BatchId(TxnAppId.of(orders, Layer.Silver), BatchSeq.First.next)
    val left = Outcome.LeftToItsKind(run, batch, "it is a reconciliation, which reads keys")

    RunCommand.exitOf(left) shouldBe 0
    // Said on the error output, as what is to be looked at, and not as an error.
    RunCommand.report(orders, left) shouldBe (
      (
        RunCommand.Stream.Err,
        s"warning: The run $run of sales.orders gave up the batch $batch, with nothing of it " +
          "written, and ended well: it is a reconciliation, which reads keys. The next run " +
          "plans anew."
      )
    )

    // The next run of the invocation plans as its first does: with no horizon.
    val (out, err) = (new ByteArrayOutputStream, new ByteArrayOutputStream)
    var asked = Vector.empty[Option[io.circe.Json]]
    val code = Chain(
      Chain.Limits(maxBatches = None, Stop.Never),
      Chain.Words("The invocation of sales.orders", "batch", "batches", "and more.", "after."),
      new PrintStream(out, true, UTF_8),
      new PrintStream(err, true, UTF_8)
    )(_ => ()) { horizon =>
      asked :+= horizon
      if (asked.size == 1) left else Outcome.NothingNew(RunId.generate())
    }
    code shouldBe 0
    asked shouldBe Vector(None, None)
    out.toString(UTF_8) should include("made 2 runs and committed 0 batches")
  }

  test("run: a run that was skipped says who has the lease: a run, or a compaction and its table") {
    val orders = SourceId.parse("sales.orders").value
    val (run, holder) = (RunId.generate(), RunId.generate())
    val table = RelativePath.parse("silver/sales/orders").value
    def said(skipped: Outcome.Skipped): String = RunCommand.report(orders, skipped) match {
      case (RunCommand.Stream.Out, line) => line
      case other => fail(s"a run that was skipped is said as an error: $other")
    }
    val skipped = s"The run $run of sales.orders was skipped: "
    val rest = s", until ${Instant.EPOCH} at the latest. Nothing was read or written."

    said(Outcome.Skipped(run, holder, Instant.EPOCH)) shouldBe
      s"${skipped}the run $holder holds the lease of the source$rest"
    // A compaction that holds the lease, for its last attempt (ADR-0033 §1), is no run of the
    // source: the line says what it is, and of which table.
    said(Outcome.Skipped(run, holder, Instant.EPOCH, compacts = Some(table))) shouldBe
      s"${skipped}a compaction of silver/sales/orders, the run $holder, holds the lease of " +
      s"the source$rest"
    // And so is one that waits for it, with nobody holding it.
    said(Outcome.Skipped(run, holder, Instant.EPOCH, awaited = true, Some(table))) shouldBe
      s"${skipped}a compaction of silver/sales/orders, the run $holder, waits for the lease " +
      s"of the source$rest"
    said(Outcome.Skipped(run, holder, Instant.EPOCH, awaited = true)) shouldBe
      s"${skipped}a compaction, the run $holder, waits for the lease of the source$rest"

    // As an action of an operator says it, of the lease that it asked for.
    RunCommand.busy("the source in Silver", holder, awaited = false, Some(table)) shouldBe
      s"a compaction of silver/sales/orders, the run $holder, holds the lease of the source " +
      "in Silver"
    RunCommand.busy("the backfill history", holder, awaited = false) shouldBe
      s"the run $holder holds the lease of the backfill history"

    // An erasure takes the lease of every sequence that writes its tables (ADR-0035): it is
    // said to be one, where it waits for the lease and where it holds it, and of a backfill
    // as well, whose lease no compaction waits for.
    said(Outcome.Skipped(run, holder, Instant.EPOCH, awaited = true, erases = true)) shouldBe
      s"${skipped}an erasure, the run $holder, waits for the lease of the source$rest"
    said(Outcome.Skipped(run, holder, Instant.EPOCH, erases = true)) shouldBe
      s"${skipped}an erasure, the run $holder, holds the lease of the source$rest"
    RunCommand.busy("the backfill history", holder, awaited = true, erases = true) shouldBe
      s"an erasure, the run $holder, waits for the lease of the backfill history"
  }

  test("run: each way a run ends has its code") {
    val run = RunId.generate()
    val batch =
      BatchId(TxnAppId.of(SourceId.parse("sales.returns").value, Layer.Bronze), BatchSeq.First)
    def failed(failure: FailureClass): Outcome = Outcome.Failed(run, failure, "why")

    RunCommand.exitOf(Outcome.NothingNew(run)) shouldBe 0
    RunCommand.exitOf(Outcome.Ingested(run, batch, Nil, RunCounts.Nothing)) shouldBe 0
    RunCommand.exitOf(Outcome.RolledForward(run, batch, Nil, RunCounts.Nothing)) shouldBe 0
    RunCommand.exitOf(Outcome.Skipped(run, RunId.generate(), Instant.EPOCH)) shouldBe 2
    RunCommand.exitOf(Outcome.GivenUp(run, batch, "a file changed")) shouldBe 3
    RunCommand.exitOf(failed(FailureClass.Transient)) shouldBe 3
    // A conflict that outlasted the attempts of the write (discovery §14).
    RunCommand.exitOf(failed(FailureClass.Conflict)) shouldBe 3
    RunCommand.exitOf(failed(FailureClass.Permanent)) shouldBe 4
    RunCommand.exitOf(failed(FailureClass.Data)) shouldBe 5
    RunCommand.exitOf(failed(FailureClass.Internal)) shouldBe 70
  }

  /** `reconcile-deletes`, with the warnings of the profile left out of what it said. */
  private def reconcileOf(profile: Path, sources: Path, source: String): Ran = {
    val ran = run(
      "reconcile-deletes",
      "--profile",
      profile.toString,
      "--sources",
      sources.toString,
      "--source",
      source
    )
    ran.copy(err = ran.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
  }

  test("reconcile-deletes: a source and nothing else, or the command line is not one: 64") {
    def reconcile(more: String*): Ran =
      run(Seq("reconcile-deletes", "--profile", "p.yaml", "--sources", "conf/sources") ++ more: _*)

    reconcile().errors.head shouldBe "error: --source must be given"
    reconcile("--source", "Sales.Orders").errors.head should startWith(
      "error: --source must be words of lower-case letters"
    )
    // A reconciliation is of Silver alone, and is one batch: neither is said.
    reconcile("--source", "sales.orders", "--layer", "silver").errors.head shouldBe
      "error: '--layer' is not an option of this command"
    reconcile("--source", "sales.orders", "--max-batches", "1").errors.head shouldBe
      "error: '--max-batches' is not an option of this command"
    Seq(
      reconcile(),
      reconcile("--source", "sales.orders", "--layer", "silver"),
      reconcile("--source", "sales.orders", "--max-batches", "1")
    ).foreach { ran =>
      ran.exit shouldBe Main.Exit.Usage
      ran.out shouldBe empty
    }
    usage should include(
      "lakehouse-ingestion reconcile-deletes --profile <file> --sources <directory> --source <id>"
    )
    usage should include("the deletes were reconciled, or Silver has nothing of the source")
  }

  test("compact: a source, its layer and whether its quarantine, or the command line is not one") {
    def compact(more: String*): Ran =
      run(Seq("compact", "--profile", "p.yaml", "--sources", "conf/sources") ++ more: _*)

    compact().errors.head shouldBe "error: --source must be given"
    compact("--source", "Sales.Orders").errors.head should startWith(
      "error: --source must be words of lower-case letters"
    )
    compact("--source", "sales.orders", "--layer", "gold").errors.head shouldBe
      "error: --layer 'gold' must be one of bronze, silver"
    // It is no action of an operator, and it compacts once: neither is said.
    compact("--source", "sales.orders", "--reason", "x").errors.head shouldBe
      "error: '--reason' is not an option of this command"
    compact("--source", "sales.orders", "--max-batches", "1").errors.head shouldBe
      "error: '--max-batches' is not an option of this command"
    // The quarantine is said, or not: it takes no value.
    compact("--source", "sales.orders", "--quarantine", "--quarantine").errors.head shouldBe
      "error: --quarantine is given twice"
    compact("--source", "sales.orders", "--quarantine", "yes").errors.head shouldBe
      "error: 'yes' is not an option of this command"
    Seq(
      compact(),
      compact("--source", "sales.orders", "--layer", "gold"),
      compact("--source", "sales.orders", "--reason", "x"),
      compact("--source", "sales.orders", "--quarantine", "yes")
    ).foreach { ran =>
      ran.exit shouldBe Main.Exit.Usage
      ran.out shouldBe empty
    }
    usage should include(
      "lakehouse-ingestion compact --profile <file> --sources <directory> --source <id>"
    )
    usage should include("[--layer <layer>] [--quarantine | --lease-hold <duration>]")
    usage should include("--quarantine compact, vacuum: the quarantine of the source in the layer")
    usage should include(
      "or a compaction waits for it or holds it, or another compaction holds that of the " +
        "table, or a vacuum of it does, or an expiry of its records: nothing was done"
    )
  }

  test(
    "vacuum: a source, its layer, its quarantine and a dry run, or the command line is not one"
  ) {
    def vacuum(more: String*): Ran =
      run(Seq("vacuum", "--profile", "p.yaml", "--sources", "conf/sources") ++ more: _*)

    vacuum().errors.head shouldBe "error: --source must be given"
    vacuum("--source", "Sales.Orders").errors.head should startWith(
      "error: --source must be words of lower-case letters"
    )
    vacuum("--source", "sales.orders", "--layer", "gold").errors.head shouldBe
      "error: --layer 'gold' must be one of bronze, silver"
    // One table for each invocation (ADR-0034): there is no vacuum of every table.
    vacuum("--all").errors.head shouldBe "error: '--all' is not an option of this command"
    // The time that a file is kept for is the table's, and no command line says another.
    vacuum("--source", "sales.orders", "--retain", "0h").errors.head shouldBe
      "error: '--retain' is not an option of this command"
    // It is no action of an operator, and it holds the lease of no writer: neither is said.
    vacuum("--source", "sales.orders", "--reason", "x").errors.head shouldBe
      "error: '--reason' is not an option of this command"
    vacuum("--source", "sales.orders", "--lease-hold", "30m").errors.head shouldBe
      "error: '--lease-hold' is not an option of this command"
    // The quarantine and the dry run are said, or not: they take no value.
    vacuum("--source", "sales.orders", "--dry-run", "--dry-run").errors.head shouldBe
      "error: --dry-run is given twice"
    vacuum("--source", "sales.orders", "--dry-run", "yes").errors.head shouldBe
      "error: 'yes' is not an option of this command"
    Seq(
      vacuum(),
      vacuum("--all"),
      vacuum("--source", "sales.orders", "--layer", "gold"),
      vacuum("--source", "sales.orders", "--retain", "0h"),
      vacuum("--source", "sales.orders", "--dry-run", "yes")
    ).foreach { ran =>
      ran.exit shouldBe Main.Exit.Usage
      ran.out shouldBe empty
    }
    // Each of them is taken with the others: the command goes on to its profile, which is not
    // there.
    vacuum("--source", "sales.orders", "--layer", "silver", "--quarantine", "--dry-run").exit should
      not be Main.Exit.Usage
    usage should include(
      "lakehouse-ingestion vacuum --profile <file> --sources <directory> --source <id> " +
        "[--layer <layer>] [--quarantine] [--dry-run]"
    )
    usage should include("--dry-run vacuum: each path that a vacuum would delete now")
    usage should include("or it was vacuumed, had nothing to delete, or what a vacuum would delete")
    usage should include(
      "or a vacuum deleted nothing for a run in flight that writes its table, or the storage " +
        "did not let it delete a file"
    )
  }

  test("vacuum: a source with no table of Silver has no Silver to vacuum: 4, before any database") {
    // The databases of the profile are nowhere: a command that connected would end in 3.
    val profile = runProfile("vacuum")
    val sources = runSources("vacuum")
    def vacuum(more: String*): Ran = {
      val ran = run(
        Seq("vacuum", "--profile", profile.toString, "--sources", sources.toString) ++
          Seq("--source", "sales.returns") ++ more: _*
      )
      ran.copy(err = ran.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
    }
    // Its table of Silver, and the quarantine of its Silver: it has neither. Its dry run is
    // refused the same, and says that it read nothing.
    Seq(
      vacuum("--layer", "silver") -> "deleted",
      vacuum("--layer", "silver", "--quarantine") -> "deleted",
      vacuum("--layer", "silver", "--dry-run") -> "read"
    ).foreach { case (ran, done) =>
      ran.exit shouldBe Main.Exit.Permanent
      ran.errors shouldBe Seq(
        "error: the source sales.returns has no table of Silver (targets.silver): there is no " +
          "Silver of it to vacuum",
        s"Nothing was $done."
      )
      ran.out shouldBe empty
    }
    SparkSession.getDefaultSession shouldBe empty
  }

  test(
    "save-state: the sequences of a source or those that are due, or the command line is not one"
  ) {
    def save(more: String*): Ran =
      run(Seq("save-state", "--profile", "p.yaml", "--sources", "conf/sources") ++ more: _*)

    save().errors.head shouldBe "error: --source or --due must be given"
    save("--source", "sales.orders", "--due").errors.head shouldBe
      "error: --source and --due are two ways to say which sequences: give one"
    save("--source", "Sales Orders").errors.head should startWith("error: --source ")
    // It saves the state of every sequence of its source, in whichever layer; it says neither
    // who asked for it nor why; and what it would save is what the views show.
    save("--source", "sales.orders", "--layer", "silver").errors.head shouldBe
      "error: '--layer' is not an option of this command"
    save("--due", "--reason", "x").errors.head shouldBe
      "error: '--reason' is not an option of this command"
    save("--due", "--dry-run").errors.head shouldBe
      "error: '--dry-run' is not an option of this command"
    Seq(save(), save("--source", "sales.orders", "--due"), save("--due", "--dry-run")).foreach {
      ran =>
        ran.exit shouldBe Main.Exit.Usage
        ran.out shouldBe empty
    }
    // The command goes on to its profile, which is not there.
    save("--source", "sales.orders").exit should not be Main.Exit.Usage
    save("--due").exit should not be Main.Exit.Usage
    usage should include(
      "lakehouse-ingestion save-state --profile <file> --sources <directory> " +
        "(--source <id> | --due)"
    )
    usage should include("or none was due, or the commit of one is out of the log of its table")
    SparkSession.getDefaultSession shouldBe empty
  }

  test("save-state: the code of several sequences is that of the one that ended worst") {
    import Main.Exit._
    SaveStateCommand.worst(Nil) shouldBe Ok
    SaveStateCommand.worst(Seq(Ok, Ok)) shouldBe Ok
    // One that was skipped is said by the code, where no other failed.
    SaveStateCommand.worst(Seq(Ok, SkippedLocked, Ok)) shouldBe SkippedLocked
    SaveStateCommand.worst(Seq(SkippedLocked, Transient)) shouldBe Transient
    SaveStateCommand.worst(Seq(Transient, Permanent, SkippedLocked)) shouldBe Permanent
    SaveStateCommand.worst(Seq(Permanent, Internal, Transient)) shouldBe Internal
  }

  test("expire-quarantine: a source and its layer, or the command line is not one") {
    def expire(more: String*): Ran =
      run(Seq("expire-quarantine", "--profile", "p.yaml", "--sources", "conf/sources") ++ more: _*)

    expire().errors.head shouldBe "error: --source must be given"
    expire("--source", "sales.orders", "--layer", "gold").errors.head shouldBe
      "error: --layer 'gold' must be one of bronze, silver"
    // For how long a record is kept is the source's (quarantine.retention), and no command
    // line says another; and it deletes from the quarantine, which it need not be told.
    expire("--source", "sales.orders", "--retention", "0s").errors.head shouldBe
      "error: '--retention' is not an option of this command"
    expire("--source", "sales.orders", "--quarantine").errors.head shouldBe
      "error: '--quarantine' is not an option of this command"
    // What it would delete is what `quarantine` shows: it has no dry run.
    expire("--source", "sales.orders", "--dry-run").errors.head shouldBe
      "error: '--dry-run' is not an option of this command"
    expire("--source", "sales.orders", "--reason", "x").errors.head shouldBe
      "error: '--reason' is not an option of this command"
    Seq(
      expire(),
      expire("--source", "sales.orders", "--layer", "gold"),
      expire("--source", "sales.orders", "--dry-run")
    ).foreach { ran =>
      ran.exit shouldBe Main.Exit.Usage
      ran.out shouldBe empty
    }
    // The command goes on to its profile, which is not there.
    expire("--source", "sales.orders", "--layer", "silver").exit should not be Main.Exit.Usage
    usage should include(
      "lakehouse-ingestion expire-quarantine --profile <file> --sources <directory> " +
        "--source <id> [--layer <layer>]"
    )
    usage should include(
      "or the records that a quarantine had kept long enough were deleted, or it had none"
    )
    usage should include("or a vacuum of it does, or an expiry of its records: nothing was done")
  }

  test(
    "expire-quarantine: a source with no table of Silver has no quarantine of Silver: 4, " +
      "before any database"
  ) {
    // The databases of the profile are nowhere: a command that connected would end in 3.
    val profile = runProfile("expire")
    val sources = runSources("expire")
    val ran = run(
      "expire-quarantine",
      "--profile",
      profile.toString,
      "--sources",
      sources.toString,
      "--source",
      "sales.returns",
      "--layer",
      "silver"
    )

    ran.exit shouldBe Main.Exit.Permanent
    ran.errors.filterNot(_.startsWith("warning: ")) shouldBe Seq(
      "error: the source sales.returns has no table of Silver (targets.silver): there is no " +
        "quarantine of its Silver to expire",
      "Nothing was deleted."
    )
    ran.out shouldBe empty
    SparkSession.getDefaultSession shouldBe empty
  }

  test("erase: a source, the file of its keys and why, or the command line is not one") {
    def erase(more: String*): Ran =
      run(Seq("erase", "--profile", "p.yaml", "--sources", "conf/sources") ++ more: _*)
    val asked = Seq("--source", "sales.orders", "--keys-file", "keys.csv")

    erase().errors.head shouldBe "error: --keys-file and --source must be given"
    erase(asked: _*).errors.head shouldBe "error: one of --reason and --dry-run must be given"
    erase(asked ++ Seq("--reason", "the request 118", "--dry-run"): _*).errors.head shouldBe
      "error: --reason is given with --dry-run, which deletes nothing and is no run"
    erase(asked ++ Seq("--reason", " "): _*).exit shouldBe Main.Exit.Usage
    // A key is never an argument, which a list of processes shows; nor is it erased by
    // another column than the key, or from one layer alone.
    Seq("--key", "--keys", "--by", "--layer").foreach { option =>
      erase(asked ++ Seq(option, "x", "--dry-run"): _*).errors.head shouldBe
        s"error: '$option' is not an option of this command"
    }
    Seq(erase(), erase(asked: _*), erase(asked ++ Seq("--layer", "silver", "--dry-run"): _*))
      .foreach { ran =>
        ran.exit shouldBe Main.Exit.Usage
        ran.out shouldBe empty
      }
    // The command goes on to its profile, which is not there.
    erase(asked :+ "--dry-run": _*).exit should not be Main.Exit.Usage
    erase(asked ++ Seq("--reason", "the request 118"): _*).exit should not be Main.Exit.Usage
    usage should include(
      "lakehouse-ingestion erase --profile <file> --sources <directory> --source <id>"
    )
    usage should include("--keys-file <file> (--reason <text> | --dry-run)")
    usage should include("erase: the reference of the request, and never who")
    usage should include("or the rows of the keys of an")
    usage should include("Or erase was, before it")
  }

  test("erase: each way an erasure ends has its code, and what a dry run says has no key") {
    import lakehouse.ingestion.engine.control.LeasedRun
    import lakehouse.ingestion.engine.erasure.Erasures
    import lakehouse.ingestion.engine.erasure.Erasures.{Outcome => Erased}
    val run = RunId.generate()
    val orders = SourceId.parse("sales.orders").value
    val table = RelativePath.parse("silver/sales/orders").value

    EraseCommand.exitOf(Erased.Done(run, 2, Nil, None, 7.days, "said")) shouldBe Main.Exit.Ok
    EraseCommand.exitOf(
      Erased.Skipped(
        run,
        LeaseKey.compaction("file:/lake/silver/sales/orders").value,
        Some(table),
        RunId.generate(),
        Instant.EPOCH,
        Some(LeasedRun.TableHolder.Vacuum),
        awaited = false
      )
    ) shouldBe Main.Exit.SkippedLocked
    Seq(
      FailureClass.Transient -> Main.Exit.Transient,
      FailureClass.Conflict -> Main.Exit.Transient,
      FailureClass.Permanent -> Main.Exit.Permanent,
      FailureClass.Internal -> Main.Exit.Internal
    ).foreach { case (failure, code) =>
      EraseCommand.exitOf(Erased.Failed(run, failure, "said")) shouldBe code
    }
    // One that stopped for a signal while it waited ends as one that the signal came before.
    val stopped = Erased.Failed(run, FailureClass.Transient, "said", stopped = true)
    EraseCommand.exitOf(stopped, Some(15)) shouldBe 143
    EraseCommand.exitOf(stopped) shouldBe Main.Exit.Transient
    EraseCommand.exitOf(Erased.Failed(run, FailureClass.Transient, "said"), Some(15)) shouldBe
      Main.Exit.Transient

    EraseCommand.would(
      orders,
      Erasures.Would(
        2,
        Seq(
          (table, Erasures.What.Silver, 1L),
          (RelativePath.parse("bronze/sales/orders").value, Erasures.What.Bronze, 3L)
        ),
        notOfSilver = 1
      )
    ) shouldBe
      "An erasure of 2 keys of sales.orders would delete now: 1 row from silver/sales/orders, " +
      "3 rows from bronze/sales/orders. 1 of the keys is no value of the key as Silver types " +
      "it, and the key of no row of its table. It holds no lease, and is no run: an erasure " +
      "deletes what the tables have when it comes, and nothing while a batch of the source is " +
      "planned or its Silver is behind its Bronze. Nothing was deleted."
    EraseCommand.would(orders, Erasures.Would(1, Nil, 0)) should startWith(
      "An erasure of 1 key of sales.orders would delete now: sales.orders has no table yet, " +
        "and there is nothing to delete. It holds no lease"
    )
  }

  test("expire-quarantine: each way an expiry ends has its code") {
    import lakehouse.ingestion.engine.control.LeasedRun
    import lakehouse.ingestion.engine.expiry.Expirations.{Outcome => Expiry}
    val run = RunId.generate()
    val table = Quarantine.table(SourceId.parse("sales.orders").value, Layer.Bronze)

    ExpireQuarantineCommand.exitOf(Expiry.Done(run, None, "said")) shouldBe Main.Exit.Ok
    ExpireQuarantineCommand.exitOf(
      Expiry.Skipped(run, table, RunId.generate(), Instant.EPOCH, LeasedRun.TableHolder.Vacuum)
    ) shouldBe Main.Exit.SkippedLocked
    Seq(
      FailureClass.Transient -> Main.Exit.Transient,
      FailureClass.Conflict -> Main.Exit.Transient,
      FailureClass.Permanent -> Main.Exit.Permanent,
      FailureClass.Internal -> Main.Exit.Internal
    ).foreach { case (failure, code) =>
      ExpireQuarantineCommand.exitOf(Expiry.Failed(run, failure, "said")) shouldBe code
    }
  }

  test(
    "vacuum: each way a vacuum ends has its code, and one kept back that of a run to make again"
  ) {
    import lakehouse.ingestion.engine.control.VacuumGuard
    import lakehouse.ingestion.engine.vacuum.Vacuums.{Outcome => Vacuumed}
    val run = RunId.generate()
    val table = RelativePath.parse("silver/sales/orders").value
    val orders = SourceId.parse("sales.orders").value
    val writer = VacuumGuard.InFlight(
      RunId.generate(),
      orders,
      RunKind.Backfill,
      Instant.EPOCH,
      LeaseKey.of(orders, Layer.Bronze),
      leaseRanOut = false
    )

    VacuumCommand.exitOf(Vacuumed.Done(run, None, "nothing to vacuum")) shouldBe 0
    import lakehouse.ingestion.engine.control.LeasedRun.TableHolder
    Seq(TableHolder.Compaction, TableHolder.Vacuum, TableHolder.Expiry).foreach { holder =>
      VacuumCommand.exitOf(
        Vacuumed.Skipped(run, table, RunId.generate(), Instant.EPOCH, holder)
      ) shouldBe 2
    }
    // Nothing deleted for a run in flight: the vacuum is asked for again once it has ended.
    VacuumCommand.exitOf(Vacuumed.KeptBack(run, writer, "a run writes the table")) shouldBe 3
    Seq(
      FailureClass.Transient -> 3,
      FailureClass.Conflict -> 3,
      FailureClass.Permanent -> 4,
      FailureClass.Internal -> 70
    ).foreach { case (failure, code) =>
      VacuumCommand.exitOf(Vacuumed.Failed(run, failure, "it failed")) shouldBe code
    }
    usage should include(
      "Or vacuum or expire-quarantine was, before it started: nothing was deleted"
    )
  }

  test("vacuum --dry-run: what it says of what it found, and of what would keep a vacuum back") {
    import lakehouse.ingestion.core.config.TableLocation
    import lakehouse.ingestion.engine.control.VacuumGuard
    import lakehouse.ingestion.engine.vacuum.Vacuums.DryRun
    val orders = SourceId.parse("sales.orders").value
    val table = RelativePath.parse("bronze/sales/orders").value
    val at = TableLocation.stored("file:/srv/lake/bronze/sales/orders").value
    val horizon = Instant.parse("2026-12-11T10:00:00Z")
    def found(
        paths: Long,
        retention: FiniteDuration = 7.days,
        keptFor: Option[VacuumGuard.InFlight] = None,
        below: Option[FiniteDuration] = None
    ): DryRun = DryRun(table, at, Some(DryRun.Found(paths, retention, horizon, keptFor, below)))
    val nothing = "Nothing was deleted, and nothing was recorded."

    VacuumCommand.would(orders, DryRun(table, at, None)) shouldBe Seq(
      "The table bronze/sales/orders of sales.orders, at file:/srv/lake/bronze/sales/orders, " +
        "is not there yet: no batch was written to it, and there is nothing to vacuum."
    )
    val some = VacuumCommand.would(orders, found(3))
    some should have size 1
    some.head should (startWith(
      "A vacuum of bronze/sales/orders, at file:/srv/lake/bronze/sales/orders, would delete " +
        "3 paths now: the files that the table has not had for 7d"
    ) and endWith(nothing))
    VacuumCommand.would(orders, found(1)).head should include("would delete 1 path now")
    VacuumCommand.would(orders, found(0)).head should include("would delete 0 paths now")

    // What would keep a vacuum from deleting them is said after, as a warning each.
    val writer = VacuumGuard.InFlight(
      RunId.generate(),
      orders,
      RunKind.Backfill,
      Instant.parse("2026-12-01T08:00:00Z"),
      LeaseKey.of(orders, Layer.Bronze),
      leaseRanOut = false
    )
    val kept = VacuumCommand.would(orders, found(3, keptFor = Some(writer)))
    kept should have size 2
    kept(1) shouldBe
      s"warning: a vacuum would delete nothing now: the run ${writer.run} of sales.orders " +
      "(backfill) writes the table, and has been in flight since 2026-12-01T08:00:00Z, which " +
      "is not after the moment from which the table keeps its files, 2026-12-11T10:00:00Z, by " +
      "more than vacuum.guard_margin. It holds the lease of sales.orders/bronze. If it has " +
      "died, its lease runs out, and it is ended then by a run of its sequence (run --source " +
      "sales.orders), which takes the lease over and ends it. Where sales.orders is disabled " +
      "(enabled: false), it is enabled first: a run of it does nothing while it is."
    // One that may have died, with how it is ended: by a run of its sequence, or by giving
    // its batch up; and one of a source that the configuration gives the table to no longer.
    val dead = writer.copy(leaseRanOut = true, planned = Some(BatchSeq.of(7).value))
    VacuumCommand.would(orders, found(3, keptFor = Some(dead)))(1) should endWith(
      "Its lease, of sales.orders/bronze, ran out, and no run has taken it over: it may have " +
        "died. It is ended by a run of its sequence (run --source sales.orders), which takes " +
        "the lease over, ends it and finishes its batch 7, or by giving that batch up " +
        "(abandon-batch --source sales.orders --batch 7 --reason <text>). Where sales.orders " +
        "is disabled (enabled: false), it is enabled first: a run of it does nothing while it is."
    )
    VacuumCommand
      .would(orders, found(3, keptFor = Some(dead.copy(byItsBatchAlone = true))))(1) should
      include(
        "(backfill) writes the table, which its batch 7 was planned for, though the " +
          "configuration does not give the table to sales.orders now, and has been in flight"
      )
    // One that another run ended, and is in turn still, is not said to be in flight: it
    // started then, and is put out of turn by the run that announces a later epoch.
    val inTurn = writer.copy(abandonedInTurn = Some(4L))
    VacuumCommand.would(orders, found(3, keptFor = Some(inTurn)))(1) shouldBe
      s"warning: a vacuum would delete nothing now: the run ${writer.run} of sales.orders " +
      "(backfill) writes the table, and started at 2026-12-01T08:00:00Z, which is not after " +
      "the moment from which the table keeps its files, 2026-12-11T10:00:00Z, by more than " +
      "vacuum.guard_margin. Another run took its lease, of sales.orders/bronze, and ended " +
      "it, and announced no epoch of its own: the epoch that it announced, 4, is in force " +
      "still, and a process of it that goes on commits what it wrote. It is put out of turn " +
      "by a run of its sequence (run --source sales.orders), which announces a later epoch. " +
      "Where sales.orders is disabled (enabled: false), it is enabled first: a run of it " +
      "does nothing while it is."
    VacuumCommand.would(orders, found(3, 1.minute, below = Some(5.minutes)))(1) shouldBe
      "warning: no vacuum deletes anything in this table as it is: it keeps a file for 1m " +
      "(delta.deletedFileRetentionDuration), which is less than vacuum.guard_margin, 5m."
  }

  test("compact: --lease-hold is of a compaction of Silver, and a time that a profile may say") {
    def compact(more: String*): Ran =
      run(
        Seq("compact", "--profile", "p.yaml", "--sources", "conf/sources", "--source", "s.o") ++
          more: _*
      )
    val noBound = "error: --lease-hold is of a compaction of a table of Silver (--layer silver), " +
      "which may take the leases of the sources that write it: one of Bronze and one of a " +
      "quarantine (--quarantine) take none, and have no such bound"

    // A compaction that takes the lease of no writer has no bound to raise (ADR-0033 §2):
    // Bronze, which is the layer unless another is said, and a quarantine of either.
    compact("--lease-hold", "30m").errors.head shouldBe noBound
    compact("--layer", "bronze", "--lease-hold", "30m").errors.head shouldBe noBound
    compact("--layer", "silver", "--quarantine", "--lease-hold", "30m").errors.head shouldBe noBound
    compact("--layer", "silver", "--lease-hold", "soon").errors.head should startWith(
      "error: --lease-hold 'soon' "
    )
    compact("--layer", "silver", "--lease-hold", "500ms").errors.head shouldBe
      "error: --lease-hold '500ms' is not from 1s to 1d, as compaction.lease_hold is"
    compact("--layer", "silver", "--lease-hold", "2d").errors.head shouldBe
      "error: --lease-hold '2d' is not from 1s to 1d, as compaction.lease_hold is"
    compact("--layer", "silver", "--lease-hold").errors.head shouldBe
      "error: --lease-hold has no value after it"
    Seq(
      compact("--lease-hold", "30m"),
      compact("--layer", "silver", "--quarantine", "--lease-hold", "30m"),
      compact("--layer", "silver", "--lease-hold", "2d")
    ).foreach { ran =>
      ran.exit shouldBe Main.Exit.Usage
      ran.out shouldBe empty
    }
    // One that is a time that it may have is taken: the command goes on to its profile, which
    // is not there.
    val taken = compact("--layer", "silver", "--lease-hold", "45m")
    taken.exit should not be Main.Exit.Usage
    usage should include(
      "--lease-hold compact --layer silver: for how long this compaction may hold the leases"
    )
    usage should include("or did not fit in the time that it has under them")
  }

  test(
    "compact: each way a compaction ends has its code, and one that a signal stopped the signal's"
  ) {
    import lakehouse.ingestion.engine.compaction.Compactions.{Outcome => Compacted}
    val run = RunId.generate()
    val table = RelativePath.parse("silver/sales/orders").value

    CompactCommand.exitOf(Compacted.Done(run, None, "nothing to compact")) shouldBe 0
    CompactCommand.exitOf(Compacted.Skipped(run, table, RunId.generate(), Instant.EPOCH)) shouldBe 2
    Seq(
      FailureClass.Transient -> 3,
      FailureClass.Conflict -> 3,
      FailureClass.Permanent -> 4,
      FailureClass.Internal -> 70
    ).foreach { case (failure, code) =>
      CompactCommand.exitOf(Compacted.Failed(run, failure, "it failed")) shouldBe code
    }
    // Asked to stop while it waited for the leases of its writers (ADR-0033 §2): the code of
    // the signal, as for one that came before it started.
    val stopped = Compacted.Stopped(run, "it was asked to stop")
    CompactCommand.exitOf(stopped, Some(15)) shouldBe 143
    CompactCommand.exitOf(stopped, Some(2)) shouldBe 130
    // A signal changes the code of no other end.
    CompactCommand.exitOf(Compacted.Done(run, None, "nothing to compact"), Some(15)) shouldBe 0
    CompactCommand.exitOf(Compacted.Failed(run, FailureClass.Conflict, "x"), Some(15)) shouldBe 3
    // And with no signal to say, which no command gives, it is a run to make again.
    CompactCommand.exitOf(stopped) shouldBe 3
    usage should include(
      "Or compact was, before it started or while it waited for the leases of the sources that " +
        "write what it compacts: nothing was compacted, and it holds none of them"
    )
  }

  test(
    "compact: a source with no table of Silver has no Silver to compact: 4, before any database"
  ) {
    // The databases of the profile are nowhere: a command that connected would end in 3.
    val profile = runProfile("compact")
    val sources = runSources("compact")
    def compact(more: String*): Ran = {
      val ran = run(
        Seq("compact", "--profile", profile.toString, "--sources", sources.toString) ++
          Seq("--source", "sales.returns") ++ more: _*
      )
      ran.copy(err = ran.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
    }
    // Its table of Silver, and the quarantine of its Silver: it has neither.
    Seq(compact("--layer", "silver"), compact("--layer", "silver", "--quarantine")).foreach { ran =>
      ran.exit shouldBe Main.Exit.Permanent
      ran.errors shouldBe Seq(
        "error: the source sales.returns has no table of Silver (targets.silver): there is no " +
          "Silver of it to compact",
        "Nothing was compacted."
      )
      ran.out shouldBe empty
    }
    SparkSession.getDefaultSession shouldBe empty
  }

  test("reconcile-deletes: what run --layer silver is refused for ends in 4, before any database") {
    // The databases of the profile are nowhere: a command that connected would end in 3.
    val profile = runProfile("reconcile")
    val sources = runSources("reconcile")

    val noSilver = reconcileOf(profile, sources, "sales.returns")
    noSilver.exit shouldBe Main.Exit.Permanent
    noSilver.errors shouldBe Seq(
      "error: the source sales.returns has no table of Silver (targets.silver): there is no " +
        "Silver of it to run",
      "Nothing was reconciled."
    )

    // The key of the masks of the example is in a variable that this environment does not have.
    val noKey = reconcileOf(profile, sources, "sales.orders")
    noKey.exit shouldBe Main.Exit.Permanent
    noKey.errors.head should include("masks.hmac_key")
    noKey.errors.last shouldBe "Nothing was reconciled."
    noKey.out shouldBe empty
    SparkSession.getDefaultSession shouldBe empty
  }

  test("reconcile-deletes: a source that is disabled is not reconciled, and nothing is opened") {
    val sources = runSources(
      "reconcile-disabled",
      "sales.orders" -> (_.replace("id: sales.orders\n", "id: sales.orders\nenabled: false\n"))
    )
    val ran =
      reconcileOf(runProfile("reconcile-disabled", makeRoots = false), sources, "sales.orders")

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.err shouldBe empty
    ran.out.trim should startWith("The source sales.orders is disabled (enabled: false)")
  }

  test("reconcile-deletes: a reconciliation is said by its keys and its marks, and nothing to do") {
    val orders = SourceId.parse("sales.orders").value
    val run = RunId.generate()
    val batch = BatchId(TxnAppId.of(orders, Layer.Silver), BatchSeq.First.next)
    val counts = RunCounts(Some(3L), Some(1L), Some(0L), None)
    val output = BatchOutput(RelativePath.parse("silver/sales/orders").value, Some(4L))

    ReconcileDeletesCommand.report(orders, Outcome.NothingNew(run)) shouldBe (
      (
        RunCommand.Stream.Out,
        s"The run $run of sales.orders found nothing to reconcile: Silver has no cursor of the " +
          "source, since no batch of it was committed there or its state was reset, and a run " +
          "of the source into Silver comes first. It ended well with no batch."
      )
    )
    ReconcileDeletesCommand.report(
      orders,
      Outcome.Ingested(run, batch, Seq(output), counts, Outcome.Next.Ends)
    ) shouldBe (
      (
        RunCommand.Stream.Out,
        s"The run $run of sales.orders reconciled the deletes of the source by the batch " +
          s"$batch: 3 keys of the source read, 1 row of Silver marked deleted or brought back, " +
          "into silver/sales/orders at version 4."
      )
    )
    // A count that the run did not make is not zero.
    ReconcileDeletesCommand
      .report(orders, Outcome.Ingested(run, batch, Nil, RunCounts.Nothing, Outcome.Next.Ends))
      ._2 should endWith(
      "an unknown number of keys of the source read, an unknown number of rows of Silver " +
        "marked deleted or brought back, into no table."
    )
    // A batch of the source that a run before left, finished first: said as run says it.
    val finished = Outcome.Ingested(run, batch, Seq(output), counts, Outcome.Next.Afresh)
    ReconcileDeletesCommand.report(orders, finished) shouldBe RunCommand.report(orders, finished)
    val rolled = Outcome.RolledForward(run, batch, Seq(output), counts)
    ReconcileDeletesCommand.report(orders, rolled) shouldBe RunCommand.report(orders, rolled)
    val skipped = Outcome.Skipped(run, RunId.generate(), Instant.EPOCH)
    ReconcileDeletesCommand.report(orders, skipped) shouldBe RunCommand.report(orders, skipped)
  }

  test("abandon-batch: each way an operator's action ends has its code, and the usage says it") {
    import lakehouse.ingestion.engine.operator.OperatorActions.{Outcome => Action}
    val run = RunId.generate()
    OperatorCommand.exitOf(Action.Done(run, "given up")) shouldBe 0
    OperatorCommand.exitOf(Action.Done(run, "reset", Seq("a risk"))) shouldBe 0
    OperatorCommand.exitOf(Action.Skipped(run, RunId.generate(), Instant.EPOCH)) shouldBe 2
    OperatorCommand.exitOf(Action.Failed(run, FailureClass.Transient, "why")) shouldBe 3
    OperatorCommand.exitOf(Action.Failed(run, FailureClass.Permanent, "why")) shouldBe 4
    OperatorCommand.exitOf(Action.Failed(run, FailureClass.Internal, "why")) shouldBe 70

    usage should include("lakehouse-ingestion abandon-batch --profile <file>")
    usage should include("--batch <n> --reason <text>")
    usage should include("the batch was given up or reprocessed, the state was reset,")
    usage should include("a table could not be read")
    usage should include("none is planned, another is, or its table has it")

    // The chunk of a backfill, by the id of the backfill: one out of its grammar is no id.
    val misnamed = this.run(
      "abandon-batch",
      "--profile",
      "p.yaml",
      "--sources",
      "conf/sources",
      "--source",
      "s.a",
      "--batch",
      "1",
      "--reason",
      "its plan cannot be run",
      "--backfill",
      "History"
    )
    misnamed.exit shouldBe Main.Exit.Usage
    misnamed.errors.head should startWith("error: --backfill 'History' must be lower-case")
    usage should include("--batch <n> --reason <text> [--backfill <id> | --layer <layer>]")
    usage should include("With --backfill, the chunk of that backfill that is planned, under")
    usage should include("or the backfill named is not there")
  }

  test(
    "quarantine: what is asked of it is read before anything is opened, or it is no command line"
  ) {
    def quarantine(more: String*): Ran =
      run(
        Seq("quarantine", "--profile", "p.yaml", "--sources", "conf/sources", "--source", "s.a") ++
          more: _*
      )
    def refused(more: String*): String = {
      val ran = quarantine(more: _*)
      ran.exit shouldBe Main.Exit.Usage
      ran.out shouldBe empty
      ran.errors.head
    }
    run("quarantine", "--profile", "p.yaml", "--sources", "conf/sources").errors.head shouldBe
      "error: --source must be given"
    // How many records, written as a number is: from 1 to those that are shown at most.
    Seq("0", "-1", "1001", "01", "ten", "1.5", "").foreach { records =>
      withClue(records) {
        refused("--records", records) should include("is not a number of records, from 1 to 1000")
      }
    }
    refused("--records") shouldBe "error: --records has no value after it"
    refused("--type", "broken") shouldBe
      "error: --type 'broken' is not why a record is set apart: one of unparsed, " +
      "trailing_text, duplicate_field"
    // Why a record is set apart is of its layer: a quarantine of one has none of another.
    refused("--layer", "silver", "--type", "unparsed") shouldBe
      "error: --type 'unparsed' is not why a record is set apart in silver: one of " +
      "failed_cast, missing_key"
    refused("--type", "failed_cast") should startWith(
      "error: --type 'failed_cast' is not why a record is set apart: one of unparsed"
    )
    refused("--layer", "gold") shouldBe "error: --layer 'gold' must be one of bronze, silver"
    quarantine("--layer", "silver", "--type", "missing_key").exit shouldBe Main.Exit.Permanent
    refused("--run", "the-first") should startWith("error: --run 'the-first' is not a run id")
    refused("--batch", "0") shouldBe "error: --batch '0' is not the number of a batch, from 1"
    refused("--backfill", "history") shouldBe
      "error: --backfill says the sequence of a batch: --batch must be given with it"
    refused("--batch", "1", "--backfill", "History") should
      startWith("error: --backfill 'History' must be lower-case")
    refused("--reason", "to look") shouldBe "error: '--reason' is not an option of this command"
    // What is asked rightly gets as far as the configuration, which is not there (4).
    quarantine(
      "--run",
      RunId.generate().toString,
      "--batch",
      "2",
      "--backfill",
      "history",
      "--file",
      "s_a/a.csv",
      "--type",
      "unparsed",
      "--records",
      "1000"
    ).exit shouldBe Main.Exit.Permanent

    usage should include("lakehouse-ingestion quarantine --profile <file> --sources <directory>")
    usage should include("[--records <n>]")
    usage should include("It reads, and writes nothing: it is no run")
    usage should include("to the standard output and nowhere else")
    usage should include("they may hold personal data")
    Quarantine.ErrorType.All.foreach(why => usage should include(why))
    usage should include("from 1 to 1000; each has its first")
    usage should include("or what was asked of a quarantine was shown")
    usage should include("or the quarantine was not read: the source has no such")
  }

  test("reprocess: a batch by its number and a reason, or the command line is not one: 64") {
    def reprocess(more: String*): Ran =
      run(
        Seq("reprocess", "--profile", "p.yaml", "--sources", "conf/sources", "--source", "s.a") ++
          more: _*
      )
    reprocess("--reason", "fixed").errors.head shouldBe "error: --batch must be given"
    reprocess("--batch", "1").errors.head shouldBe "error: --reason must be given"
    reprocess("--batch", "01", "--reason", "fixed").errors.head shouldBe
      "error: --batch '01' is not the number of a batch, from 1"
    reprocess("--batch", "1", "--reason", "fixed", "--keep-watermark").exit shouldBe Main.Exit.Usage

    usage should include("lakehouse-ingestion reprocess --profile <file>")
    usage should include("the batch was given up or reprocessed")
    usage should include("or the batch was not reprocessed: it was not committed")
  }

  test("reset-state: one way of the watermark, a moment as start is written, and a reason: 64") {
    def reset(more: String*): Ran =
      run(
        Seq(
          "reset-state",
          "--profile",
          "p.yaml",
          "--sources",
          "conf/sources",
          "--source",
          "sales.orders"
        ) ++ more: _*
      )
    def refused(ran: Ran, problem: String): Unit = {
      ran.exit shouldBe Main.Exit.Usage
      ran.errors.head shouldBe s"error: $problem"
      ran.out shouldBe empty: Unit
    }

    refused(
      reset("--reason", "moved"),
      "one of --forget-watermark, --keep-watermark, --watermark must be given"
    )
    refused(
      reset("--reason", "moved", "--keep-watermark", "--forget-watermark"),
      "--forget-watermark and --keep-watermark are given: one of them is"
    )
    refused(
      reset("--reason", "moved", "--keep-watermark", "--watermark", "2026-03-01T00:00:00Z"),
      "--keep-watermark and --watermark are given: one of them is"
    )
    refused(
      reset("--keep-watermark", "--keep-watermark", "--reason", "x"),
      "--keep-watermark is given twice"
    )
    refused(reset("--keep-watermark"), "--reason must be given")
    reset("--keep-watermark", "--reason", " ").errors.head should startWith(
      "error: --reason says nothing"
    )
    reset("--reason", "moved", "--watermark", "2026-03-01").exit shouldBe Main.Exit.Usage
    reset("--reason", "moved", "--watermark", "2026-03-01T00:00:00.0000001Z").errors.head should
      include("more than six digits after the second")
    refused(reset("--reason", "moved", "--watermark"), "--watermark has no value after it")

    usage should include("lakehouse-ingestion reset-state --profile <file>")
    usage should include("(--watermark <moment> | --forget-watermark")
    usage should include("the state was reset, the table was maintained, or what was asked")
    usage should include("reset: a batch is planned, the source has no state, or no such")
  }

  test("reset-state --layer silver forgets a cursor, and takes no way of a watermark: 64") {
    def reset(more: String*): Ran =
      run(
        Seq(
          "reset-state",
          "--profile",
          "p.yaml",
          "--sources",
          "conf/sources",
          "--source",
          "sales.orders",
          "--reason",
          "rekeyed"
        ) ++ more: _*
      )
    Seq(
      Seq("--keep-watermark") -> "--keep-watermark is given",
      Seq(
        "--forget-watermark",
        "--keep-watermark"
      ) -> "--forget-watermark and --keep-watermark are given",
      Seq("--watermark", "2026-03-01T00:00:00Z") -> "--watermark is given"
    ).foreach { case (ways, said) =>
      withClue(ways.mkString(" ")) {
        val ran = reset(Seq("--layer", "silver") ++ ways: _*)
        ran.exit shouldBe Main.Exit.Usage
        ran.errors.head shouldBe s"error: $said with --layer silver: the state of Silver is a " +
          "cursor, which a reset forgets, and it has no watermark"
        ran.out shouldBe empty
      }
    }
    reset(
      "--layer",
      "gold"
    ).errors.head shouldBe "error: --layer 'gold' must be one of bronze, silver"
    // Of Bronze, as it was: one way of the watermark.
    reset("--layer", "bronze").errors.head shouldBe
      "error: one of --forget-watermark, --keep-watermark, --watermark must be given"
    // A command line that is one: what it is refused for is its files.
    reset("--layer", "silver").exit shouldBe Main.Exit.Permanent
    usage should include("| --keep-watermark | --layer silver)")
    usage should include("With --layer silver, the state of the source in Silver: its cursor")
  }

  test("abandon-batch --layer silver gives up a batch of Silver, which has no backfill: 64") {
    def abandon(more: String*): Ran =
      run(
        Seq(
          "abandon-batch",
          "--profile",
          "p.yaml",
          "--sources",
          "conf/sources",
          "--source",
          "sales.orders",
          "--batch",
          "2",
          "--reason",
          "the key is lost"
        ) ++ more: _*
      )
    val both = abandon("--layer", "silver", "--backfill", "history-2024")
    both.exit shouldBe Main.Exit.Usage
    both.errors.head shouldBe "error: --backfill and --layer silver are given: a backfill is a " +
      "sequence of Bronze, and Silver has none"
    abandon("--layer", "silver", "--layer", "silver").errors.head shouldBe
      "error: --layer is given twice"
    abandon("--layer", "silver").exit shouldBe Main.Exit.Permanent
    abandon("--layer", "bronze", "--backfill", "history-2024").exit shouldBe Main.Exit.Permanent
    usage should include("[--backfill <id> | --layer <layer>]")
    usage should include("With --layer silver, the batch of the source in Silver that is planned")
  }

  test("an action on Silver of a source with no table of Silver ends in 4, before any database") {
    // The databases of the profile are nowhere: a command that connected would end in 3.
    val profile = runProfile("silver-actions")
    val sources = runSources("silver-actions")
    def acted(command: String, source: String, more: String*): Ran = {
      val ran = run(
        Seq(command, "--profile", profile.toString, "--sources", sources.toString) ++
          Seq("--source", source) ++ more: _*
      )
      ran.copy(err = ran.errors.filterNot(_.startsWith("warning: ")).map(_ + "\n").mkString)
    }
    val commands = Seq(
      acted("reset-state", "sales.returns", "--layer", "silver", "--reason", "x"),
      acted("abandon-batch", "sales.returns", "--layer", "silver", "--batch", "1", "--reason", "x")
    )
    commands.foreach { ran =>
      ran.exit shouldBe Main.Exit.Permanent
      ran.errors shouldBe Seq(
        "error: the source sales.returns has no table of Silver (targets.silver): there is no " +
          "Silver of it to act on",
        "Nothing was changed."
      )
      ran.out shouldBe empty
    }
    SparkSession.getDefaultSession shouldBe empty
  }

  test(
    "backfill: an id, a range (from, to], a chunk and a reason, or the command line is not one"
  ) {
    val whole = Seq(
      "--backfill",
      "history",
      "--from",
      "2025-01-01T00:00:00Z",
      "--to",
      "2025-02-01T00:00:00Z",
      "--reason",
      "the history before go-live"
    )
    def backfill(options: Seq[String]): Ran =
      run(
        Seq("backfill", "--profile", "p.yaml", "--sources", "conf/sources", "--source", "s.a") ++
          options: _*
      )
    def without(option: String): Seq[String] = whole.patch(whole.indexOf(option), Nil, 2)
    def replaced(option: String, value: String): Seq[String] =
      whole.updated(whole.indexOf(option) + 1, value)
    def refused(ran: Ran, problem: String): Unit = {
      ran.exit shouldBe Main.Exit.Usage
      ran.errors.head shouldBe s"error: $problem"
      ran.out shouldBe empty: Unit
    }

    Seq("--backfill", "--from", "--to", "--reason").foreach { option =>
      refused(backfill(without(option)), s"$option must be given")
    }
    refused(
      backfill(replaced("--backfill", "History")),
      "--backfill 'History' must be lower-case letters, digits, '.', '_' and '-', starting with " +
        "a letter or a digit, as history-2024"
    )
    backfill(replaced("--from", "2025-01-01")).errors.head should startWith(
      "error: --from '2025-01-01' "
    )
    backfill(replaced("--to", "yesterday")).errors.head should startWith("error: --to 'yesterday' ")
    // A range with no moment in it is no range: from must be before to.
    refused(
      backfill(replaced("--to", "2024-12-01T00:00:00Z")),
      "--from and --to: from, 2025-01-01T00:00:00Z, is not before to, 2024-12-01T00:00:00Z: " +
        "the range (from, to] holds no moment"
    )
    backfill(replaced("--to", "2025-01-01T00:00:00Z")).exit shouldBe Main.Exit.Usage
    refused(
      backfill(whole ++ Seq("--chunk", "0s")),
      "--chunk '0s' is no stretch of time: a chunk is 1ms at least"
    )
    refused(
      backfill(whole ++ Seq("--chunk", "7")),
      "--chunk '7' has no unit: write it as 500ms, 30s, 10m, 2h or 7d"
    )
    refused(
      backfill(whole ++ Seq("--max-batches", "0")),
      "--max-batches '0' is not a number of batches, from 1"
    )
    val unreasoned = backfill(replaced("--reason", " "))
    unreasoned.exit shouldBe Main.Exit.Usage
    unreasoned.errors.head should startWith("error: --reason says nothing")

    usage should include("lakehouse-ingestion backfill --profile <file>")
    usage should include("--to <moment> [--chunk <duration>] --reason <text>")
    usage should include("backfill Reads the range (from, to] of the watermark column")
    usage should include("whose watermark is from exactly are not read, and those at to are")
    usage should include("and a row whose watermark is from exactly is not read")
    usage should include("the backfill ended well (chunks committed, or it is complete)")
    usage should include("2 another run holds the lease of the source, or of the backfill")
    usage should include("or the backfill was refused: its source")
  }

  test("run: a count that a run did not make is said as not known, and not as zero") {
    val run = RunId.generate()
    val source = SourceId.parse("sales.orders").value
    val batch = BatchId(TxnAppId.of(source, Layer.Bronze), BatchSeq.First)
    val table = RelativePath.parse("bronze/sales/orders").value
    def said(counts: RunCounts): String =
      RunCommand
        .report(source, Outcome.Ingested(run, batch, Seq(BatchOutput(table, Some(7L))), counts))
        ._2

    said(RunCounts(rowsRead = Some(3), rowsWritten = Some(3), rowsRejected = Some(0))) shouldBe
      s"The run $run of sales.orders committed the batch $batch: 3 rows read, 3 written, " +
      "0 rejected, into bronze/sales/orders at version 7."
    // A batch that another writer of its sequence wrote: it has rows, which this run did not
    // count, and the control plane has no count of them either.
    said(RunCounts(rowsRejected = Some(0))) shouldBe
      s"The run $run of sales.orders committed the batch $batch: an unknown number of rows " +
      "read, an unknown number written, 0 rejected, into bronze/sales/orders at version 7."
  }

  test("run: what a batch changed of its table is said on its line, type widening too") {
    val run = RunId.generate()
    val source = SourceId.parse("sales.orders").value
    val batch = BatchId(TxnAppId.of(source, Layer.Bronze), BatchSeq.First)
    val table = RelativePath.parse("bronze/sales/orders").value
    val counts = RunCounts(rowsRead = Some(3), rowsWritten = Some(3), rowsRejected = Some(0))
    val line = s"The run $run of sales.orders committed the batch $batch: 3 rows read, 3 " +
      "written, 0 rejected, into bronze/sales/orders at version 7."
    def said(changed: Outcome.TableChanged): String =
      RunCommand
        .report(
          source,
          Outcome.Ingested(
            run,
            batch,
            Seq(BatchOutput(table, Some(7L))),
            counts,
            changed = changed
          )
        )
        ._2

    said(Outcome.TableChanged.Nothing) shouldBe line
    // Added and widened, a column and a field within one, by the write that turned type
    // widening on for the table: names and types, nothing that ends the line in them.
    val change = SchemaChange.Unchanged.copy(
      added = Vector(StructField("note\nx", StringType)),
      widened = Vector(SchemaChange.Widening("qty", IntegerType, LongType)),
      within = SchemaChange.Within.Empty.copy(widened =
        Vector(
          SchemaChange.Within.Widened(
            SchemaChange.Inside("s", Vector(SchemaChange.Step.Field("a"))),
            IntegerType,
            LongType
          )
        )
      )
    )
    said(Outcome.TableChanged(change, typeWideningTurnedOn = true)) shouldBe line +
      " What its source changed of the table: added note\\nx (STRING); widened qty (INT to " +
      "BIGINT), s.a (INT to BIGINT); type widening turned on for the table."
    // What goes elsewhere, which leaves the schema as it is, is said as well.
    said(
      Outcome.TableChanged(
        SchemaChange.Unchanged.copy(rescued = Vector("extra"), missing = Vector("amount")),
        typeWideningTurnedOn = false
      )
    ) shouldBe line + " What its source changed of the table: rescued extra; missing amount."
    // A change whose names its commit does not say, for their length (`CommitMetadata.said`):
    // how many, and that the names are not there. Never the line of a batch that changed nothing.
    said(
      Outcome.TableChanged(
        SchemaChange.Unchanged
          .copy(
            added = Vector(StructField("note", StringType), StructField("more", StringType)),
            missing = Vector("amount")
          )
          .byItsCounts,
        typeWideningTurnedOn = false
      )
    ) shouldBe line + " What its source changed of the table: added 2; missing 1 (how many " +
      "columns and fields within columns, and not which: the list of them is longer than a " +
      "commit says whole, and its commit says the same)."
    // Change data, which a batch of a source with a table of Silver turns on for a table that
    // is there, is no change of its source's: it is said apart, after what is.
    said(
      Outcome.TableChanged(
        SchemaChange.Unchanged,
        typeWideningTurnedOn = false,
        changeDataTurnedOn = true
      )
    ) shouldBe line +
      " Change data was turned on for the table, which the Silver of its source reads it by."
    said(
      Outcome.TableChanged(
        SchemaChange.Unchanged.copy(missing = Vector("amount")),
        typeWideningTurnedOn = true,
        changeDataTurnedOn = true
      )
    ) shouldBe line + " What its source changed of the table: missing amount; type widening " +
      "turned on for the table. Change data was turned on for the table, which the Silver of " +
      "its source reads it by."
    // The partitioning that the rebuild of a table of one source gave it, writing every row of it
    // again, is no change of its source's either: said apart, with what it was before, and after
    // a column given another type by the rows.
    said(
      Outcome.TableChanged(
        SchemaChange.Unchanged
          .copy(retyped = Vector(SchemaChange.Widening("amount", IntegerType, StringType))),
        typeWideningTurnedOn = false,
        repartitioned = Some(BatchWrite.Repartitioned(Seq("_source_id"), Seq("order_id", "day")))
      )
    ) shouldBe line + " What its source changed of the table: retyped amount (INT to STRING). " +
      "The table was partitioned by (order_id, day) in place of (_source_id), in a commit of its " +
      "own that wrote every row of it again."
    said(
      Outcome.TableChanged(
        SchemaChange.Unchanged,
        typeWideningTurnedOn = false,
        repartitioned = Some(BatchWrite.Repartitioned(Nil, Seq("id")))
      )
    ) shouldBe line + " The table was partitioned by (id) in place of nothing, in a commit of " +
      "its own that wrote every row of it again."
  }

  test(
    "run: a refusal of the startup guard is transient only for a database that was not reached"
  ) {
    def down(state: String): IOException =
      new IOException("coordination store: cannot read", new SQLException("no", state))
    val notReached = "the coordination database cannot be used: no"

    RunCommand.exitOfRefusal(
      new StartupRefusedException(Seq(notReached), Some(down("08001")))
    ) shouldBe Main.Exit.Transient
    RunCommand.exitOfRefusal(
      new StartupRefusedException(Seq(notReached), Some(down("28P01")))
    ) shouldBe Main.Exit.Permanent
    // Running again does not mend the other problem, whatever the database does.
    RunCommand.exitOfRefusal(
      new StartupRefusedException(
        Seq("spark.delta.logStore.file.impl is not set", notReached),
        Some(down("08001"))
      )
    ) shouldBe Main.Exit.Permanent
    RunCommand.exitOfRefusal(
      new StartupRefusedException(Seq("spark.delta.logStore.file.impl is not set"))
    ) shouldBe Main.Exit.Permanent
  }

  test("run: the session has the settings of the engine, and the profile could set none of them") {
    val profile = ConfigLoader.loadProfile(runProfile("session")).value.value
    val id = SourceId.parse("sales.returns").value
    val engine = RunSession.engine(profile, id)

    engine("spark.master") shouldBe "local[2]"
    engine("spark.app.name") shouldBe "lakehouse-ingestion sales.returns"
    engine("spark.sql.extensions") shouldBe "io.delta.sql.DeltaSparkSessionExtension"
    engine("spark.sql.catalog.spark_catalog") shouldBe
      "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    engine("spark.databricks.delta.history.metricsEnabled") shouldBe "true"
    engine("spark.sql.session.timeZone") shouldBe "UTC"
    engine("spark.sql.legacy.javaCharsets") shouldBe "true"
    engine("spark.databricks.delta.allFilesInCrc.enabled") shouldBe "false"
    engine("spark.rdd.compress") shouldBe "true"
    engine("spark.databricks.delta.vacuum.logging.enabled") shouldBe "true"
    // A VACUUM is whole: it deletes the files that no commit names too (ADR-0034).
    engine("spark.databricks.delta.vacuum.lite.enabled") shouldBe "false"
    engine("spark.databricks.delta.vacuum.relativize.ignoreError") shouldBe "false"
    engine("spark.sql.caseSensitive") shouldBe "false"
    engine("spark.databricks.delta.postCommitHook.throwOnError") shouldBe "false"
    // No compaction by Delta after a write, whatever a table says, and no VACUUM that keeps the
    // files of a table for less than the table says (ADR-0031 §3, §4).
    engine("spark.databricks.delta.autoCompact.enabled") shouldBe "false"
    engine("spark.databricks.delta.retentionDurationCheck.enabled") shouldBe "true"
    // What a value of Silver is typed in: as Spark has both by default.
    engine("spark.sql.legacy.timeParserPolicy") shouldBe "CORRECTED"
    engine("spark.sql.timestampType") shouldBe "TIMESTAMP_LTZ"
    engine(StartupGuard.logStoreKey("file")) shouldBe classOf[PostgresLogStore].getName
    engine(s"spark.hadoop.${CoordinationSettings.User}") shouldBe "ingest_coordination"
    engine(s"spark.hadoop.${CoordinationSettings.PasswordRef}") shouldBe
      "env:INGEST_COORDINATION_PASSWORD"
    // No read passes over what it cannot read, whatever the JVM is told: each as by default.
    Profile.EngineSpark.NothingPassedOver.foreach { setting =>
      withClue(setting.key)(engine(setting.key) shouldBe setting.value)
    }
    engine("spark.sql.files.ignoreMissingFiles") shouldBe "false"
    engine("spark.sql.files.ignoreCorruptFiles") shouldBe "false"
    engine("spark.databricks.delta.stalenessLimit") shouldBe "0"
    Profile.EngineSpark.NothingPassedOver should have size 10
    // Every key that the engine sets is one that a profile is refused for.
    (engine.keySet - "spark.master").foreach { key =>
      withClue(key)(Profile.refusedSparkSetting(key) should not be empty)
    }
    // The fault hooks of the LogStore as well, which the engine sets only when code asks it to.
    Profile.refusedSparkSetting(
      s"spark.hadoop.${FaultHooks.delayKey(FaultPoint.AfterInsert)}"
    ) should not be empty
    // The profile's own are kept, under the engine's, and over what the engine gives a session
    // whose profile says nothing of it.
    RunSession.settings(profile, id) shouldBe
      (RunSession.defaults(profile.spark.master) ++ profile.spark.settings ++ engine)
    profile.spark.settings should contain("spark.sql.shuffle.partitions" -> "4")
  }

  test(
    "run: what Spark writes to the local disks of the process is encrypted, unless the profile " +
      "says not"
  ) {
    val id = SourceId.parse("sales.returns").value
    val profile = ConfigLoader.loadProfile(runProfile("encrypted")).value.value
    profile.spark.settings.keySet should not contain RunSession.IoEncryption
    RunSession.settings(profile, id)(RunSession.IoEncryption) shouldBe "true"

    // It is a profile's to say: no setting that the engine stands on, and refused to nobody.
    RunSession.Defaults(RunSession.IoEncryption) shouldBe "true"
    RunSession.defaults(profile.spark.master).keySet.foreach { key =>
      withClue(key) {
        Profile.refusedSparkSetting(key) shouldBe empty
        RunSession.engine(profile, id).keySet should not contain key
      }
    }
    val said = "spark.sql.shuffle.partitions: 4"
    val text = Files.readString(work.resolve("encrypted/profile.yaml"))
    text should include(said)
    val off = ConfigLoader
      .loadProfile(
        write(
          work.resolve("encrypted/off.yaml"),
          text.replace(said, s"$said\n    ${RunSession.IoEncryption}: false")
        )
      )
      .value
      .value
    off.spark.settings should contain(RunSession.IoEncryption -> "false")
    RunSession.settings(off, id)(RunSession.IoEncryption) shouldBe "false"
    // And nothing else of the session is another for it.
    (RunSession.settings(off, id) - RunSession.IoEncryption) shouldBe
      (RunSession.settings(profile, id) - RunSession.IoEncryption)
  }

  test(
    "run: a local session listens on the loopback and serves no UI, unless the profile says " +
      "otherwise, and a session of a cluster is given no host"
  ) {
    val id = SourceId.parse("sales.returns").value
    val said = "spark.sql.shuffle.partitions: 4"
    // The example turns the UI off itself: a profile that says nothing of it is one without.
    val text = Files
      .readString(runProfile("listening"))
      .replace("    spark.ui.enabled: false\n", "")
    text should include(said)
    def profileWith(name: String, more: String*): Profile = ConfigLoader
      .loadProfile(
        write(
          work.resolve(s"listening/$name.yaml"),
          text.replace(said, (said +: more).mkString("\n    "))
        )
      )
      .value
      .value

    val silent = profileWith("silent")
    silent.spark.master shouldBe a[Profile.Master.Local]
    silent.spark.settings.keySet should contain noneOf
      (RunSession.DriverHost, RunSession.UiEnabled, "spark.driver.bindAddress")
    val given = RunSession.settings(silent, id)
    given(RunSession.DriverHost) shouldBe "127.0.0.1"
    given(RunSession.UiEnabled) shouldBe "false"
    // Where Spark binds is left to the host: said alone, it fails the jobs of a session.
    given.keySet should not contain "spark.driver.bindAddress"

    // Each is a profile's to say, and what it says is what the session has.
    val open = profileWith(
      "open",
      "spark.driver.host: ingest.example.net",
      "spark.driver.bindAddress: 0.0.0.0",
      "spark.ui.enabled: true"
    )
    val opened = RunSession.settings(open, id)
    opened(RunSession.DriverHost) shouldBe "ingest.example.net"
    opened("spark.driver.bindAddress") shouldBe "0.0.0.0"
    opened(RunSession.UiEnabled) shouldBe "true"
    (opened -- Seq(
      RunSession.DriverHost,
      RunSession.UiEnabled,
      "spark.driver.bindAddress"
    )) shouldBe
      (given -- Seq(RunSession.DriverHost, RunSession.UiEnabled))

    // The executors of a cluster are to reach its driver: no host is given, and no UI is served.
    val cluster = RunSession.defaults(Profile.Master.parse("spark://node:7077").value)
    cluster.keySet should not contain RunSession.DriverHost
    cluster(RunSession.UiEnabled) shouldBe "false"
    cluster shouldBe RunSession.Defaults
    RunSession.defaults(silent.spark.master) shouldBe
      (RunSession.Defaults + (RunSession.DriverHost -> "127.0.0.1"))
  }

  test(
    "run: a wait of the LogStore is the engine's to give, by code alone, and refused from outside"
  ) {
    val profile = ConfigLoader.loadProfile(runProfile("waits")).value.value
    val id = SourceId.parse("sales.returns").value
    val key = s"spark.hadoop.${FaultHooks.delayKey(FaultPoint.AfterInsert)}"
    val table = s"spark.hadoop.${FaultHooks.TableKey}"
    RunSession.engine(profile, id).keySet should contain noneOf (key, table)

    // The waits are of the commits of one table, which the session is told with them.
    val waits =
      RunSession.WaitsIn("file:/lake/silver/returns", Map(FaultPoint.AfterInsert -> 5.seconds))
    val waiting = RunSession.engine(profile, id, Some(waits))
    waiting(key) shouldBe "5000"
    waiting(table) shouldBe "file:/lake/silver/returns"
    (waiting -- Seq(key, table)) shouldBe RunSession.engine(profile, id)
    // Given by code, they are the engine's, and the session that has them has nothing from outside.
    RunSession.foreign(waiting, waiting) shouldBe empty
    // The same settings from anywhere else are refused, as they were: the guard of a profile holds.
    RunSession.foreign(waiting, RunSession.engine(profile, id)).map(_._1) shouldBe Seq(key, table)

    // The first commits of the table may wait for nothing: the session is told how many.
    val after = s"spark.hadoop.${FaultHooks.AfterKey}"
    waiting.keySet should not contain after
    val later = RunSession.engine(profile, id, Some(waits.copy(after = 1)))
    later(after) shouldBe "1"
    (later - after) shouldBe waiting
    RunSession.foreign(later, later) shouldBe empty
    RunSession.foreign(later, RunSession.engine(profile, id)).map(_._1) should contain(after)
    Profile.refusedSparkSetting(after) should not be empty
  }

  test("run: a setting from outside the profile that a profile could not set is found") {
    val engine = Map("spark.sql.extensions" -> "io.delta.sql.DeltaSparkSessionExtension")
    val effective = engine ++ Map(
      "spark.sql.shuffle.partitions" -> "4",
      "spark.app.id" -> "local-1",
      Profile.TransactionRetentionDefault -> "interval 30 days",
      "spark.hadoop.lakehouse.logstore.fault.afterInsert.delayMs" -> "50"
    )

    RunSession.foreign(effective, engine).map(_._1) shouldBe Seq(
      "spark.databricks.delta.properties.defaults.setTransactionRetentionDuration",
      "spark.hadoop.lakehouse.logstore.fault.afterInsert.delayMs"
    )
    // A key of the engine's with another value than the engine gave it.
    RunSession.foreign(Map("spark.sql.extensions" -> "x.Other"), engine).map(_._1) shouldBe
      Seq("spark.sql.extensions")
  }

  test("help is asked for, and is not an error") {
    Seq("--help", "-h", "help").foreach { word =>
      val ran = run(word)
      ran.exit shouldBe Main.Exit.Ok
      ran.err shouldBe empty
      ran.out should startWith("usage: lakehouse-ingestion validate")
    }
  }
}

object MainSpec {

  /** What a command printed, and how it ended. */
  final private case class Ran(exit: Int, out: String, err: String) {
    def errors: Seq[String] = err.linesIterator.toSeq
  }
}
