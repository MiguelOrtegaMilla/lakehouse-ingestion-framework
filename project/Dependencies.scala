import sbt._

/**
 * Single source of truth for library versions (ADR-0002, versions pinned by ADR-0014).
 *
 * A library is added here when the first module that uses it is written, not before.
 */
object Dependencies {

  object Versions {
    // Must equal the Scala patch Apache Spark is built with (spark-parent `scala.version`).
    val scala = "2.13.17"

    val spark = "4.1.4"
    val delta = "4.4.1"
    // The Hadoop line bundled with Spark 4.1.4 (spark-parent `hadoop.version`).
    val hadoop = "3.4.2"
    // The log4j line bundled with Spark 4.1.4 (spark-parent `log4j.version`).
    val log4j = "2.24.3"
    // The SLF4J line bundled with Spark 4.1.4 (spark-parent `slf4j.version`).
    val slf4j = "2.0.17"
    // The Jackson line bundled with Spark 4.1.4 (spark-parent `fasterxml.jackson.version`), on
    // which its reader of JSON is built (SparkJsonLinesContractSpec pins it).
    val jackson = "2.21.2"
    // The univocity line bundled with Spark 4.1.4 (spark-parent's dependencyManagement), the
    // parser that Spark's reader of CSV is built on (SparkCsvValueBoundContractSpec pins it).
    val univocity = "2.9.1"
    // The Parquet line bundled with Spark 4.1.4 (spark-parent `parquet.version`).
    val parquet = "1.16.0"
    // Not the one bundled with Spark 4.1.4, which is 1.1.10.8 (spark-parent `snappy.version`):
    // the one that Spark's master names, the build raises it to (`snappyRaised`).
    val snappy = "1.1.10.12"

    // Built with Scala 2.13.16. The releases from 0.14.16 on are built with 2.13.18, which is
    // newer than the build's Scala, and that one is Spark's.
    val circe = "0.14.15"
    val cats = "2.13.0"
    // The version that Spark 4.1.4's dependencies bring to the engine's classpath, where `core`
    // meets it.
    val snakeyamlEngine = "3.0.1"

    val postgresJdbc = "42.7.14"
    val hikari = "7.1.0"
    val flyway = "13.12.2"
    val scalatest = "3.2.20"
    // Upgrading: re-pin Ryuk in integration-tests' testcontainers.properties (ADR-0013 §5).
    val testcontainers = "2.0.5"
  }

  // Spark and Delta are `provided`: the Spark runtime (local or Standalone) supplies them.
  val sparkSql = "org.apache.spark" %% "spark-sql" % Versions.spark % Provided
  val deltaSpark = "io.delta" % "delta-spark_4.1_2.13" % Versions.delta % Provided

  // Delta Kernel, by which the engine says the state of a sequence to its table (ADR-0037 §5).
  // delta-spark depends on both at its own version, so they add nothing to the graph: they are
  // named for the build to say what the engine is compiled against. `provided`, as Delta is.
  val deltaKernelApi = "io.delta" % "delta-kernel-api" % Versions.delta % Provided
  val deltaKernelDefaults = "io.delta" % "delta-kernel-defaults" % Versions.delta % Provided

  // The parser of JSON that Spark's reader is built on, which the engine looks at the lines of a
  // file of JSON with before Spark reads them (P8.8b). `provided`, at Spark's own version: the
  // Spark runtime supplies it, and it adds nothing to what runs.
  val jacksonCore = "com.fasterxml.jackson.core" % "jackson-core" % Versions.jackson % Provided

  // The parser of CSV that Spark's reader is built on, which the engine reads the header of each
  // file of a batch of CSV with, as Spark's reader does (`CsvHeaders`, P9.9); and the reader of
  // the footers of Parquet, which the engine reads the schema of each file of a batch of
  // Parquet with (`ParquetFooters`, P9.9). `provided`, at Spark's own versions, as Jackson is:
  // the Spark runtime supplies them, and they add nothing to what runs.
  val univocityParsers =
    "com.univocity" % "univocity-parsers" % Versions.univocity % Provided
  val parquetHadoop = "org.apache.parquet" % "parquet-hadoop" % Versions.parquet % Provided

  // The LogStore API only; `delta-pg-logstore` must not see Spark or delta-spark (ADR-0012).
  // `provided`, like the Hadoop API: the Delta runtime that loads the LogStore supplies it. Its
  // dependencies on Unity Catalog's client libraries are left out: the LogStore API does not use
  // them, and they bring a logging backend (ADR-0016).
  val deltaStorage = ("io.delta" % "delta-storage" % Versions.delta % Provided)
    .excludeAll(ExclusionRule(organization = "io.unitycatalog"))

  // The Hadoop API: the LogStore is written against it, and the engine and `cli` use its paths,
  // configuration and codecs to reach the files of the lake and of the landing zone. `provided`,
  // at Spark's own version: the Spark runtime supplies it, and it adds nothing to what runs.
  val hadoopClientApi = "org.apache.hadoop" % "hadoop-client-api" % Versions.hadoop % Provided

  // The classes behind the Hadoop API, for the LogStore module's own tests on Hadoop's local
  // file system. At run time Spark supplies them. reload4j, a logging backend the artifact
  // declares, is left out: the module has none, in its tests either (ADR-0016).
  val hadoopClientRuntimeTest =
    ("org.apache.hadoop" % "hadoop-client-runtime" % Versions.hadoop % Test)
      .exclude("ch.qos.reload4j", "reload4j")

  /**
   * Pins the modules of Scala itself to the build's Scala, which is Spark's (ADR-0014). Spark
   * 4.1.4 depends on jackson-module-scala 2.21.2, which is built with Scala 2.13.18 and asks for
   * that `scala-library`. Spark's own build manages `scala-library`, `scala-reflect` and
   * `scala-compiler` to its `scala.version`, so its distribution runs on 2.13.17. sbt does not
   * read the dependency management of a library's parent: without this override it gave the
   * engine and the integration tests 2.13.18, and they were compiled for one Scala library and
   * run on another, which is not the one of `spark-submit` either.
   * `checkBoundaries` fails on any other version (ModuleBoundaries).
   */
  val scalaAlignment: Seq[ModuleID] =
    Seq("scala-library", "scala-reflect", "scala-compiler").map(
      "org.scala-lang" % _ % Versions.scala
    )

  val catsCore = "org.typelevel" %% "cats-core" % Versions.cats
  // circe-core alone, and not circe-parser. Its JSON parser, jawn, has no limit on the depth of
  // what it reads until 1.7.0 (GHSA-cc4v-rvgp-2pf3, GHSA-w4cm-gvhj-cgw6), and 1.7.0 is built
  // with Scala 2.13.18, which the build does not take, as circe from 0.14.16 on. Text is read
  // into Json by SafeYaml, with its own limits, JSON included (StoredJson, in `engine`).
  // `checkBoundaries` fails if jawn comes back (ModuleBoundaries).
  val circeCore = "io.circe" %% "circe-core" % Versions.circe
  // YAML 1.2. `core` builds JSON from the events of its parser, with no loader between them
  // (ADR-0013 §5, SafeYaml).
  val snakeyamlEngine = "org.snakeyaml" % "snakeyaml-engine" % Versions.snakeyamlEngine

  val postgresJdbc = "org.postgresql" % "postgresql" % Versions.postgresJdbc

  // The LogStore's connection pool (ADR-0004 §3.9). Its one dependency is slf4j-api.
  val hikari = "com.zaxxer" % "HikariCP" % Versions.hikari

  // What the LogStore logs through: the API only, never a backend (ADR-0016). `provided`
  // because Spark supplies it; HikariCP brings the same artifact at compile scope, so this
  // declares the use more than it changes a classpath.
  val slf4jApi = "org.slf4j" % "slf4j-api" % Versions.slf4j % Provided

  /**
   * Pins every log4j2 module to Spark's version. log4j modules must all have one version, and
   * Delta's Unity Catalog client dependencies (`unitycatalog-client`, `unitycatalog-hadoop`
   * 0.6.0) pull `log4j-api` and `log4j-slf4j2-impl` 2.25.3. Without this override, eviction
   * would mix 2.25.3 and 2.24.3. Under `spark-submit` the runtime is Spark's 2.24.3; tests match
   * it.
   */
  val log4jAlignment: Seq[ModuleID] =
    Seq(
      "log4j-api",
      "log4j-core",
      "log4j-slf4j2-impl",
      "log4j-1.2-api",
      "log4j-layout-template-json"
    )
      .map("org.apache.logging.log4j" % _ % Versions.log4j)

  /**
   * snappy-java, raised above the version that Spark 4.1.4 and Hadoop 3.4.2 bring (1.1.10.8 and
   * 1.1.10.4), which every advisory of the library is in up to 1.1.10.8 (T-07 of
   * docs/security/dependency-triage.md). It is the one library that the build raises so: one jar
   * with no module to keep it in step with, at a later patch of the same line, and with the calls
   * that Parquet and Hadoop make of it as they were. What the tests, the demo and `cli/run` run is
   * this one; an installation of Spark 4.1.4 brings its own, which comes first under
   * `spark-submit`. `checkBoundaries` fails on any other version (ModuleBoundaries).
   */
  val snappyRaised: ModuleID = "org.xerial.snappy" % "snappy-java" % Versions.snappy

  // `provided` dependencies are not inherited through `dependsOn`, so a module that runs Spark in
  // its tests declares the runtime itself, in the Test configuration.
  val sparkSqlTest = sparkSql.withConfigurations(Some(Test.name))
  val deltaSparkTest = deltaSpark.withConfigurations(Some(Test.name))

  // Test-only. log4j2 is the only logging backend, as in Spark (ADR-0002): Testcontainers logs
  // through SLF4J, which this binding routes to log4j2.
  val scalatest = "org.scalatest" %% "scalatest" % Versions.scalatest % Test
  // For a test that asks a compiled class how it was declared. ScalaTest brings it anyway.
  val scalaReflectTest = "org.scala-lang" % "scala-reflect" % Versions.scala % Test
  val testcontainers = "org.testcontainers" % "testcontainers" % Versions.testcontainers % Test

  // A TCP proxy in a container, to cut, delay or stall real connections in tests. Its image is
  // pinned in integration-tests' testcontainers.properties.
  val testcontainersToxiproxy =
    "org.testcontainers" % "testcontainers-toxiproxy" % Versions.testcontainers % Test

  // Migrations (ADR-0002). What the command `migrate` applies those of both schemas with, and
  // nothing else of the application uses: the engine and the LogStore ship their migrations as
  // SQL and never run them (ADR-0013 §3; ADR-0004, deviation 10). Flyway's own dependencies are
  // optional, but for lombok, which is what it is compiled with and nothing that runs.
  val flyway: Seq[ModuleID] =
    Seq("flyway-core", "flyway-database-postgresql").map { artifact =>
      ("org.flywaydb" % artifact % Versions.flyway).exclude("org.projectlombok", "lombok")
    }

  val log4jSlf4j = "org.apache.logging.log4j" % "log4j-slf4j2-impl" % Versions.log4j % Test
  val log4jCore = "org.apache.logging.log4j" % "log4j-core" % Versions.log4j % Test
}
