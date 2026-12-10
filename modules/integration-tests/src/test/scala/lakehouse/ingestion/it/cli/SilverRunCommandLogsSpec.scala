package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.Base64

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.{Secret, Source}
import lakehouse.ingestion.engine.silver.MaskKey
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  CapturedLogs,
  CommandProcess,
  CoordinationSchema,
  CoordinationStores,
  DeploymentFiles,
  LocalSparkSuite
}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.SparkSession
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the command `run --layer silver` logs of the key of `hmac`: nothing (ADR-0028 §11).
 *
 * The key is read by the command, given to the run, and goes to each task of Spark inside the
 * function that masks. So it could be said by the command, by the engine, or by Spark, which
 * logs its plans, the code that it generates and what it gives its tasks; and the log of a
 * process is of them all. Here every logger of the JVM is heard at its lowest level, as
 * `RunCommandLogsSpec` hears them for the values of a source, while the command masks with a
 * key, is refused for another, and is refused for one that is too short. A line is looked at
 * for each of the three keys as it is, or as its bytes in base64, in hexadecimal, or as the
 * list of them that Java writes: whole, and by its first bytes, for a line that cuts a value.
 *
 * That the plans of Spark and the code that it generates have no key is pinned where they are
 * made (`SilverChangesSpec`); this is of the command whole, with its own session.
 *
 * And what it logs of the values of its source, as `RunCommandLogsSpec` asks of a run into
 * Bronze: nothing, as it is deployed. A table of Silver may be partitioned by a column of its
 * source, and the path of each of its files then has a value of that column, which Spark logs at
 * INFO with each file that it reads: the application's configuration has Spark, Delta, Parquet
 * and Hadoop log at WARN, and the switch that gives them INFO has those paths logged.
 */
final class SilverRunCommandLogsSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with ControlPlaneSuite {

  import SilverRunCommandLogsSpec._

  private lazy val files =
    new DeploymentFiles(pg, Files.createTempDirectory("silver-command-logs-"))
  import files.{drop, validProfile}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  /** A source of CSV files with a column under `hmac`, among those of the deployment. */
  private def masked(): Source = {
    val id = newSourceId()
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |columns: { email: { silver: { mask: hmac } } }
         |targets:
         |  bronze: { table: bronze/${id.value.replace('.', '/')} }
         |  silver: { table: silver/${id.value.replace('.', '/')} }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  private def run(of: Source, key: Option[String], layer: String*): Ran =
    command(key.map("INGEST_HMAC_KEY" -> _).toMap)(runOf(of, layer: _*): _*)

  /** The arguments of a run of a source into a layer, of the deployment. */
  private def runOf(of: Source, layer: String*): Seq[String] =
    Seq(
      "run",
      "--profile",
      validProfile.toString,
      "--sources",
      files.sources.toString,
      "--source",
      of.id.value
    ) ++ layer.flatMap(Seq("--layer", _))

  /** A source of CSV files whose table of Silver is partitioned by a column of the source. */
  private def partitioned(): Source = {
    val id = newSourceId()
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |targets:
         |  bronze: { table: bronze/${id.value.replace('.', '/')} }
         |  silver: { table: silver/${id.value.replace('.', '/')}, partition_by: [customer] }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  /** Rows of a source of the customers given, each with a number that nothing else has. */
  private def rows(ids: Int*): String =
    "id,customer,amount\n" + ids.map(i => s"$i,${Customer.value(i)},$Amount$i\n").mkString

  /**
   * A run of a source into Silver in a process of its own, as it is deployed, with the
   * environment given: what its two outputs have, once it ended well, a line at a time, with
   * the lines of its log read back.
   */
  private def deployed(of: Source, environment: Map[String, String]): Outputs = {
    val (out, err) = (files.newLog(), files.newLog())
    val ended = CommandProcess
      .start(
        runOf(of, "silver"),
        out,
        errors = Some(err),
        classpath = CommandProcess.Deployed,
        environment = environment
      )
      .await()
    val logged = Files.readAllLines(err, UTF_8).asScala.toSeq
    withClue(logged.takeRight(30).mkString("\n"))(ended.exit shouldBe Main.Exit.Ok)
    val printed = Files.readAllLines(out, UTF_8).asScala.toSeq
    printed.exists(_.contains("committed the batch")) shouldBe true
    Outputs(logged ++ printed, CommandProcess.loggedIn(err))
  }

  /** The values under `hmac` of the table of Silver of a source, by its key. */
  private def maskedOf(of: Source): Seq[(String, String)] = {
    val scratch = Files.createTempDirectory("silver-command-logs-read-")
    val settings = LocalSparkSuite.baseConf(scratch, "silver-command-logs-read") ++
      CoordinationStores.sparkSettings(
        CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)
      )
    val session = settings
      .foldLeft(SparkSession.builder()) { case (builder, (name, value)) =>
        builder.config(name, value)
      }
      .getOrCreate()
    try
      session.read
        .format("delta")
        .load(files.lake.resolve(s"silver/${of.id.value.replace('.', '/')}").toUri.toString)
        .select("id", "email")
        .collect()
        .toSeq
        .map(row => row.getString(0) -> row.getString(1))
        .sorted
    finally {
      RunSession.close(session)
      LocalSparkSuite.deleteRecursively(scratch)
    }
  }

  test("the key of hmac is in no line of any logger, at any level, nor in what the command says") {
    val source = masked()
    drop(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n2,20,luis@example.com\n")

    // Every logger of the JVM, the application's, Spark's, Delta's and Parquet's, at its lowest.
    val (ran, heard) = CapturedLogs.everything(Level.ALL)(line => formIn(line).nonEmpty) {
      val toBronze = run(source, key = None)
      // The rows of the source are masked with the key.
      val masks = run(source, Some(TheKey), "silver")
      drop(source, "b.csv", "id,amount,email\n3,30,eva@example.com\n")
      val more = run(source, key = None)
      // A run that is refused for its key says which it is by a fingerprint, and one whose key
      // is too short by the reference of the key: neither says a key.
      val another = run(source, Some(AnotherKey), "silver")
      val short = run(source, Some(ShortKey), "silver")
      val again = run(source, Some(TheKey), "silver")
      Seq(toBronze, masks, more, another, short, again)
    }

    ran.map(_.exit) shouldBe Seq(
      Main.Exit.Ok,
      Main.Exit.Ok,
      Main.Exit.Ok,
      Main.Exit.Permanent,
      Main.Exit.Permanent,
      Main.Exit.Ok
    )
    ran(3).err should include("is not the one that masked the rows that Silver has")
    ran(4).err should include("shorter than 32 bytes")
    // What the command prints says none of the keys, in any form.
    ran.foreach(one => formIn(one.out + one.err) shouldBe empty)
    // Nor does a line of any logger. Of one that does, what is around the key: a line of a log
    // may be very long.
    def around(message: String): String = {
      val at = Forms.map(message.indexOf).filter(_ >= 0).min
      message.slice(at - 300, at + 80)
    }
    withClue(
      heard.kept
        .map(line => s"${line.level} ${line.logger}: …${around(line.message)}…")
        .mkString("\n")
    )(heard.kept shouldBe empty)

    // The loggers were heard as low as they log: Spark's and Delta's below INFO, and the
    // application's, which logs nothing below INFO, at INFO.
    Seq(
      "lakehouse.ingestion" -> Level.INFO,
      "org.apache.spark.sql.delta" -> Level.DEBUG,
      "org.apache.spark.sql.execution" -> Level.DEBUG,
      "org.apache.spark.sql.catalyst" -> Level.DEBUG,
      "org.apache.spark.scheduler" -> Level.DEBUG
    ).foreach { case (prefix, level) =>
      withClue(s"$prefix, at most at ${heard.lowest(prefix)}: ")(
        heard.lowest(prefix).exists(_.isLessSpecificThan(level)) shouldBe true
      )
    }
    // And the key was there to be logged: the values of Silver are the texts that it gives.
    val masks = MaskKey.of(new Secret(TheKey)).value
    maskedOf(source) shouldBe Seq(
      "1" -> masks.token("ana@example.com"),
      "2" -> masks.token("luis@example.com"),
      "3" -> masks.token("eva@example.com")
    )
  }

  test(
    "as it is deployed, a run into Silver logs no value of the column that partitions its table"
  ) {
    val source = partitioned()
    drop(source, "a.csv", rows(1, 2))
    // Into Bronze and the rebuild of Silver, in this JVM; and a batch more of Bronze.
    command(Map.empty)(runOf(source): _*).exit shouldBe Main.Exit.Ok
    command(Map.empty)(runOf(source, "silver"): _*).exit shouldBe Main.Exit.Ok
    drop(source, "b.csv", rows(2, 3))
    command(Map.empty)(runOf(source): _*).exit shouldBe Main.Exit.Ok

    // A range, which reads the table of Silver, in a process of its own as it is deployed and
    // told nothing of its log: no line of its two outputs has a value of the source.
    val asDeployed = deployed(source, Map.empty)
    asDeployed.lines.filter(line => Held.exists(line.contains)).map(_.take(200)) shouldBe empty
    // The application logs at INFO, and the switch is off.
    asDeployed.logged.exists(_.level == "INFO") shouldBe true

    // With Spark, Delta, Parquet and Hadoop at INFO, as the switch gives them, Spark logs the
    // path of each file of the table of Silver that it reads, which has the value of its
    // partition; and nothing else of a row.
    drop(source, "c.csv", rows(3, 4))
    command(Map.empty)(runOf(source): _*).exit shouldBe Main.Exit.Ok
    val atInfo = deployed(source, Map(SparkLogLevel -> "info"))
    val withAValue = atInfo.lines.filter(line => Held.exists(line.contains))
    withClue(withAValue.map(_.take(200)).mkString("\n")) {
      withAValue should not be empty
      withAValue.foreach { line =>
        val logged = CommandProcess.logLine(line).getOrElse(fail("not a line of the log"))
        logged.logger should endWith(".FileScanRDD")
        logged.message should startWith("Reading File path:")
        logged.message should include(s"/customer=${Customer.start}")
      }
      withAValue.exists(_.contains(Amount)) shouldBe false
    }
  }
}

object SilverRunCommandLogsSpec {

  /**
   * What the two outputs of a process have.
   *
   * @param lines every line of both, whole
   * @param logged the lines of its log, read back
   */
  final private case class Outputs(lines: Seq[String], logged: Seq[CommandProcess.LogLine])

  /** What gives Spark, Delta, Parquet and Hadoop another level than WARN in the log. */
  private val SparkLogLevel = "INGEST_SPARK_LOG_LEVEL"

  /** What the customers of a source start with: eight characters that nothing else of a run has. */
  final private case class Values(start: String) {
    def value(i: Int): String = s"$start-$i"
  }

  private val Customer = Values("Cw7RkT4q")

  /** What the numbers of the rows of a source start with. */
  private val Amount = "618273945"

  /** What a line of a log with a value of a source has. */
  private val Held = Seq(Customer.start, Amount)

  /** The key that masks, one that is not it, and one that is too short to be a key. */
  private val TheKey = "Vq7mXw2LpZ9tKc4RbN8sYh3JgD6fTu5E1aQ0oIxW"
  private val AnotherKey = "Hd3RkM8vYq1ZtW6nBx4LcS9jPf2GuE7aT5oQ0iNe"
  private val ShortKey = "Jw4Tz9KpX2mQ7vRb5NcL8yDf3Gh6Su1"

  /**
   * How a key may be in a line: as it is, or as its bytes in base64, in hexadecimal, or as the
   * list of them that Java writes. Whole, and by its first twelve bytes, which are sixteen
   * characters of base64 whatever follows them: a line may cut what it says.
   */
  private val Forms: Seq[String] = Seq(TheKey, AnotherKey, ShortKey).flatMap { key =>
    val whole = key.getBytes(UTF_8)
    Seq(whole, whole.take(12)).flatMap { bytes =>
      Seq(
        new String(bytes, UTF_8),
        Base64.getEncoder.encodeToString(bytes),
        Base64.getEncoder.withoutPadding.encodeToString(bytes),
        Base64.getUrlEncoder.withoutPadding.encodeToString(bytes),
        bytes.map(byte => f"$byte%02x").mkString,
        bytes.map(byte => f"$byte%02X").mkString,
        bytes.mkString(", ")
      )
    }
  }.distinct

  /** The form of a key that a text has, if it has one. */
  private def formIn(text: String): Option[String] = Forms.find(text.contains)
}
