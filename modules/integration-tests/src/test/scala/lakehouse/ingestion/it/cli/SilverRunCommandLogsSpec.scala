package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.Base64

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.{Secret, Source}
import lakehouse.ingestion.engine.silver.MaskKey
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
    command(key.map("INGEST_HMAC_KEY" -> _).toMap)(
      Seq(
        "run",
        "--profile",
        validProfile.toString,
        "--sources",
        files.sources.toString,
        "--source",
        of.id.value
      ) ++ layer.flatMap(Seq("--layer", _)): _*
    )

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

    // The loggers were heard, as low as they log, among thousands of lines.
    heard.events should be > 10000L
    Seq(
      "lakehouse.ingestion",
      "org.apache.spark.sql.delta",
      "org.apache.spark.sql.execution",
      "org.apache.spark.sql.catalyst",
      "org.apache.spark.scheduler"
    ).foreach(prefix => withClue(prefix)(heard.loggers.exists(_.startsWith(prefix)) shouldBe true))
    // And the key was there to be logged: the values of Silver are the texts that it gives.
    val masks = MaskKey.of(new Secret(TheKey)).value
    maskedOf(source) shouldBe Seq(
      "1" -> masks.token("ana@example.com"),
      "2" -> masks.token("luis@example.com"),
      "3" -> masks.token("eva@example.com")
    )
  }
}

object SilverRunCommandLogsSpec {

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
