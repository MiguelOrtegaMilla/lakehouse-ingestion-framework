package lakehouse.ingestion.it.cli

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import lakehouse.ingestion.cli.{Main, RunSession}
import lakehouse.ingestion.core.config.{Secret, Source}
import lakehouse.ingestion.engine.silver.MaskKey
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{
  CoordinationSchema,
  CoordinationStores,
  DeploymentFiles,
  LocalSparkSuite
}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, LoneElement}

/**
 * The commands of a source in Silver from end to end, as an orchestrator and an operator start
 * them (ADR-0028 §1, §10, §11): `run --layer silver` and `quarantine --layer silver`, on a
 * profile and the sources of a deployment in files, a control plane that `migrate` made and a
 * lake on disk, with the exit code as all that each says to whoever started it (discovery
 * §14.1).
 *
 * What the engine does with a batch of Silver is tested by its own suites (`SilverRebuildSpec`,
 * `SilverRangesSpec`);
 * here, that the commands put it together as they do, that the key of the masks is asked for
 * before anything else, and that each ends in the code of what happened. The commands run in
 * this JVM, through `Main.run`, each with a session of its own.
 */
final class SilverRunCommandSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with EitherValues
    with ControlPlaneSuite {

  private lazy val files = new DeploymentFiles(pg, Files.createTempDirectory("silver-command-"))
  import files.{drop, validProfile}

  override def afterAll(): Unit =
    try files.close()
    finally super.afterAll()

  private val KeyText = "k" * 32
  private val WithTheKey = Map("INGEST_HMAC_KEY" -> KeyText)
  private val masks = MaskKey.of(new Secret(KeyText)).value

  /** A source of CSV files with a table of Silver, written among those of the deployment. */
  private def orders(
      columns: String = "",
      silver: Boolean = true,
      rejected: String = ""
  ): Source = {
    val id = newSourceId()
    Files.createDirectories(files.directoryOf(id))
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |${if (columns.isEmpty) "" else s"columns: { $columns }"}
         |${if (rejected.isEmpty) "" else s"quality: { max_rejected_ratio: $rejected }"}
         |targets:
         |  bronze: { table: bronze/${id.value.replace('.', '/')} }
         |${if (silver) s"  silver: { table: silver/${id.value.replace('.', '/')} }" else ""}
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  private val Masked = "email: { silver: { mask: hmac } }"

  private def launch(
      of: Source,
      verb: String,
      environment: Map[String, String],
      more: String*
  ): Ran = {
    val ran = command(environment)(
      Seq(
        verb,
        "--profile",
        validProfile.toString,
        "--sources",
        files.sources.toString,
        "--source",
        of.id.value
      ) ++ more: _*
    )
    // The command leaves the JVM as it found it.
    SparkSession.getDefaultSession shouldBe empty
    ran
  }

  private def toBronze(of: Source): Ran = launch(of, "run", Map.empty)

  private def toSilver(of: Source, environment: Map[String, String] = WithTheKey): Ran =
    launch(of, "run", environment, "--layer", "silver")

  /** What an invocation said on its error output that is no warning. */
  private def said(ran: Ran): Seq[String] = ran.errors.filterNot(_.startsWith("warning: "))

  /** The runs of a source into a layer, each with how it ended, in the order they started. */
  private def runsOf(of: Source, layer: String): Seq[(String, Option[String])] = asSuperuser { c =>
    query(
      c,
      "SELECT status, error_class FROM control.ingestion_run " +
        "WHERE source_id = ? AND layer = ? ORDER BY started_at",
      of.id.value,
      layer
    ).map(row => (row(0), Option(row(1))))
  }

  private def batchesOf(of: Source, layer: String): Seq[(String, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT batch_seq::text, status FROM control.ingestion_batch " +
        "WHERE source_id = ? AND layer = ? ORDER BY batch_seq",
      of.id.value,
      layer
    ).map(row => (row(0), row(1)))
  }

  /** The rows of the table of Silver of a source, read with a session of the test's own. */
  private def silverOf(of: Source, columns: String*): Seq[Seq[String]] = {
    val scratch = Files.createTempDirectory("silver-command-read-")
    val settings = LocalSparkSuite.baseConf(scratch, "silver-command-read") ++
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
        .selectExpr(columns.map(column => s"CAST($column AS STRING)"): _*)
        .collect()
        .toSeq
        .map(row => columns.indices.map(row.getString))
        .sortBy(_.mkString("|"))
    finally {
      RunSession.close(session)
      LocalSparkSuite.deleteRecursively(scratch)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A run into Silver
  // ---------------------------------------------------------------------------------------------

  test("run --layer silver makes the Silver of a source of its Bronze, and ends in 0") {
    val source = orders(columns = Masked)
    drop(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n2,20,luis@example.com\n")
    drop(source, "b.csv", "id,amount,email\n2,21,luis@example.com\n")
    withClue(toBronze(source).err)(batchesOf(source, "bronze") shouldBe Seq("1" -> "COMMITTED"))

    val first = toSilver(source)

    withClue(first.err)(first.exit shouldBe Main.Exit.Ok)
    first.out should include(
      s"of ${source.id.value} committed the batch ${source.id.value}/silver#1"
    )
    first.out should include("3 rows read, 2 written, 0 rejected")
    said(first) shouldBe empty
    batchesOf(source, "silver") shouldBe Seq("1" -> "COMMITTED")
    runsOf(source, "silver") shouldBe Seq("SUCCEEDED" -> None)
    // One row for each key, with its value under hmac as the text that the key gives it.
    silverOf(source, "id", "amount", "email", "_batch_seq") shouldBe Seq(
      Seq("1", "10", masks.token("ana@example.com"), "1"),
      Seq("2", "21", masks.token("luis@example.com"), "1")
    )
    // Nothing that the command said has the key in it.
    (first.out + first.err) should not include KeyText

    val second = toSilver(source)
    withClue(second.err)(second.exit shouldBe Main.Exit.Ok)
    second.out should include("found nothing new, and ended well with no batch")
    batchesOf(source, "silver") shouldBe Seq("1" -> "COMMITTED")
    // And `run` with no layer, or with that of Bronze, is the run into Bronze that it was.
    launch(source, "run", Map.empty, "--layer", "bronze").out should include("found nothing new")
    batchesOf(source, "bronze") shouldBe Seq("1" -> "COMMITTED")
  }

  test("a source with no column under hmac is run into Silver with no key") {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n")
    toBronze(source).exit shouldBe Main.Exit.Ok

    val ran = toSilver(source, environment = Map.empty)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    silverOf(source, "id", "amount") shouldBe Seq(Seq("1", "10"))
  }

  test("a later run --layer silver merges what Bronze has after its cursor, and ends in 0") {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n")
    toBronze(source).exit shouldBe Main.Exit.Ok
    toSilver(source).exit shouldBe Main.Exit.Ok
    drop(source, "b.csv", "id,amount\n2,21\n3,30\n")
    toBronze(source).exit shouldBe Main.Exit.Ok

    val ran = toSilver(source)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.out should include(s"committed the batch ${source.id.value}/silver#2")
    // The rows of Bronze of the range, and those that its commit changed and added.
    ran.out should include("2 rows read, 2 written, 0 rejected")
    said(ran) shouldBe empty
    batchesOf(source, "silver") shouldBe Seq("1" -> "COMMITTED", "2" -> "COMMITTED")
    silverOf(source, "id", "amount", "_batch_seq") shouldBe
      Seq(Seq("1", "10", "1"), Seq("2", "21", "2"), Seq("3", "30", "2"))
  }

  // ---------------------------------------------------------------------------------------------
  // What is refused before anything else
  // ---------------------------------------------------------------------------------------------

  test("with no key to read, the command ends in 4 with nothing opened and no run recorded") {
    val source = orders(columns = Masked)
    drop(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    toBronze(source).exit shouldBe Main.Exit.Ok

    val ran = toSilver(source, environment = Map.empty)

    ran.exit shouldBe Main.Exit.Permanent
    // By the name of the field and of its reference.
    said(ran).head should (include("masks.hmac_key") and include("INGEST_HMAC_KEY"))
    said(ran).last shouldBe "Nothing was run."
    runsOf(source, "silver") shouldBe empty
    batchesOf(source, "silver") shouldBe empty
    Files.exists(files.lake.resolve(s"silver/${source.id.value.replace('.', '/')}")) shouldBe false
  }

  test("a key that is too short ends the command in 4, by its reference and never its value") {
    val source = orders(columns = Masked)
    drop(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    toBronze(source).exit shouldBe Main.Exit.Ok
    val short = "only-thirty-one-bytes-of-a-key!"
    short.getBytes(UTF_8) should have length 31

    val ran = toSilver(source, environment = Map("INGEST_HMAC_KEY" -> short))

    ran.exit shouldBe Main.Exit.Permanent
    said(ran).head should (include("env:INGEST_HMAC_KEY") and include("shorter than 32 bytes"))
    (ran.out + ran.err) should not include short
    runsOf(source, "silver") shouldBe empty
  }

  test("a source with no table of Silver has no Silver to run: 4, and no run recorded") {
    val source = orders(silver = false)
    drop(source, "a.csv", "id,amount\n1,10\n")
    toBronze(source).exit shouldBe Main.Exit.Ok

    val ran = toSilver(source)

    ran.exit shouldBe Main.Exit.Permanent
    said(ran).head should include(s"the source ${source.id.value} has no table of Silver")
    said(ran).last shouldBe "Nothing was run."
    runsOf(source, "silver") shouldBe empty
  }

  test("a layer that is none is a command line that is not one") {
    val source = orders()

    val ran = launch(source, "run", Map.empty, "--layer", "gold")

    ran.exit shouldBe Main.Exit.Usage
    ran.err should include("--layer 'gold' must be one of bronze, silver")
    runsOf(source, "bronze") shouldBe empty
  }

  // ---------------------------------------------------------------------------------------------
  // What a run is refused for, and what it sets apart
  // ---------------------------------------------------------------------------------------------

  test("a run with a key that is not the one that masked the rows ends in 4, and changes nothing") {
    val source = orders(columns = Masked)
    drop(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    toBronze(source).exit shouldBe Main.Exit.Ok
    toSilver(source).exit shouldBe Main.Exit.Ok
    drop(source, "b.csv", "id,amount,email\n2,20,luis@example.com\n")
    toBronze(source).exit shouldBe Main.Exit.Ok

    val another = "z" * 32
    val ran = toSilver(source, environment = Map("INGEST_HMAC_KEY" -> another))

    ran.exit shouldBe Main.Exit.Permanent
    ran.err should include("is not the one that masked the rows that Silver has")
    ran.err should include("Give the profile the key that it had")
    (ran.out + ran.err) should (not include another and not include KeyText)
    // The run is recorded, as one that failed for good, and nothing was planned.
    runsOf(source, "silver") shouldBe Seq("SUCCEEDED" -> None, "FAILED" -> Some("permanent"))
    batchesOf(source, "silver") shouldBe Seq("1" -> "COMMITTED")
    silverOf(source, "id", "email") shouldBe Seq(Seq("1", masks.token("ana@example.com")))

    // With the key that it had, the run goes on.
    toSilver(source).exit shouldBe Main.Exit.Ok
    silverOf(source, "id") shouldBe Seq(Seq("1"), Seq("2"))
  }

  test("more rows set apart than the source allows end a run into Silver in 5") {
    val source = orders(columns = "amount: { silver: { type: int } }")
    drop(source, "a.csv", "id,amount\n1,10\n2,ten\n")
    toBronze(source).exit shouldBe Main.Exit.Ok

    val ran = toSilver(source)

    ran.exit shouldBe Main.Exit.DataThreshold
    ran.err should include("nothing of it was written to Silver: it stays planned")
    batchesOf(source, "silver") shouldBe Seq("1" -> "PLANNED")
  }

  test("a run that finishes a batch that another left plans its own, up to what Bronze has") {
    val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.25")
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n")
    toBronze(source).exit shouldBe Main.Exit.Ok
    toSilver(source).exit shouldBe Main.Exit.Ok
    drop(source, "b.csv", "id,amount\n3,30\n4,four\n")
    toBronze(source).exit shouldBe Main.Exit.Ok
    // Half of the range is set apart, more than the source allows: it stays planned.
    toSilver(source).exit shouldBe Main.Exit.DataThreshold
    batchesOf(source, "silver") shouldBe Seq("1" -> "COMMITTED", "2" -> "PLANNED")

    // Bronze has more by the time the source allows it.
    drop(source, "c.csv", "id,amount\n5,50\n")
    toBronze(source).exit shouldBe Main.Exit.Ok
    val file = files.sources.resolve(s"${source.id.value}.yaml")
    val text = new String(Files.readAllBytes(file), UTF_8)
    text should include("max_rejected_ratio: 0.25")
    Files.write(
      file,
      text.replace("max_rejected_ratio: 0.25", "max_rejected_ratio: 0.9").getBytes(UTF_8)
    )

    val ran = toSilver(source)

    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    // The batch as it was planned, and then one of its own up to the last version of Bronze.
    ran.out should include(
      s"committed the batch ${source.id.value}/silver#2: 2 rows read, 1 written, 1 rejected"
    )
    ran.out should include(
      s"committed the batch ${source.id.value}/silver#3: 1 rows read, 1 written, 0 rejected"
    )
    ran.out should include("made 2 runs and committed 2 batches")
    batchesOf(source, "silver") shouldBe
      Seq("1" -> "COMMITTED", "2" -> "COMMITTED", "3" -> "COMMITTED")
    silverOf(source, "id", "amount", "_batch_seq") shouldBe
      Seq(Seq("1", "10", "1"), Seq("2", "20", "1"), Seq("3", "30", "2"), Seq("5", "50", "3"))
    toSilver(source).out should include("found nothing new")
  }

  test("quarantine --layer silver shows the rows of Bronze that Silver could not take") {
    val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.9")
    drop(source, "a.csv", "id,amount\n1,10\n2,ten\n,30\n")
    toBronze(source).exit shouldBe Main.Exit.Ok
    val ran = toSilver(source)
    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    ran.out should include("3 rows read, 1 written, 2 rejected")

    val counts = launch(source, "quarantine", Map.empty, "--layer", "silver")
    withClue(counts.err)(counts.exit shouldBe Main.Exit.Ok)
    counts.out should (include("failed_cast") and include("missing_key"))
    counts.out should include(s"The quarantine of ${source.id.value} has 2 records")

    // A record is the row of Bronze as text, with the version that brought it.
    val records =
      launch(
        source,
        "quarantine",
        Map.empty,
        "--layer",
        "silver",
        "--type",
        "failed_cast",
        "--records",
        "5"
      )
    withClue(records.err)(records.exit shouldBe Main.Exit.Ok)
    val line = records.out.linesIterator.toSeq.loneElement
    line should include(""""error_type":"failed_cast"""")
    line should include(""""error_detail":"amount as int"""")
    line should include("""\"amount\":\"ten\"""")
    line should include(""""bronze_version":0""")

    // Why a record is set apart is of its layer.
    val ofBronze =
      launch(source, "quarantine", Map.empty, "--layer", "silver", "--type", "unparsed")
    ofBronze.exit shouldBe Main.Exit.Usage
    ofBronze.err should include("is not why a record is set apart in silver: one of failed_cast")
    // And the quarantine of Bronze of the source is another, which has nothing.
    launch(source, "quarantine", Map.empty).out should include(
      s"The source ${source.id.value} has no quarantine: no record of it was ever set apart."
    )
  }
}
