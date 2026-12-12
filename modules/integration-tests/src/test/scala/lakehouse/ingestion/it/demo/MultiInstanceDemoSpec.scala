package lakehouse.ingestion.it.demo

import java.math.{BigDecimal => JavaDecimal}
import java.nio.file.{Files, Path}
import java.sql.Timestamp
import java.time.Instant

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{EngineColumns, RootUri, Source}
import lakehouse.ingestion.it.demo.DemoLauncher.MemorySampler
import lakehouse.ingestion.it.ingestion.GeneratedDeliveries
import lakehouse.ingestion.it.silver.SilverRunsSuite
import lakehouse.ingestion.it.support.DeploymentFiles
import lakehouse.ingestion.it.support.FileGenerator._
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The demo of several processes of the engine (discovery §17, P11.9) at its least, as every build
 * runs it: a delivery of each of two sources, one of CSV and one of JSON, which write one table
 * of Bronze and one of Silver between them (`DemoDeployment`); and three processes at one time,
 * each a role of its own (`DemoLauncher`): each source runs into Bronze and then into Silver,
 * and the third compacts the table of Bronze and then that of Silver, again and again, until the
 * sources have ended. Then each source is drained, where it has to be.
 *
 * Nothing makes one process meet another at any moment, and nothing here depends on whether
 * they did: what is asked holds however they interleaved.
 *
 *  - '''The verifier of the demo''' (`MultiInstanceVerifier`), on the lake, the registry, the
 *    control plane and the log of each process, finds nothing wrong.
 *  - '''The ledger''' of each sequence of each source holds.
 *  - '''What the generator says''' is in Bronze and in Silver: each record that parses, in
 *    Bronze once for each file that has it and in Silver once, typed, and each that does not, in
 *    the quarantine of its source.
 *
 * What the demo showed (`MultiInstanceVerifier.shown`) is said, and not asked: in a round this
 * short whether two processes were at a table at one time, or a compaction had anything to put
 * together, is chance. The demo whole, which runs until it has shown each, is P11.9 c's.
 *
 * How much memory the processes took is said as well, with the least that the machine had.
 */
final class MultiInstanceDemoSpec
    extends AnyFunSuite
    with Matchers
    with SilverRunsSuite
    with GeneratedDeliveries {

  import MultiInstanceDemoSpec._

  // The lake and the landing zone that the suite reads are those that the processes run on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  // The ledger of each source is asked by the test, once its processes have ended.
  override protected def asksTheLedgerItself: Boolean = true

  /** The columns of a record of the generator, as Bronze has them: each a text. */
  private val BronzeColumns = Seq("id", Region, "customer", "amount", "placed_at", "note")

  /** A row of Silver: its key, and its values, typed. */
  private type Kept = (
      String,
      String,
      Option[String],
      Option[BigDecimal],
      Option[Instant],
      Option[String],
      Option[String]
  )

  /** What Silver is to have of a source: one row for each key of a record that parses. */
  private def expectedIn(deliveries: Seq[Delivery]): Vector[Kept] =
    deliveries
      .flatMap(_.files)
      .flatMap(_.records)
      .groupBy(record => (record("id"), record(Region)))
      .values
      .map { records =>
        val record = records.last
        (
          record("id"),
          record(Region),
          record.get("customer"),
          record.get("amount").map(BigDecimal(_)),
          record.get("placed_at").map(Instant.parse),
          record.get("note"),
          record.get(Added)
        )
      }
      .toVector
      .sortBy(kept => (kept._1, kept._2))

  private def silverOf(of: Source): Vector[Kept] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value && !col(EngineColumns.IsDeleted))
      .select("id", Region, "customer", "amount", "placed_at", "note", Added)
      .collect()
      .toVector
      .map { row =>
        (
          row.getString(0),
          row.getString(1),
          Option(row.getString(2)),
          Option(row.getAs[JavaDecimal](3)).map(BigDecimal(_)),
          Option(row.getAs[Timestamp](4)).map(_.toInstant),
          Option(row.getString(5)),
          Option(row.getString(6))
        )
      }
      .sortBy(kept => (kept._1, kept._2))

  test(
    "two sources of one table of Bronze and one of Silver, and a compactor, in three processes " +
      "at one time: the demo is as the verifier, the ledger and the generator say"
  ) {
    val demo = new DemoDeployment(
      files,
      (newSourceId(), newSourceId()),
      tables = newSourceId().value.split('.').last
    )
    val journal = Files.createDirectories(workDir.resolve("journal"))
    val launcher = new DemoLauncher(demo, journal, Heap, within = 3.minutes)
    val deliveries = Map(
      demo.shop.id -> Seq(deliver(91, Format.Csv, CsvMix, regions = demo.Regions)),
      demo.web.id -> Seq(deliver(92, Format.Json, JsonMix, regions = demo.Regions))
    )

    val memory = new MemorySampler().start()
    launcher.start(deliveries, every = Duration.Zero, rounds = Some(1))
    launcher.awaitRoles()
    launcher.stopAndDrain()
    memory.stop().foreach(took => info(took.toString))

    val invocations = launcher.invocations
    invocations.foreach { invocation =>
      info(
        s"${invocation.role}: the process ${invocation.pid} ended ${invocation.ending}, " +
          s"in ${java.time.Duration.between(invocation.launched, invocation.ended).toMillis} ms"
      )
    }
    launcher.launcherProblems shouldBe empty

    val facts = asSuperuser(
      MultiInstanceFacts.read(spark, lakeRoot, demo.sources, _, invocations, whole = true)
    )
    val violations = MultiInstanceVerifier.check(facts)
    withClue(violations.mkString("the verifier of the demo:\n  ", "\n  ", "\n")) {
      violations shouldBe empty
    }
    // What the reader read is not nothing: both tables, each with commits of both sources.
    facts.tables.map(_.name) should contain allOf (demo.bronzeTable, demo.silverTable)
    facts.runs.map(_.source).toSet shouldBe demo.sources.map(_.id).toSet

    demo.sources.foreach { of =>
      assertLedger(of)

      val left = launcher.deliveries(of)
      left should have size 1
      withClue(s"Bronze of ${of.id}: ") {
        written(of, BronzeColumns) shouldBe expected(BronzeColumns, left: _*)
      }
      withClue(s"the quarantine of Bronze of ${of.id}: ") {
        quarantinedOf(of).map { case (_, file, text) => (file, text) }.sorted shouldBe
          left.flatMap(_.files).flatMap(file => file.corrupt.map(file.name -> _)).sorted
      }
      withClue(s"Silver of ${of.id}: ")(silverOf(of) shouldBe expectedIn(left))
    }

    // Said, and not asked.
    val compactions = facts.runs.flatMap(_.compaction)
    info(
      s"${compactions.size} compactions, ${compactions.count(_.said.nonEmpty)} of which " +
        "committed"
    )
    MultiInstanceVerifier.shown(facts).toSeq.sortBy(_._1.toString).foreach { case (what, times) =>
      info(s"shown: $what, $times times")
    }
  }
}

object MultiInstanceDemoSpec {

  /** The heap of each process: three of them, beside the JVM of the tests. */
  val Heap = "512m"

  /**
   * A delivery of each source with a file of each kind that the generator makes: a column more
   * and one less, records that cannot be parsed, an empty file and one sent twice; of JSON, an
   * amount that is a text as well. Fewer records are set apart than the threshold of a source.
   */
  val CsvMix: Mix = Mix(files = 3, added = 1, missing = 1, corrupt = 2, empty = 1, repeated = 1)
  val JsonMix: Mix = CsvMix.copy(retyped = 1)
}
