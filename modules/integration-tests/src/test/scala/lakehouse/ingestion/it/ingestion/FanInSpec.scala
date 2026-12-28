package lakehouse.ingestion.it.ingestion

import java.nio.file.Path
import java.util.Locale

import scala.annotation.tailrec

import io.delta.tables.DeltaTable
import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{EngineColumns, RootUri, Source}
import lakehouse.ingestion.core.control.{
  BatchRecord,
  BatchStatus,
  RunRecord,
  RunStatus,
  TableChange
}
import lakehouse.ingestion.engine.delta.{CommitMetadata, SchemaChange}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.FileGenerator._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles}
import org.apache.spark.sql.types.StructField
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Two sources that write one table of Bronze at the same time, each in a process of its own
 * (discovery §6.2, the second type of concurrency; ADR-0010): the command `run`, twice at once,
 * as an orchestrator that triggers two sources starts it.
 *
 * Nothing is done to make one process meet the other at a commit, and nothing here depends on
 * which gets there first: a table made by two writers at one moment, with one held at its
 * commit, is `BronzeWriterSpec`'s, and the commits of several processes at one version are the
 * stress runs'. What is asked is what holds however the two interleave: every row of each
 * source is in the table once, the log has a commit for each batch and no other, each batch
 * records the version that the log has under its name, and each source has a quarantine of its
 * own.
 *
 * '''The two runs of a round are to have been running at one time''', by the clock of the
 * control plane: with one run after the other this would show nothing. Two processes that are
 * started together are not promised to be, on a machine that is busy with something else. So a
 * round whose runs were not is made again, up to three times, and the test fails only if none
 * of the three had them at one time. A round that is made again is still held to everything
 * else: its rows are in the table, once.
 *
 * The files are `FileGenerator`'s, and so is what the table is to have. One source is of CSV and
 * the other of JSON, with the same columns; in a round of the second test each adds columns at
 * once, one that both add and one of its own, under the default policy (`add`, and `null` for
 * what a batch lacks; ADR-0025). What each commit says it changed of the table is held to the log
 * itself: exact against the version before it, whichever of the two wrote that one, so that a
 * write shaped against a table that the other changed under it says what it changed of the table
 * that it committed on (ADR-0026), and not of the one that it first read.
 */
final class FanInSpec extends AnyFunSuite with Matchers with GeneratedDeliveries {

  import FanInSpec._

  // The lake and the landing zone that the suite reads are those that the processes run on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  /** Two sources of one table, with nothing left for either yet. */
  private def newFanIn(): FanIn = {
    val table = Some(s"bronze/fan_in/${newSourceId().value.split('.').last}")
    val shop = files.fileSource(newSourceId(), Some("0.5"), format = "csv", table = table)
    val web = files.fileSource(newSourceId(), Some("0.5"), format = "json", table = table)
    bronze(shop) shouldBe bronze(web)
    FanIn(shop, web, Vector.empty, Vector.empty)
  }

  /**
   * One round: a delivery is left for each source, and a run of each is started, both before
   * either is awaited. Both are to end in 0, having committed their batch.
   *
   * @param adds what the files with columns more of each source add in the round, if they are to
   *   have any; none, unless said
   * @return the two sources with what they have by now, and whether the two runs were running
   *   at one time
   */
  private def round(before: FanIn, adds: Option[Adds]): (FanIn, Boolean) = {
    val number = before.rounds + 1
    // The first delivery of each has files with every column: either may be the one that
    // makes the table.
    val ofShop =
      if (number == 1) Mix(files = 3, corrupt = 2, empty = 1, repeated = 1)
      else if (adds.isDefined) Mix(files = 1, added = 2, corrupt = 1)
      else Mix(files = 2, corrupt = 1)
    val ofWeb =
      if (number == 1) Mix(files = 3, missing = 1, corrupt = 2, empty = 1)
      else if (adds.isDefined) Mix(files = 1, added = 2, corrupt = 1, repeated = 1)
      else Mix(files = 2, corrupt = 1, repeated = 1)
    val after = before.copy(
      ofShop = before.ofShop :+
        deliver(41, Format.Csv, ofShop, number, adds = adds.fold(Seq(Added))(_.shop)),
      ofWeb = before.ofWeb :+
        deliver(42, Format.Json, ofWeb, number, adds = adds.fold(Seq(Added))(_.web))
    )
    leave(after.shop, after.ofShop.last)
    leave(after.web, after.ofWeb.last)

    val ended = Seq(after.shop, after.web)
      .map(of => CommandProcess.start(files.arguments(of), files.newLog(), Heap))
      .map(_.await())

    ended.foreach(process => withClue(process.log)(process.exit shouldBe Main.Exit.Ok))
    val one = committer(batch(after.shop, number.toLong))
    val other = committer(batch(after.web, number.toLong))
    Seq(one, other).foreach(_.status shouldBe RunStatus.Succeeded)
    val together = one.startedAt.isBefore(other.finishedAt.value) &&
      other.startedAt.isBefore(one.finishedAt.value)
    // Said, and not asked: whether the two met at a commit is not this test's to decide.
    Seq("CSV" -> one, "JSON" -> other).foreach { case (source, run) =>
      info(
        s"round $number, the source of $source: ${run.counts.writeConflicts.value} write " +
          s"conflicts, ${run.counts.commitContention.value} commits that met another" +
          (if (together) "" else "; the two runs were not running at one time")
      )
    }
    (after, together)
  }

  /**
   * A round in which both sources make their table, with the two runs at one time. A table is
   * made once, so each try is of two sources of their own, and of a table of their own.
   */
  @tailrec
  private def made(tries: Int = Tries): FanIn = {
    val (fanIn, together) = round(newFanIn(), adds = None)
    asWritten(fanIn)
    if (together) fanIn
    else if (tries > 1) made(tries - 1)
    else fail(s"in none of $Tries rounds were the two runs that make a table running at one time")
  }

  /**
   * A round more of two sources whose table is there, with the two runs at one time. A round
   * whose runs were not is made again with the same columns more, which the table has by then.
   */
  @tailrec
  private def appended(before: FanIn, adds: Option[Adds] = None, tries: Int = Tries): FanIn = {
    val (after, together) = round(before, adds)
    if (together) after
    else if (tries > 1) appended(after, adds, tries - 1)
    else
      fail(s"in none of $Tries rounds were the two runs that append to a table running at one time")
  }

  private def batch(of: Source, seq: Long): BatchRecord = batchOf(batchId(of, seq))

  /** The run that committed a batch. */
  private def committer(batch: BatchRecord): RunRecord = runOf(batch.committedBy.value)

  /** The version of the table of Bronze of a source at which a batch says its rows are. */
  private def versionIn(of: Source, batch: BatchRecord): Long =
    batch.outputs.value.find(_.table == of.targets.bronze.table).value.version.value

  private def runsOf(of: Source): Seq[String] = asSuperuser { c =>
    query(
      c,
      "SELECT status FROM control.ingestion_run WHERE source_id = ? ORDER BY started_at",
      of.id.value
    ).map(_.head)
  }

  /** The columns of the table of a source that are its sources', at a version of its log. */
  private def columnsAt(of: Source, version: Long): Vector[StructField] =
    spark.read
      .format("delta")
      .option("versionAsOf", version)
      .load(bronze(of).uri)
      .schema
      .fields
      .toVector
      .filterNot(field => EngineColumns.All.contains(field.name))

  private def keyOf(name: String): String = name.toLowerCase(Locale.ROOT)

  /**
   * What the commit at `version` is to say that it changed of the table, by the log and the
   * generator alone: the columns that the table has at it and did not have at the version before,
   * in the order of the table; and the columns of the table at the version before that the
   * delivery of the batch has in none of its files, in that order. The commit that made the table
   * says nothing.
   */
  private def changeAt(of: Source, version: Long, delivery: Delivery): SchemaChange =
    if (version == 0) SchemaChange.Unchanged
    else {
      val before = columnsAt(of, version - 1)
      val had = before.map(field => keyOf(field.name)).toSet
      val read = delivery.columns.map(keyOf).toSet
      SchemaChange.Unchanged.copy(
        added = columnsAt(of, version).filterNot(field => had(keyOf(field.name))),
        missing = before.map(_.name).filterNot(name => read(keyOf(name)))
      )
    }

  /** What holds of two sources of one table after their rounds, however their runs interleaved. */
  private def asWritten(fanIn: FanIn): Unit = {
    import fanIn._

    // Every row of each source, once, as its files have it, under every column that a file of
    // either has; and no other row.
    val columns = (ofShop ++ ofWeb).flatMap(_.columns).distinct
    columnsAt(shop, tableVersion(shop)).map(_.name).toSet shouldBe columns.toSet
    written(shop, columns) shouldBe expected(columns, ofShop: _*)
    written(web, columns) shouldBe expected(columns, ofWeb: _*)
    spark.read.format("delta").load(bronze(shop).uri).count() shouldBe
      (ofShop ++ ofWeb).map(_.parsed).sum

    // The log has one commit for the rows of each batch, after the one that made the table for
    // the first of them (ADR-0037 §4), and no other; and each batch records the version that
    // the log has under its name.
    val batches =
      for (of <- Seq(shop, web); seq <- 1L to rounds.toLong) yield of -> batch(of, seq)
    batches.foreach(_._2.status shouldBe BatchStatus.Committed)
    val history = DeltaTable
      .forPath(spark, bronze(shop).uri)
      .history()
      .select("version", "userMetadata")
      .collect()
      .map(row => row.getLong(0) -> row.getString(1))
      .toMap
    val ofRows = batches.map { case (of, batch) => versionIn(of, batch) }.toSet
    ofRows should have size batches.size.toLong
    history.keySet -- ofRows shouldBe Set(0L)
    history(0L) should include(TableChange.Made.name)
    // Each commit says what it changed of the table as the commit before it left it.
    batches.foreach { case (of, batch) =>
      val version = versionIn(of, batch)
      val delivery = (if (of == shop) ofShop else ofWeb) (batch.id.seq.value.toInt - 1)
      withClue(s"version $version, ${of.id} batch ${batch.id.seq.value}: ") {
        history(version) shouldBe CommitMetadata(
          batch.committedBy.value,
          of.id,
          batch.id,
          changeAt(of, version, delivery)
        ).text
      }
    }

    // The records that cannot be parsed are in the quarantine of their own source.
    def setApartOf(deliveries: Vector[Delivery]): Seq[(Long, String, String)] =
      deliveries.zipWithIndex.flatMap { case (delivery, i) => setApart(i + 1L, delivery) }.sorted
    quarantine(shop) should not be quarantine(web)
    quarantinedOf(shop) shouldBe setApartOf(ofShop)
    quarantinedOf(web) shouldBe setApartOf(ofWeb)

    // And nothing ran but one run of each source in each round.
    runsOf(shop) shouldBe Seq.fill(rounds)("SUCCEEDED")
    runsOf(web) shouldBe Seq.fill(rounds)("SUCCEEDED")
    assertLedger(shop)
    assertLedger(web)
  }

  test("two sources, in two processes at once, write one table: every row of each is there once") {
    // In the first round the table is not there, and both runs are to make it; in the second
    // it is, and both append to it.
    val both = appended(made())

    both.rounds should be >= 2
    asWritten(both)
  }

  test(
    "two sources, in two processes at once, add columns to one table: each commit says its own"
  ) {
    // In the second round each adds a column that the other adds as well, and one of its own; in
    // the third neither has any of them, and each batch lacks the three.
    val drifted =
      appended(made(), Some(Adds(shop = Seq(Added, "store"), web = Seq(Added, "device"))))
    val both = appended(drifted)

    both.rounds should be >= 3
    asWritten(both)
    columnsAt(both.shop, tableVersion(both.shop)).map(_.name).toSet shouldBe
      (Columns ++ Seq(Added, "store", "device")).toSet
  }
}

object FanInSpec {

  /** A heap as the writers of the stress runs have: two processes, beside the JVM of the tests. */
  private val Heap = "512m"

  /** How many times a round is made before the test says that two runs were never at one time. */
  private val Tries = 3

  /** The columns that the files with columns more of each source have, after the others. */
  final private case class Adds(shop: Seq[String], web: Seq[String])

  /**
   * Two sources of one table of Bronze, and the deliveries that each was left, one for each
   * round.
   */
  final private case class FanIn(
      shop: Source,
      web: Source,
      ofShop: Vector[Delivery],
      ofWeb: Vector[Delivery]
  ) {
    def rounds: Int = ofShop.size
  }
}
