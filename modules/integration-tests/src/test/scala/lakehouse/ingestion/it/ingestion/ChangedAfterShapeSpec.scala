package lakehouse.ingestion.it.ingestion

import java.nio.file.Path

import scala.concurrent.duration._

import io.delta.tables.DeltaTable
import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{RootUri, Source}
import lakehouse.ingestion.core.control.{
  BatchRecord,
  BatchStatus,
  FailureClass,
  RunRecord,
  RunStatus
}
import lakehouse.ingestion.engine.delta.{CommitMetadata, SchemaChange}
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import lakehouse.ingestion.logstore.TableIdentity
import lakehouse.ingestion.logstore.coordination.{CommitEntry, PostgresCoordinationStore}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A write held after it has shaped its rows, in a process of its own, while another source of
 * its table changes the table, and then let go (discovery §17, P9.10; ADR-0026): two Spark
 * sessions and two LogStores, with nothing in common but the coordination database, as two
 * nodes of a deployment have.
 *
 * The held run is the command `run`, under the launcher of the tests (`HeldMain`), which holds
 * its first write once its rows are shaped against the table and before its transaction starts,
 * and says so. The other source then ingests a batch to the same table, from the JVM of the
 * test, whole, and the held run is let go. Its transaction reads the table as the other left it,
 * so Delta finds nothing to refuse in it: what refuses its commit is the LogStore, for the base
 * that it names. Which of the two commits first is the test's, and not the timing's.
 *
 * The other source made the table before, with the columns that both have: the window is that
 * of a write to a table that is there.
 */
final class ChangedAfterShapeSpec extends AnyFunSuite with Matchers with IngestionSuite {

  import ChangedAfterShapeSpec._

  // The lake and the landing zone that the suite writes are those that the process runs on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  private lazy val registry = new PostgresCoordinationStore(coordination)
  private lazy val localFs = FileSystem.getLocal(new Configuration())

  override def afterAll(): Unit =
    try registry.close()
    finally super.afterAll()

  /**
   * Two sources of one table, the table made by the other with the columns that both have, and
   * a file left for the first batch of the held one.
   *
   * @param schema the section `schema` of the held source, within its braces; the defaults,
   *   unless said
   */
  private def madeByTheOther(schema: Option[String] = None): (Source, Source) = {
    val table = Some(s"bronze/changed_after_shape/${newSourceId().value.split('.').last}")
    val held = files.fileSource(newSourceId(), table = table, schema = schema)
    val other = files.fileSource(newSourceId(), table = table)
    bronze(held) shouldBe bronze(other)

    drop(other, "a.csv", "id,amount\n1,10\n"): Unit
    ingested(launch(other)).outputs shouldBe Seq(inBronze(other, 1))
    files.drop(held, "a.csv", "id,amount\n2,20\n"): Unit
    (held, other)
  }

  /**
   * Starts a run of `held` in a process of its own, holds it once its write has shaped its rows,
   * has `other` ingest `text` to the table meanwhile, and lets the held run go.
   *
   * @return how the process ended, the run that it held, and the version of the table that it
   *   shaped its rows against
   */
  private def changedUnder(
      held: Source,
      other: Source,
      text: String
  ): (CommandProcess.Ended, RunRecord, Long) = {
    val process = CommandProcess.start(
      Seq("--hold-after-shape", "--") ++ files.arguments(held),
      files.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(s"${HeldMain.heldAfterShape} ${batchId(held, 1)}", HoldWithin)

    // Held in the middle of its batch: running, its lease held, its batch planned, and none of
    // its rows in the table.
    val run = holderOf(held).value
    runOf(run).status shouldBe RunStatus.Running
    batchOf(batchId(held, 1)).status shouldBe BatchStatus.Planned
    delta.committedAt(bronze(held), batchId(held, 1)) shouldBe None
    val shapedAt = tableVersion(held)

    drop(other, "b.csv", text): Unit
    ingested(launch(other)).outputs shouldBe Seq(inBronze(other, 2))
    rowsAt(other, 2) should be > shapedAt

    process.letGo()
    (process.await(), runOf(run), shapedAt)
  }

  /** The entry of a version of the table of `of` in the coordination database. */
  private def entry(of: Source, version: Long): CommitEntry =
    registry.entry(TableIdentity.of(new HadoopPath(bronze(of).uri), localFs), version).value

  /** What the commit of a version of the table of `of` says of itself. */
  private def says(of: Source, version: Long): String =
    DeltaTable
      .forPath(spark, bronze(of).uri)
      .history()
      .where(col("version") === version)
      .select("userMetadata")
      .head()
      .getString(0)

  /** The version of the table of `of` at which a batch says its rows are. */
  private def versionIn(of: Source, batch: BatchRecord): Long =
    batch.outputs.value.find(_.table == of.targets.bronze.table).value.version.value

  /** The rows of the table, by their id, with what they have in `column`, if the table has it. */
  private def rowsIn(of: Source, column: String): Seq[Row] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select(col("id"), col(column))
      .orderBy("id")
      .collect()
      .toSeq

  test("under fail, a column that another source adds after the shape fails the run in 4") {
    val (held, other) = madeByTheOther(Some("on_missing_column: fail"))
    val (ended, run, _) = changedUnder(held, other, AddsANote)

    // Delta would have taken the rows without the column. The LogStore refused their commit for
    // its base, and the rows, shaped again against the table as the other left it, are refused
    // by the policy of their source: for good, with the batch planned and nothing written.
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Permanent)
    ended.log should include(
      s"the column note of the table is not in the file ${files.directoryOf(held.id).getFileName}/a.csv"
    )
    ended.log should include("schema.on_missing_column: fail")
    run.status shouldBe RunStatus.Failed
    run.failure.value.failure shouldBe FailureClass.Permanent
    batchOf(batchId(held, 1)).status shouldBe BatchStatus.Planned
    tableVersion(held) shouldBe rowsAt(other, 2)
    rowsIn(held, "note") shouldBe Seq(Row("1", null), Row("r1", "a note"))

    assertLedger(held)
    assertLedger(other)
  }

  test("under null, the commit of the held run says the column that another adds after its shape") {
    val (held, other) = madeByTheOther()
    val (ended, run, _) = changedUnder(held, other, AddsANote)

    // Shaped again against the table as the other left it, once: a conflict, and a commit that
    // says the column that its rows lack, which it names as its base.
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    run.status shouldBe RunStatus.Succeeded
    run.counts.writeConflicts shouldBe Some(1)
    val batch = batchOf(batchId(held, 1))
    batch.status shouldBe BatchStatus.Committed
    batch.committedBy shouldBe Some(run.start.id)
    val theOthers = rowsAt(other, 2)
    versionIn(held, batch) shouldBe theOthers + 1
    says(held, theOthers + 1) shouldBe CommitMetadata(
      run.start.id,
      held.id,
      batch.id,
      SchemaChange.Unchanged.copy(missing = Vector("note")),
      state = Some(saidAfter(held, batch.id))
    ).text
    entry(held, theOthers).changesMetadata shouldBe Some(true)
    entry(held, theOthers + 1).basedOn shouldBe Some(theOthers)
    rowsIn(held, "note") shouldBe Seq(Row("1", null), Row("2", null), Row("r1", "a note"))

    assertLedger(held)
    assertLedger(other)
  }

  test("an append of another source after the shape costs the held run nothing") {
    val (held, other) = madeByTheOther()
    val (ended, run, shapedAt) = changedUnder(held, other, "id,amount\nr1,5\n")

    // The other's commit has no line of a change: the commit of the held run, on the base that
    // it shaped its rows against, is taken at once.
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    run.status shouldBe RunStatus.Succeeded
    run.counts.writeConflicts shouldBe Some(0)
    val batch = batchOf(batchId(held, 1))
    batch.committedBy shouldBe Some(run.start.id)
    val theOthers = rowsAt(other, 2)
    versionIn(held, batch) shouldBe theOthers + 1
    says(held, theOthers + 1) shouldBe
      CommitMetadata(run.start.id, held.id, batch.id, state = Some(saidAfter(held, batch.id))).text
    entry(held, theOthers).changesMetadata shouldBe Some(false)
    entry(held, theOthers + 1).basedOn shouldBe Some(shapedAt)
    rowsIn(held, "amount") shouldBe Seq(Row("1", "10"), Row("2", "20"), Row("r1", "5"))

    assertLedger(held)
    assertLedger(other)
  }
}

object ChangedAfterShapeSpec {

  /** A heap for the held process, beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long the process is given to shape its rows: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes

  /** A file of the other source with a column that the table does not have yet. */
  private val AddsANote = "id,amount,note\nr1,5,a note\n"
}
