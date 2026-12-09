package lakehouse.ingestion.it.ingestion

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.CommitMetadata
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The commits that change the table of a batch of Bronze for it, and not its rows, as the batch
 * records them when it is committed (`ingestion_batch.table_changes`, discovery §17, P11.4),
 * through `IngestionService` on real tables: type widening and change data turned on, by the run
 * that writes the batch; by a run that died after one of them, which the run that finishes the
 * batch finds in the log; and by a run that wrote the rows too, whose batch the next run rolls
 * forward.
 *
 * Each test ends with the ledger of the source.
 */
final class TableChangesSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with IngestionSuite {

  /** The setting of a session that says what every commit of it says of itself. */
  private val SaidByCommits = "spark.databricks.delta.commitInfo.userMetadata"

  /** A source of Parquet whose policy widens a type. */
  private def widening(): Source =
    fileSource(format = "parquet", schema = Some("on_type_change: widen"))

  /** A file of Parquet of a source of one column `id`, of a type, changed an hour ago. */
  private def dropIds(of: Source, name: String, id: Long, as: String): Unit = {
    val rows: DataFrame = spark.sql(s"SELECT CAST($id AS $as) AS id")
    val written = Files.createTempDirectory("parquet-")
    rows.coalesce(1).write.mode("overwrite").parquet(written.toString)
    val part = Files.list(written).filter(_.toString.endsWith(".parquet")).findFirst().get
    val target = directoryOf(of).resolve(name)
    Files.copy(part, target)
    Files.setLastModifiedTime(target, FileTime.from(anHourAgo)): Unit
  }

  /** The same source of CSV, given a table of Silver, as an operator changes its configuration. */
  private def withSilver(of: Source): Source =
    Source
      .load(
        s"${of.id}.yaml",
        s"""id: ${of.id}
           |connector: { type: file, path: ${of.id.value.replace('.', '_')}, format: csv }
           |load: { mode: new_files }
           |keys: [id]
           |targets:
           |  bronze: { table: ${of.targets.bronze.table.value} }
           |  silver: { table: silver/${of.id.value.replace('.', '/')} }
           |""".stripMargin
      )
      .value
      .value

  /** What the commit of a version of the table of Bronze of a source says of itself. */
  private def saidAt(of: Source, version: Long): Option[String] =
    DeltaLog
      .forTable(spark, bronze(of).uri)
      .getChanges(version)
      .next()
      ._2
      .collectFirst { case info: CommitInfo => info.userMetadata }
      .flatten

  private def changed(of: Source, version: Long, change: TableChange) =
    BatchTableChange(of.targets.bronze.table, version, change)

  /** Hooks that make a run die once the rows of its write were shaped `times` times. */
  private def diesAtShape(times: Int): FaultHooks = new FaultHooks {
    private var shapes = 0
    override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
    override def afterShape(batch: PlannedBatch): Unit = {
      shapes += 1
      if (shapes == times) throw new Died
    }
  }

  test("a batch that widens a column records the commit that turned type widening on for it") {
    val orders = widening()
    dropIds(orders, "a.parquet", 1, "INT")
    val first = ingested(launch(orders))
    batchOf(first.batch).tableChanges shouldBe None

    dropIds(orders, "b.parquet", 9000000000L, "BIGINT")
    val second = ingested(launch(orders))
    // Version 1 turned it on, for the batch; version 2 is its rows.
    second.outputs.map(_.version) shouldBe Seq(Some(2L))
    batchOf(second.batch).tableChanges shouldBe
      Some(Vector(changed(orders, 1L, TableChange.TypeWidening)))
    saidAt(orders, 1L).flatMap(CommitMetadata.runOf) shouldBe Some(second.run)

    // The batch after it changes nothing of the table, and records nothing: the commit is before
    // the rows of the batch before it.
    dropIds(orders, "c.parquet", 3, "BIGINT")
    batchOf(ingested(launch(orders)).batch).tableChanges shouldBe None
    assertLedger(orders)
  }

  test("a batch that turns change data on, for a layer that follows the table, records it") {
    val alone = fileSource()
    drop(alone, "a.csv", "id,amount\n1,10\n")
    ingested(launch(alone))

    // The source is given a table of Silver: its next batch of Bronze turns change data on.
    val followed = withSilver(alone)
    drop(followed, "b.csv", "id,amount\n2,20\n")
    val second = ingested(launch(followed))

    second.outputs.map(_.version) shouldBe Seq(Some(2L))
    batchOf(second.batch).tableChanges shouldBe
      Some(Vector(changed(followed, 1L, TableChange.ChangeData)))
    assertLedger(followed, alone)
  }

  test("a run that died after it turned type widening on leaves it to the next to record") {
    val orders = widening()
    dropIds(orders, "a.parquet", 1, "INT")
    ingested(launch(orders))
    dropIds(orders, "b.parquet", 9000000000L, "BIGINT")

    // Its rows shaped once, before type widening was turned on, and once after: it dies there.
    intercept[Died](launch(orders, service(diesAtShape(times = 2))))
    val planned = batchOf(batchId(orders, 2))
    planned.status shouldBe BatchStatus.Planned
    tableVersion(orders) shouldBe 1L
    saidAt(orders, 1L).flatMap(CommitMetadata.runOf) shouldBe Some(planned.plannedBy)

    // The next run finds type widening on, turns nothing on, writes the rows, and records the
    // commit of the run that died.
    expire(orders)
    val finished = ingested(launch(orders))
    finished.batch shouldBe batchId(orders, 2)
    finished.run should not be planned.plannedBy
    finished.outputs.map(_.version) shouldBe Seq(Some(2L))
    batchOf(finished.batch).tableChanges shouldBe
      Some(Vector(changed(orders, 1L, TableChange.TypeWidening)))
    assertLedger(orders)
  }

  test("a run that died after it turned change data on leaves it to the next to record") {
    val alone = fileSource()
    drop(alone, "a.csv", "id,amount\n1,10\n")
    ingested(launch(alone))
    val followed = withSilver(alone)
    drop(followed, "b.csv", "id,amount\n2,20\n")

    intercept[Died](launch(followed, service(diesAtShape(times = 2))))
    val planned = batchOf(batchId(followed, 2))
    tableVersion(followed) shouldBe 1L
    saidAt(followed, 1L).flatMap(CommitMetadata.runOf) shouldBe Some(planned.plannedBy)

    expire(followed)
    val finished = ingested(launch(followed))
    finished.batch shouldBe batchId(followed, 2)
    finished.outputs.map(_.version) shouldBe Seq(Some(2L))
    batchOf(finished.batch).tableChanges shouldBe
      Some(Vector(changed(followed, 1L, TableChange.ChangeData)))
    assertLedger(followed, alone)
  }

  test("the first batch of a source in a table whose log was cleaned up records its change") {
    // A table of Bronze that another source has written for a long time.
    val shared = s"bronze/shared/${newSourceId().value.replace('.', '_')}"
    val old = fileSource(table = Some(shared))
    (1 to 3).foreach { n =>
      drop(old, s"$n.csv", s"id,amount\n$n,10\n")
      ingested(launch(old))
    }
    // Forty days pass, and a checkpoint cleans the log up: it keeps the last commit alone.
    val log = Paths.get(URI.create(bronze(old).uri)).resolve("_delta_log")
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    (0L to 2L).foreach(version =>
      Files.setLastModifiedTime(log.resolve(f"$version%020d.json"), fortyDaysAgo)
    )
    val table = DeltaLog.forTable(spark, bronze(old).uri)
    table.checkpoint(table.update())
    (0L to 2L).filter(version => Files.exists(log.resolve(f"$version%020d.json"))) shouldBe
      Seq(2L)
    DeltaLog.clearCache()

    // A new source of the table, with a table of Silver: its first batch turns change data on,
    // and the log is read after the version that the table had when the batch was planned.
    val newcomer = withSilver(fileSource(table = Some(shared)))
    drop(newcomer, "a.csv", "id,amount\n9,90\n")
    val first = ingested(launch(newcomer))
    first.outputs.map(_.version) shouldBe Seq(Some(4L))
    batchOf(first.batch).plannedAtVersion shouldBe Some(2L)
    batchOf(first.batch).tableChanges shouldBe
      Some(Vector(changed(newcomer, 3L, TableChange.ChangeData)))
  }

  test("a commit that says it changed the table for a batch before its plan is not taken for it") {
    val orders = widening()
    dropIds(orders, "a.parquet", 1, "INT")
    val first = ingested(launch(orders))
    // Its table was not there when it was planned.
    batchOf(first.batch).plannedAtVersion shouldBe None

    // A commit of another writer, which says what a commit of the engine for the next batch says,
    // before that batch is planned: it changes a property of the table that the engine has
    // nothing to do with.
    val forged =
      CommitMetadata(
        RunId.generate(),
        orders.id,
        batchId(orders, 2),
        tableChange = Some(TableChange.TypeWidening)
      ).text
    spark.conf.set(SaidByCommits, forged)
    try
      spark
        .sql(s"ALTER TABLE delta.`${bronze(orders).uri}` SET TBLPROPERTIES ('note' = 'by hand')")
        .collect(): Unit
    finally spark.conf.unset(SaidByCommits)
    tableVersion(orders) shouldBe 1L

    // The next batch is planned at that version, turns type widening on and writes its rows:
    // what it records is the commit that it made, and not the one before its plan.
    dropIds(orders, "b.parquet", 9000000000L, "BIGINT")
    val second = ingested(launch(orders))
    second.batch shouldBe batchId(orders, 2)
    batchOf(second.batch).plannedAtVersion shouldBe Some(1L)
    second.outputs.map(_.version) shouldBe Seq(Some(3L))
    saidAt(orders, 1L) shouldBe Some(forged)
    batchOf(second.batch).tableChanges shouldBe
      Some(Vector(changed(orders, 2L, TableChange.TypeWidening)))
    assertLedger(orders)
  }

  test("a batch rolled forward records the commits that changed its table before its rows") {
    val orders = widening()
    dropIds(orders, "a.parquet", 1, "INT")
    ingested(launch(orders))
    dropIds(orders, "b.parquet", 9000000000L, "BIGINT")

    // The rows are written, after the commit that turned type widening on, and the run dies.
    intercept[Died](
      launch(orders, service(hookAt(FaultPoint.AfterBronzeCommit)(_ => throw new Died)))
    )
    tableVersion(orders) shouldBe 2L

    expire(orders)
    launch(orders) match {
      case rolled: Outcome.RolledForward => rolled.batch shouldBe batchId(orders, 2)
      case other => fail(s"the batch was not rolled forward: $other")
    }
    batchOf(batchId(orders, 2)).tableChanges shouldBe
      Some(Vector(changed(orders, 1L, TableChange.TypeWidening)))
    assertLedger(orders)
  }
}
