package lakehouse.ingestion.it.ingestion

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.{CommitMetadata, TableShape}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo}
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

  /**
   * What the first batch of a table records: the commit that made it, with the feature of the
   * state of its sequences, before anything else of the batch (ADR-0037 §4).
   */
  private def made(of: Source) = Some(Vector(changed(of, 0L, TableChange.Made)))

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
    batchOf(first.batch).tableChanges shouldBe made(orders)

    dropIds(orders, "b.parquet", 9000000000L, "BIGINT")
    val second = ingested(launch(orders))
    // The commit before that of its rows turned it on, for the batch.
    second.outputs shouldBe Seq(inBronze(orders, 2))
    val turnedOn = rowsAt(orders, 2) - 1
    turnedOn should be > rowsAt(orders, 1)
    batchOf(second.batch).tableChanges shouldBe
      Some(Vector(changed(orders, turnedOn, TableChange.TypeWidening)))
    saidAt(orders, turnedOn).flatMap(CommitMetadata.runOf) shouldBe Some(second.run)

    // The batch after it changes nothing of the table, and records nothing: the commit is before
    // the rows of the batch before it.
    dropIds(orders, "c.parquet", 3, "BIGINT")
    batchOf(ingested(launch(orders)).batch).tableChanges shouldBe None
    assertLedger(orders)
  }

  /** The columns that the table of Bronze of a source says it keeps statistics of. */
  private def statisticsOf(of: Source): Option[Seq[String]] =
    TableShape
      .statisticsIn(DeltaLog.forTable(spark, bronze(of).uri).update().metadata.configuration)
      .map(_.flatMap(TableShape.statisticsPath))

  test("a table of Bronze says the columns of its source, and a batch records what it adds") {
    // ADR-0035: made saying the columns of the engine, and no column of the source, which has
    // no key: no value of a row is in the log of the table.
    val alone = fileSource()
    drop(alone, "a.csv", "id,amount\n1,10\n")
    val first = ingested(launch(alone))
    batchOf(first.batch).tableChanges shouldBe made(alone)
    val ofTheEngine = statisticsOf(alone).value
    ofTheEngine should contain allOf ("_run_id", "_batch_seq", "_source_id", "_source_file")
    ofTheEngine should contain noneOf ("id", "amount", "_rescued_data")

    // The source is given a key, and says a column that is of no person: the table is told
    // both, in a commit of its own before the rows, which the batch records.
    val keyed = Source
      .load(
        s"${alone.id}.yaml",
        s"""id: ${alone.id}
           |connector: { type: file, path: ${alone.id.value.replace('.', '_')}, format: csv }
           |load: { mode: new_files }
           |keys: [id]
           |columns:
           |  amount: { statistics: true }
           |targets:
           |  bronze: { table: ${alone.targets.bronze.table.value} }
           |""".stripMargin
      )
      .value
      .value
    drop(keyed, "b.csv", "id,amount\n2,20\n")
    val second = ingested(launch(keyed))
    second.outputs shouldBe Seq(inBronze(keyed, 2))
    val told = rowsAt(keyed, 2) - 1
    told should be > rowsAt(keyed, 1)
    batchOf(second.batch).tableChanges shouldBe
      Some(Vector(changed(keyed, told, TableChange.Statistics)))
    saidAt(keyed, told).flatMap(CommitMetadata.runOf) shouldBe Some(second.run)
    statisticsOf(keyed).value shouldBe ofTheEngine ++ Seq("id", "amount")

    // The batch after it finds the table saying them, and records nothing.
    drop(keyed, "c.csv", "id,amount\n3,30\n")
    val third = ingested(launch(keyed))
    third.outputs shouldBe Seq(inBronze(keyed, 3))
    batchOf(third.batch).tableChanges shouldBe None
    assertLedger(keyed, alone)
  }

  test("a column that its source comes to say is of a person loses its statistics, in a commit") {
    def orders(columns: String, id: String = newSourceId().value): Source = Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: file, path: ${id.replace('.', '_')}, format: csv }
           |load: { mode: new_files }
           |keys: [id]
           |columns:
           |$columns
           |targets:
           |  bronze: { table: bronze/${id.replace('.', '/')} }
           |""".stripMargin
      )
      .value
      .value
    val plain = orders("  amount: { statistics: true }\n  city: { statistics: true }")
    Files.createDirectories(directoryOf(plain))
    drop(plain, "a.csv", "id,amount,city\n1,10,Soria\n")
    ingested(launch(plain))
    val said = statisticsOf(plain).value
    said should contain allOf ("id", "amount", "city")

    // Its key is of a person, the source says now, and so is one of the columns that it had
    // statistics of: the table says neither from here on, in a commit of its own before the
    // rows, which the batch records. What it says of the other stays.
    val personal = orders(
      "  id: { pii: customer_number }\n  amount: { pii: salary }\n  city: { statistics: true }",
      plain.id.value
    )
    drop(personal, "b.csv", "id,amount,city\n2,20,Teruel\n")
    val second = ingested(launch(personal))
    statisticsOf(personal).value shouldBe said.filterNot(Set("id", "amount"))
    second.outputs shouldBe Seq(inBronze(personal, 2))
    val told = rowsAt(personal, 2) - 1
    told should be > rowsAt(personal, 1)
    batchOf(second.batch).tableChanges shouldBe
      Some(Vector(changed(personal, told, TableChange.Statistics)))
    saidAt(personal, told).flatMap(CommitMetadata.runOf) shouldBe Some(second.run)
    // The file that the batch wrote has no least or greatest value of either in the log.
    val added = DeltaLog
      .forTable(spark, bronze(personal).uri)
      .getChanges(told + 1)
      .next()
      ._2
      .collect { case add: AddFile => add.stats }
    added should have size 1
    added.head should (include("city") and not include "\"id\"" and not include "amount")

    // The batch after it finds the table saying what it is to say, and records nothing.
    drop(personal, "c.csv", "id,amount,city\n3,30,Cuenca\n")
    batchOf(ingested(launch(personal)).batch).tableChanges shouldBe None
    assertLedger(personal)
  }

  test("a run that died after it told its table the columns leaves it to the next to record") {
    val orders = fileSource()
    drop(orders, "a.csv", "id,amount\n1,10\n")
    ingested(launch(orders))
    // As a table of before the engine said any: it says none.
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(orders).uri}` " +
          s"UNSET TBLPROPERTIES ('${TableShape.StatisticsProperty}')"
      )
      .collect()
    statisticsOf(orders) shouldBe None

    // Its rows shaped once, before the table was told, and once after: it dies there.
    drop(orders, "b.csv", "id,amount\n2,20\n")
    intercept[Died](launch(orders, service(diesAtShape(times = 2))))
    val planned = batchOf(batchId(orders, 2))
    planned.status shouldBe BatchStatus.Planned
    val told = tableVersion(orders)
    saidAt(orders, told).flatMap(CommitMetadata.runOf) shouldBe Some(planned.plannedBy)
    statisticsOf(orders).value should contain("_source_id")

    // The next finds the table saying its columns, writes the rows, and records the commit of
    // the run that died.
    expire(orders)
    val finished = ingested(launch(orders))
    finished.batch shouldBe batchId(orders, 2)
    finished.outputs shouldBe Seq(BatchOutput(orders.targets.bronze.table, told + 1))
    batchOf(finished.batch).tableChanges shouldBe
      Some(Vector(changed(orders, told, TableChange.Statistics)))
    assertLedger(orders)
  }

  test("a batch that turns change data on, for a layer that follows the table, records it") {
    val alone = fileSource()
    drop(alone, "a.csv", "id,amount\n1,10\n")
    ingested(launch(alone))

    // The source is given a table of Silver: its next batch of Bronze turns change data on.
    // And a key with it, which its table is told that it keeps statistics of (ADR-0035), in the
    // commit after.
    val followed = withSilver(alone)
    drop(followed, "b.csv", "id,amount\n2,20\n")
    val second = ingested(launch(followed))

    second.outputs shouldBe Seq(inBronze(followed, 2))
    val rows = rowsAt(followed, 2)
    rows - 2 should be > rowsAt(alone, 1)
    batchOf(second.batch).tableChanges shouldBe Some(
      Vector(
        changed(followed, rows - 2, TableChange.ChangeData),
        changed(followed, rows - 1, TableChange.Statistics)
      )
    )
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
    val turnedOn = tableVersion(orders)
    turnedOn should be > rowsAt(orders, 1)
    saidAt(orders, turnedOn).flatMap(CommitMetadata.runOf) shouldBe Some(planned.plannedBy)

    // The next run finds type widening on, turns nothing on, writes the rows, and records the
    // commit of the run that died.
    expire(orders)
    val finished = ingested(launch(orders))
    finished.batch shouldBe batchId(orders, 2)
    finished.run should not be planned.plannedBy
    finished.outputs shouldBe Seq(BatchOutput(orders.targets.bronze.table, turnedOn + 1))
    batchOf(finished.batch).tableChanges shouldBe
      Some(Vector(changed(orders, turnedOn, TableChange.TypeWidening)))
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
    val turnedOn = tableVersion(followed)
    turnedOn should be > rowsAt(alone, 1)
    saidAt(followed, turnedOn).flatMap(CommitMetadata.runOf) shouldBe Some(planned.plannedBy)

    // The next run finds change data on, tells the table the key that the source was given
    // (ADR-0035), writes the rows, and records both commits: that of the run that died, and
    // its own.
    expire(followed)
    val finished = ingested(launch(followed))
    finished.batch shouldBe batchId(followed, 2)
    finished.outputs shouldBe Seq(BatchOutput(followed.targets.bronze.table, turnedOn + 2))
    batchOf(finished.batch).tableChanges shouldBe Some(
      Vector(
        changed(followed, turnedOn, TableChange.ChangeData),
        changed(followed, turnedOn + 1, TableChange.Statistics)
      )
    )
    saidAt(followed, turnedOn + 1).flatMap(CommitMetadata.runOf) shouldBe Some(finished.run)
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
    val last = tableVersion(old)
    (0L to last).foreach(version =>
      Files.setLastModifiedTime(log.resolve(f"$version%020d.json"), fortyDaysAgo)
    )
    val table = DeltaLog.forTable(spark, bronze(old).uri)
    table.checkpoint(table.update())
    (0L to last).filter(version => Files.exists(log.resolve(f"$version%020d.json"))) shouldBe
      Seq(last)
    DeltaLog.clearCache()

    // A new source of the table, with a table of Silver: its first batch turns change data on,
    // and tells the table its key (ADR-0035), and the log is read after the version that the
    // table had when the batch was planned.
    val newcomer = withSilver(fileSource(table = Some(shared)))
    drop(newcomer, "a.csv", "id,amount\n9,90\n")
    val first = ingested(launch(newcomer))
    first.outputs shouldBe Seq(inBronze(newcomer, 1))
    val rows = rowsAt(newcomer, 1)
    rows - 2 should be > last
    batchOf(first.batch).plannedAtVersion shouldBe Some(last)
    batchOf(first.batch).tableChanges shouldBe Some(
      Vector(
        changed(newcomer, rows - 2, TableChange.ChangeData),
        changed(newcomer, rows - 1, TableChange.Statistics)
      )
    )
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
    val forgedAt = tableVersion(orders)
    forgedAt shouldBe rowsAt(orders, 1) + 1

    // The next batch is planned at that version, turns type widening on and writes its rows:
    // what it records is the commit that it made, and not the one before its plan.
    dropIds(orders, "b.parquet", 9000000000L, "BIGINT")
    val second = ingested(launch(orders))
    second.batch shouldBe batchId(orders, 2)
    batchOf(second.batch).plannedAtVersion shouldBe Some(forgedAt)
    second.outputs shouldBe Seq(inBronze(orders, 2))
    saidAt(orders, forgedAt) shouldBe Some(forged)
    batchOf(second.batch).tableChanges shouldBe
      Some(Vector(changed(orders, rowsAt(orders, 2) - 1, TableChange.TypeWidening)))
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
    val rows = tableVersion(orders)
    rowsAt(orders, 2) shouldBe rows

    expire(orders)
    launch(orders) match {
      case rolled: Outcome.RolledForward => rolled.batch shouldBe batchId(orders, 2)
      case other => fail(s"the batch was not rolled forward: $other")
    }
    batchOf(batchId(orders, 2)).tableChanges shouldBe
      Some(Vector(changed(orders, rows - 1, TableChange.TypeWidening)))
    assertLedger(orders)
  }
}
