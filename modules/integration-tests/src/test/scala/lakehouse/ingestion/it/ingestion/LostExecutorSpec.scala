package lakehouse.ingestion.it.ingestion

import java.time.{Clock, ZoneOffset}
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._

import io.circe.Json
import lakehouse.ingestion.core.config.{
  ConnectorKind,
  EngineColumns,
  FileConnectorConfig,
  Profile,
  Source
}
import lakehouse.ingestion.core.control.{FailureClass, RunId}
import lakehouse.ingestion.engine.connector.{
  ConnectorRegistry,
  KeptRows,
  PlanContext,
  Planned,
  Progress,
  ReadContext,
  ReadResult,
  SourceConnector
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.files.{FileSourceConnector, Landing}
import lakehouse.ingestion.engine.silver.{BronzeAsSource, SilverSequence}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService}
import lakehouse.ingestion.it.silver.SilverRunsSuite
import lakehouse.ingestion.it.support.CapturedLogs
import org.apache.logging.log4j.Level
import org.apache.spark.SparkEnv
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a run does when the executor that kept a copy of the rows of its batch is lost in the
 * middle of the batch, as an executor of a cluster is when its machine is taken back: a copy
 * that Spark keeps apart from what it was read of (`Dataset.localCheckpoint`) is on the disks of
 * that executor alone, and Spark cannot make it again, for nothing of what it was read of is
 * left in its lineage. The batch is planned, and its rows are read again of what they were read
 * of: the attempt after the one that lost them, within the budget of the run, reads them again
 * and writes them.
 *
 * The executor is lost as Spark sees one lost: each block of rows that Spark keeps is gone from
 * wherever it was, and the rows are still said to be kept (their RDDs are not unpersisted).
 *
 * A copy that the run let go before it was done with it is no such loss, and is not read again:
 * it is a mistake of the application, which running again does not mend (`KeptRows`).
 */
final class LostExecutorSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite {

  // A failure that passes is tried again, for long enough for an attempt or two.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 30.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  // From how many rows the batches of a case stage them: as a profile that says nothing has it,
  // unless the case says otherwise.
  private var from = Profile.Silver.Default
  override protected def stagesFrom: Profile.Silver = from

  /**
   * The copies of rows apart from what they were read of that Spark has blocks of, by the id of
   * each: what a run keeps on the disks of its executors.
   */
  private def copiesKept(): Set[Int] = {
    val persisted = spark.sparkContext.getPersistentRDDs
    spark.sparkContext.getRDDStorageInfo.toSeq
      .map(_.id)
      .filter(id => persisted.get(id).exists(_.isCheckpointed))
      .toSet
  }

  /**
   * Every block of rows that Spark keeps is gone, as with the executor that had them.
   *
   * @return the copies apart from what they were read of that were lost
   */
  private def executorLost(): Set[Int] = {
    val copies = copiesKept()
    val master = SparkEnv.get.blockManager.master
    spark.sparkContext.getPersistentRDDs.keys.foreach(master.removeRdd(_, blocking = true))
    copies
  }

  /**
   * Hooks that lose the executor at `at` once, the first time that a run is there, and then do
   * `andThen`.
   *
   * @param copies told the copies apart from what they were read of that were lost
   */
  private def lostOnceAt(at: FaultPoint, copies: Set[Int] => Unit)(andThen: => Unit = ()) = {
    val times = new AtomicInteger
    hookAt(at) { _ =>
      if (times.getAndIncrement() == 0) {
        copies(executorLost())
        andThen
      }
    }
  }

  private def retriesOf(run: RunId): Option[Int] = runOf(run).counts.retries

  /** What a run says of the batches of Silver that it keeps on its disks: once for each copy. */
  private def copiesMade(logged: Seq[CapturedLogs.Logged]): Int =
    logged.count(_.message.contains("on the disks of its run"))

  test(
    "a batch of files whose copy is lost with its executor reads its files again in the attempt " +
      "after, within its run, and writes them"
  ) {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val reads = new AtomicInteger
    val before = copiesKept()
    var lost = Set.empty[Int]

    val outcome = launch(
      source,
      service(
        hooks = lostOnceAt(FaultPoint.AfterCounts, copies = n => lost = n)(),
        afterRead = () => reads.incrementAndGet(): Unit
      )
    )

    // A copy that the run made was lost.
    (lost -- before) should not be empty
    val done = ingested(outcome)
    retriesOf(done.run) shouldBe Some(1)
    reads.get shouldBe 2
    batchesOf(source) shouldBe Seq(1L -> "COMMITTED")
    done.counts.rowsWritten shouldBe Some(3L)
    rowsOf(source).map(_._1).sorted shouldBe Seq("1", "2", "3")
  }

  test(
    "a batch of Silver on the disks of its run whose copy is lost in the middle of it makes its " +
      "rows of Bronze again in the attempt after, within its run"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = copiesKept()
    var lost = Set.empty[Int]

    val (outcome, logged) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO) {
      toSilver(source, hooks = lostOnceAt(FaultPoint.AfterCounts, copies = n => lost = n)())
    }

    // A copy that the run made was lost.
    (lost -- before) should not be empty
    retriesOf(ingested(outcome).run) shouldBe Some(1)
    copiesMade(logged) shouldBe 2
    statuses(source) shouldBe Seq(1L -> "COMMITTED")
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test(
    "a batch of Silver on the disks of its run whose copy is lost between two attempts makes its " +
      "rows of Bronze again, and does not read the copy that is gone"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = copiesKept()
    var lost = Set.empty[Int]

    val (outcome, logged) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO) {
      toSilver(
        source,
        hooks = lostOnceAt(FaultPoint.AfterCounts, copies = n => lost = n) {
          throw RunFailedException.transient("an attempt that fails for what passes")
        }
      )
    }

    // A copy that the run made was lost.
    (lost -- before) should not be empty
    retriesOf(ingested(outcome).run) shouldBe Some(1)
    copiesMade(logged) shouldBe 2
    statuses(source) shouldBe Seq(1L -> "COMMITTED")
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test(
    "a batch of Silver that stages its rows keeps nothing on the disks of its executors, and an " +
      "executor lost in the middle of it is nothing to it"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = copiesKept()
    var lost = Set.empty[Int]

    from = Profile.Silver(stagingFromRows = 0L)
    val outcome =
      try toSilver(source, hooks = lostOnceAt(FaultPoint.AfterCounts, copies = n => lost = n)())
      finally from = Profile.Silver.Default

    // No copy that the run made was lost: it made none.
    (lost -- before) shouldBe empty
    retriesOf(ingested(outcome).run) shouldBe None
    statuses(source) shouldBe Seq(1L -> "COMMITTED")
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test(
    "a reconciliation whose keys are lost in the middle of its batch reads them of its source " +
      "again in the attempt after, within its run"
  ) {
    asOwner { c =>
      execute(
        c,
        "CREATE TABLE lost_keys (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
      )
      execute(
        c,
        "INSERT INTO lost_keys SELECT g, 'n' || g, now() - interval '1 hour' " +
          "FROM generate_series(1, 100) g"
      )
    }
    val source = keyed("lost_keys")
    ingested(launch(source, reading()))
    ingested(toSilver(source))
    asOwner(execute(_, "DELETE FROM lost_keys WHERE id <= 10"))
    val before = copiesKept()
    var lost = Set.empty[Int]

    val (outcome, logged) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO) {
      reading(lostOnceAt(FaultPoint.AfterCounts, copies = n => lost = n)()).reconcile(
        SilverSequence.reconciling(
          source,
          Nil,
          None,
          spark,
          lakeRoot,
          database,
          stagesFrom,
          connectors.bind(source)
        ),
        versionOf(source)
      )
    }

    // A copy that the run made was lost.
    (lost -- before) should not be empty
    val done = ingested(outcome)
    retriesOf(done.run) shouldBe Some(1)
    // The keys are counted at each read of them: the source was read twice.
    logged.count(_.message.contains("keys of")) shouldBe 2
    done.counts.rowsWritten shouldBe Some(10L)
    spark.read
      .format("delta")
      .load(silver(source).uri)
      .where(EngineColumns.IsDeleted)
      .count() shouldBe 10L
  }

  test(
    "a batch whose copy the run let go before it was done with it is a mistake of the " +
      "application, which is not tried again"
  ) {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val remembering = new Remembering
    // Let go before the batch is written, as a run that let it go too soon would.
    val tooSoon = hookAt(FaultPoint.AfterCounts)(_ => remembering.last.foreach(KeptRows.letGo))

    val outcome = failed(serviceOf(remembering, tooSoon).run(source, versionOf(source), None))

    outcome.failure shouldBe FailureClass.Internal
    outcome.message should include("the run read a copy of rows that it had let go")
    retriesOf(outcome.run) shouldBe None
    batchesOf(source) shouldBe Seq(1L -> "PLANNED")
    // The run after it, which lets go of nothing too soon, writes the batch.
    ingested(launch(source))
    rowsOf(source).map(_._1).sorted shouldBe Seq("1", "2", "3")
  }

  /** The reader of files, with the rows of its last read, for a test to let go of too soon. */
  final private class Remembering extends SourceConnector[FileConnectorConfig] {
    private val files = new FileSourceConnector(new Landing(landingRoot))
    @volatile var last: Option[DataFrame] = None

    override val kind: ConnectorKind = files.kind

    override def plan(
        source: Source,
        config: FileConnectorConfig,
        context: PlanContext
    ): Option[Json] = files.plan(source, config, context)

    override def planned(
        source: Source,
        config: FileConnectorConfig,
        context: PlanContext
    ): Planned = files.planned(source, config, context)

    override def read(
        source: Source,
        config: FileConnectorConfig,
        plan: Json,
        context: ReadContext
    ): ReadResult = {
      val read = files.read(source, config, plan, context)
      last = Some(read.rows)
      read
    }

    override def progress(source: Source, config: FileConnectorConfig, plan: Json): Progress =
      files.progress(source, config, plan)

    override def more(source: Source, config: FileConnectorConfig, plan: Json): Option[Json] =
      files.more(source, config, plan)

    override def again(source: Source, config: FileConnectorConfig, plan: Json): Json =
      files.again(source, config, plan)
  }

  private def serviceOf(connector: Remembering, hooks: FaultHooks): IngestionService =
    new IngestionService(
      database,
      ConnectorRegistry(connector),
      spark,
      lakeRoot,
      timing,
      retries,
      Clock.fixed(Now, ZoneOffset.UTC),
      hooks
    )

  /** A source of a table of PostgreSQL whose deletes are reconciled by its keys. */
  private def keyed(table: String): Source = {
    val id = newSourceId().value
    val path = id.replace('.', '/')
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "${pg.jdbcUrl("sales")}"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.$table
           |load: { mode: incremental, watermark: { column: updated_at, safety_margin: 60s } }
           |keys: [id]
           |deletes: { strategy: key_reconciliation }
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }
}
