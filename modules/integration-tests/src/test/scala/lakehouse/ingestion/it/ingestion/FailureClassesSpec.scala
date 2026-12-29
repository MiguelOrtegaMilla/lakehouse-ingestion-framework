package lakehouse.ingestion.it.ingestion

import java.nio.file.{Files, Paths}
import java.time.{Clock, ZoneOffset}
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.Using

import io.circe.Json
import io.delta.storage.HDFSLogStore
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.Read.{Obj, Result}
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.IngestionService
import lakehouse.ingestion.engine.connector._
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.control.{ControlDatabase, Runs}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite.EmptyCommit
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{BootstrappedPostgres, Died, ProxiedPostgres}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, PostgresLogStore}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Protocol
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A failure that reaches the end of a run, from the LogStore, from Delta or from the control
 * plane, ends the run with its class (ADR-0022 §2), on real files, real Delta on the coordinated
 * LogStore and a real control plane, each broken for real: a commit that another process made
 * without the LogStore, a commit gone from the log of a table, the control plane cut off by a
 * proxy, a privilege taken away, and another writer that changes a table under a write. Each
 * test then has the next run finish what the failed one left, and ends with the ledger.
 */
final class FailureClassesSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with IngestionSuite {

  private lazy val proxied = ProxiedPostgres.start()
  override protected lazy val pg: BootstrappedPostgres = proxied.postgres
  override protected def stopServers(): Unit = proxied.stop()

  // The commits of the session go through the LogStore behind hooks of the tests, which do
  // nothing until a test arms them.
  override protected def sparkConf: Map[String, String] =
    super.sparkConf.updated("spark.delta.logStore.file.impl", classOf[HookedLogStore].getName)

  private val threads = Executors.newCachedThreadPool()
  implicit private val onThreads: ExecutionContext = ExecutionContext.fromExecutor(threads)

  override def afterAll(): Unit =
    try threads.shutdownNow(): Unit
    finally super.afterAll()

  /**
   * An instance that reaches the control plane through the proxy that the test breaks, and
   * gives up on a call to it within a second. The proxy is whole again afterwards.
   */
  private def throughTheProxy[T](body: ControlDatabase => T): T = {
    val control = ControlDatabase
      .open(
        profile.databases.control.copy(
          url = PostgresUrl.parse(proxied.faultyJdbcUrl(Database)).toOption.get,
          timeouts = Timeouts(connect = 1.second, statement = 1.second)
        ),
        SecretResolver(environment(pg).get)
      )
      .toOption
      .get
    try Using.resource(control)(body)
    finally proxied.faulty.enable()
  }

  private def failed(outcome: Outcome, as: FailureClass): String = outcome match {
    case Outcome.Failed(_, failure, message) if failure == as => message
    case other => fail(s"the run did not fail as $as: $other")
  }

  /** The batch that a run finished: one that it wrote, or one that it rolled forward. */
  private def finished(outcome: Outcome): BatchId = outcome match {
    case done: Outcome.Ingested => done.batch
    case rolled: Outcome.RolledForward => rolled.batch
    case other => fail(s"no batch was finished: $other")
  }

  private def commitFile(of: Source, version: Long): Path =
    new Path(s"${bronze(of).uri}/_delta_log/${f"$version%020d"}.json")

  private def inTheLogOf(of: Source)(file: Path): Boolean =
    file.toUri.getPath.startsWith(new Path(bronze(of).uri).toUri.getPath + "/_delta_log/")

  private def asSuperuser(statement: String): Unit =
    asSuperuser(_.createStatement().execute(statement): Unit)

  // ---------------------------------------------------------------------------------------------
  // The LogStore
  // ---------------------------------------------------------------------------------------------

  test("a table that the LogStore refuses as tainted fails its run for good, its batch planned") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))

    // Another process, with Delta's default LogStore, commits the next version of Bronze. The
    // next look at the table taints it, and its next commit is refused.
    val hadoopConf = spark.sessionState.newHadoopConf()
    new HDFSLogStore(hadoopConf).write(
      commitFile(orders, tableVersion(orders) + 1),
      Iterator(EmptyCommit).asJava,
      false,
      hadoopConf
    )
    drop(orders, "b.csv", "id\n2\n")

    val outcome = launch(orders)
    val said = failed(outcome, FailureClass.Permanent)
    said should startWith("the LogStore refused a table of the run, and running again does not")
    said should include("is tainted")
    runOf(outcome.run).failure.value.failure shouldBe FailureClass.Permanent
    // The lease is given up, as by any run that failed and could say so.
    holderOf(orders) shouldBe None
    batchOf(batchId(orders, 2)).status shouldBe BatchStatus.Planned
    rowsOf(orders).map(_._1) shouldBe Seq("1")
    assertLedger(orders)

    // Run again as it is, it fails the same way: nothing mends a taint but an operator.
    failed(launch(orders), FailureClass.Permanent) should include("is tainted")
  }

  test("a commit gone from the log of a table fails its run for good, until it is back") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n")

    // The last commit of Bronze is away, as on a volume that is not mounted.
    val last = Paths.get(commitFile(orders, tableVersion(orders)).toUri)
    val away = Files.move(last, last.resolveSibling(s"${last.getFileName}.away"))
    val outcome =
      try launch(orders)
      finally Files.move(away, last): Unit

    val said = failed(outcome, FailureClass.Permanent)
    said should startWith("the LogStore refused a table of the run")
    said should include("its file is not in the log")
    runOf(outcome.run).failure.value.failure shouldBe FailureClass.Permanent
    holderOf(orders) shouldBe None

    // With the commit back, the next run plans what the failed one did not.
    ingested(launch(orders))
    rowsOf(orders).map(_._1).sorted shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  // ---------------------------------------------------------------------------------------------
  // The conflicts of Delta
  // ---------------------------------------------------------------------------------------------

  /**
   * Before each of the two commits that the write of the batch of `orders` makes takes its
   * version, another writer takes it, with a change of a property of the table: Delta finds a
   * change of metadata between what the write read and the version that it was to take. The other
   * writer is a LogStore of its own, in a thread of its own, as another process would be: it does
   * not ask Delta for the table, whose log the write holds a lock of this JVM on while it
   * commits. The changes are of a property, which the policy of the source takes each time.
   *
   * @return how many changes were made
   */
  private def changedUnderEachCommit(orders: Source)(body: => Outcome): (Outcome, Int) = {
    val metadata = DeltaLog.forTable(spark, bronze(orders).uri).update().metadata
    val changes = new AtomicInteger
    def changeTheTable(version: Path): Unit = Await.result(
      Future {
        val changed = metadata.copy(configuration =
          metadata.configuration
            .updated("lakehouse.test.change", changes.incrementAndGet().toString)
        )
        val hadoopConf = spark.sessionState.newHadoopConf()
        new PostgresLogStore(hadoopConf)
          .write(version, Iterator(EmptyCommit, changed.json).asJava, false, hadoopConf)
      },
      1.minute
    )
    HookedLogStore.runAt(LogPoint.BeforeInsert, times = 2)(inTheLogOf(orders))(changeTheTable)
    val outcome =
      try body
      finally HookedLogStore.disarm()
    outcome -> changes.get
  }

  /**
   * Each time that the rows of the write of the batch of `orders` are shaped, for the first
   * `times`, another writer commits a change of a property of the table before the write starts
   * its transaction: Delta does not look at it, and the LogStore refuses the commit of the write
   * for the version that its rows were shaped against (ADR-0026). The other writer is a LogStore
   * of its own, in a thread of its own, at the version after the latest.
   *
   * @return the service whose runs meet it, and how many changes were made
   */
  private def changedAfterEachShape(
      orders: Source,
      times: Int,
      tries: Profile.Retries = retries
  ): (IngestionService, AtomicInteger) = {
    val changes = new AtomicInteger
    def changeTheTable(): Unit = Await.result(
      Future {
        val log = DeltaLog.forTable(spark, bronze(orders).uri)
        val latest = log.update()
        val changed = latest.metadata.copy(configuration =
          latest.metadata.configuration
            .updated("lakehouse.test.change", changes.incrementAndGet().toString)
        )
        val hadoopConf = spark.sessionState.newHadoopConf()
        new PostgresLogStore(hadoopConf).write(
          commitFile(orders, latest.version + 1),
          Iterator(EmptyCommit, changed.json).asJava,
          false,
          hadoopConf
        )
      },
      1.minute
    )
    val hooks = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def afterShape(batch: PlannedBatch): Unit =
        if (changes.get < times) changeTheTable()
    }
    (service(hooks = hooks, tries = tries), changes)
  }

  test("a table that another writer changes after each shape of a write is a conflict, in 3") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n")

    val (changing, changes) = changedAfterEachShape(orders, times = 2)
    val outcome = launch(orders, changing)

    // Refused for its base at each of its two attempts, and shaped again in between: the run
    // is to try again, which a budget of nothing does not.
    changes.get shouldBe 2
    val said = failed(outcome, FailureClass.Conflict)
    said should include("the schema or the protocol of the table")
    said should include("2 times in a row")
    said should include("was not committed: what it commits was shaped against version")
    batchOf(batchId(orders, 2)).status shouldBe BatchStatus.Planned

    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    rowsOf(orders).map(_._1).sorted shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test("a run with a budget writes the batch whose table another changed after each shape") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n")

    val budget = Profile.Retries(30.seconds, firstBackoff = 100.millis, maxBackoff = 1.second)
    val (changing, changes) = changedAfterEachShape(orders, times = 2, budget)
    val done = ingested(launch(orders, changing))

    changes.get shouldBe 2
    done.batch shouldBe batchId(orders, 2)
    done.counts.retries shouldBe None
    done.counts.writeConflicts shouldBe Some(1)
    runOf(done.run).counts.writeConflicts shouldBe Some(1)
    rowsOf(orders).map(_._1).sorted shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test("a table that another writer keeps changing under a write is a conflict, in 3") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n")

    // The write shapes its rows again against each table that the other left, and the policy
    // takes each (ADR-0025 §10): the run is to try again, which a budget of nothing does not.
    val (outcome, changes) = changedUnderEachCommit(orders)(launch(orders))

    changes shouldBe 2
    val said = failed(outcome, FailureClass.Conflict)
    said should include("the schema or the protocol of the table")
    said should include("2 times in a row")
    runOf(outcome.run).failure.value.failure shouldBe FailureClass.Conflict
    batchOf(batchId(orders, 2)).status shouldBe BatchStatus.Planned

    // Once the table is left alone, the next run writes the batch.
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    rowsOf(orders).map(_._1).sorted shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  test("a run with a budget writes the batch that another writer kept changing the table under") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n")

    val withABudget =
      service(tries = Profile.Retries(30.seconds, firstBackoff = 100.millis, maxBackoff = 1.second))
    val (outcome, changes) = changedUnderEachCommit(orders)(launch(orders, withABudget))

    // Tried again from where it is durable, once the other writer is done: the batch is there,
    // and the run counts the conflict that it tried again in its conflicts, apart from the
    // failures that pass (ADR-0022 §5).
    changes shouldBe 2
    val done = ingested(outcome)
    done.batch shouldBe batchId(orders, 2)
    done.counts.retries shouldBe None
    done.counts.writeConflicts shouldBe Some(1)
    runOf(done.run).counts.writeConflicts shouldBe Some(1)
    rowsOf(orders).map(_._1).sorted shouldBe Seq("1", "2")
    assertLedger(orders)
  }

  // ---------------------------------------------------------------------------------------------
  // Type widening, turned on by the first widening (ADR-0025 §4)
  // ---------------------------------------------------------------------------------------------

  import FailureClassesSpec._

  private val widenings = new WideningConnector

  /**
   * A source of numbers whose column `v` is a short in its first batch and an int after it, under
   * `widen`: a kind of its own (RNF-04), since no source of the framework has both types and
   * records set apart.
   *
   * @param rejected how many records each batch after the first sets apart
   */
  private def wideningSource(
      rejected: Int,
      share: String = "0.5",
      id: String = newSourceId().value
  ) =
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: widening, rejected: $rejected }
           |load: { mode: full }
           |targets: { bronze: { table: bronze/${id.replace('.', '/')} } }
           |quality: { max_rejected_ratio: $share }
           |schema: { on_type_change: widen }
           |""".stripMargin,
        ConnectorRegistry(widenings).kinds
      )
      .value
      .value

  private def wideningService(): IngestionService =
    new IngestionService(
      database,
      ConnectorRegistry(widenings),
      spark,
      lakeRoot,
      timing,
      retries,
      Clock.fixed(Now, ZoneOffset.UTC)
    )

  private def typeWideningOf(of: Source): Option[String] =
    DeltaLog
      .forTable(spark, bronze(of).uri)
      .update()
      .metadata
      .configuration
      .get(
        "delta.enableTypeWidening"
      )

  private def typeOf(of: Source): String =
    spark.read.format("delta").load(bronze(of).uri).schema("v").dataType.sql

  /** The operations of the commits of the table of Bronze of a source, by version. */
  /** The operations of the commits to the table of `of` after that of the rows of a batch. */
  private def operationsAfter(of: Source, seq: Long): Seq[String] =
    operationsOf(of).collect { case (version, operation) if version > rowsAt(of, seq) => operation }

  private def operationsOf(of: Source): Seq[(Long, String)] =
    DeltaTable
      .forPath(spark, bronze(of).uri)
      .history()
      .select("version", "operation")
      .collect()
      .map(row => row.getLong(0) -> row.getString(1))
      .sortBy(_._1)
      .toSeq

  test("a batch that would widen and sets apart too many records leaves its table as it was") {
    val source = wideningSource(rejected = 3)
    ingested(launch(source, wideningService()))

    // The threshold is looked at before the batch is written, and type widening is turned on
    // only by the write: nothing of the table changes for a batch that is not written.
    val said = failed(launch(source, wideningService()), FailureClass.Data)
    said should include("quality.max_rejected_ratio")
    batchesOf(source) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))
    quarantinedOf(source).map(_._1) shouldBe Seq(2L, 2L, 2L)
    tableVersion(source) shouldBe rowsAt(source, 1)
    typeWideningOf(source) shouldBe None
    typeOf(source) shouldBe "SMALLINT"

    // Let through by its owner, the same batch is written, and widens its column.
    val letThrough = wideningSource(rejected = 3, share = "0.9", id = source.id.value)
    ingested(launch(letThrough, wideningService())).batch shouldBe batchId(source, 2)
    typeWideningOf(source) shouldBe Some("true")
    typeOf(source) shouldBe "INT"
    operationsAfter(source, 1) shouldBe Seq("SET TBLPROPERTIES", "WRITE")
  }

  test("type widening that another writer turns on as a run turns it on is looked at again") {
    val source = wideningSource(rejected = 0)
    ingested(launch(source, wideningService()))
    val before = DeltaLog.forTable(spark, bronze(source).uri).update()

    // Before the commit that turns it on takes its version, another writer takes it, with the
    // feature and the property: a LogStore of its own, in a thread of its own.
    def turnedOnByAnother(version: Path): Unit = Await.result(
      Future {
        // As Delta turns it on for a table of Bronze, which its first write makes with the
        // feature that a domain needs (ADR-0037 §5), and so with its features by name.
        before.protocol shouldBe
          Protocol(1, 7, None, Some(Set("appendOnly", "invariants", "domainMetadata")))
        val protocol = Protocol(
          3,
          7,
          Some(Set("typeWidening")),
          Some(Set("appendOnly", "invariants", "domainMetadata", "typeWidening"))
        )
        val metadata = before.metadata.copy(configuration =
          before.metadata.configuration.updated("delta.enableTypeWidening", "true")
        )
        val hadoopConf = spark.sessionState.newHadoopConf()
        new PostgresLogStore(hadoopConf).write(
          version,
          Iterator(EmptyCommit, protocol.json, metadata.json).asJava,
          false,
          hadoopConf
        )
      },
      1.minute
    )
    HookedLogStore.runAt(LogPoint.BeforeInsert, times = 1)(inTheLogOf(source))(turnedOnByAnother)
    val done =
      try ingested(launch(source, wideningService()))
      finally HookedLogStore.disarm()

    // The run looked at the table again, found the feature on, and turned nothing on itself: the
    // commit after the other's is that of its rows.
    done.batch shouldBe batchId(source, 2)
    done.counts.writeConflicts shouldBe Some(1)
    operationsAfter(source, 1) shouldBe Seq("Manual Update", "WRITE")
    typeOf(source) shouldBe "INT"
  }

  test("a run that dies after it turned type widening on leaves the next to widen, with no other") {
    val source = wideningSource(rejected = 0)
    ingested(launch(source, wideningService()))

    // The commit that turns it on is made; the run dies as the commit of its rows is to be.
    val commits = new AtomicInteger
    HookedLogStore.runAt(LogPoint.BeforeInsert, times = 2)(inTheLogOf(source)) { _ =>
      if (commits.incrementAndGet() == 2) throw new Died
    }
    try intercept[Died](launch(source, wideningService()))
    finally HookedLogStore.disarm()
    expire(source)
    typeWideningOf(source) shouldBe Some("true")
    typeOf(source) shouldBe "SMALLINT"
    batchesOf(source) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))

    // The feature on with nothing widened changes no value. The next run finds it on, and widens.
    val done = ingested(launch(source, wideningService()))
    done.batch shouldBe batchId(source, 2)
    operationsAfter(source, 1) shouldBe Seq("SET TBLPROPERTIES", "WRITE")
    typeOf(source) shouldBe "INT"
  }

  // ---------------------------------------------------------------------------------------------
  // The control plane
  // ---------------------------------------------------------------------------------------------

  test("a control plane cut off in the middle of a run is a failure that passes") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")

    val outcome = throughTheProxy { control =>
      // Its rows are in Bronze; the commit of its state cannot reach the control plane.
      val cutOff = hookAt(FaultPoint.AfterBronzeCommit)(_ => proxied.faulty.disable())
      launch(orders, service(cutOff, on = control))
    }

    // The commit of its state gave no answer, and the run could not learn how it went (P8.5):
    // what it ends with says so, and says the failure of the control plane, with its class.
    val said = failed(outcome, FailureClass.Transient)
    said should startWith(
      s"the run ${outcome.run} could not learn whether the transaction that ends it was " +
        "committed: "
    )
    said should include("the run could not go on with its control plane: ")
    // Nothing reached the control plane: the run is as a process that died left it.
    runOf(outcome.run).status shouldBe RunStatus.Running
    batchOf(batchId(orders, 1)).status shouldBe BatchStatus.Planned

    // Its rows are in Bronze, so the run that takes its lease over rolls the batch forward.
    expire(orders)
    finished(launch(orders)) shouldBe batchId(orders, 1)
    runOf(outcome.run).status shouldBe RunStatus.Abandoned
    rowsOf(orders).map(_._1) shouldBe Seq("1")
    assertLedger(orders)
  }

  test("a control plane that refuses the run what it asks fails it for good") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")

    // The role of the engine can no longer record the files that a batch took.
    val refused = hookAt(FaultPoint.BeforeStateCommit) { _ =>
      asSuperuser("REVOKE INSERT ON control.processed_file FROM ingest_control")
    }
    val outcome =
      try launch(orders, service(refused))
      finally asSuperuser("GRANT INSERT ON control.processed_file TO ingest_control")

    val said = failed(outcome, FailureClass.Permanent)
    said should startWith("the run could not go on with its control plane: ")
    said should include("(SQLState 42501)")
    runOf(outcome.run).failure.value.failure shouldBe FailureClass.Permanent
    holderOf(orders) shouldBe None
    batchOf(batchId(orders, 1)).status shouldBe BatchStatus.Planned

    // With the privilege back, the next run rolls the batch forward: its rows are in Bronze.
    finished(launch(orders)) shouldBe batchId(orders, 1)
    rowsOf(orders).map(_._1) shouldBe Seq("1")
    assertLedger(orders)
  }

  test("a run, or an operator's action, that cannot take its lease says how, and leaves no row") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val asked = OperatorRequest.of("ops.oncall", "the plan cannot be run").toOption.get

    val (run, action) = throughTheProxy { control =>
      proxied.faulty.disable()
      val actions =
        new OperatorActions(control, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)
      (
        launch(orders, service(on = control)),
        actions.abandon(orders, versionOf(orders), BatchSeq.of(1).toOption.get, asked, None)
      )
    }

    failed(run, FailureClass.Transient) should startWith(
      "the run could not go on with its control plane: "
    )
    action match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Transient, message) =>
        message should startWith("the run could not go on with its control plane: ")
      case other => fail(s"the action did not fail as transient: $other")
    }
    Seq(run.run, action.run).foreach(id => database.run(Runs.find(_, id)) shouldBe None)
    holderOf(orders) shouldBe None

    ingested(launch(orders))
    assertLedger(orders)
  }
}

object FailureClassesSpec {

  final case class Widening(rejected: Int) extends ConnectorConfig {
    override def kind: String = WideningKind.name
    override def canonical: Json = Json.obj("rejected" -> Json.fromInt(rejected))
    override def origin: Seq[String] = Nil
  }

  object WideningKind extends ConnectorKind {
    override val name = "widening"
    override val loads: Set[Load.Mode] = Set(Load.Mode.Full)
    override def read(section: Obj): Result[ConnectorConfig] =
      section.orElse("rejected", 0)(_.integer(0, 1000)).map(Widening(_))
  }

  /**
   * A plan is the number of a batch, after that of the last. Its rows are one column `v`: a
   * short in the first batch, an int after it; with `rejected` records set apart in each batch
   * after the first, as a read of files sets apart those that it cannot parse.
   */
  final class WideningConnector extends SourceConnector[Widening] {

    override val kind: ConnectorKind = WideningKind

    override def plan(source: Source, config: Widening, context: PlanContext): Option[Json] = {
      val last = context.watermark.flatMap(_.asNumber).flatMap(_.toLong).getOrElse(0L)
      Some(Json.obj("version" -> Json.fromInt(1), "batch" -> Json.fromLong(last + 1)))
    }

    override def read(
        source: Source,
        config: Widening,
        plan: Json,
        context: ReadContext
    ): ReadResult = {
      val batch = batchOf(source, plan)
      val rows =
        if (batch == 1) context.spark.sql("SELECT CAST(7 AS SMALLINT) AS v")
        else context.spark.sql(s"SELECT CAST(${70000 + batch} AS INT) AS v")
      val apart = Option.when(batch > 1 && config.rejected > 0)(
        records(context.spark, batch, config.rejected)
      )
      // Nothing is kept apart from the source: there is nothing to let go.
      ReadResult.Kept(rows, apart, letGo = () => ())
    }

    override def progress(source: Source, config: Widening, plan: Json): Progress =
      Progress(watermark = Some(Json.fromLong(batchOf(source, plan))), files = None)

    private def records(spark: SparkSession, batch: Long, count: Int): DataFrame =
      spark.sql(
        (1 to count)
          .map(i =>
            s"SELECT 'widening/$batch' AS ${EngineColumns.SourceFile}, 'not a row $i' AS " +
              ReadResult.Record
          )
          .mkString(" UNION ALL ")
      )

    private def batchOf(source: Source, plan: Json): Long =
      plan.hcursor
        .get[Long]("batch")
        .toOption
        .getOrElse(throw RunFailedException.permanent(s"the plan of ${source.id} has no batch"))
  }
}
