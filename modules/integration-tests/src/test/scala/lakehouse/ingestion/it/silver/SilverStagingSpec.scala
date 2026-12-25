package lakehouse.ingestion.it.silver

import java.nio.file.{Files, Path => LocalPath}
import java.util.UUID

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.{PathTableLocator, RootUri, SourceId, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.delta.{BatchWrite, CommitMetadata, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.SilverStaging
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.TasksRun
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import lakehouse.ingestion.logstore.{CommitContext, EpochNotInForceException, WriterEpochs}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, SetTransaction}
import org.apache.spark.sql.functions.{col, lit, raise_error}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * The staging of a source in Silver on a real table, through the coordinated LogStore
 * (`SilverStaging`): the rows of a batch staged once, in one commit under the transaction of the
 * batch, and found by the run that finishes it, which makes none of them again; a batch of the
 * same number with another plan, and one whose rows were taken away, finished by no run; a table
 * that says nothing of its rows in its log; and its emptying, which deletes its files, by the
 * run that holds the lease and by no other.
 */
final class SilverStagingSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with CoordinatedDeltaSuite {

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())
  private lazy val delta = new DeltaTableTransactions(spark)

  /** In how many tasks, at the most, a session lists the files of a source. */
  private val ListedIn = "spark.sql.sources.parallelPartitionDiscovery.parallelism"

  /** The setting of a session that says what every commit of it says of itself. */
  private val SaidByCommits = "spark.databricks.delta.commitInfo.userMetadata"

  /** What each commit of the versions after `after` says of itself. */
  private def saidAfter(table: TableLocation, after: Long): Seq[Option[String]] =
    DeltaLog
      .forTable(spark, table.uri)
      .getChanges(after + 1)
      .toSeq
      .map(_._2.collectFirst { case info: CommitInfo => info.userMetadata }.flatten)

  /** A source of its own, and where its staging is. */
  private def source(): (SourceId, TableLocation) = {
    val id = SourceId.parse(s"shop.orders_${UUID.randomUUID().toString.take(8)}").value
    id -> locator.locate(Staging.table(id, Layer.Silver))
  }

  private def batch(of: SourceId, seq: Long, run: RunId = RunId.generate()): BatchWrite.Batch =
    BatchWrite.Batch(run, of, BatchId(TxnAppId.of(of, Layer.Silver), BatchSeq.of(seq).value))

  private def plan(to: Long): Json =
    Json.obj("kind" -> Json.fromString("rebuild"), "to" -> Json.fromLong(to))

  /** The staging as the run of a batch has it: with no epoch, unless a test gives it one. */
  private def stagingOf(
      batch: BatchWrite.Batch,
      epoch: Option[WriterEpoch] = None
  ): SilverStaging =
    new SilverStaging(
      spark,
      lake,
      delta,
      epoch.fold(CommitContext.forRun(batch.run.uuid))(CommitContext.forRun(batch.run.uuid, _)),
      SilverStaging.By(batch.run, batch.source, batch.id.app)
    )

  private def made(from: Long, until: Long): DataFrame =
    spark.range(from, until).select(col("id"), col("id").cast("string").as("email"))

  /** Rows that fail whatever asks for them: what is staged already is never made again. */
  private def neverAsked: DataFrame =
    spark.range(0L, 1L).select(raise_error(lit("the rows were made again")).as("id"))

  private def dataFiles(table: TableLocation): Seq[String] =
    Using.resource(Files.walk(directoryOf(table.uri))) {
      _.iterator.asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.endsWith(".parquet"))
        .filterNot(_.toString.contains("_delta_log"))
        .map(_.getFileName.toString)
        .toSeq
    }

  private def refusal(body: => Any): RunFailedException = intercept[RunFailedException](body)

  test("the rows of a batch are staged once, in one commit under its transaction") {
    val (orders, table) = source()
    val first = batch(orders, 1)

    val staged = stagingOf(first).stage(table, first, plan(7))(made(0L, 100L))

    staged shouldBe SilverStaging.Staged(0L, first.run, byThisRun = true)
    stagingOf(first).rowsOf(table, staged).count() shouldBe 100L
    val actions = DeltaLog.forTable(spark, table.uri).getChanges(0L).next()._2
    actions.collect { case SetTransaction(app, seq, _) => app -> seq } shouldBe
      Seq(first.id.app.value -> 1L)
    // The commit says its run and the plan of its rows, and no value of a row.
    val said = actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten.value
    said should include(first.run.toString)
    said should include(SilverStaging.fingerprintOf(plan(7)))
    actions.collect { case add: AddFile => add }.foreach { add =>
      add.stats should not include "minValues"
    }
    DeltaLog.forTable(spark, table.uri).update().metadata.configuration should contain allElementsOf
      SilverStaging.Properties
  }

  test("a run that finds a batch staged makes none of its rows again, and says who staged it") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    stagingOf(first).stage(table, first, plan(7))(made(0L, 100L))

    // The plan as the control plane gives it back: its fields in another order.
    val again = batch(orders, 1)
    val reread = Json.obj("to" -> Json.fromLong(7), "kind" -> Json.fromString("rebuild"))
    val found = stagingOf(again).stage(table, again, reread)(neverAsked)

    found shouldBe SilverStaging.Staged(0L, first.run, byThisRun = false)
    stagingOf(again).rowsOf(table, found).count() shouldBe 100L
    versionOf(table.uri) shouldBe 0L

    // The run that staged them, asking again, as at another attempt: it finds that it did.
    stagingOf(first).stage(table, first, reread)(neverAsked) shouldBe
      SilverStaging.Staged(0L, first.run, byThisRun = true)
    versionOf(table.uri) shouldBe 0L
  }

  test("a batch of the same number with another plan is finished by no run") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    stagingOf(first).stage(table, first, plan(7))(made(0L, 100L))

    val other = batch(orders, 1)
    val refused = refusal(stagingOf(other).stage(table, other, plan(8))(neverAsked))
    refused.getMessage should include("were made of another plan")
    refused.getMessage should include("abandon-batch --layer silver")
    versionOf(table.uri) shouldBe 0L
  }

  test("the next batch takes the place of what the table had, with the columns of its rows") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    stagingOf(first).stage(table, first, plan(7))(made(0L, 100L))

    val second = batch(orders, 2)
    val wider = made(0L, 10L).select(col("id").cast("string").as("id"), lit(true).as("apart"))
    val staged = stagingOf(second).stage(table, second, plan(9))(wider)

    staged shouldBe SilverStaging.Staged(1L, second.run, byThisRun = true)
    val read = stagingOf(second).rowsOf(table, staged)
    read.columns.toSeq shouldBe Seq("id", "apart")
    read.count() shouldBe 10L
    DeltaLog.forTable(spark, table.uri).update().metadata.configuration should contain allElementsOf
      SilverStaging.Properties
  }

  test("a table is emptied, and its files deleted; and one that is not there has nothing") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    val staging = stagingOf(first)
    staging.holdsSomething(table) shouldBe false
    staging.clear(table) shouldBe false

    staging.stage(table, first, plan(7))(made(0L, 100L))
    dataFiles(table) should not be empty
    staging.holdsSomething(table) shouldBe true

    staging.clear(table) shouldBe true
    dataFiles(table) shouldBe empty
    countOf(table.uri) shouldBe 0L
    staging.holdsSomething(table) shouldBe false
    // And the table takes the next batch, whose rows are read at its version.
    val second = batch(orders, 2)
    val staged = stagingOf(second).stage(table, second, plan(9))(made(0L, 5L))
    stagingOf(second).rowsOf(table, staged).count() shouldBe 5L
    stagingOf(second).holdsSomething(table) shouldBe true
  }

  test("what Delta prints of the VACUUM that empties a table is not on the standard output") {
    // Delta prints what a VACUUM deleted to the standard output of its process
    // (`DeltaVacuumContractSpec`), which is what a command writes, and nothing else (D-119).
    val (orders, table) = source()
    val first = batch(orders, 1)
    val staging = stagingOf(first)
    staging.stage(table, first, plan(7))(made(0L, 100L))
    val printed = new java.io.ByteArrayOutputStream

    Console.withOut(printed)(staging.clear(table)) shouldBe true

    dataFiles(table) shouldBe empty
    printed.toString("UTF-8") shouldBe ""
  }

  test("a table is emptied in few tasks, with the session of the run as it was all the while") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    val staging = stagingOf(first)
    staging.stage(table, first, plan(7))(made(0L, 100L))
    val asItWas = spark.conf.get(ListedIn)
    asItWas shouldBe "10000"

    // What a thread that lists the files of a source in the session of the run would list them
    // in, asked all the while the table is emptied.
    val seen = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    @volatile var emptying = true
    val asking = new Thread(() =>
      while (emptying) {
        seen.add(spark.conf.get(ListedIn)): Unit
        Thread.sleep(1)
      }
    )
    asking.start()
    val ran =
      try TasksRun.during(spark)(staging.clear(table) shouldBe true: Unit)
      finally {
        emptying = false
        asking.join()
      }

    info(s"the table was emptied, and its files deleted, in $ran tasks")
    ran should be < 200L
    seen.asScala.toSet shouldBe Set(asItWas)
    spark.conf.get(ListedIn) shouldBe asItWas
    dataFiles(table) shouldBe empty
    staging.holdsSomething(table) shouldBe false
  }

  test("the commits that empty a table are of its run in the registry, and name no transaction") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    val staging = stagingOf(first)
    staging.stage(table, first, plan(7))(made(0L, 100L))
    val staged = versionOf(table.uri)

    staging.clear(table) shouldBe true

    val commits = DeltaLog.forTable(spark, table.uri).getChanges(staged + 1).toSeq
    commits.map(_._2.collectFirst { case info: CommitInfo => info.operation }.value) shouldBe
      Seq("WRITE", "VACUUM START", "VACUUM END")
    // Whose they are is what the LogStore has of each, by the context of the thread that made
    // it: the session that a commit is made in has no say in it.
    commits.map { case (version, _) => entry(table.uri, version).runId } shouldBe
      Seq.fill(3)(Some(first.run.uuid))
    // Each says of itself the run that empties the table, its source and its sequence, the
    // batch whose rows it held, and what it does (discovery §17, P11.4); and none names the
    // transaction of a batch.
    commits.map(_._2.collectFirst { case info: CommitInfo => info.userMetadata }.flatten) shouldBe
      Seq.fill(3)(
        Some(CommitMetadata.emptiedStaging(first.run, orders, first.id.app, Some(first.id.seq)))
      )
    commits.flatMap(_._2.collect { case txn: SetTransaction => txn }) shouldBe empty
    // The session of the run is left saying nothing of its commits.
    spark.conf.getOption(SaidByCommits) shouldBe None
  }

  test("a table emptied by another run says that run, and the last batch that it staged") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    stagingOf(first).stage(table, first, plan(7))(made(0L, 100L))

    // What the run after it, or an operator's action, empties of what the first left.
    val after = batch(orders, 1)
    val before = versionOf(table.uri)
    stagingOf(after).clear(table) shouldBe true
    saidAfter(table, before) shouldBe Seq.fill(3)(
      Some(CommitMetadata.emptiedStaging(after.run, orders, first.id.app, Some(first.id.seq)))
    )

    // And once the table staged the next batch, that one is the batch said, by its own run.
    val second = batch(orders, 2)
    stagingOf(second).stage(table, second, plan(9))(made(0L, 5L))
    val staged = versionOf(table.uri)
    stagingOf(second).clear(table) shouldBe true
    saidAfter(table, staged) shouldBe Seq.fill(3)(
      Some(CommitMetadata.emptiedStaging(second.run, orders, second.id.app, Some(second.id.seq)))
    )
  }

  test("a table that has the transaction of no batch of its sequence is emptied saying none") {
    val (orders, table) = source()
    // A table that no batch staged: what the engine never makes, as its first commit is that of
    // the rows of a batch.
    made(0L, 10L).write.format("delta").options(SilverStaging.Properties).save(table.uri)
    val run = batch(orders, 1)

    stagingOf(run).clear(table) shouldBe true

    saidAfter(table, 0L) shouldBe Seq.fill(3)(
      Some(CommitMetadata.emptiedStaging(run.run, orders, run.id.app, None))
    )
    dataFiles(table) shouldBe empty
  }

  test("a batch whose rows were taken away is finished by no run: the table still says it has it") {
    val (orders, table) = source()
    val first = batch(orders, 1)
    val staging = stagingOf(first)
    staging.stage(table, first, plan(7))(made(0L, 100L))
    staging.clear(table)

    val again = batch(orders, 1)
    val refused = refusal(stagingOf(again).stage(table, again, plan(7))(neverAsked))
    refused.getMessage should include("something was written to it since")
    // What an abandon-batch that emptied the table and died leaves: it is to be run again.
    refused.getMessage should include("abandon-batch --layer silver, with its number), again")
  }

  test("a run whose epoch a later one replaced stages nothing, and empties nothing") {
    val (orders, table) = source()
    val conf = spark.sessionState.newHadoopConf()
    val key = LeaseKey.of(orders, Layer.Silver).value
    val zombie = batch(orders, 1)
    WriterEpochs.announce(conf, WriterEpoch(key, 1L), zombie.run.uuid).epoch shouldBe 1L
    val lost = stagingOf(zombie, Some(WriterEpoch(key, 1L)))
    val holder = batch(orders, 1)
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), holder.run.uuid).epoch shouldBe 2L
    val held = stagingOf(holder, Some(WriterEpoch(key, 2L)))

    def refused(write: => Any): Unit = {
      val failure = intercept[Exception](write)
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[EpochNotInForceException]) shouldBe true: Unit
    }

    refused(lost.stage(table, zombie, plan(7))(made(0L, 100L)))
    delta.shapeOf(table) shouldBe None

    val staged = held.stage(table, holder, plan(7))(made(0L, 100L))
    val files = dataFiles(table)
    // What it would empty and delete is refused first: every file that was there is there. It
    // leaves one more, of no rows and of no commit, which the next emptying deletes.
    refused(lost.clear(table))
    dataFiles(table) should contain allElementsOf files
    held.rowsOf(table, staged).count() shouldBe 100L
    held.clear(table) shouldBe true
    dataFiles(table) shouldBe empty
  }
}
