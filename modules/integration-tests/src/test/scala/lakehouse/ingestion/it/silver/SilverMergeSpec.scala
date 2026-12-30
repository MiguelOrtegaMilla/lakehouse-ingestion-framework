package lakehouse.ingestion.it.silver

import java.nio.file.{Files, Path => LocalPath}
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Try

import io.circe.Json
import io.delta.exceptions.ConcurrentAppendException
import lakehouse.ingestion.core.config.{
  EngineColumns,
  PathTableLocator,
  RelativePath,
  RootUri,
  SourceId,
  TableLocation
}
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, FailureClass, Layer, RunId, TxnAppId}
import lakehouse.ingestion.engine.Failures
import lakehouse.ingestion.engine.delta.BatchWrite.{AlreadyThere, Merged, Reconciled}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  Lake,
  TableShape
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.{SilverBatch, SilverWriter}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.SaidByHand
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import lakehouse.ingestion.logstore.{
  CommitContext,
  EpochNotInForceException,
  NotSaidException,
  WriterEpochs
}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{
  AddFile,
  CommitInfo,
  Metadata,
  RemoveFile,
  SetTransaction
}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.{col, expr, lit, udf}
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues, TryValues}

/**
 * The merge of the writer of Silver on real tables, through the coordinated LogStore (ADR-0028
 * §4 to §7, §12): which changes of a batch it applies to the rows that the table has, that it
 * looks at the rows of its source alone, that it writes a batch once, what it leaves of itself
 * in its session, and what it refuses before it writes anything. And the merge of a
 * reconciliation (§8): which rows it marks and which it brings back, by the keys that the
 * source has, and with which order.
 *
 * Every table is made as a run makes it: by a rebuild, the first batch of its source.
 */
final class SilverMergeSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with TryValues
    with CoordinatedDeltaSuite {

  import SilverMergeSpec._

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())
  private lazy val delta = new DeltaTableTransactions(spark)

  private val orders = SourceId.parse("shop.orders").value
  private val returns = SourceId.parse("shop.returns").value
  private val madeAt = Instant.parse("2026-12-01T10:15:30.123456Z")
  private val mergedAt = Instant.parse("2026-12-02T09:00:00.654321Z")

  private def table(name: String): TableLocation = locator.locate(RelativePath.parse(name).value)

  private def batch(
      source: SourceId,
      seq: Long,
      run: RunId = RunId.generate(),
      at: Instant = mergedAt
  ): SilverBatch =
    SilverBatch(
      run,
      source,
      BatchId(TxnAppId.of(source, Layer.Silver), BatchSeq.of(seq).value),
      at,
      SaidByHand.NoWatermark
    )

  private def writerOf(batch: SilverBatch): SilverWriter =
    new SilverWriter(lake, delta, CommitContext.forRun(batch.run.uuid))

  /** The other of the two sources of these tables, which share them. */
  private def sharing(source: SourceId): Seq[SourceId] = Seq(orders, returns).filterNot(_ == source)

  /** Changes of a source as `SilverChanges` gives them: a key, a value, and what a change says. */
  private def changes(source: SourceId, rows: Change*): DataFrame = changesIn(spark, source, rows)

  private def changesIn(session: SparkSession, source: SourceId, rows: Seq[Change]): DataFrame = {
    import session.implicits._
    rows
      .map(row => (row.id, row.amount, source.value, row.order, row.version, row.deleted))
      .toDF(
        "order_id",
        "amount",
        EngineColumns.SourceId,
        EngineColumns.SourceOrder,
        EngineColumns.BronzeVersion,
        EngineColumns.IsDeleted
      )
  }

  /** The first batch of a source: a rebuild, which makes the table that is not there. */
  private def rebuild(
      target: TableLocation,
      source: SourceId,
      rows: DataFrame,
      partitionBy: Seq[String] = BySource
  ): SilverBatch = {
    val first = batch(source, 1, at = madeAt)
    writerOf(first).rebuild(target, first, rows, partitionBy, sharing(source)) shouldBe
      a[BatchWrite.Written]
    first
  }

  /** A table of rows of orders, as its first batch leaves it. */
  private def made(name: String, rows: Change*): TableLocation = {
    val target = table(s"silver/shop/$name")
    rebuild(target, orders, changes(orders, rows: _*)): Unit
    target
  }

  private def merge(
      target: TableLocation,
      batch: SilverBatch,
      changes: DataFrame,
      keys: Seq[String] = Keys
  ): BatchWrite.Result = writerOf(batch).merge(target, batch, changes, keys)

  private def read(table: TableLocation): DataFrame = spark.read.format("delta").load(table.uri)

  /** The rows of a table, by their source and their key: the value, and the batch that wrote. */
  private def rowsOf(table: TableLocation): Seq[(String, Long, String, Long)] =
    read(table)
      .select(EngineColumns.SourceId, "order_id", "amount", EngineColumns.BatchSeq)
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getLong(1), row.getString(2), row.getLong(3)))
      .sorted

  /** The rows of orders by their key, each with what the engine says of it. */
  private def keptOf(table: TableLocation): Map[Long, Kept] =
    read(table)
      .where(col(EngineColumns.SourceId) === orders.value)
      .select(
        "order_id",
        "amount",
        EngineColumns.SourceOrder,
        EngineColumns.BronzeVersion,
        EngineColumns.IsDeleted,
        EngineColumns.DeletedAt,
        EngineColumns.RunId,
        EngineColumns.BatchSeq
      )
      .collect()
      .toSeq
      .map { row =>
        row.getLong(0) -> Kept(
          row.getString(1),
          Option(row.getTimestamp(2)),
          row.getLong(3),
          row.getBoolean(4),
          Option(row.getTimestamp(5)),
          row.getString(6),
          row.getLong(7)
        )
      }
      .toMap

  private def commitsOf(table: TableLocation): Seq[Commit] =
    DeltaLog.forTable(spark, table.uri).getChanges(0L).toSeq.map { case (version, actions) =>
      Commit(
        version,
        actions.collect { case SetTransaction(app, seq, _) => app -> seq },
        actions.collect { case added: AddFile => added.path },
        actions.collect { case removed: RemoveFile => removed.path },
        actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten,
        actions.collectFirst { case info: CommitInfo => info.operation },
        actions.exists(_.isInstanceOf[Metadata])
      )
    }

  private def lastCommit(table: TableLocation): Commit = commitsOf(table).last

  /** What the session of these tests has set of what a merge sets for itself. */
  private def setInTheSession: Seq[String] =
    OfAMerge.filter(spark.conf.getOption(_).nonEmpty)

  /** A row more of orders, by a writer of the session that says nothing of its own. */
  private def appendWithNoOption(target: TableLocation, id: Long): Unit =
    read(target)
      .limit(1)
      .withColumn("order_id", lit(id))
      .write
      .format("delta")
      .mode("append")
      .save(target.uri)

  private def refusal(body: => Any): RunFailedException = intercept[RunFailedException](body)

  private def merged(result: BatchWrite.Result): Merged = result match {
    case done: Merged => done
    case other => fail(s"the batch was not merged by this write: $other")
  }

  // ---------------------------------------------------------------------------------------------
  // What a merge writes
  // ---------------------------------------------------------------------------------------------

  test("a merge gives the row of a key its change, and adds the row of a key that is not there") {
    val target = made("merged", Change(1, "10", None, 1), Change(2, "20", None, 1))
    val second = batch(orders, 2)

    val result =
      merge(target, second, changes(orders, Change(2, "21", None, 2), Change(3, "30", None, 2)))

    result shouldBe Merged(1L, 0, Some(2L), rowsGiven = Some(2L))
    rowsOf(target) shouldBe Seq(
      ("shop.orders", 1L, "10", 1L),
      ("shop.orders", 2L, "21", 2L),
      ("shop.orders", 3L, "30", 2L)
    )
    // A row says the run and the batch that last wrote it, and the order of its last change.
    val kept = keptOf(target)
    kept(2L) shouldBe Kept("21", None, 2L, deleted = false, None, second.run.toString, 2L)
    kept(3L).run shouldBe second.run.toString
    kept(1L).run should not be second.run.toString

    // One commit: of the rows, under the transaction of the batch, which it says for a reader.
    val commit = lastCommit(target)
    (commit.version, commit.operation) shouldBe ((1L, Some("MERGE")))
    commit.transactions shouldBe Seq(OrdersSilver -> 2L)
    // And the state of the sequence after the batch, as the commit that holds it (ADR-0037 §1).
    commit.userMetadata.value shouldBe
      CommitMetadata(second.run, orders, second.id, state = Some(second.state)).text
    commit.changesMetadata shouldBe false
    delta.lastVersion(target, second.id.app) shouldBe Some(2L)
  }

  test("a change is applied where it is after the row of its key, and nowhere else") {
    val target =
      made("guarded", Guarded.map(c => Change(c.id, "old", c.row._1, c.row._2)): _*)

    val result = merge(
      target,
      batch(orders, 2),
      changes(orders, Guarded.map(c => Change(c.id, "new", c.change._1, c.change._2)): _*)
    )

    // What the commit counts is the rows that it changed: not the changes, nor the rows of a
    // file that it wrote again as they were.
    result shouldBe Merged(
      1L,
      0,
      Some(Guarded.count(_.applied).toLong),
      rowsGiven = Some(Guarded.size.toLong)
    )
    val kept = keptOf(target)
    Guarded.foreach { c =>
      withClue(s"a row of ${c.row} and a change of ${c.change}: ") {
        val row = kept(c.id)
        val expected =
          if (c.applied) ("new", c.change._1, c.change._2, 2L)
          else ("old", c.row._1, c.row._2, 1L)
        (row.amount, row.order, row.version, row.batch) shouldBe expected
      }
    }
  }

  test("a change that says that its row is deleted marks it, and one after it brings it back") {
    val target = made("marked", Change(1, "10", Some(At), 1), Change(2, "20", Some(At), 1))

    // Of two that say so, the one that is after its row marks it, at the moment of its batch.
    merge(
      target,
      batch(orders, 2),
      changes(
        orders,
        Change(1, "11", Some(Later), 2, deleted = true),
        Change(2, "21", Some(Earlier), 2, deleted = true)
      )
    ) shouldBe Merged(1L, 0, Some(1L), rowsGiven = Some(2L))
    val marked = keptOf(target)
    (marked(1L).amount, marked(1L).deleted, marked(1L).deletedAt) shouldBe
      (("11", true, Some(Timestamp.from(mergedAt))))
    (marked(2L).amount, marked(2L).deleted, marked(2L).deletedAt) shouldBe (("20", false, None))

    // A change of the key after the mark is the row from then on: no row is taken away.
    merge(target, batch(orders, 3), changes(orders, Change(1, "12", Some(Latest), 3)))
    val back = keptOf(target)
    (back(1L).amount, back(1L).deleted, back(1L).deletedAt) shouldBe (("12", false, None))
    back.keySet shouldBe Set(1L, 2L)
  }

  test("a merge with no changes is a commit of its transaction, and so is one that applies none") {
    val target = made("nothing", Change(1, "10", Some(At), 5))

    merge(target, batch(orders, 2), changes(orders)) shouldBe Merged(
      1L,
      0,
      Some(0L),
      rowsGiven = Some(0L)
    )
    val empty = lastCommit(target)
    empty.transactions shouldBe Seq(OrdersSilver -> 2L)
    (empty.added, empty.removed) shouldBe ((Nil, Nil))

    merge(target, batch(orders, 3), changes(orders, Change(1, "late", Some(Earlier), 9))) shouldBe
      Merged(2L, 0, Some(0L), rowsGiven = Some(1L))
    lastCommit(target).transactions shouldBe Seq(OrdersSilver -> 3L)

    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L))
    delta.lastVersion(target, TxnAppId.of(orders, Layer.Silver)) shouldBe Some(3L)
  }

  test("a batch that the table has is not merged again, whoever merges it and whatever it has") {
    val target = made("once", Change(1, "10", None, 1))
    val second = batch(orders, 2)
    merge(target, second, changes(orders, Change(1, "11", None, 2))) shouldBe a[Merged]

    // The run that wrote it, one that recovers it, and the batch before it: with other changes.
    merge(target, second, changes(orders, Change(1, "99", None, 9))) shouldBe AlreadyThere(Some(1L))
    merge(target, batch(orders, 2), changes(orders, Change(9, "99", None, 9))) shouldBe
      AlreadyThere(Some(1L))
    merge(target, batch(orders, 1), changes(orders, Change(9, "99", None, 9))) shouldBe
      AlreadyThere(Some(0L))

    versionOf(target.uri) shouldBe 1L
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L))
    setInTheSession shouldBe empty
  }

  test("a column under a name that the merge calls the table or the changes by is as any other") {
    val target = table("silver/shop/named-as-the-merge")
    def named(rows: Change*): DataFrame =
      changes(orders, rows: _*)
        .withColumnRenamed("order_id", BatchWrite.Merge.Given)
        .withColumnRenamed("amount", BatchWrite.Merge.Table)
    rebuild(target, orders, named(Change(1, "10", None, 1), Change(2, "20", None, 1))): Unit

    merge(
      target,
      batch(orders, 2),
      named(Change(2, "21", None, 2), Change(3, "30", None, 2)),
      keys = Seq(BatchWrite.Merge.Given)
    ) shouldBe Merged(1L, 0, Some(2L), rowsGiven = Some(2L))

    read(target)
      .select(BatchWrite.Merge.Given, BatchWrite.Merge.Table)
      .collect()
      .toSeq
      .map(row => row.getLong(0) -> row.getString(1))
      .sorted shouldBe Seq(1L -> "10", 2L -> "21", 3L -> "30")
  }

  // ---------------------------------------------------------------------------------------------
  // The session of a merge
  // ---------------------------------------------------------------------------------------------

  test("the transaction of a merge and what its commit says are off its session after it") {
    val target = made("session", Change(1, "10", None, 1))
    val conf = spark.sessionState.newHadoopConf()
    val key = s"session.${UUID.randomUUID()}/silver"
    val epoch = WriterEpoch(key, 1L)
    val run = RunId.generate()
    WriterEpochs.announce(conf, epoch, run.uuid).epoch shouldBe 1L
    val writer = new SilverWriter(lake, delta, CommitContext.forRun(run.uuid, epoch))
    setInTheSession shouldBe empty

    // After a merge that is committed, an append of the session that says nothing of its own
    // leaves a commit with no transaction, and that says nothing.
    writer.merge(
      target,
      batch(orders, 2, run),
      changes(orders, Change(1, "11", None, 2)),
      Keys
    ) shouldBe a[Merged]
    lastCommit(target).transactions shouldBe Seq(OrdersSilver -> 2L)
    setInTheSession shouldBe empty
    appendWithNoOption(target, 100)
    val afterOne = lastCommit(target)
    (afterOne.version, afterOne.transactions, afterOne.userMetadata) shouldBe ((2L, Nil, None))

    // And after one that fails: the epoch of its run is no longer the one in force, and the
    // LogStore refuses its commit.
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), UUID.randomUUID()).epoch shouldBe 2L
    val failure = intercept[Throwable](
      writer.merge(target, batch(orders, 3, run), changes(orders, Change(1, "12", None, 3)), Keys)
    )
    causesOf(failure).collectFirst { case e: EpochNotInForceException => e.epoch } shouldBe
      Some(epoch)
    versionOf(target.uri) shouldBe 2L
    setInTheSession shouldBe empty
    appendWithNoOption(target, 101)
    val afterFailed = lastCommit(target)
    (afterFailed.version, afterFailed.transactions, afterFailed.userMetadata) shouldBe
      ((3L, Nil, None))

    // The merge after it in the session, under the next number of the sequence, is written,
    // and its commit says its own batch.
    val third = batch(orders, 3)
    merge(target, third, changes(orders, Change(1, "13", None, 3))) shouldBe Merged(
      4L,
      0,
      Some(1L),
      rowsGiven = Some(1L)
    )
    val written = lastCommit(target)
    written.transactions shouldBe Seq(OrdersSilver -> 3L)
    written.userMetadata.value shouldBe
      CommitMetadata(third.run, orders, third.id, state = Some(third.state)).text
    keptOf(target)(1L).amount shouldBe "13"
    setInTheSession shouldBe empty
  }

  test("a session that has what a merge sets for itself is another's, and is not merged in") {
    val target = made("not-its-own", Change(1, "10", None, 1))

    Seq(TransactionApp -> "shop.returns/silver", TransactionVersion -> "7", SaidByCommits -> "x")
      .foreach { case (setting, value) =>
        withClue(s"$setting: ") {
          spark.conf.set(setting, value)
          try {
            an[IllegalStateException] should be thrownBy
              merge(target, batch(orders, 2), changes(orders, Change(1, "11", None, 2)))
            // And it is left as it was: it is not this merge's to take off.
            setInTheSession shouldBe Seq(setting)
            spark.conf.get(setting) shouldBe value
          } finally spark.conf.unset(setting)
        }
      }

    versionOf(target.uri) shouldBe 0L
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L))
  }

  // ---------------------------------------------------------------------------------------------
  // Several sources of one table
  // ---------------------------------------------------------------------------------------------

  test("a merge held to a state that its commit does not say writes nothing, at no version") {
    // The commit of a `MERGE` says the state of its sequence, and the LogStore looks for the
    // one that the run holds it to in the commit as Delta wrote it (ADR-0037 §1): of a range,
    // and of a reconciliation.
    val target =
      made("held-to-its-state", Change(1, "10", Some(At), 1), Change(2, "20", Some(At), 1))
    val second = batch(orders, 2)
    val moved = second.state.copy(watermark = Some(Json.obj("bronze_version" -> Json.fromInt(7))))
    def heldTo(state: CommitMetadata.State, of: SilverBatch): SilverWriter = new SilverWriter(
      lake,
      delta,
      CommitContext.forRun(of.run.uuid),
      held = BatchWrite.Held(None, state = Some(state))
    )
    def notSaid(body: => Any): Option[String] =
      causesOf(intercept[Exception](body)).collectFirst { case e: NotSaidException => e.expected }

    notSaid(
      heldTo(moved, second)
        .merge(target, second, changes(orders, Change(1, "11", Some(At), 2)), Keys)
    ) shouldBe Some(moved.said)
    versionOf(target.uri) shouldBe 0L
    delta.lastVersion(target, second.id.app) shouldBe Some(1L)
    heldTo(second.state, second)
      .merge(target, second, changes(orders, Change(1, "11", Some(At), 2)), Keys) shouldBe
      a[Merged]
    lastCommit(target).userMetadata.flatMap(CommitMetadata.stateOf) shouldBe Some(second.state)

    val third = batch(orders, 3)
    notSaid(
      heldTo(moved, third).reconcile(target, third, keysOf(1), Keys, SaidAt, Margin)
    ) shouldBe Some(moved.said)
    versionOf(target.uri) shouldBe 1L
    delta.lastVersion(target, third.id.app) shouldBe Some(2L)
    heldTo(third.state, third).reconcile(target, third, keysOf(1), Keys, SaidAt, Margin) shouldBe
      a[Reconciled]
    lastCommit(target).userMetadata.flatMap(CommitMetadata.stateOf) shouldBe Some(third.state)
    keptOf(target).view.mapValues(_.deleted).toMap shouldBe Map(1L -> false, 2L -> true)
  }

  test(
    "a merge whose change of the table is more than a commit is read back for is refused, and " +
      "nothing is written"
  ) {
    // A range of Bronze within which very many columns were added: its one commit would say
    // them all, with the state of its sequence, in a line that is read within a limit
    // (ADR-0037 §3).
    val target = made("too-many-added", Change(1, "10", Some(At), 1))
    val before = read(target).columns.toSeq
    val names = (1 to 1500).map(n => f"a_column_that_bronze_took_from_its_source_$n%05d")
    def wide(of: Seq[String]): DataFrame =
      changes(orders, Change(1, "11", Some(At), 2)).select(col("*") +: of.map(lit("x").as(_)): _*)

    val second = batch(orders, 2)
    val refused = intercept[RunFailedException](merge(target, second, wide(names)))
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include(s"the commit of ${second.id} to ${target.uri} would say")
    refused.getMessage should include("Nothing was written, and the batch stays planned")
    refused.getMessage should include("the way on is a table of Silver made anew")
    versionOf(target.uri) shouldBe 0L
    read(target).columns.toSeq shouldBe before
    delta.lastVersion(target, second.id.app) shouldBe Some(1L)

    // Fewer of them at once are added, and their commit says its state, which is read back:
    // by the engine, and by the LogStore that holds the commit to it, however long the commit
    // is within the limit.
    new SilverWriter(
      lake,
      delta,
      CommitContext.forRun(second.run.uuid),
      held = BatchWrite.Held(None, state = Some(second.state))
    ).merge(target, second, wide(names.take(800)), Keys) shouldBe a[Merged]
    lastCommit(target).userMetadata.value.length should be > 60000
    lastCommit(target).userMetadata.flatMap(CommitMetadata.stateOf) shouldBe Some(second.state)
  }

  test("a merge looks at the rows of its source alone, whatever their keys") {
    Seq("by the source" -> BySource, "not partitioned" -> Nil).foreach { case (how, partitionBy) =>
      withClue(s"$how: ") {
        val target = table(s"silver/shop/of-its-source-${partitionBy.size}")
        rebuild(target, orders, changes(orders, Change(1, "10", None, 1)), partitionBy): Unit
        rebuild(target, returns, changes(returns, Change(1, "70", None, 1)), partitionBy): Unit
        val ofReturns = lastCommit(target).added

        merge(
          target,
          batch(orders, 2),
          changes(orders, Change(1, "11", None, 2), Change(2, "20", None, 2))
        ) shouldBe Merged(2L, 0, Some(2L), rowsGiven = Some(2L))

        // The row of the other source with the same key is as it was, in the file that it was.
        rowsOf(target) shouldBe Seq(
          ("shop.orders", 1L, "11", 2L),
          ("shop.orders", 2L, "20", 2L),
          ("shop.returns", 1L, "70", 1L)
        )
        lastCommit(target).removed.intersect(ofReturns) shouldBe empty
      }
    }
  }

  test("a write of another source while a batch is merged does not fail it") {
    val target = made("at-once", Change(1, "10", None, 1))
    rebuild(target, returns, changes(returns, Change(1, "70", None, 1))): Unit
    val ours = batch(orders, 2)

    // The merge is held where it reads its changes, with the table read: the other source
    // merges a batch of its own, from its first line to its last, in a session of its own.
    val outcome = Gate.held {
      merge(
        target,
        ours,
        gated(changes(orders, Change(1, "11", None, 2), Change(2, "20", None, 2)))
      )
    } {
      mergeOfReturns(target, Change(1, "71", None, 2)) shouldBe Merged(
        2L,
        0,
        Some(1L),
        rowsGiven = Some(1L)
      )
    }

    outcome.success.value shouldBe Merged(3L, 0, Some(2L), rowsGiven = Some(2L))
    rowsOf(target) shouldBe Seq(
      ("shop.orders", 1L, "11", 2L),
      ("shop.orders", 2L, "20", 2L),
      ("shop.returns", 1L, "71", 2L)
    )
    setInTheSession shouldBe empty
  }

  test("in a table that is not partitioned by the source it fails it, as a conflict of its run") {
    val target = table("silver/shop/at-once-not-partitioned")
    rebuild(target, orders, changes(orders, Change(1, "10", None, 1)), Nil): Unit
    rebuild(target, returns, changes(returns, Change(1, "70", None, 1)), Nil): Unit
    val ours = batch(orders, 2)
    val ofOurs = Seq(Change(1, "11", None, 2), Change(2, "20", None, 2))

    val outcome = Gate.held(merge(target, ours, gated(changes(orders, ofOurs: _*)))) {
      mergeOfReturns(target, Change(1, "71", None, 2)) shouldBe Merged(
        2L,
        0,
        Some(1L),
        rowsGiven = Some(1L)
      )
    }

    // Delta cannot tell that the rows of the other are none of those that the merge read: what
    // a run takes for a conflict, and tries again within its budget.
    val failure = outcome.failure.exception
    causesOf(failure).exists(_.isInstanceOf[ConcurrentAppendException]) shouldBe true
    Failures.classify(failure).map(_.failure) shouldBe Some(FailureClass.Conflict)
    versionOf(target.uri) shouldBe 2L
    setInTheSession shouldBe empty

    // Tried again, with the table as the other left it, it is written.
    merge(target, ours, changes(orders, ofOurs: _*)) shouldBe Merged(
      3L,
      0,
      Some(2L),
      rowsGiven = Some(2L)
    )
    rowsOf(target) shouldBe Seq(
      ("shop.orders", 1L, "11", 2L),
      ("shop.orders", 2L, "20", 2L),
      ("shop.returns", 1L, "71", 2L)
    )
  }

  /** A batch of returns, merged by a run of its own in a session of its own. */
  private def mergeOfReturns(target: TableLocation, rows: Change*): BatchWrite.Result = {
    val session = spark.newSession()
    val theirs = batch(returns, 2)
    new SilverWriter(
      lake,
      new DeltaTableTransactions(session),
      CommitContext.forRun(theirs.run.uuid)
    ).merge(target, theirs, changesIn(session, returns, rows), Keys)
  }

  // ---------------------------------------------------------------------------------------------
  // A reconciliation of the deletes of a source (ADR-0028 §8)
  // ---------------------------------------------------------------------------------------------

  /** The keys that the source has, as Silver has those of its rows. */
  private def keysOf(ids: Long*): DataFrame = {
    val session = spark
    import session.implicits._
    ids.toDF("order_id")
  }

  private def reconcile(
      target: TableLocation,
      batch: SilverBatch,
      keys: DataFrame,
      asOf: Instant = SaidAt,
      names: Seq[String] = Keys
  ): BatchWrite.Result = writerOf(batch).reconcile(target, batch, keys, names, asOf, Margin)

  test("a row whose key the source does not have is marked, as of its clock less the margin") {
    val target = made(
      "reconciled",
      Change(1, "10", Some(At), 1),
      Change(2, "20", Some(At), 2),
      // With no order of its source, which is before any.
      Change(3, "30", None, 3),
      // Written within the margin before the keys were read, and at the moment that it ends at.
      Change(4, "40", Some(WithinTheMargin), 4),
      Change(5, "50", Some(Marked), 5)
    )
    val second = batch(orders, 2)

    reconcile(target, second, keysOf(1)) shouldBe Reconciled(1L, 0, Some(2L))

    val rows = keptOf(target)
    // Marked: with the moment as its order from then on, when the batch was written as when it
    // was marked, its values, and the version of Bronze that it had.
    Seq(2L -> (("20", 2L)), 3L -> (("30", 3L))).foreach { case (id, (amount, version)) =>
      withClue(s"the row $id: ") {
        rows(id) shouldBe Kept(
          amount,
          Some(Marked),
          version,
          deleted = true,
          Some(Timestamp.from(mergedAt)),
          second.run.toString,
          2L
        )
      }
    }
    // The key that the source has, and the rows that a transaction of the source that the read
    // did not see may have written, are as their batch left them.
    Seq(1L, 4L, 5L).foreach { id =>
      withClue(s"the row $id: ")((rows(id).deleted, rows(id).batch) shouldBe ((false, 1L)))
    }
    rows(4L).order shouldBe Some(WithinTheMargin)
  }

  test("a row that is marked and whose key the source has is back, with the order of its mark") {
    val target = made("back", Change(1, "10", Some(At), 1), Change(2, "20", Some(At), 2))
    reconcile(target, batch(orders, 2), keysOf()): Unit
    keptOf(target).values.map(_.deleted).toSeq shouldBe Seq(true, true)

    // Later, the source has one of them again: the other stays as it was marked, and is not
    // marked again.
    val third = batch(orders, 3, at = mergedAt.plusSeconds(7200))
    reconcile(target, third, keysOf(2), asOf = SaidAt.plusSeconds(7200)) shouldBe
      Reconciled(2L, 0, Some(1L))

    val rows = keptOf(target)
    rows(2L) shouldBe Kept("20", Some(Marked), 2L, deleted = false, None, third.run.toString, 3L)
    (rows(1L).deleted, rows(1L).order, rows(1L).batch) shouldBe ((true, Some(Marked), 2L))
    rows(1L).deletedAt shouldBe Some(Timestamp.from(mergedAt))
  }

  test("a key marked, written again and reconciled again before its image comes has its values") {
    // ADR-0028 §8: the source deletes the key, a reconciliation marks it, the source writes it
    // again, and a second reconciliation runs before the image of that reaches Silver, which
    // is behind Bronze, as Bronze is behind the source.
    val target = made("twice", Change(1, "before it was deleted", Some(At), 1))
    reconcile(target, batch(orders, 2), keysOf()): Unit
    val writtenAgain = Timestamp.from(SaidAt.plusSeconds(300))
    // An hour after it was written again: the moment of this one, less the margin, is after it.
    reconcile(target, batch(orders, 3), keysOf(1), asOf = SaidAt.plusSeconds(3900)): Unit
    val back = keptOf(target)(1L)
    (back.deleted, back.amount, back.order) shouldBe ((
      false,
      "before it was deleted",
      Some(Marked)
    ))

    // The image is after the mark, whose order the row kept, and is applied: with the moment of
    // the second reconciliation as its order, the row would keep the values of before.
    merge(
      target,
      batch(orders, 4),
      changes(orders, Change(1, "as it was written again", Some(writtenAgain), 7))
    ) shouldBe Merged(3L, 0, Some(1L), rowsGiven = Some(1L))
    val now = keptOf(target)(1L)
    (now.deleted, now.amount, now.order, now.version) shouldBe
      ((false, "as it was written again", Some(writtenAgain), 7L))
  }

  test("an image from before a mark does not bring its row back, and one after it does") {
    val target = made("waited", Change(1, "10", Some(Earlier), 1))
    reconcile(target, batch(orders, 2), keysOf()): Unit

    // It waited in Bronze: read before the delete, and applied after the mark.
    merge(target, batch(orders, 3), changes(orders, Change(1, "late", Some(At), 9))) shouldBe
      Merged(2L, 0, Some(0L), rowsGiven = Some(1L))
    val still = keptOf(target)(1L)
    (still.deleted, still.amount, still.order) shouldBe ((true, "10", Some(Marked)))

    val after = Timestamp.from(SaidAt.plusSeconds(60))
    merge(target, batch(orders, 4), changes(orders, Change(1, "new", Some(after), 10))): Unit
    val back = keptOf(target)(1L)
    (back.deleted, back.amount, back.order, back.deletedAt) shouldBe
      ((false, "new", Some(after), None))
  }

  test("a reconciliation that finds nothing is a commit of its transaction alone, made once") {
    val target = made("as-it-is", Change(1, "10", Some(At), 1), Change(2, "20", Some(At), 2))
    val second = batch(orders, 2)

    reconcile(target, second, keysOf(1, 2, 3)) shouldBe Reconciled(1L, 0, Some(0L))

    val commit = lastCommit(target)
    commit.transactions shouldBe Seq(OrdersSilver -> 2L)
    (commit.added, commit.removed) shouldBe ((Nil, Nil))
    // It says what the source said the time was, with its run and its batch, and leaves nothing
    // of itself in its session.
    commit.userMetadata.value shouldBe
      CommitMetadata(
        second.run,
        orders,
        second.id,
        sourceClock = Some(SaidAt),
        state = Some(second.state)
      ).text
    commit.userMetadata.value should include(""""source_clock":"2026-12-02T12:00:00Z"""")
    setInTheSession shouldBe empty

    // The batch that the table has is not written again, whatever keys it is given.
    reconcile(target, batch(orders, 2), keysOf()) shouldBe AlreadyThere(Some(1L))
    keptOf(target).values.map(_.deleted).toSeq shouldBe Seq(false, false)
  }

  test("a reconciliation looks at the rows of its source alone, and by every column of its key") {
    val target = made("of-its-source", Change(1, "10", Some(At), 1), Change(2, "20", Some(At), 1))
    rebuild(target, returns, changes(returns, Change(2, "70", Some(At), 1))): Unit

    reconcile(target, batch(orders, 2), keysOf(1)): Unit

    // The row of returns under the key that orders no longer has is as it was, and no file of
    // its partition is in the commit.
    val commit = lastCommit(target)
    (commit.added ++ commit.removed).filterNot(
      _.startsWith(s"${EngineColumns.SourceId}=shop.orders/")
    ) shouldBe empty
    rowsOf(target) shouldBe Seq(
      ("shop.orders", 1L, "10", 1L),
      ("shop.orders", 2L, "20", 2L),
      ("shop.returns", 2L, "70", 1L)
    )
    read(target).where(col(EngineColumns.IsDeleted)).count() shouldBe 1

    // A key of two columns: the row that has one of them and not the other is not the source's.
    val pairs = made("of-two-columns", Change(1, "10", Some(At), 1), Change(2, "20", Some(At), 1))
    val has = keysOf(1, 2).withColumn("amount", lit("10"))
    reconcile(pairs, batch(orders, 2), has, names = Seq("order_id", "amount")): Unit
    keptOf(pairs).map { case (id, row) => id -> row.deleted } shouldBe Map(1L -> false, 2L -> true)
  }

  test("a write of another source that fails a reconciliation leaves it to mark the same again") {
    val target = table("silver/shop/reconciled-at-once")
    rebuild(
      target,
      orders,
      changes(orders, Change(1, "10", Some(At), 1), Change(2, "20", Some(At), 1)),
      Nil
    ): Unit
    rebuild(target, returns, changes(returns, Change(1, "70", None, 1)), Nil): Unit
    val ours = batch(orders, 2)

    // Held where it reads its keys, once it has read its table, while returns are merged.
    val outcome = Gate.held(reconcile(target, ours, gated(keysOf(1)))) {
      mergeOfReturns(target, Change(1, "71", None, 2)): Unit
    }

    val failure = outcome.failure.exception
    causesOf(failure).exists(_.isInstanceOf[ConcurrentAppendException]) shouldBe true
    Failures.classify(failure).map(_.failure) shouldBe Some(FailureClass.Conflict)
    read(target).where(col(EngineColumns.IsDeleted)).count() shouldBe 0
    setInTheSession shouldBe empty

    // Tried again from the same keys, with the table as the other left it.
    reconcile(target, ours, keysOf(1)) shouldBe Reconciled(3L, 0, Some(1L))
    keptOf(target).map { case (id, row) => id -> row.deleted } shouldBe Map(1L -> false, 2L -> true)
    rowsOf(target) should contain(("shop.returns", 1L, "71", 2L))
  }

  test("a rebuild that keeps what a reconciliation marked marks what Bronze has no image after") {
    val rows =
      (1 to 8).map(id => Change(id.toLong, s"${id}0", if (id == 5) None else Some(At), id.toLong))
    val target = made("kept", rows: _*)
    // Every key but the first is gone from the source, and marked.
    reconcile(target, batch(orders, 2), keysOf(1)): Unit
    keptOf(target).count(_._2.deleted) shouldBe 7

    // What Bronze has by the time of a rebuild, which no reconciliation wrote to.
    val third = batch(orders, 3, at = mergedAt.plusSeconds(3600))
    val writtenAgain = Timestamp.from(SaidAt.plusSeconds(60))
    val ofBronze = changes(
      orders,
      Change(1, "11", Some(Later), 9),
      // An image that came after the mark, and is older than it by its source.
      Change(2, "late", Some(Latest), 9),
      // The source wrote the key again, after the mark.
      Change(3, "again", Some(writtenAgain), 9),
      // Bronze has no row of the key 4.
      Change(5, "50", None, 5),
      Change(6, "60", Some(At), 6),
      // At the moment of the mark itself: the version of Bronze says which is the later.
      Change(7, "at it", Some(Marked), 9),
      Change(8, "at it", Some(Marked), 8),
      Change(9, "new", Some(At), 9)
    )
    writerOf(third).rebuild(target, third, ofBronze, BySource, sharing(orders), Some(Keys)) shouldBe
      a[BatchWrite.Written]

    val kept = keptOf(target)
    kept.keySet shouldBe Set(1L, 2L, 3L, 5L, 6L, 7L, 8L, 9L)
    // Marked still: with the values of the last image that Bronze has, the order of the mark
    // by the source and by Bronze, and the moment at which the reconciliation marked it.
    Seq(2L -> "late", 5L -> "50", 6L -> "60", 8L -> "at it").foreach { case (id, amount) =>
      withClue(s"the row $id: ") {
        kept(id) shouldBe Kept(
          amount,
          Some(Marked),
          id,
          deleted = true,
          Some(Timestamp.from(mergedAt)),
          third.run.toString,
          3L
        )
      }
    }
    // Back: the image is after the mark, and is the row.
    Seq(3L -> Some(writtenAgain), 7L -> Some(Marked)).foreach { case (id, order) =>
      withClue(s"the row $id: ") {
        (kept(id).deleted, kept(id).order, kept(id).version, kept(id).deletedAt) shouldBe
          ((false, order, 9L, None))
      }
    }
    Seq(1L, 9L).foreach(id => withClue(s"the row $id: ")(kept(id).deleted shouldBe false))

    // A rebuild that is told to keep nothing, as the first of a source and the one after a
    // reset, has every row as Bronze gives it.
    val fourth = batch(orders, 4)
    writerOf(fourth).rebuild(target, fourth, ofBronze, BySource, sharing(orders)): Unit
    keptOf(target).values.count(_.deleted) shouldBe 0
  }

  test("a reconciliation makes no table, and takes no keys that lack a column of the key") {
    val gone = table("silver/shop/never-made")
    val second = batch(orders, 2)
    val refused = refusal(reconcile(gone, second, keysOf(1)))
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage shouldBe
      s"the table at ${gone.uri} is not there, and ${second.id} holds the rows that it has of " +
      "shop.orders to the keys that the source has: the table that Silver made of the source " +
      "is gone, and with it the rows of every batch before this one. Nothing was written, and " +
      "the batch stays planned. The way on is to give it up (abandon-batch --layer silver) and " +
      "to reset the state of the source in Silver (reset-state --layer silver): the next run " +
      "makes the table again from all that Bronze has of the source"

    val target = made("mistaken", Change(1, "10", Some(At), 1))
    an[IllegalArgumentException] should be thrownBy
      reconcile(target, batch(orders, 2), keysOf(1), names = Seq("order_id", "line"))
    an[IllegalArgumentException] should be thrownBy
      new SilverWriter(lake, delta, CommitContext.forRun(UUID.randomUUID()))
        .reconcile(target, batch(orders, 2), keysOf(1), Keys, SaidAt, Margin)
    lastCommit(target).version shouldBe 0L
  }

  // ---------------------------------------------------------------------------------------------
  // The columns of the changes, and those of the table
  // ---------------------------------------------------------------------------------------------

  test("a column that Bronze took is added in the commit of the rows; one they lack has nothing") {
    val target = made("columns-change", Change(1, "10", None, 1), Change(2, "20", None, 1))
    def noted(rows: Change*): DataFrame = changes(orders, rows: _*).withColumn("note", lit("n"))
    def notesOf: Seq[(Long, Option[String])] =
      read(target)
        .select("order_id", "note")
        .collect()
        .toSeq
        .map(row => row.getLong(0) -> Option(row.getString(1)))
        .sorted

    // A column more: added after those of the table, by the one commit of the rows.
    val second = batch(orders, 2)
    val added = merged(merge(target, second, noted(Change(2, "21", None, 2))))
    (added.version, added.rows) shouldBe ((1L, Some(1L)))
    added.change.added.map(f => f.name -> f.dataType) shouldBe Vector("note" -> StringType)
    read(target).columns.last shouldBe "note"
    val commit = lastCommit(target)
    (commit.changesMetadata, commit.transactions) shouldBe ((true, Seq(OrdersSilver -> 2L)))
    // Which says what the rows changed of the table, with its batch.
    commit.userMetadata.value shouldBe
      CommitMetadata(second.run, orders, second.id, added.change, state = Some(second.state)).text
    added.change.isEmpty shouldBe false
    notesOf shouldBe Seq(1L -> None, 2L -> Some("n"))

    // Changes that lack it: the row that one changes is its change, with nothing there, and so
    // is the one that it adds. Nothing of the table changes.
    val lacking = merged(
      merge(
        target,
        batch(orders, 3),
        changes(orders, Change(2, "22", None, 3), Change(3, "30", None, 3))
      )
    )
    lacking.change.missing shouldBe Vector("note")
    lacking.change.changesTable shouldBe false
    lastCommit(target).changesMetadata shouldBe false
    notesOf shouldBe Seq(1L -> None, 2L -> None, 3L -> None)
  }

  test("a narrower type is cast to that of the table; a wider one, and any other, is not merged") {
    val target = table("silver/shop/types")
    def typed(amount: Long, as: String, version: Long): DataFrame =
      changes(orders, Change(1, "", None, version)).withColumn("amount", lit(amount).cast(as))
    def amount: Long = read(target).select("amount").head().getAs[Number](0).longValue
    rebuild(target, orders, typed(10, "int", 1)): Unit

    // A short in a column of ints: cast, with nothing of the table changed.
    val narrower = merged(merge(target, batch(orders, 2), typed(11, "smallint", 2)))
    narrower.change.changesTable shouldBe false
    read(target).schema("amount").dataType shouldBe IntegerType
    amount shouldBe 11L

    // A long: only a rebuild widens a column, and no range of Bronze that is read as change
    // data has one that was widened. Nothing is turned on for it, and nothing written.
    an[IllegalStateException] should be thrownBy
      merge(target, batch(orders, 3), typed(Long.MaxValue, "bigint", 3))
    delta.shapeOf(target).value.typeWidening shouldBe TableShape.TypeWidening.Unset

    // A text: no widening of an int, nor it of a text.
    val refused = refusal(merge(target, batch(orders, 3), typed(12, "string", 3)))
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("amount")
    refused.getMessage should include("nothing was written")

    versionOf(target.uri) shouldBe 1L
    read(target).schema("amount").dataType shouldBe IntegerType
    amount shouldBe 11L
    setInTheSession shouldBe empty
  }

  test("a column that another writer adds after the changes were held to the table has nothing") {
    val target = made("added-after-shape", Change(1, "10", None, 1))
    var shapes = 0
    val held = batch(orders, 2)
    val writer = new SilverWriter(
      lake,
      delta,
      CommitContext.forRun(held.run.uuid),
      afterShape = () => {
        shapes += 1
        // Once the changes of the first attempt are held to the table, and before the
        // transaction of their merge starts: the window that Delta does not look at (ADR-0026).
        if (shapes == 1)
          spark.sql(s"ALTER TABLE delta.`${target.uri}` ADD COLUMNS (note STRING)").collect(): Unit
      }
    )

    val written =
      merged(writer.merge(target, held, changes(orders, Change(1, "11", None, 2)), Keys))

    // The LogStore refuses the commit for its base, and the changes, held to the table again,
    // have nothing in the column that they lack: once.
    shapes shouldBe 2
    (written.version, written.conflicts, written.change.missing) shouldBe ((2L, 1, Vector("note")))
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L))
    read(target).select("note").head().isNullAt(0) shouldBe true
    setInTheSession shouldBe empty
  }

  /**
   * Changes with a struct, an array of it and a map of it under `k`, of the fields in SQL, and
   * none of them in the change of `none`.
   */
  private def nestedOf(rows: DataFrame, fields: String, none: Long = -1L): DataFrame = {
    def unless(value: String) = expr(s"CASE WHEN order_id = $none THEN NULL ELSE $value END")
    rows
      .withColumn("s", unless(s"named_struct($fields)"))
      .withColumn("l", unless(s"array(named_struct($fields))"))
      .withColumn("m", unless(s"map('k', named_struct($fields))"))
  }

  /** By key: the fields `a` and `b` of the struct, of the array and of the map. */
  private def fieldsOf(table: TableLocation): Map[Long, Seq[Option[String]]] =
    read(table)
      .selectExpr("order_id", "s.a", "s.b", "l[0].a", "l[0].b", "m['k'].a", "m['k'].b")
      .collect()
      .toSeq
      .map(row => row.getLong(0) -> (1 to 6).map(i => Option(row.getString(i))))
      .toMap

  test("a field that Bronze took within a struct, an array or a map is added by the merge") {
    val target = table("silver/shop/fields-change")
    val first = changes(orders, Change(1, "10", None, 1), Change(2, "20", None, 1))
    rebuild(target, orders, nestedOf(first, "'a', 'one'")): Unit

    // A field more, written before the field of the table: added at the end of its struct, each
    // value in its own field, by the one commit of the rows.
    val second = batch(orders, 2)
    val added = merged(
      merge(
        target,
        second,
        nestedOf(
          changes(orders, Change(2, "21", None, 2), Change(3, "30", None, 2)),
          "'b', 'x', 'a', 'two'",
          none = 3
        )
      )
    )
    (added.version, added.rows) shouldBe ((1L, Some(2L)))
    added.change.within.added.map(a => a.at.shown -> a.dataType) shouldBe
      Vector("s.b" -> StringType, "l.{element}.b" -> StringType, "m.{value}.b" -> StringType)
    read(target).schema("s").dataType.sql shouldBe "STRUCT<a: STRING, b: STRING>"
    read(target).schema("l").dataType.sql shouldBe "ARRAY<STRUCT<a: STRING, b: STRING>>"
    read(target).schema("m").dataType.sql shouldBe "MAP<STRING, STRUCT<a: STRING, b: STRING>>"
    val commit = lastCommit(target)
    (commit.changesMetadata, commit.transactions) shouldBe ((true, Seq(OrdersSilver -> 2L)))
    commit.userMetadata.value shouldBe
      CommitMetadata(second.run, orders, second.id, added.change, state = Some(second.state)).text
    commit.userMetadata.value should include(
      """"within":{"added":[{"name":"s","path":["b"],"type":"STRING"}"""
    )
    // The row that the merge did not change has nothing in it, and what is null stays null.
    fieldsOf(target) shouldBe Map(
      1L -> Seq.fill(3)(Seq(Some("one"), None)).flatten,
      2L -> Seq.fill(3)(Seq(Some("two"), Some("x"))).flatten,
      3L -> Seq.fill(6)(None)
    )
    read(target)
      .where("order_id = 3")
      .selectExpr("s IS NULL", "l IS NULL", "m IS NULL")
      .head() shouldBe
      Row(true, true, true)

    // Changes that lack it: the row that one changes has nothing in it, and nothing of the table
    // changes.
    val lacking = merged(
      merge(
        target,
        batch(orders, 3),
        nestedOf(changes(orders, Change(2, "22", None, 3)), "'a', 'tres'")
      )
    )
    lacking.change.within.missing
      .map(_.shown) shouldBe Vector("s.b", "l.{element}.b", "m.{value}.b")
    lacking.change.changesTable shouldBe false
    lastCommit(target).changesMetadata shouldBe false
    fieldsOf(target)(2L) shouldBe Seq.fill(3)(Seq(Some("tres"), None)).flatten
    setInTheSession shouldBe empty
  }

  // ---------------------------------------------------------------------------------------------
  // What is refused, with nothing written
  // ---------------------------------------------------------------------------------------------

  test("a table that is not there is refused: a merge makes none") {
    val target = table("silver/shop/not-there")

    val refused =
      refusal(merge(target, batch(orders, 2), changes(orders, Change(1, "10", None, 2))))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("is not there")
    refused.getMessage should include("Nothing was written")
    delta.shapeOf(target) shouldBe None
    setInTheSession shouldBe empty
  }

  test("changes that say nothing of their key, or a run that is not the writer's, are mistakes") {
    val target = made("not-changes", Change(1, "10", None, 1))
    val second = batch(orders, 2)

    val noKey = the[IllegalArgumentException] thrownBy
      merge(target, second, changes(orders, Change(1, "11", None, 2)), keys = Seq("order_number"))
    noKey.getMessage should include("order_number")

    val noVersion = the[IllegalArgumentException] thrownBy
      merge(
        target,
        second,
        changes(orders, Change(1, "11", None, 2)).drop(EngineColumns.BronzeVersion)
      )
    noVersion.getMessage should include(EngineColumns.BronzeVersion)

    an[IllegalArgumentException] should be thrownBy
      new SilverWriter(lake, delta, CommitContext.forRun(UUID.randomUUID()))
        .merge(target, second, changes(orders, Change(1, "11", None, 2)), Keys)

    versionOf(target.uri) shouldBe 0L
  }

  test("a table outside the lake is refused, and nothing is merged there") {
    val outside = Files.createDirectories(workDir.resolve("elsewhere-merged"))
    Files.createDirectories(lakeDirectory.resolve("silver"))
    Files.createSymbolicLink(lakeDirectory.resolve("silver/linked-out-merged"), outside)
    val target = table("silver/linked-out-merged/orders")

    val refused =
      refusal(merge(target, batch(orders, 2), changes(orders, Change(1, "10", None, 2))))

    refused.failure shouldBe FailureClass.Permanent
    Files.list(outside).count() shouldBe 0L
  }
}

object SilverMergeSpec {

  private val BySource: Seq[String] = Seq(EngineColumns.SourceId)
  private val Keys: Seq[String] = Seq("order_id")
  private val OrdersSilver = "shop.orders/silver"

  private val Earlier = Timestamp.from(Instant.parse("2026-11-29T08:00:00Z"))
  private val At = Timestamp.from(Instant.parse("2026-11-30T08:00:00Z"))
  private val Later = Timestamp.from(Instant.parse("2026-12-01T08:00:00Z"))
  private val Latest = Timestamp.from(Instant.parse("2026-12-02T08:00:00Z"))

  /**
   * What the source said the time was before the keys of a reconciliation were read, how long a
   * transaction of it may take to commit, and the moment that a mark has as its order: the one
   * less the other. And a moment within the margin.
   */
  private val SaidAt = Instant.parse("2026-12-02T12:00:00Z")
  private val Margin = 10.minutes
  private val Marked = Timestamp.from(Instant.parse("2026-12-02T11:50:00Z"))
  private val WithinTheMargin = Timestamp.from(Instant.parse("2026-12-02T11:55:00Z"))

  /** The settings of a session that a merge sets for itself, and takes off (ADR-0028 §5). */
  private val TransactionApp = "spark.databricks.delta.write.txnAppId"
  private val TransactionVersion = "spark.databricks.delta.write.txnVersion"
  private val SaidByCommits = "spark.databricks.delta.commitInfo.userMetadata"
  private val OfAMerge = Seq(TransactionApp, TransactionVersion, SaidByCommits)

  /** A change of a key: its value, the order of its source, its version of Bronze, its kind. */
  final private case class Change(
      id: Long,
      amount: String,
      order: Option[Timestamp],
      version: Long,
      deleted: Boolean = false
  )

  /** A row of a table, with what the engine says of it. */
  final private case class Kept(
      amount: String,
      order: Option[Timestamp],
      version: Long,
      deleted: Boolean,
      deletedAt: Option[Timestamp],
      run: String,
      batch: Long
  )

  final private case class Commit(
      version: Long,
      transactions: Seq[(String, Long)],
      added: Seq[String],
      removed: Seq[String],
      userMetadata: Option[String],
      operation: Option[String],
      changesMetadata: Boolean
  )

  /**
   * A row that a table has, a change of its key, and whether the change is after the row
   * (ADR-0028 §4): each by the order of its source, if it has one, and its version of Bronze.
   */
  final private case class Case(
      id: Long,
      row: (Option[Timestamp], Long),
      change: (Option[Timestamp], Long),
      applied: Boolean
  )

  private val Guarded: Seq[Case] = Seq(
    // Neither has an order of its source: the version of Bronze says, and the same is not after.
    Case(1, (None, 5), (None, 6), applied = true),
    Case(2, (None, 5), (None, 5), applied = false),
    Case(3, (None, 5), (None, 4), applied = false),
    // An order is after none, on either side, whatever the versions.
    Case(4, (None, 5), (Some(At), 1), applied = true),
    Case(5, (Some(At), 5), (None, 9), applied = false),
    // Two orders: the later, whatever the versions.
    Case(6, (Some(At), 5), (Some(Later), 1), applied = true),
    Case(7, (Some(At), 5), (Some(Earlier), 9), applied = false),
    // One order: the version of Bronze says, and the same change is not applied again.
    Case(8, (Some(At), 5), (Some(At), 6), applied = true),
    Case(9, (Some(At), 5), (Some(At), 5), applied = false),
    Case(10, (Some(At), 5), (Some(At), 4), applied = false)
  )

  /**
   * Holds a write where it reads its rows, once it has read its table, while another writes
   * (`held`): what `HeldCommit` does at the commit of a write, for a store that these tests do
   * not have. The rows of the write pass a gate (`gated`), which is of the whole JVM: one write
   * is held at a time.
   */
  private object Gate {

    @volatile private var reached = new CountDownLatch(0)
    @volatile private var opened = new CountDownLatch(0)

    /** What a row of a held write does where it is read: says so, and waits to be let go. */
    def pass(): Unit = {
      reached.countDown()
      if (!opened.await(2, TimeUnit.MINUTES))
        throw new IllegalStateException("the held write was never let go")
    }

    /**
     * Runs `ours` on a thread of its own, holds it where it reads its rows while `theirs` runs
     * on the thread of the caller, and lets it go on.
     *
     * @return what came of `ours`
     */
    def held[A](ours: => A)(theirs: => Any): Try[A] = {
      reached = new CountDownLatch(1)
      opened = new CountDownLatch(1)
      try {
        val outcome = Future(ours)(ExecutionContext.global)
        val deadline = System.nanoTime() + 2.minutes.toNanos
        while (reached.getCount > 0 && !outcome.isCompleted && System.nanoTime() < deadline)
          reached.await(50, TimeUnit.MILLISECONDS): Unit
        if (reached.getCount > 0)
          throw new IllegalStateException(s"the write read no row to be held at: ${outcome.value}")
        try theirs: Unit
        finally opened.countDown()
        Try(Await.result(outcome, 2.minutes))
      } finally opened.countDown()
    }
  }

  private val throughTheGate: UserDefinedFunction = udf { (id: Long) =>
    Gate.pass()
    id
  }

  /** Changes whose rows are held at the gate where they are read, in one task. */
  private def gated(changes: DataFrame): DataFrame =
    changes.coalesce(1).withColumn("order_id", throughTheGate(col("order_id")))
}
