package lakehouse.ingestion.it.silver

import java.nio.file.{Files, Path => LocalPath}
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

import io.circe.Json
import lakehouse.ingestion.core.config.{
  EngineColumns,
  PathTableLocator,
  RelativePath,
  RootUri,
  SourceId,
  StatisticsColumns,
  TableLocation
}
import lakehouse.ingestion.core.control.{
  BatchId,
  BatchSeq,
  FailureClass,
  Layer,
  RunId,
  TableChange,
  TxnAppId
}
import lakehouse.ingestion.engine.delta.BatchWrite.{AlreadyThere, Written}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  Lake,
  SchemaChange,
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
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, RemoveFile, SetTransaction}
import org.apache.spark.sql.functions.{col, expr, lit}
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StringType, TimestampType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * The writer of Silver on real tables, through the coordinated LogStore (ADR-0028 §9): what a
 * rebuild writes of a batch, that it puts it in place of the rows of its source and of no
 * other, that it writes it once, and what it refuses before it writes anything.
 */
final class SilverWriterSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with CoordinatedDeltaSuite {

  import SilverWriterSpec._

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())
  private lazy val delta = new DeltaTableTransactions(spark)

  private val orders = SourceId.parse("shop.orders").value
  private val returns = SourceId.parse("shop.returns").value
  private val writtenAt = Instant.parse("2026-12-01T10:15:30.123456Z")

  private def table(name: String): TableLocation = locator.locate(RelativePath.parse(name).value)

  private def batch(source: SourceId, seq: Long, run: RunId = RunId.generate()): SilverBatch =
    SilverBatch(
      run,
      source,
      BatchId(TxnAppId.of(source, Layer.Silver), BatchSeq.of(seq).value),
      writtenAt,
      SaidByHand.NoWatermark
    )

  private def writerOf(batch: SilverBatch): SilverWriter =
    new SilverWriter(lake, delta, CommitContext.forRun(batch.run.uuid))

  /** The other of the two sources of these tables, which share them unless a test says not. */
  private def sharing(source: SourceId): Seq[SourceId] = Seq(orders, returns).filterNot(_ == source)

  private def rebuild(
      table: TableLocation,
      batch: SilverBatch,
      changes: DataFrame,
      partitionBy: Seq[String] = BySource,
      others: Option[Seq[SourceId]] = None
  ): BatchWrite.Result =
    writerOf(batch).rebuild(
      table,
      batch,
      changes,
      partitionBy,
      others.getOrElse(sharing(batch.source))
    )

  /** Changes of a source as `SilverChanges` gives them: a key, a value, and what a change says. */
  private def changes(source: SourceId, rows: Change*): DataFrame = {
    val session = spark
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

  private def read(table: TableLocation): DataFrame = spark.read.format("delta").load(table.uri)

  /** The rows of a table, by their source and their key: the value, and the batch that wrote. */
  private def rowsOf(table: TableLocation): Seq[(String, Long, String, Long)] =
    read(table)
      .select(EngineColumns.SourceId, "order_id", "amount", EngineColumns.BatchSeq)
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getLong(1), row.getString(2), row.getLong(3)))
      .sorted

  private def lastCommit(table: TableLocation): Commit = {
    val (version, actions) = DeltaLog.forTable(spark, table.uri).getChanges(0L).toSeq.last
    Commit(
      version,
      actions.collect { case SetTransaction(app, seq, _) => app -> seq },
      actions.collect { case added: AddFile => added.path },
      actions.collect { case removed: RemoveFile => removed.path },
      actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten
    )
  }

  /** What the commit of a version says of itself, and the transactions that it holds. */
  private def saidAt(table: TableLocation, version: Long): (Option[String], Seq[(String, Long)]) = {
    val actions = DeltaLog.forTable(spark, table.uri).getChanges(version).next()._2
    (
      actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten,
      actions.collect { case SetTransaction(app, seq, _) => app -> seq }
    )
  }

  /**
   * What a commit that changes the table for a batch says of itself (discovery §17, P11.4), and
   * the transactions that it holds: none.
   */
  private def changing(batch: SilverBatch, change: TableChange): (Option[String], Seq[Nothing]) =
    (Some(CommitMetadata(batch.run, batch.source, batch.id, tableChange = Some(change)).text), Nil)

  private def refusal(body: => Any): RunFailedException = intercept[RunFailedException](body)

  // ---------------------------------------------------------------------------------------------
  // What a rebuild writes
  // ---------------------------------------------------------------------------------------------

  test("a rebuild makes the table that is not there, with what the engine says of every row") {
    val target = table("silver/shop/made")
    val first = batch(orders, 1)

    val result = rebuild(
      target,
      first,
      changes(orders, Change(1, "10", Some(At), 7), Change(2, "20", None, 9, deleted = true))
    )

    result shouldBe Written(0L, 0, Some(2L))
    // The columns of the changes, and then those that the write adds.
    read(target).columns.toSeq shouldBe Seq(
      "order_id",
      "amount",
      EngineColumns.SourceId,
      EngineColumns.SourceOrder,
      EngineColumns.BronzeVersion,
      EngineColumns.IsDeleted,
      EngineColumns.DeletedAt,
      EngineColumns.RunId,
      EngineColumns.BatchSeq
    )
    read(target).schema(EngineColumns.DeletedAt).dataType shouldBe TimestampType
    read(target).schema(EngineColumns.RunId).dataType shouldBe StringType
    read(target).schema(EngineColumns.BatchSeq).dataType shouldBe LongType
    DeltaLog.forTable(spark, target.uri).update().metadata.partitionColumns shouldBe BySource

    val written = read(target)
      .select(
        "order_id",
        EngineColumns.SourceOrder,
        EngineColumns.BronzeVersion,
        EngineColumns.IsDeleted,
        EngineColumns.DeletedAt,
        EngineColumns.RunId,
        EngineColumns.BatchSeq
      )
      .collect()
      .toSeq
      .sortBy(_.getLong(0))
    // A row that is live has no moment of a delete; one that is marked has that of its batch.
    written.map(row => (row.getLong(0), Option(row.getTimestamp(1)), row.getLong(2))) shouldBe
      Seq((1L, Some(At), 7L), (2L, None, 9L))
    written.map(row => (row.getBoolean(3), Option(row.getTimestamp(4)))) shouldBe
      Seq((false, None), (true, Some(Timestamp.from(writtenAt))))
    written.map(row => (row.getString(5), row.getLong(6))).distinct shouldBe
      Seq((first.run.toString, 1L))
  }

  test("the commit of a rebuild names its batch, as a transaction and for whoever reads it") {
    val target = table("silver/shop/named")
    val first = batch(orders, 3)
    rebuild(target, first, changes(orders, Change(1, "10", None, 7)))

    val commit = lastCommit(target)
    commit.transactions shouldBe Seq("shop.orders/silver" -> 3L)
    // What every commit of the engine says of itself: its run, its source and its batch. And
    // the state of the sequence after the batch, as the commit that holds it (ADR-0037 §1).
    commit.userMetadata.value shouldBe
      CommitMetadata(first.run, orders, first.id, state = Some(first.state)).text
    commit.userMetadata.value should include(s""""run_id":"${first.run}"""")
    commit.userMetadata.value should include(""""txn_app_id":"shop.orders/silver","batch_seq":3""")
    delta.lastVersion(target, first.id.app) shouldBe Some(3L)
  }

  // ---------------------------------------------------------------------------------------------
  // In place of the rows of its source, and of no other
  // ---------------------------------------------------------------------------------------------

  test("a rebuild takes the place of every row of its source, whatever batch wrote it") {
    val target = table("silver/shop/in-place")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))
    rebuild(target, batch(orders, 2), changes(orders, Change(2, "20", None, 2)))
    rowsOf(target) shouldBe Seq(("shop.orders", 2L, "20", 2L))

    val third = rebuild(
      target,
      batch(orders, 3),
      changes(orders, Change(2, "21", None, 3), Change(3, "30", None, 3))
    )

    third shouldBe Written(2L, 0, Some(2L))
    rowsOf(target) shouldBe Seq(("shop.orders", 2L, "21", 3L), ("shop.orders", 3L, "30", 3L))
    // One commit: the files of before taken away, and those of the batch added.
    val commit = lastCommit(target)
    commit.transactions shouldBe Seq("shop.orders/silver" -> 3L)
    commit.removed should have size 1
    commit.added should not be empty
  }

  test("it takes no row of another source of the table, partitioned by the source or not") {
    Seq(BySource, Seq("order_id"), Nil).foreach { by =>
      withClue(s"partitioned by ${by.mkString("(", ", ", ")")}: ") {
        val target = table(s"silver/shop/beside-${UUID.randomUUID()}")
        rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)), by)
        rebuild(target, batch(returns, 1), changes(returns, Change(1, "70", None, 1)), by)

        rebuild(target, batch(orders, 2), changes(orders, Change(1, "11", None, 2)), by)

        rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L), ("shop.returns", 1L, "70", 1L))
        DeltaLog.forTable(spark, target.uri).update().metadata.partitionColumns shouldBe by
        // Each has its sequence in the table, under numbers of its own.
        delta.lastVersion(target, TxnAppId.of(orders, Layer.Silver)) shouldBe Some(2L)
        delta.lastVersion(target, TxnAppId.of(returns, Layer.Silver)) shouldBe Some(1L)
      }
    }
  }

  test("a rebuild with no changes is a commit: of the rows taken away, or of nothing") {
    val target = table("silver/shop/emptied")
    // It makes the table that is not there, with the columns that its rows would have.
    rebuild(target, batch(orders, 1), changes(orders)) shouldBe Written(0L, 0, Some(0L))
    read(target).columns should contain allOf ("order_id", EngineColumns.BatchSeq)
    delta.lastVersion(target, TxnAppId.of(orders, Layer.Silver)) shouldBe Some(1L)

    rebuild(target, batch(returns, 1), changes(returns, Change(1, "70", None, 1)))
    rebuild(target, batch(orders, 2), changes(orders, Change(1, "10", None, 1)))
    val emptied = rebuild(target, batch(orders, 3), changes(orders))

    emptied shouldBe a[Written]
    rowsOf(target) shouldBe Seq(("shop.returns", 1L, "70", 1L))
    val commit = lastCommit(target)
    commit.transactions shouldBe Seq("shop.orders/silver" -> 3L)
    (commit.added, commit.removed.size) shouldBe ((Nil, 1))
  }

  // ---------------------------------------------------------------------------------------------
  // Once
  // ---------------------------------------------------------------------------------------------

  test("a batch that the table has is not written again, whoever writes it and whatever it has") {
    val target = table("silver/shop/once")
    val first = batch(orders, 1)
    rebuild(target, first, changes(orders, Change(1, "10", None, 1)))

    // The run that wrote it, and one that recovers it, with other rows: the table is as it was.
    rebuild(target, first, changes(orders, Change(1, "99", None, 1))) shouldBe
      AlreadyThere(Some(0L))
    rebuild(target, batch(orders, 1), changes(orders, Change(9, "99", None, 1))) shouldBe
      AlreadyThere(Some(0L))

    versionOf(target.uri) shouldBe 0L
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L))
  }

  test("a batch is written by the run whose context the writer has, and by no other") {
    val target = table("silver/shop/of-its-run")
    val first = batch(orders, 1)
    val another = new SilverWriter(lake, delta, CommitContext.forRun(UUID.randomUUID()))

    an[IllegalArgumentException] should be thrownBy
      another.rebuild(
        target,
        first,
        changes(orders, Change(1, "10", None, 1)),
        BySource,
        sharing(orders)
      )
    delta.shapeOf(target) shouldBe None
  }

  test("a run whose epoch another replaced writes nothing") {
    val target = table("silver/shop/out-of-turn")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"out-of-turn.${UUID.randomUUID()}/silver"
    val lost = WriterEpoch(key, 1L)
    val first = batch(orders, 1)
    WriterEpochs.announce(conf, lost, first.run.uuid).epoch shouldBe 1L
    val zombie = new SilverWriter(lake, delta, CommitContext.forRun(first.run.uuid, lost))
    zombie.rebuild(
      target,
      first,
      changes(orders, Change(1, "10", None, 1)),
      BySource,
      sharing(orders)
    ) shouldBe a[Written]

    WriterEpochs.announce(conf, WriterEpoch(key, 2L), UUID.randomUUID()).epoch shouldBe 2L
    val failure = intercept[Throwable](
      zombie.rebuild(
        target,
        batch(orders, 2, first.run),
        changes(orders, Change(1, "11", None, 2)),
        BySource,
        sharing(orders)
      )
    )

    causesOf(failure).collectFirst { case e: EpochNotInForceException => e.epoch } shouldBe
      Some(lost)
    versionOf(target.uri) shouldBe 0L
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L))
  }

  // ---------------------------------------------------------------------------------------------
  // What is refused, with nothing written
  // ---------------------------------------------------------------------------------------------

  test("a rebuild held to a state that its commit does not say writes nothing, at no version") {
    // The run gives the state to the write twice: in the batch, which the commit says, and in
    // what the commit is held to, which the LogStore looks for in the commit as Delta wrote it
    // (ADR-0037 §1). By both ways of a rebuild: in place of the rows of its source, and of the
    // table.
    Seq("shared" -> None, "own" -> Some(Nil)).foreach { case (how, others) =>
      withClue(s"a table that is $how: ") {
        val target = table(s"silver/shop/held-to-its-state-$how")
        rebuild(
          target,
          batch(orders, 1),
          changes(orders, Change(1, "10", None, 1)),
          others = others
        )
        val second = batch(orders, 2)
        val moved =
          second.state.copy(watermark = Some(Json.obj("bronze_version" -> Json.fromInt(7))))
        def heldTo(state: CommitMetadata.State): BatchWrite.Result = new SilverWriter(
          lake,
          delta,
          CommitContext.forRun(second.run.uuid),
          held = BatchWrite.Held(None, state = Some(state))
        ).rebuild(
          target,
          second,
          changes(orders, Change(1, "11", None, 2)),
          BySource,
          others.getOrElse(sharing(orders))
        )

        val failure = intercept[Exception](heldTo(moved))
        causesOf(failure).collectFirst { case e: NotSaidException => e.expected } shouldBe
          Some(moved.said)
        versionOf(target.uri) shouldBe 0L
        rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L))
        delta.lastVersion(target, second.id.app) shouldBe Some(1L)

        // Held to the state that it says, it is written, and its commit says it.
        heldTo(second.state).asInstanceOf[Written].version shouldBe 1L
        lastCommit(target).userMetadata.flatMap(CommitMetadata.stateOf) shouldBe Some(second.state)
      }
    }
  }

  test(
    "a rebuild whose change of the table is more than a commit is read back for is refused, " +
      "and nothing is written"
  ) {
    // The commit of a batch says the state of its sequence and what its rows change of the
    // schema of the table in one line, which is read within a limit (ADR-0037 §3). A rebuild
    // into a table that is there says what its rows add to it, as a batch of Bronze does.
    val names = (1 to 1500).map(n => f"a_column_that_bronze_took_from_its_source_$n%05d")
    def wide(of: Seq[String], amount: String): DataFrame =
      changes(orders, Change(1, amount, None, 2)).select(col("*") +: of.map(lit("x").as(_)): _*)

    Seq("shared" -> None, "own" -> Some(Nil)).foreach { case (how, others) =>
      withClue(s"a table that is $how: ") {
        val target = table(s"silver/shop/too-many-added-$how")
        rebuild(
          target,
          batch(orders, 1),
          changes(orders, Change(1, "10", None, 1)),
          others = others
        )
        val before = read(target).columns.toSeq

        val second = batch(orders, 2)
        val refused = refusal(rebuild(target, second, wide(names, "11"), others = others))
        refused.failure shouldBe FailureClass.Permanent
        refused.getMessage should include(s"the commit of ${second.id} to ${target.uri} would say")
        refused.getMessage should include("Nothing was written, and the batch stays planned")
        // The way on is that of Silver: a table made anew, by the commands that give it one.
        refused.getMessage should include("the way on is a table of Silver made anew")
        refused.getMessage should include("abandon-batch --layer silver")
        refused.getMessage should include("reset-state --layer silver")
        refused.getMessage should not include "on_new_column"
        // Nothing of it is in the table: no commit, no column, no transaction.
        versionOf(target.uri) shouldBe 0L
        read(target).columns.toSeq shouldBe before
        delta.lastVersion(target, second.id.app) shouldBe Some(1L)

        // Fewer of them at once are added, and their commit says its state, which is read back:
        // by the engine, and by the LogStore that holds the commit to it, however long the
        // commit is within the limit.
        new SilverWriter(
          lake,
          delta,
          CommitContext.forRun(second.run.uuid),
          held = BatchWrite.Held(None, state = Some(second.state))
        ).rebuild(
          target,
          second,
          wide(names.take(800), "11"),
          BySource,
          others.getOrElse(sharing(orders))
        ).asInstanceOf[Written]
          .version shouldBe 1L
        lastCommit(target).userMetadata.value.length should be > 60000
        lastCommit(target).userMetadata.flatMap(CommitMetadata.stateOf) shouldBe Some(second.state)
      }
    }

    // And a table that a rebuild makes says no change, whatever its rows have: the way on.
    val anew = table("silver/shop/made-anew-with-all-of-them")
    val first = batch(orders, 1)
    rebuild(anew, first, wide(names, "11")).asInstanceOf[Written].version shouldBe 0L
    lastCommit(anew).userMetadata.flatMap(CommitMetadata.stateOf) shouldBe Some(first.state)
    read(anew).columns.toSeq should contain allElementsOf names

    // A source that shares that table and has none of those columns says them all, as missing,
    // in every batch of its own: refused as well, and written to a table of its own.
    val narrow = batch(returns, 1)
    val lacking = refusal(rebuild(anew, narrow, changes(returns, Change(5, "50", None, 1))))
    lacking.failure shouldBe FailureClass.Permanent
    lacking.getMessage should include("made anew, of this source alone")
    versionOf(anew.uri) shouldBe 0L
    rebuild(
      table("silver/shop/of-the-narrow-source-alone"),
      narrow,
      changes(returns, Change(5, "50", None, 1)),
      others = Some(Nil)
    ).asInstanceOf[Written].version shouldBe 0L
  }

  test("a rebuild that is refused for what its commit would say changes nothing of its table") {
    // A rebuild of a table of its source alone gives the table another partitioning, and says
    // other statistics of it, in commits of their own before that of its rows. None is made
    // for a batch whose commit would not be read back (ADR-0037 §3): the table is as it was.
    val target = table("silver/shop/refused-before-anything")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)), others = Some(Nil))
    val names = (1 to 1500).map(n => f"a_column_that_bronze_took_from_its_source_$n%05d")
    val wide =
      changes(orders, Change(1, "11", None, 2)).select(col("*") +: names.map(lit("x").as(_)): _*)
    val second = batch(orders, 2)

    val refused = refusal(rebuild(target, second, wide, partitionBy = Seq("order_id"), Some(Nil)))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("Nothing was written, and the batch stays planned")
    versionOf(target.uri) shouldBe 0L
    DeltaLog.forTable(spark, target.uri).update().metadata.partitionColumns shouldBe BySource

    // With fewer columns it is given its partitioning first, and then its rows.
    rebuild(
      target,
      second,
      wide.select(wide.columns.take(20).map(col): _*),
      Seq("order_id"),
      Some(Nil)
    )
      .asInstanceOf[Written]
      .repartitioned shouldBe Some(BatchWrite.Repartitioned(BySource, Seq("order_id")))
    DeltaLog.forTable(spark, target.uri).update().metadata.partitionColumns shouldBe
      Seq("order_id")
  }

  test("a column of another type than the table has, which no widening gives, is refused") {
    val target = table("silver/shop/other-type")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))
    val next = batch(orders, 2)

    val refused = refusal(
      rebuild(
        target,
        next,
        changes(orders, Change(1, "11", None, 2))
          .withColumn("amount", col("amount").cast("decimal(10,2)"))
          .withColumn("order_id", col("order_id").cast("string"))
      )
    )

    // Every column said at once, with both of its types.
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include(
      s"the table at ${target.uri} does not take the rows of ${next.id}"
    )
    refused.getMessage should include("nothing was written")
    refused.getMessage should include(
      "order_id is BIGINT in the table, and STRING in the rows, which is no widening of either"
    )
    refused.getMessage should include(
      "amount is STRING in the table, and DECIMAL(10,2) in the rows, which is no widening of either"
    )
    refused.getMessage should include("targets.silver.columns: declared")
    // A table that another source writes as well: the way on is another table for them.
    refused.getMessage should include("The table is written by shop.returns as well")
    refused.getMessage should include("another table of Silver for these sources")
    versionOf(target.uri) shouldBe 0L
    delta.lastVersion(target, next.id.app) shouldBe Some(1L)
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L))
  }

  // ---------------------------------------------------------------------------------------------
  // What the rows change of the table (ADR-0028 §12)
  // ---------------------------------------------------------------------------------------------

  /** Where a write committed, and what it recorded that it changed of its table. */
  private def changed(result: BatchWrite.Result): (Long, SchemaChange) = result match {
    case done: Written => done.version -> done.change
    case other => fail(s"the batch was not written by this write: $other")
  }

  private def notesOf(table: TableLocation): Seq[(String, Long, Option[String])] =
    read(table)
      .select(EngineColumns.SourceId, "order_id", "note")
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getLong(1), Option(row.getString(2))))
      .sorted

  test("a column that Bronze took is added in the commit of the rows; one they lack has nothing") {
    val target = table("silver/shop/columns-change")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))
    rebuild(target, batch(returns, 1), changes(returns, Change(7, "70", None, 1)))

    // The source took a column in Bronze: it is the last of the table, and the rows of the other
    // source have nothing in it.
    val (version, added) = changed(
      rebuild(
        target,
        batch(orders, 2),
        changes(orders, Change(1, "11", None, 2)).withColumn("note", lit("n"))
      )
    )
    version shouldBe 2L
    added.added.map(f => f.name -> f.dataType) shouldBe Vector("note" -> StringType)
    added.changesTable shouldBe true
    read(target).columns.last shouldBe "note"
    notesOf(target) shouldBe Seq(("shop.orders", 1L, Some("n")), ("shop.returns", 7L, None))
    // In one commit, which says what it changed.
    lastCommit(target).userMetadata.value should include("\"added\":[{\"name\":\"note\"")

    // The other source has no such column: its rows have nothing in it, and change nothing.
    val (next, missing) =
      changed(rebuild(target, batch(returns, 2), changes(returns, Change(7, "71", None, 2))))
    next shouldBe 3L
    missing.missing shouldBe Vector("note")
    missing.changesTable shouldBe false
    notesOf(target) shouldBe Seq(("shop.orders", 1L, Some("n")), ("shop.returns", 7L, None))
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L), ("shop.returns", 7L, "71", 2L))
  }

  test("a narrower type is cast to that of the table, and a wider one widens it, as Bronze does") {
    val target = table("silver/shop/types-change")
    def typed(source: SourceId, amount: Long, as: String, version: Long): DataFrame =
      changes(source, Change(1, "", None, version)).withColumn("amount", lit(amount).cast(as))
    def amounts: Seq[(String, Long)] =
      read(target)
        .select(EngineColumns.SourceId, "amount")
        .collect()
        .toSeq
        .map(row => row.getString(0) -> row.getAs[Number](1).longValue)
        .sorted
    rebuild(target, batch(orders, 1), typed(orders, 10, "int", 1))
    rebuild(target, batch(returns, 1), typed(returns, 70, "int", 1))

    // A short in a column of ints: cast, with nothing of the table changed.
    val (narrowed, cast) =
      changed(rebuild(target, batch(returns, 2), typed(returns, 71, "smallint", 2)))
    narrowed shouldBe 2L
    cast.changesTable shouldBe false
    read(target).schema("amount").dataType shouldBe IntegerType

    // A long: type widening is turned on in a commit of its own, and the rows widen the column.
    val second = batch(orders, 2)
    val wider = rebuild(target, second, typed(orders, Long.MaxValue, "bigint", 2))
    wider match {
      case done: Written =>
        (done.version, done.typeWideningTurnedOn) shouldBe ((4L, true))
        done.change.widened shouldBe Vector(SchemaChange.Widening("amount", IntegerType, LongType))
      case other => fail(s"the batch was not written by this write: $other")
    }
    // Which says so of itself, for the batch, with no transaction: the batch is at its rows.
    saidAt(target, 3L) shouldBe changing(second, TableChange.TypeWidening)
    delta.commit(target, second.id).map(_.version) shouldBe Some(4L)
    spark.conf.getOption(SaidByCommits) shouldBe None
    read(target).schema("amount").dataType shouldBe LongType
    amounts shouldBe Seq("shop.orders" -> Long.MaxValue, "shop.returns" -> 71L)
  }

  test("the columns of a table are those of the rows by their names, case aside, in any order") {
    val target = table("silver/shop/same-columns")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))

    val reordered = changes(orders, Change(1, "11", None, 2))
      .withColumnRenamed("amount", "AMOUNT")
      .select(
        EngineColumns.IsDeleted,
        "AMOUNT",
        EngineColumns.BronzeVersion,
        "order_id",
        EngineColumns.SourceOrder,
        EngineColumns.SourceId
      )
    rebuild(target, batch(orders, 2), reordered) shouldBe a[Written]

    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L))
    read(target).columns.take(2).toSeq shouldBe Seq("order_id", "amount")
  }

  /** Changes with a struct, an array of it and a map of it under `k`, of the fields in SQL. */
  private def nestedOf(rows: DataFrame, fields: String): DataFrame =
    rows
      .withColumn("s", expr(s"named_struct($fields)"))
      .withColumn("l", expr(s"array(named_struct($fields))"))
      .withColumn("m", expr(s"map('k', named_struct($fields))"))

  /** By source and key: the fields `a` and `b` of the struct, of the array and of the map. */
  private def fieldsOf(table: TableLocation): Seq[((String, Long), Seq[Option[String]])] =
    read(table)
      .selectExpr(
        EngineColumns.SourceId,
        "order_id",
        "s.a",
        "s.b",
        "l[0].a",
        "l[0].b",
        "m['k'].a",
        "m['k'].b"
      )
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getLong(1)) -> (2 to 7).map(i => Option(row.getString(i))))
      .sortBy(_._1)

  test(
    "a field that Bronze took within a struct is added by a rebuild; one they lack has nothing"
  ) {
    val target = table("silver/shop/fields-change")
    rebuild(
      target,
      batch(orders, 1),
      nestedOf(changes(orders, Change(1, "10", None, 1)), "'a', 'one'")
    )
    rebuild(
      target,
      batch(returns, 1),
      nestedOf(changes(returns, Change(7, "70", None, 1)), "'a', 'seven'")
    )

    // A field more, within a struct, an array and a map, written before the field of the table:
    // added at the end of its struct, each value in its own field, and nothing in it in the rows
    // of the other source.
    val (version, added) = changed(
      rebuild(
        target,
        batch(orders, 2),
        nestedOf(changes(orders, Change(1, "11", None, 2)), "'b', 'x', 'a', 'uno'")
      )
    )
    version shouldBe 2L
    added.within.added.map(a => a.at.shown -> a.dataType) shouldBe
      Vector("s.b" -> StringType, "l.{element}.b" -> StringType, "m.{value}.b" -> StringType)
    added.changesTable shouldBe true
    read(target).schema("s").dataType.sql shouldBe "STRUCT<a: STRING, b: STRING>"
    read(target).schema("l").dataType.sql shouldBe "ARRAY<STRUCT<a: STRING, b: STRING>>"
    read(target).schema("m").dataType.sql shouldBe "MAP<STRING, STRUCT<a: STRING, b: STRING>>"
    fieldsOf(target) shouldBe Seq(
      ("shop.orders", 1L) -> Seq.fill(3)(Seq(Some("uno"), Some("x"))).flatten,
      ("shop.returns", 7L) -> Seq.fill(3)(Seq(Some("seven"), None)).flatten
    )
    // In one commit, which says what it changed, by path.
    lastCommit(target).userMetadata.value should include(
      """"within":{"added":[{"name":"s","path":["b"],"type":"STRING"}"""
    )

    // The other source has no such field: its rows have nothing in it, and change nothing.
    val (next, missing) = changed(
      rebuild(
        target,
        batch(returns, 2),
        nestedOf(changes(returns, Change(7, "71", None, 2)), "'a', 'siete'")
      )
    )
    next shouldBe 3L
    missing.within.missing.map(_.shown) shouldBe Vector("s.b", "l.{element}.b", "m.{value}.b")
    missing.changesTable shouldBe false
    fieldsOf(target) shouldBe Seq(
      ("shop.orders", 1L) -> Seq.fill(3)(Seq(Some("uno"), Some("x"))).flatten,
      ("shop.returns", 7L) -> Seq.fill(3)(Seq(Some("siete"), None)).flatten
    )
  }

  test("a field within a struct is widened by a rebuild, beside one added, as Bronze widens it") {
    val target = table("silver/shop/fields-widened")
    def numbered(source: SourceId, fields: String, version: Long): DataFrame =
      nestedOf(changes(source, Change(1, "", None, version)), fields)
    rebuild(target, batch(orders, 1), numbered(orders, "'n', CAST(1 AS INT)", 1))
    rebuild(target, batch(returns, 1), numbered(returns, "'n', CAST(7 AS INT)", 1))

    // A long within each, and a field more: type widening is turned on in a commit of its own,
    // and the commit of the rows widens each leaf and adds each field.
    val wider = rebuild(
      target,
      batch(orders, 2),
      numbered(orders, s"'n', CAST(${Long.MaxValue} AS BIGINT), 'x', 'y'", 2)
    )
    wider match {
      case done: Written =>
        (done.version, done.typeWideningTurnedOn) shouldBe ((3L, true))
        done.change.widened shouldBe empty
        done.change.within.widened.map(w => (w.at.shown, w.from, w.to)) shouldBe Vector(
          ("s.n", IntegerType, LongType),
          ("l.{element}.n", IntegerType, LongType),
          ("m.{value}.n", IntegerType, LongType)
        )
        done.change.within.added.map(_.at.shown) shouldBe
          Vector("s.x", "l.{element}.x", "m.{value}.x")
      case other => fail(s"the batch was not written by this write: $other")
    }
    read(target).schema("m").dataType.sql shouldBe "MAP<STRING, STRUCT<n: BIGINT, x: STRING>>"
    read(target)
      .selectExpr(EngineColumns.SourceId, "s.n", "l[0].n", "m['k'].n", "s.x")
      .collect()
      .toSeq
      .map(row => (row.getString(0), (1 to 3).map(row.getLong), Option(row.getString(4))))
      .sortBy(_._1) shouldBe Seq(
      ("shop.orders", Seq.fill(3)(Long.MaxValue), Some("y")),
      ("shop.returns", Seq.fill(3)(7L), None)
    )
  }

  test("a table that is partitioned another way than the write says is refused") {
    val target = table("silver/shop/partitioned-otherwise")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))

    val refused = refusal(
      rebuild(target, batch(orders, 2), changes(orders, Change(1, "11", None, 2)), Seq("order_id"))
    )

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("nothing was written")
    refused.getMessage should include(
      "the table is partitioned by (_source_id), and the source says (order_id)"
    )
    refused.getMessage should include("another table of Silver for these sources")
    versionOf(target.uri) shouldBe 0L
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L))
  }

  // ---------------------------------------------------------------------------------------------
  // A table that the configuration gives to one source (ADR-0028 §9, §12)
  // ---------------------------------------------------------------------------------------------

  /** The rebuild of a table that no other source of the configuration names. */
  private def alone(
      table: TableLocation,
      batch: SilverBatch,
      changes: DataFrame,
      partitionBy: Seq[String] = BySource
  ): BatchWrite.Result = rebuild(table, batch, changes, partitionBy, others = Some(Nil))

  private def snapshotOf(table: TableLocation) = DeltaLog.forTable(spark, table.uri).update()

  test("the rebuild of a table of one source overwrites it whole, giving a column another type") {
    val target = table("silver/shop/alone-retyped")
    alone(
      target,
      batch(orders, 1),
      changes(orders, Change(1, "10", None, 1), Change(2, "20", None, 1))
    )
    spark.sql(s"ALTER TABLE delta.`${target.uri}` SET TBLPROPERTIES ('team' = 'silver')").collect()
    val before = snapshotOf(target)

    // The column was text, and is a number now, which no widening gives: the rows are written as
    // they are, with their schema, in one commit that takes every file of the table away.
    val next = batch(orders, 2)
    val written = alone(
      target,
      next,
      changes(orders, Change(1, "11", None, 2)).withColumn("amount", col("amount").cast("int"))
    )
    written match {
      case done: Written =>
        (done.version, done.repartitioned, done.typeWideningTurnedOn) shouldBe ((2L, None, false))
        done.change.retyped shouldBe Vector(
          SchemaChange.Widening("amount", StringType, IntegerType)
        )
        done.change.replacesSchema shouldBe true
      case other => fail(s"the batch was not written by this write: $other")
    }
    read(target).schema("amount").dataType shouldBe IntegerType
    read(target)
      .select("order_id", "amount")
      .collect()
      .map(r => r.getLong(0) -> r.getInt(1))
      .toSeq shouldBe
      Seq(1L -> 11)
    val commit = lastCommit(target)
    commit.transactions shouldBe Seq(next.id.app.value -> 2L)
    commit.removed.sorted shouldBe before.allFiles.collect().map(_.path).toSeq.sorted
    commit.userMetadata.value should include(
      "\"retyped\":[{\"name\":\"amount\",\"from\":\"STRING\",\"to\":\"INT\"}]"
    )
    // What the table says of itself is as it was.
    snapshotOf(target).metadata.configuration shouldBe before.metadata.configuration
    snapshotOf(target).metadata.partitionColumns shouldBe Seq(EngineColumns.SourceId)
  }

  test("a table of one source partitioned another way is given it first, in a commit of its own") {
    val target = table("silver/shop/alone-repartitioned")
    alone(
      target,
      batch(orders, 1),
      changes(orders, Change(1, "10", None, 1), Change(2, "20", None, 1))
    )

    val next = batch(orders, 2)
    val written =
      alone(target, next, changes(orders, Change(1, "11", None, 2)), partitionBy = Seq("order_id"))

    // A commit that writes every row again with the partitioning of the write, under no
    // transaction, and then the rows of the batch, with the same partitioning.
    written match {
      case done: Written =>
        (done.version, done.change.isEmpty) shouldBe ((2L, true))
        done.repartitioned shouldBe
          Some(BatchWrite.Repartitioned(Seq(EngineColumns.SourceId), Seq("order_id")))
      case other => fail(s"the batch was not written by this write: $other")
    }
    val log = DeltaLog.forTable(spark, target.uri)
    snapshotOf(target).metadata.partitionColumns shouldBe Seq("order_id")
    log.getSnapshotAt(1L).metadata.partitionColumns shouldBe Seq("order_id")
    spark.read.format("delta").option("versionAsOf", 1L).load(target.uri).count() shouldBe 2L
    log.getChanges(1L).toSeq.head._2.collect { case t: SetTransaction => t } shouldBe empty
    lastCommit(target).transactions shouldBe Seq(next.id.app.value -> 2L)
    // The commit that partitions the table again says so of itself, for the batch: the batch is
    // found at its rows, by its transaction.
    saidAt(target, 1L) shouldBe changing(next, TableChange.Partitioning)
    delta.commit(target, next.id).map(_.version) shouldBe Some(2L)
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L))

    // Written again, nothing is done: the table has the batch.
    alone(
      target,
      next,
      changes(orders, Change(1, "11", None, 2)),
      partitionBy = Seq("order_id")
    ) shouldBe
      AlreadyThere(Some(2L))
  }

  test("the rebuild of a table of one source is refused where the table has a row of another") {
    val target = table("silver/shop/alone-not-alone")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))
    rebuild(target, batch(returns, 1), changes(returns, Change(7, "70", None, 1)))

    // The configuration names the table for orders alone: overwritten whole, it would take the
    // row of returns away.
    val next = batch(orders, 2)
    val refused = refusal(alone(target, next, changes(orders, Change(1, "11", None, 2))))

    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include(
      s"the table at ${target.uri} has a row of another source than shop.orders"
    )
    refused.getMessage should include("Nothing was written, and the batch stays planned")
    refused.getMessage should include("name the table again in the configuration of the source")
    versionOf(target.uri) shouldBe 1L
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L), ("shop.returns", 7L, "70", 1L))
  }

  test("a row of another source committed after the rows were held to the table refuses them") {
    val target = table("silver/shop/alone-row-under")
    alone(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))

    var shapes = 0
    val next = batch(orders, 2)
    val writer = new SilverWriter(
      lake,
      delta,
      CommitContext.forRun(next.run.uuid),
      afterShape = () => {
        shapes += 1
        // Once the rows are held to the table, and before the overwrite starts: a row of another
        // source, which a look at the table before the write would not have seen.
        if (shapes == 1)
          read(target)
            .limit(1)
            .withColumn(EngineColumns.SourceId, lit(returns.value))
            .withColumn("order_id", lit(7L))
            .write
            .format("delta")
            .mode("append")
            .save(target.uri)
      }
    )

    val refused =
      refusal(
        writer.rebuild(target, next, changes(orders, Change(1, "11", None, 2)), BySource, Nil)
      )

    // Read by the overwrite itself, it refuses it: the row of the other source is there.
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("has a row of another source than shop.orders")
    shapes shouldBe 1
    versionOf(target.uri) shouldBe 1L
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "10", 1L), ("shop.returns", 7L, "10", 1L))
  }

  // ---------------------------------------------------------------------------------------------
  // The columns that a table keeps statistics of (ADR-0035)
  // ---------------------------------------------------------------------------------------------

  /** What a source wants statistics of: the columns of the engine, its key and its value. */
  private val Wanted: Seq[String] = StatisticsColumns.OfTheEngine ++ Seq("Order_Id", "amount")

  private def keeping(batch: SilverBatch): SilverWriter =
    new SilverWriter(lake, delta, CommitContext.forRun(batch.run.uuid), statistics = Wanted)

  /** The columns that a table says it keeps statistics of, with nothing around their names. */
  private def saidBy(table: TableLocation): Option[Seq[String]] =
    TableShape
      .statisticsIn(snapshotOf(table).metadata.configuration)
      .map(_.flatMap(TableShape.statisticsPath))

  test("a rebuild makes its table saying the columns that it keeps statistics of") {
    val target = table("silver/shop/statistics-made")
    val first = batch(orders, 1)
    keeping(first).rebuild(target, first, changes(orders, Change(1, "10", None, 1)), BySource, Nil)

    // The columns of the engine and of the source that the rows have, of a type that keeps
    // statistics, but for what the table is partitioned by: not whether a row is deleted, which
    // is a boolean, nor the source of a row here.
    val said = saidBy(target).value
    said should contain allOf ("order_id", "amount", "_bronze_version", "_batch_seq")
    said should contain noneOf (EngineColumns.IsDeleted, EngineColumns.SourceId)
    said.toSet shouldBe Wanted.map(_.toLowerCase).toSet.intersect(read(target).columns.toSet) --
      Set(EngineColumns.IsDeleted, EngineColumns.SourceId)
    versionOf(target.uri) shouldBe 0L

    // A merge into it changes nothing of what it says.
    val second = batch(orders, 2)
    keeping(second).merge(
      target,
      second,
      changes(orders, Change(2, "20", None, 2)),
      Seq("order_id")
    )
    versionOf(target.uri) shouldBe 1L
    saidBy(target).value shouldBe said
  }

  test("a merge into a table that said nothing has it say the columns first, in a commit") {
    val target = table("silver/shop/statistics-unsaid")
    alone(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))
    saidBy(target) shouldBe None

    val second = batch(orders, 2)
    keeping(second).merge(
      target,
      second,
      changes(orders, Change(1, "11", None, 2), Change(2, "20", None, 2)),
      Seq("order_id")
    )
    versionOf(target.uri) shouldBe 2L
    saidAt(target, 1L) shouldBe changing(second, TableChange.Statistics)
    saidBy(target).value should contain allOf ("order_id", "amount")
    delta.commit(target, second.id).map(_.version) shouldBe Some(2L)
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L), ("shop.orders", 2L, "20", 2L))
  }

  test("a rebuild takes out of what its table says what the table could not say after it") {
    val target = table("silver/shop/statistics-overwritten")
    val first = batch(orders, 1)
    keeping(first).rebuild(target, first, changes(orders, Change(1, "10", None, 1)), BySource, Nil)
    val said = saidBy(target).value

    // The value becomes a boolean, which Delta keeps no statistics of, and refuses the
    // overwrite of a table that says it: said no longer first, in a commit of its own.
    val second = batch(orders, 2)
    val flagged = changes(orders, Change(1, "true", None, 2))
      .withColumn("amount", col("amount").cast("boolean"))
    keeping(second).rebuild(target, second, flagged, BySource, Nil) match {
      case done: Written => (done.version, done.change.replacesSchema) shouldBe ((2L, true))
      case other => fail(s"the batch was not written by this write: $other")
    }
    saidAt(target, 1L) shouldBe changing(second, TableChange.Statistics)
    saidBy(target).value shouldBe said.filterNot(_ == "amount")
    read(target).schema("amount").dataType shouldBe BooleanType

    // The table is partitioned by its key, which it says: said no longer (3), and partitioned
    // (4). What it was partitioned by is then a column as any other, which the source wants:
    // said (5), before the rows (6).
    val third = batch(orders, 3)
    keeping(third).rebuild(target, third, flagged, Seq("order_id"), Nil) match {
      case done: Written =>
        done.version shouldBe 6L
        done.repartitioned shouldBe
          Some(BatchWrite.Repartitioned(Seq(EngineColumns.SourceId), Seq("order_id")))
      case other => fail(s"the batch was not written by this write: $other")
    }
    saidAt(target, 3L) shouldBe changing(third, TableChange.Statistics)
    saidAt(target, 4L) shouldBe changing(third, TableChange.Partitioning)
    saidAt(target, 5L) shouldBe changing(third, TableChange.Statistics)
    delta.changesWithin(target, third.id, 3L, 5L) shouldBe Vector(
      3L -> TableChange.Statistics,
      4L -> TableChange.Partitioning,
      5L -> TableChange.Statistics
    )
    val afterIt = said.filterNot(Set("amount", "order_id")) :+ EngineColumns.SourceId
    saidBy(target).value shouldBe afterIt
    snapshotOf(target).metadata.partitionColumns shouldBe Seq("order_id")

    // And the write after it finds nothing to say.
    val fourth = batch(orders, 4)
    keeping(fourth).rebuild(target, fourth, flagged, Seq("order_id"), Nil) match {
      case done: Written => done.version shouldBe 7L
      case other => fail(s"the batch was not written by this write: $other")
    }
    saidBy(target).value shouldBe afterIt
  }

  test("changes that say nothing of what a change says are a mistake of whoever gives them") {
    val target = table("silver/shop/not-changes")
    val failure = the[IllegalArgumentException] thrownBy
      rebuild(
        target,
        batch(orders, 1),
        changes(orders, Change(1, "10", None, 1)).drop(EngineColumns.BronzeVersion)
      )

    failure.getMessage should include(EngineColumns.BronzeVersion)
    delta.shapeOf(target) shouldBe None
  }

  test("a table outside the lake is refused, and nothing is written there") {
    val outside = Files.createDirectories(workDir.resolve("elsewhere"))
    Files.createDirectories(lakeDirectory.resolve("silver"))
    Files.createSymbolicLink(lakeDirectory.resolve("silver/linked-out"), outside)
    val target = table("silver/linked-out/orders")

    val refused = refusal(
      rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))
    )

    refused.failure shouldBe FailureClass.Permanent
    Files.list(outside).count() shouldBe 0L
  }

  // ---------------------------------------------------------------------------------------------
  // A table that changes under the write
  // ---------------------------------------------------------------------------------------------

  test(
    "a column that another writer adds after the rows were held to the table has nothing in them"
  ) {
    val target = table("silver/shop/added-after-shape")
    rebuild(target, batch(orders, 1), changes(orders, Change(1, "10", None, 1)))
    rebuild(target, batch(returns, 1), changes(returns, Change(1, "70", None, 1)))

    var shapes = 0
    val held = batch(orders, 2)
    val writer = new SilverWriter(
      lake,
      delta,
      CommitContext.forRun(held.run.uuid),
      afterShape = () => {
        shapes += 1
        // Once the rows of the first attempt are held to the table, and before its transaction
        // starts: the window that Delta does not look at (ADR-0026).
        if (shapes == 1)
          spark.sql(s"ALTER TABLE delta.`${target.uri}` ADD COLUMNS (note STRING)").collect(): Unit
      }
    )

    val written =
      writer.rebuild(
        target,
        held,
        changes(orders, Change(1, "11", None, 2)),
        BySource,
        sharing(orders)
      )

    // The LogStore refuses the commit for its base, and the rows, held to the table again, have
    // nothing in the column that they lack: once.
    shapes shouldBe 2
    written match {
      case done: Written =>
        (done.version, done.conflicts, done.change.missing) shouldBe ((3L, 1, Vector("note")))
      case other => fail(s"the batch was not written by this write: $other")
    }
    rowsOf(target) shouldBe Seq(("shop.orders", 1L, "11", 2L), ("shop.returns", 1L, "70", 1L))
    notesOf(target) shouldBe Seq(("shop.orders", 1L, None), ("shop.returns", 1L, None))
  }
}

object SilverWriterSpec {

  private val BySource: Seq[String] = Seq(EngineColumns.SourceId)

  /** The setting of a session that says what every commit of it says of itself. */
  private val SaidByCommits = "spark.databricks.delta.commitInfo.userMetadata"

  private val At = Timestamp.from(Instant.parse("2026-11-30T08:00:00Z"))

  /** A change of a key: its value, the order of its source, its version of Bronze, its kind. */
  final private case class Change(
      id: Long,
      amount: String,
      order: Option[Timestamp],
      version: Long,
      deleted: Boolean = false
  )

  final private case class Commit(
      version: Long,
      transactions: Seq[(String, Long)],
      added: Seq[String],
      removed: Seq[String],
      userMetadata: Option[String]
  )
}
