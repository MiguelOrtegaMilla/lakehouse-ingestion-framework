package lakehouse.ingestion.it.bronze

import java.nio.file.{Files, Path => LocalPath}
import java.time.Instant
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

import lakehouse.ingestion.core.config.SchemaPolicy.{OnNewColumn, OnTypeChange}
import lakehouse.ingestion.core.config.{
  PathTableLocator,
  RelativePath,
  RootUri,
  SchemaPolicy,
  SourceId,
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
import lakehouse.ingestion.engine.bronze.{BronzeBatch, BronzeWriter}
import lakehouse.ingestion.engine.delta.BatchWrite.{AlreadyThere, Written}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  Lake,
  TableShape
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.SaidByHand
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, Metadata, Protocol, SetTransaction}
import org.apache.spark.sql.functions.{col, lit, struct, udf}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * The change data of a table of Bronze (ADR-0028 §2), on real tables through the coordinated
 * LogStore: the writer of Bronze turns it on for a source that has a table of Silver, which
 * reads Bronze by the versions of its commits, and for no other. When it is turned on, what a
 * source that does not ask for it pays, and what another writer of the table at once makes of
 * it.
 *
 * What the writer of Bronze does besides is `BronzeWriterSpec`'s, whose batches ask for no
 * change data, as those of a source with no Silver.
 */
final class BronzeChangeDataSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with EitherValues
    with CoordinatedDeltaSuite {

  import BronzeChangeDataSpec._

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())
  private lazy val delta = new DeltaTableTransactions(spark)

  /** A source that has a table of Silver, and one that has none: they may write one table. */
  private val orders = SourceId.parse("shop.orders").value
  private val returns = SourceId.parse("shop.returns").value
  private val readAt = Instant.parse("2026-12-02T10:15:30Z")

  private def table(name: String): TableLocation = locator.locate(RelativePath.parse(name).value)

  private def batch(source: SourceId, seq: Long): BronzeBatch =
    BronzeBatch(
      RunId.generate(),
      source,
      BatchId(TxnAppId.of(source, Layer.Bronze), BatchSeq.of(seq).value),
      readAt,
      SaidByHand.NoWatermark
    )

  /**
   * A batch written as the engine writes one of Bronze.
   *
   * @param withSilver whether its source has a table of Silver: it asks for change data
   * @param afterShape what happens once the rows of an attempt are shaped, before its write
   */
  private def write(
      target: TableLocation,
      batch: BronzeBatch,
      rows: DataFrame,
      withSilver: Boolean,
      policy: SchemaPolicy = SchemaPolicy.Default,
      afterShape: () => Unit = () => ()
  ): BatchWrite.Result =
    new BronzeWriter(lake, delta, CommitContext.forRun(batch.run.uuid), afterShape)
      .write(target, batch, rows, policy, Map.empty, Vector.empty, changeData = withSilver)

  private def rows(values: (String, String)*): DataFrame = {
    val session = spark
    import session.implicits._
    values.toDF("id", "amount")
  }

  private def idsOf(target: TableLocation): Seq[String] =
    spark.read
      .format("delta")
      .load(target.uri)
      .select("id")
      .collect()
      .map(_.getString(0))
      .sorted
      .toSeq

  /** What a table says of change data, as the property is set: none, if it does not say. */
  private def changeDataOf(target: TableLocation): Option[String] =
    DeltaLog
      .forTable(spark, target.uri)
      .update()
      .metadata
      .configuration
      .get(TableShape.ChangeDataProperty)

  private def actionsOf(target: TableLocation, version: Long): Seq[Action] =
    DeltaLog.forTable(spark, target.uri).getChanges(version).take(1).toSeq.flatMap(_._2)

  /** Whether a commit changed the metadata or the protocol of its table. */
  private def changedTheTable(target: TableLocation, version: Long): Boolean =
    actionsOf(target, version).exists {
      case _: Metadata | _: Protocol => true
      case _ => false
    }

  /** What a commit says of itself. */
  private def saidAt(target: TableLocation, version: Long): Option[String] =
    actionsOf(target, version).collectFirst { case info: CommitInfo => info.userMetadata }.flatten

  /** What a commit that changes the table for a batch says of itself (discovery §17, P11.4). */
  private def changing(batch: BronzeBatch, change: TableChange): Option[String] =
    Some(CommitMetadata(batch.run, batch.source, batch.id, tableChange = Some(change)).text)

  /** What the session says of every commit of it, which a write sets for itself alone. */
  private def setForCommits: Option[String] = spark.conf.getOption(SaidByCommits)

  private def transactionsIn(target: TableLocation, version: Long): Seq[(String, Long)] =
    actionsOf(target, version).collect { case SetTransaction(app, seq, _) => app -> seq }

  /** The versions of the table whose commit changed its metadata or its protocol. */
  private def changesOfTheTable(target: TableLocation): Seq[Long] =
    (0L to versionOf(target.uri)).filter(changedTheTable(target, _))

  /** The rows that a range of versions changed, each with the version of its commit. */
  private def changedIn(target: TableLocation, from: Long, to: Long): Seq[(String, Long)] =
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", from)
      .option("endingVersion", to)
      .load(target.uri)
      .select("id", "_commit_version")
      .collect()
      .toSeq
      .map(row => row.getString(0) -> row.getLong(1))
      .sorted

  // ---------------------------------------------------------------------------------------------
  // When it is turned on
  // ---------------------------------------------------------------------------------------------

  test("the batch that makes the table of a source with Silver makes it with change data") {
    val target = table("bronze/shop/made-with-it")

    write(target, batch(orders, 1), rows("1" -> "10", "2" -> "20"), withSilver = true) shouldBe
      Written(0, conflicts = 0, rows = Some(2))

    // In the commit of its rows, and in no other: nothing was turned on for a table that was.
    changeDataOf(target) shouldBe Some("true")
    versionOf(target.uri) shouldBe 0L
    transactionsIn(target, 0) shouldBe Seq("shop.orders/bronze" -> 1L)
    // And its rows are read by the version of their commit, from its first.
    write(target, batch(orders, 2), rows("3" -> "30"), withSilver = true) shouldBe
      Written(1, conflicts = 0, rows = Some(1))
    changedIn(target, from = 0, to = 1) shouldBe Seq("1" -> 0L, "2" -> 0L, "3" -> 1L)
    changesOfTheTable(target) shouldBe Seq(0L)
  }

  test("a source with no Silver makes its table without it, and turns nothing on") {
    val target = table("bronze/shop/without-it")

    write(target, batch(returns, 1), rows("1" -> "10"), withSilver = false) shouldBe
      Written(0, conflicts = 0, rows = Some(1))
    write(target, batch(returns, 2), rows("2" -> "20"), withSilver = false) shouldBe
      Written(1, conflicts = 0, rows = Some(1))

    changeDataOf(target) shouldBe None
    changesOfTheTable(target) shouldBe Seq(0L)
  }

  test("a table that is there is given change data before the next batch, in a commit of its own") {
    val target = table("bronze/shop/turned-on")
    write(target, batch(orders, 1), rows("1" -> "10"), withSilver = false)
    changeDataOf(target) shouldBe None

    // The source is given a table of Silver: its next batch turns change data on, and says so.
    val second = batch(orders, 2)
    write(target, second, rows("2" -> "20"), withSilver = true) shouldBe
      Written(2, conflicts = 0, rows = Some(1), changeDataTurnedOn = true)

    // Version 1: the property, and the protocol that it needs, with no batch in it, by the run.
    changeDataOf(target) shouldBe Some("true")
    changedTheTable(target, 1) shouldBe true
    transactionsIn(target, 1) shouldBe empty
    entry(target.uri, 1).runId shouldBe Some(second.run.uuid)
    // And it says so of itself: the run and the batch that it was made for, and what it changed.
    // The batch is still found at the commit of its rows, which holds its transaction, and the
    // session is left saying nothing of the commits after it.
    saidAt(target, 1) shouldBe changing(second, TableChange.ChangeData)
    delta.commit(target, second.id).map(_.version) shouldBe Some(2L)
    setForCommits shouldBe None
    // Version 2: the rows. Each commit names the version that it was shaped against: the rows,
    // the one that turned change data on, and so are not refused for it (ADR-0026).
    (entry(target.uri, 1).basedOn, entry(target.uri, 2).basedOn) shouldBe ((Some(0L), Some(1L)))
    transactionsIn(target, 2) shouldBe Seq("shop.orders/bronze" -> 2L)
    changedTheTable(target, 2) shouldBe false
    // The rows of the batch are the first that are read by their version.
    changedIn(target, from = 2, to = 2) shouldBe Seq("2" -> 2L)

    // It is turned on once: the batch after it is its rows alone.
    write(target, batch(orders, 3), rows("3" -> "30"), withSilver = true) shouldBe
      Written(3, conflicts = 0, rows = Some(1))
    changesOfTheTable(target) shouldBe Seq(0L, 1L)
    idsOf(target) shouldBe Seq("1", "2", "3")
  }

  test("no write turns it off: a source with no Silver leaves a table that has it as it is") {
    val target = table("bronze/shop/left-on")
    write(target, batch(orders, 1), rows("1" -> "10"), withSilver = true)

    write(target, batch(returns, 1), rows("r1" -> "70"), withSilver = false) shouldBe
      Written(1, conflicts = 0, rows = Some(1))

    changeDataOf(target) shouldBe Some("true")
    changesOfTheTable(target) shouldBe Seq(0L)
    // The rows of a source that does not ask for it are read by their version too.
    changedIn(target, from = 0, to = 1) shouldBe Seq("1" -> 0L, "r1" -> 1L)
  }

  test("change data that an operator set off is not set on again, and the batch is written") {
    val target = table("bronze/shop/set-off")
    write(target, batch(orders, 1), rows("1" -> "10"), withSilver = true)
    spark
      .sql(
        s"ALTER TABLE delta.`${target.uri}` SET TBLPROPERTIES " +
          s"('${TableShape.ChangeDataProperty}' = 'false')"
      )
      .collect(): Unit

    write(target, batch(orders, 2), rows("2" -> "20"), withSilver = true) shouldBe
      Written(2, conflicts = 0, rows = Some(1))

    changeDataOf(target) shouldBe Some("false")
    // The operator's commit is the last that changed the table.
    changesOfTheTable(target) shouldBe Seq(0L, 1L)
    idsOf(target) shouldBe Seq("1", "2")
  }

  test("a batch that is refused, or that the table has, turns nothing on") {
    val target = table("bronze/shop/not-written")
    val first = batch(orders, 1)
    write(target, first, rows("1" -> "10"), withSilver = false)

    // Refused by the policy of its source, when its rows are shaped: before anything is done.
    val session = spark
    import session.implicits._
    val refused = intercept[RunFailedException] {
      write(
        target,
        batch(orders, 2),
        Seq(("2", "20", "a note")).toDF("id", "amount", "note"),
        withSilver = true,
        policy = SchemaPolicy.Default.copy(onNewColumn = OnNewColumn.Fail)
      )
    }
    refused.failure shouldBe FailureClass.Permanent
    // And a batch that is written again: the table says that it has it.
    write(target, first.copy(run = RunId.generate()), rows("1" -> "10"), withSilver = true) shouldBe
      AlreadyThere(Some(0L))

    changeDataOf(target) shouldBe None
    versionOf(target.uri) shouldBe 0L
  }

  test("change data and type widening are turned on by one write, each in a commit of its own") {
    val target = table("bronze/shop/both")
    def typed(id: String, v: String, of: String): DataFrame =
      spark.sql(s"SELECT '$id' AS id, CAST($v AS $of) AS v")
    val widen = SchemaPolicy.Default.copy(onTypeChange = OnTypeChange.Widen)
    write(target, batch(orders, 1), typed("1", "7", "SMALLINT"), withSilver = false, policy = widen)

    val second = batch(orders, 2)
    val written =
      write(target, second, typed("2", "70000", "INT"), withSilver = true, policy = widen)

    // Change data, then type widening, then the rows: three commits, each named against the
    // one before it.
    written match {
      case done: Written =>
        (done.version, done.conflicts, done.rows) shouldBe ((3L, 0, Some(1L)))
        (done.changeDataTurnedOn, done.typeWideningTurnedOn) shouldBe ((true, true))
      case other => fail(s"the batch was not written by this write: $other")
    }
    changesOfTheTable(target) shouldBe Seq(0L, 1L, 2L, 3L)
    (1L to 3L).map(entry(target.uri, _).basedOn) shouldBe Seq(Some(0L), Some(1L), Some(2L))
    // Each says what it changed, for the batch, with no transaction; the rows, the batch.
    (1L to 2L).map(saidAt(target, _)) shouldBe
      Seq(changing(second, TableChange.ChangeData), changing(second, TableChange.TypeWidening))
    (1L to 3L).map(transactionsIn(target, _)) shouldBe
      Seq(Nil, Nil, Seq("shop.orders/bronze" -> 2L))
    saidAt(target, 3).value should not include "table_change"
    delta.commit(target, second.id).map(_.version) shouldBe Some(3L)
    setForCommits shouldBe None
    changeDataOf(target) shouldBe Some("true")
    spark.read.format("delta").load(target.uri).schema("v").dataType.sql shouldBe "INT"
  }

  // ---------------------------------------------------------------------------------------------
  // Another writer of the table, while it is turned on
  // ---------------------------------------------------------------------------------------------

  /**
   * Writes `held` up to the point where its rows are computed, which is after Delta has started
   * its transaction, lets `meanwhile` run whole, and then lets the first go on to its commit.
   */
  private def whileWriting(target: TableLocation, held: BronzeBatch, heldRows: DataFrame)(
      meanwhile: => Any
  ): Either[Throwable, BatchWrite.Result] = {
    val gate = Gate.close()
    val thread = Executors.newSingleThreadExecutor()
    try {
      val writing = Future(
        write(target, held, heldRows.withColumn("id", Gate.passing(col("id"))), withSilver = false)
      )(ExecutionContext.fromExecutor(thread))
      gate.awaitArrival()
      try meanwhile
      finally gate.open()
      Await.ready(writing, 2.minutes).value.value.toEither
    } finally {
      gate.open()
      thread.shutdownNow(): Unit
    }
  }

  test("turning it on under the write of another source has that source write again, once") {
    val target = table("bronze/shop/under-another")
    write(target, batch(returns, 1), rows("r1" -> "70"), withSilver = false)

    // The other source, which has no Silver, is writing its batch: Delta has looked at the
    // table for it. Meanwhile the first batch of a source with Silver turns change data on.
    val turning = batch(orders, 1)
    val other = whileWriting(target, batch(returns, 2), rows("r2" -> "71")) {
      write(target, turning, rows("o1" -> "10"), withSilver = true) shouldBe
        Written(2, conflicts = 0, rows = Some(1), changeDataTurnedOn = true)
    }

    // Its commit lost to the one that changed the table, and it wrote its rows again: once.
    other.value shouldBe Written(3, conflicts = 1, rows = Some(1))
    idsOf(target) shouldBe Seq("o1", "r1", "r2")
    changesOfTheTable(target) shouldBe Seq(0L, 1L)
    // And no more: its next batch, and that of the source that turned it on, are their rows.
    write(target, batch(returns, 3), rows("r3" -> "72"), withSilver = false) shouldBe
      Written(4, conflicts = 0, rows = Some(1))
    write(target, batch(orders, 2), rows("o2" -> "11"), withSilver = true) shouldBe
      Written(5, conflicts = 0, rows = Some(1))
    idsOf(target) shouldBe Seq("o1", "o2", "r1", "r2", "r3")
    changesOfTheTable(target) shouldBe Seq(0L, 1L)
    // Every row after it was turned on is read by the version of its commit, once.
    changedIn(target, from = 1, to = 5) shouldBe
      Seq("o1" -> 2L, "o2" -> 5L, "r2" -> 3L, "r3" -> 4L)
  }

  test("turned on after the rows of another source were shaped, it has them shaped again, once") {
    val target = table("bronze/shop/after-its-shape")
    write(target, batch(returns, 1), rows("r1" -> "70"), withSilver = false)

    // Between the shape of the rows of the other and its transaction: the window that Delta
    // does not look at, where the LogStore refuses the commit for its base (ADR-0026).
    var shapes = 0
    val other = write(
      target,
      batch(returns, 2),
      rows("r2" -> "71"),
      withSilver = false,
      afterShape = () => {
        shapes += 1
        if (shapes == 1)
          write(target, batch(orders, 1), rows("o1" -> "10"), withSilver = true) shouldBe
            Written(2, conflicts = 0, rows = Some(1), changeDataTurnedOn = true): Unit
      }
    )

    other shouldBe Written(3, conflicts = 1, rows = Some(1))
    shapes shouldBe 2
    idsOf(target) shouldBe Seq("o1", "r1", "r2")
    write(target, batch(returns, 3), rows("r3" -> "72"), withSilver = false) shouldBe
      Written(4, conflicts = 0, rows = Some(1))
    changesOfTheTable(target) shouldBe Seq(0L, 1L)
  }

  test("of two sources with Silver that turn it on at the same moment, one does, and once") {
    val target = table("bronze/shop/both-turn")
    write(target, batch(returns, 1), rows("r1" -> "70"), withSilver = false)

    // The second looks at the table, which says nothing of change data, and is about to turn
    // it on when the first does, and writes its rows.
    var shapes = 0
    val second = write(
      target,
      batch(returns, 2),
      rows("r2" -> "71"),
      withSilver = true,
      afterShape = () => {
        shapes += 1
        if (shapes == 1)
          write(target, batch(orders, 1), rows("o1" -> "10"), withSilver = true) shouldBe
            Written(2, conflicts = 0, rows = Some(1), changeDataTurnedOn = true): Unit
      }
    )

    // Its own commit to turn it on was refused for its base. It looked again, found it on, and
    // wrote its rows: it turned nothing on, and nothing was set a second time.
    second shouldBe Written(3, conflicts = 1, rows = Some(1))
    changesOfTheTable(target) shouldBe Seq(0L, 1L)
    changeDataOf(target) shouldBe Some("true")
    idsOf(target) shouldBe Seq("o1", "r1", "r2")
    changedIn(target, from = 1, to = 3) shouldBe Seq("o1" -> 2L, "r2" -> 3L)
  }

  // ---------------------------------------------------------------------------------------------
  // A column under a name that change data takes
  // ---------------------------------------------------------------------------------------------

  /** Rows with a third column, under `name`, as a file exported from change data has. */
  private def named(name: String, values: (String, String)*): DataFrame =
    rows(values: _*).withColumn(name, lit("insert"))

  /** Where a write committed its batch, after how many conflicts, and what it turned on. */
  private def committed(result: BatchWrite.Result): (Long, Int, Boolean) = result match {
    case done: Written => (done.version, done.conflicts, done.changeDataTurnedOn)
    case other => fail(s"the batch was not written by this write: $other")
  }

  test("a table whose first rows have a column that change data names is made without it") {
    // Each name, and one under another case: Delta would make the table with change data, and a
    // read of it would give the column twice.
    Seq("_change_type", "_commit_version", "_Commit_Timestamp").zipWithIndex.foreach {
      case (name, i) =>
        withClue(s"$name: ") {
          val target = table(s"bronze/shop/made-named-$i")
          committed(write(target, batch(orders, 1), named(name, "1" -> "10"), withSilver = true))
            .shouldBe((0L, 0, false))
          changeDataOf(target) shouldBe None

          // Nor by a batch after it that does not have the column: the table has it.
          committed(write(target, batch(orders, 2), rows("2" -> "20"), withSilver = true))
            .shouldBe((1L, 0, false))
          changeDataOf(target) shouldBe None
          changesOfTheTable(target) shouldBe Seq(0L)
          idsOf(target) shouldBe Seq("1", "2")
        }
    }
  }

  test("a field within a column under such a name is no column of the table: it is made with it") {
    val target = table("bronze/shop/made-with-a-field")
    val nested =
      rows("1" -> "10").select(col("id"), struct(col("amount").as("_change_type")).as("at"))

    write(target, batch(orders, 1), nested, withSilver = true) shouldBe
      Written(0, conflicts = 0, rows = Some(1))
    changeDataOf(target) shouldBe Some("true")
    changedIn(target, from = 0, to = 0) shouldBe Seq("1" -> 0L)
  }

  test(
    "a table that is there is not given it where it has such a column, or the batch brings one"
  ) {
    // Its own column, from before its source had a table of Silver.
    val having = table("bronze/shop/has-a-named-column")
    write(having, batch(orders, 1), named("_commit_version", "1" -> "10"), withSilver = false)
    committed(write(having, batch(orders, 2), rows("2" -> "20"), withSilver = true))
      .shouldBe((1L, 0, false))
    changeDataOf(having) shouldBe None

    // A column that the batch brings, which the table takes, as it is, without change data.
    val bringing = table("bronze/shop/brings-a-named-column")
    write(bringing, batch(orders, 1), rows("1" -> "10"), withSilver = false)
    committed(
      write(bringing, batch(orders, 2), named("_change_type", "2" -> "20"), withSilver = true)
    )
      .shouldBe((1L, 0, false))
    changeDataOf(bringing) shouldBe None
    changesOfTheTable(bringing) shouldBe Seq(0L, 1L)
    spark.read.format("delta").load(bringing.uri).columns should contain("_change_type")
  }

  test("rows that would bring such a column to a table that keeps change data are refused") {
    val target = table("bronze/shop/keeps-it")
    write(target, batch(orders, 1), rows("1" -> "10"), withSilver = true)

    // Whatever source writes them, under the name or under another case: nothing is written.
    Seq((returns, false, "_change_type"), (orders, true, "_Commit_Version")).foreach {
      case (source, withSilver, name) =>
        withClue(s"$name: ") {
          val refused = intercept[RunFailedException] {
            write(target, batch(source, 2), named(name, "2" -> "20"), withSilver = withSilver)
          }
          refused.failure shouldBe FailureClass.Permanent
          refused.getMessage should (include(s"the column $name") and include("schema.renames"))
        }
    }
    versionOf(target.uri) shouldBe 0L

    // Rescued by the policy of its source, it is no column of the table, and the rows are written.
    val rescue = SchemaPolicy.Default.copy(onNewColumn = OnNewColumn.Rescue)
    committed(
      write(target, batch(returns, 2), named("_change_type", "r2" -> "70"), false, rescue)
    ) shouldBe ((1L, 0, false))
    changedIn(target, from = 0, to = 1) shouldBe Seq("1" -> 0L, "r2" -> 1L)
  }

  test("a column that another source brings after the table was looked at leaves it without") {
    val target = table("bronze/shop/brought-meanwhile")
    write(target, batch(returns, 1), rows("r1" -> "70"), withSilver = false)

    // The source with Silver is about to turn change data on when the other brings the column.
    var shapes = 0
    val turning = write(
      target,
      batch(orders, 1),
      rows("o1" -> "10"),
      withSilver = true,
      afterShape = () => {
        shapes += 1
        if (shapes == 1)
          committed(
            write(target, batch(returns, 2), named("_change_type", "r2" -> "71"), false)
          ) shouldBe ((1L, 0, false)): Unit
      }
    )

    // Delta refused to turn it on for the table as it then was. The write looked again, and
    // wrote its rows to the table as it is.
    committed(turning) shouldBe ((2L, 1, false))
    shapes shouldBe 2
    changeDataOf(target) shouldBe None
    idsOf(target) shouldBe Seq("o1", "r1", "r2")
  }

  test("change data that another source turns on after the table was looked at refuses the rows") {
    val target = table("bronze/shop/turned-on-meanwhile")
    write(target, batch(returns, 1), rows("r1" -> "70"), withSilver = false)

    // The rows that bring the column are shaped when the source with Silver turns it on.
    var shapes = 0
    val refused = intercept[RunFailedException] {
      write(
        target,
        batch(returns, 2),
        named("_change_type", "r2" -> "71"),
        withSilver = false,
        afterShape = () => {
          shapes += 1
          if (shapes == 1)
            write(target, batch(orders, 1), rows("o1" -> "10"), withSilver = true) shouldBe
              Written(2, conflicts = 0, rows = Some(1), changeDataTurnedOn = true): Unit
        }
      )
    }

    // Delta refused the rows for the table as its transaction read it. The write looked again,
    // and refused them for good.
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should include("the column _change_type")
    shapes shouldBe 2
    versionOf(target.uri) shouldBe 2L
    idsOf(target) shouldBe Seq("o1", "r1")
  }
}

object BronzeChangeDataSpec {

  /** The setting of a session that says what every commit of it says of itself. */
  private val SaidByCommits = "spark.databricks.delta.commitInfo.userMetadata"

  /**
   * A point that rows pass as they are computed, where a test holds a write: after Delta has
   * started its transaction, and before it commits.
   */
  final class Gate {
    private val arrived = new CountDownLatch(1)
    private val opened = new CountDownLatch(1)

    def pass(): Unit = {
      arrived.countDown()
      if (!opened.await(2, TimeUnit.MINUTES))
        throw new IllegalStateException("the gate was never opened")
    }

    def awaitArrival(): Unit =
      if (!arrived.await(2, TimeUnit.MINUTES))
        throw new IllegalStateException("no row got to the gate")

    def open(): Unit = opened.countDown()
  }

  object Gate {
    @volatile private var current = new Gate

    /** A new gate, closed, which the rows computed from here on pass. */
    def close(): Gate = {
      current = new Gate
      current
    }

    // Not folded into the plan when it is optimised: it is to run as the rows are written.
    val passing = udf { (value: String) =>
      current.pass()
      value
    }.asNondeterministic()
  }
}
