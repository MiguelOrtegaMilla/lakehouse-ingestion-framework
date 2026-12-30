package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path => LocalPath, Paths}
import java.sql.Timestamp
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicInteger

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{
  EngineColumns,
  PathTableLocator,
  RelativePath,
  RootUri,
  SourceId,
  TableLocation
}
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, Layer, RunId, TxnAppId}
import lakehouse.ingestion.engine.delta.BatchWrite.Merged
import lakehouse.ingestion.engine.delta.{BatchWrite, CommitMetadata, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.silver.{SilverBatch, SilverChanges, SilverWriter}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.SaidByHand
import lakehouse.ingestion.it.support.CapturedLogs
import lakehouse.ingestion.logstore.CommitContext
import org.apache.logging.log4j.Level
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, lit}
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The changes of a batch of Silver that came late are counted before its merge (discovery §17,
 * P12.0): those that are not after the row that the table has of their key (ADR-0028 §4), which
 * the merge is given and does not apply. With them, the changes that a merge did not apply are
 * told apart, since no count of Delta does it: the others have the values of their row already.
 *
 * '''What a count is held to here''' is a merge of the same changes into a copy of the table,
 * with the guard alone and no comparison of values, written apart from the engine's: the rows
 * that it is given and does not apply are those that came late, and no other.
 *
 * '''The read of the count''' is bounded by the oldest of the changes, and what it leaves out is
 * Delta's to say, by what it keeps of the values of each file (`DeltaDataSkippingContractSpec`):
 * the cases here are those where a bound read by hand would leave out a row that counts.
 *
 * '''Between the count and the merge''' a test changes the table where a run would find it
 * changed: once the rows of an attempt are shaped, and before its transaction.
 *
 * Every table is made as a run makes it: by a rebuild, the first batch of its source.
 */
final class SilverLateChangesSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues
    with CoordinatedDeltaSuite {

  import SilverLateChangesSpec._

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())

  private val orders = SourceId.parse("shop.orders").value
  private val returns = SourceId.parse("shop.returns").value
  private val madeAt = Instant.parse("2026-12-01T10:15:30.123456Z")
  private val mergedAt = Instant.parse("2026-12-02T09:00:00.654321Z")
  private val copies = new AtomicInteger

  private def table(name: String): TableLocation = locator.locate(RelativePath.parse(name).value)

  private def batch(of: SourceId, seq: Long, at: Instant = mergedAt): SilverBatch =
    SilverBatch(
      RunId.generate(),
      of,
      BatchId(TxnAppId.of(of, Layer.Silver), BatchSeq.of(seq).value),
      at,
      SaidByHand.NoWatermark
    )

  private def writerOf(batch: SilverBatch, afterShape: () => Unit = () => ()): SilverWriter =
    new SilverWriter(
      lake,
      new DeltaTableTransactions(spark),
      CommitContext.forRun(batch.run.uuid),
      afterShape
    )

  /**
   * Changes of a source as `SilverChanges` gives them: a key, a value, and what a change says.
   *
   * @param more how many columns of its source a row has besides, before those of the engine
   */
  private def changes(of: SourceId, more: Int = 0)(rows: Change*): DataFrame = {
    val session = spark
    import session.implicits._
    val given = rows
      .map(row => (row.id, row.amount, of.value, row.order, row.version, row.deleted))
      .toDF("order_id", "amount", EngineColumns.SourceId, Order, Version, EngineColumns.IsDeleted)
    val fillers = (1 to more).map(n => lit(s"f$n").as(s"filler_$n"))
    given.select(
      Seq(col("order_id"), col("amount")) ++ fillers ++
        Seq(EngineColumns.SourceId, Order, Version, EngineColumns.IsDeleted).map(col): _*
    )
  }

  /** The oldest of changes, as the pass that makes them says it (`SilverChangesSpec`). */
  private def oldestOf(rows: Seq[Change]): SilverChanges.Oldest =
    SilverChanges.Oldest(
      rows.flatMap(_.order).map(_.toInstant).minOption,
      rows.filter(_.order.isEmpty).map(_.version).minOption
    )

  /** The first batch of a source in a table: its rows, in place of what the table had of it. */
  private def rebuilt(
      target: TableLocation,
      of: SourceId,
      rows: DataFrame,
      others: Seq[SourceId] = Nil,
      partitionBy: Seq[String] = Seq(EngineColumns.SourceId)
  ): Unit = {
    val first = batch(of, 1, madeAt)
    val written = writerOf(first).rebuild(target, first, rows, partitionBy, others)
    written shouldBe a[BatchWrite.Written]
    ()
  }

  /** A table of rows of orders, as its first batch leaves it. */
  private def made(name: String, rows: Change*): TableLocation = {
    val target = table(s"silver/shop/$name")
    rebuilt(target, orders, changes(orders)(rows: _*))
    target
  }

  /** The merge of changes of orders, which counts before it those that came late. */
  private def merge(
      target: TableLocation,
      seq: Long,
      rows: Seq[Change],
      afterShape: () => Unit = () => (),
      more: Int = 0
  ): Merged = {
    val second = batch(orders, seq)
    writerOf(second, afterShape).merge(
      target,
      second,
      changes(orders, more)(rows: _*),
      Keys,
      oldest = Some(oldestOf(rows))
    ) match {
      case done: Merged => done
      case other => fail(s"the batch was not merged by this write: $other")
    }
  }

  /**
   * How many changes of a batch of orders came late, as the run that finds it written knows it:
   * by its commit alone, and by the rule of the run that wrote it.
   */
  private def foundWritten(target: TableLocation, seq: Long): Option[Long] = {
    val tables = new DeltaTableTransactions(spark)
    val of = batch(orders, seq)
    val commit = tables.commit(target, of.id).value
    commit.late
      .filter(BatchWrite.stillSo(tables, target, of.id, of.source, _, commit))
      .map(_.rows)
  }

  private def read(table: TableLocation): DataFrame = spark.read.format("delta").load(table.uri)

  private def versionOf(table: TableLocation): Long =
    DeltaTable.forPath(spark, table.uri).history(1).select("version").head().getLong(0)

  /**
   * How many of the changes a merge with the guard alone does not apply, into a copy of the
   * table as it is: the guard as text, written apart from the engine's, and no comparison of
   * values, so that a change that is its row is applied, and only one that came late is not.
   */
  private def lateByAMergeAlone(target: TableLocation, rows: Seq[Change], more: Int = 0): Long = {
    val copy = table(s"oracle/copy-${copies.incrementAndGet()}")
    read(target).write.format("delta").save(copy.uri)
    val given = changes(orders, more)(rows: _*)
      .withColumn(EngineColumns.DeletedAt, lit(null).cast("timestamp"))
      .withColumn(EngineColumns.RunId, lit("no-run"))
      .withColumn(EngineColumns.BatchSeq, lit(0L))
    DeltaTable
      .forPath(spark, copy.uri)
      .as("t")
      .merge(
        given.as("s"),
        s"t.${EngineColumns.SourceId} = '${orders.value}' AND t.order_id = s.order_id"
      )
      .whenMatched(AfterAsText)
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute()
    val metrics = DeltaTable
      .forPath(spark, copy.uri)
      .history(1)
      .select("operationMetrics")
      .head()
      .getMap[String, String](0)
    metrics("numSourceRows").toLong - metrics("numTargetRowsInserted").toLong -
      metrics("numTargetRowsUpdated").toLong
  }

  /** No change came late, and no file of the table was read to know it. */
  private def ofNone(done: Merged): Unit =
    (done.notAfter.value.rows, done.notAfter.value.filesRead) shouldBe ((0L, 0)): Unit

  /** The rows that a merge was given and did not apply: those that came late among them. */
  private def notApplied(done: Merged): Long = done.rowsGiven.value - done.rows.value

  // ---------------------------------------------------------------------------------------------
  // What came late
  // ---------------------------------------------------------------------------------------------

  test("the changes that came late are counted before the merge, apart from those of its row") {
    val target = made(
      "late",
      Change(1, "10", Some(At), 5),
      Change(2, "20", Some(At), 5),
      Change(3, "30", Some(Later), 5),
      Change(4, "40", Some(At), 5),
      Change(5, "50", Some(At), 5)
    )
    val given = Seq(
      // Its row, read again by a later batch of Bronze: after it, and not applied.
      Change(1, "10", Some(At), 6),
      // A change of its row.
      Change(2, "21", Some(At), 6),
      // Late: of an order before that of its row.
      Change(3, "31", Some(At), 6),
      // Late: of the order of its row, and of its version of Bronze, or of one before.
      Change(4, "41", Some(At), 5),
      Change(5, "51", Some(At), 4),
      // A key that the table does not have.
      Change(6, "60", Some(At), 6)
    )
    val late = lateByAMergeAlone(target, given)
    late shouldBe 3

    val done = merge(target, 2, given)

    done.notAfter.value.rows shouldBe late
    done.notAfter.value.filesRead should be > 0
    (done.rows, done.rowsGiven) shouldBe ((Some(2L), Some(6L)))
    // And the one that is neither written nor late has the values of its row.
    notApplied(done) - late shouldBe 1
    // The commit says the same, to who finds the batch written.
    new DeltaTableTransactions(spark).commit(target, batch(orders, 2).id).value.late shouldBe
      Some(CommitMetadata.Late(late, asOfVersion = done.version - 1))
    foundWritten(target, 2) shouldBe Some(late)
  }

  test("a change with no order is late against a row that has one, or of its version of Bronze") {
    val target = made(
      "no-order",
      Change(1, "10", Some(At), 5),
      Change(2, "20", None, 5),
      Change(3, "30", None, 7),
      Change(4, "40", None, 5),
      Change(5, "50", None, 6)
    )
    val given = Seq(
      // Late: one with no order is before any that has one, whatever their versions.
      Change(1, "11", None, 9),
      // After its row, by the version of Bronze alone.
      Change(2, "21", None, 6),
      // Late: of the version of its row, the least of those of the changes among them.
      Change(3, "31", None, 7),
      Change(5, "51", None, 6),
      // Its row, read again.
      Change(4, "40", None, 6)
    )
    val late = lateByAMergeAlone(target, given)
    late shouldBe 3

    val done = merge(target, 2, given)

    done.notAfter.value.rows shouldBe late
    done.notAfter.value.filesRead should be > 0
    (done.rows, done.rowsGiven) shouldBe ((Some(1L), Some(5L)))
    notApplied(done) - late shouldBe 1
  }

  test("a row that is marked is the row of its key: a change that is not after its mark is late") {
    val target = made(
      "marked",
      Change(1, "10", Some(Later), 5, deleted = true),
      Change(2, "20", Some(At), 5, deleted = true)
    )
    val given = Seq(Change(1, "10", Some(At), 6), Change(2, "20", Some(Later), 6))
    val late = lateByAMergeAlone(target, given)
    late shouldBe 1

    val done = merge(target, 2, given)

    done.notAfter.value.rows shouldBe late
    // The other brings its row back.
    done.rows shouldBe Some(1L)
  }

  // ---------------------------------------------------------------------------------------------
  // What the read of the count leaves out, and what it does not
  // ---------------------------------------------------------------------------------------------

  test("where no file could hold a row that a change is not after, none is read, and it is said") {
    val ordered = made("newer", Change(1, "10", Some(At), 5), Change(2, "20", Some(At), 5))
    val (byOrder, logged) = CapturedLogs.under(classOf[SilverWriter].getName, Level.INFO) {
      merge(ordered, 2, Seq(Change(1, "11", Some(Later), 6), Change(3, "30", Some(Later), 6)))
    }
    ofNone(byOrder)
    byOrder.rows shouldBe Some(2L)
    // With no value of the source: neither moment is in the line.
    val said = logged.filter(_.level == Level.INFO).map(_.message).filter(_.contains("came late"))
    said should have size 1
    said.head should startWith("0 of the changes of ")
    said.head should include("No file of the table could hold a row that one of them is not after")
    said.head should include("with an order that is not before the least of the changes")
    said.head should not include "2026-"

    // The snapshots of a full load: no order, and each batch of a later version of Bronze.
    val whole = made("newer-snapshots", Change(1, "10", None, 5), Change(2, "20", None, 5))
    val (byVersion, again) = CapturedLogs.under(classOf[SilverWriter].getName, Level.INFO) {
      merge(whole, 2, Seq(Change(1, "10", None, 6), Change(2, "21", None, 6)))
    }
    ofNone(byVersion)
    (byVersion.rows, byVersion.rowsGiven) shouldBe ((Some(1L), Some(2L)))
    again.map(_.message).filter(_.contains("came late")).head should include(
      "with an order, or with a version of Bronze that is not before the least of the changes " +
        "that have no order"
    )
  }

  test("the rows of another source are none of those read, whatever their orders and their keys") {
    Seq("by the source" -> Seq(EngineColumns.SourceId), "not partitioned" -> Nil).foreach {
      case (how, partitionBy) =>
        withClue(s"$how: ") {
          val target = table(s"silver/shop/shared-${partitionBy.size}")
          rebuilt(
            target,
            orders,
            changes(orders)(Change(1, "10", Some(At), 5)),
            Seq(returns),
            partitionBy
          )
          // The same keys, of orders after those of the changes.
          rebuilt(
            target,
            returns,
            changes(returns)(Change(1, "70", Some(Latest), 5), Change(2, "71", Some(Latest), 5)),
            Seq(orders),
            partitionBy
          )

          val done =
            merge(target, 2, Seq(Change(1, "11", Some(Later), 6), Change(2, "20", Some(Later), 6)))

          // Not even their file: the source of the batch is a literal of the read, as the order.
          ofNone(done)
          done.rows shouldBe Some(2L)
        }
    }
  }

  test("a table whose order Delta keeps no values of is read whole, and counted the same") {
    // More columns of its source than Delta keeps the values of: the order is after them.
    val more = 40
    val target = table("silver/shop/wide")
    rebuilt(
      target,
      orders,
      changes(orders, more)(Change(1, "10", Some(At), 5), Change(2, "20", Some(Latest), 5))
    )
    val given = Seq(Change(1, "11", Some(Later), 6), Change(2, "21", Some(Later), 6))
    val late = lateByAMergeAlone(target, given, more)
    late shouldBe 1

    val done = merge(target, 2, given, more = more)
    done.notAfter.value.rows shouldBe late
    done.notAfter.value.filesRead should be > 0

    // And a batch that is newer than every row reads its files all the same.
    val newer = Seq(Change(1, "12", Some(Latest), 7), Change(2, "22", Some(Latest), 7))
    val ofTheNewer = merge(target, 3, newer, more = more).notAfter.value
    ofTheNewer.rows shouldBe 0
    ofTheNewer.filesRead should be > 0
    // Narrower, the same batch reads none of them.
    val narrow = made("narrow", Change(1, "10", Some(At), 5), Change(2, "20", Some(Later), 5))
    ofNone(merge(narrow, 2, newer))
  }

  test("two orders within one millisecond are told apart, though Delta keeps neither whole") {
    def within(micros: Long): Option[Timestamp] =
      Some(Timestamp.from(At.toInstant.plusNanos(micros * 1000)))
    // What Delta keeps of the file is cut to the millisecond: its greatest order is said to be
    // before the least of the changes, and a row of it is after that.
    val target =
      made("one-millisecond", Change(1, "10", within(100), 5), Change(2, "20", within(900), 5))
    val given = Seq(Change(1, "11", within(500), 6), Change(2, "21", within(500), 6))
    val late = lateByAMergeAlone(target, given)
    late shouldBe 1

    val done = merge(target, 2, given)

    done.notAfter.value.rows shouldBe late
    done.notAfter.value.filesRead should be > 0
    done.rows shouldBe Some(1L)
  }

  test(
    "a merge that is not told the oldest of its changes applies the same, and counts none late"
  ) {
    val rows = Seq(Change(1, "10", Some(At), 5), Change(2, "20", Some(Later), 5))
    val (told, untold) = (made("told", rows: _*), made("untold", rows: _*))
    val given = Seq(Change(1, "11", Some(Later), 7), Change(2, "21", Some(At), 7))
    val second = batch(orders, 2)

    merge(told, 2, given).notAfter.value.rows shouldBe 1
    val done = writerOf(second).merge(untold, second, changes(orders)(given: _*), Keys) match {
      case done: Merged => done
      case other => fail(s"the batch was not merged by this write: $other")
    }

    // Not known, and not none: neither the run nor its commit says a number.
    done.notAfter shouldBe None
    new DeltaTableTransactions(spark).commit(untold, second.id).value.late shouldBe None
    (done.rows, notApplied(done)) shouldBe ((Some(1L), 1L))
    def left(table: TableLocation) =
      read(table).select("order_id", "amount").collect().map(_.toString).sorted.toSeq
    left(untold) shouldBe left(told)
  }

  // ---------------------------------------------------------------------------------------------
  // Between the count and the merge
  // ---------------------------------------------------------------------------------------------

  /** A table of orders of two files, which a compaction has something to put together of. */
  private def ofTwoFiles(name: String): TableLocation = {
    val target = made(name, Change(1, "10", Some(At), 5), Change(2, "20", Some(Later), 5))
    merge(target, 2, Seq(Change(3, "30", Some(Later), 6))).rows shouldBe Some(1L)
    target
  }

  /** One change of its row, and one that came late. */
  private val oneLate = Seq(Change(1, "11", Some(Later), 7), Change(2, "21", Some(At), 7))

  test("a change is late against a row that the last version before its merge wrote") {
    val target = ofTwoFiles("of-the-last-version")
    val before = versionOf(target)
    // The order 3 is in the table since its last commit, and in no version before it.
    val given = Seq(Change(1, "11", Some(Later), 7), Change(3, "31", Some(At), 7))
    lateByAMergeAlone(target, given) shouldBe 1

    val done = merge(target, 3, given)

    done.notAfter.value shouldBe
      BatchWrite.NotAfter(1, done.notAfter.value.filesRead, asOfVersion = before)
    (done.rows, notApplied(done)) shouldBe ((Some(1L), 1L))
  }

  test("a compaction between the count and the merge leaves what was counted as it is") {
    val target = ofTwoFiles("compacted")
    val before = versionOf(target)
    val late = lateByAMergeAlone(target, oneLate)

    val done = merge(
      target,
      3,
      oneLate,
      afterShape = () => DeltaTable.forPath(spark, target.uri).optimize().executeCompaction(): Unit
    )

    // The compaction made a version, between that of the count and that of the merge.
    done.version shouldBe before + 2
    done.notAfter.value.rows shouldBe late
    late shouldBe 1
    foundWritten(target, 3) shouldBe Some(late)
    // Nor is it another's to change what the commit says, once it is there.
    DeltaTable.forPath(spark, target.uri).delete("order_id = 2")
    foundWritten(target, 3) shouldBe Some(late)
  }

  test("so does the batch of another source of the table, written between them") {
    val target = table("silver/shop/shared-between")
    rebuilt(
      target,
      orders,
      changes(orders)(Change(1, "10", Some(At), 5), Change(2, "20", Some(Later), 5)),
      Seq(returns)
    )
    rebuilt(target, returns, changes(returns)(Change(1, "70", Some(At), 5)), Seq(orders))
    val before = versionOf(target)
    val ofReturns = batch(returns, 2)

    val done = merge(
      target,
      2,
      oneLate,
      afterShape = () => {
        val theirs = writerOf(ofReturns)
          .merge(target, ofReturns, changes(returns)(Change(1, "71", Some(Later), 6)), Keys)
        theirs shouldBe a[Merged]
        ()
      }
    )

    done.version shouldBe before + 2
    done.notAfter.value.rows shouldBe 1
    foundWritten(target, 2) shouldBe Some(1L)
  }

  test("a writer that is none of the engine's, between them, leaves the count as not known") {
    val target = ofTwoFiles("deleted-by-hand")
    val before = versionOf(target)

    // The row that a change came late for is deleted by hand: the merge adds the change.
    val (done, logged) = CapturedLogs.of(classOf[BatchWrite]) {
      merge(
        target,
        3,
        oneLate,
        afterShape = () => DeltaTable.forPath(spark, target.uri).delete("order_id = 2")
      )
    }

    done.version shouldBe before + 2
    // The batch is written as the table was when its merge read it.
    done.rows shouldBe Some(2L)
    done.notAfter shouldBe None
    val warned = logged.filter(_.level == Level.WARN).map(_.message)
    warned should have size 1
    warned.head should include(s"was changed at its version ${before + 1} by a commit that may")
    warned.head should include("how many of its rows came late is recorded as not known")
    // The commit says what was counted, and who finds the batch written holds it to the same.
    new DeltaTableTransactions(spark).commit(target, batch(orders, 3).id).value.late shouldBe
      Some(CommitMetadata.Late(1, asOfVersion = before))
    val (found, again) = CapturedLogs.of(classOf[BatchWrite])(foundWritten(target, 3))
    found shouldBe None
    again.filter(_.level == Level.WARN).map(_.message) shouldBe warned
  }

  test("what a commit says came late is not known once the log keeps no commit between the two") {
    val target = ofTwoFiles("compacted-and-cleaned-up")
    val before = versionOf(target)
    val done = merge(
      target,
      3,
      oneLate,
      afterShape = () => DeltaTable.forPath(spark, target.uri).optimize().executeCompaction(): Unit
    )
    done.version shouldBe before + 2
    foundWritten(target, 3) shouldBe Some(1L)

    // Forty days pass, and a checkpoint cleans the log up: of the commits it keeps that of the
    // batch, and not that of the compaction before it.
    val log = Paths.get(URI.create(target.uri)).resolve("_delta_log")
    def kept: Seq[Long] =
      (0L to done.version).filter(v => Files.exists(log.resolve(f"$v%020d.json")))
    val old = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    kept.foreach(v => Files.setLastModifiedTime(log.resolve(f"$v%020d.json"), old))
    val table = DeltaLog.forTable(spark, target.uri)
    table.checkpoint(table.update())
    DeltaLog.clearCache()
    kept shouldBe Seq(done.version)

    // The commit says what it said. Whether it is still true nothing says: it is not known.
    new DeltaTableTransactions(spark).commit(target, batch(orders, 3).id).value.late shouldBe
      Some(CommitMetadata.Late(1, asOfVersion = before))
    val (found, logged) = CapturedLogs.of(classOf[BatchWrite])(foundWritten(target, 3))
    found shouldBe None
    val warned = logged.filter(_.level == Level.WARN).map(_.message)
    warned should have size 1
    warned.head should include(s"was changed at its version ${before + 1} by a commit that may")
    warned.head should include("or that the log no longer keeps")
  }

  test("a table changed under an attempt is counted again, as the attempt after it finds it") {
    val target = ofTwoFiles("counted-again")
    val before = versionOf(target)
    val attempts = new AtomicInteger

    // The first attempt finds no change late. Before its transaction, the row of one of its
    // changes is given a later order by hand, and the table a property: its commit is refused
    // for the second (ADR-0026), and the attempt after it counts the first.
    val given = Seq(Change(1, "11", Some(Later), 7), Change(3, "31", Some(Latest), 7))
    lateByAMergeAlone(target, given) shouldBe 0
    val done = merge(
      target,
      3,
      given,
      afterShape = () =>
        if (attempts.incrementAndGet() == 1) {
          DeltaTable
            .forPath(spark, target.uri)
            .updateExpr("order_id = 1", Map(Order -> s"TIMESTAMP '$Latest'"))
          spark.sql(s"ALTER TABLE delta.`${target.uri}` SET TBLPROPERTIES ('test.changed' = '1')")
          ()
        }
    )

    attempts.get shouldBe 2
    done.conflicts shouldBe 1
    done.version shouldBe before + 3
    // Of the table as the second attempt found it, with nothing between its count and its commit.
    done.notAfter.value.rows shouldBe 1
    done.rows shouldBe Some(1L)
    // Which is what its commit says, and not what the first counted, of the table before that.
    new DeltaTableTransactions(spark).commit(target, batch(orders, 3).id).value.late shouldBe
      Some(CommitMetadata.Late(1, asOfVersion = before + 2))
    foundWritten(target, 3) shouldBe Some(1L)
  }

  test("a count of more rows than the merge left out is not known, whatever the log says") {
    val target = ofTwoFiles("under-another-name")

    // The row that a change came late for is taken away by a commit that holds the transaction
    // of another sequence, as no writer of the engine does: nothing in the log tells it from the
    // batch of another source, and the merge adds the change that was counted as late.
    val (done, logged) = CapturedLogs.of(classOf[BatchWrite]) {
      merge(
        target,
        3,
        Seq(Change(2, "21", Some(At), 7)),
        afterShape = () =>
          read(target)
            .where("false")
            .write
            .format("delta")
            .mode("overwrite")
            .option(
              "replaceWhere",
              s"${EngineColumns.SourceId} = '${orders.value}' AND order_id = 2"
            )
            .option("txnAppId", "of-no-source")
            .option("txnVersion", "1")
            .save(target.uri)
      )
    }

    (done.rows, done.rowsGiven) shouldBe ((Some(1L), Some(1L)))
    done.notAfter shouldBe None
    val warned = logged.filter(_.level == Level.WARN).map(_.message)
    warned should have size 1
    warned.head should startWith("1 rows of ")
    warned.head should include("says that 0 of the rows that it was given changed nothing")
    foundWritten(target, 3) shouldBe None
  }
}

object SilverLateChangesSpec {

  private val Keys: Seq[String] = Seq("order_id")
  private val Order = EngineColumns.SourceOrder
  private val Version = EngineColumns.BronzeVersion

  private val At = Timestamp.from(Instant.parse("2026-11-30T08:00:00Z"))
  private val Later = Timestamp.from(Instant.parse("2026-12-01T08:00:00Z"))
  private val Latest = Timestamp.from(Instant.parse("2026-12-02T08:00:00Z"))

  /**
   * Whether a change is after the row of its key (ADR-0028 §4), as text of SQL: what the engine
   * has as `SilverWriter.After`, written again here, for a merge that the engine does not make.
   */
  private val AfterAsText =
    s"(s.$Order IS NOT NULL AND (t.$Order IS NULL OR s.$Order > t.$Order)) OR " +
      s"(s.$Order <=> t.$Order AND s.$Version > t.$Version)"

  /** A change of a key: its value, the order of its source, its version of Bronze, its kind. */
  final private case class Change(
      id: Long,
      amount: String,
      order: Option[Timestamp],
      version: Long,
      deleted: Boolean = false
  )
}
