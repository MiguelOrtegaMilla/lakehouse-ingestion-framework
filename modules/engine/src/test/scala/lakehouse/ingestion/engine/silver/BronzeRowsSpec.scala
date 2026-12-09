package lakehouse.ingestion.engine.silver

import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.delta.CommitMetadata
import org.apache.spark.sql.delta.actions._
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * How many rows of a source the change data of a commit has, of what the commit says of itself
 * and of its files (`BronzeRanges.rowsOf`), by a table of commits, with no table and no I/O.
 * What Delta writes in a commit, and whether the count is what a read of it has, is the
 * contract of `BronzeRangesSpec`, on real tables.
 */
final class BronzeRowsSpec extends AnyFunSuite with Matchers with EitherValues {

  private val orders = SourceId.parse("shop.orders").value
  private val returns = SourceId.parse("shop.returns").value

  /** What a batch of the engine says of its commit, with the transaction that bears it out. */
  private def ofABatch(source: SourceId, seq: Long): Seq[Action] = {
    val app = TxnAppId.of(source, Layer.Bronze)
    val said = CommitMetadata(RunId.generate(), source, BatchId(app, BatchSeq.of(seq).value)).text
    Seq(
      SetTransaction(app.value, seq, Some(1L)),
      CommitInfo.empty(Some(1L)).copy(userMetadata = Some(said))
    )
  }

  private val ofAnOperator: Seq[Action] = Seq(CommitInfo.empty(Some(1L)))

  private def added(records: Option[Long], dataChange: Boolean = true): AddFile =
    AddFile(
      s"part-${java.util.UUID.randomUUID()}.parquet",
      Map.empty,
      size = 1024L,
      modificationTime = 1L,
      dataChange = dataChange,
      stats = records.map(count => s"""{"numRecords":$count}""").orNull
    )

  private def removed(dataChange: Boolean): RemoveFile =
    RemoveFile("part-0.parquet", Some(1L), dataChange = dataChange)

  test("a commit of a batch of the source has the records of the files that it adds") {
    val commit = ofABatch(orders, 3) ++ Seq(added(Some(3L)), added(Some(4L)), added(Some(0L)))

    BronzeRanges.rowsOf(commit, orders).value shouldBe 7L
  }

  test("a commit of a batch of another source of the table has no row of this one") {
    BronzeRanges.rowsOf(ofABatch(returns, 3) :+ added(Some(5L)), orders).value shouldBe 0L
  }

  test("a commit that changes no row has none, whoever made it") {
    // What makes a table, or changes what it says of itself.
    BronzeRanges.rowsOf(ofAnOperator, orders).value shouldBe 0L
    BronzeRanges.rowsOf(ofABatch(orders, 3), orders).value shouldBe 0L
    // A compaction: the rows that the table had, written again.
    val compaction =
      ofAnOperator ++ Seq(removed(dataChange = false), added(Some(9L), dataChange = false))
    BronzeRanges.rowsOf(compaction, orders).value shouldBe 0L
  }

  test("a commit that changes the table for a batch is of no batch: none of its rows counts") {
    // What the engine writes for a batch before its rows (discovery §17, P11.4): its run and its
    // batch, and no transaction.
    import CommitMetadata.TableChange
    def ofAChange(change: TableChange): Seq[Action] = {
      val app = TxnAppId.of(orders, Layer.Bronze)
      val batch = BatchId(app, BatchSeq.of(3).value)
      val said = CommitMetadata(RunId.generate(), orders, batch, tableChange = Some(change)).text
      Seq(CommitInfo.empty(Some(1L)).copy(userMetadata = Some(said)))
    }
    // A property of the table set on: no row.
    BronzeRanges.rowsOf(ofAChange(TableChange.ChangeData), orders).value shouldBe 0L
    BronzeRanges.rowsOf(ofAChange(TableChange.TypeWidening), orders).value shouldBe 0L
    // Every row written again under another partitioning, as Delta marks it: rows that no batch
    // appends, which are not counted.
    val repartitioned =
      ofAChange(TableChange.Partitioning) ++ Seq(removed(dataChange = true), added(Some(9L)))
    BronzeRanges.rowsOf(repartitioned, orders).left.value shouldBe
      "changes rows, and is the commit of no batch of the engine"
  }

  test("a commit that changes rows and is of no batch of the engine is not counted") {
    val why = "changes rows, and is the commit of no batch of the engine"

    BronzeRanges.rowsOf(ofAnOperator :+ added(Some(5L)), orders).left.value shouldBe why
    BronzeRanges.rowsOf(ofAnOperator :+ removed(dataChange = true), orders).left.value shouldBe why
    // Nor one that says a batch which the transaction of its commit does not bear out.
    val said = ofABatch(orders, 3).collect { case info: CommitInfo => info }
    BronzeRanges.rowsOf(said :+ added(Some(5L)), orders).left.value shouldBe why
  }

  test("a file that does not say how many records it has leaves its commit not counted") {
    val commit = ofABatch(orders, 3) ++ Seq(added(Some(3L)), added(None))

    BronzeRanges.rowsOf(commit, orders).left.value shouldBe
      "has a file that does not say how many records it has"
    // Of another source, it is none of this one's rows, whatever it says.
    BronzeRanges.rowsOf(ofABatch(returns, 3) :+ added(None), orders).value shouldBe 0L
  }

  test("a commit of a batch that takes rows away is not counted: no batch of Bronze does") {
    val why = "is of a batch of the engine and takes rows away, which no batch of Bronze does"
    val changes = AddCDCFile("_change_data/cdc-0.parquet", Map.empty, 512L)

    Seq(removed(dataChange = true), changes).foreach { action =>
      Seq(orders, returns).foreach { of =>
        BronzeRanges
          .rowsOf(ofABatch(of, 3) ++ Seq(added(Some(3L)), action), orders)
          .left
          .value shouldBe
          why
      }
    }
  }
}
