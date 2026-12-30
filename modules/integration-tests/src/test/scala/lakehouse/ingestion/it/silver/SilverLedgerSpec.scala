package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}

import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Profile, Source}
import lakehouse.ingestion.core.control.{Layer, OperatorRequest, Staging, TxnAppId}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.SilverPlan.Rebuild
import lakehouse.ingestion.it.ingestion.IngestionLedger.{Commit, Reads, Rule}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.{col, lit}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The ledger of the sequence of a source into Silver, on real tables (P10.11): what `LedgerFacts`
 * reads of the control plane and of the table that runs of the engine left, as they should be,
 * and then with one thing made wrong by hand, which the ledger names and nothing else.
 *
 * The rules are `IngestionLedgerSpec`'s, on facts made by hand. This is that the facts are read:
 * a rule that is asked of facts that were not read finds nothing, whatever the tables have.
 */
final class SilverLedgerSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with SilverRunsSuite {

  // Every test here breaks by hand what its runs left, and asks the ledger itself: the one
  // that the suite asks after each test would find what the test put there.
  override protected def asksTheLedgerItself: Boolean = true

  // As any suite of runs has it, but for the tests of the staging, whose batches stage their rows.
  private var staging = Profile.Silver.Default
  override protected def stagesFrom: Profile.Silver = staging

  /** `body`, with every batch of its runs staging its rows, however few. */
  private def staged[T](body: => T): T = {
    staging = Profile.Silver(stagingFromRows = 0L)
    try body
    finally staging = Profile.Silver.Default
  }

  private def stagingOf(of: Source): String = locator.locate(Staging.table(of.id, Layer.Silver)).uri

  private def rules(of: Source): Set[Rule] = ledgerViolations(of).map(_.rule).toSet

  /**
   * A source after a rebuild and a range: the rows 1 and 2 by the first, and then the row 1
   * written again and the row 3 by the second. With the versions of Bronze that each read to.
   */
  private def ran(): (Source, Long, Long) = {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n1,11\n3,30\n", anHourAgo.plusSeconds(60))
    ingested(toSilver(source))
    (source, first, second)
  }

  /** Rows that no run wrote, in the table of Silver of a source: some of its own, changed. */
  private def byHand(of: Source)(rows: DataFrame => DataFrame): Unit =
    rows(spark.read.format("delta").load(silver(of).uri)).write
      .format("delta")
      .mode("append")
      .save(silver(of).uri)

  private def runOf(of: Source, seq: Long): String = batch(of, seq).committedBy.value.toString

  test("the ledger reads the batches of Silver by their plans, and the rows of the source") {
    val (source, first, second) = ran()

    val (app, facts) = ledgersOf(source).last
    app shouldBe TxnAppId.of(source.id, Layer.Silver)
    facts.layer shouldBe Layer.Silver
    facts.batches.map(_.reads.value) shouldBe Seq(
      Reads(Reads.Rebuild, None, first),
      Reads(Reads.Range, Some(first), second)
    )
    val table = facts.data.loneElement
    table.uri shouldBe silver(source).uri
    table.commits.map(_.txns) shouldBe Seq(Seq(1L), Seq(2L))
    table.rows.map(rows => (rows.run, rows.batch, rows.count)).sorted shouldBe
      Seq((runOf(source, 1), 1L, 1L), (runOf(source, 2), 2L, 2L)).sorted
    table.keysTwice shouldBe 0
    assertLedger(source)

    // The rows of another source in the table are none of its own, with its keys or not.
    byHand(source)(_.withColumn(EngineColumns.SourceId, lit("shop.another")))
    // The commit by hand is built whole: it says no run and no state, whatever those of the
    // batches before it say.
    ledgersOf(source).last._2.data.loneElement shouldBe table.copy(
      commits = table.commits :+ Commit(2, Nil)
    )
    assertLedger(source)
  }

  test("a key of the source in two rows of its table") {
    val (source, _, _) = ran()
    // Of the batch that a later one is in the table after: no more rows than its run wrote.
    byHand(source)(_.where(col("id") === "2"))

    rules(source) shouldBe Set(Rule.KeyTwice)
  }

  test("more rows under the last batch than its run wrote") {
    val (source, _, _) = ran()
    byHand(source)(_.where(col("id") === "3").withColumn("id", lit("9")))

    rules(source) shouldBe Set(Rule.RowsNotAsCounted)
  }

  test("a cursor that is not the one that the plan of the last batch leaves") {
    val (source, first, _) = ran()
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_state SET watermark = jsonb_build_object('bronze_version', ?) " +
          "WHERE source_id = ? AND layer = 'silver'",
        Long.box(first),
        source.id.value
      ) shouldBe 1: Unit
    }

    rules(source) shouldBe Set(Rule.StateNotOfLastBatch)
  }

  test("a row of the source under a batch before the last rebuild of its table") {
    val (source, _, second) = ran()
    // Change data set off for the table of Bronze, as an operator sets it: the next batch reads
    // no range, and makes the rows of the source again from its cursor.
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(source).uri}` " +
          "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
      )
      .collect(): Unit
    ingested(toSilver(source))
    planOf(source, 3) shouldBe a[Rebuild]
    planOf(source, 3).asInstanceOf[Rebuild].from shouldBe Some(second)
    assertLedger(source)

    val first = runOf(source, 1)
    byHand(source) {
      _.where(col("id") === "3")
        .withColumn("id", lit("9"))
        .withColumn(EngineColumns.RunId, lit(first))
        .withColumn(EngineColumns.BatchSeq, lit(1L))
    }

    rules(source) shouldBe Set(Rule.RowsBeforeARebuild)
  }

  test("the ledger reads the staging of a source, and a row that it holds with nothing planned") {
    val (source, _, _) = staged(ran())

    val facts = ledgersOf(source).last._2
    facts.batches.map(_.staged) shouldBe Seq(Some(true), Some(true))
    val held = facts.staging.value
    held.uri shouldBe stagingOf(source)
    held.commits.flatMap(_.txns) shouldBe Seq(1L, 2L)
    (held.rows, held.files, held.sweptAt) shouldBe ((0L, Nil, None))
    assertLedger(source)

    // A row in the last version of the staging, which no batch that is planned staged.
    val schema = spark.read.format("delta").load(stagingOf(source)).schema
    spark
      .createDataFrame(java.util.List.of(Row.fromSeq(Seq.fill(schema.size)(null))), schema)
      .write
      .format("delta")
      .mode("append")
      .save(stagingOf(source))

    rules(source) shouldBe Set(Rule.HeldWithNothingPlanned)
  }

  test("a file left in the staging a lease before the reset that swept it") {
    val (source, _, _) = staged(ran())
    val actions =
      new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)
    val asked = OperatorRequest.of("ops.oncall", "the ledger of the staging").value
    actions.resetSilver(source, versionOf(source), asked) shouldBe a[OperatorActions.Outcome.Done]
    ledgersOf(source).last._2.staging.value.sweptAt should not be empty
    assertLedger(source)

    // One written by hand now, as a sweep of a staging with no table keeps it, and one before.
    val directory = Paths.get(URI.create(stagingOf(source)))
    Files.write(directory.resolve("part-00000-recent.snappy.parquet"), Array[Byte](1)): Unit
    assertLedger(source)
    val old = Files.write(directory.resolve("part-00000-old.snappy.parquet"), Array[Byte](1))
    Files.setLastModifiedTime(old, FileTime.fromMillis(System.currentTimeMillis() - 3 * 60000L))

    rules(source) shouldBe Set(Rule.LeftAfterASweep)
  }
}
