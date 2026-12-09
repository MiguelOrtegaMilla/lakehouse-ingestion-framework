package lakehouse.ingestion.engine.silver

import lakehouse.ingestion.core.config.{RelativePath, SourceId}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.Batches.Taken
import lakehouse.ingestion.engine.delta.CommitMetadata
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, SetTransaction}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * Where the rows of each run of Bronze were committed (ADR-0028 §3), of what the log of the
 * table and the control plane say, by a table of cases: with no table and no database.
 */
final class BronzeVersionsSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues {

  private val orders = SourceId.parse("shop.orders").value
  private val returns = SourceId.parse("shop.returns").value
  private val table = RelativePath.parse("bronze/shop/orders").value
  private val quarantine = Quarantine.table(orders, Layer.Bronze)

  private val regular = TxnAppId.of(orders, Layer.Bronze)
  private val backfill =
    TxnAppId.backfill(orders, Layer.Bronze, BackfillId.parse("history-2024").value)

  private def batch(seq: Long, app: TxnAppId = regular): BatchId =
    BatchId(app, BatchSeq.of(seq).value)

  /** A batch that a run took on, committed at a version of the table, or at one not known. */
  private def committed(run: RunId, of: BatchId, version: Option[Long]): Taken =
    Taken(run, of, Some(Vector(BatchOutput(quarantine, Some(99L)), BatchOutput(table, version))))

  private def resolved(inTheLog: Map[RunId, Long], taken: Taken*): BronzeVersions.ByRun =
    BronzeVersions.resolved(inTheLog, taken.toVector, table)

  // ---------------------------------------------------------------------------------------------
  // The run that a commit is of
  // ---------------------------------------------------------------------------------------------

  private def commit(said: Option[String], transactions: (String, Long)*): Seq[Action] =
    transactions.map { case (app, seq) => SetTransaction(app, seq, Some(1L)) } :+
      CommitInfo.empty(Some(1L)).copy(userMetadata = said)

  test("a commit is of the run that it says, where its transaction is the batch that it says") {
    val run = RunId.generate()
    val said = CommitMetadata(run, orders, batch(3)).text

    BronzeVersions.runOf(commit(Some(said), regular.value -> 3L), orders).value shouldBe run
  }

  test("a commit that says a batch which is not its transaction is of no run") {
    val said = CommitMetadata(RunId.generate(), orders, batch(3)).text

    // Another number, another sequence, and no transaction at all: any writer says what it likes.
    BronzeVersions.runOf(commit(Some(said), regular.value -> 4L), orders) shouldBe None
    BronzeVersions.runOf(commit(Some(said), backfill.value -> 3L), orders) shouldBe None
    BronzeVersions.runOf(commit(Some(said)), orders) shouldBe None
  }

  test("a commit that changes the table for a batch, and holds no transaction, is of no run") {
    // What the engine writes before the rows of a batch that turns change data or type widening
    // on, or that gives the table another partitioning: its run and its batch, and no
    // transaction, which the commit of the rows alone holds (discovery §17, P11.4).
    import CommitMetadata.TableChange
    Seq(TableChange.ChangeData, TableChange.TypeWidening, TableChange.Partitioning).foreach {
      change =>
        val said =
          CommitMetadata(RunId.generate(), orders, batch(3), tableChange = Some(change)).text
        BronzeVersions.runOf(commit(Some(said)), orders) shouldBe None
        BronzeVersions.saidBy(commit(Some(said))) shouldBe None
    }
  }

  test("a commit of another source of the table, or that says nothing to read, is of no run") {
    val ofReturns = CommitMetadata(RunId.generate(), returns, batch(3)).text

    BronzeVersions.runOf(commit(Some(ofReturns), regular.value -> 3L), orders) shouldBe None
    BronzeVersions.runOf(commit(None, regular.value -> 3L), orders) shouldBe None
    Seq("", "not json", "[1, 2]", """{"run_id": 7}""", """{"source_id": "shop.orders"}""").foreach {
      said =>
        BronzeVersions.runOf(commit(Some(said), regular.value -> 3L), orders) shouldBe None
    }
    // A run that is no run: an id that the engine makes none of.
    val notARun =
      s"""{"run_id":"not-a-uuid","source_id":"shop.orders","txn_app_id":"${regular.value}","batch_seq":3}"""
    BronzeVersions.runOf(commit(Some(notARun), regular.value -> 3L), orders) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // The version of the rows of each run
  // ---------------------------------------------------------------------------------------------

  test("the rows of a run are where the log has its commit, whatever its record says") {
    val (one, two) = (RunId.generate(), RunId.generate())

    val found = resolved(
      Map(one -> 4L, two -> 9L),
      committed(one, batch(1), Some(4L)),
      // A record that says another version than the log: the log is where the rows are.
      committed(two, batch(2), Some(8L))
    )

    found shouldBe BronzeVersions.ByRun(
      Map(one.toString -> 4L, two.toString -> 9L),
      placed = 0,
      batches = Map(batch(1) -> 4L, batch(2) -> 9L)
    )
  }

  test("a commit that the log no longer keeps is where its batch recorded it") {
    val (old, recent) = (RunId.generate(), RunId.generate())

    val found = resolved(
      Map(recent -> 40L),
      committed(old, batch(1), Some(3L)),
      committed(recent, batch(2), Some(40L))
    )

    found shouldBe BronzeVersions.ByRun(
      Map(old.toString -> 3L, recent.toString -> 40L),
      placed = 0,
      batches = Map(batch(1) -> 3L, batch(2) -> 40L)
    )
  }

  test("every run that took a batch on is where the batch is: one of them wrote its rows") {
    val (planned, recovered) = (RunId.generate(), RunId.generate())

    // The run that planned it wrote it and died, and the next one committed it.
    resolved(
      Map.empty,
      committed(planned, batch(1), Some(3L)),
      committed(recovered, batch(1), Some(3L))
    ).versions shouldBe Map(planned.toString -> 3L, recovered.toString -> 3L)
  }

  test("a run whose commit is in the log, and whose batch is not committed yet, is there") {
    val writer = RunId.generate()

    // Written and not said to the control plane: the run after it rolls it forward.
    resolved(Map(writer -> 5L), Taken(writer, batch(1), outputs = None)) shouldBe
      BronzeVersions.ByRun(Map(writer.toString -> 5L), placed = 0, Map(batch(1) -> 5L))
  }

  test("a batch that neither has at a version is put where its number puts it in its sequence") {
    val runs = Vector.fill(5)(RunId.generate())

    val found = resolved(
      Map(runs(3) -> 30L),
      // The first of its sequence has none before it.
      committed(runs(0), batch(1), None),
      committed(runs(1), batch(2), Some(10L)),
      // After the batch 2, and before the batch 4, which the log has.
      committed(runs(2), batch(3), None),
      committed(runs(3), batch(4), None),
      committed(runs(4), batch(5), None)
    )

    found.versions shouldBe Map(
      runs(0).toString -> BronzeVersions.BeforeAny,
      runs(1).toString -> 10L,
      runs(2).toString -> 10L,
      runs(3).toString -> 30L,
      runs(4).toString -> 30L
    )
    // Three batches that are committed have no version of their own.
    found.placed shouldBe 3
    // And each batch is where its rows are: a batch with no rows too.
    found.batches shouldBe Map(
      batch(1) -> BronzeVersions.BeforeAny,
      batch(2) -> 10L,
      batch(3) -> 10L,
      batch(4) -> 30L,
      batch(5) -> 30L
    )
  }

  test("a batch is put by the numbers of its own sequence, and not by those of a backfill") {
    val (regularOne, chunkOne, chunkTwo) = (RunId.generate(), RunId.generate(), RunId.generate())

    val found = resolved(
      Map.empty,
      committed(regularOne, batch(1), Some(50L)),
      committed(chunkOne, batch(1, backfill), Some(7L)),
      committed(chunkTwo, batch(2, backfill), None)
    )

    found.versions(chunkTwo.toString) shouldBe 7L
    found.placed shouldBe 1
  }

  test("a batch that is not committed, and that the log does not have, counts as none placed") {
    val gaveUp = RunId.generate()

    // Its rows are in no table: a batch that was given up, or that is still planned.
    resolved(Map.empty, Taken(gaveUp, batch(1), outputs = None)).placed shouldBe 0
    // Nor is it a batch of the table, with a version.
    resolved(Map.empty, Taken(gaveUp, batch(1), outputs = None)).batches shouldBe empty
  }

  test("what a batch wrote to another table says nothing of where it is in this one") {
    val run = RunId.generate()
    val elsewhere = Taken(run, batch(1), Some(Vector(BatchOutput(quarantine, Some(4L)))))

    resolved(Map.empty, elsewhere).versions shouldBe Map(run.toString -> BronzeVersions.BeforeAny)
  }
}
