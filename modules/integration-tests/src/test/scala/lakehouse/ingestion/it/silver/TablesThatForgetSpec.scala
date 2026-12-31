package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control.FailureClass
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.DeltaTableTransactions
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A table that forgets its transactions (ADR-0037 §13), in each table that a source writes
 * beside its table of Bronze, whose test is `BronzeWriterSpec`'s: its table of Silver, and its
 * quarantine in each layer.
 *
 * A table that sets `delta.setTransactionRetentionDuration` has Delta drop the transaction of a
 * sequence that has not written for that long: the last batch of the sequence would be written
 * to the table again, and nothing in the table would say which batch a saved state is to name.
 * A run of the source is refused while one of its tables sets it, before it plans a batch, and
 * goes on when the property is unset.
 */
final class TablesThatForgetSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  // The commits that set the property and unset it are of no run of the source.
  override protected def asksTheLedgerItself: Boolean = true

  private val later = anHourAgo.plusSeconds(60)
  private val laterStill = anHourAgo.plusSeconds(120)

  private def forgets(table: TableLocation): Unit = spark.sql(
    s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES " +
      s"('${DeltaTableTransactions.TransactionRetention}' = 'interval 30 days')"
  ): Unit

  private def remembers(table: TableLocation): Unit = spark.sql(
    s"ALTER TABLE delta.`${table.uri}` UNSET TBLPROPERTIES " +
      s"('${DeltaTableTransactions.TransactionRetention}')"
  ): Unit

  private def idsOf(of: Source): Seq[String] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .select("id")
      .collect()
      .map(_.getString(0))
      .sorted
      .toSeq

  /** A source with a batch in each layer, and a record set apart in each of its quarantines. */
  private def withBoth(): Source = {
    val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.9")
    // A line with a value too many is set apart in Bronze, and an amount that is no number in
    // Silver.
    toBronze(source, "a.csv", "id,amount\n1,10\n2,x\n3,30,300\n")
    ingested(toSilver(source))
    spark.read.format("delta").load(quarantine(source).uri).count() shouldBe 1L
    spark.read.format("delta").load(silverQuarantine(source).uri).count() shouldBe 1L
    source
  }

  /** The run is refused for `table`, and nothing of the source moved in the control plane. */
  private def refusedFor(table: TableLocation, of: Source)(run: => Outcome): Unit = {
    def batches(): Seq[(Long, String)] = batchesOf(of)
    val before = batches()
    val refused = failed(run)
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(
      s"the table at ${table.uri} sets ${DeltaTableTransactions.TransactionRetention}"
    )
    refused.message should include("until the property is unset")
    batches() shouldBe before: Unit
  }

  test(
    "a table of Silver that forgets its transactions is not written to, nor planned for, " +
      "until it keeps them again"
  ) {
    val source = withBoth()
    toBronze(source, "b.csv", "id,amount\n4,40\n", later)
    forgets(silver(source))
    val left = versionAt(silver(source))

    refusedFor(silver(source), source)(toSilver(source))

    versionAt(silver(source)) shouldBe left
    idsOf(source) shouldBe Seq("1")
    remembers(silver(source))
    ingested(toSilver(source)).batch.seq.value shouldBe 2L
    idsOf(source) shouldBe Seq("1", "4")
  }

  test(
    "nor is a source read into a layer whose quarantine forgets its transactions, in Bronze " +
      "and in Silver"
  ) {
    val source = withBoth()

    // In Bronze: the quarantine of the source is asked for its batches before one is planned.
    forgets(quarantine(source))
    drop(source, "b.csv", "id,amount\n4,40\n", later)
    refusedFor(quarantine(source), source)(
      launch(source, service(at = later.plusSeconds(3600)))
    )
    remembers(quarantine(source))
    ingested(launch(source, service(at = later.plusSeconds(3600)))).batch.seq.value shouldBe 2L

    // In Silver, the same of its own.
    forgets(silverQuarantine(source))
    val left = versionAt(silver(source))
    refusedFor(silverQuarantine(source), source)(toSilver(source))
    versionAt(silver(source)) shouldBe left
    remembers(silverQuarantine(source))
    ingested(toSilver(source)).batch.seq.value shouldBe 2L
    idsOf(source) shouldBe Seq("1", "4")

    // And a batch that sets a record apart, in each, is written as before.
    toBronze(source, "c.csv", "id,amount\n5,y\n6,60,600\n7,70\n", laterStill)
    ingested(toSilver(source)).batch.seq.value shouldBe 3L
    spark.read.format("delta").load(quarantine(source).uri).count() shouldBe 2L
    spark.read.format("delta").load(silverQuarantine(source).uri).count() shouldBe 2L
    idsOf(source) shouldBe Seq("1", "4", "7")
  }
}
