package lakehouse.ingestion.it.ingestion

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.it.support.Died
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The schema policy of a source through `IngestionService`, on real tables (ADR-0025): a batch
 * that its policy stops, and goes on once the policy is changed; and a batch whose records set
 * apart were written before its run died, replayed under another policy (§9).
 *
 * Each test ends with the ledger of the source.
 */
final class SchemaPolicySpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with IngestionSuite {

  /** The same source, with another schema policy: as an operator changes its configuration. */
  private def withSchema(of: Source, schema: String, format: String, rejected: Option[String]) =
    fileSource(format = format, rejected = rejected, id = of.id.value, schema = Some(schema))

  private def columnsOf(of: Source): Seq[String] =
    spark.read.format("delta").load(bronze(of).uri).columns.toSeq

  /** The rows of Bronze under the columns given, by the first of them, as text. */
  private def bronzeOf(of: Source, columns: String*): Seq[Seq[String]] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select(columns.head, columns.tail: _*)
      .collect()
      .map(row => columns.indices.map(i => Option(row.getString(i)).orNull))
      .toSeq
      .sortBy(_.head)

  /** What the last commit of the Bronze table of a source says of itself. */
  private def lastCommitSays(of: Source): String =
    DeltaTable.forPath(spark, bronze(of).uri).history(1).select("userMetadata").head().getString(0)

  test("a batch that its policy refuses stays planned, and is written once the policy takes it") {
    val failing = fileSource(schema = Some("on_new_column: fail"))
    drop(failing, "a.csv", "id,name\n1,ann\n")
    ingested(launch(failing))

    drop(failing, "b.csv", "id,name,note\n2,bea,late\n")
    val refused = launch(failing) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"the new column was let through: $other")
    }
    refused should include("the column note (STRING) of the read of")
    refused should include("schema.on_new_column: fail")
    refused should include("schema.renames")
    refused should include("landing zone")
    batchOf(batchId(failing, 2)).status shouldBe BatchStatus.Planned
    tableVersion(failing) shouldBe 0L

    // Changed by an operator, the policy is the run's, and the batch that was planned is taken.
    val adding = withSchema(failing, "on_new_column: add", "csv", rejected = None)
    ingested(launch(adding)).batch shouldBe batchId(failing, 2)
    columnsOf(adding).filterNot(_.startsWith("_")) shouldBe Seq("id", "name", "note")
    bronzeOf(adding, "id", "name", "note") shouldBe
      Seq(Seq("1", "ann", null), Seq("2", "bea", "late"))
    lastCommitSays(adding) should include(
      """"schema":{"added":[{"name":"note","type":"STRING"}]"""
    )
    assertLedger(adding, failing)
  }

  test("a batch whose records set apart were written is replayed under another policy (§9)") {
    val first = fileSource(format = "json", rejected = Some("0.5"))
    drop(first, "a.json", """{"id": "1", "customer": "ann"}""" + "\n")
    ingested(launch(first))

    // A field renamed by the producer, and a line that is no record. The run dies once the
    // quarantine of the batch is written, before its rows are.
    drop(first, "b.json", """{"id": "2", "cust": "bea"}""" + "\nnot a record\n")
    intercept[Died](
      launch(first, service(hookAt(FaultPoint.AfterQuarantineWrite)(_ => throw new Died)))
    )
    expire(first)
    quarantinedOf(first) shouldBe Seq((2L, "b.json", "not a record"))

    // Under the new configuration, the field is the column that Bronze has.
    val renamed = withSchema(first, "renames: { cust: customer }", "json", Some("0.5"))
    val done = ingested(launch(renamed))
    done.batch shouldBe batchId(first, 2)

    // The quarantine is the one that was written, Bronze has the policy of the run that wrote
    // it, and what was read is what was written and what was set apart.
    quarantinedOf(renamed) shouldBe Seq((2L, "b.json", "not a record"))
    columnsOf(renamed).filterNot(_.startsWith("_")) shouldBe Seq("customer", "id")
    bronzeOf(renamed, "id", "customer") shouldBe Seq(Seq("1", "ann"), Seq("2", "bea"))
    done.counts.rowsRead shouldBe Some(2L)
    done.counts.rowsWritten shouldBe Some(1L)
    done.counts.rowsRejected shouldBe Some(1L)
    assertLedger(renamed, first)
  }
}
