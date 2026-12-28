package lakehouse.ingestion.engine.delta

import java.util.UUID

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{BatchSeq, Layer, RunId, TxnAppId}
import lakehouse.ingestion.engine.delta.SequenceStates.Read
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The state that a sequence says to its table, as a document, and how it is read by what the
 * table has (ADR-0037 §1, §2): with no table, and no I/O.
 */
final class SequenceStateSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues {

  private val run = RunId.generate()
  private val controlPlane = UUID.fromString("0c1d2e3f-0000-4000-8000-000000000001")

  private def state(batch: Long): SequenceState =
    SequenceState(
      controlPlane,
      run,
      BatchSeq.of(batch).value,
      before = Json.obj("watermark" -> Json.fromString("2026-12-01T00:00:00Z")),
      after = Json.obj("watermark" -> Json.fromString("2026-12-02T00:00:00Z"))
    )

  test("a state is said as one line of JSON, its fields in one order, and read back as itself") {
    val said = SequenceState.render(state(7))

    said shouldBe
      s"""{"format":1,"control_plane":"$controlPlane","run":"$run","batch":7,""" +
      """"before":{"watermark":"2026-12-01T00:00:00Z"},""" +
      """"after":{"watermark":"2026-12-02T00:00:00Z"}}"""
    SequenceState.parse(said).value shouldBe state(7)
    // A sequence with nothing to keep says so, and one of a backfill says what it was made with.
    val ofABackfill = state(1).copy(
      before = Json.Null,
      after = Json.obj("complete" -> Json.fromBoolean(false)),
      backfill = Some(Json.obj("chunk" -> Json.fromString("P7D")))
    )
    SequenceState.render(ofABackfill) should endWith(""","backfill":{"chunk":"P7D"}}""")
    SequenceState.parse(SequenceState.render(ofABackfill)).value shouldBe ofABackfill
  }

  test("a document that is no state of this format is not read, and the reason has none of it") {
    def refused(document: String): String = SequenceState.parse(document).left.value
    val said = SequenceState.render(state(7))

    refused("[1, 2]") shouldBe "it is not an object"
    refused("""{"batch":7}""") shouldBe "it has no format"
    refused(said.replace(""""format":1""", """"format":2""")) shouldBe
      "its format is 2, and 1 is read"
    refused(said.replace(controlPlane.toString, "somebody")) shouldBe
      "its control_plane is not an identity"
    refused(said.replace(run.toString, UUID.randomUUID().toString)) shouldBe "its run is not a run"
    refused(said.replace(""""batch":7""", """"batch":0""")) shouldBe
      "its batch is not the number of a batch"
    refused(said.replace(""""batch":7,""", "")) shouldBe "it has no batch"
    refused(said.replace(""""before":""", """"earlier":""")) shouldBe "it has no before"
    refused(said.replace(""""after":""", """"later":""")) shouldBe "it has no after"
    // Not JSON at all: the reason is the reader's, and the text is not in it.
    refused("{\"format\":1,\"secret-of-a-source\"") should not include "secret-of-a-source"
  }

  test("the state of a sequence is read by what its table has: its state, and its transaction") {
    val said = Some(Right(state(3)))
    def unreadable(read: Read): String = read match {
      case Read.Unreadable(why) => why
      case other => fail(s"it was read as $other")
    }

    // Nothing of the sequence: its beginning, in a table that keeps the state of its sequences.
    SequenceStates.reading(keeps = true, found = None, transaction = None) shouldBe Read.Beginning
    unreadable(SequenceStates.reading(keeps = false, None, None)) shouldBe
      "the table does not keep the state of the sequences that write it"
    // Its state, and the transaction of its batch: committed.
    SequenceStates.reading(keeps = true, said, Some(3L)) shouldBe Read.After(state(3))
    // Its state, and no transaction or that of a batch before: said, and not committed.
    SequenceStates.reading(keeps = true, said, None) shouldBe Read.Before(state(3))
    SequenceStates.reading(keeps = true, said, Some(2L)) shouldBe Read.Before(state(3))
    SequenceStates.reading(keeps = true, said, Some(1L)) shouldBe Read.Before(state(3))
    // Anything else is no state that can be read.
    unreadable(SequenceStates.reading(keeps = true, said, Some(4L))) shouldBe
      "the table has the batch 4 of the sequence, and its state is of the batch 3"
    unreadable(SequenceStates.reading(keeps = true, None, Some(1L))) shouldBe
      "the table has the batch 1 of the sequence, and no state of it"
    unreadable(
      SequenceStates.reading(keeps = true, Some(Left("it has no format")), Some(1L))
    ) shouldBe
      "what the table has for the sequence is no state: it has no format"
  }

  test("a sequence has its state under its name, and a name that is of none is of no sequence") {
    val orders = TxnAppId.of(SourceId.parse("shop.orders").value, Layer.Bronze)
    val backfill = TxnAppId.parse("shop.orders/bronze/backfill/2026-h1").value

    SequenceStates.nameOf(orders) shouldBe "lakehouse.ingestion/shop.orders/bronze"
    SequenceStates.nameOf(backfill) shouldBe
      "lakehouse.ingestion/shop.orders/bronze/backfill/2026-h1"
    SequenceStates.sequenceOf(SequenceStates.nameOf(orders)).value shouldBe orders
    SequenceStates.sequenceOf(SequenceStates.nameOf(backfill)).value shouldBe backfill
    // The domains that Delta keeps for itself, and whatever else is in a table.
    SequenceStates.sequenceOf("delta.rowTracking") shouldBe None
    SequenceStates.sequenceOf("lakehouse.ingestion/not a sequence") shouldBe None
    SequenceStates.sequenceOf("shop.orders/bronze") shouldBe None
  }
}
