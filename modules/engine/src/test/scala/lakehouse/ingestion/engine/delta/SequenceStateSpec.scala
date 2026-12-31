package lakehouse.ingestion.engine.delta

import java.time.Instant
import java.util.UUID

import scala.concurrent.duration._

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{BatchSeq, Layer, RunId, TxnAppId}
import lakehouse.ingestion.engine.delta.SequenceState.{From, Saver}
import lakehouse.ingestion.engine.delta.SequenceStates.Read
import org.scalatest.{EitherValues, OptionValues}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The state of a sequence as it is saved in its table, as a document, and what it counts for by
 * what the table has (ADR-0037 §2, §3): with no table, and no I/O.
 */
final class SequenceStateSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues {

  private val run = RunId.parse("019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7b").value
  private val saver = RunId.parse("019a9a2c-7f3e-7c4d-8a1b-2c3d4e5f6a7c").value
  private val controlPlane = UUID.fromString("0c1d2e3f-0000-4000-8000-000000000001")
  private val another = UUID.fromString("0c1d2e3f-0000-4000-8000-000000000002")
  private val reached = Json.obj("value" -> Json.fromString("2026-12-02T00:00:00Z"))

  /** A state that an action set under the batch `batch`. */
  private def state(batch: Long): SequenceState =
    SequenceState(
      Some(BatchSeq.of(batch).value),
      CommitMetadata.State(controlPlane, Some(reached)),
      run,
      From.ResetState
    )

  test("a saved state is one line of JSON, its fields in one order, and read back as itself") {
    val said = SequenceState.render(state(7))

    said shouldBe
      """{"format":1,"batch":7,"state":{"watermark":{"value":"2026-12-02T00:00:00Z"}},""" +
      s""""control_plane":"$controlPlane","run":"$run","from":"reset-state"}"""
    SequenceState.parse(said).value shouldBe state(7)

    // One that was saved says who saved it, and where it was taken from.
    val saved = state(7).copy(from = From.Commit, savedBy = Some(Saver(another, saver)))
    SequenceState.render(saved) should endWith(
      s""","from":"commit","saved_by":{"control_plane":"$another","run":"$saver"}}"""
    )
    SequenceState.parse(SequenceState.render(saved)).value shouldBe saved
    val fromTheCopy = saved.copy(from = From.ControlPlane)
    SequenceState.render(fromTheCopy) should include(""""from":"control plane"""")
    SequenceState.parse(SequenceState.render(fromTheCopy)).value shouldBe fromTheCopy

    // A sequence that has no batch in its table, and one with nothing to keep, say so.
    val before = SequenceState(
      None,
      CommitMetadata.State(controlPlane, None),
      run,
      From.RecoverState
    )
    SequenceState.render(before) shouldBe
      s"""{"format":1,"batch":null,"state":{"watermark":null},""" +
      s""""control_plane":"$controlPlane","run":"$run","from":"recover-state"}"""
    SequenceState.parse(SequenceState.render(before)).value shouldBe before

    // That of a backfill says what the backfill is, as the commit of a chunk does, and
    // whether it has read its range whole.
    val range = CommitMetadata.State.Backfill(
      Instant.parse("2026-01-01T00:00:00Z"),
      Instant.parse("2026-03-01T00:00:00Z"),
      7.days,
      complete = true
    )
    val ofABackfill =
      state(3).copy(state = CommitMetadata.State(controlPlane, Some(reached), Some(range)))
    SequenceState.render(ofABackfill) should include(
      """"state":{"watermark":{"value":"2026-12-02T00:00:00Z"},"complete":true},""" +
        """"backfill":{"from":"2026-01-01T00:00:00Z","to":"2026-03-01T00:00:00Z",""" +
        """"chunk_ms":604800000},"control_plane":"""
    )
    SequenceState.parse(SequenceState.render(ofABackfill)).value shouldBe ofABackfill
  }

  test("what a saved state says of its sequence is what the commit of its batch says of it") {
    // A state is saved as its commit said it (ADR-0037 §2): the same words under other names.
    val ofTheCommit = CommitMetadata.State(controlPlane, Some(reached))
    val commit = ofTheCommit.json.hcursor
    val saved = StoredJsonOf(SequenceState.render(state(1).copy(state = ofTheCommit)))
    saved.downField("state").focus shouldBe commit.downField("after").focus
    saved.downField("control_plane").focus shouldBe commit.downField("control_plane").focus
  }

  private def StoredJsonOf(text: String) =
    lakehouse.ingestion.engine.control.StoredJson.parse(text).value.hcursor

  test("a state is taken from one of four places, and only one that was saved says who saved it") {
    From.all.map(_.name) shouldBe Seq("commit", "control plane", "reset-state", "recover-state")
    From.all.filter(_.saved) shouldBe Seq(From.Commit, From.ControlPlane)
    From.all.foreach(from => From.parse(from.name).value shouldBe from)
    From.parse("Commit") shouldBe None

    an[IllegalArgumentException] shouldBe thrownBy(state(1).copy(from = From.Commit))
    an[IllegalArgumentException] shouldBe thrownBy(
      state(1).copy(savedBy = Some(Saver(controlPlane, saver)))
    )
  }

  test("a document that is no state of this format is not read, and the reason has none of it") {
    def refused(document: String): String = SequenceState.parse(document).left.value
    val said = SequenceState.render(state(7))
    val saved =
      SequenceState.render(state(7).copy(from = From.Commit, savedBy = Some(Saver(another, saver))))

    refused("[1, 2]") shouldBe "it is not an object"
    refused("""{"batch":7}""") shouldBe "it has no format"
    refused(said.replace(""""format":1""", """"format":2""")) shouldBe
      "its format is 2, and 1 is read"
    refused(said.replace(""""batch":7,""", "")) shouldBe "it has no batch"
    refused(said.replace(""""batch":7""", """"batch":"7"""")) shouldBe "its batch is no number"
    refused(said.replace(""""batch":7""", """"batch":0""")) shouldBe
      "its batch is not the number of a batch"
    refused(said.replace(controlPlane.toString, "not an identity")) shouldBe
      "it has no state with its control_plane that is read"
    refused(said.replace(""""state":""", """"after":""")) shouldBe
      "it has no state with its control_plane that is read"
    refused(said.replace(""""watermark":""", """"bound":""")) shouldBe
      "it has no state with its control_plane that is read"
    refused(said.replace(run.toString, "no run")) shouldBe "its run is not a run"
    refused(said.replace(s""","run":"$run"""", "")) shouldBe "it has no run"
    refused(
      said.replace("reset-state", "a guess")
    ) shouldBe "it is taken from nothing that is known"
    refused(said.replace(""","from":"reset-state"""", "")) shouldBe "it has no from"
    // Who saved it is said by a state that was saved, and by no other.
    refused(said.replace("reset-state", "commit")) shouldBe
      "it does not say who saved it (saved_by)"
    refused(saved.replace(""""from":"commit"""", """"from":"recover-state"""")) shouldBe
      "it says who saved it (saved_by), and is taken from recover-state"
    refused(saved.replace(saver.toString, "no run")) shouldBe "its run is not a run"
    refused(saved.replace(another.toString, "no identity")) shouldBe
      "its control_plane is not an identity"
    // A backfill said in part is no state, as in a commit.
    refused(
      said.replace(""""control_plane"""", """"backfill":{"from":"x"},"control_plane"""")
    ) shouldBe
      "it has no state with its control_plane that is read"
    // No reason repeats what the document has.
    refused(said.replace(run.toString, "a secret of the table")) should not include "secret"
  }

  private def unreadable(read: Read): String = read match {
    case Read.Unreadable(why, _) => why
    case asAState => fail(s"it was read as $asAState")
  }

  test("what is saved counts only for the batch that it names, which is the last of its table") {
    val said = Some(Right(state(3)))
    val ofNoBatch = state(1).copy(batch = None)

    // A table that keeps the state of its sequences, and has nothing of this one.
    SequenceStates.reading(keeps = true, found = None, transaction = None) shouldBe Read.Beginning
    // The last batch of the sequence, and nothing saved: the state is in the commit of it.
    SequenceStates.reading(keeps = true, None, Some(3L)) shouldBe Read.InItsCommit(3L, None)
    // Saved under the last batch: it is the state of the sequence.
    SequenceStates.reading(keeps = true, said, Some(3L)) shouldBe Read.Saved(state(3))
    // Saved before the first batch, and no batch since.
    SequenceStates.reading(keeps = true, Some(Right(ofNoBatch)), None) shouldBe
      Read.Saved(ofNoBatch)
    // Saved under a batch before the last, or before the first: a state of before, which says
    // nothing of the sequence now.
    SequenceStates.reading(keeps = true, said, Some(4L)) shouldBe
      Read.InItsCommit(4L, Some(state(3)))
    SequenceStates.reading(keeps = true, Some(Right(ofNoBatch)), Some(1L)) shouldBe
      Read.InItsCommit(1L, Some(ofNoBatch))
  }

  test("a table whose saved state cannot be the state of its sequence is not read, and says why") {
    val said = Some(Right(state(3)))

    // Saved under a batch that the table does not have: the table was put back, or replaced.
    unreadable(SequenceStates.reading(keeps = true, said, Some(2L))) shouldBe
      "the state that the table has saved for the sequence is of the batch 3, and the last " +
      "batch of the sequence that the table has is 2"
    unreadable(SequenceStates.reading(keeps = true, said, None)) shouldBe
      "the state that the table has saved for the sequence is of the batch 3, and the table " +
      "has no batch of the sequence"
    // It is a state, which whoever sets the state of the sequence says its own in place of.
    SequenceStates.reading(keeps = true, said, Some(2L)) should matchPattern {
      case Read.Unreadable(_, Some(saved)) if saved == state(3) =>
    }
    // What is saved is no state, and nothing is said in place of it.
    SequenceStates.reading(keeps = true, Some(Left("it has no format")), Some(1L)) shouldBe
      Read.Unreadable(
        "what the table has saved for the sequence is no state: it has no format",
        saved = None
      )
  }

  test("a table that does not keep the state of its sequences says so, whatever it has of one") {
    Seq(None, Some(3L)).foreach { transaction =>
      SequenceStates.reading(keeps = false, None, transaction) shouldBe Read.NotKept
    }
  }

  test("a sequence has its state in its table under its own name") {
    val orders = TxnAppId.of(SourceId.parse("shop.orders").value, Layer.Bronze)
    val backfill = TxnAppId.parse("shop.orders/bronze/backfill/2026-h1").value
    SequenceStates.nameOf(orders) shouldBe "lakehouse.ingestion/shop.orders/bronze"
    SequenceStates.nameOf(backfill) shouldBe
      "lakehouse.ingestion/shop.orders/bronze/backfill/2026-h1"
  }
}
