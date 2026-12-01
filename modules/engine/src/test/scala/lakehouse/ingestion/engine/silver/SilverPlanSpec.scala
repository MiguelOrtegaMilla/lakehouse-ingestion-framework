package lakehouse.ingestion.engine.silver

import io.circe.Json
import lakehouse.ingestion.engine.control.StoredJson
import lakehouse.ingestion.engine.silver.SilverPlan.{Rebuild, Refused}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * The plan of a batch of Silver and the state that its commit leaves (ADR-0028 §2, §11, §13):
 * how each is written down, and what the next plan of a sequence is, by a table of cases, with
 * no table and no key.
 */
final class SilverPlanSpec extends AnyFunSuite with Matchers with EitherValues with OptionValues {

  private val ThisKey = "a1" * 32
  private val AnotherKey = "b2" * 32

  // ---------------------------------------------------------------------------------------------
  // As they are written down
  // ---------------------------------------------------------------------------------------------

  test("a plan is written with what it reads, and is read back as it was written") {
    val plans = Seq(
      Rebuild(to = 0, from = None, hmacKey = None),
      Rebuild(to = 12, from = None, hmacKey = Some(ThisKey)),
      Rebuild(to = 12, from = Some(7), hmacKey = None),
      Rebuild(to = 9000000000L, from = Some(0), hmacKey = Some(ThisKey))
    )
    plans.foreach { plan =>
      SilverPlan.of(plan.json).value shouldBe plan
      // What the write-ahead log keeps is read back as itself.
      StoredJson.readable(plan.json).value shouldBe (())
    }

    Rebuild(12, Some(7), Some(ThisKey)).json shouldBe Json.obj(
      "kind" -> Json.fromString("rebuild"),
      "to" -> Json.fromLong(12),
      "cursor" -> Json.fromLong(7),
      "hmac_key_fingerprint" -> Json.fromString(ThisKey)
    )
    // What a plan has none of is not written.
    Rebuild(12, None, None).json shouldBe
      Json.obj("kind" -> Json.fromString("rebuild"), "to" -> Json.fromLong(12))
  }

  test("a document that is no plan of this engine is none, and says why") {
    def of(fields: (String, Json)*): Either[String, SilverPlan] =
      SilverPlan.of(Json.obj(fields: _*))
    val rebuild = "kind" -> Json.fromString("rebuild")

    of("to" -> Json.fromLong(3)).left.value should include("says no kind")
    of("kind" -> Json.fromString("range"), "to" -> Json.fromLong(3)).left.value should
      include("of the kind 'range', which this version of the engine does not run")
    of(rebuild).left.value should include("says no version of Bronze")
    // A version is a number written as one: a text that reads as one is none.
    of(rebuild, "to" -> Json.fromString("3")).left.value should include("to that is no version")
    of(rebuild, "to" -> Json.fromDoubleOrNull(3.5)).left.value should include("no version")
    of(rebuild, "to" -> Json.fromLong(3), "cursor" -> Json.fromString("x")).left.value should
      include("cursor that is no version")
    of(
      rebuild,
      "to" -> Json.fromLong(3),
      "hmac_key_fingerprint" -> Json.fromInt(1)
    ).left.value should
      include("hmac_key_fingerprint that is no text")
    // A plan that reads nothing, or backwards, was written by nothing.
    of(rebuild, "to" -> Json.fromLong(3), "cursor" -> Json.fromLong(3)).isLeft shouldBe true
    of(rebuild, "to" -> Json.fromLong(-1)).isLeft shouldBe true
    SilverPlan.of(Json.fromString("rebuild")).isLeft shouldBe true
  }

  test("the state of a sequence is its cursor and the fingerprint of the key of its last batch") {
    Seq(SilverCursor(0, None), SilverCursor(12, Some(ThisKey))).foreach { cursor =>
      SilverCursor.of(cursor.json).value shouldBe cursor
      StoredJson.readable(cursor.json).value shouldBe (())
    }
    SilverCursor(12, Some(ThisKey)).json shouldBe Json.obj(
      "bronze_version" -> Json.fromLong(12),
      "hmac_key_fingerprint" -> Json.fromString(ThisKey)
    )
    SilverCursor(12, None).json shouldBe Json.obj("bronze_version" -> Json.fromLong(12))

    // The watermark of a source of Bronze is no state of Silver.
    SilverCursor.of(Json.obj("at" -> Json.fromString("2026-12-01T00:00:00Z"))).left.value should
      include("says no version of Bronze")
  }

  test("the commit of a batch leaves the cursor where its plan reads to, with its fingerprint") {
    Rebuild(12, Some(7), Some(ThisKey)).cursor shouldBe SilverCursor(12, Some(ThisKey))
    Rebuild(12, None, None).cursor shouldBe SilverCursor(12, None)
  }

  // ---------------------------------------------------------------------------------------------
  // The next plan of a sequence
  // ---------------------------------------------------------------------------------------------

  test("a source with no table of Bronze has nothing to make Silver of, and no batch") {
    SilverPlan.next(state = None, head = None, hmacKey = None).value shouldBe None
    SilverPlan
      .next(Some(SilverCursor(3, None)), head = None, hmacKey = Some(ThisKey))
      .value shouldBe
      None
  }

  test("the first plan of a sequence, and the one after a reset, is a rebuild with no cursor") {
    SilverPlan.next(None, Some(0), None).value.value shouldBe Rebuild(0, None, None)
    SilverPlan.next(None, Some(12), Some(ThisKey)).value.value shouldBe
      Rebuild(12, None, Some(ThisKey))
  }

  test("a sequence whose cursor is at the last version of Bronze has nothing new, and no batch") {
    SilverPlan.next(Some(SilverCursor(12, None)), Some(12), None).value shouldBe None
    // Where nothing is planned nothing is masked: a key that is another is not asked about.
    SilverPlan
      .next(Some(SilverCursor(12, Some(ThisKey))), Some(12), Some(AnotherKey))
      .value shouldBe
      None
  }

  test("a sequence behind Bronze plans a rebuild from its cursor to the last version") {
    SilverPlan.next(Some(SilverCursor(7, None)), Some(12), None).value.value shouldBe
      Rebuild(12, Some(7), None)
    SilverPlan
      .next(Some(SilverCursor(7, Some(ThisKey))), Some(12), Some(ThisKey))
      .value
      .value shouldBe
      Rebuild(12, Some(7), Some(ThisKey))
  }

  test("a batch is not planned with a key that is not the one of the state of its sequence") {
    SilverPlan
      .next(Some(SilverCursor(7, Some(ThisKey))), Some(12), Some(AnotherKey))
      .left
      .value shouldBe
      Refused.KeyIsAnother(ofTheState = ThisKey, ofTheRun = AnotherKey)
  }

  test("a state or a run that has no fingerprint has none to be another") {
    // A source that masks from now on: the state takes the fingerprint of its next batch.
    SilverPlan.next(Some(SilverCursor(7, None)), Some(12), Some(ThisKey)).value.value shouldBe
      Rebuild(12, Some(7), Some(ThisKey))
    // And one that masks no more.
    SilverPlan.next(Some(SilverCursor(7, Some(ThisKey))), Some(12), None).value.value shouldBe
      Rebuild(12, Some(7), None)
  }

  test("a cursor past the last version of Bronze is of another table, and plans nothing") {
    SilverPlan.next(Some(SilverCursor(12, None)), Some(7), None).left.value shouldBe
      Refused.BronzeIsBehind(cursor = 12, head = 7)
  }
}
