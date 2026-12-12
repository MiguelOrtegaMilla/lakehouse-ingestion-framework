package lakehouse.ingestion.engine.silver

import io.circe.Json
import lakehouse.ingestion.engine.control.StoredJson
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Reconcile, Refused, Unreadable}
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

  /** Every range can be read as change data. */
  private val Readable: (Long, Long) => Option[Unreadable] = (_, _) => None

  /** No range is asked about: a plan that asks fails. */
  private val NotAsked: (Long, Long) => Option[Unreadable] =
    (from, to) => fail(s"the range from $from to $to was asked about")

  // ---------------------------------------------------------------------------------------------
  // As they are written down
  // ---------------------------------------------------------------------------------------------

  test("a plan is written with what it reads, and is read back as it was written") {
    val plans = Seq(
      Rebuild(to = 0, from = None, hmacKey = None),
      Rebuild(to = 12, from = None, hmacKey = Some(ThisKey)),
      Rebuild(to = 12, from = Some(7), hmacKey = None),
      Rebuild(to = 9000000000L, from = Some(0), hmacKey = Some(ThisKey))
    ) ++ Unreadable.All.map(why => Rebuild(12, Some(7), Some(ThisKey), Some(why))) ++ Seq(
      Range(from = 7, to = 12, hmacKey = None),
      Range(from = 0, to = 9000000000L, hmacKey = Some(ThisKey)),
      Reconcile(to = 0, hmacKey = None),
      Reconcile(to = 9000000000L, hmacKey = Some(ThisKey))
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
    // A rebuild from a cursor says why its range was not read, where it was asked.
    Rebuild(12, Some(7), None, Some(Unreadable.TypeChanged)).json shouldBe Json.obj(
      "kind" -> Json.fromString("rebuild"),
      "to" -> Json.fromLong(12),
      "cursor" -> Json.fromLong(7),
      "why" -> Json.fromString("type_changed")
    )
    Unreadable.All.map(_.code) shouldBe
      Seq(
        "named_column",
        "change_data_off",
        "change_data_not_on",
        "type_changed",
        "log_cleaned",
        "beyond_retention",
        "files_gone"
      )
    // A range, by its cursor and the last version that it reads.
    Range(7, 12, Some(ThisKey)).json shouldBe Json.obj(
      "kind" -> Json.fromString("range"),
      "cursor" -> Json.fromLong(7),
      "to" -> Json.fromLong(12),
      "hmac_key_fingerprint" -> Json.fromString(ThisKey)
    )
    // A reconciliation, by the cursor of its sequence alone: it names no range, and no moment of
    // its source, which it asks when it is run (ADR-0028 §8).
    Reconcile(7, Some(ThisKey)).json shouldBe Json.obj(
      "kind" -> Json.fromString("reconcile"),
      "cursor" -> Json.fromLong(7),
      "hmac_key_fingerprint" -> Json.fromString(ThisKey)
    )
    Reconcile(7, None).json shouldBe
      Json.obj("kind" -> Json.fromString("reconcile"), "cursor" -> Json.fromLong(7))
  }

  test("a document that is no plan of this engine is none, and says why") {
    def of(fields: (String, Json)*): Either[String, SilverPlan] =
      SilverPlan.of(Json.obj(fields: _*))
    val rebuild = "kind" -> Json.fromString("rebuild")

    of("to" -> Json.fromLong(3)).left.value should include("says no kind")
    of("kind" -> Json.fromString("merge"), "to" -> Json.fromLong(3)).left.value should
      include("of the kind 'merge', which this version of the engine does not run")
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

    // Why a rebuild is one: a reason that this engine knows, and only where it has a cursor.
    of(
      rebuild,
      "to" -> Json.fromLong(3),
      "cursor" -> Json.fromLong(1),
      "why" -> Json.fromString("x")
    ).left.value should include("has a why that this version of the engine does not know")
    of(rebuild, "to" -> Json.fromLong(3), "why" -> Json.fromString("log_cleaned")).left.value should
      include("says why with no cursor")

    // A range reads from a cursor, forwards.
    val range = "kind" -> Json.fromString("range")
    of(range, "to" -> Json.fromLong(3)).left.value should
      include("says no version of Bronze that it reads from (cursor)")
    of(range, "cursor" -> Json.fromLong(1)).left.value should include("says no version of Bronze")
    of(range, "cursor" -> Json.fromLong(3), "to" -> Json.fromLong(3)).isLeft shouldBe true
    of(range, "cursor" -> Json.fromLong(-1), "to" -> Json.fromLong(3)).isLeft shouldBe true

    // A reconciliation is of a sequence that is somewhere.
    val reconcile = "kind" -> Json.fromString("reconcile")
    of(reconcile).left.value should
      include("says no version of Bronze that its sequence is at (cursor)")
    of(reconcile, "cursor" -> Json.fromLong(-1)).isLeft shouldBe true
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
    Range(7, 12, Some(ThisKey)).cursor shouldBe SilverCursor(12, Some(ThisKey))
  }

  // ---------------------------------------------------------------------------------------------
  // The next plan of a sequence
  // ---------------------------------------------------------------------------------------------

  test("the commit of a reconciliation leaves the cursor where it was, with its fingerprint") {
    Reconcile(7, Some(ThisKey)).cursor shouldBe SilverCursor(7, Some(ThisKey))
    Reconcile(7, None).cursor shouldBe SilverCursor(7, None)
  }

  test("a reconciliation is planned of a sequence that has a state, by the key that masked it") {
    // Before the first batch of a source, and after a reset: Silver has no row that a batch of
    // the sequence left, and there is nothing to hold to the keys of the source.
    SilverPlan.reconciliation(None, None).value shouldBe None
    SilverPlan.reconciliation(None, Some(ThisKey)).value shouldBe None

    SilverPlan.reconciliation(Some(SilverCursor(7, None)), None).value.value shouldBe
      Reconcile(7, None)
    SilverPlan
      .reconciliation(Some(SilverCursor(7, Some(ThisKey))), Some(ThisKey))
      .value
      .value shouldBe
      Reconcile(7, Some(ThisKey))
    // Under another key every row would be one whose key the source does not have.
    SilverPlan
      .reconciliation(Some(SilverCursor(7, Some(ThisKey))), Some(AnotherKey))
      .left
      .value shouldBe
      Refused.KeyIsAnother(ThisKey, AnotherKey)
    // A state or a run with no fingerprint has none to be another, as for any batch.
    SilverPlan.reconciliation(Some(SilverCursor(7, None)), Some(ThisKey)).value.value shouldBe
      Reconcile(7, Some(ThisKey))
  }

  test("a source with no table of Bronze has nothing to make Silver of, and no batch") {
    SilverPlan.next(state = None, head = None, hmacKey = None, NotAsked).value shouldBe None
    SilverPlan
      .next(Some(SilverCursor(3, None)), head = None, hmacKey = Some(ThisKey), NotAsked)
      .value shouldBe
      None
  }

  test("the first plan of a sequence, and the one after a reset, is a rebuild with no cursor") {
    SilverPlan.next(None, Some(0), None, NotAsked).value.value shouldBe Rebuild(0, None, None)
    SilverPlan.next(None, Some(12), Some(ThisKey), NotAsked).value.value shouldBe
      Rebuild(12, None, Some(ThisKey))
  }

  test("a sequence whose cursor is at the last version of Bronze has nothing new, and no batch") {
    SilverPlan.next(Some(SilverCursor(12, None)), Some(12), None, NotAsked).value shouldBe None
    // Where nothing is planned nothing is masked: a key that is another is not asked about.
    SilverPlan
      .next(Some(SilverCursor(12, Some(ThisKey))), Some(12), Some(AnotherKey), NotAsked)
      .value shouldBe
      None
  }

  test("a sequence behind Bronze plans the range from its cursor to the last version") {
    SilverPlan.next(Some(SilverCursor(7, None)), Some(12), None, Readable).value.value shouldBe
      Range(7, 12, None)
    SilverPlan
      .next(Some(SilverCursor(7, Some(ThisKey))), Some(12), Some(ThisKey), Readable)
      .value
      .value shouldBe
      Range(7, 12, Some(ThisKey))
  }

  test("a range that cannot be read is a rebuild from the cursor, which says why") {
    Unreadable.All.foreach { why =>
      withClue(s"${why.code}: ") {
        var asked = Seq.empty[(Long, Long)]
        val unreadable = (from: Long, to: Long) => { asked :+= (from -> to); Some(why) }
        SilverPlan
          .next(Some(SilverCursor(7, Some(ThisKey))), Some(12), Some(ThisKey), unreadable)
          .value
          .value shouldBe
          Rebuild(12, Some(7), Some(ThisKey), Some(why))
        // The range from the cursor to the last version, once.
        asked shouldBe Seq(7L -> 12L)
      }
    }
  }

  test("a batch is not planned with a key that is not the one of the state of its sequence") {
    SilverPlan
      .next(Some(SilverCursor(7, Some(ThisKey))), Some(12), Some(AnotherKey), NotAsked)
      .left
      .value shouldBe
      Refused.KeyIsAnother(ofTheState = ThisKey, ofTheRun = AnotherKey)
  }

  test("a state or a run that has no fingerprint has none to be another") {
    // A source that masks from now on: the state takes the fingerprint of its next batch.
    SilverPlan
      .next(Some(SilverCursor(7, None)), Some(12), Some(ThisKey), Readable)
      .value
      .value shouldBe Range(7, 12, Some(ThisKey))
    // And one that masks no more.
    SilverPlan
      .next(Some(SilverCursor(7, Some(ThisKey))), Some(12), None, Readable)
      .value
      .value shouldBe Range(7, 12, None)
  }

  test("a cursor past the last version of Bronze is of another table, and plans nothing") {
    SilverPlan.next(Some(SilverCursor(12, None)), Some(7), None, NotAsked).left.value shouldBe
      Refused.BronzeIsBehind(cursor = 12, head = 7)
  }
  // ---------------------------------------------------------------------------------------------
  // The rows of Bronze that a plan says its batch reads
  // ---------------------------------------------------------------------------------------------

  test("the document of a plan says the rows of Bronze of its batch, where they were counted") {
    val range = Range(7, 12, Some(ThisKey))
    val said = SilverPlan.counted(range, Some(1500L))

    said shouldBe range.json.deepMerge(Json.obj("bronze_rows" -> Json.fromLong(1500L)))
    SilverPlan.bronzeRowsOf(said).value shouldBe Some(1500L)
    // What the batch reads is the plan, with the count beside it or without it.
    SilverPlan.of(said).value shouldBe range
    SilverPlan.bronzeRowsOf(SilverPlan.counted(Rebuild(3, None, None), Some(0L))).value shouldBe
      Some(0L)

    // Not counted, and planned before a plan said it: the document of the plan, and no more.
    SilverPlan.counted(range, None) shouldBe range.json
    SilverPlan.bronzeRowsOf(range.json).value shouldBe None
  }

  test("a document whose rows of Bronze are no count is no plan") {
    val range = Range(7, 12, None)
    Seq(Json.fromLong(-1), Json.fromString("many"), Json.fromDoubleOrNull(1.5), Json.True)
      .foreach { count =>
        val document = range.json.deepMerge(Json.obj("bronze_rows" -> count))

        withClue(s"${count.noSpaces}: ") {
          SilverPlan.bronzeRowsOf(document).left.value should include("(bronze_rows)")
          SilverPlan.of(document).left.value should include("(bronze_rows)")
        }
      }
    an[IllegalArgumentException] should be thrownBy SilverPlan.counted(range, Some(-1L))
  }

  // ---------------------------------------------------------------------------------------------
  // How a batch keeps its rows while it writes them
  // ---------------------------------------------------------------------------------------------

  test(
    "a batch stages its rows from as many as its profile says, and where they were not counted"
  ) {
    import SilverPlan.Keeps
    Seq(
      // (the rows that its plan counted, from how many a batch stages them) -> how it keeps them
      (Some(0L), 1000000L) -> Keeps.Local,
      (Some(999999L), 1000000L) -> Keeps.Local,
      (Some(1000000L), 1000000L) -> Keeps.Staged,
      (Some(5000000L), 1000000L) -> Keeps.Staged,
      // Not counted: a batch of any size may be one of those.
      (None, 1000000L) -> Keeps.Staged,
      (None, 0L) -> Keeps.Staged,
      // With 0, every batch stages them, one of no rows too.
      (Some(0L), 0L) -> Keeps.Staged,
      (Some(10L), 0L) -> Keeps.Staged,
      (Some(10L), 11L) -> Keeps.Local
    ).foreach { case ((rows, from), keeps) =>
      withClue(s"$rows rows, staged from $from: ")(Keeps.of(rows, from) shouldBe keeps)
    }
  }

  test(
    "the document of a plan says how its batch keeps its rows, and one that does not is staged"
  ) {
    import SilverPlan.Keeps
    val range = Range(7, 12, Some(ThisKey))
    val counted = SilverPlan.counted(range, Some(10L))

    SilverPlan.kept(counted, Keeps.Local) shouldBe
      counted.deepMerge(Json.obj("keeps" -> Json.fromString("local")))
    SilverPlan.kept(counted, Keeps.Staged) shouldBe
      counted.deepMerge(Json.obj("keeps" -> Json.fromString("staging")))
    Keeps.All.foreach { keeps =>
      val said = SilverPlan.kept(counted, keeps)
      SilverPlan.keepsOf(said).value shouldBe keeps
      // What the batch reads is the plan, however it keeps its rows.
      SilverPlan.of(said).value shouldBe range
      SilverPlan.bronzeRowsOf(said).value shouldBe Some(10L)
    }
    // A plan of before plans said it: every batch staged its rows.
    SilverPlan.keepsOf(range.json).value shouldBe Keeps.Staged
    SilverPlan.keepsOf(Reconcile(7, None).json).value shouldBe Keeps.Staged

    Seq(Json.fromString("memory"), Json.fromInt(1), Json.True).foreach { way =>
      val document = range.json.deepMerge(Json.obj("keeps" -> way))
      withClue(s"${way.noSpaces}: ") {
        SilverPlan.keepsOf(document).left.value should include("(keeps)")
        SilverPlan.of(document).left.value should include("(keeps)")
      }
    }
  }

}
