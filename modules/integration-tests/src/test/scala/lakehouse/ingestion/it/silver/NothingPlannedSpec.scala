package lakehouse.ingestion.it.silver

import io.circe.{Json, JsonObject}
import lakehouse.ingestion.engine.IngestionService.Outcome
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A run that plans no batch ends well, and says why with it, as its plan saw the source
 * (`ingestion_run.nothing_planned`): a run that ended in 0 with nothing done is told from one
 * that did something by the control plane, and not by its log alone.
 */
final class NothingPlannedSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private def files(listed: Int, taken: Int, notComplete: Int) = JsonObject(
    "files" -> Json.fromInt(listed),
    "taken_before" -> Json.fromInt(taken),
    "not_complete_yet" -> Json.fromInt(notComplete)
  )

  private def nothingNew(outcome: Outcome): Outcome.NothingNew = outcome match {
    case nothing: Outcome.NothingNew => nothing
    case other => fail(s"the run planned something: $other")
  }

  test("a run with no new file says the files that its plan saw, and one that plans, nothing") {
    val source = orders()

    val empty = nothingNew(launch(source))
    runOf(empty.run).nothingPlanned shouldBe Some(files(listed = 0, taken = 0, notComplete = 0))

    // A file that a batch takes: that run planned something, and says nothing of it.
    drop(source, "a.csv", "id,amount\n1,10\n", anHourAgo)
    val written = ingested(launch(source))
    runOf(written.run).nothingPlanned shouldBe None

    // Taken before, and one too young to be complete (`connector.min_file_age`).
    drop(source, "b.csv", "id,amount\n2,20\n", Now.minusSeconds(10))
    val young = nothingNew(launch(source))
    runOf(young.run).nothingPlanned shouldBe Some(files(listed = 2, taken = 1, notComplete = 1))
  }

  test("a run into Silver with nothing new says the version of Bronze that it has up to") {
    val source = orders()
    // No table of Bronze yet, and no cursor.
    val before = nothingNew(toSilver(source))
    runOf(before.run).nothingPlanned shouldBe
      Some(JsonObject("cursor" -> Json.Null, "bronze_version" -> Json.Null))

    val version = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))

    val after = nothingNew(toSilver(source))
    runOf(after.run).nothingPlanned shouldBe Some(
      JsonObject("cursor" -> Json.fromLong(version), "bronze_version" -> Json.fromLong(version))
    )
  }
}
