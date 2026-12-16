package lakehouse.ingestion.it.silver

import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.it.control.ReadsTheViews
import lakehouse.ingestion.it.support.Died
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The views of observability (`observability`, discovery §15, §17 P11.5), over the history that
 * real runs leave, read as the role that reads them alone (`ingest_reader`): each run with what
 * it counted; how fresh a source is in each layer, and how far Silver is behind Bronze; and a run
 * that holds its lease, by how long since it last moved.
 */
final class ObservabilityViewsSpec
    extends AnyFunSuite
    with Matchers
    with WatermarkedSources
    with ReadsTheViews {

  test("each run with what it counted, and how long it took") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))

    read(
      "SELECT layer, run_kind, status, rows_read::text, rows_written::text, " +
        "rows_rejected::text, (took >= interval '0')::text FROM observability.runs " +
        "WHERE source_id = ? ORDER BY started_at",
      source.id.value
    ) shouldBe Seq(
      Seq("bronze", "regular", "SUCCEEDED", "2", "2", "0", "true"),
      Seq("silver", "regular", "SUCCEEDED", "2", "2", "0", "true")
    )
  }

  test("a run into Silver with the changes that it did not apply: late, or as their rows are") {
    val source = withLateAndUnchanged("late_in_the_view")
    ingested(toSilver(source))

    read(
      "SELECT layer, rows_read::text, rows_written::text, rows_not_applied::text, " +
        "rows_late::text, rows_unchanged::text FROM observability.runs " +
        "WHERE source_id = ? ORDER BY started_at",
      source.id.value
    ) shouldBe Seq(
      Seq("bronze", "4", "4", null, null, null),
      // A rebuild, which writes every change.
      Seq("silver", "4", "4", "0", "0", "0"),
      Seq("bronze", "4", "4", null, null, null),
      Seq("silver", "4", "1", "3", "2", "1")
    )
  }

  test("how fresh a source is in each layer, and how many versions of Bronze Silver is behind") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    val second = toBronze(source, "b.csv", "id,amount\n2,20\n")
    ingested(toSilver(source))
    def fresh: Seq[Seq[String]] =
      read(
        "SELECT layer, last_batch::text, (since_last_commit >= interval '0')::text, " +
          "last_run_status, coalesce(bronze_version_read::text, '-'), " +
          "coalesce(bronze_versions_behind::text, '-') FROM observability.freshness " +
          "WHERE source_id = ? ORDER BY layer",
        source.id.value
      )

    fresh shouldBe Seq(
      Seq("bronze", "2", "true", "SUCCEEDED", "-", "-"),
      Seq("silver", "1", "true", "SUCCEEDED", second.toString, "0")
    )

    // Bronze moves on, and Silver is a version behind it until its next run.
    val third = toBronze(source, "c.csv", "id,amount\n3,30\n")
    fresh.last shouldBe Seq("silver", "1", "true", "SUCCEEDED", second.toString, "1")
    ingested(toSilver(source))
    fresh.last shouldBe Seq("silver", "2", "true", "SUCCEEDED", third.toString, "0")
  }

  test("a run that holds its lease and moves nothing, by how long since it last moved") {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n")
    // A run that planned its batch and stopped there, its lease in force.
    intercept[Died](launch(source, service(hookAt(FaultPoint.AfterPlan)(_ => throw new Died))))
    val planned = batchOf(batchId(source, 1))
    def inFlight: Seq[Seq[String]] =
      read(
        "SELECT run_id::text, layer, batch_seq::text, (last_moved_at = planned_at)::text, " +
          "(since_last_moved >= interval '0')::text FROM observability.runs_in_flight " +
          "WHERE source_id = ?",
        source.id.value
      )

    inFlight shouldBe Seq(Seq(planned.plannedBy.toString, "bronze", "1", "true", "true"))

    // Once its lease runs out it holds nothing, and the next run finishes its batch.
    expire(source)
    inFlight shouldBe empty
    ingested(launch(source)).batch shouldBe batchId(source, 1)
    inFlight shouldBe empty
  }
}
