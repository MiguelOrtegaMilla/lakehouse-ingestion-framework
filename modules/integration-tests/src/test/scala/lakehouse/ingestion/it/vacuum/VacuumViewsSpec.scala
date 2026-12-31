package lakehouse.ingestion.it.vacuum

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._

import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.VacuumPoint
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.it.control.ReadsTheViews
import lakehouse.ingestion.it.support.TakenAtItsWord
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the views of the control plane say of a vacuum, on real runs, read by the role that
 * reads them and nothing else (discovery §13.5, §17, P12.3; ADR-0034).
 *
 * What they say while a vacuum runs is read at a point of it, on its own thread: nothing of the
 * vacuum goes on meanwhile.
 */
final class VacuumViewsSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with VacuumSuite
    with ReadsTheViews {

  /**
   * What the view of vacuums says of one: how it ended; what is known of what it deleted; the
   * files that it was to delete and those that it deleted; whether it says a horizon; the run
   * that it deleted nothing for; and the run that found its commits.
   */
  private def said(run: RunId): Seq[String] = read(
    "SELECT status, deleted, coalesce(files_to_delete::text, '-'), " +
      "coalesce(files_deleted::text, '-'), (horizon IS NOT NULL)::text, " +
      "coalesce(kept_for_run::text, '-'), coalesce(found_by_run::text, '-') " +
      "FROM observability.vacuums WHERE run_id = ?",
    run.uuid
  ).loneElement

  /** What the view of runs says of a run that a vacuum has to do with. */
  private def inRuns(run: RunId): Seq[String] = read(
    "SELECT run_kind, status, coalesce(vacuum_table, '-'), coalesce(vacuum_deleted, '-'), " +
      "coalesce(kept_for_run::text, '-'), coalesce(skipped_for_kind, '-') " +
      "FROM observability.runs WHERE run_id = ?",
    run.uuid
  ).loneElement

  test(
    "a vacuum is one run in flight while it runs, with its table, and then one that deleted, " +
      "with what its two commits say"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val before = versionAt(table)
    val seen = ArrayBuffer.empty[(Seq[Seq[String]], Seq[String])]

    val done = vacuumed(
      vacuumsOn(hooks = vacuumingAt(VacuumPoint.BeforeItsVacuum) { run =>
        seen += read(
          "SELECT run_id::text, layer, run_kind, coalesce(batch_seq::text, '-'), " +
            "coalesce(compaction_table, '-'), vacuum_table " +
            "FROM observability.runs_in_flight WHERE source_id = ?",
          orders.id.value
        ) -> said(run.id)
      }).vacuum(orders, versionOf(orders), Layer.Bronze)
    )

    val name = orders.targets.bronze.table.value
    val (inFlight, running) = seen.loneElement
    // Under the lease of the compaction of its table, which is no lease of a sequence.
    inFlight shouldBe Seq(Seq(done.run.toString, "bronze", "vacuum", "-", "-", name))
    // What it will have deleted is not known while it runs.
    running shouldBe Seq("RUNNING", "unknown", "-", "-", "false", "-", "-")
    read(
      "SELECT run_id::text FROM observability.runs_in_flight WHERE source_id = ?",
      orders.id.value
    ) shouldBe empty

    said(done.run) shouldBe Seq("SUCCEEDED", "yes", "3", "3", "true", "-", "-")
    read(
      "SELECT table_path, source_id, layer, start_version::text, end_version::text, " +
        "(bytes_to_delete > 0)::text, directories_vacuumed::text, retention::text, " +
        "(horizon < finished_at - retention + interval '1 second')::text, " +
        "vacuum_from_version::text, (took >= interval '0')::text " +
        "FROM observability.vacuums WHERE run_id = ?",
      done.run.uuid
    ).loneElement shouldBe Seq(
      name,
      orders.id.value,
      "bronze",
      // After the commit that saves the state of the sequence of the table (ADR-0037 §2).
      (before + 2).toString,
      (before + 3).toString,
      "true",
      done.vacuum.value.end.value.directories.toString,
      "00:00:03",
      "true",
      before.toString,
      "true"
    )
    inRuns(done.run) shouldBe Seq("vacuum", "SUCCEEDED", name, "yes", "-", "-")
    // A run that is no vacuum says nothing of one.
    val load = read(
      "SELECT run_id::text FROM observability.runs WHERE source_id = ? AND run_kind = 'regular' " +
        "LIMIT 1",
      orders.id.value
    ).loneElement.head
    read(
      "SELECT coalesce(vacuum_table, '-'), coalesce(vacuum_deleted, '-') " +
        "FROM observability.runs WHERE run_id::text = ?",
      load
    ).loneElement shouldBe Seq("-", "-")
    read("SELECT count(*)::text FROM observability.vacuums WHERE run_id::text = ?", load) shouldBe
      Seq(Seq("0"))
  }

  test(
    "a vacuum that deleted nothing for a run in flight says which, one that was skipped for " +
      "another says its kind, and so does a compaction that was skipped for a vacuum"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val writer =
      LeasedRun.open(database, starting(orders), versionOf(orders), timing, TakenAtItsWord).value
    inFlightFor(writer.start.id, Keeps - Margin + 500.millis)

    val kept = keptBack(vacuum(orders, Layer.Bronze))

    said(kept.run) shouldBe
      Seq("FAILED", "no", "-", "-", "true", writer.start.id.toString, "-")
    inRuns(kept.run) shouldBe Seq(
      "vacuum",
      "FAILED",
      orders.targets.bronze.table.value,
      "no",
      writer.start.id.toString,
      "-"
    )
    writer.finish(RunEnd.Succeeded()) shouldBe true

    // While a vacuum holds the lease of the table, a compaction of it and another vacuum of it
    // are skipped, each for a run of the kind vacuum.
    val skipped = ArrayBuffer.empty[RunId]
    val done = vacuumed(
      vacuumsOn(hooks = vacuumingAt(VacuumPoint.BeforeItsVacuum) { _ =>
        skipped += (compact(orders, Layer.Bronze) match {
          case Compactions.Outcome.Skipped(run, _, _, _, LeasedRun.TableHolder.Vacuum) => run
          case other => fail(s"the compaction was not skipped for a vacuum: $other")
        })
        skipped += (vacuumElsewhere(orders, Layer.Bronze) match {
          case Vacuums.Outcome.Skipped(run, _, _, _, LeasedRun.TableHolder.Vacuum) => run
          case other => fail(s"the vacuum was not skipped for a vacuum: $other")
        })
      }).vacuum(orders, versionOf(orders), Layer.Bronze)
    )

    skipped should have size 2
    inRuns(skipped.head).take(2) ++ inRuns(skipped.head).takeRight(1) shouldBe
      Seq("compact", "SKIPPED_LOCKED", "vacuum")
    inRuns(skipped(1)) shouldBe Seq(
      "vacuum",
      "SKIPPED_LOCKED",
      orders.targets.bronze.table.value,
      "no",
      "-",
      "vacuum"
    )
    said(skipped(1)) shouldBe Seq("SKIPPED_LOCKED", "no", "-", "-", "false", "-", "-")
    read(
      "SELECT skipped_for_run::text FROM observability.vacuums WHERE run_id = ?",
      skipped(1).uuid
    ).loneElement shouldBe Seq(done.run.toString)
    said(done.run).take(4) shouldBe Seq("SUCCEEDED", "yes", "3", "3")
  }

  test(
    "what a vacuum that died deleted is not known until the next vacuum of its table looks " +
      "for its commits, and then it is what they say"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)

    // It dies with the commit of its start published, and before it deletes anything.
    val started = diesAtCommit(1, LogPoint.AfterPublish, table)(vacuum(orders, Layer.Bronze))
    // Running, as its row says it, with its lease run out: nothing is known of it.
    said(started) shouldBe Seq("RUNNING", "unknown", "-", "-", "false", "-", "-")
    read(
      "SELECT count(*)::text FROM observability.runs_in_flight WHERE run_id = ?",
      started.uuid
    ) shouldBe Seq(Seq("0"))

    // The next dies as the commit of its end is published: it took the lease over and ended the
    // first, looked for its commits, and deleted what there was to delete.
    val ended = diesAtCommit(2, LogPoint.AfterPublish, table)(vacuum(orders, Layer.Bronze))
    // The first is known to have started, and how many files it deleted of those is not.
    said(started) shouldBe Seq("ABANDONED", "unknown", "3", "-", "false", "-", ended.toString)
    said(ended) shouldBe Seq("RUNNING", "unknown", "-", "-", "false", "-", "-")

    val next = vacuumed(vacuum(orders, Layer.Bronze))

    // The second is said by the third with both its commits: it deleted, and said nothing.
    said(ended) shouldBe Seq("ABANDONED", "yes", "3", "3", "false", "-", next.run.toString)
    inRuns(ended).take(4) shouldBe
      Seq("vacuum", "ABANDONED", orders.targets.bronze.table.value, "yes")
    read(
      "SELECT (found_at IS NOT NULL)::text, (found_from_version = vacuum_from_version + 1)::text " +
        "FROM observability.vacuums WHERE run_id = ?",
      ended.uuid
    ).loneElement shouldBe Seq("true", "true")
    said(next.run).take(4) shouldBe Seq("SUCCEEDED", "yes", "0", "0")
    said(started) shouldBe Seq("ABANDONED", "unknown", "3", "-", "false", "-", ended.toString)
  }
}
