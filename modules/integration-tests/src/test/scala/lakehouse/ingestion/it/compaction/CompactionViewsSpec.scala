package lakehouse.ingestion.it.compaction

import scala.collection.mutable.ArrayBuffer

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.CompactionPoint
import lakehouse.ingestion.it.control.ReadsTheViews
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the views of the control plane say of a compaction, on real runs, read by the role that
 * reads them and nothing else (discovery §13.5, §17, P11.8 h).
 *
 * What they say while a compaction runs is read at a point of it, on its own thread: nothing
 * of the compaction goes on meanwhile.
 */
final class CompactionViewsSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with CompactionSuite
    with ReadsTheViews {

  /**
   * Two sources of one table of Silver, each with a batch in it. The table is partitioned by a
   * column of their key and not by the source, so its compaction is of the table whole, under
   * the leases of both (ADR-0031 §1, ADR-0033 §1).
   */
  private def twoSourcesOfATable(): (Source, Source) = {
    val theirs = orders(keys = "id, region", partitionBy = "[region]")
    val shared = Some(theirs.targets.silver.value.table.value)
    val ours = orders(keys = "id, region", partitionBy = "[region]", silverTable = shared)
    toBronze(theirs, "t1.csv", "id,region,amount\n7,north,70\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a1.csv", "id,region,amount\n1,north,10\n")
    ingested(toSilver(ours, others = Seq(theirs.id)))
    filesOf(silver(ours)) shouldBe 2
    (ours, theirs)
  }

  // ---------------------------------------------------------------------------------------------
  // A run in flight
  // ---------------------------------------------------------------------------------------------

  test("a compaction that holds the leases of its writers is one run in flight, and no more") {
    val (ours, theirs) = twoSourcesOfATable()
    val seen = ArrayBuffer.empty[(RunId, Seq[Seq[String]])]

    // It holds three leases by then: that of its table, and those of the two sources.
    val done = compacted(
      compactionsOn(
        attempts = 0,
        hooks = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { run =>
          seen += run.id -> read(
            "SELECT run_id::text, source_id, layer, run_kind, coalesce(batch_seq::text, '-'), " +
              "compaction_table, (last_moved_at = started_at)::text " +
              "FROM observability.runs_in_flight WHERE source_id IN (?, ?)",
            ours.id.value,
            theirs.id.value
          )
        }
      ).compact(ours, versionOf(ours), Layer.Silver, others = Seq(theirs.id))
    )

    val (run, rows) = seen.loneElement
    run shouldBe done.run
    rows shouldBe Seq(
      Seq(
        run.toString,
        ours.id.value,
        "silver",
        "compact",
        "-",
        ours.targets.silver.value.table.value,
        "true"
      )
    )
    read(
      "SELECT run_id::text FROM observability.runs_in_flight WHERE source_id IN (?, ?)",
      ours.id.value,
      theirs.id.value
    ) shouldBe empty
  }
}
