package lakehouse.ingestion.it.demo

import java.time.Instant

import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{Layer, RunId, RunKind, RunStatus}
import lakehouse.ingestion.it.demo.DemoReport.{Ran, Verdict, Wrong}
import lakehouse.ingestion.it.demo.MultiInstanceVerifier.{
  Compaction,
  Ending,
  Facts,
  Invocation,
  Run,
  Shown,
  Viewed
}
import lakehouse.ingestion.it.stress.StressReport.Setting
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The report of the demo of several processes, on a demo made by hand (P11.9). */
final class DemoReportSpec extends AnyFunSuite with Matchers {

  private val At = Instant.parse("2026-12-12T10:00:00Z")
  private val Shop = SourceId.parse("demo.shop").toOption.get
  private val B = "bronze/demo/orders"
  private val S = "silver/demo/orders"

  private val runs = Seq(
    Run(
      RunId.generate(),
      Shop,
      Layer.Bronze,
      RunKind.Regular,
      RunStatus.Succeeded,
      "h:1:0",
      At,
      Some(At.plusSeconds(4))
    ),
    Run(
      RunId.generate(),
      Shop,
      Layer.Silver,
      RunKind.Compact,
      RunStatus.Succeeded,
      "h:2:0",
      At.plusSeconds(5),
      Some(At.plusSeconds(9)),
      compaction = Some(Compaction(S, Some(3), Some(true), Viewed.Yes(3)))
    )
  )
  private val invocations = Seq(
    Invocation(
      "demo.shop into bronze",
      Seq("run"),
      1,
      At,
      At.plusSeconds(4),
      Ending.Exited(0),
      Nil
    ),
    Invocation("compaction of silver", Seq("compact"), 2, At, At.plusSeconds(9), Ending.Killed, Nil)
  )
  private val asked = Seq(Shown.TwoSourcesAtOnce(B), Shown.CompactedUnderLeases(S))

  private def ran(shown: Map[Shown, Int], wrong: Seq[Wrong] = Nil): Ran =
    Ran(
      At,
      At.plusSeconds(125),
      Seq(Setting("seed", "7", "of the deliveries")),
      Seq(Setting("deliveries", "one of each source every 20 s")),
      "it had shown all",
      asked,
      Seq(Shown.SkippedForACompaction(S)),
      Map(
        asked.head -> "`FanInSpec`",
        Shown.SkippedForACompaction(S) -> "`CompactionUnderLeasesSpec`"
      ),
      shown,
      wrong,
      Facts(Nil, runs, Nil, invocations),
      None,
      Seq("demo.shop" -> 3)
    )

  private val everything = Map[Shown, Int](asked.head -> 2, asked(1) -> 1)

  test("its verdict comes first: correct, incorrect whatever it showed, or inconclusive") {
    def verdictOf(of: Ran): String = DemoReport.markdown(of).linesIterator.toVector(2)

    ran(everything).verdict shouldBe Verdict.Correct
    verdictOf(ran(everything)) shouldBe
      "**Correct.** Nothing is wrong, and it showed all it was to show, in 2 min 5 s."

    val wrong = ran(everything, Seq(Wrong("The verifier", "VersionMissing: a version is missing")))
    wrong.verdict shouldBe Verdict.Incorrect
    verdictOf(wrong) should startWith("**Incorrect.** 1 thing is wrong (below)")
    DemoReport.markdown(wrong) should include("### The verifier\n\n- VersionMissing: a version")

    val short = ran(everything - asked(1))
    short.verdict shouldBe Verdict.Inconclusive
    short.notShown shouldBe Seq(asked(1))
    verdictOf(short) should (startWith("**Inconclusive.**") and include(s"(`$S`)"))
  }

  test("each row of each of its tables is a row of Markdown, whatever is in it") {
    val markdown = DemoReport.markdown(ran(everything))
    val rows = markdown.linesIterator.filter(_.contains(" | ")).toVector
    rows should not be empty
    all(rows) should (startWith("| ") and endWith(" |"))
    markdown should include(
      "| Runs of the two sources at one time | `bronze/demo/orders` | 2 | `FanInSpec` |"
    )
    markdown should include("| compaction of silver | 1 | 0 | 0 | 0 | 1 | 9 s |")
    markdown should include("| `silver/demo/orders` | 1 | 1 | 1 | 0 |")
    markdown should include("| deliveries left for `demo.shop` | 3 |  |")
    // What the demo did not show is said with the test that shows it, at a moment it chooses.
    markdown should include(
      "| A run of a writer skipped for a compaction (2) | `silver/demo/orders` | 0 | " +
        "`CompactionUnderLeasesSpec` |"
    )
    markdown should include("## The load\n\n| Setting | Value | Why |")
  }
}
