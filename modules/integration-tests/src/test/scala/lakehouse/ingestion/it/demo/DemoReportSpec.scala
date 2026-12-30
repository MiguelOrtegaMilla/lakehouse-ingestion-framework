package lakehouse.ingestion.it.demo

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.Instant

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{Layer, RunId, RunKind, RunStatus}
import lakehouse.ingestion.it.demo.DemoLauncher.Kill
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

  /** A process of the plan that was killed 7 s after its start, and one that had ended first. */
  private val kills = Seq(
    Kill(
      KillPlan.Process(KillPlan.Compactor, 1, 2, 1),
      7.seconds,
      "compaction of silver",
      "002-compaction-of-silver",
      2,
      At,
      Some(At.plusSeconds(7)),
      None,
      Some("Compactions: \"compacting | the table\" (run x, silver)")
    ),
    Kill(
      KillPlan.Process(KillPlan.roleOf("csv"), 1, 1, 1),
      50.seconds,
      "demo.shop into bronze",
      "001-demo-shop-into-bronze",
      1,
      At,
      None,
      Some(0),
      None
    )
  )

  private def ran(shown: Map[Shown, Int], wrong: Seq[Wrong] = Nil, killed: Seq[Kill] = Nil): Ran =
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
      Facts(Nil, runs, Nil, invocations, "0b7e3a52-5f0e-4c58-9a0b-6f1d2c3e4a5b"),
      None,
      Seq("demo.shop" -> 3),
      Some(KillPlan(7L, 5, 3.seconds, 60.seconds)),
      killed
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
    markdown should include("| compaction of silver | 1 | 0 | 0 | 0 | 1 | 0 | 9 s |")
    markdown should include("| `silver/demo/orders` | 1 | 1 | 1 | 0 |")
    markdown should include("| deliveries left for `demo.shop` | 3 |  |")
    // What the demo did not show is said with the test that shows it, at a moment it chooses.
    markdown should include(
      "| A run of a writer skipped for a compaction (2) | `silver/demo/orders` | 0 | " +
        "`CompactionUnderLeasesSpec` |"
    )
    markdown should include("## The load\n\n| Setting | Value | Why |")
  }

  test("whom it killed, when, and what it was doing; and how to kill the same again") {
    val killing = ran(everything, killed = kills)
    killing.killed shouldBe kills.take(1)
    val markdown = DemoReport.markdown(killing)
    markdown.linesIterator.toVector(2) shouldBe
      "**Correct.** Nothing is wrong, and it showed all it was to show, in 2 min 5 s. It " +
      "killed 1 process with -9 on its way, and started it again (below)."
    markdown should include(
      "To kill the same again, with the same deliveries: `DEMO_SEED=7 scripts/demo-engine.sh`"
    )
    markdown should include(
      "| `002-compaction-of-silver` (2) | compaction of silver | 1, 2, 1 | 7 s | 7 s into the " +
        "demo | Compactions: \"compacting \\| the table\" (run x, silver) | " +
        s"`${runs(1).id}`, ${RunKind.Compact.name} into silver: ${RunStatus.Succeeded.name} |"
    )
    markdown should include(
      "| `001-demo-shop-into-bronze` (1) | demo.shop into bronze | 1, 1, 1 | 50 s | no: it had " +
        "ended, in 0 |  |  |"
    )
    all(markdown.linesIterator.filter(_.contains(" | ")).toVector) should
      (startWith("| ") and endWith(" |"))

    val home = Files.createTempDirectory("demo-report-")
    DemoReport.write(home, killing)
    val lines = Files.readAllLines(home.resolve("kills.tsv"), UTF_8).asScala.toVector
    lines should have size 3
    lines.map(_.split("\t", -1).length).distinct shouldBe Vector(11)
    lines(2).split("\t", -1).toVector.slice(0, 5) shouldBe
      Vector(KillPlan.roleOf("csv"), "1", "1", "1", "50")

    DemoReport.markdown(killing.copy(plan = None, kills = Nil)) should include(
      "## The processes it killed\n\nNone: it was given no plan of kills."
    )
  }
}
