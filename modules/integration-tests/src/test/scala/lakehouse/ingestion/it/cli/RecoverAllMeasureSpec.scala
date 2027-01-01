package lakehouse.ingestion.it.cli

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.it.support.StressTest
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: what `recover-state --all` and its dry run take
 * for the sequences of many sources (discovery §17, E12; ADR-0037 §9), each by its command, as
 * an operator runs them after a control plane is lost.
 *
 * Each source is of files, with a table of Bronze of its own that has one batch of one row:
 * what is measured is what a sequence costs the command, and not what a table of some size
 * does, which `RecoverStateMeasureSpec` measures. The control plane is dropped and made anew by
 * `migrate`, the epochs are aligned, and then: the dry run, the recovery, and the recovery
 * asked again, which finds every sequence well.
 *
 * What it says is printed, in a line that starts with `MEASURE`. '''Its numbers are of this
 * machine, with a local disk, a PostgreSQL in a container beside it and `local[2]`''', and each
 * command has in it the start of its session of Spark. Nothing is run unless it is asked for
 * (`MEASURE_SEQUENCES=100`), as a stress run.
 */
final class RecoverAllMeasureSpec extends AnyFunSuite with Matchers with RecoverStateCommands {

  import RecoverAllMeasureSpec._

  if (Sequences > 0)
    test("recover-state --all, and its dry run, of the sequences of many sources", StressTest) {
      val files = deployed()
      val sources = (1 to Sequences).map(_ => files.fileSource(newSourceId()))
      sources.foreach { source =>
        files.drop(source, "a.csv", "id,name\n1,a\n")
        ok(run(files, source))
      }
      planeLost()
      withClue(alignEpochs(files).err)(alignEpochs(files).exit shouldBe Main.Exit.Ok)

      var said = ok(recover(files, "--all", "--dry-run"))
      val dryRun = timed { said = ok(recover(files, "--all", "--dry-run")) }
      said.lines.find(_.startsWith(s"Of $Sequences sequences:")).value should include(
        s"0 with nothing to recover; $Sequences that would be recovered"
      )
      val all = timed { said = ok(recover(files, Seq("--all") ++ Reason: _*)) }
      said.lines.last should startWith(
        s"Of $Sequences sequences: 0 with nothing to recover; $Sequences recovered"
      )
      recoveries() shouldBe Sequences
      val again = timed { said = ok(recover(files, Seq("--all") ++ Reason: _*)) }
      said.lines.last should startWith(
        s"Of $Sequences sequences: $Sequences with nothing to recover; 0 recovered"
      )
      recoveries() shouldBe Sequences
      info(
        f"MEASURE-RECOVER-ALL sequences=$Sequences dry_run_ms=$dryRun%.0f all_ms=$all%.0f " +
          f"each_ms=${all / Sequences}%.0f again_ms=$again%.0f"
      )
      // Every source goes on.
      ok(run(files, sources.head))
      ok(run(files, sources.last))
    }
}

object RecoverAllMeasureSpec {

  private val Sequences: Int = sys.env.get("MEASURE_SEQUENCES").fold(0)(_.toInt)

  private def timed[A](body: => A): Double = {
    val from = System.nanoTime()
    body: Unit
    (System.nanoTime() - from) / 1e6
  }
}
