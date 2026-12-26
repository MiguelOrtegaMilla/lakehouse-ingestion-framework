package lakehouse.ingestion.it.ingestion

import java.nio.file.Path

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.RootUri
import lakehouse.ingestion.core.control.BatchStatus
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain, ListeningSockets}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a run listens on while it works (discovery §20; the threat model, P12.5): the command
 * `run` in a process of its own, held in the middle of its batch, with the session of Spark
 * that it opened, and the sockets of the process read from the kernel (`ListeningSockets`).
 *
 * Spark starts servers of its own in local mode as well, and by itself has them listen on the
 * network of the machine, and its UI on every address (`SparkListeningContractSpec`). The
 * session of a run is given the loopback as its host, and no UI, unless its profile says
 * otherwise (`RunSession.defaults`). The process is started without the `SPARK_LOCAL_IP` that
 * every process of the tests is given, which would itself say where Spark listens.
 */
final class ListeningOfARunSpec extends AnyFunSuite with Matchers with IngestionSuite {

  import ListeningOfARunSpec._

  // The lake and the landing zone that the suite reads are those that the process runs on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  /**
   * A run of a file with one row, held with its session open, in a process of its own whose
   * profile has `settings` among those of Spark.
   *
   * @param held what is looked at while the run is held, given what its process listens on
   */
  private def heldWithItsSession(settings: Map[String, String])(
      held: Seq[ListeningSockets.Listening] => Any
  ): Unit = {
    val profile = files.profileFile(settings = settings)
    val source = files.fileSource(newSourceId())
    files.drop(source, "a.csv", "id,note\n1,a\n"): Unit

    val process = CommandProcess.start(
      Seq("--hold-after-shape", "--") ++ files.arguments(source, profile),
      files.newLog(),
      main = HeldMain.getClass.getName.stripSuffix("$"),
      without = Set("SPARK_LOCAL_IP")
    )
    try {
      process.awaitPrinted(s"${HeldMain.heldAfterShape} ${batchId(source, 1)}", HoldWithin)
      batchOf(batchId(source, 1)).status shouldBe BatchStatus.Planned
      held(ListeningSockets.of(process.pid)): Unit

      process.letGo()
      val ended = process.await()
      withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
      batchOf(batchId(source, 1)).status shouldBe BatchStatus.Committed: Unit
    } finally process.kill()
  }

  test("a run listens on the loopback of its machine alone, and serves no UI") {
    heldWithItsSession(Map.empty) { listening =>
      // The two servers of Spark's driver, for its messages and its blocks, and nothing else.
      withClue(listening) {
        listening should have size 2
        listening.foreach(_.isLoopback shouldBe true)
      }
    }
  }

  test("a profile that says where Spark binds, and that it serves its UI, has both") {
    heldWithItsSession(
      Map("spark.driver.bindAddress" -> "0.0.0.0", "spark.ui.enabled" -> "true")
    ) { listening =>
      // The same two, on every address now, and the UI, which is on every address always.
      withClue(listening) {
        listening should have size 3
        listening.foreach(_.isEveryAddress shouldBe true)
      }
    }
  }
}

object ListeningOfARunSpec {

  /** How long the process is given to shape its rows: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes
}
