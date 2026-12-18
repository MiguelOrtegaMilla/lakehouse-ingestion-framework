package lakehouse.ingestion.it.vacuum

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{ConfigVersion, Profile, RootUri, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `vacuum` beside a run of its source, each in a process of its own (ADR-0034;
 * discovery §17, P12.3 e): the guard of a vacuum between processes, which have nothing in
 * common but the control plane and the table, with the ledger of the source as the oracle.
 * `VacuumBesideRunsSpec` has the same in one JVM, with the run held inside its commit.
 *
 * The run is held once its write has shaped its rows, by the launcher of the tests, until its
 * standard input is closed: it is a run in flight that writes the table, as one that is slow
 * there, for as long as the test says, and no test waits for it to be slow.
 */
final class VacuumBesideAProcessSpec extends AnyFunSuite with Matchers with VacuumSuite {

  import VacuumBesideAProcessSpec._

  // Four processes, each the start of a JVM and of Spark.
  override protected def cellTimeLimit: FiniteDuration = 8.minutes

  // The lake that the suite reads and writes is the one of the processes.
  private lazy val deployment = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri =
    RootUri.parse(deployment.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = deployment.landing

  override protected def asksTheLedgerItself: Boolean = true

  // A deployment whose margin is below what the table of the test keeps its files for.
  private lazy val profileFile: Path =
    deployment.profileFile(vacuum = Some(s"{ guard_margin: ${GuardMargin.toSeconds}s }"))
  private lazy val ofTheDeployment: Profile =
    Profile.load("profile.yaml", new String(Files.readAllBytes(profileFile), UTF_8)).value.value

  // The runs of this JVM that make the table ready are of the configuration of its deployment.
  override protected def versionOf(source: Source): ConfigVersion =
    ConfigVersion.of(ofTheDeployment, source)

  /** A command of the deployment, in a process of its own, to its end. */
  private def ran(command: Seq[String]): CommandProcess.Ended =
    CommandProcess.start(command, deployment.newLog(), Heap).await(3.minutes)

  test(
    "vacuum, in a process of its own, deletes nothing while the run of another process has " +
      "been in flight since before the table keeps its files from, and ends in 3; once the " +
      "run has committed, it deletes what the table has no longer"
  ) {
    val source = deployment.fileSource(newSourceId())
    toBronze(source, "f1.csv", "id,amount\n1,10\n")
    toBronze(source, "f2.csv", "id,amount\n2,20\n", later)
    toBronze(source, "f3.csv", "id,amount\n3,30\n", laterStill)
    val table = bronze(source)
    keeps(table, KeepsFor)
    compacted(compact(source, Layer.Bronze)).compaction.value.commit.value.filesRemoved shouldBe 3
    val vacuum = "vacuum" +: deployment.arguments(source, profileFile).tail

    // A run of the source, in a process of its own, held with the rows of its batch shaped and
    // nothing of them written.
    deployment.drop(source, "f4.csv", "id,amount\n4,40\n"): Unit
    val run = CommandProcess.start(
      Seq("--hold-after-shape", "--") ++ deployment.arguments(source, profileFile),
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    val kept =
      try {
        run.awaitPrinted(s"${HeldMain.heldAfterShape} ${batchId(source, 4)}", HoldWithin)
        val writer = holderOf(source).value
        runOf(writer).status shouldBe RunStatus.Running
        // The files that the table has no longer are old enough, and the run has been in flight
        // since before the moment that the table keeps its files from, less the margin.
        oldEnough(table, files = 3)
        inFlightFor(writer, KeepsFor - GuardMargin + 500.millis)

        val back = ran(vacuum)

        // It deleted nothing, says the run, and ends as what running again later may do.
        withClue(back.log)(back.exit shouldBe Main.Exit.Transient)
        back.log should (include("deleted nothing in") and include(s"the run $writer"))
        vacuumsIn(table) shouldBe empty
        dataFilesIn(table) should have size 4
        writer
      } finally run.letGo()

    // The run goes on, writes its file, and commits it.
    val ended = run.await()
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    runOf(kept).status shouldBe RunStatus.Succeeded
    rowsOf(source).map(_._1) shouldBe Seq("1", "2", "3", "4")

    // With no run in flight, the vacuum deletes what the table has no longer, and no more.
    val done = ran(vacuum)
    withClue(done.log)(done.exit shouldBe Main.Exit.Ok)
    done.log should include("3 files (")
    vacuumsIn(table).map(_._2) shouldBe Seq("VACUUM START", "VACUUM END")
    dataFilesIn(table) should have size 2
    rowsOf(source).map(_._1) shouldBe Seq("1", "2", "3", "4")
    holderOf(table) shouldBe None
    assertLedger(source)
  }
}

object VacuumBesideAProcessSpec {

  /** For how long the table of the test keeps a file, and the margin of its deployment. */
  private val KeepsFor = 6.seconds
  private val GuardMargin = 4.seconds

  /** A heap for each of the processes, beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long a process is given to reach its point: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes
}
