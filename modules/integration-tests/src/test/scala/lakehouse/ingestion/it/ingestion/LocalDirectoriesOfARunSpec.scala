package lakehouse.ingestion.it.ingestion

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.PosixFilePermission.{OWNER_EXECUTE, OWNER_READ, OWNER_WRITE}
import java.nio.file.{Files, Path}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.RootUri
import lakehouse.ingestion.core.control.BatchStatus
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain, LocalSparkSuite}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Where the rows are that a run keeps while it works, on the local disks of its process, and
 * who may read them (discovery §20; the threat model, P12.5): the command `run` in a process of
 * its own, held in the middle of its batch, with the rows of its file kept.
 *
 * Spark writes them as they are, in files that it opens as the process opens any
 * (`SparkLocalDiskContractSpec`). The run gives its session a directory that it made for it,
 * which nobody but the user of its process may enter, under the directory that the profile
 * names, and deletes it when its session has stopped; it has Spark encrypt what it writes
 * there, unless its profile says not (`RunSession.Defaults`); and it does not start where the
 * environment would have Spark keep them somewhere else.
 */
final class LocalDirectoriesOfARunSpec extends AnyFunSuite with Matchers with IngestionSuite {

  import LocalDirectoriesOfARunSpec._

  // The lake and the landing zone that the suite reads are those that the process runs on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  private def names(directory: Path): Seq[String] =
    Using.resource(Files.list(directory))(_.iterator().asScala.map(_.getFileName.toString).toVector)

  /** The files under a directory that have the value in their bytes. */
  private def withTheValue(directory: Path): Seq[Path] =
    Using
      .resource(Files.walk(directory)) { all =>
        all.iterator().asScala.filter(Files.isRegularFile(_)).toVector
      }
      // A file of a shuffle that ended may go while this reads: it is not one that is there.
      .filter { file =>
        LocalSparkSuite.bytesIfThere(file).exists(_.indexOfSlice(Value.getBytes(UTF_8)) >= 0)
      }

  /**
   * A run of a file with one row, held with the row kept, in a process of its own whose profile
   * names `base` for the local directories of Spark, with `more` among its settings.
   *
   * @param held what is looked at while the run is held, given the directory that it made
   */
  private def heldWithItsRowKept(
      base: Path,
      more: Map[String, String]
  )(held: Path => Any): Unit = {
    val profile =
      files.profileFile(settings = Map("spark.local.dir" -> s""""$base"""") ++ more)
    val source = files.fileSource(newSourceId())
    files.drop(source, "a.csv", s"id,note\n1,$Value\n"): Unit

    val process = CommandProcess.start(
      Seq("--hold-after-shape", "--") ++ files.arguments(source, profile),
      files.newLog(),
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    try {
      process.awaitPrinted(s"${HeldMain.heldAfterShape} ${batchId(source, 1)}", HoldWithin)
      batchOf(batchId(source, 1)).status shouldBe BatchStatus.Planned

      // All that Spark has under what the profile names is in the directory of the run.
      val made = names(base)
      made should have size 1
      made.head should startWith("lakehouse-ingestion-")
      held(base.resolve(made.head)): Unit

      process.letGo()
      val ended = process.await()
      withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
      batchOf(batchId(source, 1)).status shouldBe BatchStatus.Committed
      names(base) shouldBe empty: Unit
    } finally process.kill()
  }

  /** The files of the rows that Spark keeps, under the directory of a run. */
  private def keptUnder(directory: Path): Seq[Path] =
    Using.resource(Files.walk(directory)) { all =>
      all
        .iterator()
        .asScala
        .filter(file => Files.isRegularFile(file) && file.getFileName.toString.startsWith("rdd_"))
        .toVector
    }

  test(
    "the rows that a run keeps are under a directory that only its user may enter, encrypted, " +
      "which is gone when the run ends"
  ) {
    heldWithItsRowKept(Files.createDirectory(workDir.resolve("local-disks")), Map.empty) {
      directory =>
        Files.getPosixFilePermissions(directory).asScala shouldBe
          Set(OWNER_READ, OWNER_WRITE, OWNER_EXECUTE)
        names(directory).filter(_.startsWith("blockmgr-")) should have size 1
        // The row is kept there, and its value is in no file: the profile said nothing of it.
        keptUnder(directory) should not be empty
        withTheValue(directory) shouldBe empty
    }
  }

  test("a profile that says the encryption off has the rows there as their file has them") {
    heldWithItsRowKept(
      Files.createDirectory(workDir.resolve("local-disks-in-clear")),
      Map("spark.io.encryption.enabled" -> "false")
    ) { directory =>
      // What the directory is closed for, and what the encryption is on for.
      withTheValue(directory).map(_.getFileName.toString).filter(_.startsWith("rdd_")) should not be
        empty
    }
  }

  test("a run does not start where the environment names the local directories of Spark") {
    val elsewhere = Files.createDirectory(workDir.resolve("of-the-environment"))
    val source = files.fileSource(newSourceId())
    files.drop(source, "a.csv", s"id,note\n1,$Value\n"): Unit

    val ended = CommandProcess
      .start(
        files.arguments(source),
        files.newLog(),
        environment = Map("SPARK_LOCAL_DIRS" -> elsewhere.toString)
      )
      .await()

    withClue(ended.log)(ended.exit shouldBe Main.Exit.Permanent)
    ended.log should include(
      "error: the environment has SPARK_LOCAL_DIRS, and Spark would keep the rows of a run under it"
    )
    ended.log should include("Unset SPARK_LOCAL_DIRS")
    // Nothing was opened: no run, no session, and no row kept anywhere.
    holderOf(source) shouldBe None
    asSuperuser { connection =>
      query(
        connection,
        "SELECT status FROM control.ingestion_run WHERE source_id = ?",
        source.id.value
      )
    } shouldBe empty
    names(elsewhere) shouldBe empty
  }
}

object LocalDirectoriesOfARunSpec {

  /** A value that nothing but the file of the test writes. */
  private val Value = "Zq7-Lw9_Tk3!Vb5#Nm8"

  /** How long the process is given to shape its rows: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes
}
