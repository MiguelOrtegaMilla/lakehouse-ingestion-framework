package lakehouse.ingestion.cli

import java.nio.file.attribute.PosixFilePermission.{OWNER_EXECUTE, OWNER_READ, OWNER_WRITE}
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{Files, Path, Paths}
import java.util.Comparator

import scala.jdk.CollectionConverters._
import scala.util.Using

import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The directories that a run makes for what its session keeps on the local disks of its
 * process (`LocalDirectories`): where, open to whom, and what is left of them. What Spark
 * writes in them, and that the environment of a process may name others, is pinned by
 * `SparkLocalDiskContractSpec`; a run of the command with them, by `LocalDirectoriesOfARunSpec`.
 */
final class LocalDirectoriesSpec extends AnyFunSuite with Matchers with EitherValues {

  private def inScratch[A](body: Path => A): A = {
    val scratch = Files.createTempDirectory("LocalDirectoriesSpec-")
    try body(scratch)
    finally
      Using.resource(Files.walk(scratch)) {
        _.sorted(Comparator.reverseOrder[Path]()).forEach(path => Files.delete(path))
      }
  }

  private def names(directory: Path): Seq[String] =
    Using.resource(Files.list(directory))(_.iterator().asScala.map(_.getFileName.toString).toVector)

  test("the directories are under what the profile names, as Spark reads it, or the JVM's own") {
    LocalDirectories.bases(Map.empty, temporary = "/var/tmp") shouldBe Seq(Paths.get("/var/tmp"))
    LocalDirectories.bases(Map("spark.sql.shuffle.partitions" -> "4"), "/var/tmp") shouldBe
      Seq(Paths.get("/var/tmp"))

    LocalDirectories.bases(Map("spark.local.dir" -> "/disk1/spark"), "/var/tmp") shouldBe
      Seq(Paths.get("/disk1/spark"))
    // Several, with commas between them, and each once.
    LocalDirectories.bases(Map("spark.local.dir" -> "/disk1, /disk2,,/disk1"), "/var/tmp") shouldBe
      Seq(Paths.get("/disk1"), Paths.get("/disk2"))
    // Nothing said in it is nothing said.
    LocalDirectories.bases(Map("spark.local.dir" -> " , "), "/var/tmp") shouldBe
      Seq(Paths.get("/var/tmp"))
  }

  test("a directory is made under each, with the name of the engine, for its user alone") {
    inScratch { scratch =>
      val one = Files.createDirectory(scratch.resolve("one"))
      // One that is not there is made, as Spark would make it.
      val two = scratch.resolve("not/there/yet")

      val local = LocalDirectories.make(Seq(one, two)).value

      local.directories.map(_.getParent) shouldBe Seq(one, two)
      local.directories.foreach { directory =>
        directory.getFileName.toString should startWith("lakehouse-ingestion-")
        Files.getPosixFilePermissions(directory).asScala shouldBe
          Set(OWNER_READ, OWNER_WRITE, OWNER_EXECUTE)
      }
      local.setting shouldBe ("spark.local.dir" -> local.directories.mkString(","))
      // Two runs under one directory have each their own.
      val other = LocalDirectories.make(Seq(one)).value
      other.directories should contain noElementsOf local.directories
      names(one) should have size 2
    }
  }

  test("deleted, a directory is gone with all that a session left in it") {
    inScratch { scratch =>
      val local = LocalDirectories.make(Seq(scratch)).value
      val block = Files.createDirectories(local.directories.head.resolve("blockmgr-1/0c"))
      Files.write(block.resolve("rdd_3_0"), Array[Byte](1, 2, 3))

      local.delete() shouldBe empty

      names(scratch) shouldBe empty
      // And again, as after a session that never started: nothing to delete, and nothing said.
      local.delete() shouldBe empty
    }
  }

  test("a directory that cannot be deleted is said, with what it may have") {
    inScratch { scratch =>
      val local = LocalDirectories.make(Seq(scratch)).value
      val closed = Files.createDirectory(local.directories.head.resolve("blockmgr-1"))
      Files.write(closed.resolve("rdd_3_0"), Array[Byte](1, 2, 3))
      Files.setPosixFilePermissions(closed, PosixFilePermissions.fromString("r-x------"))
      try {
        // Whoever may write anywhere, as root in a container, deletes it all the same.
        assume(!Files.isWritable(closed))

        val problems = local.delete()

        problems should have size 1
        problems.head should startWith(
          s"the local directory of the run, ${local.directories.head}, could not be deleted " +
            "(AccessDeniedException: "
        )
        problems.head should endWith(
          "It is open to the user of the run alone, and may have rows that the run kept: " +
            "delete it by hand"
        )
        // Opened again, to be deleted with the rest of what the test made.
      } finally
        Files.setPosixFilePermissions(closed, PosixFilePermissions.fromString("rwx------")): Unit
    }
  }

  test("where one cannot be made none is left, and the run is told where to say another") {
    inScratch { scratch =>
      val good = Files.createDirectory(scratch.resolve("good"))
      val aFile = Files.write(scratch.resolve("a-file"), Array[Byte](1))

      val problem = LocalDirectories.make(Seq(good, aFile)).left.value

      problem should startWith(
        s"no local directory could be made for the run under $good, $aFile ("
      )
      problem should endWith(
        "it needs a disk that it can make one on, with the permissions of POSIX: say one in " +
          "the profile, as spark.local.dir of spark.settings"
      )
      names(good) shouldBe empty
    }
  }

  test("a run is refused for each variable of the environment that Spark would follow instead") {
    LocalDirectories.refused(Map("PATH" -> "/usr/bin", "SPARK_LOCAL_IP" -> "127.0.0.1")) shouldBe
      empty

    LocalDirectories.refused(Map("SPARK_LOCAL_DIRS" -> "/tmp/spark")) shouldBe Seq(
      "the environment has SPARK_LOCAL_DIRS, and Spark would keep the rows of a run under it, " +
        "in place of the directory that the engine makes for them and opens to its user alone. " +
        "Unset SPARK_LOCAL_DIRS, and say where that directory is to be made in the profile, " +
        "as spark.local.dir of spark.settings"
    )
    // Set to nothing is set: Spark would take the directory that the process was started in.
    LocalDirectories
      .refused(Map("SPARK_EXECUTOR_DIRS" -> "", "SPARK_LOCAL_DIRS" -> "/tmp/spark"))
      .map(_.take(40)) shouldBe Seq(
      "the environment has SPARK_LOCAL_DIRS, an",
      "the environment has SPARK_EXECUTOR_DIRS,"
    )
  }

  test(
    "a run is refused in what Spark takes for a container of YARN, whose directories it follows"
  ) {
    // With CONTAINER_ID, Spark keeps its blocks under LOCAL_DIRS, whatever its setting says, and
    // does not start where there is none (`SparkLocalDiskContractSpec`).
    val refused =
      "the environment has CONTAINER_ID, which Spark takes for a container of YARN: it would " +
        "keep the rows of a run under LOCAL_DIRS of the environment, in place of the directory " +
        "that the engine makes for them and opens to its user alone, and would not start " +
        "where there is no LOCAL_DIRS. Unset CONTAINER_ID, and say where that directory is to " +
        "be made in the profile, as spark.local.dir of spark.settings"
    LocalDirectories.refused(Map("CONTAINER_ID" -> "c1", "LOCAL_DIRS" -> "/tmp/yarn")) shouldBe
      Seq(refused)
    LocalDirectories.refused(Map("CONTAINER_ID" -> "c1")) shouldBe Seq(refused)
    // LOCAL_DIRS alone is followed by nothing.
    LocalDirectories.refused(Map("LOCAL_DIRS" -> "/tmp/yarn")) shouldBe empty
  }
}
