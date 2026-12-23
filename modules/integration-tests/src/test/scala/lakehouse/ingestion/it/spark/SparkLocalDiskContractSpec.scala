package lakehouse.ingestion.it.spark

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, concat, lit}
import org.apache.spark.storage.StorageLevel
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Spark 4.1 leaves of the rows of a job on the local disks of its process
 * (`spark.local.dir`), and what `spark.io.encryption.enabled` makes of it: the facts that the
 * threat model stands on for the rows of Bronze, not masked, outside the lake (discovery §20).
 *
 * A run keeps the rows of a read apart from their source (`Dataset.localCheckpoint`, on disk
 * alone) and compresses them (`spark.rdd.compress`), and every pass over Bronze into Silver has
 * a shuffle. Both are files of the block manager, under the directory that the session names,
 * and a value of a row is in them as it is in the row: lz4 writes again what it has not seen
 * before. With `spark.io.encryption.enabled` the same files are there and no value is in them,
 * under a key that the driver makes when it starts and keeps in memory alone, in local mode
 * too, and with nothing else asked of the session. And Spark narrows the permissions of none of
 * them: who may read a block is what the umask of the process and the directory above say.
 *
 * Each case is a session of its own, as the two settings are of a context and not of a
 * session: no code of the engine is in them. Characterisation tests, for an upgrade of Spark
 * to fail here with the assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class SparkLocalDiskContractSpec extends AnyFunSuite with Matchers {

  import SparkLocalDiskContractSpec._

  /** A session with a local directory of its own, as a run has it, and what `extra` adds. */
  private def inSession[A](extra: Map[String, String])(body: (SparkSession, Path) => A): A = {
    val dir = Files.createTempDirectory("SparkLocalDiskContractSpec-")
    val local = Files.createDirectory(dir.resolve("local"))
    val conf = LocalSparkSuite.baseConf(dir, "SparkLocalDiskContractSpec") ++
      Map("spark.local.dir" -> local.toString) ++ extra
    val spark =
      conf.foldLeft(SparkSession.builder()) { case (b, (k, v)) => b.config(k, v) }.getOrCreate()
    try body(spark, local)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      DeltaLog.clearCache()
      LocalSparkSuite.deleteRecursively(dir)
    }
  }

  /** Rows with a value that nothing else writes, each its own. */
  private def rows(spark: SparkSession): DataFrame =
    spark
      .range(0L, Rows.toLong)
      .select(col("id"), concat(lit(Canary), col("id").cast("string")).as("v"))

  /** What a run does with the rows of a read, and a pass that shuffles them: the two held. */
  private def keptAndShuffled(spark: SparkSession): (DataFrame, DataFrame) = {
    val kept = rows(spark).localCheckpoint(eager = true, StorageLevel.DISK_ONLY)
    val shuffled = kept.repartition(4, col("v"))
    shuffled.count() shouldBe Rows
    (kept, shuffled)
  }

  /** The files under a directory, each with whether the value is in its bytes. */
  private def files(local: Path): Seq[(Path, Boolean)] =
    Using
      .resource(Files.walk(local)) { all =>
        all.iterator().asScala.filter(Files.isRegularFile(_)).toVector
      }
      .filter(Files.size(_) > 0)
      .map(file => file -> has(Files.readAllBytes(file), CanaryBytes))

  private def named(found: Seq[(Path, Boolean)], prefix: String): Seq[(Path, Boolean)] =
    found.filter(_._1.getFileName.toString.startsWith(prefix))

  test("the rows that a job keeps, and those of its shuffle, are on the local disk as they are") {
    inSession(Map.empty) { (spark, local) =>
      val held = keptAndShuffled(spark)
      val found = files(local)
      // The blocks of the rows kept, and the data of the shuffle: both of the block manager.
      named(found, "rdd_").map(_._2) should contain(true)
      named(found, "shuffle_").filter(_._1.toString.endsWith(".data")).map(_._2) should contain(
        true
      )
      held._2.count() shouldBe Rows
    }
  }

  test("with spark.io.encryption.enabled the same files are there, and no value is in them") {
    inSession(Map("spark.io.encryption.enabled" -> "true")) { (spark, local) =>
      val held = keptAndShuffled(spark)
      val found = files(local)
      named(found, "rdd_") should not be empty
      named(found, "shuffle_").filter(_._1.toString.endsWith(".data")) should not be empty
      found.filter(_._2).map(_._1.getFileName.toString) shouldBe empty
      // And the rows are read again of them, whole.
      held._1.select("v").collect().map(_.getString(0)).toSet shouldBe
        (0 until Rows).map(i => s"$Canary$i").toSet
      held._2.count() shouldBe Rows
    }
  }

  test("the files of the blocks are as open as the process leaves any file: Spark narrows none") {
    inSession(Map.empty) { (spark, local) =>
      keptAndShuffled(spark)
      val blocks = Using.resource(Files.list(local)) { all =>
        all.iterator().asScala.filter(_.getFileName.toString.startsWith("blockmgr-")).toVector
      }
      blocks should have size 1
      val block = named(files(local), "rdd_").head._1
      // What the process gives a directory and a file of its own with nothing said: its umask.
      val directory = Files.createDirectory(local.resolve("a-directory"))
      val file = Files.createFile(local.resolve("a-file"))
      Files.getPosixFilePermissions(blocks.head) shouldBe Files.getPosixFilePermissions(directory)
      Files.getPosixFilePermissions(block.getParent) shouldBe
        Files.getPosixFilePermissions(directory)
      Files.getPosixFilePermissions(block) shouldBe Files.getPosixFilePermissions(file)
    }
  }
}

object SparkLocalDiskContractSpec {

  private val Rows = 2000

  /** A value that neither Spark nor a row writes otherwise, with nothing in it twice. */
  private val Canary = "Zq7-Lw9_Tk3!Vb5#Nm8:"

  private val CanaryBytes = Canary.getBytes(UTF_8)

  /** Whether `bytes` has `wanted` somewhere in it. */
  private def has(bytes: Array[Byte], wanted: Array[Byte]): Boolean =
    bytes.indexOfSlice(wanted) >= 0
}
