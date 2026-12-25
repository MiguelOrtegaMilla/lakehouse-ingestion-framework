package lakehouse.ingestion.it.spark

import java.nio.charset.StandardCharsets.UTF_8
import java.lang.ref.Reference
import java.nio.file.{Files, Path}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.it.support.{CommandProcess, LocalSparkSuite}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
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
 * The directory is the one that the session names, unless the environment of the process names
 * one: `SPARK_LOCAL_DIRS`, or `SPARK_EXECUTOR_DIRS`, is where the blocks go then, and what the
 * session says is not looked at. A session that stops leaves no file under its directory, and
 * the session after it in the same JVM writes nothing there: a run may make a directory for
 * its session and delete it when the session has stopped (P12.5).
 *
 * The files of a shuffle are there for as long as something refers to the shuffle, and Spark
 * deletes them when the JVM collects it: those of a query that has ended go at any moment. So
 * each case holds the shuffle that it looks at, through the RDD that ran it, until it has
 * looked, and takes a file that went after it was listed for one that is not there.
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
    val spark = open(dir, local, extra)
    try body(spark, local)
    finally {
      close(spark)
      LocalSparkSuite.deleteRecursively(dir)
    }
  }

  private def close(spark: SparkSession): Unit = {
    spark.stop()
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    DeltaLog.clearCache()
  }

  /** What is in a directory, by name. */
  private def names(directory: Path): Seq[String] =
    Using.resource(Files.list(directory))(_.iterator().asScala.map(_.getFileName.toString).toVector)

  /** Every file under a directory, empty or not. */
  private def everyFile(directory: Path): Seq[Path] =
    Using.resource(Files.walk(directory)) { all =>
      all.iterator().asScala.filter(Files.isRegularFile(_)).toVector
    }

  /** What a run does with the rows of a read, and a pass that shuffles them: the two held. */
  private def keptAndShuffled(spark: SparkSession): Held = {
    val held = SparkLocalDiskContractSpec.keptAndShuffled(spark)
    held.shuffledRows shouldBe Rows
    held
  }

  /**
   * The files under a directory that have something in them, each with whether the value is in
   * its bytes. A file that went after it was listed is not among them: it is of a shuffle that
   * nothing holds, and no case looks for one.
   */
  private def files(local: Path): Seq[(Path, Boolean)] =
    everyFile(local).flatMap { file =>
      LocalSparkSuite
        .bytesIfThere(file)
        .filter(_.nonEmpty)
        .map(bytes => file -> has(bytes, CanaryBytes))
    }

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
      // And the rows are read again of the shuffle that was held while they were looked at.
      held.shuffle.count() shouldBe Rows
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
      held.kept.select("v").collect().map(_.getString(0)).toSet shouldBe
        (0 until Rows).map(i => s"$Canary$i").toSet
      held.shuffle.count() shouldBe Rows
    }
  }

  test("the files of the blocks are as open as the process leaves any file: Spark narrows none") {
    inSession(Map.empty) { (spark, local) =>
      val held = keptAndShuffled(spark)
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
      Reference.reachabilityFence(held)
    }
  }

  test(
    "a session that stops leaves no file under its directory, and the one after it in the " +
      "same JVM writes under its own alone"
  ) {
    val dir = Files.createTempDirectory("SparkLocalDiskContractSpec-")
    try {
      val first = Files.createDirectory(dir.resolve("first"))
      val second = Files.createDirectory(dir.resolve("second"))

      val one = open(dir, first, Map.empty)
      try {
        val held = keptAndShuffled(one)
        named(files(first), "rdd_") should not be empty
        Reference.reachabilityFence(held)
      } finally close(one)
      everyFile(first) shouldBe empty
      names(first).filter(_.startsWith("blockmgr-")) shouldBe empty
      // As a run would, that deletes the directory of its session when the session has stopped.
      LocalSparkSuite.deleteRecursively(first)

      val two = open(dir, second, Map.empty)
      try {
        val held = keptAndShuffled(two)
        named(files(second), "rdd_") should not be empty
        Files.exists(first) shouldBe false
        Reference.reachabilityFence(held)
      } finally close(two)
      Files.exists(first) shouldBe false
    } finally LocalSparkSuite.deleteRecursively(dir)
  }

  test("with CONTAINER_ID in the environment, the blocks go under LOCAL_DIRS, as under YARN") {
    val dir = Files.createTempDirectory("SparkLocalDiskContractSpec-")
    try {
      val said = Files.createDirectory(dir.resolve("said"))
      val environment = Files.createDirectory(dir.resolve("environment"))
      def probed(variables: Map[String, String], log: String) = CommandProcess
        .start(
          Seq(dir.toString, said.toString, environment.toString),
          dir.resolve(log),
          main = SparkLocalDirsProbe.getClass.getName.stripSuffix("$"),
          environment = variables
        )
        .await(2.minutes)
      val both =
        probed(Map("CONTAINER_ID" -> "c1", "LOCAL_DIRS" -> environment.toString), "both.log")
      withClue(both.log) {
        both.exit shouldBe 0
        val found = SparkLocalDirsProbe.read(both.log)
        found(environment.toString).filter(_.startsWith("blockmgr-")) should have size 1
        found(said.toString) shouldBe empty
      }
      // And with no LOCAL_DIRS, the session does not start.
      val alone = probed(Map("CONTAINER_ID" -> "c1"), "alone.log")
      withClue(alone.log) {
        alone.exit should not be 0
        alone.log should include("Yarn Local dirs can't be empty")
      }
    } finally LocalSparkSuite.deleteRecursively(dir)
  }

  Seq("SPARK_LOCAL_DIRS", "SPARK_EXECUTOR_DIRS").foreach { variable =>
    test(s"$variable of the environment is where the blocks go, whatever the session says") {
      val dir = Files.createTempDirectory("SparkLocalDiskContractSpec-")
      try {
        val said = Files.createDirectory(dir.resolve("said"))
        val environment = Files.createDirectory(dir.resolve("environment"))
        val ended = CommandProcess
          .start(
            Seq(dir.toString, said.toString, environment.toString),
            dir.resolve("probe.log"),
            main = SparkLocalDirsProbe.getClass.getName.stripSuffix("$"),
            environment = Map(variable -> environment.toString)
          )
          .await(2.minutes)
        withClue(ended.log) {
          ended.exit shouldBe 0
          val found = SparkLocalDirsProbe.read(ended.log)
          found(environment.toString).filter(_.startsWith("blockmgr-")) should have size 1
          found(said.toString) shouldBe empty
        }
      } finally LocalSparkSuite.deleteRecursively(dir)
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

  /** A session with `local` as its directory, and what `extra` adds. */
  def open(dir: Path, local: Path, extra: Map[String, String]): SparkSession = {
    val conf = LocalSparkSuite.baseConf(dir, "SparkLocalDiskContractSpec") ++
      Map("spark.local.dir" -> local.toString) ++ extra
    conf.foldLeft(SparkSession.builder()) { case (b, (k, v)) => b.config(k, v) }.getOrCreate()
  }

  /** Rows with a value that nothing else writes, each its own. */
  private def rows(spark: SparkSession): DataFrame =
    spark
      .range(0L, Rows.toLong)
      .select(col("id"), concat(lit(Canary), col("id").cast("string")).as("v"))

  /**
   * The rows kept as a run keeps those of a read, and a pass that shuffled them.
   *
   * @param kept the rows kept: their blocks are on the disk for as long as this is referred to
   * @param shuffle the RDD that ran the shuffle: the files of the shuffle are on the disk for as
   *   long as this is referred to, and a count of it reads them again
   * @param shuffledRows the rows that the pass gave
   */
  final case class Held(kept: DataFrame, shuffle: RDD[InternalRow], shuffledRows: Long)

  /** The rows kept as a run keeps those of a read, and a pass that shuffles them, both held. */
  def keptAndShuffled(spark: SparkSession): Held = {
    val kept = rows(spark).localCheckpoint(eager = true, StorageLevel.DISK_ONLY)
    // The RDD of the query, and not an action of the DataFrame: each action plans a shuffle of
    // its own, which nothing refers to once it has ended.
    val shuffle = kept.repartition(4, col("v")).queryExecution.toRdd
    Held(kept, shuffle, shuffle.count())
  }
}

/**
 * A process of its own, for what the environment of a process makes of its session: it opens a
 * session that names a directory, keeps rows and shuffles them, and prints what is in each of
 * the directories that it is given, while the session has them.
 */
object SparkLocalDirsProbe {

  private val Mark = "PROBE "

  /** `scratch said other…`: the session names `said`; each is listed, by name. */
  def main(arguments: Array[String]): Unit = {
    val directories = arguments.toSeq.map(java.nio.file.Paths.get(_))
    val spark = SparkLocalDiskContractSpec.open(directories.head, directories(1), Map.empty)
    try {
      val held = SparkLocalDiskContractSpec.keptAndShuffled(spark)
      directories.tail.foreach { directory =>
        val names = Using.resource(Files.list(directory)) {
          _.iterator().asScala.map(_.getFileName.toString).toVector
        }
        println(s"$Mark$directory ${names.mkString(",")}")
      }
      Reference.reachabilityFence(held)
    } finally spark.stop()
  }

  /** What the process printed: the names in each directory. */
  def read(printed: String): Map[String, Seq[String]] =
    printed.linesIterator
      .filter(_.startsWith(Mark))
      .map(_.stripPrefix(Mark).split(" ", 2))
      .map(parts => parts(0) -> parts.lift(1).toSeq.flatMap(_.split(",")).filter(_.nonEmpty))
      .toMap
}
