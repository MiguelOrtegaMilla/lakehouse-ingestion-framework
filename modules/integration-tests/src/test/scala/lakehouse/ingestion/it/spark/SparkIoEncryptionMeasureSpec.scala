package lakehouse.ingestion.it.spark

import java.nio.file.{Files, NoSuchFileException, Path}

import lakehouse.ingestion.it.support.{LocalSparkSuite, StressTest}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, concat, expr, lit, sha2}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: what `spark.io.encryption.enabled` costs a batch in
 * what Spark does on the local disks of its process, which is where the setting is (discovery
 * §20; the threat model, P12.5). No code of the engine is in it: the work is written here as a
 * run makes it.
 *
 * '''The work''' of a case is what a batch does with the rows of a read. They are kept apart
 * from their source, on disk alone and compressed (`Dataset.localCheckpoint`, with
 * `StorageLevel.DISK_ONLY` and `spark.rdd.compress`), which writes every row to a block; and a
 * pass over what was kept shuffles every row by its key, whole, which reads the blocks, writes
 * the shuffle and reads it. A row is some 250 bytes of nine columns, most of it text that does
 * not compress, so that what is encrypted is not made small first: a row of a source compresses
 * better, and costs less.
 *
 * '''The settings''' are of a context of Spark, so each run of the work is a session of its own,
 * with a directory of its own, in one JVM: one with the setting off, one with it on, and a third
 * with it off again, which is the measure of the noise. A difference between the two that are
 * alike is what the machine does by itself, and one between off and on that is no greater says
 * nothing. The three are run in turn, in an order that turns with each round, after a round that
 * is not counted. '''The start''' of a session is timed apart, with its first job: what the
 * setting costs a batch of a few rows whatever it does, if anything.
 *
 * What it says is printed, each line starting with `MEASURE`. '''Its numbers are of this
 * machine, with a local disk and `local[2]`''', and nothing else running on it: what they say is
 * the share of the setting in the work of Spark of a batch here. What they do not say is the
 * cost on a cluster, where the same setting has the blocks that cross the network encrypted too,
 * nor on a disk that is slower than the cipher (E1, E3).
 *
 * '''No case is run unless it is asked for''' (`MEASURE_CASES=1k,1M`, or `all`), as in
 * `DeltaBoundedReadMeasureSpec`: `sbt stress` with nothing asked runs none.
 */
final class SparkIoEncryptionMeasureSpec extends AnyFunSuite with Matchers {

  import SparkIoEncryptionMeasureSpec._

  for {
    (tag, rows) <- Seq(("1k", 1000L), ("1M", 1000000L), ("5M", 5000000L))
    if Asked("all") || Asked(tag)
  } test(s"$tag, a batch of $rows rows kept on disk and shuffled", StressTest) {
    // A round that is not counted, and then those that are, the order turned at each.
    val rounds = (0 to Repeats).map { round =>
      val order = Settings.indices.map(i => (i + round) % Settings.size)
      order.map(setting => setting -> once(Settings(setting)._2, rows)).toMap
    }.tail

    def of(setting: Int, part: Timed => Double): Seq[Double] =
      rounds.map(round => part(round(setting))).sorted
    def median(values: Seq[Double]): Double = values(values.size / 2)
    def said(values: Seq[Double]): String =
      f"${median(values)}%.0f ms (${values.head}%.0f to ${values.last}%.0f)"
    def beside(values: Seq[Double], base: Seq[Double]): String =
      f"${100.0 * (median(values) - median(base)) / median(base)}%+.1f%%"

    Seq[(String, Timed => Double)](
      "the work, kept and shuffled" -> (timed => timed.kept + timed.shuffled),
      "kept on disk" -> (_.kept),
      "shuffled from what was kept" -> (_.shuffled),
      "the start of the session, with its first job" -> (_.start)
    ).foreach { case (what, part) =>
      val (off, on, again) = (of(Off, part), of(On, part), of(OffAgain, part))
      println(
        s"MEASURE $tag, $what: off ${said(off)}; on ${said(on)}, ${beside(on, off)}; " +
          s"off again ${said(again)}, ${beside(again, off)}"
      )
    }
    println(
      f"MEASURE $tag: ${rounds.head(Off).bytes / 1e6}%.1f MB on the local disk with it off, " +
        f"${rounds.head(On).bytes / 1e6}%.1f MB with it on; $Repeats rounds after one not counted"
    )
  }

  /** The work, once, in a session of its own with `extra`, and how long each part of it took. */
  private def once(extra: Map[String, String], rows: Long): Timed = {
    val dir = Files.createTempDirectory("SparkIoEncryptionMeasureSpec-")
    val local = Files.createDirectory(dir.resolve("local"))
    val conf = LocalSparkSuite.baseConf(dir, "SparkIoEncryptionMeasureSpec") ++
      Map("spark.local.dir" -> local.toString) ++ extra
    val started = System.nanoTime()
    val spark =
      conf.foldLeft(SparkSession.builder()) { case (b, (k, v)) => b.config(k, v) }.getOrCreate()
    try {
      spark.range(0L, 10L).localCheckpoint(eager = true, StorageLevel.DISK_ONLY).count(): Unit
      val start = millisSince(started)

      val keeping = System.nanoTime()
      val kept = source(spark, rows).localCheckpoint(eager = true, StorageLevel.DISK_ONLY)
      val keptIn = millisSince(keeping)

      val shuffling = System.nanoTime()
      // Every column of every row through the shuffle: a count alone would shuffle none.
      kept.repartition(Partitions, col("key")).rdd.foreachPartition(_.foreach(_ => ()))
      val shuffledIn = millisSince(shuffling)

      Timed(start, keptIn, shuffledIn, bytesUnder(local))
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      DeltaLog.clearCache()
      LocalSparkSuite.deleteRecursively(dir)
    }
  }
}

object SparkIoEncryptionMeasureSpec {

  /** The cases that the environment asks for: none, where it names none. */
  private val Asked: Set[String] =
    sys.env.get("MEASURE_CASES").toSeq.flatMap(_.split(',')).map(_.trim).filter(_.nonEmpty).toSet

  private val Repeats = 5

  /** The partitions of the shuffle: those of a pass of Silver over a batch, in the tests. */
  private val Partitions = 4

  private val Encrypted = "spark.io.encryption.enabled"

  /** The setting off, on, and off again: the third says what two runs that are alike differ by. */
  private val Settings: Vector[(String, Map[String, String])] = Vector(
    "off" -> Map(Encrypted -> "false"),
    "on" -> Map(Encrypted -> "true"),
    "off again" -> Map(Encrypted -> "false")
  )
  private val Off = 0
  private val On = 1
  private val OffAgain = 2

  /**
   * @param start the start of the session and its first job, in milliseconds
   * @param kept the rows kept on disk
   * @param shuffled the pass that shuffles what was kept
   * @param bytes what the session had on its local disk after them
   */
  final private case class Timed(start: Double, kept: Double, shuffled: Double, bytes: Long)

  private def millisSince(nanos: Long): Double = (System.nanoTime() - nanos) / 1e6

  /** Rows as a source of orders has them: a key, a few values, and text that does not compress. */
  private def source(spark: SparkSession, rows: Long): DataFrame =
    spark
      .range(0L, rows)
      .select(
        col("id"),
        concat(lit("C-"), col("id").cast("string")).as("key"),
        sha2(col("id").cast("string"), 256).as("name"),
        expr("CAST(id % 9973 AS DOUBLE) / 100").as("amount"),
        expr("CAST(id % 5 AS INT)").as("status"),
        expr("timestamp_seconds(1767225600 + id)").as("updated_at"),
        sha2(concat(lit("note-"), col("id").cast("string")), 256).as("note"),
        expr("id % 2 = 0").as("paid"),
        expr("CAST(id % 97 AS INT)").as("lines")
      )

  private def bytesUnder(directory: Path): Long = {
    val all = Files.walk(directory)
    // The shuffle of a query that ended may go while this adds up: it is no longer there.
    try
      all
        .filter(Files.isRegularFile(_))
        .mapToLong { file =>
          try Files.size(file)
          catch { case _: NoSuchFileException => 0L }
        }
        .sum()
    finally all.close()
  }
}
