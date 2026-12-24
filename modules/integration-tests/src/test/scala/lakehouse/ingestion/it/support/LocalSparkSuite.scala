package lakehouse.ingestion.it.support

import java.nio.file.{Files, NoSuchFileException, Path}
import java.util.Comparator

import scala.util.Using

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.{BeforeAndAfterAll, Suite}

/**
 * One local `SparkSession` with Delta for the whole suite, in its own scratch directory.
 *
 * The session is created in `beforeAll` and stopped in `afterAll`, so each suite can bring its own
 * configuration (P2a suites set `spark.delta.logStore.<scheme>.impl`). A JVM can hold only one
 * `SparkContext`, so suites run one after another in the forked test JVM (sbt's default).
 *
 * Needs the module options of `project/SparkTestJvm.scala` on the JVM command line.
 */
trait LocalSparkSuite extends BeforeAndAfterAll { self: Suite =>

  private var session: Option[SparkSession] = None
  private var scratch: Option[Path] = None

  /** Extra or overriding Spark settings for this suite. */
  protected def sparkConf: Map[String, String] = Map.empty

  final protected def spark: SparkSession =
    session.getOrElse(throw new IllegalStateException("SparkSession used outside the suite"))

  /** A directory private to this suite, deleted after it. Tables live under it. */
  final protected def workDir: Path =
    scratch.getOrElse(throw new IllegalStateException("workDir used outside the suite"))

  /** A fresh table location under `workDir`, as a `file://` URI string. */
  final protected def tablePath(name: String): String =
    workDir.resolve("tables").resolve(name).toUri.toString

  override def beforeAll(): Unit = {
    super.beforeAll()
    val dir = Files.createTempDirectory(s"${suiteName}-")
    scratch = Some(dir)
    val conf = LocalSparkSuite.baseConf(dir, appName = suiteName) ++ sparkConf
    session = Some(
      conf.foldLeft(SparkSession.builder()) { case (b, (k, v)) => b.config(k, v) }.getOrCreate()
    )
  }

  override def afterAll(): Unit =
    try {
      session.foreach(_.stop())
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      // DeltaLog instances are cached per JVM and keep the LogStore of the session that created
      // them; the next suite may configure a different one.
      DeltaLog.clearCache()
      scratch.foreach(LocalSparkSuite.deleteRecursively)
    } finally {
      session = None
      scratch = None
      super.afterAll()
    }
}

object LocalSparkSuite {

  /**
   * Small, deterministic, local: two cores, two shuffle partitions, no UI, UTC, loopback only,
   * and the warehouse inside the suite's scratch directory. Spark's own
   * scratch space (`spark.local.dir`) stays in `java.io.tmpdir`; Spark deletes it on `stop()`.
   *
   * `snapshotPartitions` is the number of partitions Delta uses to rebuild a table's state from
   * its log, which every commit with a `txnAppId` needs. The default, 50, is sized for large
   * logs: on a test table it is 50 near-empty tasks per commit (measured in P1.4: 8 s instead
   * of about 1 s per commit on `local[1]`). It changes how the state is computed, not the commit
   * protocol.
   */
  def baseConf(dir: Path, appName: String): Map[String, String] = Map(
    "spark.master" -> "local[2]",
    "spark.app.name" -> appName,
    "spark.ui.enabled" -> "false",
    "spark.sql.shuffle.partitions" -> "2",
    "spark.default.parallelism" -> "2",
    "spark.databricks.delta.snapshotPartitions" -> "2",
    "spark.sql.session.timeZone" -> "UTC",
    "spark.driver.host" -> "127.0.0.1",
    "spark.driver.bindAddress" -> "127.0.0.1",
    "spark.sql.extensions" -> "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog" -> "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    // As every session of a run has it (RunSession.engine): windows-1252 is read so (ADR-0024).
    "spark.sql.legacy.javaCharsets" -> "true",
    // And the checksums of Delta without the files of their table, which Delta logs.
    "spark.databricks.delta.allFilesInCrc.enabled" -> "false",
    // And what a batch keeps of a read, on the local disk of Spark, compressed.
    "spark.rdd.compress" -> "true",
    // And what a VACUUM is about to delete, said in the log of its table first.
    "spark.databricks.delta.vacuum.logging.enabled" -> "true",
    "spark.sql.warehouse.dir" -> dir.resolve("warehouse").toString
  )

  /**
   * The bytes of a file under the local directories of a session that is open, or none if the
   * file went after it was listed.
   *
   * Spark deletes the files of a shuffle when the JVM collects what referred to it, which for
   * the shuffle of a query that has ended is at any moment: a listing of those directories
   * names files that may not be there to read (measured on Spark 4.1: the shuffle of a query
   * went with the first collection after the query that followed it).
   */
  def bytesIfThere(file: Path): Option[Array[Byte]] =
    try Some(Files.readAllBytes(file))
    catch { case _: NoSuchFileException => None }

  def deleteRecursively(root: Path): Unit =
    if (Files.exists(root))
      Using.resource(Files.walk(root)) {
        _.sorted(Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
      }
}
