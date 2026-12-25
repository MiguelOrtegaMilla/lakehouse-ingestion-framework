package lakehouse.ingestion.it.delta

import java.io.FileNotFoundException
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.engine.delta.LoggedSchema
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, lit}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The columns of a table as its log says them, read with no session (`LoggedSchema`), against
 * what Delta says of the same table: from a commit, from a later commit that changed them,
 * from a checkpoint whole and in parts, and from a log whose commits before a checkpoint were
 * cleaned up. And what it says of a log that it cannot read.
 */
final class LoggedSchemaSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with LocalSparkSuite {

  private def directory(path: String): Path = Paths.get(URI.create(path))

  private def logFiles(path: String): Seq[Path] =
    Using.resource(Files.list(directory(path).resolve("_delta_log")))(_.iterator().asScala.toList)

  /** The files of the checkpoints of a table, without those of their checksums. */
  private def checkpointsOf(path: String): Seq[String] =
    logFiles(path)
      .map(_.getFileName.toString)
      .filter(_.matches("""\d{20}\.checkpoint.*\.parquet"""))

  private def append(path: String, from: Long, more: (String, String)*): Unit = {
    val rows = more.foldLeft(spark.range(from, from + 1).select(col("id"), lit("x").as("text"))) {
      case (rows, (name, value)) => rows.withColumn(name, lit(value))
    }
    rows.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
  }

  private def read(path: String): Either[String, Seq[String]] =
    LoggedSchema.columns(new HadoopPath(path), spark.sessionState.newHadoopConf())

  /** What Delta says the columns of the table are, at its last version. */
  private def ofDelta(path: String): Seq[String] =
    DeltaLog.forTable(spark, path).update().schema.fieldNames.toSeq

  test("the columns of a table are those of its last commit that says them, in their order") {
    val path = tablePath("commits")
    append(path, 0L)
    read(path).value shouldBe Seq("id", "text")

    // Commits that say no schema, and then one that adds a column.
    append(path, 1L)
    append(path, 2L, "added" -> "y")
    append(path, 3L, "added" -> "y")

    read(path).value shouldBe Seq("id", "text", "added")
    read(path).value shouldBe ofDelta(path)
  }

  test("past a checkpoint, the columns are those of the checkpoint, or of a commit after it") {
    val path = tablePath("checkpointed")
    (0L to 11L).foreach(append(path, _))
    checkpointsOf(path) shouldBe Seq("00000000000000000010.checkpoint.parquet")

    read(path).value shouldBe Seq("id", "text")

    // The commits up to the checkpoint go, as the cleanup of the log takes them after a time:
    // the checkpoint is then the one place that says the schema.
    logFiles(path)
      .filter(_.getFileName.toString.matches("""\d{20}\.(json|crc)"""))
      .filter(_.getFileName.toString.take(20).toLong <= 10L)
      .foreach(Files.delete)
    read(path).value shouldBe Seq("id", "text")
    read(path).value shouldBe ofDelta(path)

    // A commit after the checkpoint that changes the columns is the one that says them.
    append(path, 12L, "added" -> "y")
    read(path).value shouldBe Seq("id", "text", "added")
    read(path).value shouldBe ofDelta(path)
  }

  test("a checkpoint in several files is read in whichever has the schema") {
    val path = tablePath("in-parts")
    spark.conf.set("spark.databricks.delta.checkpoint.partSize", "2")
    try {
      (0L to 9L).foreach(append(path, _))
      DeltaLog.forTable(spark, path).checkpoint()
    } finally spark.conf.unset("spark.databricks.delta.checkpoint.partSize")
    checkpointsOf(path).size should be > 1
    logFiles(path)
      .filter(_.getFileName.toString.matches("""\d{20}\.(json|crc)"""))
      .foreach(Files.delete)

    read(path).value shouldBe Seq("id", "text")
  }

  test("a log that it cannot read is said to be one, and a table without a log is none") {
    val path = tablePath("unread")
    (0L to 10L).foreach(append(path, _))
    logFiles(path)
      .filter(_.getFileName.toString.matches("""\d{20}\.(json|crc)"""))
      .foreach(Files.delete)
    val checkpoint = directory(path).resolve("_delta_log/00000000000000000010.checkpoint.parquet")
    Files.write(checkpoint, "no parquet".getBytes(UTF_8))

    read(path).left.value should startWith(
      "the checkpoint of its log at version 10 could not be read"
    )

    // No checkpoint, and no commit that says the schema.
    Files.delete(checkpoint)
    Files.write(
      directory(path).resolve("_delta_log/00000000000000000011.json"),
      """{"commitInfo":{"operation":"WRITE"}}""".getBytes(UTF_8)
    )
    read(path).left.value shouldBe "its log says its schema in no commit, and has no checkpoint"

    // A commit whose schema is no schema.
    Files.write(
      directory(path).resolve("_delta_log/00000000000000000012.json"),
      """{"metaData":{"id":"x","schemaString":"{not a schema"}}""".getBytes(UTF_8)
    )
    read(path).left.value should startWith("its log says a schema that could not be read")

    a[FileNotFoundException] shouldBe thrownBy(read(tablePath("never-made")))
  }
}
