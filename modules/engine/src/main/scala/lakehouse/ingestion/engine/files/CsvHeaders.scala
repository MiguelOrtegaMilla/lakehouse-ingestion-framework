package lakehouse.ingestion.engine.files

import scala.util.control.NonFatal

import com.univocity.parsers.csv.CsvParser
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.csv.CSVOptions
import org.apache.spark.sql.execution.datasources.CodecStreams
import org.apache.spark.sql.execution.datasources.csv.CSVUtils
import org.apache.spark.util.SerializableConfiguration

/**
 * The header of each file of CSV of a batch, as Spark's reader of CSV takes it (ADR-0025 §7):
 * the first record of the file, read as Spark's reader reads values over several lines, which a
 * read of files always does (`MultiLineCSVDataSource`): its parser, made of the options of the
 * read, begins on the stream of the file, with the codec of the ending of its name, in the
 * encoding of the dialect, and is asked for one record (`UnivocityParser.tokenizeStream`, which
 * is Spark's own to call); and the names that Spark makes
 * of it (`CSVUtils.makeSafeHeader`), a name twice or an empty one under a name of its making.
 *
 * '''One job, a task for each file''', as `FileBytes` looks at the bytes of each: a batch may
 * have many files, and a job for each would cost a job for each. What the read does with the
 * headers, files grouped by the one that each has and each group read by Spark with its own
 * header checked (`enforceSchema` off), keeps a file whose header was not found as Spark finds
 * it from being read under another's: the read of its group refuses it.
 *
 * Internal parts of Spark, as `JsonLines` takes Spark's parser of JSON: `FileSourceConnectorSpec`
 * holds what is found here to what Spark's reader takes as the header of a file, for each dialect
 * and encoding that a source may say.
 */
object CsvHeaders {

  /**
   * The header of a file, and whether a record follows it: one that the read gives as a row, or
   * sets apart. Asked of the parser as Spark's reader goes on after a header, blank lines passed
   * over as it passes them. A record that the parser cannot take here is a record all the same:
   * the read of the group reads it, and says what it cannot read of it, as it did without this.
   */
  final case class Found(header: Vector[String], records: Boolean)

  /**
   * @param locations each file, as Spark is given it to read
   * @param options the options of Spark's reader of CSV that the batch is read with
   * @return the header of each, and whether a record follows it, in their order; none, for a
   *   file that has no record
   */
  def of(
      spark: SparkSession,
      locations: Vector[String],
      options: Map[String, String]
  ): Vector[Option[Found]] =
    if (locations.isEmpty) Vector.empty
    else {
      val hadoop = new SerializableConfiguration(spark.sessionState.newHadoopConf())
      val found = spark.sparkContext
        .parallelize(locations.zipWithIndex, locations.size)
        .map { case (location, index) => index -> headerOf(location, options, hadoop.value) }
        .collect()
        .toMap
      locations.indices.toVector.map(found)
    }

  /** The names that Spark's reader gives the columns of a header, as it gives them to a batch. */
  def names(
      spark: SparkSession,
      header: Vector[String],
      options: Map[String, String]
  ): Vector[String] =
    CSVUtils
      .makeSafeHeader(
        header.toArray,
        spark.sessionState.conf.caseSensitiveAnalysis,
        new CSVOptions(ofTheParser(options), false, spark.sessionState.conf.sessionLocalTimeZone)
      )
      .toVector

  private def headerOf(
      location: String,
      options: Map[String, String],
      hadoop: Configuration
  ): Option[Found] = {
    val settings = new CSVOptions(ofTheParser(options), false, "UTC").asParserSettings
    // So much of a file at a time: its header is found without the rest of it being read.
    settings.setInputBufferSize(FileBytes.BufferSize)
    val in = CodecStreams.createInputStream(hadoop, new HadoopPath(location))
    val parser = new CsvParser(settings)
    try {
      parser.beginParsing(in, options.getOrElse("encoding", "UTF-8"))
      Option(parser.parseNext()).map { header =>
        val records =
          try parser.parseNext() != null
          catch { case NonFatal(_) => true }
        Found(header.toVector, records)
      }
    } finally {
      parser.stopParsing()
      in.close()
    }
  }

  /**
   * The options that the parser is made of: all but the encoding, which Spark gives the parser
   * apart, as the stream is begun (`UnivocityParser.tokenizeStream`). Spark checks an encoding by
   * the configuration of the session, which a task has not: an encoding of the JDK that Spark's
   * own list does not have, as windows-1252, is read by every session of the engine
   * (`Profile.EngineSpark.JavaCharsets`), and would be refused here.
   */
  private def ofTheParser(options: Map[String, String]): Map[String, String] =
    options.filterNot { case (key, _) => key.equalsIgnoreCase("encoding") }
}
