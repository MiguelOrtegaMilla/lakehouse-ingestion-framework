package lakehouse.ingestion.engine.files

import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import lakehouse.ingestion.core.config.FileConnectorConfig
import lakehouse.ingestion.core.config.FileConnectorConfig.Format
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.io.HadoopCodecStreams
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.SerializableConfiguration

/**
 * The codecs that a file of a source is in, and those that its source reads (ADR-0023, as built
 * in P12.5).
 *
 * A file says how it is decompressed, and neither its source nor the session that reads it
 * does: a file of Parquet by the codec of each of its columns, in its footer, and a file of
 * text by the ending of its name, which Spark finds a codec by. So whoever writes a file of a
 * landing zone chooses the library that is given its bytes, among those of the classpath
 * (`SparkFileCodecsContractSpec`). The engine reads a file in the codecs of a list, and a file
 * in another is one that cannot be read, before a byte of it is decompressed:
 *
 *  - '''a file of Parquet''' not compressed, or in snappy, gzip, zstd or `LZ4_RAW`: Parquet's own
 *    classes over snappy-java, by the two calls of it that no known flaw is in, and over
 *    zstd-jni; Hadoop's gzip, in Java; and aircompressor;
 *  - '''a file of text''' not compressed, or in gzip, bzip2 or deflate: Hadoop's own, in Java;
 *  - and those that the source admits (`connector.admit_codecs`): `lz4`, which is `LZ4` of
 *    Parquet and the ending `.lz4`, both lz4-java; and for a file of text `snappy`, which is
 *    Hadoop's codec, and not the one that reads a file of Parquet, and `zstd`, the endings
 *    `.zst` and `.zstd`: Hadoop's codec where its native library is, and where it is not, as
 *    here, the codec of Spark's own over zstd-jni.
 *
 * It is a list of what is read and not of what is refused: a codec that a later Parquet or
 * Hadoop brings is not read until it is looked at and added here.
 */
object FileCodecs {

  /** What a file with no codec is said to be in. */
  val Uncompressed = "uncompressed"

  /** The codecs that a file of Parquet is read in, by the names that Parquet gives them. */
  val OfParquet: Set[String] = Set(Uncompressed, "snappy", "gzip", "zstd", "lz4_raw")

  /** The codecs that a file of text is read in. */
  val OfText: Set[String] = Set(Uncompressed, "gzip", "bzip2", "deflate")

  /** The codecs of Hadoop that a file of text is found to be in, by the name of each here. */
  private val OfHadoop: Map[String, String] = Map(
    "org.apache.hadoop.io.compress.GzipCodec" -> "gzip",
    "org.apache.hadoop.io.compress.BZip2Codec" -> "bzip2",
    "org.apache.hadoop.io.compress.DeflateCodec" -> "deflate",
    "org.apache.hadoop.io.compress.DefaultCodec" -> "deflate",
    "org.apache.hadoop.io.compress.Lz4Codec" -> FileConnectorConfig.Codec.Lz4.name,
    "org.apache.hadoop.io.compress.SnappyCodec" -> FileConnectorConfig.Codec.Snappy.name,
    "org.apache.hadoop.io.compress.ZStandardCodec" -> FileConnectorConfig.Codec.Zstd.name
  )

  /**
   * The codecs that the files of a batch are read in: those of the format that the batch is
   * read as, and those that its source admits.
   *
   * @param format the format that the files are read as: that of the plan of their batch,
   *   which is read as it was planned (ADR-0024 §3), and not the one that the source says by
   *   then. Read by the format of now, a batch of Parquet in snappy would be refused once its
   *   source said CSV, and a file of text in snappy given to a decompressor once it said
   *   Parquet
   * @param admitted the codecs that the source admits, as it says now: what an operator lets
   *   a library decompress is said for the source, and is not of a plan
   */
  def read(format: Format, admitted: Set[FileConnectorConfig.Codec]): Set[String] =
    (if (format == Format.Parquet) OfParquet else OfText) ++ admitted.map(_.name)

  /**
   * The codec that a file of text is read in, as Spark's readers find it, asked of what they
   * find it with (`HadoopCodecStreams`): by the ending of its name among the codecs that the
   * session has, as Hadoop finds it, case aside; and where Hadoop knows none, by the two
   * endings that Spark adds, `.gzip` and `.zstd` (`SparkFileCodecsContractSpec`).
   *
   * Asked of Spark, and not written again here: a file that Spark decompresses and that this
   * took for one with no codec would be given to a library that its source does not admit, and
   * looked at as its bytes are, compressed (P12.8).
   *
   * @param location the file, as Spark is given it to read
   * @return its name here, or the class of a codec that has none
   */
  def ofText(hadoop: Configuration, location: String): String =
    HadoopCodecStreams
      .getDecompressionCodec(hadoop, new HadoopPath(location))
      .map(_.getClass.getName)
      .fold(Uncompressed)(name => OfHadoop.getOrElse(name, name))

  /**
   * The codecs of the columns of each file of Parquet, as its footer has them: one job, a task
   * for each file, as `ParquetFooters` reads their schemas. The footer alone is read, which no
   * codec is in. The footer of a file alone in its batch is read here, with no job: a job
   * costs some tens of milliseconds, which is a part of what a small batch takes (measured in
   * P12.5: 60 ms by a job and 10 ms here, beside 200 ms of the read of the file).
   *
   * @param locations each file, as Spark is given it to read
   * @return for each, in their order, the codecs of its columns; none for a file whose footer
   *   could not be read, which is given to nothing that decompresses it until it can
   *   (`FileSourceConnector`)
   */
  def ofParquet(spark: SparkSession, locations: Vector[String]): Vector[Option[Set[String]]] =
    if (locations.isEmpty) Vector.empty
    else if (locations.size == 1)
      Vector(codecsOf(locations.head, spark.sessionState.newHadoopConf()))
    else {
      val hadoop = new SerializableConfiguration(spark.sessionState.newHadoopConf())
      val found = spark.sparkContext
        .parallelize(locations.zipWithIndex, locations.size)
        .map { case (location, index) => index -> codecsOf(location, hadoop.value) }
        .collect()
        .toMap
      locations.indices.toVector.map(found)
    }

  private def codecsOf(location: String, hadoop: Configuration): Option[Set[String]] =
    try Some(ofParquetAlone(hadoop, location))
    catch { case NonFatal(_) => None }

  /**
   * The codecs of the columns of one file of Parquet, as its footer has them, read here: the
   * footer alone, which no codec is in.
   *
   * @throws Exception whatever its footer could not be read with: the file is not there or
   *   cannot be opened, or it does not end as a file of Parquet does
   */
  def ofParquetAlone(hadoop: Configuration, location: String): Set[String] = {
    val reader =
      ParquetFileReader.open(HadoopInputFile.fromPath(new HadoopPath(location), hadoop))
    try
      reader.getFooter.getBlocks.asScala
        .flatMap(_.getColumns.asScala.map(_.getCodec.name().toLowerCase(Locale.ROOT)))
        .toSet
    finally reader.close()
  }

  /**
   * Why a file is not read, if it is in a codec that its source does not read.
   *
   * @param in the codecs that the file is in
   * @param read those that its source reads (`read`)
   */
  def refused(in: Set[String], read: Set[String]): Option[String] = {
    val not = (in -- read).toSeq.sorted
    Option.when(not.nonEmpty)(
      s"is in ${not.mkString(" and ")}, which its source does not read a file in"
    )
  }

  /**
   * What there is to do about files in codecs that their source does not read, besides what
   * the policy of the source says: to admit those that a source of the format may admit.
   *
   * @param not the codecs that the files were found in and are not read
   */
  def toDo(format: Format, not: Set[String]): String = {
    val toAdmit = FileConnectorConfig.Codec.toAdmit(format).map(_.name).filter(not.contains).sorted
    val never = (not -- toAdmit).toSeq.sorted
    val admit = Option.when(toAdmit.nonEmpty)(
      s"A file in ${toAdmit.mkString(" or ")} is decompressed by a library that has known " +
        "flaws in what it does with a file that is not well formed " +
        "(docs/security/dependency-triage.md), and a file says which codec it is in. Where " +
        "whoever writes the files of the source is trusted with that, the source admits it " +
        s"(connector.${lakehouse.ingestion.core.config.FileConnector.AdmitCodecs}: " +
        s"[${toAdmit.mkString(", ")}])"
    )
    val no = Option.when(never.nonEmpty)(
      s"No source admits ${never.mkString(" or ")}: such a file is to be written again in " +
        s"a codec that a file of ${format.name} is read in"
    )
    (admit.toSeq ++ no).mkString(". ")
  }
}
