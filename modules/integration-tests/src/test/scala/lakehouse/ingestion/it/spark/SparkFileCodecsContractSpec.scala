package lakehouse.ingestion.it.spark

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import lakehouse.ingestion.it.support.LocalSparkSuite
import net.jpountz.lz4.LZ4Factory
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.hadoop.io.compress.CompressionCodecFactory
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Which library decompresses a file that Spark 4.1 reads, with Parquet 1.16 and Hadoop 3.4
 * under it: the facts that the register of dependencies stands on for a file that the project
 * did not write (`docs/security/dependency-triage.md`, T-06 and T-07).
 *
 * A file says how it is decompressed, and the session that reads it does not: a file of
 * Parquet by the codec of each of its columns, in its footer, and a file of text by the ending
 * of its name. So whoever writes a file of a landing zone chooses the code that reads it, among
 * what the classpath has:
 *
 *  - '''Parquet''': snappy and zstd by classes of Parquet's own (over `snappy-java` and
 *    `zstd-jni`), `LZ4_RAW` by aircompressor, gzip by Hadoop's codec, and `LZ4` by Hadoop's
 *    codec too, which decompresses with `lz4-java`. Brotli and LZO name classes that the
 *    classpath does not have.
 *  - '''Text''' (CSV, JSON): by Hadoop's codecs, found by the ending of the name: `.gz`,
 *    `.bz2`, `.deflate`, `.lz4` (`lz4-java`), `.snappy` (`snappy-java`) and `.zst`.
 *
 * The reads are Spark's own, and no code of the engine is in them: characterisation tests, for
 * an upgrade of Spark, of Parquet or of Hadoop to fail here with the assumption that it breaks
 * (ADR-0014, upgrade procedure).
 */
final class SparkFileCodecsContractSpec extends AnyFunSuite with Matchers with LocalSparkSuite {

  private def hadoop = spark.sparkContext.hadoopConfiguration

  /** The codecs of the columns of the files of Parquet of a directory. */
  private def codecsOf(directory: Path): Set[CompressionCodecName] =
    Using
      .resource(Files.list(directory)) { all =>
        all.iterator().asScala.filter(_.getFileName.toString.endsWith(".parquet")).toVector
      }
      .flatMap { file =>
        val in = HadoopInputFile.fromPath(new HadoopPath(file.toUri), hadoop)
        Using.resource(ParquetFileReader.open(in)) { reader =>
          reader.getFooter.getBlocks.asScala.flatMap(_.getColumns.asScala.map(_.getCodec)).toVector
        }
      }
      .toSet

  private def onTheClasspath(name: String): Boolean = Try(Class.forName(name)).isSuccess

  test("each codec of Parquet names the class that decompresses it, and two are not there") {
    val classes = CompressionCodecName
      .values()
      .toSeq
      .map { codec =>
        codec -> Option(codec.getHadoopCompressionCodecClassName)
      }
      .toMap
    classes shouldBe Map(
      CompressionCodecName.UNCOMPRESSED -> None,
      CompressionCodecName.SNAPPY -> Some("org.apache.parquet.hadoop.codec.SnappyCodec"),
      CompressionCodecName.GZIP -> Some("org.apache.hadoop.io.compress.GzipCodec"),
      CompressionCodecName.LZO -> Some("com.hadoop.compression.lzo.LzoCodec"),
      CompressionCodecName.BROTLI -> Some("org.apache.hadoop.io.compress.BrotliCodec"),
      CompressionCodecName.LZ4 -> Some("org.apache.hadoop.io.compress.Lz4Codec"),
      CompressionCodecName.ZSTD -> Some("org.apache.parquet.hadoop.codec.ZstandardCodec"),
      CompressionCodecName.LZ4_RAW -> Some("org.apache.parquet.hadoop.codec.Lz4RawCodec")
    )
    classes.collect { case (codec, Some(name)) if !onTheClasspath(name) => codec }.toSet shouldBe
      Set(CompressionCodecName.LZO, CompressionCodecName.BROTLI)
  }

  test("a file of Parquet is read by the codec that it says, whatever the session says") {
    val written = Seq(
      "snappy" -> CompressionCodecName.SNAPPY,
      "lz4" -> CompressionCodecName.LZ4,
      "lz4_raw" -> CompressionCodecName.LZ4_RAW,
      "zstd" -> CompressionCodecName.ZSTD,
      "gzip" -> CompressionCodecName.GZIP,
      "none" -> CompressionCodecName.UNCOMPRESSED
    )
    val rows = (0 until 500).map(i => s"value-$i")
    written.foreach { case (option, codec) =>
      val directory = workDir.resolve(s"parquet-$option")
      spark
        .createDataFrame(rows.map(Tuple1(_)))
        .toDF("v")
        .coalesce(1)
        .write
        .option("compression", option)
        .parquet(directory.toUri.toString)
      withClue(option)(codecsOf(directory) shouldBe Set(codec))
    }
    // Read by a session that would write with another codec: the file's is the one that counts.
    spark.conf.set("spark.sql.parquet.compression.codec", "gzip")
    try
      written.foreach { case (option, _) =>
        val read = spark.read.parquet(workDir.resolve(s"parquet-$option").toUri.toString)
        withClue(option)(read.collect().map(_.getString(0)).toSet shouldBe rows.toSet)
      }
    finally spark.conf.unset("spark.sql.parquet.compression.codec")
  }

  test("the lz4 that Hadoop's codec decompresses with is lz4-java's, the native one here") {
    // Hadoop's Lz4Decompressor asks for `LZ4Factory.fastestInstance().safeDecompressor()`.
    LZ4Factory.fastestInstance().toString shouldBe "LZ4Factory:JNI"
  }

  test("a file of text is decompressed by the ending of its name, by Hadoop's codecs") {
    val codecs = new CompressionCodecFactory(hadoop)
    def of(name: String): Option[String] =
      Option(codecs.getCodec(new HadoopPath(s"file:/landing/$name"))).map(_.getClass.getName)
    of("orders.csv") shouldBe None
    of("orders.json") shouldBe None
    of("orders.csv.gz") shouldBe Some("org.apache.hadoop.io.compress.GzipCodec")
    of("orders.csv.bz2") shouldBe Some("org.apache.hadoop.io.compress.BZip2Codec")
    of("orders.csv.deflate") shouldBe Some("org.apache.hadoop.io.compress.DeflateCodec")
    of("orders.csv.lz4") shouldBe Some("org.apache.hadoop.io.compress.Lz4Codec")
    of("orders.csv.snappy") shouldBe Some("org.apache.hadoop.io.compress.SnappyCodec")
    of("orders.csv.zst") shouldBe Some("org.apache.hadoop.io.compress.ZStandardCodec")
    // By the last ending alone, and by nothing that the file holds.
    of("orders.lz4.csv") shouldBe None
  }

  test("Spark reads a file of text in lz4 and in snappy, as it reads one in gzip") {
    val codecs = new CompressionCodecFactory(hadoop)
    val lines = (0 until 200).map(i => s"""{"id":$i,"v":"value-$i"}""")
    Seq("gz", "lz4", "snappy").foreach { ending =>
      val file = workDir.resolve(s"lines.json.$ending")
      val codec = codecs.getCodec(new HadoopPath(file.toUri))
      Using.resource(codec.createOutputStream(Files.newOutputStream(file))) { out =>
        out.write(lines.mkString("", "\n", "\n").getBytes(UTF_8))
      }
      val read = spark.read.text(file.toUri.toString).collect().map(_.getString(0)).toSeq
      withClue(ending)(read shouldBe lines)
    }
  }
}
