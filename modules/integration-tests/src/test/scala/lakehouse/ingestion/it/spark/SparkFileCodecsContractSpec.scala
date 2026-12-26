package lakehouse.ingestion.it.spark

import java.io.{ByteArrayInputStream, DataInputStream, OutputStream, PrintWriter, StringWriter}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.zip.GZIPOutputStream

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import com.github.luben.zstd.ZstdOutputStream
import lakehouse.ingestion.it.support.LocalSparkSuite
import net.jpountz.lz4.LZ4Factory
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.hadoop.io.compress.CompressionCodecFactory
import org.apache.parquet.format.{Util => ParquetFormat}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.io.{HadoopCodecStreams, ZStdCompressionCodec}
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
 *    classpath does not have. Which library is given a page is read from where a page that
 *    is of no codec fails: `LZ4_RAW` never reaches `lz4-java`.
 *  - '''Text''' (CSV, JSON): by Hadoop's codecs, found by the ending of the name: `.gz`,
 *    `.bz2` and `.deflate`, Hadoop's own in Java, over the JDK; `.lz4` (`lz4-java`) and
 *    `.snappy` (`snappy-java`); and `.zst`, which needs Hadoop's native library, not here.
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

  /** What a failure says, with every frame of each of its causes. */
  private def trace(failure: Throwable): String = {
    val said = new StringWriter
    failure.printStackTrace(new PrintWriter(said))
    said.toString
  }

  /** The one file of Parquet of a directory that Spark wrote in one task. */
  private def fileOf(directory: Path): Path =
    Using.resource(Files.list(directory)) { all =>
      all.iterator().asScala.filter(_.getFileName.toString.endsWith(".parquet")).toVector.head
    }

  /**
   * Writes over what the first page of the first column of a file of Parquet holds, after the
   * header of the page, which stays: bytes that are of no codec, for its codec to be given.
   * The checksum that Hadoop keeps beside a local file goes, or it would refuse the file first.
   */
  private def firstPageBroken(file: Path): Unit = {
    val start = Using.resource(
      ParquetFileReader.open(HadoopInputFile.fromPath(new HadoopPath(file.toUri), hadoop))
    )(_.getFooter.getBlocks.get(0).getColumns.get(0).getStartingPos.toInt)
    val bytes = Files.readAllBytes(file)
    val from = new ByteArrayInputStream(bytes, start, bytes.length - start)
    val header = ParquetFormat.readPageHeader(from)
    val held = bytes.length - from.available()
    java.util.Arrays.fill(bytes, held, held + header.getCompressed_page_size, 0xff.toByte)
    Files.write(file, bytes)
    Files.deleteIfExists(file.resolveSibling(s".${file.getFileName}.crc")): Unit
  }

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

  test(
    "a page that is not of its codec fails in the library of the codec: snappy-java, zstd-jni, " +
      "aircompressor for LZ4_RAW, Hadoop's own for gzip, and lz4-java for none of them"
  ) {
    val libraries = Seq(
      "snappy" -> "org.xerial.snappy.",
      "zstd" -> "com.github.luben.zstd.",
      "lz4_raw" -> "io.airlift.compress.lz4.",
      // Hadoop's, in Java, which reads the header itself and inflates with the JDK's Inflater.
      "gzip" -> "org.apache.hadoop.io.compress.zlib.BuiltInGzipDecompressor."
    )
    val rows = (0 until 500).map(i => s"value-$i")
    libraries.foreach { case (option, library) =>
      val directory = workDir.resolve(s"broken-$option")
      spark
        .createDataFrame(rows.map(Tuple1(_)))
        .toDF("v")
        .coalesce(1)
        .write
        .option("compression", option)
        .parquet(directory.toUri.toString)
      firstPageBroken(fileOf(directory))

      val failure = intercept[Exception](spark.read.parquet(directory.toUri.toString).collect())
      withClue(s"$option: ${trace(failure)}") {
        trace(failure) should include(s"at $library")
        trace(failure) should not include "net.jpountz"
      }
    }
  }

  test("Parquet's snappy asks two things of snappy-java: a buffer into a buffer, and its length") {
    // What the flaws of snappy-java up to 1.1.10.8 that a read may reach are in is none of the
    // two: the methods over arrays of a type, `uncompress(byte[])` and its streams, and
    // `arrayCopy` and the raw ones (GHSA-gwq9-9ffj-mvrv, GHSA-q233-g92q-qxp6,
    // GHSA-xqrx-qh46-34m7).
    val decompressor = Class.forName("org.apache.parquet.hadoop.codec.SnappyDecompressor")
    val ofSnappy = (SparkFileCodecsContractSpec.calls(decompressor) ++
      SparkFileCodecsContractSpec.calls(decompressor.getSuperclass))
      .filter(_._1.startsWith("org.xerial.snappy."))
    ofSnappy shouldBe Set(
      ("org.xerial.snappy.Snappy", "uncompress", "(Ljava/nio/ByteBuffer;Ljava/nio/ByteBuffer;)I"),
      ("org.xerial.snappy.Snappy", "uncompressedLength", "(Ljava/nio/ByteBuffer;)I")
    )
  }

  test(
    "Parquet's two compressors of snappy ask two things of snappy-java: how large a destination " +
      "is to be, and a buffer into a buffer"
  ) {
    // What a write asks of the library: `compress(ByteBuffer, ByteBuffer)`, which up to 1.1.10.8
    // writes past the end of a destination that is too small (GHSA-pm27-vjq7-f5fv), and the length
    // that the library says a destination is to have. Each of the two gives its destination that
    // length before it compresses (read from their code: `NonBlockedCompressor.compress`, by
    // which Hadoop's codec compresses a page, and `DirectCodecFactory.BaseCompressor.compress`).
    // The build has a later snappy-java (Dependencies.snappyRaised); an installation of Spark
    // 4.1.4 has 1.1.10.8, and this is what is asked of it there.
    val asked = Set(
      ("org.xerial.snappy.Snappy", "maxCompressedLength", "(I)I"),
      ("org.xerial.snappy.Snappy", "compress", "(Ljava/nio/ByteBuffer;Ljava/nio/ByteBuffer;)I")
    )
    Seq(
      "org.apache.parquet.hadoop.codec.SnappyCompressor",
      "org.apache.parquet.hadoop.DirectCodecFactory$SnappyCompressor"
    ).foreach { name =>
      val compressor = Class.forName(name)
      val ofSnappy = (SparkFileCodecsContractSpec.calls(compressor) ++
        SparkFileCodecsContractSpec.calls(compressor.getSuperclass))
        .filter(_._1.startsWith("org.xerial.snappy."))
      withClue(s"$name: ")(ofSnappy shouldBe asked)
    }
  }

  test("the decompressor of each ending of a file of text, and one that this classpath lacks") {
    val codecs = new CompressionCodecFactory(hadoop)
    def of(ending: String): Try[String] =
      Try(codecs.getCodec(new HadoopPath(s"file:/landing/orders.csv.$ending")).createDecompressor())
        .map(_.getClass.getName)
    // Hadoop's own, in Java, over the Inflater of the JDK and its own bzip2: no library.
    of("gz").get shouldBe "org.apache.hadoop.io.compress.zlib.BuiltInGzipDecompressor"
    of("deflate").get shouldBe "org.apache.hadoop.io.compress.zlib.BuiltInZlibInflater"
    of("bz2").get shouldBe "org.apache.hadoop.io.compress.bzip2.BZip2DummyDecompressor"
    // Over lz4-java and snappy-java.
    of("lz4").get shouldBe "org.apache.hadoop.io.compress.lz4.Lz4Decompressor"
    of("snappy").get shouldBe "org.apache.hadoop.io.compress.snappy.SnappyDecompressor"
    // Hadoop's zstd is of its native library, which is not here. Spark reads such a file all
    // the same, by a codec of its own (the test after the next two).
    of("zst").failed.get.getMessage should include("native")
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

  test(
    "Spark finds the codec of a file of text by more endings than Hadoop's, case aside, and " +
      "reads zstd by a codec of its own"
  ) {
    val Gzip = "org.apache.hadoop.io.compress.GzipCodec"
    val Zstd = "org.apache.hadoop.io.compress.ZStandardCodec"
    val codecs = new CompressionCodecFactory(hadoop)
    def hadoops(name: String): Option[String] =
      Option(codecs.getCodec(new HadoopPath(s"file:/landing/$name"))).map(_.getClass.getName)
    def sparks(name: String): Option[String] =
      HadoopCodecStreams
        .getDecompressionCodec(hadoop, new HadoopPath(s"file:/landing/$name"))
        .map(_.getClass.getName)
    // Hadoop goes by the endings of its codecs, case aside, and knows neither .gzip nor .zstd.
    hadoops("orders.csv.GZ") shouldBe Some(Gzip)
    hadoops("orders.csv.zst") shouldBe Some(Zstd)
    hadoops("orders.csv.gzip") shouldBe None
    hadoops("orders.csv.zstd") shouldBe None
    // Spark asks Hadoop, and where it knows none goes by two endings more, case aside.
    Seq("gz", "GZ", "gzip", "GZIP", "Gzip").foreach { ending =>
      withClue(ending)(sparks(s"orders.csv.$ending") shouldBe Some(Gzip))
    }
    Seq("zst", "ZST", "zstd", "ZSTD", "Zstd").foreach { ending =>
      withClue(ending)(sparks(s"orders.csv.$ending") shouldBe Some(Zstd))
    }
    sparks("orders.csv") shouldBe None
    sparks("orders.csv.xyz") shouldBe None
    sparks("orders.gzip.csv") shouldBe None
    sparks("orders.csv.lz4") shouldBe hadoops("orders.csv.lz4")

    // Every reader of text reads such a file decompressed: by lines, CSV with a record to a
    // line and with records of many, and JSON. One in zstd too, which Hadoop's codec cannot.
    val lines = (0 until 50).map(i => s"""{"id":$i,"v":"value-$i"}""")
    val text = lines.mkString("", "\n", "\n").getBytes(UTF_8)
    val gzip = (out: OutputStream) => new GZIPOutputStream(out)
    val zstd = (out: OutputStream) => new ZstdOutputStream(out)
    Seq("gzip" -> gzip, "GZIP" -> gzip, "zst" -> zstd, "zstd" -> zstd, "ZSTD" -> zstd).foreach {
      case (ending, compressed) =>
        val file =
          Files.createDirectories(workDir.resolve(s"by-$ending")).resolve(s"o.json.$ending")
        Using.resource(compressed(Files.newOutputStream(file)))(_.write(text))
        val location = file.toUri.toString
        withClue(ending) {
          spark.read.text(location).collect().map(_.getString(0)).toSeq shouldBe lines
          spark.read.json(location).select("id").collect().map(_.getLong(0)).toSeq.sorted shouldBe
            (0L until 50L)
          spark.read.csv(location).count() shouldBe 50L
          spark.read.option("multiLine", "true").csv(location).count() shouldBe 50L
          // As what opens a file for the reader of records of many lines gives it.
          Using.resource(HadoopCodecStreams.createInputStream(hadoop, new HadoopPath(location))) {
            in => in.readAllBytes().toSeq shouldBe text.toSeq
          }
        }
    }

    // The codec of its own is the one that Spark names zstd, which is over zstd-jni: the
    // library that reads a file of Parquet in zstd.
    val opener = SparkFileCodecsContractSpec
      .calls(Class.forName("org.apache.spark.io.HadoopCodecStreams$"))
      .collect { case ("org.apache.spark.io.CompressionCodec$", method, _) => method }
    opener shouldBe Set("ZSTD", "createCodec")
    SparkFileCodecsContractSpec
      .calls(classOf[ZStdCompressionCodec])
      .map(_._1)
      .filter(_.startsWith("com.github.luben.zstd.")) should not be empty
  }
}

object SparkFileCodecsContractSpec {

  /**
   * The methods that a class calls, as its constant pool names them: the class of each, its
   * name and its descriptor. Read from the bytes of the class, by the format of a class file
   * (JVMS §4.4), so that which method of a library is called is a fact of the build, and not of
   * a reading of the source of another project.
   */
  def calls(of: Class[_]): Set[(String, String, String)] = {
    val resource = "/" + of.getName.replace('.', '/') + ".class"
    Using.resource(new DataInputStream(of.getResourceAsStream(resource))) { in =>
      in.readInt(): Unit // The magic number,
      in.readInt(): Unit // and the two versions.
      val entries = in.readUnsignedShort()
      val texts = mutable.Map.empty[Int, String]
      val classes = mutable.Map.empty[Int, Int]
      val namesAndTypes = mutable.Map.empty[Int, (Int, Int)]
      val methods = mutable.Buffer.empty[(Int, Int)]
      var index = 1
      while (index < entries) {
        in.readUnsignedByte() match {
          case 1 => texts(index) = in.readUTF()
          case 3 | 4 | 9 | 17 | 18 => in.readInt(): Unit
          // A long and a double take two entries.
          case 5 | 6 =>
            in.readLong(): Unit
            index += 1
          case 7 => classes(index) = in.readUnsignedShort()
          case 8 | 16 | 19 | 20 => in.readUnsignedShort(): Unit
          case 10 | 11 => methods += ((in.readUnsignedShort(), in.readUnsignedShort()))
          case 12 => namesAndTypes(index) = (in.readUnsignedShort(), in.readUnsignedShort())
          case 15 =>
            in.readUnsignedByte(): Unit
            in.readUnsignedShort(): Unit
          case other => throw new IllegalStateException(s"an entry of kind $other in $resource")
        }
        index += 1
      }
      methods.map { case (owner, nameAndType) =>
        val (name, descriptor) = namesAndTypes(nameAndType)
        (texts(classes(owner)).replace('/', '.'), texts(name), texts(descriptor))
      }.toSet
    }
  }
}
