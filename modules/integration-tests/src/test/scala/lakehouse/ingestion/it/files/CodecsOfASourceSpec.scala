package lakehouse.ingestion.it.files

import java.io.OutputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path}
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.zip.GZIPOutputStream

import scala.util.Using

import com.github.luben.zstd.ZstdOutputStream
import io.circe.Json
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control.FailureClass
import lakehouse.ingestion.core.files.LandedFile
import lakehouse.ingestion.engine.connector._
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.files.{FileCodecs, FileSourceConnector, Landing, LineLengths}
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.hadoop.io.compress.CompressionCodecFactory
import org.apache.spark.sql.{DataFrame, Row}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * A file in a codec that its source does not read is a file that cannot be read, before
 * anything decompresses it (`FileCodecs`; ADR-0023, as built in P12.5): files as a producer
 * leaves them, read by the connector with Spark.
 *
 * A file says which codec it is in, and so which library is given its bytes
 * (`SparkFileCodecsContractSpec`): `LZ4` of Parquet and the ending `.lz4` are lz4-java, with a
 * known flaw in what it does with bytes that are not well formed. The files of the tests that
 * are refused hold bytes that are of no codec: read, each would fail in its library, and what
 * is said of each here is the codec, by the list.
 */
final class CodecsOfASourceSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues
    with LocalSparkSuite {

  private val now = Instant.now().truncatedTo(ChronoUnit.MILLIS)
  private val anHourAgo = now.minusSeconds(3600)

  private var count = 0

  /** A landing zone of its own for each test, with the directory of the source made. */
  private def landingZone(): Path = {
    count += 1
    val root = Files.createDirectories(workDir.resolve(s"landing-$count"))
    Files.createDirectories(root.resolve("shop/orders"))
    root
  }

  private def source(format: String, policy: String = "fail", admits: String = ""): Source =
    Source
      .load(
        "shop.orders.yaml",
        s"""id: shop.orders
           |connector: { type: file, path: shop/orders, format: $format, on_unreadable_file: $policy${if (
            admits.isEmpty
          ) ""
          else s", admit_codecs: [$admits]"} }
           |load: { mode: new_files }
           |targets:
           |  bronze: { table: bronze/orders }
           |""".stripMargin
      )
      .value
      .value

  private def configOf(of: Source): FileConnectorConfig =
    of.connector.asInstanceOf[FileConnectorConfig]

  private def connector(root: Path): FileSourceConnector =
    new FileSourceConnector(new Landing(RootUri.parse(root.toUri.toString).value))

  private val nothingTaken: FileRegistry = new FileRegistry {
    override def processed(directory: RelativePath, names: Seq[String]): Set[LandedFile] =
      Set.empty
  }

  private def plan(root: Path, of: Source): Json =
    connector(root).plan(of, configOf(of), PlanContext(now, None, nothingTaken, None)).value

  /** Plans the files of the directory, and reads the plan. */
  private def ingest(root: Path, of: Source): ReadResult.Kept =
    connector(root).read(of, configOf(of), plan(root, of), ReadContext(spark))

  private def rows(frame: DataFrame): Seq[Row] = frame.collect().toSeq.sortBy(_.toString)

  private def aged(file: Path): Path = {
    Files.setLastModifiedTime(file, FileTime.from(anHourAgo))
    file
  }

  /** A file of Parquet of the source in a codec, written by Spark, under a name of its own. */
  private def dropParquet(root: Path, name: String, codec: String, ids: Range): Path = {
    val session = spark
    import session.implicits._
    val out = workDir.resolve(s"written-$count-$name")
    ids
      .map(i => (i.toLong, s"n$i"))
      .toDF("id", "name")
      .coalesce(1)
      .write
      .option("compression", codec)
      .parquet(out.toString)
    val part = Using.resource(Files.list(out)) {
      _.filter(_.toString.endsWith(".parquet")).findFirst().get
    }
    aged(Files.copy(part, root.resolve("shop/orders").resolve(name)))
  }

  /** A file of text of the source in the codec of the ending of its name, as Hadoop writes it. */
  private def dropText(root: Path, name: String, text: String): Path = {
    val file = root.resolve("shop/orders").resolve(name)
    val codec = new CompressionCodecFactory(spark.sparkContext.hadoopConfiguration)
      .getCodec(new HadoopPath(file.toUri))
    Using.resource(codec.createOutputStream(Files.newOutputStream(file))) { out =>
      out.write(text.getBytes(UTF_8))
    }
    aged(file)
  }

  /** A file of the source with bytes that are of no codec, whatever its name says. */
  private def dropOfNoCodec(root: Path, name: String): Path =
    aged(
      Files.write(root.resolve("shop/orders").resolve(name), Array.fill[Byte](4096)(0xff.toByte))
    )

  private def refused(body: => Any): String = {
    val failure = the[RunFailedException] thrownBy body
    failure.failure shouldBe FailureClass.Permanent
    failure.getMessage
  }

  test("a file of Parquet is read in snappy, gzip, zstd, LZ4_RAW and with no codec") {
    val root = landingZone()
    Seq("snappy", "gzip", "zstd", "lz4_raw", "none").zipWithIndex.foreach { case (codec, i) =>
      dropParquet(root, s"$codec.parquet", codec, (i * 10) until (i * 10 + 3))
    }

    rows(ingest(root, source("parquet")).rows.select("id")).map(_.getLong(0)).sorted shouldBe
      Seq(0, 1, 2, 10, 11, 12, 20, 21, 22, 30, 31, 32, 40, 41, 42)
  }

  test("a file of Parquet in LZ4 cannot be read, alone in its batch or among others") {
    val alone = landingZone()
    dropParquet(alone, "a.parquet", "lz4", 0 until 3)
    val message = refused(ingest(alone, source("parquet")))
    message should include("the batch of shop/orders has 1 file that cannot be read")
    message should include("'a.parquet' is in lz4, which its source does not read a file in")
    message should include("connector.on_unreadable_file: fail")
    message should include(
      "Where whoever writes the files of the source is trusted with that, the source admits it " +
        "(connector.admit_codecs: [lz4])"
    )

    val among = landingZone()
    dropParquet(among, "a.parquet", "snappy", 0 until 3)
    dropParquet(among, "b.parquet", "lz4", 10 until 13)
    dropParquet(among, "c.parquet", "zstd", 20 until 23)
    val one = refused(ingest(among, source("parquet")))
    one should include("the batch of shop/orders has 1 file that cannot be read")
    one should include("'b.parquet' is in lz4")
    one should not include "'a.parquet'"
    one should not include "'c.parquet'"
  }

  test("under skip, a file in a codec that is not read is said, for the engine to record it") {
    val root = landingZone()
    dropParquet(root, "a.parquet", "snappy", 0 until 3)
    dropParquet(root, "b.parquet", "lz4", 10 until 13)

    val cannot =
      the[UnreadableFilesException] thrownBy ingest(root, source("parquet", policy = "skip"))

    cannot.unreadable shouldBe Seq(
      UnreadableFilesException.Unreadable(
        "b.parquet",
        "is in lz4, which its source does not read a file in"
      )
    )
    cannot.summary should include("and the source skips such files")
    cannot.summary should include("(connector.admit_codecs: [lz4])")
  }

  test("a source that admits LZ4 reads a file of Parquet in it") {
    val root = landingZone()
    dropParquet(root, "a.parquet", "lz4", 0 until 3)
    dropParquet(root, "b.parquet", "snappy", 10 until 13)

    rows(ingest(root, source("parquet", admits = "lz4")).rows.select("id"))
      .map(_.getLong(0))
      .sorted shouldBe Seq(0, 1, 2, 10, 11, 12)
  }

  test("a file of text is read in gzip, bzip2 and deflate, and with no codec") {
    val root = landingZone()
    dropText(root, "a.csv.gz", "id,name\n1,ann\n")
    dropText(root, "b.csv.bz2", "id,name\n2,bob\n")
    dropText(root, "c.csv.deflate", "id,name\n3,cy\n")
    aged(Files.write(root.resolve("shop/orders/d.csv"), "id,name\n4,dee\n".getBytes(UTF_8)))

    rows(ingest(root, source("csv")).rows.select("id", "name")) shouldBe
      Seq(Row("1", "ann"), Row("2", "bob"), Row("3", "cy"), Row("4", "dee"))
  }

  test("a file of text whose name ends in .lz4, .snappy or .zst is given to no decompressor") {
    Seq("csv", "json").foreach { format =>
      val root = landingZone()
      // Bytes that are of no codec: what is said of each file is its codec, and not what the
      // library that decompresses it makes of them.
      dropOfNoCodec(root, s"a.$format.lz4")
      dropOfNoCodec(root, s"b.$format.snappy")
      dropOfNoCodec(root, s"c.$format.zst")
      aged(
        Files.write(
          root.resolve(s"shop/orders/d.$format"),
          (if (format == "csv") "id,name\n4,dee\n" else """{"id":4}""" + "\n").getBytes(UTF_8)
        )
      )

      val message = refused(ingest(root, source(format)))

      withClue(format) {
        message should include("the batch of shop/orders has 3 files that cannot be read")
        message should include(
          s"'a.$format.lz4' is in lz4, which its source does not read a file in"
        )
        message should include(s"'b.$format.snappy' is in snappy, which its source does not read")
        message should include(s"'c.$format.zst' is in zstd, which its source does not read")
        message should include("(connector.admit_codecs: [lz4, snappy, zstd])")
        message should not include s"'d.$format'"
        // Nothing of a read that failed: the files were not read.
        message should not include "it failed each of"
      }
    }
  }

  test("a batch is held to the codecs of the format that it was planned as, not of the one now") {
    // Planned as Parquet, in snappy, and the source says CSV by the time that it is read: the
    // batch is read as it was planned (ADR-0024 §3), and snappy is a codec of Parquet.
    val root = landingZone()
    dropParquet(root, "a.parquet", "snappy", 0 until 3)
    val asParquet = plan(root, source("parquet"))
    val csvNow = source("csv")
    val read = connector(root).read(csvNow, configOf(csvNow), asParquet, ReadContext(spark))
    rows(read.rows.select("id")).map(_.getLong(0)) shouldBe Seq(0, 1, 2)

    // Planned as CSV, with a file whose name ends in .snappy, and the source says Parquet by
    // then: the file is of text, which no source reads in snappy unless it admits it.
    val other = landingZone()
    dropOfNoCodec(other, "b.csv.snappy")
    val asCsv = plan(other, source("csv"))
    val parquetNow = source("parquet")
    refused(
      connector(other).read(parquetNow, configOf(parquetNow), asCsv, ReadContext(spark))
    ) should include("'b.csv.snappy' is in snappy, which its source does not read a file in")
  }

  test("a source that admits lz4 and snappy reads a file of text in each") {
    val root = landingZone()
    dropText(root, "a.json.lz4", """{"id":1,"name":"ann"}""" + "\n")
    dropText(root, "b.json.snappy", """{"id":2,"name":"bob"}""" + "\n")

    val read = ingest(root, source("json", admits = "lz4, snappy"))

    rows(read.rows.select("id", "name")) shouldBe Seq(Row("1", "ann"), Row("2", "bob"))
    // And one that it does not admit is refused all the same.
    dropOfNoCodec(root, "c.json.zst")
    refused(ingest(root, source("json", admits = "lz4, snappy"))) should include(
      "'c.json.zst' is in zstd"
    )
  }

  /** A file of text of the source, compressed as said, whatever the ending of its name. */
  private def dropCompressed(root: Path, name: String, text: String)(
      compressed: OutputStream => OutputStream
  ): Path = {
    val file = root.resolve("shop/orders").resolve(name)
    Using.resource(compressed(Files.newOutputStream(file)))(_.write(text.getBytes(UTF_8)))
    aged(file)
  }

  private val gzip = (out: OutputStream) => new GZIPOutputStream(out)
  private val zstd = (out: OutputStream) => new ZstdOutputStream(out)

  // The endings that Spark knows and Hadoop does not (`SparkFileCodecsContractSpec`): Spark
  // decompresses such a file, whatever a look by Hadoop's endings alone makes of it.
  test("a file of text whose name ends in .zstd is in zstd, and is given to no decompressor") {
    Seq("csv" -> "id,name\n1,ann\n", "json" -> ("""{"id":"1"}""" + "\n")).foreach {
      case (format, text) =>
        Seq("zstd", "ZSTD").foreach { ending =>
          val root = landingZone()
          dropCompressed(root, s"a.$format.$ending", text)(zstd)

          val message = refused(ingest(root, source(format)))

          withClue(s"$format, $ending") {
            message should include(
              s"'a.$format.$ending' is in zstd, which its source does not read a file in"
            )
            message should include("(connector.admit_codecs: [zstd])")
            message should not include "it failed each of"
          }
        }
    }
  }

  test("a source that admits zstd reads a file of text in it, by either ending, as Spark does") {
    val csv = landingZone()
    dropCompressed(csv, "a.csv.zst", "id,name\n1,ann\n")(zstd)
    dropCompressed(csv, "b.csv.zstd", "id,name\n2,bob\n")(zstd)
    rows(ingest(csv, source("csv", admits = "zstd")).rows.select("id", "name")) shouldBe
      Seq(Row("1", "ann"), Row("2", "bob"))

    // Of JSON too, whose lines the engine looks at before Spark reads them: by what opens the
    // file as Spark does, and not by Hadoop's codec, which is not on this classpath.
    val json = landingZone()
    dropCompressed(json, "a.json.zst", """{"id":"1"}""" + "\n")(zstd)
    dropCompressed(json, "b.json.zstd", """{"id":"2"}""" + "\n")(zstd)
    rows(ingest(json, source("json", admits = "zstd")).rows.select("id")) shouldBe
      Seq(Row("1"), Row("2"))
  }

  test("a file of text whose name ends in .gzip is in gzip, and is looked at decompressed") {
    val csv = landingZone()
    dropCompressed(csv, "a.csv.gzip", "id,name\n1,ann\n")(gzip)
    dropCompressed(csv, "b.csv.GZIP", "id,name\n2,bob\n")(gzip)
    rows(ingest(csv, source("csv")).rows.select("id", "name")) shouldBe
      Seq(Row("1", "ann"), Row("2", "bob"))

    // What the engine looks at of a file before Spark reads it is what Spark will read: a line
    // of JSON longer than the bound is found within the file, and not among its bytes as they
    // are, compressed.
    val bound = FileSourceConnector.MaxValueLength
    val json = landingZone()
    dropCompressed(
      json,
      "a.json.gzip",
      """{"id":"1"}""" + "\n" + s"""{"id":"2","v":"${"x" * bound}"}""" + "\n"
    )(gzip)
    refused(ingest(json, source("json"))) should include(
      s"'a.json.gzip' ${LineLengths.why(2, bound)}"
    )
  }

  test("the codec of a file of text is that of the ending of its name, as Spark finds it") {
    val hadoop = new Configuration()
    def of(name: String): String = FileCodecs.ofText(hadoop, s"file:/landing/shop/orders/$name")
    of("a.csv") shouldBe "uncompressed"
    of("a.json") shouldBe "uncompressed"
    of("a.csv.gz") shouldBe "gzip"
    of("a.csv.bz2") shouldBe "bzip2"
    of("a.csv.deflate") shouldBe "deflate"
    of("a.csv.lz4") shouldBe "lz4"
    of("a.csv.snappy") shouldBe "snappy"
    of("a.csv.zst") shouldBe "zstd"
    // By the last ending alone, and in whatever case it is written: Hadoop's own look, which
    // Spark's readers ask first.
    of("a.lz4.csv") shouldBe "uncompressed"
    of("a.csv.LZ4") shouldBe "lz4"
    of("a.csv.Gz") shouldBe "gzip"
    // And by the two endings that Spark knows and Hadoop does not, which it decompresses too.
    of("a.csv.gzip") shouldBe "gzip"
    of("a.json.GZIP") shouldBe "gzip"
    of("a.csv.zstd") shouldBe "zstd"
    of("a.json.ZSTD") shouldBe "zstd"
    of("a.gzip.csv") shouldBe "uncompressed"
  }

  test("a codec of Hadoop that has no name here is said by its class, and is read by no source") {
    val hadoop = new Configuration()
    hadoop.set("io.compression.codecs", classOf[CodecsOfASourceSpec.Another].getName)
    val in = FileCodecs.ofText(hadoop, "file:/landing/shop/orders/a.csv.other")
    in shouldBe classOf[CodecsOfASourceSpec.Another].getName
    FileCodecs.refused(
      Set(in),
      FileCodecs.read(
        FileConnectorConfig.Format.Csv,
        configOf(source("csv", admits = "lz4, snappy, zstd")).admitCodecs
      )
    ) shouldBe Some(s"is in $in, which its source does not read a file in")
  }

  test("a file of Parquet whose footer cannot be read cannot be read, and Spark is not asked") {
    val root = landingZone()
    dropOfNoCodec(root, "a.parquet")
    val orders = source("parquet")
    var alone = 0
    val counting = new FileSourceConnector(
      new Landing(RootUri.parse(root.toUri.toString).value),
      beforeAlone = (_, _) => alone += 1
    )

    val message =
      refused(counting.read(orders, configOf(orders), plan(root, orders), ReadContext(spark)))

    // Looked at alone as many times as a file is read alone, and given to nothing.
    alone shouldBe FileSourceConnector.AloneReads
    message should include(
      "'a.parquet' unreadable: its footer could not be read at any of 3 looks at it alone"
    )
    message should include(
      "a file of Parquet is given to nothing that decompresses it before its footer says the " +
        "codecs that it is in"
    )
    message should not include "it failed each of 3 reads of it alone"
    message should not include "which its source does not read a file in"

    // And under skip it is what the engine records of the file.
    val skips = source("parquet", policy = "skip")
    val cannot = the[UnreadableFilesException] thrownBy
      connector(root).read(skips, configOf(skips), plan(root, skips), ReadContext(spark))
    cannot.unreadable.map(_.item) shouldBe Seq("a.parquet")
    cannot.unreadable.head.why should startWith("unreadable: its footer could not be read")
  }

  /** A file of the landing zone with other bytes, of the size and the time that it had. */
  private def rewritten(file: Path, bytes: Array[Byte]): Unit = {
    val at = Files.getLastModifiedTime(file)
    Files.write(file, bytes)
    Files.setLastModifiedTime(file, at): Unit
  }

  /**
   * A connector over a file whose footer cannot be read when its batch is looked at, and can
   * by the time that the file is looked at alone: what a storage that fails and then answers
   * gives. The file has the size and the time that it was planned with throughout.
   */
  private def healedWhenAlone(root: Path, file: Path): FileSourceConnector = {
    val whole = Files.readAllBytes(file)
    rewritten(file, whole.dropRight(4) ++ Array.fill[Byte](4)(0))
    new FileSourceConnector(
      new Landing(RootUri.parse(root.toUri.toString).value),
      beforeAlone = (_, n) => if (n == 1) rewritten(file, whole)
    )
  }

  test(
    "a file of Parquet whose footer could not be read when its batch was looked at is given " +
      "to nothing that decompresses it until its footer says the codecs that it is in"
  ) {
    val root = landingZone()
    val file = dropParquet(root, "a.parquet", "lz4", 0 until 3)
    val orders = source("parquet")
    val planned = plan(root, orders)

    val message = refused(
      healedWhenAlone(root, file).read(orders, configOf(orders), planned, ReadContext(spark))
    )

    // Spark would have read it by then, in LZ4: its footer is looked at first, alone.
    message should include("'a.parquet' is in lz4, which its source does not read a file in")
    message should include("(connector.admit_codecs: [lz4])")
  }

  test("a footer that could not be read, and then can, is a failure that passed") {
    val root = landingZone()
    val file = dropParquet(root, "a.parquet", "snappy", 0 until 3)
    val orders = source("parquet")
    val planned = plan(root, orders)

    val passed = the[RunFailedException] thrownBy
      healedWhenAlone(root, file).read(orders, configOf(orders), planned, ReadContext(spark))

    passed.failure shouldBe FailureClass.Transient
    passed.getMessage should include(
      "the footer of 1 file of Parquet could not be read when the codecs of the batch were " +
        "looked at, and the footer of each can be read when the file is looked at alone: a " +
        "failure that passed. Nothing was written"
    )
    // The next read of the plan reads it.
    rows(
      connector(root).read(orders, configOf(orders), planned, ReadContext(spark)).rows.select("id")
    )
      .map(_.getLong(0)) shouldBe Seq(0, 1, 2)
  }
}

object CodecsOfASourceSpec {

  /** A codec that a deployment adds to those of Hadoop, under an ending of its own. */
  final class Another extends org.apache.hadoop.io.compress.DefaultCodec {
    override def getDefaultExtension: String = ".other"
  }
}
