package lakehouse.ingestion.engine.files

import lakehouse.ingestion.core.config.FileConnectorConfig.{Codec, Format}
import lakehouse.ingestion.core.config.{FileConnectorConfig, RelativePath}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The codecs that a file of a source is read in, and what is said of a file in another
 * (`FileCodecs`; ADR-0023, as built in P12.5). Which library each is decompressed by is pinned by
 * `SparkFileCodecsContractSpec`; which codec a file is found to be in, and a read of such files,
 * by `CodecsOfASourceSpec`, beside Spark: nothing of Hadoop is asked for here.
 */
final class FileCodecsSpec extends AnyFunSuite with Matchers with EitherValues {

  private def source(format: Format, admits: Codec*): FileConnectorConfig =
    FileConnectorConfig(
      RelativePath.parse("shop/orders").value,
      format,
      None,
      admitCodecs = admits.toSet
    )

  /** The codecs that a batch of a source is read in, read as the format that the source says. */
  private def read(config: FileConnectorConfig): Set[String] =
    FileCodecs.read(config.format, config.admitCodecs)

  test("a file of Parquet is read in the codecs of Parquet's own code, and in LZ4 if admitted") {
    read(source(Format.Parquet)) shouldBe
      Set("uncompressed", "snappy", "gzip", "zstd", "lz4_raw")
    read(source(Format.Parquet, Codec.Lz4)) shouldBe
      Set("uncompressed", "snappy", "gzip", "zstd", "lz4_raw", "lz4")
  }

  test("a file of text is read in the codecs that Hadoop has in Java, and in those admitted") {
    Seq(Format.Csv, Format.Json).foreach { format =>
      read(source(format)) shouldBe Set("uncompressed", "gzip", "bzip2", "deflate")
      read(source(format, Codec.Lz4, Codec.Zstd)) shouldBe
        Set("uncompressed", "gzip", "bzip2", "deflate", "lz4", "zstd")
    }
  }

  test("the codecs are those of the format that a batch is read as, whatever its source says") {
    // A batch planned as Parquet, of a source that says CSV by now and admits snappy for it.
    val csvNow = source(Format.Csv, Codec.Snappy)
    FileCodecs.read(Format.Parquet, csvNow.admitCodecs) shouldBe
      Set("uncompressed", "snappy", "gzip", "zstd", "lz4_raw")
    // And one planned as CSV, of a source that says Parquet by now: snappy is not of text.
    FileCodecs.read(Format.Csv, source(Format.Parquet).admitCodecs) shouldBe
      Set("uncompressed", "gzip", "bzip2", "deflate")
  }

  test("a file in a codec that its source does not read is refused, by the codecs that are not") {
    val parquet = read(source(Format.Parquet))
    FileCodecs.refused(Set("snappy"), parquet) shouldBe None
    FileCodecs.refused(Set.empty, parquet) shouldBe None
    FileCodecs.refused(Set("snappy", "lz4"), parquet) shouldBe
      Some("is in lz4, which its source does not read a file in")
    FileCodecs.refused(Set("lzo", "zstd", "brotli"), parquet) shouldBe
      Some("is in brotli and lzo, which its source does not read a file in")
    FileCodecs.refused(Set("lz4"), read(source(Format.Parquet, Codec.Lz4))) shouldBe None
  }

  test("what is said to do names the codecs that a source of the format may admit, and why") {
    FileCodecs.toDo(Format.Csv, Set("snappy", "lz4")) shouldBe
      "A file in lz4 or snappy is decompressed by a library that has known flaws in what it " +
      "does with a file that is not well formed (docs/security/dependency-triage.md), and a " +
      "file says which codec it is in. Where whoever writes the files of the source is trusted " +
      "with that, the source admits it (connector.admit_codecs: [lz4, snappy])"
    // LZO of Parquet has no class here, and no source admits it.
    FileCodecs.toDo(Format.Parquet, Set("lzo")) shouldBe
      "No source admits lzo: such a file is to be written again in a codec that a file of " +
      "parquet is read in"
    FileCodecs.toDo(Format.Parquet, Set("lz4", "brotli")) should (
      include("(connector.admit_codecs: [lz4]). No source admits brotli:")
    )
  }
}
