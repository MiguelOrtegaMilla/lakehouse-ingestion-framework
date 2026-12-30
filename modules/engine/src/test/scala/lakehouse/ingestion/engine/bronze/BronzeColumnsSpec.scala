package lakehouse.ingestion.engine.bronze

import lakehouse.ingestion.core.config.{EngineColumns, SchemaPolicy}
import lakehouse.ingestion.engine.connector.ReadResult.Part
import lakehouse.ingestion.engine.bronze.SchemaDecision.Reason.EngineName
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Which columns of the rows of a read are its source's, and which of them may not be written to
 * Bronze (discovery §17, P5; ADR-0025 §5).
 */
final class BronzeColumnsSpec extends AnyFunSuite with Matchers {

  private def fields(names: String*): Seq[StructField] = names.map(StructField(_, StringType))

  private def sourceOf(names: String*): Seq[String] =
    BronzeWriter.ofTheSource(fields(names: _*)).map(_.name)

  /** What the policy of a source says of the columns that a read has of its source. */
  private def refused(names: String*): Seq[(String, String)] =
    SchemaDecision
      .decide(
        Seq(Part.Whole("a read", StructType(BronzeWriter.ofTheSource(fields(names: _*))))),
        None,
        SchemaPolicy.Default,
        Map.empty
      )
      .left
      .toOption
      .toSeq
      .flatMap(_.reasons.collect { case EngineName(column, engine) => column -> engine })

  test("the columns of a source are written, and those that a read gives under their names") {
    sourceOf("id", "amount", "_id", "run_id", "_source", "_rescued") shouldBe
      Seq("id", "amount", "_id", "run_id", "_source", "_rescued")
    sourceOf("id", "_source_file", "_rescued_data") shouldBe Seq("id")
    // The file of a row, with its size and its time, as a read of files gives them.
    val ofAFile =
      Seq("id", "_source_file", "_source_file_size", "_source_file_modified_at", "_rescued_data")
    sourceOf(ofAFile: _*) shouldBe Seq("id")
    refused("id", "amount", "_id", "run_id", "_source", "_rescued") shouldBe empty
    refused("id", "_source_file", "_rescued_data") shouldBe empty
    refused(ofAFile: _*) shouldBe empty
  }

  test("a column under a name that the writer adds is refused, however it is cased") {
    val added =
      Seq(
        EngineColumns.RunId,
        EngineColumns.BatchSeq,
        EngineColumns.IngestedAt,
        EngineColumns.SourceId
      )
    added.foreach { name =>
      withClue(name) {
        refused("id", name) shouldBe Seq(name -> name)
        refused(name.toUpperCase, "id") shouldBe Seq(name.toUpperCase -> name)
      }
    }
    refused("_Run_Id", "id", "_BATCH_seq") shouldBe
      Seq("_Run_Id" -> "_run_id", "_BATCH_seq" -> "_batch_seq")
  }

  test(
    "a column that is one of a read's by another casing is a column of the source, and refused"
  ) {
    // Spark would take it for the read's own, and the table would have one of the two.
    refused("_SOURCE_FILE", "_Rescued_Data") shouldBe
      Seq("_SOURCE_FILE" -> "_source_file", "_Rescued_Data" -> "_rescued_data")
    refused("_source_file", "_Source_File") shouldBe Seq("_Source_File" -> "_source_file")
  }

  test("a column under a name that the engine adds to a row of Silver is refused in Bronze") {
    // A column of Bronze goes to Silver under its name (ADR-0028 §10): a source has none of
    // them, whether it goes to Silver or not. The writer of Bronze adds none of them.
    EngineColumns.OfSilver.foreach { name =>
      withClue(name) {
        refused("id", name) shouldBe Seq(name -> name)
        refused(name.toUpperCase, "id") shouldBe Seq(name.toUpperCase -> name)
        sourceOf("id", name) shouldBe Seq("id", name)
      }
    }
    refused("_isDeleted", "is_deleted", "_deleted", "deleted_at", "_source_orders") shouldBe empty
  }

  test("every name of the engine is either added by the writer or given by a read") {
    // A column that is added to the list of the engine's is refused until the writer is told
    // what to do with it.
    EngineColumns.All.filter(name => refused(name).isEmpty) shouldBe Seq(
      EngineColumns.SourceFile,
      EngineColumns.SourceFileSize,
      EngineColumns.SourceFileModifiedAt,
      EngineColumns.RescuedData
    )
  }
}
