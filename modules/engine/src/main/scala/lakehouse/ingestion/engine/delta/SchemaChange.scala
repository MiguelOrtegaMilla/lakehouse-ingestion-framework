package lakehouse.ingestion.engine.delta

import io.circe.Json
import lakehouse.ingestion.core.Text
import org.apache.spark.sql.types.{DataType, StructField}

/**
 * What a batch changes of the schema of its table, and what of its read goes elsewhere, by names
 * and types alone and never a value (ADR-0025 §11): what the commit of its rows records of
 * itself (`CommitMetadata`), and what its run says.
 *
 * @param added the columns added to the table, in the order of the read
 * @param widened the columns whose type is widened
 * @param rescued the columns of the read whose values go to `_rescued_data`
 * @param missing the columns of the table that the read lacks, which have nothing in its rows
 * @param rescuedData whether `_rescued_data` is added to the table, which a table of types has
 *   only once something has been rescued into it
 */
final case class SchemaChange(
    added: Vector[StructField],
    widened: Vector[SchemaChange.Widening],
    rescued: Vector[String],
    missing: Vector[String],
    rescuedData: Boolean
) {

  /** Whether the table is changed: its write is the one that is to merge into its schema. */
  def changesTable: Boolean = added.nonEmpty || widened.nonEmpty || rescuedData

  /** Whether there is anything to say. */
  def isEmpty: Boolean = !changesTable && rescued.isEmpty && missing.isEmpty

  /**
   * One line for a person: what was added, widened, rescued and missing, each name with nothing
   * in it that ends the line (`Text.printable`).
   */
  def summary: String = {
    def shown(name: String): String = Text.printable(name)
    Seq(
      Option.when(added.nonEmpty)(
        "added " + added.map(f => s"${shown(f.name)} (${f.dataType.sql})").mkString(", ")
      ),
      Option.when(widened.nonEmpty)(
        "widened " +
          widened.map(w => s"${shown(w.column)} (${w.from.sql} to ${w.to.sql})").mkString(", ")
      ),
      Option.when(rescued.nonEmpty)("rescued " + rescued.map(shown).mkString(", ")),
      Option.when(missing.nonEmpty)("missing " + missing.map(shown).mkString(", ")),
      Option.when(rescuedData)("_rescued_data added")
    ).flatten.mkString("; ")
  }

  /** As a commit records it: these names, in this order. */
  def json: Json =
    Json.obj(
      "added" -> Json.fromValues(added.map { field =>
        Json.obj("name" -> Json.fromString(field.name), "type" -> typeOf(field.dataType))
      }),
      "widened" -> Json.fromValues(widened.map { w =>
        Json.obj(
          "name" -> Json.fromString(w.column),
          "from" -> typeOf(w.from),
          "to" -> typeOf(w.to)
        )
      }),
      "rescued" -> Json.fromValues(rescued.map(Json.fromString)),
      "missing" -> Json.fromValues(missing.map(Json.fromString)),
      "rescued_data_added" -> Json.fromBoolean(rescuedData)
    )

  private def typeOf(dataType: DataType): Json = Json.fromString(dataType.sql)
}

object SchemaChange {

  /** A column whose type is widened, from the type of the table to that of the read. */
  final case class Widening(column: String, from: DataType, to: DataType)

  val Unchanged: SchemaChange =
    SchemaChange(Vector.empty, Vector.empty, Vector.empty, Vector.empty, rescuedData = false)
}
