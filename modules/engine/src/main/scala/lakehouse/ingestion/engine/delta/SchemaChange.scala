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
 * @param within the same, of the fields within a column, by their paths (ADR-0027 §6)
 * @param retyped the columns given a type that is no widening of theirs: by the rebuild of a
 *   table of Silver that one source writes, which overwrites the table whole with the schema of
 *   its rows (ADR-0028 §12). None, in a write of Bronze
 * @param ofTheRead the columns of the engine that a read gives its rows (`ReadNames.OfTheRead`)
 *   and that the table gains: the file of a row, in a table that a source with no file made,
 *   and `_rescued_data` with nothing in it, which a read of text gives a table of types. They
 *   are not the source's, and no policy is asked about them. Where a rescue adds
 *   `_rescued_data`, `rescuedData` says it, and it is not here
 * @param trimmed whether the change is said by how many columns and fields each of its lists
 *   has, and not by which: as its commit says it where the lists do not fit in what is read of
 *   a commit (`CommitMetadata.said`), and as a person is told it then. The lists are here all
 *   the same, for the write that made the change
 */
final case class SchemaChange(
    added: Vector[StructField],
    widened: Vector[SchemaChange.Widening],
    rescued: Vector[String],
    missing: Vector[String],
    rescuedData: Boolean,
    within: SchemaChange.Within = SchemaChange.Within.Empty,
    retyped: Vector[SchemaChange.Widening] = Vector.empty,
    ofTheRead: Vector[String] = Vector.empty,
    trimmed: Boolean = false
) {
  import SchemaChange._

  /** The same change, said by its counts. */
  def byItsCounts: SchemaChange = copy(trimmed = true)

  /** Whether the table is changed: its write is the one that is to merge into its schema. */
  def changesTable: Boolean =
    added.nonEmpty || widened.nonEmpty || rescuedData || within.changesTable ||
      replacesSchema || ofTheRead.nonEmpty

  /**
   * Whether the write gives the table the schema of its rows (`overwriteSchema`), and does not
   * merge into the one that it has: a column of another type, which no merge gives.
   */
  def replacesSchema: Boolean = retyped.nonEmpty

  /** Whether a type is widened, of a column or of a field within one. */
  def widens: Boolean = widened.nonEmpty || within.widened.nonEmpty

  /** Whether there is anything to say. */
  def isEmpty: Boolean = !changesTable && rescued.isEmpty && missing.isEmpty && within.isEmpty

  /**
   * One line for a person: what was added, widened, rescued and missing, each name with nothing
   * in it that ends the line (`Text.printable`), a field within a column by its path. Of a
   * change that is said by its counts, how many of each, the fields within columns among them,
   * and that the names are not said: never less than there is.
   */
  def summary: String = {
    def shown(name: String): String = Text.printable(name)
    def typed(dataType: DataType): String = shown(dataType.sql)
    def named(what: String, names: Seq[String]): Option[String] =
      Option.when(names.nonEmpty)(
        if (trimmed) s"$what ${names.size}" else what + " " + names.mkString(", ")
      )
    val adds = added.map(f => s"${shown(f.name)} (${typed(f.dataType)})") ++
      within.added.map(a => s"${a.at.shown} (${typed(a.dataType)})")
    val widenings = widened.map(w => s"${shown(w.column)} (${typed(w.from)} to ${typed(w.to)})") ++
      within.widened.map(w => s"${w.at.shown} (${typed(w.from)} to ${typed(w.to)})")
    val rescues = rescued.map(shown) ++ within.rescued.map(_.shown)
    val missings = missing.map(shown) ++ within.missing.map(_.shown)
    val retypings = retyped.map(r => s"${shown(r.column)} (${typed(r.from)} to ${typed(r.to)})")
    val said = Seq(
      named("added", adds),
      named("widened", widenings),
      named("retyped", retypings),
      named("rescued", rescues),
      named("missing", missings),
      Option.when(rescuedData)("_rescued_data added"),
      Option.when(ofTheRead.nonEmpty)(
        if (trimmed) s"${ofTheRead.size} of the read added"
        else ofTheRead.map(shown).mkString(", ") + " added"
      )
    ).flatten.mkString("; ")
    if (trimmed) s"$said ($ByItsCounts)" else said
  }

  /**
   * As a commit records it: these names, in this order. A change within a column is under
   * `within`, a column given another type under `retyped`, and the columns of a read that the
   * table gains under `of_the_read`, each there only where there is one: a commit with none of
   * them is written as before.
   *
   * A change that is said by its counts has no list. It says that it is trimmed, and under
   * `counts` how many each list would have, every one of them: whoever asks it for a list finds
   * none, and `trimmed` beside, and takes it for no change that is none.
   */
  def json: Json = if (trimmed) counted else listed

  private def counted: Json = Json.obj(
    "trimmed" -> Json.True,
    "counts" -> Json.obj(
      "added" -> Json.fromInt(added.size),
      "widened" -> Json.fromInt(widened.size),
      "rescued" -> Json.fromInt(rescued.size),
      "missing" -> Json.fromInt(missing.size),
      "within" -> Json.obj(
        "added" -> Json.fromInt(within.added.size),
        "widened" -> Json.fromInt(within.widened.size),
        "rescued" -> Json.fromInt(within.rescued.size),
        "missing" -> Json.fromInt(within.missing.size)
      ),
      "retyped" -> Json.fromInt(retyped.size),
      "of_the_read" -> Json.fromInt(ofTheRead.size)
    ),
    "rescued_data_added" -> Json.fromBoolean(rescuedData)
  )

  private def listed: Json =
    Json.fromFields(
      Seq(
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
      ) ++ Option.when(!within.isEmpty)("within" -> within.json) ++
        Option.when(retyped.nonEmpty)("retyped" -> Json.fromValues(retyped.map { r =>
          Json.obj(
            "name" -> Json.fromString(r.column),
            "from" -> typeOf(r.from),
            "to" -> typeOf(r.to)
          )
        })) ++
        Option.when(ofTheRead.nonEmpty)(
          "of_the_read" -> Json.fromValues(ofTheRead.map(Json.fromString))
        )
    )
}

object SchemaChange {

  /**
   * A column whose type is changed, from the type of the table to that of the read: widened, or
   * given another (`retyped`).
   */
  final case class Widening(column: String, from: DataType, to: DataType)

  /** A step of a path within a column (ADR-0027 §6). */
  sealed abstract class Step(val text: String)

  object Step {

    /** A field of a struct, by its name. */
    final case class Field(name: String) extends Step(name)

    /** The elements of an array. */
    case object Element extends Step("{element}")

    /** The keys of a map. */
    case object Key extends Step("{key}")

    /** The values of a map. */
    case object Value extends Step("{value}")
  }

  /**
   * A field within a column: the column, by its name in the table, and the steps from it to the
   * field. No field of a table is named as a step of an array or a map: Delta refuses braces in
   * a name within a struct (ADR-0027, P9.11e).
   */
  final case class Inside(column: String, path: Vector[Step]) {

    /**
     * As a person reads it, with nothing in it that ends a line: `s.items.{element}.qty`, a name
     * with a dot in it between grave accents.
     */
    def shown: String =
      (Step.Field(column) +: path)
        .map {
          case Step.Field(name) if name.contains('.') => s"`${Text.printable(name)}`"
          case step => Text.printable(step.text)
        }
        .mkString(".")

    /** As an entry of the record of a commit has it first: the column, and the path. */
    private[delta] def fields: Seq[(String, Json)] = Seq(
      "name" -> Json.fromString(column),
      "path" -> Json.fromValues(path.map(step => Json.fromString(step.text)))
    )
  }

  /** What a batch changes within its columns, by the paths of their fields (ADR-0027 §6). */
  final case class Within(
      added: Vector[Within.Added],
      widened: Vector[Within.Widened],
      rescued: Vector[Inside],
      missing: Vector[Inside]
  ) {
    def changesTable: Boolean = added.nonEmpty || widened.nonEmpty

    def isEmpty: Boolean = !changesTable && rescued.isEmpty && missing.isEmpty

    /** The lists of the first level, each entry the field with what an entry of the list has. */
    private[delta] def json: Json = Json.obj(
      "added" -> Json.fromValues(added.map { a =>
        Json.fromFields(a.at.fields :+ ("type" -> typeOf(a.dataType)))
      }),
      "widened" -> Json.fromValues(widened.map { w =>
        Json.fromFields(w.at.fields ++ Seq("from" -> typeOf(w.from), "to" -> typeOf(w.to)))
      }),
      "rescued" -> Json.fromValues(rescued.map(at => Json.fromFields(at.fields))),
      "missing" -> Json.fromValues(missing.map(at => Json.fromFields(at.fields)))
    )
  }

  object Within {

    /** A field added within a column, with its type. */
    final case class Added(at: Inside, dataType: DataType)

    /** A field within a column whose type is widened, from the table's to the read's. */
    final case class Widened(at: Inside, from: DataType, to: DataType)

    val Empty: Within = Within(Vector.empty, Vector.empty, Vector.empty, Vector.empty)
  }

  val Unchanged: SchemaChange =
    SchemaChange(Vector.empty, Vector.empty, Vector.empty, Vector.empty, rescuedData = false)

  /** What a person is told of a change that is said by its counts, after them. */
  val ByItsCounts: String =
    "how many columns and fields within columns, and not which: the list of them is longer " +
      "than a commit says whole, and its commit says the same"

  private def typeOf(dataType: DataType): Json = Json.fromString(dataType.sql)
}
