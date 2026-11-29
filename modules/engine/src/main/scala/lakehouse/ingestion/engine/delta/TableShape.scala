package lakehouse.ingestion.engine.delta

import org.apache.spark.sql.types.StructType

/**
 * What a write is shaped against: the schema of a table, with the columns of the engine and its
 * metadata, and whether the table widens types (ADR-0025 §4), as of one snapshot.
 *
 * @param version the version of the snapshot: what the commit of the write names as its base,
 *   and is refused for where a commit after it may have changed the table (ADR-0026)
 */
final case class TableShape(
    schema: StructType,
    typeWidening: TableShape.TypeWidening,
    version: Long
)

object TableShape {

  /** The base that a write names where there was no table: the version before the first. */
  val NoTable: Long = -1L

  /** The property of a table of Delta that lets a write widen the type of a column. */
  val TypeWideningProperty = "delta.enableTypeWidening"

  /** What the table says of `delta.enableTypeWidening`. */
  sealed trait TypeWidening

  object TypeWidening {

    /** Nothing: a table that never widened, which the first widening turns it on for. */
    case object Unset extends TypeWidening

    /** On: a write widens a column by `mergeSchema`. */
    case object On extends TypeWidening

    /**
     * Set to anything but true, which an operator does: the engine never turns it on again. Delta
     * does not set it when the feature is taken off a table (`DROP FEATURE`): it takes the
     * property away, and the table is then as one that never widened (P9.1).
     */
    case object Off extends TypeWidening
  }
}
