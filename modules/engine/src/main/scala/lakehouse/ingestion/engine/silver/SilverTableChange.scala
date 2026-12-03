package lakehouse.ingestion.engine.silver

import java.util.Locale

import scala.collection.mutable

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.engine.bronze.{SchemaDecision, Shapes}
import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.delta.SchemaChange.{Inside, Step, Within}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructField, StructType}
import org.apache.spark.sql.{Column => SparkColumn, DataFrame}

/**
 * What the rows of a write of Silver change of its table (ADR-0028 §12), decided with no I/O, as
 * those of Bronze are (ADR-0025 §1): of the schema of the table and that of the rows alone. The
 * policy of the source was applied in Bronze, and Silver follows what Bronze took, by the rule of
 * Bronze within a struct as well (ADR-0027): a field within a struct, the elements of an array and
 * the values of a map are held to the table as a column is.
 *
 *  - '''A column that the table does not have is added''', in the commit of the rows, after
 *    those of the table; and a field that a struct of the table does not have, at the end of its
 *    struct.
 *  - '''A column of the table that the rows do not have''', as one that another source added,
 *    has nothing in them; and so has a field of a struct of the table that the rows lack.
 *  - '''A type narrower than that of the table''' is cast to it, with every value kept.
 *  - '''A type wider''' widens the table (`SchemaDecision.widens`, the widenings that the engine
 *    makes in Bronze), leaf by leaf within a struct, with type widening turned on first where the
 *    table does not have it (`BatchAppend`, ADR-0025 §4). Only a rebuild meets one: a range of
 *    Bronze within which a column was widened is not read as change data (§2).
 *  - '''Any other type is refused''', for good, with both types: a change of kind, as a struct
 *    where the table has a number, and a change of the key of a map that is no widening, a field
 *    added to a struct that is a key among them (ADR-0027 §2). '''But in the rebuild of a table
 *    that one source writes''', which overwrites the table whole (§9, §13): the column is written
 *    as the rows have it, whole, and the write gives the table the schema of its rows
 *    (`SchemaChange.replacesSchema`).
 *
 * Columns, and the fields of a struct, are told apart by their names, case aside, and keep the
 * names that the table has them under. A value is given the type that it is written of by the
 * names of its fields, and never by a cast from a struct of other fields or of the same in
 * another order, which Spark makes by place (`Shapes`, ADR-0027 §3).
 */
object SilverTableChange {

  /**
   * A column of the rows as they are written.
   *
   * @param name its name in the table, or in the rows for one that the table does not have
   * @param dataType the type that it is written as
   * @param from the column of the rows that it is of, with its type in them; none, for a column
   *   of the table that the rows do not have, which has nothing in them
   */
  final case class Written(name: String, dataType: DataType, from: Option[StructField]) {

    def value: SparkColumn =
      from
        .fold(lit(null).cast(dataType)) { column =>
          Shapes.byName(col(quoted(column.name)), column.dataType, dataType)
        }
        .as(name)
  }

  /**
   * The rows as they are written, and what they change of the table.
   *
   * @param columns those of the table in its order, and then those that the rows add
   * @param change what the commit of the rows records: the columns added, those widened, and
   *   those that the rows do not have; and the same of the fields within them, by their paths
   */
  final case class Shape(columns: Vector[Written], change: SchemaChange) {

    def of(rows: DataFrame): DataFrame = rows.select(columns.map(_.value): _*)
  }

  /**
   * @param table the schema of the table as the write found it
   * @param rows that of the rows of the write
   * @param retypes whether the write gives a column of the table another type, which no
   *   widening gives: the rebuild of a table that one source writes, which overwrites it whole
   *   with the schema of its rows (ADR-0028 §9). Such a column is then written as the rows have
   *   it, and nothing within it is told apart
   * @return the rows as they are written; or why the table does not take them, a column or a
   *   field within one and its two types each, with nothing in them that ends a line
   */
  def decide(
      table: StructType,
      rows: StructType,
      retypes: Boolean = false
  ): Either[Vector[String], Shape] = {
    val ofTheRows = rows.fields.map(field => keyOf(field.name) -> field).toMap
    val ofTheTable = table.fields.map(field => keyOf(field.name)).toSet

    val compared = table.fields.toVector.map { there =>
      ofTheRows.get(keyOf(there.name)) match {
        case None => Kept(Written(there.name, there.dataType, None))
        case Some(field) =>
          val within = new Compared(there.name)
          val dataType = within(there.dataType, field.dataType, Vector.empty)
          if (retypes && within.refused.nonEmpty)
            Kept(
              Written(there.name, field.dataType, Some(field)),
              retyped = Some(SchemaChange.Widening(there.name, there.dataType, field.dataType))
            )
          else Kept(Written(there.name, dataType, Some(field)), Some(within))
      }
    }
    val all = compared.flatMap(_.within)
    val refused = all.flatMap(_.refused)
    if (refused.nonEmpty) Left(refused)
    else {
      val added = rows.fields.toVector.filterNot(field => ofTheTable(keyOf(field.name)))
      val (ofTheColumns, ofTheirFields) = all.flatMap(_.widened).partition(_.at.path.isEmpty)
      Right(
        Shape(
          compared.map(_.written) ++ added.map(f => Written(f.name, f.dataType, Some(f))),
          SchemaChange(
            added = added.map(f => StructField(f.name, f.dataType)),
            widened = ofTheColumns.map(w => SchemaChange.Widening(w.at.column, w.from, w.to)),
            rescued = Vector.empty,
            missing = compared.collect { case Kept(Written(name, _, None), _, _) => name },
            rescuedData = false,
            within = Within(
              all.flatMap(_.added),
              ofTheirFields,
              Vector.empty,
              all.flatMap(_.missing)
            ),
            retyped = compared.flatMap(_.retyped)
          )
        )
      )
    }
  }

  /**
   * A column of the table as the rows are written: what they have of it, and what that changes.
   *
   * @param within what is changed within it, or refused, field by field
   * @param retyped the type that it is given in place of its own, which no widening gives
   */
  final private case class Kept(
      written: Written,
      within: Option[Compared] = None,
      retyped: Option[SchemaChange.Widening] = None
  )

  /**
   * A column of the rows against its column of the table, at every depth, by the rule that Bronze
   * holds a field to under `add`, `"null"` and `widen` (ADR-0027 §2): the type that the rows are
   * written of, and what they change or what is refused, each field by its path.
   *
   * @param column its name in the table
   */
  final private class Compared(column: String) {
    val added: mutable.ArrayBuffer[Within.Added] = mutable.ArrayBuffer.empty
    val widened: mutable.ArrayBuffer[Within.Widened] = mutable.ArrayBuffer.empty
    val missing: mutable.ArrayBuffer[Inside] = mutable.ArrayBuffer.empty
    val refused: mutable.ArrayBuffer[String] = mutable.ArrayBuffer.empty

    /** The type of the table, widened and with the fields added, that the rows are written of. */
    def apply(table: DataType, of: DataType, path: Vector[Step]): DataType = (table, of) match {
      case _ if SchemaDecision.sameType(table, of) => table
      case (t: StructType, r: StructType) => struct(t, r, path)
      case (ArrayType(te, tNulls), ArrayType(re, rNulls)) =>
        ArrayType(apply(te, re, path :+ Step.Element), tNulls || rNulls)
      case (MapType(tk, tv, tNulls), MapType(rk, rv, rNulls)) =>
        MapType(
          leaf(tk, rk, path :+ Step.Key),
          apply(tv, rv, path :+ Step.Value),
          tNulls || rNulls
        )
      case _ => leaf(table, of, path)
    }

    /**
     * A leaf, or a key: the type of the table, of which a narrower type is cast and is no change;
     * a wider one, widened; any other, refused. A key is a leaf, so that a change of it that is
     * no widening is refused, a field added to a struct that is a key among them (ADR-0027 §2).
     */
    private def leaf(table: DataType, of: DataType, path: Vector[Step]): DataType =
      if (SchemaDecision.sameType(table, of) || SchemaDecision.widens(of, table)) table
      else if (SchemaDecision.widens(table, of)) {
        widened += Within.Widened(Inside(column, path), table, of)
        of
      } else {
        refused += s"${subject(path)} is ${typed(table)} in the table, and ${typed(of)} in the " +
          "rows, which is no widening of either"
        table
      }

    /**
     * The fields of the table, in its order, each against the field of its name in the rows, or
     * with nothing in it; then the fields of the rows that the table does not have, in their
     * order, added at the end of the struct.
     */
    private def struct(table: StructType, of: StructType, path: Vector[Step]): DataType = {
      val ofTheRows = of.fields.map(f => keyOf(f.name) -> f).toMap
      val kept = table.fields.toVector.map { there =>
        val at = path :+ Step.Field(there.name)
        ofTheRows.get(keyOf(there.name)) match {
          case Some(field) =>
            there.copy(
              dataType = apply(there.dataType, field.dataType, at),
              nullable = there.nullable || field.nullable
            )
          case None =>
            missing += Inside(column, at)
            there
        }
      }
      val inTheTable = table.fields.map(f => keyOf(f.name)).toSet
      val more = of.fields.toVector.filterNot(f => inTheTable(keyOf(f.name))).map { field =>
        added += Within.Added(Inside(column, path :+ Step.Field(field.name)), field.dataType)
        field.copy(nullable = true)
      }
      StructType(kept ++ more)
    }

    /** The column, or a field within it by its path (ADR-0027 §6). */
    private def subject(path: Vector[Step]): String =
      if (path.isEmpty) Text.printable(column) else s"the field ${Inside(column, path).shown}"
  }

  private def keyOf(name: String): String = name.toLowerCase(Locale.ROOT)

  private def typed(of: DataType): String = Text.printable(of.sql)

  private def quoted(name: String): String = s"`${name.replace("`", "``")}`"
}
