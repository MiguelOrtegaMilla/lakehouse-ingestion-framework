package lakehouse.ingestion.engine.delta

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{lit, map_entries, struct, transform, when}
import org.apache.spark.sql.types._

/**
 * Whether a row given to a `MERGE` has the values of the row of its key in the table (discovery
 * §17, P12.0): a condition on the two, column by column, which may err only towards rows that
 * are not the same. A row taken for the same is not written, and a reader of the table never
 * sees what it lost; one taken for another where it is the same is written as it was, as every
 * row was before P12.0.
 *
 * '''A value is compared by `<=>`''', where `<=>` tells apart whatever two values a reader can:
 * a whole number, a decimal of the type of its column, a boolean, a date, a moment, bytes and a
 * text of the collation of its kind (`StringType`). '''A double or a float, by its text''':
 * `<=>` takes -0.0 for 0.0, which the text tells apart, and NaN for NaN, which no function of
 * Spark tells apart, nor does the text (`DeltaMergeContractSpec`). '''A struct and an array, by
 * the same rule for each value within them''', as deep as they go; a struct that is not there is
 * not one with nothing in its fields, which its form says. '''A map, by its entries in their
 * order''': `<=>` takes no map, and two of the same entries in another order are written.
 * '''A value of any other type is never the same''': a variant, a text of another collation, or
 * a type that Spark adds after this was written.
 */
private[delta] object SameValues {

  /**
   * @param columns the columns to compare, by their names and types in the rows given: each the
   *   type that the table has, but for those that it does not have and those that it has as
   *   another type
   * @param added the columns that the rows given add to the table: where they have nothing, the
   *   row will have nothing, and they are the same
   * @param other the columns whose type in the table is another, as where the rows add a field
   *   within them: never the same, in the batch that changes them
   * @param ofTheTable a column of the row of the table, by its name
   * @param ofTheChange a column of the row given, by its name
   */
  def of(
      columns: Seq[StructField],
      added: Set[String],
      other: Set[String],
      ofTheTable: String => Column,
      ofTheChange: String => Column
  ): Column =
    // Joined as a tree, and not one after the other: a table of some hundreds of columns is
    // otherwise a condition that Spark cannot analyse (`Conditions`).
    Conditions.all(columns.map { field =>
      if (added.contains(field.name)) ofTheChange(field.name).isNull
      else if (other.contains(field.name) || !comparable(field.dataType)) lit(false)
      else
        form(ofTheTable(field.name), field.dataType) <=>
          form(ofTheChange(field.name), field.dataType)
    })

  /** Whether `<=>` tells apart any two values of a type that a reader can, as they are. */
  private def plain(kind: DataType): Boolean = kind match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType |
        TimestampNTZType | BinaryType | StringType | _: DecimalType =>
      true
    case kind: StructType => kind.fields.forall(field => plain(field.dataType))
    case ArrayType(element, _) => plain(element)
    case _ => false
  }

  /** Whether a value of a type has a form that `<=>` tells apart as a reader can. */
  private def comparable(kind: DataType): Boolean = kind match {
    case _ if plain(kind) => true
    case FloatType | DoubleType => true
    case kind: StructType => kind.fields.forall(field => comparable(field.dataType))
    case ArrayType(element, _) => comparable(element)
    case MapType(key, value, _) => comparable(key) && comparable(value)
    case _ => false
  }

  /** What is compared of a value of a type that is `comparable`. */
  private def form(value: Column, kind: DataType): Column = kind match {
    case _ if plain(kind) => value
    case FloatType | DoubleType => value.cast(StringType)
    case kind: StructType =>
      val fields = kind.fields.toSeq.map(field =>
        form(value.getField(field.name), field.dataType).as(field.name)
      )
      when(value.isNull, lit(null)).otherwise(struct(fields: _*))
    case ArrayType(element, _) => transform(value, form(_, element))
    case MapType(key, entry, _) =>
      transform(
        map_entries(value),
        e =>
          struct(
            form(e.getField("key"), key).as("key"),
            form(e.getField("value"), entry).as("value")
          )
      )
    case _ => throw new IllegalArgumentException(s"a value of ${kind.sql} has no form to compare")
  }
}
