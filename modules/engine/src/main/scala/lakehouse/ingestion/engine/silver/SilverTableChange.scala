package lakehouse.ingestion.engine.silver

import java.util.Locale

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.engine.bronze.SchemaDecision
import lakehouse.ingestion.engine.delta.SchemaChange
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.sql.{Column => SparkColumn, DataFrame}

/**
 * What the rows of a write of Silver change of its table (ADR-0028 §12), decided with no I/O, as
 * those of Bronze are (ADR-0025 §1): of the schema of the table and that of the rows alone. The
 * policy of the source was applied in Bronze, and Silver follows what Bronze took.
 *
 *  - '''A column that the table does not have is added''', in the commit of the rows, after
 *    those of the table.
 *  - '''A column of the table that the rows do not have''', as one that another source of the
 *    table added, has nothing in them.
 *  - '''A type narrower than that of the table''' is cast to it, with every value kept.
 *  - '''A type wider''' widens the table (`SchemaDecision.widens`, the widenings that the engine
 *    makes in Bronze), with type widening turned on first where the table does not have it
 *    (`BatchAppend`, ADR-0025 §4). Only a rebuild meets one: a range of Bronze within which a
 *    column was widened is not read as change data (§2).
 *  - '''Any other type is refused''', for good, with both types: a field added within a struct
 *    among them. The rebuild of a table of one source that writes the table with the schema of
 *    its rows is P10.10's.
 *
 * Columns are told apart by their names, case aside, and a column of the table keeps the name
 * that the table has it under.
 */
object SilverTableChange {

  /**
   * A column of the rows as they are written.
   *
   * @param name its name in the table, or in the rows for one that the table does not have
   * @param dataType the type that it is written as
   * @param from the column of the rows that it is of; none, for a column of the table that the
   *   rows do not have, which has nothing in them
   */
  final case class Written(name: String, dataType: DataType, from: Option[String]) {

    def value: SparkColumn =
      from.fold(lit(null).cast(dataType))(column => col(quoted(column)).cast(dataType)).as(name)
  }

  /**
   * The rows as they are written, and what they change of the table.
   *
   * @param columns those of the table in its order, and then those that the rows add
   * @param change what the commit of the rows records: the columns added, those widened, and
   *   those that the rows do not have
   */
  final case class Shape(columns: Vector[Written], change: SchemaChange) {

    def of(rows: DataFrame): DataFrame = rows.select(columns.map(_.value): _*)
  }

  /**
   * @param table the schema of the table as the write found it
   * @param rows that of the rows of the write
   * @return the rows as they are written; or why the table does not take them, a column and its
   *   two types each, with nothing in them that ends a line
   */
  def decide(table: StructType, rows: StructType): Either[Vector[String], Shape] = {
    val ofTheRows = rows.fields.map(field => keyOf(field.name) -> field).toMap
    val ofTheTable = table.fields.map(field => keyOf(field.name)).toSet

    val decided: Vector[Either[String, (Written, Option[SchemaChange.Widening])]] =
      table.fields.toVector.map { there =>
        ofTheRows.get(keyOf(there.name)) match {
          case None => Right(Written(there.name, there.dataType, None) -> None)
          case Some(field) if SchemaDecision.sameType(there.dataType, field.dataType) =>
            Right(Written(there.name, there.dataType, Some(field.name)) -> None)
          // Narrower in the rows: cast to the type of the table.
          case Some(field) if SchemaDecision.widens(field.dataType, there.dataType) =>
            Right(Written(there.name, there.dataType, Some(field.name)) -> None)
          // Wider in the rows: the table is widened to it.
          case Some(field) if SchemaDecision.widens(there.dataType, field.dataType) =>
            Right(
              Written(there.name, field.dataType, Some(field.name)) ->
                Some(SchemaChange.Widening(there.name, there.dataType, field.dataType))
            )
          case Some(field) =>
            Left(
              s"${Text.printable(there.name)} is ${typed(there.dataType)} in the table, and " +
                s"${typed(field.dataType)} in the rows, which is no widening of either"
            )
        }
      }
    val refused = decided.collect { case Left(reason) => reason }
    if (refused.nonEmpty) Left(refused)
    else {
      val kept = decided.collect { case Right(done) => done }
      val added = rows.fields.toVector.filterNot(field => ofTheTable(keyOf(field.name)))
      Right(
        Shape(
          kept.map(_._1) ++ added.map(f => Written(f.name, f.dataType, Some(f.name))),
          SchemaChange(
            added = added.map(f => StructField(f.name, f.dataType)),
            widened = kept.flatMap(_._2),
            rescued = Vector.empty,
            missing = kept.collect { case (Written(name, _, None), _) => name },
            rescuedData = false
          )
        )
      )
    }
  }

  private def keyOf(name: String): String = name.toLowerCase(Locale.ROOT)

  private def typed(of: DataType): String = Text.printable(of.sql)

  private def quoted(name: String): String = s"`${name.replace("`", "``")}`"
}
