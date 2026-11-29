package lakehouse.ingestion.engine.bronze

import java.util.Locale

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{lit, struct, transform, transform_values, when}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

/**
 * A value given another type by the names of its fields (ADR-0027 §3): what gives the rows of a
 * batch the shape of their table, and the groups of files of a batch the type of the batch
 * before they are joined (ADR-0027 §4). One way, in one place.
 */
object Shapes {

  /**
   * A struct is made again with the fields of the type, in its order, each from the field of its
   * name, case aside, or with nothing in it; an array element by element; a map value by value,
   * its keys cast. Never a cast from a struct of other fields or of the same fields in another
   * order: Spark casts a struct by the place of its fields, and would give each value to another
   * field (`SparkNestedTypesContractSpec`). A null stays null. A value that a cast gives the type
   * with each value in its field is cast, and nothing else (`SchemaDecision.castsByPlace`).
   *
   * @param of the type that the value is of
   */
  def byName(value: Column, of: DataType, to: DataType): Column =
    if (SchemaDecision.castsByPlace(of, to)) value.cast(to)
    else
      (of, to) match {
        case (r: StructType, t: StructType) =>
          val ofTheValue = r.fields.map(f => keyOf(f.name) -> f).toMap
          val fields = t.fields.toSeq.map { field =>
            ofTheValue
              .get(keyOf(field.name))
              .fold(lit(null).cast(field.dataType)) { had =>
                byName(value.getField(had.name), had.dataType, field.dataType)
              }
              .as(field.name)
          }
          when(value.isNull, lit(null).cast(t)).otherwise(struct(fields: _*))
        case (ArrayType(re, _), ArrayType(te, _)) => transform(value, byName(_, re, te))
        case (MapType(_, rv, _), MapType(_, tv, _)) =>
          transform_values(value, (_, v) => byName(v, rv, tv)).cast(to)
        case _ => value.cast(to)
      }

  private def keyOf(name: String): String = name.toLowerCase(Locale.ROOT)
}
