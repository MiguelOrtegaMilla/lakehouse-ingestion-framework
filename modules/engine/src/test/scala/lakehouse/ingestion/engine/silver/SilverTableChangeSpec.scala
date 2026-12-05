package lakehouse.ingestion.engine.silver

import lakehouse.ingestion.engine.bronze.SchemaDecision
import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.delta.SchemaChange.{Inside, Step, Within}
import lakehouse.ingestion.engine.silver.SilverTableChange.Written
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * What the rows of a write of Silver change of its table (ADR-0028 §12), by a table of cases,
 * with no table and no Spark: the columns as they are written, and what the commit records.
 */
final class SilverTableChangeSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with OptionValues {

  private def schema(fields: (String, DataType)*): StructType =
    StructType(fields.map { case (name, t) => StructField(name, t) })

  private val Table =
    schema("order_id" -> LongType, "amount" -> IntegerType, "_source_id" -> StringType)

  private def change(
      added: Seq[(String, DataType)] = Nil,
      widened: Seq[SchemaChange.Widening] = Nil,
      missing: Seq[String] = Nil
  ): SchemaChange =
    SchemaChange(
      added.map { case (n, t) => StructField(n, t) }.toVector,
      widened.toVector,
      Vector.empty,
      missing.toVector,
      rescuedData = false
    )

  test("rows of the schema of the table are written as they are, and change nothing") {
    val shape = SilverTableChange.decide(Table, Table).value
    shape.columns shouldBe Table.fields.toVector.map(f => Written(f.name, f.dataType, Some(f)))
    shape.change shouldBe change()
    shape.change.changesTable shouldBe false
  }

  test("a column of the rows that the table does not have is added, after those of the table") {
    val rows = schema(
      "note" -> StringType,
      "order_id" -> LongType,
      "amount" -> IntegerType,
      "_source_id" -> StringType
    )
    val shape = SilverTableChange.decide(Table, rows).value

    shape.columns.map(_.name) shouldBe Seq("order_id", "amount", "_source_id", "note")
    shape.columns.last shouldBe Written("note", StringType, Some(StructField("note", StringType)))
    shape.change shouldBe change(added = Seq("note" -> StringType))
    shape.change.changesTable shouldBe true
  }

  test("a column of the table that the rows do not have has nothing in them") {
    val rows = schema("order_id" -> LongType, "_source_id" -> StringType)
    val shape = SilverTableChange.decide(Table, rows).value

    shape.columns(1) shouldBe Written("amount", IntegerType, None)
    shape.change shouldBe change(missing = Seq("amount"))
    // Nothing of the table changes: Delta is not told to merge into its schema.
    shape.change.changesTable shouldBe false
  }

  test("a narrower type is cast to that of the table, and changes nothing of it") {
    Seq(ShortType, ByteType).foreach { narrower =>
      val rows = schema("order_id" -> LongType, "amount" -> narrower, "_source_id" -> StringType)
      val shape = SilverTableChange.decide(Table, rows).value
      shape.columns(1) shouldBe
        Written("amount", IntegerType, Some(StructField("amount", narrower)))
      shape.change shouldBe change()
    }
    val decimals = schema("v" -> DecimalType(12, 2))
    SilverTableChange.decide(decimals, schema("v" -> DecimalType(10, 2))).value.columns shouldBe
      Vector(Written("v", DecimalType(12, 2), Some(StructField("v", DecimalType(10, 2)))))
  }

  test("a wider type widens the table, as Bronze widens it") {
    val rows = schema("order_id" -> LongType, "amount" -> LongType, "_source_id" -> StringType)
    val shape = SilverTableChange.decide(Table, rows).value

    shape.columns(1) shouldBe Written("amount", LongType, Some(StructField("amount", LongType)))
    shape.change shouldBe change(widened =
      Seq(SchemaChange.Widening("amount", IntegerType, LongType))
    )
    shape.change.widens shouldBe true
    shape.change.changesTable shouldBe true

    val decimals = SilverTableChange
      .decide(schema("v" -> DecimalType(10, 2)), schema("v" -> DecimalType(12, 2)))
      .value
    decimals.change.widened shouldBe Vector(
      SchemaChange.Widening("v", DecimalType(10, 2), DecimalType(12, 2))
    )
  }

  test("any other type is refused, with the column and both types, every one at once") {
    val rows =
      schema("order_id" -> StringType, "amount" -> DecimalType(10, 2), "_source_id" -> StringType)
    SilverTableChange.decide(Table, rows).left.value shouldBe Vector(
      "order_id is BIGINT in the table, and STRING in the rows, which is no widening of either",
      "amount is INT in the table, and DECIMAL(10,2) in the rows, which is no widening of either"
    )
    // A decimal of a smaller scale is no widening, nor one of fewer digits before its point.
    SilverTableChange
      .decide(schema("v" -> DecimalType(10, 2)), schema("v" -> DecimalType(10, 0)))
      .isLeft shouldBe true
    SilverTableChange
      .decide(schema("v" -> DecimalType(10, 2)), schema("v" -> DecimalType(10, 3)))
      .isLeft shouldBe true
  }

  // ---------------------------------------------------------------------------------------------
  // Within a struct, an array and a map, as Bronze holds a field (ADR-0027)
  // ---------------------------------------------------------------------------------------------

  private def at(column: String, path: Step*): Inside = Inside(column, path.toVector)

  private def field(name: String): Step = Step.Field(name)

  /** A struct of a column, an array of such structs, and a map of them by text. */
  private def nested(struct: StructType): StructType =
    schema("s" -> struct, "l" -> ArrayType(struct), "m" -> MapType(StringType, struct))

  private def typesOf(shape: SilverTableChange.Shape): Vector[DataType] =
    shape.columns.map(_.dataType)

  test("a field that the rows add within a struct, an array or a map is added at its end") {
    val shape = SilverTableChange
      .decide(
        nested(schema("a" -> IntegerType)),
        nested(schema("b" -> StringType, "a" -> IntegerType))
      )
      .value

    // Each column is written of the type of the table, with the field at the end of its struct.
    typesOf(shape) shouldBe nested(schema("a" -> IntegerType, "b" -> StringType)).map(_.dataType)
    shape.change.added shouldBe empty
    shape.change.within.added shouldBe Vector(
      Within.Added(at("s", field("b")), StringType),
      Within.Added(at("l", Step.Element, field("b")), StringType),
      Within.Added(at("m", Step.Value, field("b")), StringType)
    )
    shape.change.changesTable shouldBe true
    shape.change.summary shouldBe
      "added s.b (STRING), l.{element}.b (STRING), m.{value}.b (STRING)"
  }

  test("a field of the table that the rows lack has nothing in them, and changes nothing") {
    val table = schema("a" -> IntegerType, "b" -> StringType)
    val shape = SilverTableChange.decide(nested(table), nested(schema("a" -> IntegerType))).value

    typesOf(shape) shouldBe nested(table).map(_.dataType)
    shape.change.within.missing shouldBe Vector(
      at("s", field("b")),
      at("l", Step.Element, field("b")),
      at("m", Step.Value, field("b"))
    )
    shape.change.changesTable shouldBe false
  }

  test("fields in another order or case are those of the table, made again under its names") {
    val table = schema("a" -> IntegerType, "b" -> StringType)
    val rows = schema("B" -> StringType, "a" -> IntegerType)
    val shape = SilverTableChange.decide(nested(table), nested(rows)).value

    typesOf(shape) shouldBe nested(table).map(_.dataType)
    shape.change shouldBe change()
    // Each is made again by the names of its fields, from the type that the rows have it of: a
    // cast would give each value to the field in its place (ADR-0027 §3).
    shape.columns.map(_.from.value.dataType) shouldBe nested(rows).map(_.dataType)
    SchemaDecision.castsByPlace(rows, table) shouldBe false
  }

  test("a field within a struct is widened by its leaf, beside one that the rows add") {
    val shape = SilverTableChange
      .decide(nested(schema("n" -> IntegerType)), nested(schema("n" -> LongType, "x" -> DateType)))
      .value

    typesOf(shape) shouldBe nested(schema("n" -> LongType, "x" -> DateType)).map(_.dataType)
    shape.change.widened shouldBe empty
    shape.change.within.widened shouldBe Vector(
      Within.Widened(at("s", field("n")), IntegerType, LongType),
      Within.Widened(at("l", Step.Element, field("n")), IntegerType, LongType),
      Within.Widened(at("m", Step.Value, field("n")), IntegerType, LongType)
    )
    shape.change.within.added.map(_.at.shown) shouldBe
      Vector("s.x", "l.{element}.x", "m.{value}.x")
    shape.change.widens shouldBe true

    // A narrower leaf is cast to the type of the table, and changes nothing of it.
    val narrower = SilverTableChange
      .decide(nested(schema("n" -> LongType)), nested(schema("n" -> ShortType)))
      .value
    typesOf(narrower) shouldBe nested(schema("n" -> LongType)).map(_.dataType)
    narrower.change shouldBe change()
  }

  test("the key of a map is widened as a leaf is, and any other change of it is refused") {
    val ints = schema("m" -> MapType(IntegerType, StringType))
    SilverTableChange
      .decide(ints, schema("m" -> MapType(LongType, StringType)))
      .value
      .change
      .within
      .widened shouldBe Vector(Within.Widened(at("m", Step.Key), IntegerType, LongType))

    // A field more in a struct that is a key could make two keys one, or one key two.
    val keyed = schema("m" -> MapType(schema("a" -> IntegerType), StringType))
    val more = schema("m" -> MapType(schema("a" -> IntegerType, "b" -> StringType), StringType))
    SilverTableChange.decide(keyed, more).left.value shouldBe Vector(
      "the field m.{key} is STRUCT<a: INT> in the table, and STRUCT<a: INT, b: STRING> in the " +
        "rows, which is no widening of either"
    )
  }

  test("a field of another type is refused by its path, with both types, every one at once") {
    val table = schema(
      "s" -> schema("a" -> IntegerType, "b" -> schema("c" -> StringType)),
      "l" -> ArrayType(IntegerType)
    )
    val rows = schema(
      "s" -> schema("a" -> schema("x" -> IntegerType), "b" -> schema("c" -> DateType)),
      "l" -> schema("x" -> IntegerType)
    )
    SilverTableChange.decide(table, rows).left.value shouldBe Vector(
      "the field s.a is INT in the table, and STRUCT<x: INT> in the rows, which is no widening " +
        "of either",
      "the field s.b.c is STRING in the table, and DATE in the rows, which is no widening of " +
        "either",
      "l is ARRAY<INT> in the table, and STRUCT<x: INT> in the rows, which is no widening of " +
        "either"
    )
  }

  test("in the rebuild of a table of one source, a column of another type is as the rows have it") {
    val rows =
      schema("order_id" -> StringType, "amount" -> DecimalType(10, 2), "_source_id" -> StringType)
    val shape = SilverTableChange.decide(Table, rows, retypes = true).value

    shape.columns shouldBe rows.fields.toVector.map(f => Written(f.name, f.dataType, Some(f)))
    shape.change.retyped shouldBe Vector(
      SchemaChange.Widening("order_id", LongType, StringType),
      SchemaChange.Widening("amount", IntegerType, DecimalType(10, 2))
    )
    shape.change.replacesSchema shouldBe true
    shape.change.changesTable shouldBe true
    shape.change.summary shouldBe
      "retyped order_id (BIGINT to STRING), amount (INT to DECIMAL(10,2))"
    shape.change.json.noSpaces should endWith(
      """"retyped":[{"name":"order_id","from":"BIGINT","to":"STRING"},""" +
        """{"name":"amount","from":"INT","to":"DECIMAL(10,2)"}]}"""
    )
    // In any other write, refused.
    SilverTableChange.decide(Table, rows).left.value should have size 2
  }

  test("a struct with a field of another kind is given another type whole, and nothing within it") {
    val table = schema("s" -> schema("a" -> IntegerType, "b" -> StringType))
    val rows = schema("s" -> schema("a" -> schema("x" -> IntegerType), "c" -> StringType))
    val shape = SilverTableChange.decide(table, rows, retypes = true).value

    shape.columns.map(_.dataType) shouldBe Vector(rows("s").dataType)
    shape.change.retyped.map(_.column) shouldBe Vector("s")
    // The field added and the one missing are of the type of before, which is no more.
    shape.change.within shouldBe Within.Empty
    // A column that a widening or a field more changes is no other type: the table is merged.
    val widened = SilverTableChange
      .decide(nested(schema("n" -> IntegerType)), nested(schema("n" -> LongType)), retypes = true)
      .value
    widened.change.retyped shouldBe empty
    widened.change.replacesSchema shouldBe false
  }

  test("a column is the one of the table by its name, case aside, under the name of the table") {
    val rows = schema("AMOUNT" -> IntegerType, "Order_Id" -> LongType, "_source_id" -> StringType)
    val shape = SilverTableChange.decide(Table, rows).value

    shape.columns shouldBe Vector(
      Written("order_id", LongType, Some(StructField("Order_Id", LongType))),
      Written("amount", IntegerType, Some(StructField("AMOUNT", IntegerType))),
      Written("_source_id", StringType, Some(StructField("_source_id", StringType)))
    )
    shape.change shouldBe change()
  }

  test("a name with what ends a line is said without it") {
    val rows = schema("bad\nname" -> StringType)
    val table = schema("bad\nname" -> IntegerType)
    SilverTableChange.decide(table, rows).left.value.head should not include "\n"
  }
}
