package lakehouse.ingestion.engine.silver

import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.silver.SilverTableChange.Written
import org.apache.spark.sql.types._
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the rows of a write of Silver change of its table (ADR-0028 §12), by a table of cases,
 * with no table and no Spark: the columns as they are written, and what the commit records.
 */
final class SilverTableChangeSpec extends AnyFunSuite with Matchers with EitherValues {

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
    shape.columns shouldBe Table.fields.toVector.map(f => Written(f.name, f.dataType, Some(f.name)))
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
    shape.columns.last shouldBe Written("note", StringType, Some("note"))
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
      shape.columns(1) shouldBe Written("amount", IntegerType, Some("amount"))
      shape.change shouldBe change()
    }
    val decimals = schema("v" -> DecimalType(12, 2))
    SilverTableChange.decide(decimals, schema("v" -> DecimalType(10, 2))).value.columns shouldBe
      Vector(Written("v", DecimalType(12, 2), Some("v")))
  }

  test("a wider type widens the table, as Bronze widens it") {
    val rows = schema("order_id" -> LongType, "amount" -> LongType, "_source_id" -> StringType)
    val shape = SilverTableChange.decide(Table, rows).value

    shape.columns(1) shouldBe Written("amount", LongType, Some("amount"))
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

  test("a field added within a struct is another type, and is refused") {
    val before = schema("at" -> StructType(Seq(StructField("city", StringType))))
    val after = schema(
      "at" -> StructType(Seq(StructField("city", StringType), StructField("zip", StringType)))
    )
    SilverTableChange.decide(before, after).left.value.head should include(
      "at is STRUCT<city: STRING> in the table"
    )
    // And a field within it that is widened widens the column.
    val ints = schema("at" -> StructType(Seq(StructField("n", IntegerType))))
    val longs = schema("at" -> StructType(Seq(StructField("n", LongType))))
    SilverTableChange.decide(ints, longs).value.change.widened.map(_.column) shouldBe Vector("at")
  }

  test("a column is the one of the table by its name, case aside, under the name of the table") {
    val rows = schema("AMOUNT" -> IntegerType, "Order_Id" -> LongType, "_source_id" -> StringType)
    val shape = SilverTableChange.decide(Table, rows).value

    shape.columns shouldBe Vector(
      Written("order_id", LongType, Some("Order_Id")),
      Written("amount", IntegerType, Some("AMOUNT")),
      Written("_source_id", StringType, Some("_source_id"))
    )
    shape.change shouldBe change()
  }

  test("a name with what ends a line is said without it") {
    val rows = schema("bad\nname" -> StringType)
    val table = schema("bad\nname" -> IntegerType)
    SilverTableChange.decide(table, rows).left.value.head should not include "\n"
  }
}
