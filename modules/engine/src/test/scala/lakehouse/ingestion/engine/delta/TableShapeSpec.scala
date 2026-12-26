package lakehouse.ingestion.engine.delta

import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** What a table says of the columns that it keeps statistics of, and what it is told (ADR-0035). */
final class TableShapeSpec extends AnyFunSuite with Matchers {

  private val Property = TableShape.StatisticsProperty

  test("the columns that a table says are parted by commas, but for one within grave accents") {
    TableShape.statisticsIn(Map.empty) shouldBe None
    TableShape.statisticsIn(Map("delta.enableChangeDataFeed" -> "true")) shouldBe None
    TableShape.statisticsIn(Map(Property -> "id,_source_id")) shouldBe Some(Seq("id", "_source_id"))
    // As an operator may write them, and as the engine does.
    TableShape.statisticsIn(Map(Property -> " id , `with,comma`,`t``ick,x`, a.`b.c` ,")) shouldBe
      Some(Seq("id", "`with,comma`", "`t``ick,x`", "a.`b.c`"))
    TableShape.statisticsIn(Map(Property -> "")) shouldBe Some(Nil)
  }

  test("a name is given to a table within grave accents, whatever it has in it") {
    TableShape.statisticsName("order_id") shouldBe "`order_id`"
    TableShape.statisticsName("with.dot") shouldBe "`with.dot`"
    TableShape.statisticsName("t`ick") shouldBe "`t``ick`"
    TableShape.statisticsWith(None, Seq("_run_id", "a.b")) shouldBe "`_run_id`,`a.b`"
    // What the table said stays as it said it, and the columns come after.
    TableShape.statisticsWith(Some(Seq("id", "s.`f`")), Seq("later")) shouldBe "id,s.`f`,`later`"
  }

  test("a table keeps statistics of a number, a date, a moment or a text, and of nothing else") {
    val kept = Seq(
      ByteType,
      ShortType,
      IntegerType,
      LongType,
      FloatType,
      DoubleType,
      DecimalType(12, 2),
      DateType,
      TimestampType,
      TimestampNTZType,
      StringType
    )
    kept.filterNot(TableShape.keepsStatisticsOf) shouldBe empty
    val notKept = Seq[DataType](
      BooleanType,
      BinaryType,
      ArrayType(IntegerType),
      MapType(StringType, IntegerType),
      StructType(Seq(StructField("a", IntegerType))),
      NullType
    )
    notKept.filter(TableShape.keepsStatisticsOf) shouldBe empty
  }

  test("of the columns that a source wants, a table is told those that it can keep them of") {
    val schema = StructType(
      Seq(
        StructField("Order_Id", LongType),
        StructField("amount", DecimalType(12, 2)),
        StructField("_source_id", StringType),
        StructField("_is_deleted", BooleanType),
        StructField("payload", BinaryType),
        StructField("day", DateType)
      )
    )
    // By the name that the table has it under, case aside; none that it does not have, none of
    // a type that Delta keeps no statistics of, and none that it is partitioned by.
    val wanted = Seq("_source_id", "_is_deleted", "order_id", "ORDER_ID", "payload", "later", "day")
    TableShape.statisticsOf(wanted, schema, Nil) shouldBe Seq("_source_id", "Order_Id", "day")
    TableShape.statisticsOf(wanted, schema, Seq("_SOURCE_ID", "day")) shouldBe Seq("Order_Id")
    TableShape.statisticsOf(Nil, schema, Nil) shouldBe Nil
  }

  test("a table is told the columns that it does not say, and none that it says already") {
    val columns = Seq("_run_id", "Order_Id", "with.dot")
    // A table that says nothing is told them all.
    TableShape.statisticsNotSaid(None, columns) shouldBe columns
    TableShape.statisticsNotSaid(Some(Nil), columns) shouldBe columns
    // Said with grave accents or without, case aside.
    TableShape.statisticsNotSaid(Some(Seq("`_RUN_ID`", "order_id")), columns) shouldBe
      Seq("with.dot")
    TableShape.statisticsNotSaid(Some(Seq("`with.dot`", "_run_id", "`Order_Id`")), columns) shouldBe
      Nil
    // A field within a column is not the column.
    TableShape.statisticsNotSaid(Some(Seq("with.dot")), Seq("with")) shouldBe Seq("with")
  }

  test(
    "an entry names a column, or a field within one, by parts that a dot outside accents parts"
  ) {
    TableShape.statisticsPath("id") shouldBe Seq("id")
    TableShape.statisticsPath("`with.dot`") shouldBe Seq("with.dot")
    TableShape.statisticsPath("`t``ick`") shouldBe Seq("t`ick")
    TableShape.statisticsPath("a.`b.c`.d") shouldBe Seq("a", "b.c", "d")
    TableShape.statisticsPath(" a . b ") shouldBe Seq("a", "b")
    // Each name that the engine writes is read back as it was.
    Seq("order_id", "with.dot", "t`ick", "a``b", "`", "Ünï-côde").foreach { name =>
      TableShape.statisticsPath(TableShape.statisticsName(name)) shouldBe Seq(name)
    }
  }

  test("an entry is of a column where it names it, or a field within it, case aside") {
    TableShape.statisticsWithin("id", "ID") shouldBe true
    TableShape.statisticsWithin("`Id`", "id") shouldBe true
    TableShape.statisticsWithin("customer.`e.mail`", "Customer") shouldBe true
    // Of a field within another column, and of a column whose name only starts so, it is not.
    TableShape.statisticsWithin("order.customer", "customer") shouldBe false
    TableShape.statisticsWithin("customer_id", "customer") shouldBe false
    TableShape.statisticsWithin("`customer.id`", "customer") shouldBe false
  }

  test("a table can say an entry where it has it, of a type that keeps statistics, unpartitioned") {
    val schema = StructType(
      Seq(
        StructField("Id", LongType),
        StructField("flag", BooleanType),
        StructField("with.dot", StringType),
        StructField(
          "s",
          StructType(Seq(StructField("f", IntegerType), StructField("g", BinaryType)))
        )
      )
    )
    def said(entry: String, partitionedBy: String*): Boolean =
      TableShape.canSayStatisticsOf(entry, schema, partitionedBy)

    Seq("id", "`ID`", "`with.dot`", "s", "s.f", "`s`.`F`").filterNot(said(_)) shouldBe empty
    // What the table does not have, a type that keeps none, and a field of one that has none.
    Seq("gone", "flag", "with.dot", "s.g", "s.h", "id.x").filter(said(_)) shouldBe empty
    // And none that the table is partitioned by: a field within a column is not the column.
    said("`Id`", "ID") shouldBe false
    said("s.f", "f") shouldBe true
  }
}
