package lakehouse.ingestion.engine.silver

import lakehouse.ingestion.core.config.{ColumnSpec, EngineColumns, Source}
import org.apache.spark.sql.types._
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the columns of a source in Bronze are in Silver (ADR-0028 §3, §8, §10, §11), by a table of
 * cases: of a configuration and a schema, with no session of Spark and no table.
 */
final class SilverSchemaSpec extends AnyFunSuite with Matchers with EitherValues {

  /** A source with a table of Silver, of what a case says of it. */
  private def source(
      keys: String = "order_id",
      load: String = "{ mode: full }",
      deletes: String = "",
      columns: String = "",
      renames: String = "",
      takes: String = "",
      partitionBy: String = ""
  ): Source =
    Source
      .load(
        "shop.orders.yaml",
        s"""id: shop.orders
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "jdbc:postgresql://localhost:5432/shop"
           |    user: shop_ro
           |    password: { secretRef: "env:SHOP_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.orders
           |load: $load
           |keys: [$keys]
           |${if (deletes.isEmpty) "" else s"deletes: { strategy: deleted_flag, column: $deletes }"}
           |${if (renames.isEmpty) "" else s"schema: { renames: { $renames } }"}
           |${if (columns.isEmpty) "" else s"columns: { $columns }"}
           |targets:
           |  bronze: { table: bronze/shop/orders }
           |  silver: { table: silver/shop/orders${if (takes.isEmpty) ""
          else s", columns: $takes"}${if (partitionBy.isEmpty) ""
          else s", partition_by: [$partitionBy]"} }
           |""".stripMargin
      )
      .value
      .value

  private val ByWatermark =
    """{ mode: incremental, watermark: { column: updated_at, safety_margin: 1m } }"""

  /** The schema of a table of Bronze: the columns of its source, and then those of the engine. */
  private def bronze(columns: (String, DataType)*): StructType =
    StructType(
      columns.map { case (name, kind) => StructField(name, kind) } ++
        EngineColumns.All.map(StructField(_, StringType))
    )

  private def taken(schema: SilverSchema): Seq[(String, String, DataType)] =
    schema.columns.map(column => (column.bronze, column.name, column.kind))

  // ---------------------------------------------------------------------------------------------
  // The columns that Silver takes, and their names
  // ---------------------------------------------------------------------------------------------

  test("Silver takes every column of the source, in the order of Bronze, by its name in Silver") {
    val schema = SilverSchema
      .of(
        source(keys = "OrderId"),
        bronze(
          "OrderId" -> LongType,
          "customerEmail" -> StringType,
          "Amount-EUR" -> DecimalType(12, 2),
          "lines" -> ArrayType(StructType(Seq(StructField("SKU", StringType))))
        )
      )
      .value

    taken(schema) shouldBe Seq(
      ("OrderId", "order_id", LongType),
      ("customerEmail", "customer_email", StringType),
      ("Amount-EUR", "amount_eur", DecimalType(12, 2)),
      // A struct, an array and a map are taken as they are: the names inside are theirs.
      ("lines", "lines", ArrayType(StructType(Seq(StructField("SKU", StringType)))))
    )
    schema.keys shouldBe Vector("OrderId")
    schema.order shouldBe None
    schema.deleted shouldBe None
    // A column with no type declared is as Bronze has it: no value of it is set apart.
    schema.columns.map(_.read.declared).distinct shouldBe Vector(None)
    schema.columns.map(_.read.cast).distinct shouldBe Vector(SilverCast.kept)
    schema.columns.map(_.mask).distinct shouldBe Vector(None)
  }

  test("no column of the engine in Bronze is taken, and what was rescued is not") {
    val schema =
      SilverSchema.of(source(), bronze("order_id" -> LongType, "note" -> StringType)).value

    schema.columns.map(_.bronze) shouldBe Vector("order_id", "note")
    EngineColumns.All should contain(EngineColumns.RescuedData)
  }

  test("a key is a column of Bronze by its name there, case aside") {
    SilverSchema
      .of(source(keys = "order_id, line"), bronze("ORDER_ID" -> LongType, "Line" -> IntegerType))
      .value
      .keys shouldBe Vector("ORDER_ID", "Line")
  }

  test("where Silver takes the columns that are declared, it takes the keys and those alone") {
    val schema = SilverSchema
      .of(
        source(
          takes = "declared",
          // One that says only what the column holds is declared, and so is one not there yet.
          columns = "email: { pii: email }, amount: { silver: { type: \"decimal(12,2)\" } }, " +
            "phone: { pii: phone }"
        ),
        bronze(
          "added_by_the_source" -> StringType,
          "EMAIL" -> StringType,
          "amount" -> StringType,
          "order_id" -> LongType
        )
      )
      .value

    taken(schema) shouldBe Seq(
      ("EMAIL", "email", StringType),
      ("amount", "amount", DecimalType(12, 2)),
      ("order_id", "order_id", LongType)
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Types and masks
  // ---------------------------------------------------------------------------------------------

  test("a column has the type that its source declares, and says as what a value may fail") {
    val schema = SilverSchema
      .of(
        source(columns =
          "amount: { silver: { type: \"decimal(12,2)\" } }, " +
            "day: { silver: { type: date, format: dd/MM/yyyy } }, " +
            "units: { silver: { type: long } }, " +
            "total: { silver: { type: \"decimal(12,2)\" } }"
        ),
        bronze(
          "order_id" -> LongType,
          "amount" -> StringType,
          "day" -> StringType,
          "units" -> IntegerType,
          // The type that it has already: nothing to cast, and nothing that can fail.
          "total" -> DecimalType(12, 2)
        )
      )
      .value

    schema.columns.map(column => (column.bronze, column.kind, column.read.declared)) shouldBe Seq(
      ("order_id", LongType, None),
      ("amount", DecimalType(12, 2), Some("decimal(12,2)")),
      ("day", DateType, Some("date (dd/MM/yyyy)")),
      ("units", LongType, Some("long")),
      ("total", DecimalType(12, 2), None)
    )
    schema.columns.find(_.bronze == "total").map(_.read.cast) shouldBe Some(SilverCast.kept)
  }

  test("a column under hmac is text in its table, and one under redact keeps its type") {
    val schema = SilverSchema
      .of(
        source(columns =
          "email: { pii: email, silver: { mask: hmac } }, " +
            "customer: { silver: { type: long, mask: hmac } }, " +
            "born: { silver: { type: date, mask: redact } }, " +
            "notes: { silver: { mask: redact } }"
        ),
        bronze(
          "order_id" -> LongType,
          "email" -> StringType,
          "customer" -> StringType,
          "born" -> StringType,
          "notes" -> MapType(StringType, StringType)
        )
      )
      .value

    schema.columns.map(column => (column.bronze, column.mask, column.kind, column.read.to)) shouldBe
      Seq(
        ("order_id", None, LongType, LongType),
        ("email", Some(ColumnSpec.Mask.Hmac), StringType, StringType),
        // Typed first, and then hashed: the type says what its text is.
        ("customer", Some(ColumnSpec.Mask.Hmac), StringType, LongType),
        ("born", Some(ColumnSpec.Mask.Redact), DateType, DateType),
        (
          "notes",
          Some(ColumnSpec.Mask.Redact),
          MapType(StringType, StringType),
          MapType(StringType, StringType)
        )
      )
  }

  // ---------------------------------------------------------------------------------------------
  // The order of a row, and the column that marks one deleted
  // ---------------------------------------------------------------------------------------------

  test("the order of a row of a source with a watermark is the moment that its column says") {
    val schema = SilverSchema
      .of(
        source(load = ByWatermark),
        bronze("order_id" -> LongType, "Updated_At" -> TimestampType)
      )
      .value

    schema.order shouldBe Some(
      SilverSchema.Read("Updated_At", TimestampType, SilverCast.kept, TimestampType, None)
    )
    // And the column is a column of Silver as any other.
    taken(schema) should contain(("Updated_At", "updated_at", TimestampType))
  }

  test("a source with no watermark has no order of its own") {
    SilverSchema
      .of(source(), bronze("order_id" -> LongType, "updated_at" -> TimestampType))
      .value
      .order shouldBe None
  }

  test("the order is read where Silver does not take its column") {
    val schema = SilverSchema
      .of(
        source(load = ByWatermark, takes = "declared"),
        bronze("order_id" -> LongType, "updated_at" -> TimestampType)
      )
      .value

    schema.columns.map(_.bronze) shouldBe Vector("order_id")
    schema.order.map(_.column) shouldBe Some("updated_at")
    schema.reads.map(_.column) shouldBe Vector("order_id", "updated_at")
  }

  test("the watermark column is looked for under the name that a rename gives it in Bronze") {
    SilverSchema
      .of(
        source(load = ByWatermark, renames = "updated_at: modified_at"),
        bronze("order_id" -> LongType, "modified_at" -> TimestampType)
      )
      .value
      .order
      .map(_.column) shouldBe Some("modified_at")
  }

  test("a watermark column of another time of the source is read as the moment that it is") {
    def order(kind: DataType, columns: String = ""): SilverSchema.Read =
      SilverSchema
        .of(
          source(load = ByWatermark, columns = columns),
          bronze("order_id" -> LongType, "updated_at" -> kind)
        )
        .value
        .order
        .get

    // Text, of a load of before: as ISO 8601 writes a moment, or by the format declared.
    order(StringType).declared shouldBe Some("timestamp")
    order(StringType).to shouldBe TimestampType
    order(
      StringType,
      "updated_at: { silver: { type: timestamp, format: \"dd/MM/yyyy HH:mm:ss\" } }"
    ).declared shouldBe Some("timestamp (dd/MM/yyyy HH:mm:ss)")
    // The column may be a date in Silver, and the order of its row is its moment still.
    val asDate = SilverSchema
      .of(
        source(load = ByWatermark, columns = "updated_at: { silver: { type: date } }"),
        bronze("order_id" -> LongType, "updated_at" -> TimestampType)
      )
      .value
    asDate.order.map(_.to) shouldBe Some(TimestampType)
    asDate.columns.find(_.bronze == "updated_at").map(_.kind) shouldBe Some(DateType)
    asDate.reads.map(read => read.column -> read.to) shouldBe
      Vector("order_id" -> LongType, "updated_at" -> DateType, "updated_at" -> TimestampType)
    // One with no zone is taken as UTC, and a date is its first moment.
    order(TimestampNTZType).to shouldBe TimestampType
    order(DateType).to shouldBe TimestampType
  }

  test("the column that marks a deleted row is read as the boolean, date or timestamp it is") {
    def deleted(kind: DataType, columns: String = "", takes: String = ""): SilverSchema =
      SilverSchema
        .of(
          source(deletes = "removed", columns = columns, takes = takes),
          bronze("order_id" -> LongType, "removed" -> kind)
        )
        .value

    deleted(BooleanType).deleted shouldBe Some(
      SilverSchema.Read("removed", BooleanType, SilverCast.kept, BooleanType, None)
    )
    deleted(TimestampType).deleted.map(_.to) shouldBe Some(TimestampType)
    deleted(TimestampNTZType).deleted.map(_.to) shouldBe Some(TimestampNTZType)
    deleted(DateType).deleted.map(_.to) shouldBe Some(DateType)
    // Text in Bronze, it is the type that its source declares for it.
    val declared = deleted(StringType, "removed: { silver: { type: boolean } }")
    declared.deleted.map(read => (read.to, read.declared)) shouldBe
      Some((BooleanType, Some("boolean")))
    // One read for the column and for the mark, since they are the same.
    declared.reads.map(_.column) shouldBe Vector("order_id", "removed")
    // And it is read where Silver does not take it.
    val apart = deleted(BooleanType, takes = "declared")
    apart.columns.map(_.bronze) shouldBe Vector("order_id")
    apart.deleted.map(_.column) shouldBe Some("removed")
  }

  // ---------------------------------------------------------------------------------------------
  // What is refused, before a row is read
  // ---------------------------------------------------------------------------------------------

  private val WayOn =
    "A source that Bronze has not read yet gives the column another name there " +
      "(schema.renames). A table of Bronze that has the column already keeps it under the " +
      "name that it has: Silver leaves it out where it takes the columns that are declared " +
      "(targets.silver.columns: declared) and this one is not"

  private def refused(source: Source, columns: (String, DataType)*): Vector[String] =
    SilverSchema.of(source, bronze(columns: _*)).left.value

  test("a source with no table of Silver has no columns in it") {
    val bronzeOnly = source()
    refused(
      bronzeOnly.copy(targets = bronzeOnly.targets.copy(silver = None)),
      "order_id" -> LongType
    ) shouldBe
      Vector("shop.orders has no table of Silver (targets.silver)")
  }

  test("a key that Bronze does not have is refused") {
    refused(source(keys = "order_id, line"), "order_id" -> LongType) shouldBe Vector(
      "keys: line is no column that the table of Bronze has of its source, and a row of Silver " +
        "is told from another by it"
    )
  }

  test("a source with no key has no row of Silver to tell from another") {
    refused(source().copy(keys = Vector.empty), "order_id" -> LongType) shouldBe
      Vector("keys: the source names none, and Silver keeps one row for each key")
  }

  test("two columns that come to one name in Silver are refused, each named") {
    refused(
      source(),
      "order_id" -> LongType,
      "OrderId" -> LongType,
      "Order-ID" -> StringType,
      "customerEmail" -> StringType,
      "customer_email" -> StringType
    ) shouldBe Vector(
      s"customerEmail, customer_email are one name in Silver, customer_email, and a table has " +
        s"one column of a name. $WayOn",
      s"order_id, OrderId, Order-ID are one name in Silver, order_id, and a table has one " +
        s"column of a name. $WayOn"
    )
  }

  test("and are not where Silver takes one of them alone") {
    SilverSchema
      .of(source(takes = "declared"), bronze("order_id" -> LongType, "OrderId" -> LongType))
      .value
      .columns
      .map(_.bronze) shouldBe Vector("order_id")
  }

  test("a column that comes to a name of the engine's is refused") {
    refused(
      source(),
      "order_id" -> LongType,
      "_isDeleted" -> BooleanType,
      "__run_id" -> StringType,
      // One that a table had before the name was the engine's.
      "_bronze_version" -> LongType
    ) shouldBe Vector(
      s"_isDeleted is _is_deleted in Silver, which is a name of the engine's: a column of " +
        s"every row, which no column of a source may be. $WayOn",
      s"__run_id is _run_id in Silver, which is a name of the engine's: a column of every " +
        s"row, which no column of a source may be. $WayOn",
      s"_bronze_version is _bronze_version in Silver, which is a name of the engine's: a " +
        s"column of every row, which no column of a source may be. $WayOn"
    )
  }

  test("a type that no value of the column in Bronze is, is refused with both") {
    refused(
      source(columns =
        "placed: { silver: { type: int } }, flags: { silver: { type: boolean } }, " +
          "lines: { silver: { type: string } }, price: { silver: { type: string } }"
      ),
      "order_id" -> LongType,
      "placed" -> TimestampType,
      "flags" -> IntegerType,
      "lines" -> ArrayType(StringType),
      "price" -> DoubleType
    ) shouldBe Vector(
      "columns.placed.silver.type is int, and placed is a timestamp in Bronze: no value of " +
        "that is an int as Silver types a column. The type that the column has is kept where " +
        "none is declared",
      "columns.flags.silver.type is boolean, and flags is an int in Bronze: no value of that " +
        "is a boolean as Silver types a column. The type that the column has is kept where " +
        "none is declared",
      "columns.lines.silver.type is string, and lines is an array<string> in Bronze: no value " +
        "of that is a string as Silver types a column. The type that the column has is kept " +
        "where none is declared",
      "columns.price.silver.type is string, and price is a double in Bronze: no value of that " +
        "is a string as Silver types a column. The type that the column has is kept where " +
        "none is declared"
    )
  }

  test("a format is of a column that is text in Bronze") {
    refused(
      source(columns = "day: { silver: { type: date, format: dd/MM/yyyy } }"),
      "order_id" -> LongType,
      "day" -> DateType
    ) shouldBe Vector(
      "columns.day.silver.format: day is a date in Bronze, and a format says how a text is " +
        "read: it is of a column that is text in Bronze"
    )
  }

  test("hmac is of a value that is written as text one way") {
    def masked(kind: DataType, columns: String = "v: { silver: { mask: hmac } }") =
      SilverSchema.of(source(columns = columns), bronze("order_id" -> LongType, "v" -> kind))

    Seq(StringType, LongType, ShortType, BooleanType, DateType, DecimalType(12, 2)).foreach {
      kind => withClue(kind)(masked(kind).isRight shouldBe true)
    }
    Seq[DataType](
      DoubleType,
      FloatType,
      TimestampType,
      TimestampNTZType,
      BinaryType,
      ArrayType(StringType),
      MapType(StringType, StringType),
      StructType(Seq(StructField("a", StringType)))
    ).foreach(kind => withClue(kind)(masked(kind).isLeft shouldBe true))
    masked(DoubleType).left.value shouldBe Vector(
      "columns.v.silver.mask is hmac, and v is a double: hmac is of a value that is written as " +
        "text one way, which a text, a whole number, a decimal, a boolean and a date are. " +
        "redact hides a column of any type"
    )
    // By the type that Silver gives the column, and not the one that Bronze has.
    masked(StringType, "v: { silver: { type: double, mask: hmac } }").isLeft shouldBe true
    masked(DoubleType, "v: { silver: { type: \"decimal(12,2)\", mask: hmac } }").isRight shouldBe
      true
    // And redact hides any.
    masked(DoubleType, "v: { silver: { mask: redact } }").isRight shouldBe true
  }

  test("a watermark column that Bronze does not have, or that is no moment, is refused") {
    refused(source(load = ByWatermark), "order_id" -> LongType) shouldBe Vector(
      "load.watermark.column: updated_at is no column that the table of Bronze has of its " +
        "source, and its value is the order of a row. A table that was loaded with no " +
        "watermark has it from its first batch with one"
    )
    refused(source(load = ByWatermark), "order_id" -> LongType, "updated_at" -> LongType) shouldBe
      Vector(
        "load.watermark.column: updated_at is a bigint in Bronze, which is no moment, and the " +
          "order of a row is the moment that the column says"
      )
  }

  test("a mask on the watermark column under the name of its rename is refused") {
    // The file names the column as its source has it, and the mask by its name in Bronze: no
    // reading of the file alone puts the two together.
    refused(
      source(
        load = ByWatermark,
        renames = "updated_at: modified_at",
        columns = "modified_at: { silver: { mask: redact } }"
      ),
      "order_id" -> LongType,
      "modified_at" -> TimestampType
    ) shouldBe Vector(
      "columns.modified_at.silver.mask is redact, and modified_at is the watermark column " +
        "(load.watermark.column), under the name that Bronze has it by: its value is the " +
        "order of a row, which Silver keeps as it is"
    )
  }

  test("a column that marks a deleted row and is no boolean, date or timestamp is refused") {
    refused(source(deletes = "removed"), "order_id" -> LongType) shouldBe Vector(
      "deletes.column: removed is no column that the table of Bronze has of its source"
    )
    refused(source(deletes = "removed"), "order_id" -> LongType, "removed" -> StringType) shouldBe
      Vector(
        "deletes.column: removed is text in Silver, and a column that marks a deleted row is " +
          "a boolean, which says so by true, or a date or a timestamp, which says so by " +
          "having a value. A column that is text in Bronze declares which " +
          "(columns.removed.silver.type)"
      )
    refused(
      source(deletes = "removed"),
      "order_id" -> LongType,
      "removed" -> IntegerType
    ).head should
      startWith("deletes.column: removed is an int in Silver")
  }

  test("every reason is said at once") {
    val reasons = refused(
      source(
        keys = "order_id, line",
        load = ByWatermark,
        deletes = "removed",
        columns = "day: { silver: { type: date } }"
      ),
      "order_id" -> LongType,
      "OrderId" -> LongType,
      "day" -> LongType,
      "removed" -> StringType
    )

    reasons.map(_.takeWhile(_ != ' ')) shouldBe Vector(
      "keys:",
      "columns.day.silver.type",
      "order_id,",
      "load.watermark.column:",
      "deletes.column:"
    )
  }

  // ---------------------------------------------------------------------------------------------
  // What the table is partitioned by
  // ---------------------------------------------------------------------------------------------

  test("a table is partitioned by its columns as Silver names them, in their order") {
    val schema = SilverSchema
      .of(
        source(keys = "OrderId, OrderDay", partitionBy = "_source_id, OrderDay"),
        bronze("OrderId" -> LongType, "OrderDay" -> DateType, "amount" -> StringType)
      )
      .value

    schema.partitionBy shouldBe Vector(EngineColumns.SourceId, "order_day")
    // A table that its source does not partition is partitioned by nothing.
    SilverSchema
      .of(source(), bronze("order_id" -> LongType))
      .value
      .partitionBy shouldBe empty
  }

  test("a column of the partitioning is found by its name in Bronze, case aside") {
    SilverSchema
      .of(
        source(keys = "order_id, order_day", partitionBy = "order_day"),
        bronze("ORDER_ID" -> LongType, "Order_Day" -> DateType)
      )
      .value
      .partitionBy shouldBe Vector("order_day")
  }

  test("a table is not partitioned by a column that Silver does not take of Bronze") {
    val refused = SilverSchema
      .of(
        source(keys = "order_id, order_day", partitionBy = "_source_id, order_day"),
        bronze("order_id" -> LongType)
      )
      .left
      .value

    refused should contain(
      "targets.silver.partition_by[1]: order_day is no column that Silver takes of the table " +
        "of Bronze of its source, and a table is partitioned by columns that its rows have"
    )
  }
}
