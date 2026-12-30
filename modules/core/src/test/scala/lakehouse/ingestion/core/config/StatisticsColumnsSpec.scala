package lakehouse.ingestion.core.config

import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The columns that the tables of a source keep statistics of (ADR-0035). */
final class StatisticsColumnsSpec extends AnyFunSuite with Matchers with EitherValues {

  private val Orders =
    """id: sales.orders
      |connector:
      |  type: jdbc
      |  connection:
      |    url: "jdbc:postgresql://localhost:5432/sales"
      |    user: sales_ro
      |    password: { secretRef: "env:SALES_RO_PASSWORD" }
      |    tls: { mode: disable }
      |  table: public.orders
      |load: { mode: incremental, watermark: { column: UpdatedAt } }
      |keys: [OrderId, line]
      |targets:
      |  bronze: { table: bronze/sales/orders }
      |  silver: { table: silver/sales/orders }
      |""".stripMargin

  private def source(text: String): Source = Source.load("source.yaml", text).value.value

  private val OfTheEngine = Seq(
    "_run_id",
    "_batch_seq",
    "_ingested_at",
    "_source_file",
    "_source_file_size",
    "_source_file_modified_at",
    "_source_id",
    "_source_order",
    "_bronze_version",
    "_is_deleted",
    "_deleted_at"
  )

  test("the columns of the engine keep statistics, but for the one that keeps values of a row") {
    // What a row had and its table has no column for is values of the source, as they came.
    StatisticsColumns.OfTheEngine shouldBe OfTheEngine
    StatisticsColumns.OfTheEngine should not contain EngineColumns.RescuedData
    (EngineColumns.All ++ EngineColumns.OfSilver).diff(StatisticsColumns.OfTheEngine) shouldBe
      Seq(EngineColumns.RescuedData)
  }

  test("the watermark column is named as its table has it, under the rename that takes it") {
    // The source names the column as it has it, which is what a batch is read by; Bronze has
    // it under the name of its rename, and Silver under what it makes of that one.
    val renamed = source(Orders + "schema:\n  renames: { UpdatedAt: ChangedAt }\n")
    StatisticsColumns.ofBronze(renamed) shouldBe OfTheEngine ++ Seq("OrderId", "line", "ChangedAt")
    StatisticsColumns.ofSilver(renamed) shouldBe
      OfTheEngine ++ Seq("order_id", "line", "changed_at")
    // In another case, as a rename takes a column (P9.11).
    val inAnotherCase = source(Orders + "schema:\n  renames: { updatedat: ChangedAt }\n")
    StatisticsColumns.ofBronze(inAnotherCase) shouldBe
      OfTheEngine ++ Seq("OrderId", "line", "ChangedAt")
    // A rename of another column changes nothing of it.
    val another = source(Orders + "schema:\n  renames: { Note: remark }\n")
    StatisticsColumns.ofBronze(another) shouldBe OfTheEngine ++ Seq("OrderId", "line", "UpdatedAt")
  }

  test("a source keeps statistics of its keys and its watermark column, and of what it says") {
    val orders = source(Orders)
    StatisticsColumns.ofBronze(orders) shouldBe OfTheEngine ++ Seq("OrderId", "line", "UpdatedAt")
    // By the names that Silver gives them.
    StatisticsColumns.ofSilver(orders) shouldBe
      OfTheEngine ++ Seq("order_id", "line", "updated_at")

    // And of the columns that the source says, after them: no other column of it.
    val said = source(
      Orders + "columns:\n  OrderDay: { statistics: true }\n  amount: { statistics: true }\n" +
        "  note: {}\n  line: { statistics: true }\n"
    )
    StatisticsColumns.ofBronze(said) shouldBe
      OfTheEngine ++ Seq("OrderId", "line", "UpdatedAt", "OrderDay", "amount")
    StatisticsColumns.ofSilver(said) shouldBe
      OfTheEngine ++ Seq("order_id", "line", "updated_at", "order_day", "amount")
    // A source that is loaded whole has no watermark column, and one with no keys has none.
    val whole = source(
      Orders
        .replace(
          "load: { mode: incremental, watermark: { column: UpdatedAt } }",
          "load: { mode: full }"
        )
        .replace("keys: [OrderId, line]\n", "")
        .replace("  silver: { table: silver/sales/orders }\n", "")
    )
    StatisticsColumns.ofBronze(whole) shouldBe OfTheEngine
  }

  test("no column that a source says is of a person, or hides, keeps statistics") {
    // A key that is personal data, and one that Silver hides, whichever the case of its name:
    // their least and greatest values are values of them, in Bronze as they came.
    val personal = source(
      Orders + "columns:\n  orderid: { pii: customer_number }\n  LINE: { silver: { mask: hmac } }\n" +
        "  amount: { statistics: true }\n"
    )
    StatisticsColumns.ofBronze(personal) shouldBe OfTheEngine ++ Seq("UpdatedAt", "amount")
    StatisticsColumns.ofSilver(personal) shouldBe OfTheEngine ++ Seq("updated_at", "amount")
    // And they are the ones that a table which says that it keeps them is told to keep no
    // longer, by the names that they have in each table.
    StatisticsColumns.notOfBronze(personal) shouldBe Seq("LINE", "orderid")
    StatisticsColumns.notOfSilver(personal) shouldBe Seq("line", "orderid")
    StatisticsColumns.notOfBronze(source(Orders)) shouldBe empty
    // A watermark column is none that a source says is of a person: its value is kept in a
    // column of the engine, with its statistics, and the configuration refuses it (`SourceSpec`).
    Source
      .load("source.yaml", Orders + "columns:\n  updatedat: { pii: last_seen }\n")
      .isLeft shouldBe true
  }
}
