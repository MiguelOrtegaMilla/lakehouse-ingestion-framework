package lakehouse.ingestion.core.config

import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Which other sources of a configuration write the table of Silver of a source (ADR-0028 §9):
 * none, and its rebuild overwrites the whole table; any, and it overwrites the rows of its
 * source alone.
 */
final class SilverTableWritersSpec extends AnyFunSuite with Matchers with EitherValues {

  private def source(
      id: String,
      silver: Option[String],
      enabled: Boolean = true,
      bronze: Option[String] = None
  ): Source =
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |enabled: $enabled
           |connector: { type: file, path: ${id.replace('.', '_')}, format: csv }
           |load: { mode: new_files }
           |keys: [id]
           |targets:
           |  bronze: { table: ${bronze.getOrElse(s"bronze/${id.replace('.', '/')}")} }
           |${silver.fold("")(table => s"  silver: { table: $table, partition_by: [_source_id] }")}
           |""".stripMargin
      )
      .value
      .value

  private val orders = source("shop.orders", Some("silver/shop/sales"))
  private val returns = source("shop.returns", Some("silver/shop/sales"))
  private val paused = source("shop.paused", Some("silver/shop/sales"), enabled = false)
  private val stock = source("shop.stock", Some("silver/shop/stock"))
  private val raw = source("shop.raw", None)
  private val all = Seq(orders, returns, paused, stock, raw)

  test("the other sources that name the table of Silver of a source, disabled ones among them") {
    Configuration.writingTheSilverOf(orders, all).map(_.value) shouldBe
      Vector("shop.returns", "shop.paused")
    Configuration.writingTheSilverOf(paused, all).map(_.value) shouldBe
      Vector("shop.orders", "shop.returns")
  }

  test("none, for a table that one source names, and for a source with no table of Silver") {
    Configuration.writingTheSilverOf(stock, all) shouldBe empty
    Configuration.writingTheSilverOf(raw, all) shouldBe empty
  }

  test("the other sources that name the table of Bronze of a source, disabled ones among them") {
    val madrid = source("shop.madrid", None, bronze = Some("bronze/shop/visits"))
    val lisbon = source("shop.lisbon", None, bronze = Some("bronze/shop/visits"))
    val closed = source("shop.closed", None, enabled = false, bronze = Some("bronze/shop/visits"))
    val every = all ++ Seq(madrid, lisbon, closed)

    Configuration.writingTheBronzeOf(madrid, every).map(_.value) shouldBe
      Vector("shop.lisbon", "shop.closed")
    Configuration.writingTheBronzeOf(closed, every).map(_.value) shouldBe
      Vector("shop.madrid", "shop.lisbon")
    // A table that one source names; and what writes a table of Silver says nothing of it.
    Configuration.writingTheBronzeOf(orders, every) shouldBe empty
    Configuration.writingTheBronzeOf(returns, every) shouldBe empty
  }
}
