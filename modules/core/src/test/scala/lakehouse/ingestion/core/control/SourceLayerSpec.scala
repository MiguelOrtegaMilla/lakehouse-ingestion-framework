package lakehouse.ingestion.core.control

import lakehouse.ingestion.core.config.{ConfigVersion, Source}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues}

/**
 * What a layer is for a source: its table there, and the changes of its configuration that the
 * layer cannot follow (ADR-0008, ADR-0028 §1, §13).
 */
final class SourceLayerSpec extends AnyFunSuite with Matchers with EitherValues with OptionValues {

  private def source(targets: String): Source =
    Source
      .load(
        "source.yaml",
        s"""id: sales.orders
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "jdbc:postgresql://localhost:5432/sales"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.orders
           |load: { mode: full }
           |keys: [order_id]
           |targets:
           |$targets
           |""".stripMargin
      )
      .value
      .value

  private def change(breaksBronze: Boolean, breaksSilver: Boolean): ConfigVersion.BreakingChange =
    ConfigVersion.BreakingChange(
      of = "source",
      field = "a.field",
      was = "one",
      is = "another",
      consequence = "what was made of it was made of the other",
      breaksBronze = breaksBronze,
      breaksSilver = breaksSilver
    )

  test("the table of a source in a layer is the one that its targets name for the layer") {
    val both = source(
      """  bronze: { table: bronze/sales/orders }
        |  silver: { table: silver/sales/orders }""".stripMargin
    )

    SourceLayer.table(both, Layer.Bronze).value.value shouldBe "bronze/sales/orders"
    SourceLayer.table(both, Layer.Silver).value.value shouldBe "silver/sales/orders"
  }

  test("a source with no table of Silver has none there, and has its table of Bronze") {
    val bronzeAlone = source("  bronze: { table: bronze/sales/orders }")

    SourceLayer.table(bronzeAlone, Layer.Silver) shouldBe None
    SourceLayer.table(bronzeAlone, Layer.Bronze).value.value shouldBe "bronze/sales/orders"
  }

  test("a layer cannot follow the changes that break it, and no other") {
    val cases = for {
      bronze <- Seq(true, false)
      silver <- Seq(true, false)
    } yield change(bronze, silver)

    cases.foreach { one =>
      withClue(s"breaksBronze=${one.breaksBronze}, breaksSilver=${one.breaksSilver}: ") {
        SourceLayer.cannotFollow(one, Layer.Bronze) shouldBe one.breaksBronze
        SourceLayer.cannotFollow(one, Layer.Silver) shouldBe one.breaksSilver
      }
    }
  }
}
