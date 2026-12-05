package lakehouse.ingestion.engine

import io.circe.Json
import lakehouse.ingestion.core.config.{ConfigVersion, Source}
import lakehouse.ingestion.core.control.Layer
import lakehouse.ingestion.engine.connector.ConnectorRegistry
import lakehouse.ingestion.engine.connector.ConnectorRegistrySpec.{Telling, Told}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the sequences of a source in Bronze are to the engine that runs them (ADR-0028 §1), of
 * what needs no table: their layer, what reads them, where they write, and the changes that
 * they cannot follow. How they write is shown where there is a table to write
 * (`IngestionServiceSpec`).
 */
final class LayerSequenceSpec extends AnyFunSuite with Matchers with EitherValues {

  private val orders: Source = Source
    .load(
      "shop.orders.yaml",
      """id: shop.orders
        |connector: { type: told, says: "of shop.orders" }
        |load: { mode: full }
        |keys: [order_id]
        |targets:
        |  bronze: { table: bronze/shop/orders }
        |  silver: { table: silver/shop/orders }
        |""".stripMargin,
      Seq(Told)
    )
    .value
    .value

  private val bound = ConnectorRegistry(new Telling(Told)).bind(orders)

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

  test("the sequences of a source in Bronze are of that layer, and of that source") {
    val bronze = LayerSequence.bronze(bound)

    bronze.layer shouldBe Layer.Bronze
    bronze.source shouldBe orders
  }

  test("they are read by the connector that the source is bound to, and by no other") {
    LayerSequence.bronze(bound).reads should be theSameInstanceAs bound
  }

  test("they write to the table of Bronze of the source, and not to that of Silver") {
    LayerSequence.bronze(bound).table.value shouldBe "bronze/shop/orders"
  }

  test("a batch of Bronze with no rows writes nothing, and its point is after its commit") {
    val bronze = LayerSequence.bronze(bound)

    // Unless its plan is its source whole, which this connector says of none
    // (`EmptySnapshotSpec`).
    bronze.writesNoRows(Json.obj("of" -> Json.fromString("shop.orders"))) shouldBe false
    bronze.afterItsCommit shouldBe FaultPoint.AfterBronzeCommit
  }

  test("what a run says of Bronze is what it said before a layer said it of itself") {
    val bronze = LayerSequence.bronze(bound)

    // The words that a refusal of a run into Bronze has, whole: they are an operator's to act
    // on, and a run into another layer has its own in their place.
    bronze.tableField shouldBe "targets.bronze.table"
    bronze.named shouldBe "Bronze"
    bronze.setApartAs shouldBe
      "as records that could not be parsed or that are not as their source writes them"
    bronze.otherWayOn shouldBe
      ". To go on under the new one, an operator resets the state of the source with " +
      "reset-state and a reason, setting its watermark (--watermark), forgetting it " +
      "(--forget-watermark) or keeping it (--keep-watermark); its configuration is then the " +
      "one that later runs are compared with"
  }

  test("they cannot follow a change that breaks Bronze, and can follow one of Silver alone") {
    val bronze = LayerSequence.bronze(bound)

    bronze.cannotFollow(change(breaksBronze = true, breaksSilver = false)) shouldBe true
    bronze.cannotFollow(change(breaksBronze = true, breaksSilver = true)) shouldBe true
    bronze.cannotFollow(change(breaksBronze = false, breaksSilver = true)) shouldBe false
    bronze.cannotFollow(change(breaksBronze = false, breaksSilver = false)) shouldBe false
  }
}
