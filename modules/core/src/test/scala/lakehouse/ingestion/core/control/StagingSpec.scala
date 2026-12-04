package lakehouse.ingestion.core.control

import lakehouse.ingestion.core.config.{RelativePath, SourceId}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Where the staging of a source is, and that no configuration names it. */
final class StagingSpec extends AnyFunSuite with Matchers with EitherValues {

  private def source(id: String): SourceId = SourceId.parse(id).value

  test("the staging of a source is a table of its own, under a directory of the engine") {
    Staging.table(source("sales.orders"), Layer.Silver).value shouldBe
      "_staging/silver/sales.orders"
    Staging.table(source("sales.orders"), Layer.Silver).segments shouldBe
      Vector("_staging", "silver", "sales.orders")
    Staging.table(source("a_1.b2.x_c"), Layer.Silver).value shouldBe "_staging/silver/a_1.b2.x_c"
    // Two sources have two, and none is the quarantine of its source.
    Staging.table(source("sales.orders"), Layer.Silver) should not be
      Staging.table(source("sales.orders_v2"), Layer.Silver)
    Staging.table(source("sales.orders"), Layer.Silver) should not be
      Quarantine.table(source("sales.orders"), Layer.Silver)
  }

  test("no source can name a staging as its table, and the control plane stores none") {
    val staging = Staging.table(source("sales.orders"), Layer.Silver)
    RelativePath.parse(staging.value).left.value should include("starts with '_'")
    RelativePath.parse("_staging").isLeft shouldBe true
    RelativePath.parse("_staging/silver").isLeft shouldBe true
    // It is no table that a batch says it wrote: a path that was stored is never one.
    RelativePath.stored(staging.value).isLeft shouldBe true
  }
}
