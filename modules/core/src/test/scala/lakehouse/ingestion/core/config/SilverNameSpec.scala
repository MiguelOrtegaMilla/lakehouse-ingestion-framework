package lakehouse.ingestion.core.config

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The name that a column of Bronze has in Silver (ADR-0028 §10): `snake_case`, by a function of
 * the name alone. By a table of cases, since the function is what a name is.
 */
final class SilverNameSpec extends AnyFunSuite with Matchers {

  private def held(cases: (String, String)*): Unit =
    cases.foreach { case (bronze, silver) =>
      withClue(s"$bronze: ")(SilverName.of(bronze) shouldBe silver)
    }

  test("a name that is in snake_case already is kept") {
    held(
      "order_id" -> "order_id",
      "id" -> "id",
      "a" -> "a",
      "updated_at" -> "updated_at",
      "address2" -> "address2",
      "utf8" -> "utf8",
      "1st" -> "1st"
    )
  }

  test("a word starts at an upper-case letter after a lower-case letter or a digit") {
    held(
      "orderId" -> "order_id",
      "OrderId" -> "order_id",
      "customerEmailAddress" -> "customer_email_address",
      "line2Text" -> "line2_text",
      "eMail" -> "e_mail",
      "Order" -> "order"
    )
  }

  test("a run of upper-case letters is one word, up to the last one that starts another") {
    held(
      "ID" -> "id",
      "ORDER_ID" -> "order_id",
      "orderID" -> "order_id",
      "HTTPStatus" -> "http_status",
      "parseHTTPResponse" -> "parse_http_response",
      "ISO8601Date" -> "iso8601_date",
      "ABc" -> "a_bc"
    )
  }

  test("every run of what is neither a letter nor a digit is one underscore") {
    held(
      "order-id" -> "order_id",
      "order.id" -> "order_id",
      "order__id" -> "order_id",
      "order - id" -> "order_id",
      "order$id" -> "order_id",
      "Order-ID" -> "order_id",
      "a.b.c" -> "a_b_c"
    )
  }

  test("an underscore at the start or at the end stays, as one") {
    held(
      "_id" -> "_id",
      "__id" -> "_id",
      "_Id" -> "_id",
      "id_" -> "id_",
      "id--" -> "id_",
      "_" -> "_",
      "$" -> "_",
      "--" -> "_"
    )
  }

  test("a letter is a letter of any alphabet, in lower case by no language's rules") {
    held(
      "Año" -> "año",
      "añoFiscal" -> "año_fiscal",
      "ÑANDÚ" -> "ñandú",
      "ΌνομαΠελάτη" -> "όνομα_πελάτη",
      // Not the dotless i of Turkish, whatever the machine speaks.
      "TITLE" -> "title",
      "顧客ID" -> "顧客_id"
    )
  }

  test("a mark that is written over a letter is of its letter") {
    // n and u with their marks apart, as a file may write them: the name is not made into the
    // other form, and no mark cuts a word.
    held(
      "ñandú" -> "ñandú",
      "caféBar" -> "café_bar"
    )
    SilverName.of("ñandú") should not be SilverName.of("ñandú")
  }

  test("the name of a name of Silver is itself") {
    Seq("orderId", "HTTPStatus", "order--ID", "_Id", "Año Fiscal", "a.b.C", "line2Text").foreach {
      name =>
        withClue(name)(SilverName.of(SilverName.of(name)) shouldBe SilverName.of(name))
    }
  }

  test("two names of Bronze may come to one, which is for whoever names columns to refuse") {
    Seq("OrderId", "orderID", "order_id", "order-id", "ORDER_ID", "Order.Id")
      .map(SilverName.of)
      .distinct shouldBe Seq("order_id")
    // And one may come to a name of the engine's.
    SilverName.of("_isDeleted") shouldBe EngineColumns.IsDeleted
    SilverName.of("__run_id") shouldBe EngineColumns.RunId
  }

  test("the names of the engine are names of Silver as they are") {
    (EngineColumns.All ++ EngineColumns.OfSilver).foreach { name =>
      withClue(name)(SilverName.of(name) shouldBe name)
    }
  }
}
