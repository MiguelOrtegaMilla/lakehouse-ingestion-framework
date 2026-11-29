package lakehouse.ingestion.core.config

import scala.collection.immutable.SortedMap

import lakehouse.ingestion.core.config.SchemaPolicy.Renamed
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What `schema.renames` gives a column of a read (`SchemaPolicy.renameOf`; ADR-0025 §5, §6, as
 * built P9.11), by a table of cases: the renames, the column, the names of its part, and whether
 * the names of its part that differ only in their case are the column, as the fields of the
 * records of JSON are over a read.
 */
final class RenameOfSpec extends AnyFunSuite with Matchers {

  import RenameOfSpec._

  Cases.foreach { c =>
    test(c.name) {
      SchemaPolicy.renameOf(renames(c.renames: _*), c.column, c.part, c.records) shouldBe c.expected
    }
  }
}

object RenameOfSpec {

  final private case class Case(
      name: String,
      renames: Seq[(String, String)],
      column: String,
      part: Set[String],
      records: Boolean,
      expected: Renamed
  )

  private def renames(pairs: (String, String)*): Map[String, SqlIdentifier] =
    SortedMap.from(pairs.map { case (old, to) =>
      old -> SqlIdentifier.parse(to).fold(e => throw new IllegalArgumentException(e), identity)
    })

  private def to(name: String, by: String*): Renamed =
    Renamed.To(
      SqlIdentifier.parse(name).fold(e => throw new IllegalArgumentException(e), identity),
      by.toVector
    )

  private val Cases = Seq(
    // --- The columns of one row --------------------------------------------------------------
    Case(
      "no rename of its name keeps a column as it is",
      Seq("cust" -> "customer"),
      "id",
      Set("id"),
      false,
      Renamed.Kept
    ),
    Case(
      "a rename of the column as written gives its new name",
      Seq("Email" -> "mail"),
      "Email",
      Set("Email"),
      false,
      to("mail", "Email")
    ),
    Case(
      "a rename of its name in another case is taken where its part has no column of the old name",
      Seq("Email" -> "mail"),
      "EMAIL",
      Set("id", "EMAIL"),
      false,
      to("mail", "Email")
    ),
    Case(
      "a column of one row beside one of the old name as written is that one's other column",
      Seq("Email" -> "mail"),
      "email",
      Set("Email", "email"),
      false,
      Renamed.Kept
    ),
    Case(
      "a rename of the column as written is taken before one of its name in another case",
      Seq("Email" -> "mail", "email" -> "contact"),
      "email",
      Set("email"),
      false,
      to("contact", "email")
    ),
    Case(
      "renames of its name in other cases that give two names are unclear",
      Seq("Email" -> "mail", "email" -> "contact"),
      "EMAIL",
      Set("EMAIL"),
      false,
      Renamed.Unclear(Vector("Email", "email"))
    ),
    Case(
      "renames of its name in other cases that give one name give it",
      Seq("Email" -> "mail", "email" -> "mail"),
      "EMAIL",
      Set("EMAIL"),
      false,
      to("mail", "Email", "email")
    ),
    // --- The fields of records of JSON, one column for each name over the read -----------------
    Case(
      "a field of JSON is renamed as the other spellings of its name in the read are",
      Seq("Email" -> "mail"),
      "email",
      Set("Email", "email"),
      true,
      to("mail", "Email")
    ),
    Case(
      "a field of JSON whose spellings in the read renames give two names is unclear",
      Seq("Email" -> "mail", "email" -> "contact"),
      "Email",
      Set("Email", "email"),
      true,
      Renamed.Unclear(Vector("Email", "email"))
    ),
    Case(
      "a field of JSON in another case than every spelling of a rename takes it",
      Seq("Email" -> "mail"),
      "EMAIL",
      Set("EMAIL", "eMail"),
      true,
      to("mail", "Email")
    )
  )
}
