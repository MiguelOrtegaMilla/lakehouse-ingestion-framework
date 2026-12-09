package lakehouse.ingestion.it.control

import java.sql.{Connection, SQLException}

import scala.util.Using

import lakehouse.ingestion.it.support.ControlPlaneSchema
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The role that reads the views of lineage and observability (`ingest_reader`, discovery §17,
 * P11.5), on a database that `migrate` left: it reads each view, and nothing else of the
 * database; it changes nothing and makes nothing; and no other role of the application has
 * anything of the views (ADR-0013 §3).
 */
final class ReaderRoleSpec extends AnyFunSuite with Matchers with ControlPlaneSuite {

  private val Reader = "ingest_reader"
  private val InsufficientPrivilege = "42501"

  private def as[A](role: String)(body: Connection => A): A =
    Using.resource(pg.connect(role, ControlPlaneSchema.Database))(body)

  private def sqlState(action: => Any): String = intercept[SQLException](action).getSQLState

  /** The tables and the views of a schema, as its owner sees them. */
  private def relations(schema: String, kind: String): Seq[String] = as(Migrator) { c =>
    query(
      c,
      "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace " +
        "WHERE n.nspname = ? AND c.relkind = ? ORDER BY 1",
      schema,
      kind
    ).map(_.head)
  }

  private val Views = "v"
  private val Tables = "r"

  test("the reader reads every view of observability, and nothing else of the database") {
    val views = relations("observability", Views)
    views shouldBe Seq(
      "batches",
      "commits",
      "files",
      "freshness",
      "runs",
      "runs_in_flight",
      "table_versions"
    )
    as(Reader) { c =>
      views.foreach { view =>
        withClue(s"$view: ") {
          query(c, s"SELECT count(*) FROM observability.$view").size shouldBe 1
        }
      }
      // Every table of every schema of the database, the history of the migrations of each
      // among them: the views are made of them, and the reader is given the views alone.
      Seq("control", "delta_coordination", "observability").foreach { schema =>
        val tables = relations(schema, Tables)
        tables should not be empty
        tables.foreach { table =>
          withClue(s"$schema.$table: ") {
            sqlState(query(c, s"SELECT * FROM $schema.$table")) shouldBe InsufficientPrivilege
          }
        }
      }
    }
  }

  test("the reader changes nothing, through a view or beside it, and makes nothing") {
    // Views of one table, which PostgreSQL lets be written through by whoever may: a view of
    // more than one is written through by nobody.
    val denied = Seq(
      "INSERT INTO observability.runs (run_id) VALUES (gen_random_uuid())",
      "UPDATE observability.runs SET status = 'FAILED'",
      "DELETE FROM observability.batches",
      "CREATE VIEW observability.mine AS SELECT 1 AS one",
      "CREATE TABLE observability.mine (i int)",
      "CREATE TABLE control.mine (i int)",
      "CREATE TABLE delta_coordination.mine (i int)",
      "CREATE TABLE public.mine (i int)",
      "CREATE SCHEMA mine"
    )
    as(Reader) { c =>
      denied.foreach { statement =>
        withClue(s"$statement: ")(sqlState(update(c, statement)) shouldBe InsufficientPrivilege)
      }
    }
  }

  test("no other role of the application has anything of the views") {
    Seq(Engine, "ingest_coordination", "ingest_maintenance").foreach { role =>
      as(role) { c =>
        withClue(s"$role: ") {
          sqlState(query(c, "SELECT count(*) FROM observability.runs")) shouldBe
            InsufficientPrivilege
        }
      }
    }
  }
}
