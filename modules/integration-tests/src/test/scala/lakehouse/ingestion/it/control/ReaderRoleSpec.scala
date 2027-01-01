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

  /** What PostgreSQL says of a write through a view that no write goes through. */
  private val NotWritable = "55000"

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
      "compactions",
      "deletions",
      "files",
      "freshness",
      "paused_sources",
      "runs",
      "runs_in_flight",
      "saved_states",
      "table_versions",
      "vacuums"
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
    // A view of one table, which PostgreSQL lets be written through by whoever may: a view of
    // more than one, as that of the runs since P11.8, is written through by nobody (below).
    val denied = Seq(
      "INSERT INTO observability.batches (source_id) VALUES ('test.source')",
      "UPDATE observability.batches SET status = 'ABANDONED'",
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
    // Nobody, whatever they may do with its tables: the role that owns them is refused too.
    Seq(Reader, Migrator).foreach { role =>
      as(role) { c =>
        Seq(
          "INSERT INTO observability.runs (run_id) VALUES (gen_random_uuid())",
          "UPDATE observability.runs SET status = 'FAILED'",
          "DELETE FROM observability.runs"
        ).foreach { statement =>
          withClue(s"$statement, as $role: ")(sqlState(update(c, statement)) shouldBe NotWritable)
        }
      }
    }
  }

  test("no other role of the application has anything of the views") {
    // Of every view, and not of one that stands for them (P11.10 c): those of the compaction
    // among them, as a migration that grants one to more than the reader is a migration of one.
    val views = asSuperuser { c =>
      query(
        c,
        "SELECT table_name FROM information_schema.views WHERE table_schema = 'observability' " +
          "ORDER BY table_name"
      ).map(_.head)
    }
    views should contain allOf ("runs", "batches", "compactions", "paused_sources")
    Seq(Engine, "ingest_coordination", "ingest_maintenance").foreach { role =>
      as(role) { c =>
        views.foreach { view =>
          withClue(s"$role, observability.$view: ") {
            sqlState(query(c, s"SELECT count(*) FROM observability.$view")) shouldBe
              InsufficientPrivilege
          }
        }
      }
    }
  }
}
