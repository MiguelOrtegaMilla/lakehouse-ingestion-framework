package lakehouse.ingestion.it.postgres

import java.sql.{Connection, SQLException}

import scala.util.Using

import lakehouse.ingestion.it.support.BootstrappedPostgres
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What PostgreSQL 17, as the bootstrap leaves it, does with a view that one role owns and
 * another reads: the facts that the views of lineage and observability are built on (discovery
 * §17, P11.5). A view reads the tables that it names with the privileges of its owner, in any
 * schema of its database, and the role that is given the view alone reads its rows and nothing
 * of its tables, and changes nothing through it; and a view over a table that may not be there,
 * as the coordination of commits is not where it is in a database of its own, is made by a
 * block that asks for the table first.
 *
 * These are characterisation tests, with no migration of the application in them: they make
 * their own tables and views, as the owner of the schemas, in the database of the control
 * plane. An upgrade of PostgreSQL that changes one of these facts fails here.
 */
final class PostgresViewContractSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()

  override def beforeAll(): Unit = {
    pg
    // What the first migration of the schema of the views grants, which these tests have no
    // migration for.
    asOwner(execute(_, "GRANT USAGE ON SCHEMA observability TO ingest_reader"))
  }

  override def afterAll(): Unit = pg.stop()

  private val Database = "ingestion_control"
  private val InsufficientPrivilege = "42501"
  private val UndefinedColumn = "42703"

  private def asOwner[A](body: Connection => A): A =
    Using.resource(pg.connect("ingest_migrator", Database))(body)

  private def asReader[A](body: Connection => A): A =
    Using.resource(pg.connect("ingest_reader", Database))(body)

  private def execute(c: Connection, sql: String): Unit =
    Using.resource(c.createStatement())(_.execute(sql): Unit)

  private def column(c: Connection, sql: String): Seq[String] =
    Using.resource(c.createStatement()) { statement =>
      Using.resource(statement.executeQuery(sql)) { rows =>
        Iterator.continually(rows).takeWhile(_.next()).map(_.getString(1)).toList
      }
    }

  private def sqlState(action: => Any): String = intercept[SQLException](action).getSQLState

  test("a view reads its tables with the privileges of its owner, in another schema too") {
    asOwner { c =>
      execute(c, "CREATE TABLE control.ran (run text, secret text)")
      execute(c, "INSERT INTO control.ran VALUES ('r1', 'kept'), ('r2', 'kept')")
      execute(c, "CREATE VIEW observability.runs AS SELECT run FROM control.ran")
      execute(c, "GRANT SELECT ON observability.runs TO ingest_reader")
      // Not a view that runs with the privileges of whoever reads it.
      column(
        c,
        "SELECT coalesce(array_to_string(reloptions, ','), 'none') FROM pg_class " +
          "WHERE oid = 'observability.runs'::regclass"
      ) shouldBe Seq("none")
    }

    asReader { c =>
      column(c, "SELECT run FROM observability.runs ORDER BY run") shouldBe Seq("r1", "r2")
      // The table itself, and the schema that it is in, are not the reader's.
      sqlState(column(c, "SELECT run FROM control.ran")) shouldBe InsufficientPrivilege
      // And the view has what it names alone.
      sqlState(column(c, "SELECT secret FROM observability.runs")) shouldBe UndefinedColumn
    }
  }

  test("the reader of a view changes nothing through it, and makes nothing beside it") {
    asOwner { c =>
      execute(c, "CREATE TABLE control.counted (n int)")
      execute(c, "INSERT INTO control.counted VALUES (1)")
      // A view of one table, which PostgreSQL lets be written through by whoever may.
      execute(c, "CREATE VIEW observability.counts AS SELECT n FROM control.counted")
      execute(c, "GRANT SELECT ON observability.counts TO ingest_reader")
    }

    asReader { c =>
      Seq(
        "INSERT INTO observability.counts VALUES (2)",
        "UPDATE observability.counts SET n = 3",
        "DELETE FROM observability.counts",
        "CREATE VIEW observability.mine AS SELECT 1 AS one",
        "CREATE TABLE observability.mine (i int)"
      ).foreach { statement =>
        withClue(s"$statement: ")(sqlState(execute(c, statement)) shouldBe InsufficientPrivilege)
      }
    }
    asOwner(c => column(c, "SELECT n::text FROM control.counted")) shouldBe Seq("1")
  }

  test("a view over a table that may not be there is made where it is, and nothing where not") {
    // What a migration says for a view over the coordination of commits, which is in the
    // database of the control plane or in one of its own.
    def madeIfThere(table: String, view: String): String =
      s"""DO $$$$
         |BEGIN
         |  IF to_regclass('$table') IS NOT NULL THEN
         |    EXECUTE 'CREATE VIEW $view AS SELECT version FROM $table';
         |    EXECUTE 'GRANT SELECT ON $view TO ingest_reader';
         |  END IF;
         |END
         |$$$$""".stripMargin

    asOwner { c =>
      execute(c, "CREATE TABLE delta_coordination.entries (version bigint)")
      execute(c, "INSERT INTO delta_coordination.entries VALUES (7)")
      execute(c, madeIfThere("delta_coordination.entries", "observability.entries"))
      execute(c, madeIfThere("delta_coordination.not_here", "observability.not_made"))
      column(
        c,
        "SELECT table_name FROM information_schema.views " +
          "WHERE table_schema = 'observability' AND table_name IN ('entries', 'not_made')"
      ) shouldBe Seq("entries")
    }
    asReader(c => column(c, "SELECT version::text FROM observability.entries")) shouldBe Seq("7")
  }
}
