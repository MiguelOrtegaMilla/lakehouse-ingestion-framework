package lakehouse.ingestion.logstore.coordination

import lakehouse.ingestion.logstore.coordination.CoordinationMigrationFiles._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The files of the migrations of schema `delta_coordination`, held to the rule that keeps a
 * claim and an announcement from being made on a schema that is being migrated (ADR-0036, As
 * built P12.8; `CoordinationMigrationFiles`). What the lock does to a claim and to an
 * announcement is shown against a real PostgreSQL (`CoordinationSchemaCheckSpec`); here it is
 * that no migration is written without it.
 */
final class CoordinationMigrationFilesSpec extends AnyFunSuite with Matchers {

  private def migration(sql: String): Migration = Migration(99, "V99__a_change.sql", sql)

  test("the first statement of a migration is the one after its comments, whatever its lines") {
    firstStatement(
      """-- Why the table changes.
        |--
        |
        |  -- And a line more.
        |LOCK TABLE delta_coordination.schema_version
        |  IN ACCESS   EXCLUSIVE MODE;
        |
        |ALTER TABLE delta_coordination.writer_epoch ADD COLUMN note text; -- with a note
        |""".stripMargin
    ) shouldBe LockFirst
    firstStatement("ALTER TABLE a ADD COLUMN b int;\nLOCK TABLE c;") shouldBe
      "ALTER TABLE a ADD COLUMN b int"
    firstStatement("-- nothing but a comment\n") shouldBe ""
  }

  test("a migration starts with the lock only if the lock is its first statement, as it is") {
    migration(s"-- Why.\n$LockFirst;\nALTER TABLE x ADD COLUMN y int;\n").locksFirst shouldBe true

    Seq(
      // The lock after another statement: the tables of that one are taken before it.
      s"ALTER TABLE delta_coordination.writer_epoch ADD COLUMN y int;\n$LockFirst;\n",
      // A lock that lets the readers through, which are the ones to keep out.
      "LOCK TABLE delta_coordination.schema_version IN SHARE ROW EXCLUSIVE MODE;\n",
      "LOCK TABLE delta_coordination.schema_version;\n",
      // Another table.
      "LOCK TABLE delta_coordination.writer_epoch IN ACCESS EXCLUSIVE MODE;\n",
      // With something else in the statement, or before it.
      s"$LockFirst NOWAIT;\n",
      s"/* Why. */\n$LockFirst;\n",
      s"BEGIN;\n$LockFirst;\n",
      // In a comment, and no statement at all.
      s"-- $LockFirst;\nALTER TABLE x ADD COLUMN y int;\n",
      ""
    ).foreach(sql => withClue(sql)(migration(sql).locksFirst shouldBe false))
  }

  test("a migration keeps the lock only if it ends no transaction of its own") {
    migration(s"$LockFirst;\nALTER TABLE x ADD COLUMN y int;\n").keepsItsTransaction shouldBe true
    // The body of a function ends, and no transaction with it.
    migration(
      s"$LockFirst;\nCREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$$$\nBEGIN\n" +
        "  RETURN NEW;\nEND;\n$$$$;\n"
    ).holdsTheVersionToItself shouldBe true

    // Nor does a savepoint that is gone back to, or a word of those in a text or a comment.
    Seq(
      "SAVEPOINT here;\nROLLBACK TO SAVEPOINT here;",
      "COMMENT ON TABLE x IS 'what a COMMIT; leaves';",
      "-- END;",
      s"CREATE FUNCTION g() RETURNS int LANGUAGE plpgsql AS $$body$$\nBEGIN\n  RETURN 1;\nEND;\n$$body$$;"
    ).foreach { keeps =>
      val sql = s"$LockFirst;\n$keeps\nALTER TABLE x ADD COLUMN y int;\n"
      withClue(sql)(migration(sql).holdsTheVersionToItself shouldBe true)
    }

    Seq(
      "COMMIT;",
      "commit ;",
      "  COMMIT WORK;",
      "COMMIT TRANSACTION;",
      "COMMIT AND CHAIN;",
      "ROLLBACK;",
      "ABORT;",
      "END;",
      "end transaction;",
      "PREPARE TRANSACTION 'held';",
      "COMMIT PREPARED 'held';",
      "ALTER TABLE x ADD COLUMN z int; COMMIT;"
    ).foreach { ends =>
      val sql = s"$LockFirst;\n$ends\nALTER TABLE x ADD COLUMN y int;\n"
      withClue(sql) {
        migration(sql).locksFirst shouldBe true
        migration(sql).keepsItsTransaction shouldBe false
        migration(sql).holdsTheVersionToItself shouldBe false
      }
    }
  }

  test("every migration after V7 starts by locking the version of the schema to itself") {
    val migrations = ofTheBuild
    // Every one of them, and the code is built for the last.
    migrations.map(_.version) shouldBe (1 to PostgresCoordinationStore.SchemaVersion)

    val without =
      migrations.filter(_.version > LastBeforeTheRule).filterNot(_.holdsTheVersionToItself)
    withClue(
      "a migration of delta_coordination is to have, as its first statement,\n\n" +
        s"  $LockFirst;\n\n" +
        "and no COMMIT or ROLLBACK of its own, so that it waits for every claim and every " +
        "announcement in flight, and every one after it reads the version that it leaves " +
        "(ADR-0036, As built P12.8). It starts otherwise, or ends its transaction: "
    )(without.map(each => each.name -> firstStatement(each.sql)) shouldBe empty)
  }

  test("the directory of the migrations has nothing but migrations named for their version") {
    // A callback of Flyway (beforeEachMigrate.sql), a script that is run again (R__), a version
    // that is not a whole number: each would change the schema outside what is looked at here.
    notMigrations shouldBe empty
  }

  test("each migration leaves the schema at its own version, and sets no other") {
    ofTheBuild.map(each => each.version -> each.setsTheVersionTo) shouldBe
      ofTheBuild.map(each => each.version -> Seq(each.version))
  }
}
