package lakehouse.ingestion.it.control

import java.sql.{Connection, SQLException}
import java.util.UUID

import scala.util.Using

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.it.support.{BootstrappedPostgres, ControlPlaneSchema}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.postgresql.util.PSQLException
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The schema of the control plane as its migration builds it (ADR-0003, ADR-0005, ADR-0006):
 * what the database guarantees whatever the code does, and what each role may do (ADR-0013 §3).
 *
 * The statements are run as the role the engine runs as, against the same image and bootstrap
 * as the local service, on a schema that the command `migrate` made. What the engine itself
 * writes, and when, is the repositories' (P4.4 to P4.6): here are the rows and the rules.
 */
final class ControlSchemaSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private lazy val pg = BootstrappedPostgres.start()

  // Start and migrate in beforeAll: if either fails, the suite aborts once, with that error.
  override def beforeAll(): Unit = {
    val ran = ControlPlaneSchema.migrate(pg)
    require(ran.exit == Main.Exit.Ok, ran.err)
  }

  override def afterAll(): Unit = pg.stop()

  private val UniqueViolation = "23505"
  private val ForeignKeyViolation = "23503"
  private val CheckViolation = "23514"
  private val NotNullViolation = "23502"
  private val InsufficientPrivilege = "42501"

  private val Hash = "0123456789abcdef" * 4

  private def as[T](role: String)(body: Connection => T): T =
    Using.resource(pg.connect(role, Database))(body)

  private def sqlState(action: => Any): String = intercept[SQLException](action).getSQLState

  /** The constraint that refused `action`, as the server names it. */
  private def violated(action: => Any): String =
    intercept[PSQLException](action).getServerErrorMessage.getConstraint

  private def text(value: Any): String = s"'$value'"

  /** A source of a test's own: no test finds the rows of another. */
  private def newSource(): String = s"test.s${UUID.randomUUID().toString.take(8)}"

  private def snapshot(c: Connection, hash: String = Hash): Int =
    update(
      c,
      "INSERT INTO control.config_snapshot (config_hash, source_id, content) " +
        "VALUES (?, 'test.source', '{}'::jsonb) ON CONFLICT DO NOTHING",
      hash
    )

  /**
   * Inserts a row of defaults, with the columns that a test says otherwise, each as SQL.
   *
   * @return the SQL that was run, for the clue of a failure
   */
  private def insert(c: Connection, table: String, defaults: Seq[(String, String)])(
      columns: (String, String)*
  ): String = {
    val row = columns.foldLeft(defaults) { case (all, (name, value)) =>
      if (all.exists(_._1 == name))
        all.map(column => if (column._1 == name) name -> value else column)
      else all :+ (name -> value)
    }
    val sql = s"INSERT INTO control.$table (${row.map(_._1).mkString(", ")}) " +
      s"VALUES (${row.map(_._2).mkString(", ")})"
    update(c, sql): Unit
    sql
  }

  /** A run that is running with epoch 1, unless `columns` say otherwise. */
  private def insertRun(c: Connection, source: String, run: RunId)(
      columns: (String, String)*
  ): String =
    insert(
      c,
      "ingestion_run",
      Seq(
        "run_id" -> text(run),
        "source_id" -> text(source),
        "layer" -> text(Layer.Bronze),
        "run_kind" -> text(RunKind.Regular),
        "txn_app_id" -> text(s"$source/bronze"),
        "status" -> text(RunStatus.Running),
        "instance_id" -> "'host:1'",
        "app_version" -> "'0.1.0'",
        "config_hash" -> text(Hash),
        "lease_epoch" -> "1"
      )
    )(columns: _*)

  /** A batch that is planned by `run`, unless `columns` say otherwise. */
  private def insertBatch(c: Connection, source: String, seq: Int, run: RunId)(
      columns: (String, String)*
  ): String =
    insert(
      c,
      "ingestion_batch",
      Seq(
        "txn_app_id" -> text(s"$source/bronze"),
        "batch_seq" -> seq.toString,
        "source_id" -> text(source),
        "layer" -> text(Layer.Bronze),
        "run_kind" -> text(RunKind.Regular),
        "plan" -> """'{"from": 0, "to": 10}'::jsonb""",
        "planned_by_run" -> text(run)
      )
    )(columns: _*)

  private val Ended = "status = 'SUCCEEDED', finished_at = now()"
  private val Committed =
    """status = 'COMMITTED', committed_at = now(), outputs = '{"bronze/t": 4}'::jsonb"""
  private val Abandoned =
    "status = 'ABANDONED', abandoned_at = now(), abandon_reason = 'a file of it was written again'"

  test("the names that the database takes are those of the model, no more and no fewer") {
    // A status that the model has and the database refuses fails a run where it ends; one that
    // the database takes and the model does not know cannot be read back.
    val checks = as(Engine) { c =>
      query(
        c,
        """SELECT conrelid::regclass::text || '.' || conname, pg_get_constraintdef(oid)
          |FROM pg_constraint
          |WHERE connamespace = 'control'::regnamespace AND contype = 'c'""".stripMargin
      ).map(row => row.head -> """'([^']+)'::text""".r.findAllMatchIn(row(1)).map(_.group(1)).toSet)
    }.toMap

    val layers = Layer.All.map(_.name).toSet
    val kinds = RunKind.All.map(_.name).toSet
    checks("control.ingestion_run.ingestion_run_status_check") shouldBe RunStatus.All
      .map(_.name)
      .toSet
    checks("control.ingestion_run.ingestion_run_error_class_check") shouldBe
      FailureClass.All.map(_.name).toSet
    checks("control.ingestion_batch.ingestion_batch_status_check") shouldBe
      BatchStatus.All.map(_.name).toSet
    Seq("ingestion_run", "ingestion_batch", "source_state", "state_change_log", "backfill")
      .foreach { table =>
        withClue(table)(checks(s"control.$table.${table}_layer_check") shouldBe layers)
      }
    checks("control.ingestion_run.ingestion_run_run_kind_check") shouldBe kinds
    // The runs that delete rows from a table (ADR-0035).
    checks("control.deletion.deletion_run_kind_check") shouldBe
      Set(RunKind.Erase, RunKind.Expire).map(_.name)
    // A batch is of a kind that plans one (ADR-0021 §4).
    checks("control.ingestion_batch.ingestion_batch_run_kind_check") shouldBe
      RunKind.OfBatches.map(_.name).toSet
    // A file is taken, or could not be read (ADR-0023 §6).
    checks("control.processed_file.processed_file_status_check") shouldBe Set(
      lakehouse.ingestion.engine.control.ProcessedFiles.Taken,
      lakehouse.ingestion.engine.control.ProcessedFiles.Failed
    )
  }

  test("the engine's role can write the whole life of a run, from its lease to its commit") {
    val source = newSource()
    val key = LeaseKey.parse(s"$source/bronze").toOption.get.value
    val run = RunId.generate()

    as(Engine) { c =>
      c.setAutoCommit(false)

      // The lease and the run that takes it, in one transaction: the lease first, for its epoch.
      snapshot(c)
      update(
        c,
        "INSERT INTO control.source_lease (lease_key) VALUES (?) ON CONFLICT DO NOTHING",
        key
      )
      val epoch = query(
        c,
        """UPDATE control.source_lease
          |   SET holder_run_id = ?, instance_id = 'host:1', epoch = epoch + 1,
          |       acquired_at = now(), expires_at = now() + interval '2 minutes'
          | WHERE lease_key = ? AND (holder_run_id IS NULL OR expires_at < now())
          |RETURNING epoch""".stripMargin,
        run.uuid,
        key
      )
      epoch shouldBe Seq(Seq("1"))
      insertRun(c, source, run)()
      c.commit()

      // The plan, before anything is read.
      insertBatch(c, source, 1, run)()
      update(
        c,
        "UPDATE control.ingestion_run SET batch_seq = 1 WHERE run_id = ?",
        run.uuid
      ) shouldBe 1
      c.commit()

      // The commit of the state: the watermark, the batch and the run, on condition of the epoch.
      update(
        c,
        """INSERT INTO control.source_state
          |  (source_id, layer, watermark, last_committed_batch_seq, updated_by_run)
          |SELECT ?, 'bronze', '{"updated_at": "2026-11-18T09:00:00Z"}'::jsonb, 1, ?
          | WHERE EXISTS (SELECT 1 FROM control.source_lease
          |                WHERE lease_key = ? AND holder_run_id = ? AND epoch = 1)""".stripMargin,
        source,
        run.uuid,
        key,
        run.uuid
      ) shouldBe 1
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = ? " +
          "WHERE txn_app_id = ? AND batch_seq = 1 AND status = 'PLANNED'",
        run.uuid,
        key
      ) shouldBe 1
      update(
        c,
        s"UPDATE control.ingestion_run SET $Ended, rows_read = 4, rows_written = 4, rows_rejected = 0 " +
          "WHERE run_id = ? AND status = 'RUNNING'",
        run.uuid
      ) shouldBe 1
      update(
        c,
        """UPDATE control.source_lease
          |   SET holder_run_id = NULL, instance_id = NULL, acquired_at = NULL, expires_at = NULL
          | WHERE lease_key = ? AND holder_run_id = ? AND epoch = 1""".stripMargin,
        key,
        run.uuid
      ) shouldBe 1
      c.commit()

      query(
        c,
        "SELECT status, lease_epoch, batch_seq, rows_written, started_at <= finished_at " +
          "FROM control.ingestion_run WHERE run_id = ?",
        run.uuid
      ) shouldBe Seq(Seq("SUCCEEDED", "1", "1", "4", "t"))
      // The lease is free and keeps its epoch: the next run that takes it has the next.
      query(
        c,
        "SELECT epoch, holder_run_id FROM control.source_lease WHERE lease_key = ?",
        key
      ) shouldBe
        Seq(Seq("1", null))
    }
  }

  test("a run that was skipped is written whole, with no epoch, by the engine's role") {
    val source = newSource()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, RunId.generate())(
        "status" -> text(RunStatus.SkippedLocked),
        "lease_epoch" -> "NULL",
        "finished_at" -> "now()"
      )
      query(c, "SELECT status FROM control.ingestion_run WHERE source_id = ?", source) shouldBe
        Seq(Seq("SKIPPED_LOCKED"))
    }
  }

  test("a run is refused that says of itself what cannot be") {
    val source = newSource()
    // Records set apart by type, of a run that set two apart.
    def rejected(byType: String) = Seq("rows_rejected" -> "2", "rejected_by_type" -> byType)
    def silver(counts: (String, String)*) = intoSilver(source) ++ counts
    def refused(columns: (String, String)*): String = as(Engine) { c =>
      snapshot(c)
      sqlState(insertRun(c, source, RunId.generate())(columns: _*))
    }

    val notRuns = Seq[(String, Seq[(String, String)])](
      "running, and finished" -> Seq("finished_at" -> "now()"),
      "ended, and not finished" -> Seq("status" -> "'SUCCEEDED'"),
      "running, with no epoch" -> Seq("lease_epoch" -> "NULL"),
      "skipped, with an epoch" -> Seq("status" -> "'SKIPPED_LOCKED'", "finished_at" -> "now()"),
      "failed, and no class of failure" -> Seq("status" -> "'FAILED'", "finished_at" -> "now()"),
      "succeeded, with a class of failure" ->
        Seq("status" -> "'SUCCEEDED'", "finished_at" -> "now()", "error_class" -> "'transient'"),
      "a status that is none" -> Seq("status" -> "'DONE'", "finished_at" -> "now()"),
      "a layer that is none" -> Seq("layer" -> "'gold'"),
      "a kind that is none" -> Seq("run_kind" -> "'replay'"),
      // ADR-0021 §1: who asked and why, for an operator's action alone, and both or neither.
      "a regular run that says why" ->
        Seq("requested_by" -> "'ops'", "reason" -> "'because'"),
      "an operator's action that does not say why" ->
        Seq("run_kind" -> text(RunKind.Reset)),
      "an operator's action that says why and not who" ->
        Seq("run_kind" -> text(RunKind.Reset), "reason" -> "'because'"),
      "an operator's action that says who and not why" ->
        Seq("run_kind" -> text(RunKind.Reset), "requested_by" -> "'ops'"),
      "a reason of white space" ->
        Seq("run_kind" -> text(RunKind.Reset), "requested_by" -> "'ops'", "reason" -> "E' \\t '"),
      "a reason that is too long" ->
        Seq(
          "run_kind" -> text(RunKind.Reset),
          "requested_by" -> "'ops'",
          "reason" -> "repeat('x', 1001)"
        ),
      "a user that is no name" ->
        Seq("run_kind" -> text(RunKind.Reset), "requested_by" -> "' '", "reason" -> "'because'"),
      "a class of failure that is none" ->
        Seq("status" -> "'FAILED'", "finished_at" -> "now()", "error_class" -> "'fatal'"),
      "an epoch before the first" -> Seq("lease_epoch" -> "0"),
      "rows that are fewer than none" -> Seq("rows_read" -> "-1"),
      // ADR-0032 §6: what a batch of Silver took the place of, and what it did not apply.
      "rows taken the place of, of Bronze" -> Seq("rows_superseded" -> "0"),
      "rows not applied, of Bronze" -> Seq("rows_not_applied" -> "0"),
      "rows that came late, of Bronze" -> Seq("rows_late" -> "0"),
      "rows taken the place of that are fewer than none" ->
        Seq(
          "layer" -> "'silver'",
          "txn_app_id" -> text(s"$source/silver"),
          "rows_superseded" -> "-1"
        ),
      "rows not applied that are fewer than none" -> silver("rows_not_applied" -> "-1"),
      "rows that came late that are fewer than none" ->
        silver("rows_not_applied" -> "1", "rows_late" -> "-1"),
      // P12.0: those that came late are of those that were not applied.
      "more rows that came late than were not applied" ->
        silver("rows_not_applied" -> "1", "rows_late" -> "2"),
      // As a process of version 13 ends its run, which calls late all that was not applied.
      "rows that came late, with none said that were not applied" -> silver("rows_late" -> "2"),
      "rejected records that are no object" -> rejected("'[1]'"),
      "rejected records of no type" -> rejected("'{}'"),
      "rejected records of a type that are no number" -> rejected("""'{"unparsed": "2"}'"""),
      "rejected records of a type that has none" -> rejected("""'{"unparsed": 0}'"""),
      "rejected records of a type that are fewer than none" ->
        rejected("""'{"unparsed": -1}'"""),
      "rejected records of a type that are no whole number" ->
        rejected("""'{"unparsed": 1.5}'"""),
      // A list is no number, whatever is in it: a rule that looks inside a list lets it through.
      "rejected records of a type that are a list of a number" ->
        rejected("""'{"unparsed": [2]}'"""),
      "rejected records of a type that are an empty list" -> rejected("""'{"unparsed": []}'"""),
      "rejected records of a type that are more than a count holds" ->
        rejected("""'{"unparsed": 1e30}'"""),
      "rejected records by type, of a run that set none apart" ->
        Seq("rows_rejected" -> "0", "rejected_by_type" -> """'{"unparsed": 1}'"""),
      "rejected records by type, of a run that did not count them" ->
        Seq("rejected_by_type" -> """'{"unparsed": 1}'"""),
      "what a plan saw that is no object" -> Seq("nothing_planned" -> "'\"nothing\"'")
    )
    notRuns.foreach { case (what, columns) =>
      withClue(s"$what: ")(refused(columns: _*) shouldBe CheckViolation)
    }

    withClue("a configuration that was not stored: ") {
      refused("config_hash" -> text("f" * 64)) shouldBe ForeignKeyViolation
    }
    withClue("a batch that was not planned: ") {
      refused("batch_seq" -> "7") shouldBe ForeignKeyViolation
    }
    as(Engine) { c =>
      withClue("a hash that is not one: ")(sqlState(snapshot(c, "ABC")) shouldBe CheckViolation)
    }
  }

  /** What a run into Silver of a source says of itself, where one of Bronze says another thing. */
  private def intoSilver(source: String): Seq[(String, String)] =
    Seq("layer" -> "'silver'", "txn_app_id" -> text(s"$source/silver"))

  test("a run into Silver says how many changes it did not apply, and of them, where known, late") {
    val source = newSource()
    as(Engine) { c =>
      snapshot(c)
      Seq(
        "all of them late" -> Seq("rows_not_applied" -> "2", "rows_late" -> "2"),
        "some of them late" -> Seq("rows_not_applied" -> "2", "rows_late" -> "1"),
        "how many came late is not known" -> Seq("rows_not_applied" -> "2")
      ).foreach { case (what, counts) =>
        withClue(s"$what: ") {
          insertRun(c, source, RunId.generate())(intoSilver(source) ++ counts: _*): Unit
        }
      }
    }
  }

  test("what a plan saw is of a run that planned no batch") {
    val source = newSource()
    as(Engine) { c =>
      snapshot(c)
      val (planned, idle) = (RunId.generate(), RunId.generate())
      insertRun(c, source, idle)(): Unit
      update(
        c,
        s"UPDATE control.ingestion_run SET $Ended, nothing_planned = '{\"files\": 0}'::jsonb " +
          "WHERE run_id = ?",
        idle.uuid
      ) shouldBe 1

      insertRun(c, source, planned)(): Unit
      insertBatch(c, source, 1, planned)(): Unit
      violated(
        update(
          c,
          "UPDATE control.ingestion_run SET batch_seq = 1, nothing_planned = '{}'::jsonb " +
            "WHERE run_id = ?",
          planned.uuid
        )
      ) shouldBe "nothing_planned_is_of_a_run_with_no_batch"
    }
  }

  test("what a batch changed of its table is a list of commits, of a batch that is committed") {
    val source = newSource()
    val run = RunId.generate()
    val one = """{"table": "bronze/t", "version": 3, "change": "type_widening"}"""
    def committedWith(changes: String): Seq[(String, String)] = Seq(
      "status" -> "'COMMITTED'",
      "committed_by_run" -> text(run),
      "committed_at" -> "now()",
      "outputs" -> "'[]'::jsonb",
      "table_changes" -> s"'$changes'::jsonb"
    )
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)()

      // Written by the engine's role with the commit of the batch (discovery §17, P11.4).
      insertBatch(c, source, 1, run)()
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = ?, " +
          "table_changes = ?::jsonb WHERE txn_app_id = ? AND batch_seq = 1",
        run.uuid,
        // Each of the changes that a batch makes of its table before its rows: the columns that
        // the table keeps statistics of among them, since V17 (ADR-0035).
        s"""[$one, {"table": "bronze/t", "version": 4, "change": "change_data"},
           | {"table": "bronze/t", "version": 5, "change": "statistics"},
           | {"table": "bronze/t", "version": 6, "change": "partitioning"}]""".stripMargin,
        s"$source/bronze"
      ) shouldBe 1

      val notChanges = Seq(
        "no list" -> one,
        "an empty list" -> "[]",
        "an entry that is no object" -> "[3]",
        "an entry with no table" -> """[{"version": 3, "change": "partitioning"}]""",
        "an entry with no version" -> """[{"table": "bronze/t", "change": "partitioning"}]""",
        "an entry with no change" -> """[{"table": "bronze/t", "version": 3}]""",
        "an entry that says more" ->
          """[{"table": "bronze/t", "version": 3, "change": "partitioning", "run": "r"}]""",
        "a table that is no text" -> """[{"table": 7, "version": 3, "change": "partitioning"}]""",
        "a table that says nothing" ->
          """[{"table": " ", "version": 3, "change": "partitioning"}]""",
        "a version that is no number" ->
          """[{"table": "bronze/t", "version": "3", "change": "partitioning"}]""",
        "a version below the first" ->
          """[{"table": "bronze/t", "version": -1, "change": "partitioning"}]""",
        "a version that is no whole number" ->
          """[{"table": "bronze/t", "version": 1.5, "change": "partitioning"}]""",
        "a change that is none" -> """[{"table": "bronze/t", "version": 3, "change": "drop"}]""",
        "a change that no table of a batch is made" ->
          """[{"table": "bronze/t", "version": 3, "change": "staging_emptied"}]""",
        "a change under another case" ->
          """[{"table": "bronze/t", "version": 3, "change": "Statistics"}]""",
        "a list of one entry that is none" -> s"""[$one, {"table": "bronze/t"}]""",
        // A list is no entry, no version and no change, whatever is in it.
        "an entry that is a list of an entry" -> s"[[$one]]",
        "an entry that is an empty list" -> "[[]]",
        "a version that is a list of a number" ->
          """[{"table": "bronze/t", "version": [3], "change": "partitioning"}]""",
        "a version that is more than a version holds" ->
          """[{"table": "bronze/t", "version": 1e30, "change": "partitioning"}]""",
        "a change that is a list of a change" ->
          """[{"table": "bronze/t", "version": 3, "change": ["partitioning"]}]"""
      )
      notChanges.foreach { case (what, changes) =>
        withClue(s"$what: ")(
          sqlState(insertBatch(c, source, 2, run)(committedWith(changes): _*)) shouldBe
            CheckViolation
        )
      }
      withClue("of a batch that is planned: ") {
        violated(insertBatch(c, source, 2, run)("table_changes" -> s"'[$one]'::jsonb")) shouldBe
          "table_changes_of_a_batch_that_is_committed"
      }

      // The version that its table had when it was planned: written with the plan, by the
      // engine's role, never below the first, and never changed after.
      insertBatch(c, source, 2, run)("planned_at_version" -> "7")
      query(
        c,
        "SELECT planned_at_version::text FROM control.ingestion_batch " +
          "WHERE txn_app_id = ? AND batch_seq = 2",
        s"$source/bronze"
      ) shouldBe Seq(Seq("7"))
      withClue("planned at a version below the first: ") {
        sqlState(insertBatch(c, source, 3, run)("planned_at_version" -> "-1")) shouldBe
          CheckViolation
      }
      withClue("planned at another version, afterwards: ") {
        sqlState(
          update(
            c,
            "UPDATE control.ingestion_batch SET planned_at_version = 8 " +
              "WHERE txn_app_id = ? AND batch_seq = 2",
            s"$source/bronze"
          )
        ) shouldBe InsufficientPrivilege
      }
    }
  }

  test("an operator's action is a run that says who asked for it and why, and keeps both") {
    val source = newSource()
    val run = RunId.generate()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)(
        "run_kind" -> text(RunKind.Abandon),
        "requested_by" -> "'ops.oncall'",
        "reason" -> "'the directory of the source was moved'"
      )
      query(
        c,
        "SELECT run_kind, requested_by, reason FROM control.ingestion_run WHERE run_id = ?",
        run.uuid
      ) shouldBe Seq(Seq("abandon", "ops.oncall", "the directory of the source was moved"))
      // Written with the run, and not changed afterwards: the engine has no UPDATE on them.
      Seq("requested_by = 'someone else'", "reason = 'another reason'").foreach { change =>
        withClue(s"$change: ") {
          sqlState(
            update(c, s"UPDATE control.ingestion_run SET $change WHERE run_id = ?", run.uuid)
          ) shouldBe InsufficientPrivilege
        }
      }
    }
  }

  test("a change of the state of a source is written once, by a run, and never changed") {
    val source = newSource()
    val run = RunId.generate()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)(
        "run_kind" -> text(RunKind.Reset),
        "requested_by" -> "'ops'",
        "reason" -> "'the table of the source was renamed'"
      )
      def change(columns: (String, String)*): String =
        insert(
          c,
          "state_change_log",
          Seq(
            "run_id" -> text(run),
            "source_id" -> text(source),
            "layer" -> text(Layer.Bronze),
            "before" -> """'{"watermark": null}'::jsonb""",
            "after" -> """'{"watermark": null}'::jsonb"""
          )
        )(columns: _*)
      change()
      query(
        c,
        "SELECT run_id::text, changed_at <= now() FROM control.state_change_log WHERE source_id = ?",
        source
      ) shouldBe Seq(Seq(run.toString, "t"))

      // What the table of the sequence had when the state was set (V21, ADR-0037 §7): where it
      // was, and its last batch, or none; and nothing of a table, as a change of before says.
      change("table_uri" -> "'file:/lake/bronze/orders'", "table_transaction" -> "7")
      change("table_uri" -> "'file:/lake/bronze/orders'")
      query(
        c,
        "SELECT coalesce(table_uri, '-'), coalesce(table_transaction::text, '-') " +
          "FROM control.state_change_log WHERE source_id = ? ORDER BY change_id",
        source
      ) shouldBe Seq(
        Seq("-", "-"),
        Seq("file:/lake/bronze/orders", "7"),
        Seq("file:/lake/bronze/orders", "-")
      )
      withClue("with a batch of no table: ")(
        sqlState(change("table_transaction" -> "7")) shouldBe CheckViolation
      )
      withClue("with a batch that is none: ")(
        sqlState(
          change("table_uri" -> "'file:/lake/bronze/orders'", "table_transaction" -> "0")
        ) shouldBe CheckViolation
      )

      withClue("by a run that is not one: ")(
        sqlState(change("run_id" -> text(RunId.generate()))) shouldBe ForeignKeyViolation
      )
      withClue("of a layer that is none: ")(
        sqlState(change("layer" -> "'gold'")) shouldBe CheckViolation
      )
      withClue("with no state before: ")(sqlState(change("before" -> "NULL")) shouldBe "23502")
      withClue("with an id of its own: ")(sqlState(change("change_id" -> "7")) shouldBe "428C9")
      Seq(
        "UPDATE control.state_change_log SET source_id = 'x'",
        "UPDATE control.state_change_log SET after = '{}'::jsonb",
        "DELETE FROM control.state_change_log"
      ).foreach { statement =>
        withClue(s"$statement: ")(sqlState(update(c, statement)) shouldBe InsufficientPrivilege)
      }
    }
  }

  test("what ended stays as it ended, whoever asks: a run") {
    val source = newSource()
    val (succeeded, abandoned) = (RunId.generate(), RunId.generate())
    as(Engine) { c =>
      snapshot(c)
      Seq(succeeded, abandoned).foreach(run => insertRun(c, source, run)())
      update(
        c,
        s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ?",
        succeeded.uuid
      ) shouldBe 1
      // The run that takes over an expired lease says this of the one that held it.
      update(
        c,
        "UPDATE control.ingestion_run SET status = 'ABANDONED', finished_at = now() WHERE run_id = ?",
        abandoned.uuid
      ) shouldBe 1

      val late = Seq(
        "error_message = 'said late'",
        "rows_written = 9",
        "status = 'FAILED', error_class = 'transient'",
        // The zombie that finishes its work after its lease was taken.
        Ended,
        "status = 'RUNNING', finished_at = NULL"
      )
      for (run <- Seq(succeeded, abandoned); change <- late)
        withClue(s"$change: ") {
          val refused = intercept[SQLException](
            update(c, s"UPDATE control.ingestion_run SET $change WHERE run_id = ?", run.uuid)
          )
          refused.getSQLState shouldBe CheckViolation
          refused.getMessage should include("and what ended does not change")
        }

      // The way the engine asks: it changes nothing, and is told so by the count.
      update(
        c,
        s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ? AND status = 'RUNNING'",
        abandoned.uuid
      ) shouldBe 0
      query(c, "SELECT status FROM control.ingestion_run WHERE run_id = ?", abandoned.uuid) shouldBe
        Seq(Seq("ABANDONED"))
    }
    // Not the owner of the table either: the rule is the table's, not a privilege.
    as(Migrator) { c =>
      sqlState(update(c, "UPDATE control.ingestion_run SET error_message = 'rewritten'")) shouldBe
        CheckViolation
    }
  }

  test("what ended stays as it ended, whoever asks: a batch") {
    val source = newSource()
    val run = RunId.generate()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)()
      insertBatch(c, source, 1, run)()
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = ? WHERE source_id = ?",
        run.uuid,
        source
      ) shouldBe 1

      Seq(
        """outputs = '{"bronze/t": 5}'::jsonb""",
        "status = 'ABANDONED', committed_by_run = NULL, committed_at = NULL, outputs = NULL",
        s"$Abandoned, committed_by_run = NULL, committed_at = NULL, outputs = NULL",
        "status = 'PLANNED', committed_by_run = NULL, committed_at = NULL, outputs = NULL"
      ).foreach { change =>
        withClue(s"$change: ") {
          sqlState(
            update(c, s"UPDATE control.ingestion_batch SET $change WHERE source_id = ?", source)
          ) shouldBe CheckViolation
        }
      }

      // And a batch that was given up: who gave it up and why are said once.
      insertBatch(c, source, 2, run)()
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Abandoned, abandoned_by_run = ? " +
          "WHERE source_id = ? AND batch_seq = 2 AND status = 'PLANNED'",
        run.uuid,
        source
      ) shouldBe 1
      Seq(
        "abandon_reason = 'another reason'",
        """abandon_detail = '{"changed": []}'::jsonb""",
        "abandoned_by_run = NULL",
        "abandoned_at = now()",
        s"$Committed, committed_by_run = abandoned_by_run, abandoned_by_run = NULL, " +
          "abandoned_at = NULL, abandon_reason = NULL",
        "status = 'PLANNED', abandoned_by_run = NULL, abandoned_at = NULL, abandon_reason = NULL"
      ).foreach { change =>
        withClue(s"$change: ") {
          val refused = intercept[SQLException](
            update(
              c,
              s"UPDATE control.ingestion_batch SET $change WHERE source_id = ? AND batch_seq = 2",
              source
            )
          )
          refused.getSQLState shouldBe CheckViolation
          refused.getMessage should include("and what ended does not change")
        }
      }
    }
  }

  test("the engine's role gives a planned batch up, saying who, when and why, and plans the next") {
    val source = newSource()
    val run = RunId.generate()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)()
      insertBatch(c, source, 1, run)()

      update(
        c,
        s"""UPDATE control.ingestion_batch
           |   SET $Abandoned, abandoned_by_run = ?,
           |       abandon_detail = '{"changed": [{"item": "a.csv", "change": "is gone"}]}'::jsonb
           | WHERE txn_app_id = ? AND batch_seq = 1 AND status = 'PLANNED'""".stripMargin,
        run.uuid,
        s"$source/bronze"
      ) shouldBe 1

      query(
        c,
        """SELECT status, abandoned_by_run::text, abandoned_at <= now(), abandon_reason,
          |       abandon_detail #>> '{changed,0,item}', plan::text, committed_by_run::text, outputs::text
          |  FROM control.ingestion_batch WHERE source_id = ?""".stripMargin,
        source
      ) shouldBe Seq(
        Seq(
          "ABANDONED",
          run.toString,
          "t",
          "a file of it was written again",
          "a.csv",
          // The plan that was never run is still what the log says was to be read.
          """{"to": 10, "from": 0}""",
          null,
          null
        )
      )

      // Its number is not used again, and the sequence goes on from the next.
      withClue("the number of a batch that was given up: ")(
        sqlState(insertBatch(c, source, 1, run)()) shouldBe UniqueViolation
      )
      insertBatch(c, source, 2, run)()

      // One that no run gave up: an operator's, when there is a command for it (P7).
      val other = newSource()
      val ofOther = RunId.generate()
      insertRun(c, other, ofOther)()
      insertBatch(c, other, 1, ofOther)(
        "status" -> "'ABANDONED'",
        "abandoned_at" -> "now()",
        "abandon_reason" -> "'the source was reset'"
      )
    }
  }

  test("one batch of a sequence is planned at a time, and a number is used once") {
    val source = newSource()
    val run = RunId.generate()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)()
      insertBatch(c, source, 1, run)()

      // Two runs that both plan: a zombie, and the run that took its place.
      withClue("a second plan: ")(
        sqlState(insertBatch(c, source, 2, run)()) shouldBe UniqueViolation
      )
      withClue("the same number: ")(
        sqlState(insertBatch(c, source, 1, run)()) shouldBe UniqueViolation
      )

      update(
        c,
        s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = ? WHERE source_id = ?",
        run.uuid,
        source
      ) shouldBe 1
      insertBatch(c, source, 2, run)()
      withClue("a number that was committed: ") {
        sqlState(insertBatch(c, source, 1, run)()) shouldBe UniqueViolation
      }
      // Another source has a sequence of its own, which a run of its own plans in.
      val other = newSource()
      val ofOther = RunId.generate()
      insertRun(c, other, ofOther)()
      insertBatch(c, other, 1, ofOther)()
    }
  }

  test("a batch is refused that says of itself what cannot be") {
    val source = newSource()
    val run = RunId.generate()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)()

      val notBatches = Seq[(String, Seq[(String, String)])](
        "committed, by no run" ->
          Seq("status" -> "'COMMITTED'", "committed_at" -> "now()", "outputs" -> "'{}'::jsonb"),
        "committed, at no time" ->
          Seq(
            "status" -> "'COMMITTED'",
            "committed_by_run" -> text(run),
            "outputs" -> "'{}'::jsonb"
          ),
        "planned, with what it wrote" -> Seq("outputs" -> "'{}'::jsonb"),
        "planned, and committed by a run" -> Seq("committed_by_run" -> text(run)),
        "abandoned, at no time" ->
          Seq("status" -> "'ABANDONED'", "abandon_reason" -> "'a file was written again'"),
        "abandoned, for no reason" -> Seq("status" -> "'ABANDONED'", "abandoned_at" -> "now()"),
        "abandoned, for a reason that says nothing" ->
          Seq("status" -> "'ABANDONED'", "abandoned_at" -> "now()", "abandon_reason" -> "' \n'"),
        "abandoned, with what it wrote" ->
          Seq(
            "status" -> "'ABANDONED'",
            "abandoned_at" -> "now()",
            "abandon_reason" -> "'a file was written again'",
            "outputs" -> "'{}'::jsonb"
          ),
        "planned, and given up by a run" -> Seq("abandoned_by_run" -> text(run)),
        "planned, and given up at a time" -> Seq("abandoned_at" -> "now()"),
        "planned, with a reason to give it up" -> Seq("abandon_reason" -> "'why'"),
        "planned, with the detail of why it was given up" ->
          Seq("abandon_detail" -> "'{}'::jsonb"),
        "committed, with a reason to give it up" ->
          Seq(
            "status" -> "'COMMITTED'",
            "committed_by_run" -> text(run),
            "committed_at" -> "now()",
            "abandon_reason" -> "'why'"
          ),
        "a status that is none" -> Seq("status" -> "'RUNNING'"),
        "a number before the first" -> Seq("batch_seq" -> "0"),
        "a reprocess of no batch" -> Seq("run_kind" -> text(RunKind.Reprocess)),
        "a regular batch that reprocesses one" -> Seq("reprocess_of" -> "1"),
        "a reprocess of itself" -> Seq("run_kind" -> text(RunKind.Reprocess), "reprocess_of" -> "1")
      )
      notBatches.foreach { case (what, columns) =>
        withClue(s"$what: ")(
          sqlState(insertBatch(c, source, 1, run)(columns: _*)) shouldBe CheckViolation
        )
      }
      withClue("planned by a run that is none: ") {
        sqlState(
          insertBatch(c, source, 1, run)("planned_by_run" -> text(RunId.generate()))
        ) shouldBe
          ForeignKeyViolation
      }
      withClue("given up by a run that is none: ") {
        sqlState(
          insertBatch(c, source, 1, run)(
            "status" -> "'ABANDONED'",
            "abandoned_at" -> "now()",
            "abandon_reason" -> "'why'",
            "abandoned_by_run" -> text(RunId.generate())
          )
        ) shouldBe ForeignKeyViolation
      }
    }
  }

  test("a reprocess names a batch of its sequence before it, which the engine's role writes") {
    val source = newSource()
    val (first, again) = (RunId.generate(), RunId.generate())
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, first)()
      insertBatch(c, source, 1, first)()
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = '$first' " +
          s"WHERE source_id = '$source'"
      ) shouldBe 1
      insertRun(c, source, again)(
        "run_kind" -> text(RunKind.Reprocess),
        "requested_by" -> "'ops'",
        "reason" -> "'the parser was fixed'"
      )
      withClue("of a batch that there is not: ") {
        sqlState(
          insertBatch(c, source, 3, again)(
            "run_kind" -> text(RunKind.Reprocess),
            "reprocess_of" -> "2"
          )
        ) shouldBe ForeignKeyViolation
      }
      withClue("of a batch of another sequence: ") {
        val other = newSource()
        sqlState(
          insertBatch(c, other, 2, again)(
            "run_kind" -> text(RunKind.Reprocess),
            "reprocess_of" -> "1"
          )
        ) shouldBe ForeignKeyViolation
      }
      insertBatch(c, source, 2, again)("run_kind" -> text(RunKind.Reprocess), "reprocess_of" -> "1")
      query(
        c,
        "SELECT run_kind, reprocess_of::text FROM control.ingestion_batch WHERE source_id = ? " +
          "AND batch_seq = 2",
        source
      ) shouldBe Seq(Seq("reprocess", "1"))
      // What it reprocesses is written with its plan, and never changed.
      sqlState(
        update(
          c,
          s"UPDATE control.ingestion_batch SET reprocess_of = 1 WHERE source_id = '$source'"
        )
      ) shouldBe InsufficientPrivilege
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Backfills (V7, ADR-0021 §5)
  // -----------------------------------------------------------------------------------------------

  private val Asked = Seq("requested_by" -> "'ops'", "reason" -> "'load the history'")

  /** The table that a compaction says it compacts, and the lease that it does it under. */
  private val Compacts = Seq(
    "compaction_table" -> "'silver/sales/orders'",
    "compaction_lease_key" -> "'compaction:file:/srv/lake/silver/sales/orders'"
  )

  /** The table that a vacuum says it vacuums, and the lease that it does it under. */
  private val Vacuums = Seq(
    "vacuum_table" -> "'silver/sales/orders'",
    "vacuum_lease_key" -> "'compaction:file:/srv/lake/silver/sales/orders'"
  )

  /** The quarantine that an expiry says it is of, and the lease that it does it under. */
  private val Expires = Seq(
    "expire_table" -> "'_quarantine/silver/sales.orders'",
    "expire_lease_key" -> "'compaction:file:/srv/lake/_quarantine/silver/sales.orders'"
  )

  /** How many keys an erasure says it is of, and for how long its source keeps what it rejects. */
  private val Erases = Seq("erasure_keys" -> "3", "erasure_keeps_rejected_ms" -> "604800000")

  /**
   * A run of `kind` on `sequence`, which an operator asked for where its kind is an operator's,
   * and which says what it is of where it is a compaction, a vacuum, an expiry or an erasure.
   */
  private def runOn(c: Connection, source: String, sequence: String, kind: RunKind)(
      columns: (String, String)*
  ): RunId = {
    val run = RunId.generate()
    val asked = if (kind.operators) Asked else Nil
    val table = kind match {
      case RunKind.Compact => Compacts
      case RunKind.Vacuum => Vacuums
      case RunKind.Expire => Expires
      case RunKind.Erase => Erases
      case _ => Nil
    }
    insertRun(c, source, run)(
      (Seq("run_kind" -> text(kind), "txn_app_id" -> text(sequence)) ++ asked ++ table ++
        columns): _*
    )
    run
  }

  /** A backfill of `source` that `run` creates, unless `columns` say otherwise. */
  private def insertBackfill(c: Connection, source: String, run: RunId)(
      columns: (String, String)*
  ): String =
    insert(
      c,
      "backfill",
      Seq(
        "source_id" -> text(source),
        "layer" -> text(Layer.Bronze),
        "backfill_id" -> "'history-2024'",
        "range_from" -> "'2024-01-01T00:00:00Z'",
        "range_to" -> "'2024-06-01T00:00:00Z'",
        "chunk" -> "interval '7 days'",
        "created_by_run" -> text(run)
      )
    )(columns: _*)

  test("a run acts on a sequence of its own source and layer that its kind may act on") {
    val source = newSource()
    val regular = s"$source/bronze"
    val history = s"$source/bronze/backfill/history-2024"
    as(Engine) { c =>
      snapshot(c)
      // A backfill on its own sequence; an abandonment on either; every other kind on the
      // regular one, as the model has it (RunKind.ofRegular, ofBackfills).
      // In Bronze: a reconciliation is of Silver alone, and has a test of its own (V10).
      RunKind.All.filter(_.of(Layer.Bronze)).foreach { kind =>
        if (kind.ofRegular) runOn(c, source, regular, kind)()
        if (kind.ofBackfills) runOn(c, source, history, kind)()
      }

      val notRuns = Seq[(String, String, RunKind)](
        ("a backfill on the regular sequence", regular, RunKind.Backfill),
        ("a regular run on a backfill's", history, RunKind.Regular),
        ("a reset on a backfill's", history, RunKind.Reset),
        ("a reprocess on a backfill's", history, RunKind.Reprocess),
        ("the sequence of another source", s"${newSource()}/bronze", RunKind.Regular),
        ("the sequence of another layer", s"$source/silver", RunKind.Regular),
        ("a backfill of another source", s"${newSource()}/bronze/backfill/x", RunKind.Backfill),
        ("a backfill of another layer", s"$source/silver/backfill/x", RunKind.Backfill),
        ("an id that is not one", s"$source/bronze/backfill/History", RunKind.Backfill),
        ("an id with a '/'", s"$source/bronze/backfill/a/b", RunKind.Backfill),
        ("no id", s"$source/bronze/backfill/", RunKind.Backfill),
        ("an id that is too long", s"$source/bronze/backfill/${"x" * 64}", RunKind.Backfill),
        ("another word than backfill", s"$source/bronze/refill/x", RunKind.Backfill),
        // ADR-0006 had the lease of a backfill under this; ADR-0021 has it under its sequence.
        ("the key of ADR-0006", "backfill/history-2024", RunKind.Backfill)
      )
      notRuns.foreach { case (what, sequence, kind) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, sequence, kind)()) shouldBe "run_of_a_sequence_of_its_kind"
        }
      }
    }
  }

  test("a batch is of a sequence that its kind plans in: a chunk of a backfill on its own") {
    val source = newSource()
    val regular = s"$source/bronze"
    val history = s"$source/bronze/backfill/history-2024"
    as(Engine) { c =>
      snapshot(c)
      val run = runOn(c, source, history, RunKind.Backfill)()
      // Chunk 1 of the backfill, and batch 1 of the regular sequence: one number in two
      // sequences, which are two batches, each planned by a run of its own sequence.
      insertBatch(c, source, 1, run)(
        "txn_app_id" -> text(history),
        "run_kind" -> text(RunKind.Backfill)
      )
      val ofRegular = runOn(c, source, regular, RunKind.Regular)()
      insertBatch(c, source, 1, ofRegular)()

      // A run of one sequence plans, commits and gives up no batch of another.
      // Given up already, so that the one batch of a sequence that is planned is not in the way.
      withClue("a regular batch planned by a run of a backfill: ") {
        violated(
          insertBatch(c, source, 2, run)(
            "status" -> "'ABANDONED'",
            "abandoned_at" -> "now()",
            "abandon_reason" -> "'why'"
          )
        ) shouldBe "batch_planned_by_a_run_of_its_sequence"
      }
      withClue("a chunk planned by a run of the regular sequence: ") {
        violated(
          insertBatch(c, source, 2, ofRegular)(
            "txn_app_id" -> text(history),
            "run_kind" -> text(RunKind.Backfill),
            "status" -> "'ABANDONED'",
            "abandoned_at" -> "now()",
            "abandon_reason" -> "'why'"
          )
        ) shouldBe "batch_planned_by_a_run_of_its_sequence"
      }
      withClue("a chunk committed by a run of the regular sequence: ") {
        violated(
          update(
            c,
            s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = ? " +
              "WHERE txn_app_id = ? AND batch_seq = 1",
            ofRegular.uuid,
            history
          )
        ) shouldBe "batch_committed_by_a_run_of_its_sequence"
      }
      withClue("a chunk given up by a run of the regular sequence: ") {
        violated(
          update(
            c,
            s"UPDATE control.ingestion_batch SET $Abandoned, abandoned_by_run = ? " +
              "WHERE txn_app_id = ? AND batch_seq = 1",
            ofRegular.uuid,
            history
          )
        ) shouldBe "batch_abandoned_by_a_run_of_its_sequence"
      }

      val notBatches = Seq[(String, String, RunKind)](
        ("a chunk on the regular sequence", regular, RunKind.Backfill),
        ("a regular batch on a backfill's", history, RunKind.Regular),
        ("a reprocess on a backfill's", history, RunKind.Reprocess),
        (
          "a chunk of another source's backfill",
          s"${newSource()}/bronze/backfill/x",
          RunKind.Backfill
        ),
        ("a chunk of an id that is not one", s"$source/bronze/backfill/X", RunKind.Backfill)
      )
      notBatches.foreach { case (what, sequence, kind) =>
        withClue(s"$what: ") {
          val reprocessOf = Option.when(kind == RunKind.Reprocess)("reprocess_of" -> "1").toSeq
          violated(
            insertBatch(c, source, 2, run)(
              (Seq("txn_app_id" -> text(sequence), "run_kind" -> text(kind)) ++ reprocessOf): _*
            )
          ) shouldBe "batch_of_a_sequence_of_its_kind"
        }
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Reconciliations (V10, ADR-0028 §8)
  // -----------------------------------------------------------------------------------------------

  test("a reconciliation is a run and a batch of the regular sequence of its source in Silver") {
    val source = newSource()
    val (ofSilver, ofBronze) = (s"$source/silver", s"$source/bronze")
    val history = s"$source/silver/backfill/history-2024"
    val silver = "layer" -> text(Layer.Silver)
    as(Engine) { c =>
      snapshot(c)
      // It says neither who asked for it nor why: whoever schedules the source runs it.
      val run = runOn(c, source, ofSilver, RunKind.Reconcile)(silver)
      query(
        c,
        "SELECT run_kind, coalesce(requested_by, 'nobody'), coalesce(reason, 'none') " +
          "FROM control.ingestion_run WHERE run_id = ?",
        run.uuid
      ) shouldBe Seq(Seq("reconcile", "nobody", "none"))
      val notRuns = Seq[(String, Seq[(String, String)], String)](
        ("one that says who asked and why", silver +: Asked, "asked_for_iff_an_operator_action"),
        (
          "one of Bronze",
          Seq("txn_app_id" -> text(ofBronze)),
          "run_that_reconciles_is_of_silver"
        ),
        (
          "one on the sequence of a backfill",
          Seq(silver, "txn_app_id" -> text(history)),
          "run_of_a_sequence_of_its_kind"
        )
      )
      notRuns.foreach { case (what, columns, constraint) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, ofSilver, RunKind.Reconcile)(columns: _*)) shouldBe constraint
        }
      }

      // Its batch is of its kind, beside those of the runs of the source into Silver: the next
      // number of one sequence.
      val regular = runOn(c, source, ofSilver, RunKind.Regular)(silver)
      insertBatch(c, source, 1, regular)(silver, "txn_app_id" -> text(ofSilver))
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = ? " +
          "WHERE txn_app_id = ? AND batch_seq = 1",
        regular.uuid,
        ofSilver
      ) shouldBe 1
      val reconciliation = Seq(
        silver,
        "txn_app_id" -> text(ofSilver),
        "run_kind" -> text(RunKind.Reconcile)
      )
      insertBatch(c, source, 2, run)(reconciliation: _*)
      query(
        c,
        "SELECT batch_seq::text, run_kind FROM control.ingestion_batch WHERE txn_app_id = ? " +
          "ORDER BY batch_seq",
        ofSilver
      ) shouldBe Seq(Seq("1", "regular"), Seq("2", "reconcile"))
      // And the run of the source that finds it planned gives it up, as a run of its sequence.
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Abandoned, abandoned_by_run = ? " +
          "WHERE txn_app_id = ? AND batch_seq = 2",
        regular.uuid,
        ofSilver
      ) shouldBe 1

      // What the source said the time was is of a reconciliation that is committed, written by
      // the engine with its commit, and of no other batch.
      val said = "source_clock" -> "now()"
      val notSaid = Seq[(String, RunId, Seq[(String, String)])](
        ("a reconciliation that is planned", run, reconciliation :+ said),
        (
          "a batch of another kind that is committed",
          regular,
          Seq(
            silver,
            "txn_app_id" -> text(ofSilver),
            "status" -> "'COMMITTED'",
            "committed_at" -> "now()",
            "committed_by_run" -> text(regular),
            "outputs" -> """'{"silver/t": 4}'::jsonb""",
            said
          )
        )
      )
      notSaid.foreach { case (what, by, columns) =>
        withClue(s"of $what: ") {
          violated(insertBatch(c, source, 3, by)(columns: _*)) shouldBe
            "source_clock_of_a_reconciliation_that_is_committed"
        }
      }
      insertBatch(c, source, 3, run)(reconciliation: _*)
      update(
        c,
        s"UPDATE control.ingestion_batch SET $Committed, committed_by_run = ?, " +
          "source_clock = '2026-12-02T12:00:00.123456Z' WHERE txn_app_id = ? AND batch_seq = 3",
        run.uuid,
        ofSilver
      ) shouldBe 1
      query(
        c,
        "SELECT (source_clock AT TIME ZONE 'UTC')::text FROM control.ingestion_batch " +
          "WHERE txn_app_id = ? AND batch_seq = 3",
        ofSilver
      ) shouldBe Seq(Seq("2026-12-02 12:00:00.123456"))

      val inBronze = runOn(c, source, ofBronze, RunKind.Regular)()
      withClue("a batch of the kind in Bronze: ") {
        violated(
          insertBatch(c, source, 1, inBronze)("run_kind" -> text(RunKind.Reconcile))
        ) shouldBe "batch_that_reconciles_is_of_silver"
      }
      val chunks = runOn(c, source, history, RunKind.Backfill)(silver)
      withClue("a batch of the kind on the sequence of a backfill: ") {
        violated(
          insertBatch(c, source, 1, chunks)(
            silver,
            "txn_app_id" -> text(history),
            "run_kind" -> text(RunKind.Reconcile)
          )
        ) shouldBe "batch_of_a_sequence_of_its_kind"
      }
    }
  }

  test("a compaction is a run of its source and layer that says its table, and plans no batch") {
    val source = newSource()
    val (ofSilver, ofBronze) = (s"$source/silver", s"$source/bronze")
    val history = s"$source/bronze/backfill/history-2024"
    val silver = "layer" -> text(Layer.Silver)
    as(Engine) { c =>
      snapshot(c)
      // ADR-0031 §1: of the regular sequence of its source in either layer, beside whose runs it
      // is seen; it says neither who asked for it nor why, and it says its table and its lease.
      val run = runOn(c, source, ofSilver, RunKind.Compact)(silver)
      query(
        c,
        "SELECT run_kind, coalesce(reason, 'none'), compaction_table, compaction_lease_key, " +
          "coalesce(batch_seq::text, 'none') FROM control.ingestion_run WHERE run_id = ?",
        run.uuid
      ) shouldBe Seq(
        Seq(
          "compact",
          "none",
          "silver/sales/orders",
          "compaction:file:/srv/lake/silver/sales/orders",
          "none"
        )
      )
      // And of the quarantine of the source, which is another table (ADR-0033 §5).
      runOn(c, source, ofBronze, RunKind.Compact)(
        "compaction_table" -> text(s"_quarantine/bronze/$source"),
        "compaction_lease_key" -> text(s"compaction:file:/srv/lake/_quarantine/bronze/$source")
      )
      // One that found the lease of its table taken says which table it was for.
      runOn(c, source, ofSilver, RunKind.Compact)(
        silver,
        "status" -> text(RunStatus.SkippedLocked),
        "lease_epoch" -> "NULL",
        "finished_at" -> "now()"
      )

      val regular = runOn(c, source, ofSilver, RunKind.Regular)(silver)
      insertBatch(c, source, 1, regular)(silver, "txn_app_id" -> text(ofSilver))
      val notRuns = Seq[(String, RunKind, Seq[(String, String)], String)](
        (
          "one that says who asked and why",
          RunKind.Compact,
          silver +: Asked,
          "asked_for_iff_an_operator_action"
        ),
        (
          "one on the sequence of a backfill",
          RunKind.Compact,
          Seq("txn_app_id" -> text(history)),
          "run_of_a_sequence_of_its_kind"
        ),
        (
          "one that says no table",
          RunKind.Compact,
          Seq(silver, "compaction_table" -> "NULL"),
          "compaction_says_its_table_and_its_lease"
        ),
        (
          "one that says no lease",
          RunKind.Compact,
          Seq(silver, "compaction_lease_key" -> "NULL"),
          "compaction_says_its_table_and_its_lease"
        ),
        (
          "a table that is no name",
          RunKind.Compact,
          Seq(silver, "compaction_table" -> "' '"),
          "ingestion_run_compaction_table_check"
        ),
        (
          "the lease of a sequence",
          RunKind.Compact,
          Seq(silver, "compaction_lease_key" -> text(ofSilver)),
          "ingestion_run_compaction_lease_key_check"
        ),
        (
          "the lease of no table",
          RunKind.Compact,
          Seq(silver, "compaction_lease_key" -> "'compaction: '"),
          "ingestion_run_compaction_lease_key_check"
        ),
        (
          "one that took a batch",
          RunKind.Compact,
          Seq(silver, "batch_seq" -> "1"),
          "compaction_takes_no_batch"
        ),
        (
          "a regular run that says a table to compact",
          RunKind.Regular,
          silver +: Compacts,
          "compaction_says_its_table_and_its_lease"
        ),
        (
          "a regular run that says what it compacted",
          RunKind.Regular,
          Seq(silver, "compacted" -> """'{"whole": true, "under_leases": false}'"""),
          "compacted_by_a_compaction_that_ended"
        ),
        (
          "one that says what it compacted, and is still running",
          RunKind.Compact,
          Seq(silver, "compacted" -> """'{"whole": true, "under_leases": false}'"""),
          "compacted_by_a_compaction_that_ended"
        ),
        (
          "one that was skipped, and says what it compacted",
          RunKind.Compact,
          Seq(
            silver,
            "status" -> text(RunStatus.SkippedLocked),
            "lease_epoch" -> "NULL",
            "finished_at" -> "now()",
            "compacted" -> """'{"whole": true, "under_leases": false}'"""
          ),
          "compacted_by_a_compaction_that_ended"
        )
      )
      notRuns.foreach { case (what, kind, columns, constraint) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, ofSilver, kind)(columns: _*)) shouldBe constraint
        }
      }
      // No batch is of its kind: it plans none. Two rules of a batch refuse one, the kinds that
      // a batch has and those that plan in a sequence.
      sqlState(
        insertBatch(c, source, 2, run)(
          silver,
          "txn_app_id" -> text(ofSilver),
          "run_kind" -> text(RunKind.Compact)
        )
      ) shouldBe CheckViolation
    }
  }

  test(
    "what a compaction did is written with its end: how it tried, and its commit if it made one"
  ) {
    val source = newSource()
    val sequence = s"$source/bronze"
    val commit = """"commit": {"version": 12, "files_removed": 40, "bytes_removed": 4096, """ +
      """"files_added": 1, "bytes_added": 4000}"""
    // Each looked at its table first, at version 3, as a run does before it compacts anything.
    def ended(c: Connection, status: String, compacted: String): Int = {
      val run = runOn(c, source, sequence, RunKind.Compact)("compaction_from_version" -> "3")
      val failure = if (status == "FAILED") ", error_class = 'conflict'" else ""
      update(
        c,
        s"UPDATE control.ingestion_run SET status = '$status', finished_at = now()$failure, " +
          "compacted = ?::jsonb WHERE run_id = ? AND status = 'RUNNING'",
        compacted,
        run.uuid
      )
    }
    as(Engine) { c =>
      snapshot(c)
      // One that put files together, one that found nothing to put together, and one that lost
      // every attempt, the last of them under the leases of its writers.
      ended(c, "SUCCEEDED", s"""{"whole": false, "under_leases": false, $commit}""") shouldBe 1
      ended(c, "SUCCEEDED", """{"whole": true, "under_leases": false}""") shouldBe 1
      ended(c, "FAILED", """{"whole": true, "under_leases": true}""") shouldBe 1
      // And one that waited for those leases and did not come to hold them all (P11.10 c).
      ended(
        c,
        "FAILED",
        """{"whole": true, "under_leases": false, "waited_for_leases": true}"""
      ) shouldBe 1
      // And one whose table is not there yet says none of it.
      val nothing = runOn(c, source, sequence, RunKind.Compact)()
      update(
        c,
        s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ?",
        nothing.uuid
      ) shouldBe 1

      val notDocuments = Seq(
        "a list" -> "[true, false]",
        "a text" -> """"whole"""",
        "one that does not say whether the table whole" -> """{"under_leases": false}""",
        "one that does not say whether under the leases" -> """{"whole": true}""",
        "a table whole that is no yes or no" -> """{"whole": "yes", "under_leases": false}""",
        "leases that are a number" -> """{"whole": true, "under_leases": 1}""",
        "a field more" -> """{"whole": true, "under_leases": false, "attempts": 2}""",
        "a wait for the leases that is no yes or no" ->
          """{"whole": true, "under_leases": false, "waited_for_leases": "yes"}""",
        "leases that it held, and did not come to hold" ->
          """{"whole": true, "under_leases": true, "waited_for_leases": true}""",
        "a commit of one that did not come to hold the leases" ->
          s"""{"whole": true, "under_leases": false, "waited_for_leases": true, $commit}""",
        "a commit that is a number" -> """{"whole": true, "under_leases": false, "commit": 12}""",
        "a commit with no version" ->
          ("""{"whole": true, "under_leases": false, "commit": {"files_removed": 40, """ +
            """"bytes_removed": 4096, "files_added": 1, "bytes_added": 4000}}"""),
        "a commit with a count missing" ->
          ("""{"whole": true, "under_leases": false, "commit": {"version": 12, """ +
            """"files_removed": 40, "bytes_removed": 4096, "files_added": 1}}"""),
        "a commit with a field more" ->
          s"""{"whole": true, "under_leases": false, ${commit.dropRight(1)}, "rows": 0}}""",
        "a count that is below none" ->
          s"""{"whole": true, "under_leases": false, ${commit.replace("40", "-40")}}""",
        "a count that is no whole number" ->
          s"""{"whole": true, "under_leases": false, ${commit.replace("4096", "40.5")}}""",
        "a count that is a text" ->
          s"""{"whole": true, "under_leases": false, ${commit.replace("12,", "\"12\",")}}""",
        // A list is no commit and no count, whatever is in it.
        "a commit that is an empty list" ->
          """{"whole": true, "under_leases": false, "commit": []}""",
        "a commit that is a list of a commit" ->
          (s"""{"whole": true, "under_leases": false, """ +
            s"""${commit.replace("\"commit\": {", "\"commit\": [{")}]}"""),
        "a count that is a list of a number" ->
          s"""{"whole": true, "under_leases": false, ${commit.replace("12,", "[12],")}}""",
        "a count that is more than a count holds" ->
          s"""{"whole": true, "under_leases": false, ${commit.replace("12,", "1e30,")}}"""
      )
      notDocuments.foreach { case (what, document) =>
        withClue(s"$what: ") {
          violated(ended(c, "SUCCEEDED", document)) shouldBe "ingestion_run_compacted_check"
        }
      }
    }
  }

  test(
    "a compaction writes down the version that it first looked at its table from, and its " +
      "commit is after it"
  ) {
    val source = newSource()
    val sequence = s"$source/bronze"
    def commitAt(version: Int): String =
      s"""{"whole": true, "under_leases": false, "commit": {"version": $version, """ +
        """"files_removed": 2, "bytes_removed": 80, "files_added": 1, "bytes_added": 70}}"""
    def endedWith(c: Connection, run: RunId, compacted: String): Int = update(
      c,
      s"UPDATE control.ingestion_run SET $Ended, compacted = ?::jsonb WHERE run_id = ?",
      compacted,
      run.uuid
    )
    as(Engine) { c =>
      snapshot(c)
      // P11.8 f: written by the run while it runs, before it compacts anything, so that the
      // commit of one that then dies is looked for from there.
      val run = runOn(c, source, sequence, RunKind.Compact)()
      def lookedFrom(version: Int): Int = update(
        c,
        s"UPDATE control.ingestion_run SET compaction_from_version = $version WHERE run_id = ?",
        run.uuid
      )
      lookedFrom(7) shouldBe 1
      // Once, whoever asks (P11.10 c): told the same again, it keeps it, and it takes no other,
      // which would move where the commit of a run that died is looked for from.
      lookedFrom(7) shouldBe 1
      val moved = intercept[SQLException](lookedFrom(9))
      moved.getSQLState shouldBe CheckViolation
      moved.getMessage should include("looked at its table from version 7, which is written once")
      // A table has a version from its first commit, which is 0.
      runOn(c, source, sequence, RunKind.Compact)("compaction_from_version" -> "0")

      val notRuns = Seq[(String, RunKind, Seq[(String, String)], String)](
        (
          "a regular run that looks at a table to compact it",
          RunKind.Regular,
          Seq("compaction_from_version" -> "7"),
          "looked_at_its_table_as_a_compaction_that_ran"
        ),
        (
          "a compaction that was skipped, and looked at its table",
          RunKind.Compact,
          Seq(
            "status" -> text(RunStatus.SkippedLocked),
            "lease_epoch" -> "NULL",
            "finished_at" -> "now()",
            "compaction_from_version" -> "7"
          ),
          "looked_at_its_table_as_a_compaction_that_ran"
        ),
        (
          "a version below the first",
          RunKind.Compact,
          Seq("compaction_from_version" -> "-1"),
          "ingestion_run_compaction_from_version_check"
        )
      )
      notRuns.foreach { case (what, kind, columns, constraint) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, sequence, kind)(columns: _*)) shouldBe constraint
        }
      }

      // Its commit is after the version that it looked from: the next, at the least.
      endedWith(c, run, commitAt(8)) shouldBe 1
      Seq("at that version" -> 7, "before it" -> 6).foreach { case (what, version) =>
        withClue(s"a commit $what: ") {
          val looked = runOn(c, source, sequence, RunKind.Compact)("compaction_from_version" -> "7")
          violated(endedWith(c, looked, commitAt(version))) shouldBe
            "commit_of_a_compaction_after_what_it_looked_from"
        }
      }
      // And a run that says its commit looked at its table.
      withClue("a commit of a run that did not look at its table: ") {
        val blind = runOn(c, source, sequence, RunKind.Compact)()
        violated(endedWith(c, blind, commitAt(8))) shouldBe
          "commit_of_a_compaction_after_what_it_looked_from"
      }
      // One that found nothing to put together looked too, and says no commit.
      val nothing = runOn(c, source, sequence, RunKind.Compact)("compaction_from_version" -> "7")
      endedWith(c, nothing, """{"whole": true, "under_leases": false}""") shouldBe 1
    }
  }

  test(
    "what a compaction that ended with no commit said had committed is written once, by the " +
      "one that looked for it, and its own row stays as it ended"
  ) {
    val source = newSource()
    val sequence = s"$source/silver"
    val silver = "layer" -> text(Layer.Silver)
    val commit = """{"whole": false, "under_leases": true, "commit": {"version": 12, """ +
      """"files_removed": 40, "bytes_removed": 4096, "files_added": 1, "bytes_added": 4000}}"""
    // Each died having looked at its table at version 7: a look that is whole starts at 8.
    val ofItsTable = "compaction:file:/srv/lake/silver/sales/orders"
    def found(
        c: Connection,
        dead: RunId,
        by: RunId,
        compacted: String,
        from: Long = 8,
        table: String = ofItsTable
    ): Int =
      update(
        c,
        "INSERT INTO control.compaction_found (run_id, found_by_run, compacted, " +
          "looked_from_version, compaction_lease_key) VALUES (?, ?, ?::jsonb, ?, ?)",
        dead.uuid,
        by.uuid,
        compacted,
        Long.box(from),
        table
      )
    as(Engine) { c =>
      snapshot(c)
      // Two compactions of a table that died having looked at it, and the one that came after.
      def died(): RunId = {
        val dead = runOn(c, source, sequence, RunKind.Compact)(
          silver,
          "compaction_from_version" -> "7"
        )
        update(
          c,
          "UPDATE control.ingestion_run SET status = 'ABANDONED', finished_at = now() " +
            "WHERE run_id = ?",
          dead.uuid
        ) shouldBe 1
        dead
      }
      val (committed, empty, another) = (died(), died(), died())
      val next = runOn(c, source, sequence, RunKind.Compact)(silver)

      // P11.8 f: what the log of its table says of each, in a row of its own: its commit, as
      // the run would have said it with its end, or that it made none.
      found(c, committed, next, commit) shouldBe 1
      found(c, empty, next, null) shouldBe 1
      query(
        c,
        "SELECT found_by_run::text, found_at <= now(), compacted #>> '{commit,version}', " +
          "compacted ->> 'under_leases' FROM control.compaction_found WHERE run_id = ?",
        committed.uuid
      ) shouldBe Seq(Seq(next.toString, "t", "12", "true"))
      query(
        c,
        "SELECT coalesce(compacted::text, 'none') FROM control.compaction_found " +
          "WHERE run_id = ?",
        empty.uuid
      ) shouldBe Seq(Seq("none"))

      // Once: a compaction that died has one row, whoever looks again.
      sqlState(found(c, committed, next, commit)) shouldBe UniqueViolation
      sqlState(found(c, empty, next, commit)) shouldBe UniqueViolation
      // What it says is a commit, whole; and it is said by another run, which is one.
      val notFound = Seq(
        "how it tried, and no commit" -> """{"whole": false, "under_leases": true}""",
        "a commit and nothing else" -> """{"commit": {"version": 12}}""",
        "a commit with a count missing" -> commit.replace(""", "bytes_added": 4000""", ""),
        "a list" -> "[12]"
      )
      notFound.foreach { case (what, document) =>
        withClue(s"$what: ") {
          violated(found(c, another, next, document)) shouldBe
            "compaction_found_compacted_check"
        }
      }
      withClue("said by itself: ") {
        violated(found(c, another, another, commit)) shouldBe "compaction_found_check"
      }
      // P11.10 c: with the first version of the log that was read, which a commit that was
      // found is not before.
      withClue("found before what was read: ") {
        violated(found(c, another, next, commit, from = 13)) shouldBe "found_in_what_was_read"
      }
      withClue("read from before the first version: ") {
        violated(found(c, another, next, commit, from = -1)) shouldBe
          "compaction_found_looked_from_version_check"
      }
      withClue("read from no version: ") {
        sqlState(
          update(
            c,
            "INSERT INTO control.compaction_found (run_id, found_by_run) VALUES (?, ?)",
            another.uuid,
            next.uuid
          )
        ) shouldBe NotNullViolation
      }
      withClue("said by a run that is none: ") {
        sqlState(found(c, another, RunId.generate(), commit)) shouldBe ForeignKeyViolation
      }
      val noSuch = "is no compaction that ended with no commit said, having looked at its table"
      withClue("of a run that is none: ") {
        val refused = intercept[SQLException](found(c, RunId.generate(), next, commit))
        refused.getSQLState shouldBe CheckViolation
        refused.getMessage should include(noSuch)
      }

      // P11.10 c: of a compaction of the table, by a compaction of the same table, as the
      // table itself holds them; and of one that ended with no commit said, having looked.
      def ended(status: String, columns: (String, String)*): RunId = {
        val run = runOn(c, source, sequence, RunKind.Compact)((silver +: columns): _*)
        val failure = if (status == "FAILED") ", error_class = 'transient'" else ""
        if (status != "RUNNING")
          update(
            c,
            s"UPDATE control.ingestion_run SET status = '$status', finished_at = now()$failure " +
              "WHERE run_id = ?",
            run.uuid
          ) shouldBe 1
        run
      }
      val looked = "compaction_from_version" -> "7"
      val elsewhere = "compaction:file:/srv/lake/silver/sales/returns"
      val ofAnother = ended(
        "ABANDONED",
        looked,
        "compaction_table" -> "'silver/sales/returns'",
        "compaction_lease_key" -> s"'$elsewhere'"
      )
      val byAnother = ended(
        "RUNNING",
        "compaction_table" -> "'silver/sales/returns'",
        "compaction_lease_key" -> s"'$elsewhere'"
      )
      val regular = runOn(c, source, sequence, RunKind.Regular)(silver)
      update(
        c,
        "UPDATE control.ingestion_run SET status = 'ABANDONED', finished_at = now() " +
          "WHERE run_id = ?",
        regular.uuid
      ) shouldBe 1
      withClue("of a compaction of another table: ") {
        violated(found(c, ofAnother, next, commit)) shouldBe
          "found_of_a_compaction_of_the_table"
      }
      withClue("by a compaction of another table: ") {
        violated(found(c, another, byAnother, commit)) shouldBe
          "found_by_a_compaction_of_the_table"
        violated(found(c, ofAnother, next, commit, table = elsewhere)) shouldBe
          "found_by_a_compaction_of_the_table"
      }
      val notUnsaid = Seq(
        "a run that is no compaction" -> regular,
        "one that runs" -> ended("RUNNING", looked),
        "one that ended well" -> ended("SUCCEEDED", looked),
        "one that was abandoned before it looked at its table" -> ended("ABANDONED"),
        "one that failed before it looked at its table" -> ended("FAILED")
      )
      notUnsaid.foreach { case (what, run) =>
        withClue(s"of $what: ") {
          val refused = intercept[SQLException](found(c, run, next, commit))
          refused.getSQLState shouldBe CheckViolation
          refused.getMessage should include(noSuch)
        }
      }
      // And of one that failed, having looked, as of one that was abandoned.
      found(c, ended("FAILED", looked), next, null) shouldBe 1

      // The row of the run that died says nothing of it, and stays as it ended (V1): it is
      // why what was found has a row of its own.
      val refused = intercept[SQLException](
        update(
          c,
          "UPDATE control.ingestion_run SET compacted = ?::jsonb WHERE run_id = ?",
          commit,
          committed.uuid
        )
      )
      refused.getSQLState shouldBe CheckViolation
      refused.getMessage should include("and what ended does not change")
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Vacuums (V15, ADR-0034)
  // -----------------------------------------------------------------------------------------------

  test("a vacuum is a run of its source and layer that says its table, and plans no batch") {
    val source = newSource()
    val (ofSilver, ofBronze) = (s"$source/silver", s"$source/bronze")
    val history = s"$source/bronze/backfill/history-2024"
    val silver = "layer" -> text(Layer.Silver)
    as(Engine) { c =>
      snapshot(c)
      // Of the regular sequence of its source in either layer, beside whose runs it is seen; it
      // says neither who asked for it nor why, and it says its table and its lease, which is
      // that of the compaction of the table.
      val run = runOn(c, source, ofSilver, RunKind.Vacuum)(silver)
      query(
        c,
        "SELECT run_kind, coalesce(reason, 'none'), vacuum_table, vacuum_lease_key, " +
          "coalesce(batch_seq::text, 'none'), coalesce(compaction_table, 'none') " +
          "FROM control.ingestion_run WHERE run_id = ?",
        run.uuid
      ) shouldBe Seq(
        Seq(
          "vacuum",
          "none",
          "silver/sales/orders",
          "compaction:file:/srv/lake/silver/sales/orders",
          "none",
          "none"
        )
      )
      // And of the quarantine of the source, which is another table.
      runOn(c, source, ofBronze, RunKind.Vacuum)(
        "vacuum_table" -> text(s"_quarantine/bronze/$source"),
        "vacuum_lease_key" -> text(s"compaction:file:/srv/lake/_quarantine/bronze/$source")
      )
      // One that found the lease of its table taken says which table it was for.
      runOn(c, source, ofSilver, RunKind.Vacuum)(
        silver,
        "status" -> text(RunStatus.SkippedLocked),
        "lease_epoch" -> "NULL",
        "finished_at" -> "now()"
      )

      val regular = runOn(c, source, ofSilver, RunKind.Regular)(silver)
      insertBatch(c, source, 1, regular)(silver, "txn_app_id" -> text(ofSilver))
      val did = """'{"retention_ms": 604800000, "horizon_ms": 1797000000000}'"""
      val notRuns = Seq[(String, RunKind, Seq[(String, String)], String)](
        (
          "one that says who asked and why",
          RunKind.Vacuum,
          silver +: Asked,
          "asked_for_iff_an_operator_action"
        ),
        (
          "one on the sequence of a backfill",
          RunKind.Vacuum,
          Seq("txn_app_id" -> text(history)),
          "run_of_a_sequence_of_its_kind"
        ),
        (
          "one that says no table",
          RunKind.Vacuum,
          Seq(silver, "vacuum_table" -> "NULL"),
          "vacuum_says_its_table_and_its_lease"
        ),
        (
          "one that says no lease",
          RunKind.Vacuum,
          Seq(silver, "vacuum_lease_key" -> "NULL"),
          "vacuum_says_its_table_and_its_lease"
        ),
        (
          "a table that is no name",
          RunKind.Vacuum,
          Seq(silver, "vacuum_table" -> "' '"),
          "ingestion_run_vacuum_table_check"
        ),
        (
          "the lease of a sequence",
          RunKind.Vacuum,
          Seq(silver, "vacuum_lease_key" -> text(ofSilver)),
          "ingestion_run_vacuum_lease_key_check"
        ),
        (
          "the lease of no table",
          RunKind.Vacuum,
          Seq(silver, "vacuum_lease_key" -> "'compaction: '"),
          "ingestion_run_vacuum_lease_key_check"
        ),
        (
          "one that took a batch",
          RunKind.Vacuum,
          Seq(silver, "batch_seq" -> "1"),
          "vacuum_takes_no_batch"
        ),
        (
          "one that says a table to compact too",
          RunKind.Vacuum,
          silver +: Compacts,
          "compaction_says_its_table_and_its_lease"
        ),
        (
          "a compaction that says a table to vacuum too",
          RunKind.Compact,
          silver +: Vacuums,
          "vacuum_says_its_table_and_its_lease"
        ),
        (
          "a regular run that says a table to vacuum",
          RunKind.Regular,
          silver +: Vacuums,
          "vacuum_says_its_table_and_its_lease"
        ),
        (
          "a regular run that says what it vacuumed",
          RunKind.Regular,
          Seq(silver, "vacuumed" -> did),
          "vacuumed_by_a_vacuum_that_ended"
        ),
        (
          "one that says what it vacuumed, and is still running",
          RunKind.Vacuum,
          Seq(silver, "vacuumed" -> did),
          "vacuumed_by_a_vacuum_that_ended"
        ),
        (
          "one that was skipped, and says what it vacuumed",
          RunKind.Vacuum,
          Seq(
            silver,
            "status" -> text(RunStatus.SkippedLocked),
            "lease_epoch" -> "NULL",
            "finished_at" -> "now()",
            "vacuumed" -> did
          ),
          "vacuumed_by_a_vacuum_that_ended"
        )
      )
      notRuns.foreach { case (what, kind, columns, constraint) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, ofSilver, kind)(columns: _*)) shouldBe constraint
        }
      }
      // No batch is of its kind: it plans none.
      sqlState(
        insertBatch(c, source, 2, run)(
          silver,
          "txn_app_id" -> text(ofSilver),
          "run_kind" -> text(RunKind.Vacuum)
        )
      ) shouldBe CheckViolation
    }
  }

  private val VacuumStart =
    """"start": {"version": 12, "files_to_delete": 40, "bytes_to_delete": 4096}"""
  private val VacuumEnd =
    """"end": {"version": 13, "files_deleted": 40, "directories": 3, "completed": true}"""
  private val WentBy = """"retention_ms": 604800000, "horizon_ms": 1797000000000"""

  /** What a vacuum left of the log of its table, after the commit of its end at 13 (V18). */
  private val LogLeft =
    """"log": {"checkpoint": 13, "first_commit": 9, "temps_removed": 14, "temps_kept": 1}"""

  test(
    "what a vacuum did is written with its end: by what it went, and each commit that it made"
  ) {
    val source = newSource()
    val sequence = s"$source/bronze"
    // Each looked at its table first, at version 3, as a run does before it vacuums it.
    def ended(c: Connection, status: String, vacuumed: String): Int = {
      val run = runOn(c, source, sequence, RunKind.Vacuum)("vacuum_from_version" -> "3")
      val failure = if (status == "FAILED") ", error_class = 'transient'" else ""
      update(
        c,
        s"UPDATE control.ingestion_run SET status = '$status', finished_at = now()$failure, " +
          "vacuumed = ?::jsonb WHERE run_id = ? AND status = 'RUNNING'",
        vacuumed,
        run.uuid
      )
    }
    as(Engine) { c =>
      snapshot(c)
      // One that deleted, one that had nothing to delete, which makes its two commits all the
      // same, and one that was denied the delete of two files, and completed.
      ended(c, "SUCCEEDED", s"{$WentBy, $VacuumStart, $VacuumEnd}") shouldBe 1
      ended(
        c,
        "SUCCEEDED",
        s"""{$WentBy, "start": {"version": 4, "files_to_delete": 0, "bytes_to_delete": 0}, """ +
          """"end": {"version": 5, "files_deleted": 0, "directories": 1, "completed": true}}"""
      ) shouldBe 1
      ended(
        c,
        "SUCCEEDED",
        s"{$WentBy, $VacuumStart, ${VacuumEnd.replace("\"files_deleted\": 40", "\"files_deleted\": 38")}}"
      ) shouldBe 1
      // One that looked at the log of its table after its VACUUM says what it left of it
      // (V18, ADR-0035): where its checkpoint is, from which commit the log goes on, and the
      // temporary files of its commits; a checkpoint may be of a version after that of its end.
      ended(c, "SUCCEEDED", s"{$WentBy, $VacuumStart, $VacuumEnd, $LogLeft}") shouldBe 1
      ended(
        c,
        "SUCCEEDED",
        s"{$WentBy, $VacuumStart, $VacuumEnd, ${LogLeft.replace("\"checkpoint\": 13", "\"checkpoint\": 15").replace("9", "15")}}"
      ) shouldBe 1
      // One that failed says by what it went, and no commit; and one whose end says that it
      // failed says so.
      ended(c, "FAILED", s"{$WentBy}") shouldBe 1
      ended(
        c,
        "FAILED",
        s"{$WentBy, $VacuumStart, ${VacuumEnd.replace("true", "false")}}"
      ) shouldBe 1
      // And one whose table is not there yet says none of it.
      val nothing = runOn(c, source, sequence, RunKind.Vacuum)()
      update(
        c,
        s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ?",
        nothing.uuid
      ) shouldBe 1

      val notDocuments = Seq(
        "a list" -> "[604800000]",
        "a text" -> """"vacuumed"""",
        "one that does not say by what retention" ->
          s"""{"horizon_ms": 1797000000000, $VacuumStart, $VacuumEnd}""",
        "a retention that is a text" ->
          s"""{"retention_ms": "7 days", "horizon_ms": 1797000000000, $VacuumStart, $VacuumEnd}""",
        "a retention below none" ->
          s"""{"retention_ms": -1, "horizon_ms": 1797000000000, $VacuumStart, $VacuumEnd}""",
        "a horizon that is a text" ->
          s"""{"retention_ms": 0, "horizon_ms": "2026-12-11T08:00:00Z", $VacuumStart, $VacuumEnd}""",
        "a field more" -> s"""{$WentBy, $VacuumStart, $VacuumEnd, "dry_run": true}""",
        "a start that is a number" -> s"""{$WentBy, "start": 12}""",
        "a start with no version" ->
          s"""{$WentBy, "start": {"files_to_delete": 40, "bytes_to_delete": 4096}}""",
        "a start with a count missing" ->
          s"""{$WentBy, "start": {"version": 12, "files_to_delete": 40}}""",
        "a start with a field more" ->
          s"""{$WentBy, ${VacuumStart.dropRight(1)}, "rows": 0}}""",
        "a count that is below none" ->
          s"""{$WentBy, ${VacuumStart.replace("40", "-40")}, $VacuumEnd}""",
        "a count that is no whole number" ->
          s"""{$WentBy, ${VacuumStart.replace("4096", "40.5")}, $VacuumEnd}""",
        "a count that is a text" ->
          s"""{$WentBy, ${VacuumStart.replace("12,", "\"12\",")}, $VacuumEnd}""",
        // A list is no commit and no count, whatever is in it.
        "a start that is an empty list" -> s"""{$WentBy, "start": []}""",
        "a start that is a list of a start" ->
          s"""{$WentBy, ${VacuumStart.replace("\"start\": {", "\"start\": [{")}]}""",
        "a count that is a list of a number" ->
          s"""{$WentBy, ${VacuumStart.replace("12,", "[12],")}, $VacuumEnd}""",
        "a count that is more than a count holds" ->
          s"""{$WentBy, ${VacuumStart.replace("40,", "1e30,")}, $VacuumEnd}""",
        // The commit of an end is of a vacuum that started, and comes after that of its start.
        "an end with no start" -> s"""{$WentBy, $VacuumEnd}""",
        "an end at the version of its start" ->
          s"""{$WentBy, $VacuumStart, ${VacuumEnd.replace("13", "12")}}""",
        "an end before its start" ->
          s"""{$WentBy, $VacuumStart, ${VacuumEnd.replace("13", "11")}}""",
        "an end that is a number" -> s"""{$WentBy, $VacuumStart, "end": 13}""",
        "an end with a count missing" ->
          (s"""{$WentBy, $VacuumStart, "end": {"version": 13, "files_deleted": 40, """ +
            """"completed": true}}"""),
        "an end that does not say whether it completed" ->
          s"""{$WentBy, $VacuumStart, ${VacuumEnd.replace(""", "completed": true""", "")}}""",
        "an end that says so with a text" ->
          s"""{$WentBy, $VacuumStart, ${VacuumEnd.replace("true", "\"COMPLETED\"")}}""",
        "an end with a field more" ->
          s"""{$WentBy, $VacuumStart, ${VacuumEnd.dropRight(1)}, "status": "COMPLETED"}}""",
        // What it left of a log is said whole, of a vacuum whose VACUUM ended, after its end.
        "a log with no commit of an end" -> s"{$WentBy, $VacuumStart, $LogLeft}",
        "a log that is a number" -> s"""{$WentBy, $VacuumStart, $VacuumEnd, "log": 13}""",
        "a log with a checkpoint before its end" ->
          s"{$WentBy, $VacuumStart, $VacuumEnd, ${LogLeft.replace("\"checkpoint\": 13", "\"checkpoint\": 12")}}",
        "a log whose first commit is after its checkpoint" ->
          s"{$WentBy, $VacuumStart, $VacuumEnd, ${LogLeft.replace("\"first_commit\": 9", "\"first_commit\": 14")}}",
        "a log with a count missing" ->
          s"{$WentBy, $VacuumStart, $VacuumEnd, ${LogLeft.replace(""", "temps_kept": 1""", "")}}",
        "a log with a count below zero" ->
          s"{$WentBy, $VacuumStart, $VacuumEnd, ${LogLeft.replace("\"temps_removed\": 14", "\"temps_removed\": -1")}}",
        "a log with a field more" ->
          s"""{$WentBy, $VacuumStart, $VacuumEnd, ${LogLeft.dropRight(1)}, "names": []}}"""
      )
      notDocuments.foreach { case (what, document) =>
        withClue(s"$what: ") {
          violated(ended(c, "FAILED", document)) shouldBe "ingestion_run_vacuumed_check"
        }
      }
      // What a run says of itself has its horizon, which it knows.
      withClue("one that does not say by what horizon: ") {
        violated(
          ended(c, "SUCCEEDED", s"""{"retention_ms": 604800000, $VacuumStart, $VacuumEnd}""")
        ) shouldBe "vacuumed_says_its_horizon"
      }
    }
  }

  test(
    "a vacuum writes down the version that it looked at its table from, its commits are " +
      "after it, and one that ended well says both"
  ) {
    val source = newSource()
    val sequence = s"$source/bronze"
    def commitsAt(start: Int): String =
      s"""{$WentBy, "start": {"version": $start, "files_to_delete": 2, "bytes_to_delete": 80}, """ +
        s""""end": {"version": ${start + 1}, "files_deleted": 2, "directories": 1, """ +
        """"completed": true}}"""
    def endedWith(c: Connection, run: RunId, vacuumed: String, how: String = Ended): Int = update(
      c,
      s"UPDATE control.ingestion_run SET $how, vacuumed = ?::jsonb WHERE run_id = ?",
      vacuumed,
      run.uuid
    )
    val failed = "status = 'FAILED', finished_at = now(), error_class = 'transient'"
    as(Engine) { c =>
      snapshot(c)
      // Written by the run while it runs, before it deletes anything, so that the commits of
      // one that then dies are looked for from there.
      val run = runOn(c, source, sequence, RunKind.Vacuum)()
      def lookedFrom(version: Int): Int = update(
        c,
        s"UPDATE control.ingestion_run SET vacuum_from_version = $version WHERE run_id = ?",
        run.uuid
      )
      lookedFrom(7) shouldBe 1
      // Once, whoever asks: told the same again, it keeps it, and it takes no other.
      lookedFrom(7) shouldBe 1
      val moved = intercept[SQLException](lookedFrom(9))
      moved.getSQLState shouldBe CheckViolation
      moved.getMessage should include("looked at its table from version 7, which is written once")
      // A table has a version from its first commit, which is 0.
      runOn(c, source, sequence, RunKind.Vacuum)("vacuum_from_version" -> "0")

      val notRuns = Seq[(String, RunKind, Seq[(String, String)], String)](
        (
          "a regular run that looks at a table to vacuum it",
          RunKind.Regular,
          Seq("vacuum_from_version" -> "7"),
          "looked_at_its_table_as_a_vacuum_that_ran"
        ),
        (
          "a compaction that looks at its table to vacuum it",
          RunKind.Compact,
          Seq("vacuum_from_version" -> "7"),
          "looked_at_its_table_as_a_vacuum_that_ran"
        ),
        (
          "a vacuum that looks at its table to compact it",
          RunKind.Vacuum,
          Seq("compaction_from_version" -> "7"),
          "looked_at_its_table_as_a_compaction_that_ran"
        ),
        (
          "a vacuum that was skipped, and looked at its table",
          RunKind.Vacuum,
          Seq(
            "status" -> text(RunStatus.SkippedLocked),
            "lease_epoch" -> "NULL",
            "finished_at" -> "now()",
            "vacuum_from_version" -> "7"
          ),
          "looked_at_its_table_as_a_vacuum_that_ran"
        ),
        (
          "a version below the first",
          RunKind.Vacuum,
          Seq("vacuum_from_version" -> "-1"),
          "ingestion_run_vacuum_from_version_check"
        )
      )
      notRuns.foreach { case (what, kind, columns, constraint) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, sequence, kind)(columns: _*)) shouldBe constraint
        }
      }

      // The commit of its start is after the version that it looked from: the next, at the
      // least.
      endedWith(c, run, commitsAt(8)) shouldBe 1
      Seq("at that version" -> 7, "before it" -> 6).foreach { case (what, version) =>
        withClue(s"a start $what: ") {
          val looked = runOn(c, source, sequence, RunKind.Vacuum)("vacuum_from_version" -> "7")
          violated(endedWith(c, looked, commitsAt(version))) shouldBe
            "commits_of_a_vacuum_after_what_it_looked_from"
        }
      }
      // And a run that says its commits looked at its table.
      withClue("commits of a run that did not look at its table: ") {
        val blind = runOn(c, source, sequence, RunKind.Vacuum)()
        violated(endedWith(c, blind, commitsAt(8))) shouldBe
          "commits_of_a_vacuum_after_what_it_looked_from"
      }

      // A vacuum makes its two commits whether it has anything to delete or not: one that
      // looked at its table and ended well says the commit of its end, and that it completed.
      val unsaid = Seq(
        "nothing of what it did" -> null,
        "by what it went, and no commit" -> s"{$WentBy}",
        "the commit of its start alone" -> s"{$WentBy, $VacuumStart}",
        "an end that did not complete" ->
          s"{$WentBy, $VacuumStart, ${VacuumEnd.replace("true", "false")}}"
      )
      unsaid.foreach { case (what, document) =>
        withClue(s"one that ended well and says $what: ") {
          val looked = runOn(c, source, sequence, RunKind.Vacuum)("vacuum_from_version" -> "7")
          violated(endedWith(c, looked, document)) shouldBe "vacuum_that_ended_well_says_its_end"
          // One that failed may say any of them.
          endedWith(c, looked, document, failed) shouldBe 1
        }
      }
    }
  }

  test("a vacuum that deleted nothing for a run in flight says which run, and no commit") {
    val source = newSource()
    val sequence = s"$source/bronze"
    val failed = "status = 'FAILED', finished_at = now(), error_class = 'transient'"
    as(Engine) { c =>
      snapshot(c)
      val inFlight = runOn(c, source, sequence, RunKind.Regular)()
      def kept(
          how: String,
          vacuumed: String,
          forRun: Option[RunId] = Some(inFlight),
          kind: RunKind = RunKind.Vacuum,
          columns: Seq[(String, String)] = Nil
      ): Int = {
        val run = runOn(c, source, sequence, kind)(columns: _*)
        update(
          c,
          s"UPDATE control.ingestion_run SET $how, vacuumed = ?::jsonb, kept_for_run = ? " +
            "WHERE run_id = ?",
          vacuumed,
          forRun.getOrElse(run).uuid,
          run.uuid
        )
      }
      // ADR-0034: written with its end, by one that failed having made no commit.
      kept(failed, s"{$WentBy}") shouldBe 1

      val rule = "kept_for_a_run_by_a_vacuum_that_deleted_nothing"
      withClue("one that ended well: ")(violated(kept(Ended, s"{$WentBy}")) shouldBe rule)
      withClue("one that says the commit of its start: ") {
        violated(
          kept(failed, s"{$WentBy, $VacuumStart}", columns = Seq("vacuum_from_version" -> "7"))
        ) shouldBe rule
      }
      withClue("one that had looked at its table to vacuum it: ") {
        violated(kept(failed, s"{$WentBy}", columns = Seq("vacuum_from_version" -> "7"))) shouldBe
          rule
      }
      withClue("one that does not say by what horizon: ") {
        violated(kept(failed, null)) shouldBe rule
      }
      withClue("for itself: ")(violated(kept(failed, s"{$WentBy}", forRun = None)) shouldBe rule)
      withClue("a compaction: ") {
        violated(kept(failed, null, kind = RunKind.Compact)) shouldBe rule
      }
      withClue("for a run that is none: ") {
        sqlState(kept(failed, s"{$WentBy}", forRun = Some(RunId.generate()))) shouldBe
          ForeignKeyViolation
      }
    }
  }

  test(
    "what a vacuum that ended with no end said had done is written once, by the one that " +
      "looked for it, and its own row stays as it ended"
  ) {
    val source = newSource()
    val sequence = s"$source/silver"
    val silver = "layer" -> text(Layer.Silver)
    // What the commits of a run say, with no horizon, which no commit says.
    val started = s"""{"retention_ms": 604800000, $VacuumStart}"""
    val both = s"""{"retention_ms": 604800000, $VacuumStart, $VacuumEnd}"""
    // Each died having looked at its table at version 7: a look that is whole starts at 8.
    val ofItsTable = "compaction:file:/srv/lake/silver/sales/orders"
    def found(
        c: Connection,
        dead: RunId,
        by: RunId,
        vacuumed: String,
        from: Long = 8,
        table: String = ofItsTable
    ): Int =
      update(
        c,
        "INSERT INTO control.vacuum_found (run_id, found_by_run, vacuumed, " +
          "looked_from_version, vacuum_lease_key) VALUES (?, ?, ?::jsonb, ?, ?)",
        dead.uuid,
        by.uuid,
        vacuumed,
        Long.box(from),
        table
      )
    as(Engine) { c =>
      snapshot(c)
      def ended(status: String, columns: (String, String)*): RunId = {
        val run = runOn(c, source, sequence, RunKind.Vacuum)((silver +: columns): _*)
        val failure = if (status == "FAILED") ", error_class = 'transient'" else ""
        if (status != "RUNNING")
          update(
            c,
            s"UPDATE control.ingestion_run SET status = '$status', finished_at = now()$failure " +
              "WHERE run_id = ?",
            run.uuid
          ) shouldBe 1
        run
      }
      val looked = "vacuum_from_version" -> "7"
      // Vacuums of a table that died having looked at it, and the one that came after.
      def died(): RunId = ended("ABANDONED", looked)
      val (between, after, before, another) = (died(), died(), died(), died())
      val next = runOn(c, source, sequence, RunKind.Vacuum)(silver)

      // What the log of its table says of each, in a row of its own: the commit of its start,
      // of one that died between the two; both, of one that died after them; or that it made
      // none.
      found(c, between, next, started) shouldBe 1
      found(c, after, next, both) shouldBe 1
      found(c, before, next, null) shouldBe 1
      query(
        c,
        "SELECT found_by_run::text, found_at <= now(), vacuumed #>> '{start,files_to_delete}', " +
          "coalesce(vacuumed #>> '{end,files_deleted}', 'none') FROM control.vacuum_found " +
          "WHERE run_id = ?",
        between.uuid
      ) shouldBe Seq(Seq(next.toString, "t", "40", "none"))
      query(
        c,
        "SELECT vacuumed #>> '{end,files_deleted}' FROM control.vacuum_found WHERE run_id = ?",
        after.uuid
      ) shouldBe Seq(Seq("40"))
      query(
        c,
        "SELECT coalesce(vacuumed::text, 'none') FROM control.vacuum_found WHERE run_id = ?",
        before.uuid
      ) shouldBe Seq(Seq("none"))

      // No commit says what a vacuum left of the log of its table: nothing found says it.
      violated(found(c, died(), next, s"${both.dropRight(1)}, $LogLeft}")) shouldBe
        "found_says_nothing_of_the_log"

      // Once: a vacuum that died has one row, whoever looks again.
      sqlState(found(c, between, next, both)) shouldBe UniqueViolation
      sqlState(found(c, before, next, started)) shouldBe UniqueViolation
      // What it says is the commit of a start, whole, and no horizon; and it is said by another
      // run, which is one.
      val notFound = Seq(
        "by what it went, and no commit" -> """{"retention_ms": 604800000}""",
        "a start and nothing else" -> s"{$VacuumStart}",
        "a horizon, which no commit says" -> s"{$WentBy, $VacuumStart}",
        "a start with a count missing" -> started.replace(""", "bytes_to_delete": 4096""", ""),
        "a list" -> "[12]"
      )
      notFound.foreach { case (what, document) =>
        withClue(s"$what: ") {
          violated(found(c, another, next, document)) shouldBe "vacuum_found_vacuumed_check"
        }
      }
      withClue("said by itself: ") {
        violated(found(c, another, another, started)) shouldBe "vacuum_found_check"
      }
      // With the first version of the log that was read, which a commit that was found is not
      // before.
      withClue("found before what was read: ") {
        violated(found(c, another, next, started, from = 13)) shouldBe
          "vacuum_found_in_what_was_read"
      }
      withClue("read from before the first version: ") {
        violated(found(c, another, next, started, from = -1)) shouldBe
          "vacuum_found_looked_from_version_check"
      }
      withClue("read from no version: ") {
        sqlState(
          update(
            c,
            "INSERT INTO control.vacuum_found (run_id, found_by_run) VALUES (?, ?)",
            another.uuid,
            next.uuid
          )
        ) shouldBe NotNullViolation
      }
      withClue("said by a run that is none: ") {
        sqlState(found(c, another, RunId.generate(), started)) shouldBe ForeignKeyViolation
      }
      val noSuch = "is no vacuum that ended with no end said, having looked at its table"
      withClue("of a run that is none: ") {
        val refused = intercept[SQLException](found(c, RunId.generate(), next, started))
        refused.getSQLState shouldBe CheckViolation
        refused.getMessage should include(noSuch)
      }

      // Of a vacuum of the table, by a vacuum of the same table, as the table itself holds
      // them; and of one that ended with no end said, having looked.
      val elsewhere = "compaction:file:/srv/lake/silver/sales/returns"
      val there =
        Seq("vacuum_table" -> "'silver/sales/returns'", "vacuum_lease_key" -> s"'$elsewhere'")
      val ofAnother = ended("ABANDONED", (looked +: there): _*)
      val byAnother = ended("RUNNING", there: _*)
      withClue("of a vacuum of another table: ") {
        violated(found(c, ofAnother, next, started)) shouldBe "found_of_a_vacuum_of_the_table"
      }
      withClue("by a vacuum of another table: ") {
        violated(found(c, another, byAnother, started)) shouldBe "found_by_a_vacuum_of_the_table"
        violated(found(c, ofAnother, next, started, table = elsewhere)) shouldBe
          "found_by_a_vacuum_of_the_table"
      }
      // A compaction of the table runs under the same lease, and is no vacuum of it: neither
      // is what is found of one written here, nor does one write it.
      def compaction(status: String): RunId = {
        val run = runOn(c, source, sequence, RunKind.Compact)(
          silver,
          "compaction_from_version" -> "7"
        )
        if (status != "RUNNING")
          update(
            c,
            s"UPDATE control.ingestion_run SET status = '$status', finished_at = now() " +
              "WHERE run_id = ?",
            run.uuid
          ) shouldBe 1
        run
      }
      withClue("by a compaction of the table: ") {
        violated(found(c, another, compaction("RUNNING"), started)) shouldBe
          "found_by_a_vacuum_of_the_table"
      }
      val wentWell = runOn(c, source, sequence, RunKind.Vacuum)(silver, looked)
      update(
        c,
        s"UPDATE control.ingestion_run SET $Ended, vacuumed = ?::jsonb WHERE run_id = ?",
        s"{$WentBy, $VacuumStart, $VacuumEnd}",
        wentWell.uuid
      ) shouldBe 1
      val saidItsEnd = runOn(c, source, sequence, RunKind.Vacuum)(silver, looked)
      update(
        c,
        "UPDATE control.ingestion_run SET status = 'FAILED', finished_at = now(), " +
          "error_class = 'transient', vacuumed = ?::jsonb WHERE run_id = ?",
        s"{$WentBy, $VacuumStart, ${VacuumEnd.replace("true", "false")}}",
        saidItsEnd.uuid
      ) shouldBe 1
      val notUnsaid = Seq(
        "a compaction of the table that died" -> compaction("ABANDONED"),
        "one that runs" -> ended("RUNNING", looked),
        "one that ended well" -> wentWell,
        "one that failed, and says the commit of its end" -> saidItsEnd,
        "one that was abandoned before it looked at its table" -> ended("ABANDONED"),
        "one that failed before it looked at its table" -> ended("FAILED")
      )
      notUnsaid.foreach { case (what, run) =>
        withClue(s"of $what: ") {
          val refused = intercept[SQLException](found(c, run, next, started))
          refused.getSQLState shouldBe CheckViolation
          refused.getMessage should include(noSuch)
        }
      }
      // And of one that failed, having looked, as of one that was abandoned.
      found(c, ended("FAILED", looked), next, null) shouldBe 1

      // The row of the run that died says nothing of it, and stays as it ended (V1): it is
      // why what was found has a row of its own.
      val refused = intercept[SQLException](
        update(
          c,
          "UPDATE control.ingestion_run SET vacuumed = ?::jsonb WHERE run_id = ?",
          s"{$WentBy, $VacuumStart}",
          between.uuid
        )
      )
      refused.getSQLState shouldBe CheckViolation
      refused.getMessage should include("and what ended does not change")
    }
  }

  // -----------------------------------------------------------------------------------------------
  // The runs that delete rows: an erasure, and the expiry of a quarantine (V16, ADR-0035)
  // -----------------------------------------------------------------------------------------------

  private val Skipped = Seq(
    "status" -> text(RunStatus.SkippedLocked),
    "lease_epoch" -> "NULL",
    "finished_at" -> "now()"
  )

  test("an erasure is a run of its source that an operator asks for, and says how many keys") {
    val source = newSource()
    val (ofBronze, ofSilver) = (s"$source/bronze", s"$source/silver")
    val history = s"$source/bronze/backfill/history-2024"
    val silver = "layer" -> text(Layer.Silver)
    as(Engine) { c =>
      snapshot(c)
      // Of the regular sequence of its source in Bronze, beside whose runs it is seen; it says
      // who asked for it and why, how many keys, and for how long its source keeps a record
      // that it rejects. Which keys, it does not say: there is no column for one.
      val run = runOn(c, source, ofBronze, RunKind.Erase)()
      query(
        c,
        "SELECT run_kind, requested_by, reason, erasure_keys::text, " +
          "erasure_keeps_rejected_ms::text, coalesce(batch_seq::text, 'none'), " +
          "coalesce(expire_table, 'none') FROM control.ingestion_run WHERE run_id = ?",
        run.uuid
      ) shouldBe Seq(Seq("erase", "ops", "load the history", "3", "604800000", "none", "none"))
      // One that found a lease taken says them all the same.
      runOn(c, source, ofBronze, RunKind.Erase)(Skipped: _*)

      val says = "erase_says_its_keys_and_what_its_source_keeps"
      val notRuns = Seq[(String, RunKind, String, Seq[(String, String)], String)](
        (
          "one that nobody asked for",
          RunKind.Erase,
          ofBronze,
          Seq("requested_by" -> "NULL", "reason" -> "NULL"),
          "asked_for_iff_an_operator_action"
        ),
        (
          "one of Silver",
          RunKind.Erase,
          ofSilver,
          Seq(silver),
          "erase_of_a_source_by_its_row_of_bronze"
        ),
        (
          "one on the sequence of a backfill",
          RunKind.Erase,
          history,
          Nil,
          "run_of_a_sequence_of_its_kind"
        ),
        ("one that says no keys", RunKind.Erase, ofBronze, Seq("erasure_keys" -> "NULL"), says),
        (
          "one that says not for how long its source keeps what it rejects",
          RunKind.Erase,
          ofBronze,
          Seq("erasure_keeps_rejected_ms" -> "NULL"),
          says
        ),
        (
          "one of no key",
          RunKind.Erase,
          ofBronze,
          Seq("erasure_keys" -> "0"),
          "ingestion_run_erasure_keys_check"
        ),
        (
          "one of a source that keeps what it rejects for no time",
          RunKind.Erase,
          ofBronze,
          Seq("erasure_keeps_rejected_ms" -> "0"),
          "ingestion_run_erasure_keeps_rejected_ms_check"
        ),
        (
          "one that took a batch",
          RunKind.Erase,
          ofBronze,
          Seq("batch_seq" -> "1"),
          "erase_and_expire_take_no_batch"
        ),
        (
          "one that says a quarantine to expire too",
          RunKind.Erase,
          ofBronze,
          Expires,
          "expire_says_its_table_and_its_lease"
        ),
        ("a regular run that says keys", RunKind.Regular, ofBronze, Erases, says),
        ("a reset that says keys", RunKind.Reset, ofBronze, Erases, says),
        ("a vacuum that says keys", RunKind.Vacuum, ofBronze, Erases, says),
        ("an expiry that says keys", RunKind.Expire, ofBronze, Erases, says)
      )
      val regular = runOn(c, source, ofBronze, RunKind.Regular)()
      insertBatch(c, source, 1, regular)()
      notRuns.foreach { case (what, kind, sequence, columns, constraint) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, sequence, kind)(columns: _*)) shouldBe constraint
        }
      }
      // No batch is of its kind: it plans none.
      sqlState(insertBatch(c, source, 2, run)("run_kind" -> text(RunKind.Erase))) shouldBe
        CheckViolation
      // And what it is of is written once: the engine has no UPDATE of it.
      Seq("erasure_keys = 4", "erasure_keeps_rejected_ms = 1").foreach { change =>
        withClue(s"$change: ") {
          sqlState(
            update(c, s"UPDATE control.ingestion_run SET $change WHERE run_id = ?", run.uuid)
          ) shouldBe
            InsufficientPrivilege
        }
      }
    }
  }

  test("an expiry is a run of its source and layer that says its quarantine, and plans no batch") {
    val source = newSource()
    val (ofSilver, ofBronze) = (s"$source/silver", s"$source/bronze")
    val history = s"$source/bronze/backfill/history-2024"
    val silver = "layer" -> text(Layer.Silver)
    as(Engine) { c =>
      snapshot(c)
      // Of the regular sequence of its source in either layer; it says neither who asked for it
      // nor why, and it says its table and its lease, which is that of the compaction of the
      // table, as a vacuum does.
      val run = runOn(c, source, ofSilver, RunKind.Expire)(silver)
      query(
        c,
        "SELECT run_kind, coalesce(reason, 'none'), expire_table, expire_lease_key, " +
          "coalesce(batch_seq::text, 'none'), coalesce(vacuum_table, 'none'), " +
          "coalesce(erasure_keys::text, 'none') FROM control.ingestion_run WHERE run_id = ?",
        run.uuid
      ) shouldBe Seq(
        Seq(
          "expire",
          "none",
          "_quarantine/silver/sales.orders",
          "compaction:file:/srv/lake/_quarantine/silver/sales.orders",
          "none",
          "none",
          "none"
        )
      )
      runOn(c, source, ofBronze, RunKind.Expire)(
        "expire_table" -> text(s"_quarantine/bronze/$source"),
        "expire_lease_key" -> text(s"compaction:file:/srv/lake/_quarantine/bronze/$source")
      )
      // One that found the lease of its table taken says which table it was for.
      runOn(c, source, ofSilver, RunKind.Expire)(silver +: Skipped: _*)

      val says = "expire_says_its_table_and_its_lease"
      val notRuns = Seq[(String, RunKind, Seq[(String, String)], String)](
        (
          "one that says who asked and why",
          RunKind.Expire,
          silver +: Asked,
          "asked_for_iff_an_operator_action"
        ),
        (
          "one on the sequence of a backfill",
          RunKind.Expire,
          Seq("txn_app_id" -> text(history)),
          "run_of_a_sequence_of_its_kind"
        ),
        ("one that says no table", RunKind.Expire, Seq(silver, "expire_table" -> "NULL"), says),
        ("one that says no lease", RunKind.Expire, Seq(silver, "expire_lease_key" -> "NULL"), says),
        (
          "a table that is no name",
          RunKind.Expire,
          Seq(silver, "expire_table" -> "' '"),
          "ingestion_run_expire_table_check"
        ),
        (
          "the lease of a sequence",
          RunKind.Expire,
          Seq(silver, "expire_lease_key" -> text(ofSilver)),
          "ingestion_run_expire_lease_key_check"
        ),
        (
          "the lease of no table",
          RunKind.Expire,
          Seq(silver, "expire_lease_key" -> "'compaction: '"),
          "ingestion_run_expire_lease_key_check"
        ),
        (
          "one that took a batch",
          RunKind.Expire,
          Seq(silver, "batch_seq" -> "1"),
          "erase_and_expire_take_no_batch"
        ),
        (
          "one that says a table to vacuum too",
          RunKind.Expire,
          silver +: Vacuums,
          "vacuum_says_its_table_and_its_lease"
        ),
        ("a vacuum that says a quarantine to expire too", RunKind.Vacuum, silver +: Expires, says),
        ("a regular run that says a quarantine to expire", RunKind.Regular, silver +: Expires, says)
      )
      val regular = runOn(c, source, ofSilver, RunKind.Regular)(silver)
      insertBatch(c, source, 1, regular)(silver, "txn_app_id" -> text(ofSilver))
      notRuns.foreach { case (what, kind, columns, constraint) =>
        withClue(s"$what: ") {
          violated(runOn(c, source, ofSilver, kind)(columns: _*)) shouldBe constraint
        }
      }
      // No batch is of its kind: it plans none.
      sqlState(
        insertBatch(c, source, 2, run)(
          silver,
          "txn_app_id" -> text(ofSilver),
          "run_kind" -> text(RunKind.Expire)
        )
      ) shouldBe CheckViolation
    }
  }

  private val OfSilver = "compaction:file:/srv/lake/silver/sales/orders"
  private val OfQuarantine = "compaction:file:/srv/lake/_quarantine/silver/sales.orders"

  /** A table that `run` looks at to delete from it, unless `columns` say otherwise. */
  private def looks(c: Connection, run: RunId, kind: RunKind = RunKind.Erase)(
      columns: (String, String)*
  ): String =
    insert(
      c,
      "deletion",
      Seq(
        "run_id" -> text(run),
        "run_kind" -> text(kind),
        "table_name" -> "'silver/sales/orders'",
        "lease_key" -> text(OfSilver),
        "from_version" -> "7",
        "keeps_files_ms" -> "604800000",
        "keeps_log_ms" -> "2592000000",
        "deletion_vectors" -> "false"
      )
    )(columns: _*)

  /** What `run` did in the table that it looked at from version 7, unless `columns` say otherwise. */
  private def did(c: Connection, run: RunId)(columns: (String, String)*): String =
    insert(
      c,
      "deletion_result",
      Seq(
        "run_id" -> text(run),
        "lease_key" -> text(OfSilver),
        "from_version" -> "7",
        "delete_version" -> "8",
        "rows_deleted" -> "4",
        "deleted_at" -> "now()"
      )
    )(columns: _*)

  private val NoDelete =
    Seq("delete_version" -> "NULL", "rows_deleted" -> "NULL", "deleted_at" -> "NULL")

  test("a table that a run deletes from is written as it stood, by a run of its kind that runs") {
    val source = newSource()
    val sequence = s"$source/bronze"
    as(Engine) { c =>
      snapshot(c)
      val erase = runOn(c, source, sequence, RunKind.Erase)()
      // An erasure has a row for each table that it deletes from.
      looks(c, erase)()
      looks(c, erase)(
        "table_name" -> "'bronze/sales/orders'",
        "lease_key" -> "'compaction:file:/srv/lake/bronze/sales/orders'",
        "deletion_vectors" -> "true"
      )
      // And the expiry of a quarantine has one, of the table that it said when it started,
      // which says before when a record was rejected for it to be deleted.
      val expire = runOn(c, source, sequence, RunKind.Expire)()
      val ofItsTable = Seq(
        "table_name" -> "'_quarantine/silver/sales.orders'",
        "lease_key" -> text(OfQuarantine),
        "rejected_before" -> "now() - interval '7 days'"
      )
      looks(c, expire, RunKind.Expire)(ofItsTable: _*)

      val another = runOn(c, source, sequence, RunKind.Erase)()
      val notOnes = Seq[(String, Seq[(String, String)], String)](
        ("a table twice", Nil, "deletion_pkey"),
        ("a table that is no name", Seq("table_name" -> "' '"), "deletion_table_name_check"),
        ("the lease of a sequence", Seq("lease_key" -> text(sequence)), "deletion_lease_key_check"),
        ("the lease of no table", Seq("lease_key" -> "'compaction: '"), "deletion_lease_key_check"),
        ("no version", Seq("from_version" -> "NULL"), "deletion_from_version_not_null"),
        ("a version below zero", Seq("from_version" -> "-1"), "deletion_from_version_check"),
        ("a time below none", Seq("keeps_files_ms" -> "-1"), "deletion_keeps_files_ms_check"),
        (
          "a time below none, of its log",
          Seq("keeps_log_ms" -> "-1"),
          "deletion_keeps_log_ms_check"
        ),
        (
          "an erasure that deletes by age",
          Seq("rejected_before" -> "now()"),
          "expiry_says_before_when_and_erasure_does_not"
        )
      )
      notOnes.foreach { case (what, columns, constraint) =>
        withClue(s"$what: ") {
          val run = if (what == "a table twice") erase else another
          val refused = intercept[PSQLException](looks(c, run)(columns: _*))
          Option(refused.getServerErrorMessage.getConstraint)
            .getOrElse(s"deletion_${refused.getServerErrorMessage.getColumn}_not_null") shouldBe
            constraint
        }
      }
      withClue("an expiry that deletes by key: ") {
        val byKey = runOn(c, source, sequence, RunKind.Expire)()
        violated(looks(c, byKey, RunKind.Expire)(ofItsTable.take(2): _*)) shouldBe
          "expiry_says_before_when_and_erasure_does_not"
      }
      // By a run of the kind that it says, and by no run of another: nor by a vacuum.
      withClue("an erasure that says it is an expiry: ") {
        violated(looks(c, another, RunKind.Expire)(ofItsTable.drop(2): _*)) shouldBe
          "deletion_by_a_run_of_its_kind"
      }
      Seq(RunKind.Regular, RunKind.Vacuum, RunKind.Compact).foreach { kind =>
        withClue(s"$kind: ") {
          val run = runOn(c, source, sequence, kind)()
          violated(looks(c, run, kind)()) shouldBe "deletion_run_kind_check"
          violated(looks(c, run)()) shouldBe "deletion_by_a_run_of_its_kind"
        }
      }
      // An expiry is of one table, which is its own.
      val ofAnother = intercept[SQLException] {
        looks(c, expire, RunKind.Expire)("rejected_before" -> "now()")
      }
      ofAnother.getSQLState shouldBe CheckViolation
      ofAnother.getMessage should include("is an expiry of another table than")
      // And a run that ended looks at nothing: nor one that was skipped, which never ran.
      val ended = runOn(c, source, sequence, RunKind.Erase)()
      update(c, s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ?", ended.uuid)
      val skipped = runOn(c, source, sequence, RunKind.Erase)(Skipped: _*)
      Seq(ended, skipped).foreach { run =>
        val refused = intercept[SQLException](looks(c, run)())
        refused.getSQLState shouldBe CheckViolation
        refused.getMessage should include("is not running")
      }
      sqlState(looks(c, RunId.generate())()) shouldBe CheckViolation

      // It is written once: the engine neither changes one nor deletes it.
      Seq(
        "UPDATE control.deletion SET from_version = 9",
        "DELETE FROM control.deletion"
      ).foreach { statement =>
        withClue(s"$statement: ")(sqlState(update(c, statement)) shouldBe InsufficientPrivilege)
      }
    }
  }

  test("what a run did in a table is the commits that it made there, after it looked at it") {
    val source = newSource()
    val sequence = s"$source/bronze"
    as(Engine) { c =>
      snapshot(c)
      def looking(columns: (String, String)*): RunId = {
        val run = runOn(c, source, sequence, RunKind.Erase)()
        looks(c, run)(columns: _*)
        run
      }
      // The commit that deleted the rows; that one and the one that purged the table after it;
      // a purge alone, of what a run before had left under a vector; and no commit at all.
      did(c, looking())()
      val purge = Seq("purge_version" -> "9", "purged_at" -> "now()")
      did(c, looking("deletion_vectors" -> "true"))(purge: _*)
      did(c, looking("deletion_vectors" -> "true"))(
        NoDelete ++ Seq("purge_version" -> "8", "purged_at" -> "now()"): _*
      )
      did(c, looking())(NoDelete: _*)
      // A commit that deleted no row is one all the same.
      did(c, looking())("rows_deleted" -> "0")

      val whole = "delete_said_whole_or_not_at_all"
      val after = "commits_after_what_the_run_looked_from"
      val notOnes = Seq[(String, Seq[(String, String)], String)](
        ("a delete with no count", Seq("rows_deleted" -> "NULL"), whole),
        ("a delete with no moment", Seq("deleted_at" -> "NULL"), whole),
        ("a count with no delete", NoDelete.take(1), whole),
        ("a count below zero", Seq("rows_deleted" -> "-1"), "deletion_result_rows_deleted_check"),
        ("a purge with no moment", Seq("purge_version" -> "9"), "purge_said_whole_or_not_at_all"),
        ("a moment with no purge", Seq("purged_at" -> "now()"), "purge_said_whole_or_not_at_all"),
        ("a delete at the version that the run looked from", Seq("delete_version" -> "7"), after),
        (
          "a purge at the version that the run looked from",
          NoDelete ++ Seq("purge_version" -> "7", "purged_at" -> "now()"),
          after
        ),
        (
          "a purge before the delete",
          Seq("delete_version" -> "9", "purge_version" -> "8", "purged_at" -> "now()"),
          "purge_after_the_delete"
        ),
        (
          "a purge at the delete",
          Seq("purge_version" -> "8", "purged_at" -> "now()"),
          "purge_after_the_delete"
        ),
        // The version that its row says the run looked from is the one that the run wrote.
        ("another version than it looked from", Seq("from_version" -> "6"), "result_of_a_deletion"),
        (
          "a table that it did not look at",
          Seq("lease_key" -> text(OfQuarantine)),
          "result_of_a_deletion"
        ),
        (
          "a version that it looked from, said by itself",
          Seq("looked_from_version" -> "8"),
          "looked_from_a_version_by_whoever_found_it"
        )
      )
      notOnes.foreach { case (what, columns, constraint) =>
        withClue(s"$what: ")(violated(did(c, looking())(columns: _*)) shouldBe constraint)
      }
      // Said once, and written once: the engine neither changes one nor deletes it.
      val said = looking()
      did(c, said)()
      violated(did(c, said)(NoDelete: _*)) shouldBe "deletion_result_pkey"
      Seq(
        "UPDATE control.deletion_result SET rows_deleted = 0",
        "DELETE FROM control.deletion_result"
      ).foreach { statement =>
        withClue(s"$statement: ")(sqlState(update(c, statement)) shouldBe InsufficientPrivilege)
      }
    }
  }

  test("a run that deleted says what it did in each table with its end, or does not end well") {
    val source = newSource()
    val sequence = s"$source/bronze"
    val failed = "status = 'FAILED', finished_at = now(), error_class = 'transient'"
    def end(c: Connection, run: RunId, how: String): Int =
      update(c, s"UPDATE control.ingestion_run SET $how WHERE run_id = ?", run.uuid)
    val ofBronze = Seq(
      "table_name" -> "'bronze/sales/orders'",
      "lease_key" -> "'compaction:file:/srv/lake/bronze/sales/orders'"
    )
    as(Engine) { c =>
      snapshot(c)
      // In the transaction of its end, before it: all of it, or the run does not end well.
      val erase = runOn(c, source, sequence, RunKind.Erase)()
      looks(c, erase)()
      looks(c, erase)(ofBronze: _*)
      did(c, erase)()
      val unsaid = intercept[SQLException](end(c, erase, Ended))
      unsaid.getSQLState shouldBe CheckViolation
      unsaid.getMessage should include("does not say what it did there: it does not end well")
      did(c, erase)(ofBronze.drop(1) ++ NoDelete: _*)
      end(c, erase, Ended) shouldBe 1
      // What ended says nothing more.
      val late = runOn(c, source, sequence, RunKind.Erase)()
      looks(c, late)()
      end(c, late, "status = 'ABANDONED', finished_at = now()") shouldBe 1
      val refused = intercept[SQLException](did(c, late)())
      refused.getSQLState shouldBe CheckViolation
      refused.getMessage should include("is not running: it says nothing")

      // One that fails says what it knows, and no more: of the other table, nothing.
      val partial = runOn(c, source, sequence, RunKind.Erase)()
      looks(c, partial)()
      looks(c, partial)(ofBronze: _*)
      did(c, partial)()
      end(c, partial, failed) shouldBe 1
      // One that looked at no table ends well with nothing said, as does an expiry whose
      // quarantine is not there yet; and one that says what it did ends well.
      end(c, runOn(c, source, sequence, RunKind.Erase)(), Ended) shouldBe 1
      end(c, runOn(c, source, sequence, RunKind.Expire)(), Ended) shouldBe 1
      val expire = runOn(c, source, sequence, RunKind.Expire)()
      val ofItsTable = Seq(
        "table_name" -> "'_quarantine/silver/sales.orders'",
        "lease_key" -> text(OfQuarantine)
      )
      looks(c, expire, RunKind.Expire)(ofItsTable :+ ("rejected_before" -> "now()"): _*)
      intercept[SQLException](end(c, expire, Ended)).getSQLState shouldBe CheckViolation
      did(c, expire)(ofItsTable.drop(1): _*)
      end(c, expire, Ended) shouldBe 1
    }
  }

  test("what a run that ended without saying it did in a table is written by one that looked") {
    val source = newSource()
    val sequence = s"$source/bronze"
    val failed = "status = 'FAILED', finished_at = now(), error_class = 'transient'"
    val abandoned = "status = 'ABANDONED', finished_at = now()"
    as(Engine) { c =>
      snapshot(c)
      def looking(how: Option[String], columns: (String, String)*): RunId = {
        val run = runOn(c, source, sequence, RunKind.Erase)()
        looks(c, run)(columns: _*)
        how.foreach { end =>
          update(c, s"UPDATE control.ingestion_run SET $end WHERE run_id = ?", run.uuid)
        }
        run
      }
      def found(dead: RunId, by: RunId, columns: (String, String)*): String =
        did(c, dead)(
          Seq("found_by_run" -> text(by), "looked_from_version" -> "8") ++ columns: _*
        )
      // Each looked at its table at version 7: a look that is whole starts at 8.
      val next = looking(None, "from_version" -> "12")
      found(looking(Some(abandoned)), next)
      found(looking(Some(failed)), next, "purge_version" -> "9", "purged_at" -> "now()")
      // No commit of it in the log that was read; and in one that no longer kept the versions
      // between, where what it did is not known.
      found(looking(Some(abandoned)), next, NoDelete: _*)
      found(looking(Some(abandoned)), next, NoDelete :+ ("looked_from_version" -> "11"): _*)

      val read = "found_in_what_was_read"
      val notOnes = Seq[(String, Seq[(String, String)], String)](
        (
          "no version that was looked from",
          Seq("looked_from_version" -> "NULL"),
          "looked_from_a_version_by_whoever_found_it"
        ),
        (
          "a look from the version that the run looked from",
          NoDelete :+ ("looked_from_version" -> "7"),
          "looked_from_after_what_the_run_looked_from"
        ),
        ("a delete before the log that was read", Seq("looked_from_version" -> "9"), read),
        (
          "a purge before the log that was read",
          NoDelete ++ Seq(
            "purge_version" -> "8",
            "purged_at" -> "now()",
            "looked_from_version" -> "9"
          ),
          read
        )
      )
      notOnes.foreach { case (what, columns, constraint) =>
        withClue(s"$what: ") {
          violated(found(looking(Some(abandoned)), next, columns: _*)) shouldBe constraint
        }
      }
      val dead = looking(Some(abandoned))
      withClue("by itself: ") {
        // It ended: it says nothing, and the rule that would say so comes after.
        sqlState(found(dead, dead)) shouldBe CheckViolation
      }
      withClue("by a run that does not delete from the table: ") {
        val elsewhere = looking(
          None,
          "table_name" -> "'bronze/sales/orders'",
          "lease_key" -> "'compaction:file:/srv/lake/bronze/sales/orders'"
        )
        violated(found(dead, elsewhere)) shouldBe "found_by_a_run_that_deletes_from_the_table"
      }
      withClue("by a run that ended: ") {
        val refused = intercept[SQLException](found(dead, looking(Some(failed))))
        refused.getSQLState shouldBe CheckViolation
        refused.getMessage should include("is not running: it says nothing")
      }
      // Of a run that was abandoned or failed, and of no other: one that runs says it itself,
      // and one that ended well has said it.
      val well = looking(None)
      did(c, well)()
      update(c, s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ?", well.uuid)
      Seq("that runs" -> looking(None), "that ended well" -> well).foreach { case (what, run) =>
        withClue(s"of one $what: ") {
          val refused = intercept[SQLException](found(run, next))
          refused.getSQLState shouldBe CheckViolation
          refused.getMessage should include("was neither abandoned nor failed")
        }
      }
      // Written once.
      found(dead, next)
      violated(found(dead, next, NoDelete: _*)) shouldBe "deletion_result_pkey"
    }
  }

  /** What `run` found saved of a sequence in a table, unless `columns` say otherwise. */
  private def found(c: Connection, run: RunId, sequence: String)(
      columns: (String, String)*
  ): String =
    insert(
      c,
      "saved_state",
      Seq(
        "run_id" -> text(run),
        "table_name" -> "'bronze/sales/orders'",
        "txn_app_id" -> text(sequence),
        "batch_seq" -> "7",
        "outcome" -> "'saved'",
        "taken_from" -> "'commit'",
        "state_control_plane" -> "gen_random_uuid()",
        "state_run" -> "gen_random_uuid()",
        "said_at_version" -> "12",
        "commit_version" -> "9",
        "keeps_log_ms" -> "2592000000",
        "written_at" -> "now()"
      )
    )(columns: _*)

  private val NotSaved = Seq(
    "taken_from" -> "NULL",
    "state_control_plane" -> "NULL",
    "state_run" -> "NULL",
    "said_at_version" -> "NULL"
  )

  test("a run that saves a state, or takes one from its table, is of a sequence and no batch") {
    // V22 (ADR-0037 §2, §9): `save-state` is a run of the sequence whose state it saves, of a
    // backfill too, and says no reason; `recover-state` is an operator's, and says one.
    val source = newSource()
    val regular = s"$source/bronze"
    val history = s"$source/bronze/backfill/history-2024"
    as(Engine) { c =>
      snapshot(c)
      Seq(regular, history).foreach { sequence =>
        runOn(c, source, sequence, RunKind.Save)()
        runOn(c, source, sequence, RunKind.Recover)()
      }
      violated(runOn(c, source, regular, RunKind.Save)(Asked: _*)) shouldBe
        "asked_for_iff_an_operator_action"
      violated(
        runOn(c, source, regular, RunKind.Recover)("reason" -> "NULL", "requested_by" -> "NULL")
      ) shouldBe "asked_for_iff_an_operator_action"
      Seq(RunKind.Save, RunKind.Recover).foreach { kind =>
        withClue(s"$kind: ") {
          violated(runOn(c, source, regular, kind)("batch_seq" -> "1")) shouldBe
            "save_and_recover_take_no_batch"
        }
      }
    }
  }

  test("what a run found saved of a sequence in a table is written once, by a run that runs") {
    val source = newSource()
    val sequence = s"$source/bronze"
    as(Engine) { c =>
      snapshot(c)
      // A vacuum, for every sequence of its table: of another source too, and of a source
      // that this control plane does not have. And the same batch again, by a later look.
      val vacuum = runOn(c, source, sequence, RunKind.Vacuum)()
      found(c, vacuum, sequence)()
      found(c, vacuum, "another.source/bronze/backfill/history-2024")()
      found(c, vacuum, sequence)("commit_version" -> "NULL")
      // A state that it found saved already, by an action: no commit of its own says it.
      found(c, vacuum, sequence)("taken_from" -> "'reset-state'", "said_at_version" -> "NULL")
      found(c, vacuum, sequence)("taken_from" -> "'recover-state'", "written_at" -> "NULL")
      // And what it could not save, with why.
      Seq("control plane only", "lost", "unreadable").foreach { outcome =>
        found(c, vacuum, sequence)(("outcome" -> text(outcome)) +: NotSaved: _*)
      }
      // By the run of a sequence, for its own: `save-state`, and a run that planned nothing.
      found(c, runOn(c, source, sequence, RunKind.Save)(), sequence)()
      found(c, runOn(c, source, sequence, RunKind.Regular)(), sequence)()

      val whose = "saved_state_says_whose_exactly_when_saved"
      val notOnes = Seq[(String, Seq[(String, String)], String)](
        ("a table that is no name", Seq("table_name" -> "' '"), "saved_state_table_name_check"),
        ("a sequence that is no name", Seq("txn_app_id" -> "''"), "saved_state_txn_app_id_check"),
        ("no batch", Seq("batch_seq" -> "NULL"), "saved_state_batch_seq_not_null"),
        ("a batch below the first", Seq("batch_seq" -> "0"), "saved_state_batch_seq_check"),
        ("an outcome that is none", Seq("outcome" -> "'kept'"), "saved_state_outcome_check"),
        ("a place that is none", Seq("taken_from" -> "'memory'"), "saved_state_taken_from_check"),
        // What is saved in a table is what a commit of it said, never what this schema has.
        (
          "saved from the control plane",
          Seq("taken_from" -> "'control plane'"),
          "saved_state_taken_from_check"
        ),
        ("saved from nowhere", Seq("taken_from" -> "NULL"), whose),
        ("saved, of no control plane", Seq("state_control_plane" -> "NULL"), whose),
        ("saved, of no run", Seq("state_run" -> "NULL"), whose),
        ("lost, and taken from somewhere", ("outcome" -> "'lost'") +: NotSaved.drop(1), whose),
        (
          "not saved, and said by a commit",
          ("outcome" -> "'control plane only'") +: NotSaved.take(3),
          "saved_state_said_only_where_saved"
        ),
        (
          "a version below zero",
          Seq("said_at_version" -> "-1"),
          "saved_state_said_at_version_check"
        ),
        ("a commit below zero", Seq("commit_version" -> "-1"), "saved_state_commit_version_check"),
        (
          "no time of its log, with a table",
          Seq("keeps_log_ms" -> "NULL"),
          "saved_state_keeps_a_log_where_there_is_a_table"
        ),
        (
          "no table, and a time of its log",
          ("outcome" -> "'no table'") +: NotSaved,
          "saved_state_keeps_a_log_where_there_is_a_table"
        ),
        ("a time below none", Seq("keeps_log_ms" -> "-1"), "saved_state_keeps_log_ms_check")
      )
      notOnes.foreach { case (what, columns, constraint) =>
        withClue(s"$what: ") {
          val refused = intercept[PSQLException](found(c, vacuum, sequence)(columns: _*))
          Option(refused.getServerErrorMessage.getConstraint)
            .getOrElse(
              s"saved_state_${refused.getServerErrorMessage.getColumn}_not_null"
            ) shouldBe constraint
        }
      }

      // A run that ended looks at nothing: nor one that was skipped, nor one that never was.
      val ended = runOn(c, source, sequence, RunKind.Save)()
      update(c, s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ?", ended.uuid)
      val skipped = runOn(c, source, sequence, RunKind.Save)(Skipped: _*)
      Seq(ended, skipped).foreach { run =>
        val refused = intercept[SQLException](found(c, run, sequence)())
        refused.getSQLState shouldBe CheckViolation
        refused.getMessage should include("is not running")
      }
      sqlState(found(c, RunId.generate(), sequence)()) shouldBe CheckViolation

      // It is written once: the engine neither changes one nor deletes it.
      Seq(
        "UPDATE control.saved_state SET outcome = 'saved'",
        "DELETE FROM control.saved_state",
        "SELECT control.refuse_a_saved_state_that_no_run_found()"
      ).foreach { statement =>
        withClue(s"$statement: ")(sqlState(update(c, statement)) shouldBe InsufficientPrivilege)
      }
    }
  }

  /** What a recovery did to a sequence, unless `columns` say otherwise. */
  private def recovered(c: Connection, run: RunId, sequence: String)(
      columns: (String, String)*
  ): String =
    insert(
      c,
      "state_recovery",
      Seq(
        "run_id" -> text(run),
        "txn_app_id" -> text(sequence),
        "table_uri" -> "'file:/lake/bronze/orders'",
        "table_transaction" -> "7",
        "taken_from" -> "'commit'",
        "state" -> """'{"watermark":null}'::jsonb""",
        "batch_floor" -> "9"
      )
    )(columns: _*)

  test("what a recovery did to a sequence is written once, by a recover run that runs") {
    // V23 (ADR-0037 §9).
    val source = newSource()
    val sequence = s"$source/bronze"
    as(Engine) { c =>
      snapshot(c)
      val run = runOn(c, source, sequence, RunKind.Recover)()
      recovered(c, run, sequence)()
      // The numbers alone: no state was taken. And a table that had none of the sequence.
      recovered(c, run, sequence)("taken_from" -> "NULL", "state" -> "NULL")
      recovered(c, run, sequence)("table_transaction" -> "NULL", "batch_floor" -> "0")
      Seq("saved state", "plan", "given", "beginning").foreach { from =>
        recovered(c, run, sequence)("taken_from" -> text(from))
      }
      // A planned batch: given up, or answered for, which is then the one that the table has.
      recovered(c, run, sequence)("abandoned_batch" -> "7")
      recovered(c, run, sequence)("answered_batch" -> "7", "taken_from" -> "'plan'")
      query(
        c,
        "SELECT DISTINCT files_recorded::text, unfinished_backfills::text, " +
          "recovered_at <= now() FROM control.state_recovery WHERE txn_app_id = ?",
        sequence
      ) shouldBe Seq(Seq("0", null, "t"))

      val notOnes = Seq[(String, Seq[(String, String)], String)](
        (
          "a sequence that is no name",
          Seq("txn_app_id" -> "' '"),
          "state_recovery_txn_app_id_check"
        ),
        ("a table that is nowhere", Seq("table_uri" -> "''"), "state_recovery_table_uri_check"),
        (
          "a batch that is none",
          Seq("table_transaction" -> "0"),
          "state_recovery_table_transaction_check"
        ),
        (
          "a place that is none",
          Seq("taken_from" -> "'memory'"),
          "state_recovery_taken_from_check"
        ),
        // The state of now is never where a state is taken from.
        (
          "taken from the state of the source",
          Seq("taken_from" -> "'source state'"),
          "state_recovery_taken_from_check"
        ),
        ("a state from nowhere", Seq("taken_from" -> "NULL"), "state_recovery_state_iff_taken"),
        ("a place with no state", Seq("state" -> "NULL"), "state_recovery_state_iff_taken"),
        ("no floor", Seq("batch_floor" -> "NULL"), "state_recovery_batch_floor_not_null"),
        ("a floor below none", Seq("batch_floor" -> "-1"), "state_recovery_batch_floor_check"),
        (
          "a floor below what its table has",
          Seq("batch_floor" -> "6"),
          "state_recovery_floor_covers_its_table"
        ),
        (
          "answering for a batch that the table does not have",
          Seq("answered_batch" -> "8"),
          "state_recovery_answers_for_what_the_table_has"
        ),
        (
          "a batch given up and answered for",
          Seq("abandoned_batch" -> "7", "answered_batch" -> "7"),
          "state_recovery_gives_up_or_answers"
        ),
        ("files below none", Seq("files_recorded" -> "-1"), "state_recovery_files_recorded_check")
      )
      notOnes.foreach { case (what, columns, constraint) =>
        withClue(s"$what: ") {
          val refused = intercept[PSQLException](recovered(c, run, sequence)(columns: _*))
          Option(refused.getServerErrorMessage.getConstraint)
            .getOrElse(
              s"state_recovery_${refused.getServerErrorMessage.getColumn}_not_null"
            ) should include(constraint)
        }
      }

      // By a run of the sequence, of the kind recover, that is running: none else.
      withClue("of another sequence: ")(
        sqlState(recovered(c, run, s"$source/silver")()) shouldBe ForeignKeyViolation
      )
      Seq(RunKind.Regular, RunKind.Save, RunKind.Reset).foreach { kind =>
        withClue(s"$kind: ") {
          val refused =
            intercept[SQLException](recovered(c, runOn(c, source, sequence, kind)(), sequence)())
          refused.getSQLState shouldBe CheckViolation
          refused.getMessage should include("is not a recover run that is running")
        }
      }
      val ended = runOn(c, source, sequence, RunKind.Recover)()
      update(c, s"UPDATE control.ingestion_run SET $Ended WHERE run_id = ?", ended.uuid)
      sqlState(recovered(c, ended, sequence)()) shouldBe CheckViolation

      // It is written once: the engine neither changes one nor deletes it.
      Seq(
        "UPDATE control.state_recovery SET batch_floor = 0",
        "DELETE FROM control.state_recovery",
        "SELECT control.refuse_a_recovery_that_no_run_makes()"
      ).foreach { statement =>
        withClue(s"$statement: ")(sqlState(update(c, statement)) shouldBe InsufficientPrivilege)
      }
    }
  }

  test("a file is taken by a batch, or recorded as taken by a recovery, and never by both") {
    // V23: the files that the rows of a table name, which batches of a control plane that is
    // gone took (ADR-0037 §9).
    val source = newSource()
    val sequence = s"$source/bronze"
    as(Engine) { c =>
      snapshot(c)
      val run = runOn(c, source, sequence, RunKind.Recover)()
      def file(name: String)(columns: (String, String)*): String =
        insert(
          c,
          "processed_file",
          Seq(
            "source_id" -> text(source),
            "path" -> text(s"orders/$name"),
            "size" -> "12",
            "modified_at" -> "'2026-03-01T00:00:00Z'",
            "txn_app_id" -> text(sequence),
            "batch_seq" -> "NULL",
            "status" -> "'TAKEN'",
            "recovered_by_run" -> text(run)
          )
        )(columns: _*)
      file("a.csv")()
      query(
        c,
        "SELECT status, batch_seq::text FROM control.processed_file WHERE source_id = ?",
        source
      ) shouldBe Seq(Seq("TAKEN", null))

      violated(file("b.csv")("recovered_by_run" -> "NULL")) shouldBe
        "processed_file_of_a_batch_or_recovered"
      violated(file("b.csv")("status" -> "'FAILED'", "error" -> "'it is not read'")) shouldBe
        "processed_file_recovered_as_taken"
      withClue("by a run that is none: ")(
        sqlState(file("b.csv")("recovered_by_run" -> text(RunId.generate()))) shouldBe
          ForeignKeyViolation
      )
      withClue("the same file again: ")(sqlState(file("a.csv")()) shouldBe UniqueViolation)
    }
  }

  test("a backfill is created by a run of its sequence, and what it reads is written once") {
    val source = newSource()
    val history = s"$source/bronze/backfill/history-2024"
    as(Engine) { c =>
      snapshot(c)
      val run = runOn(c, source, history, RunKind.Backfill)()
      insertBackfill(c, source, run)()
      // The name of its sequence is made by the database, from its source, layer and id.
      query(
        c,
        "SELECT txn_app_id, range_from < range_to, chunk::text, progress, completed_at " +
          "FROM control.backfill WHERE source_id = ?",
        source
      ) shouldBe Seq(Seq(history, "t", "7 days", null, null))

      withClue("the same id again: ")(
        sqlState(insertBackfill(c, source, run)()) shouldBe UniqueViolation
      )
      val notBackfills = Seq[(String, Seq[(String, String)], String)](
        (
          "a range of no moment",
          Seq("range_to" -> "'2024-01-01T00:00:00Z'"),
          "range_holds_a_moment"
        ),
        ("a range backwards", Seq("range_to" -> "'2023-01-01T00:00:00Z'"), "range_holds_a_moment"),
        (
          "a range before 1900",
          Seq("range_from" -> "'1899-12-31T23:59:59.999999Z'"),
          "range_of_moments_a_plan_holds"
        ),
        (
          "a range after 9999",
          Seq("range_to" -> "'infinity'"),
          "range_of_moments_a_plan_holds"
        ),
        ("a chunk of nothing", Seq("chunk" -> "interval '0'"), "chunk_is_a_stretch_of_time"),
        ("a chunk backwards", Seq("chunk" -> "interval '-1 day'"), "chunk_is_a_stretch_of_time"),
        ("an id that is not one", Seq("backfill_id" -> "'History'"), "backfill_backfill_id_check"),
        ("an id with a '/'", Seq("backfill_id" -> "'a/b'"), "backfill_backfill_id_check"),
        ("a layer that is none", Seq("layer" -> "'gold'"), "backfill_layer_check"),
        (
          "progress with no chunk committed",
          Seq("backfill_id" -> "'other'", "progress" -> """'{"value": 1}'::jsonb"""),
          "moved_whole_or_not_at_all"
        ),
        (
          "complete with nothing read",
          Seq("backfill_id" -> "'other'", "completed_at" -> "now()"),
          "completed_by_a_chunk"
        )
      )
      notBackfills.foreach { case (what, columns, constraint) =>
        withClue(s"$what: ")(
          violated(insertBackfill(c, source, run)(columns: _*)) shouldBe constraint
        )
      }
      withClue("with a name of its own: ") {
        sqlState(insertBackfill(c, source, run)("txn_app_id" -> text(history))) shouldBe "428C9"
      }

      // Created by a run of its sequence, and by no other: not by a run of the regular sequence
      // of its source, nor by one of another backfill.
      val regular = runOn(c, source, s"$source/bronze", RunKind.Regular)()
      val another = runOn(c, source, s"$source/bronze/backfill/other", RunKind.Backfill)()
      Seq(regular, another, RunId.generate()).foreach { by =>
        withClue(s"created by $by: ") {
          violated(insertBackfill(c, source, by)("backfill_id" -> "'third'")) shouldBe
            "backfill_created_by_a_run_of_its_sequence"
        }
      }

      // What it reads, and who created it, are written once: the engine has no UPDATE on them.
      Seq(
        "range_from = '2023-01-01T00:00:00Z'",
        "range_to = '2024-02-01T00:00:00Z'",
        "chunk = interval '1 day'",
        s"created_by_run = '$regular'",
        "created_at = now()",
        "backfill_id = 'renamed'",
        "source_id = 'other'",
        "layer = 'silver'"
      ).foreach { change =>
        withClue(s"$change: ") {
          sqlState(
            update(c, s"UPDATE control.backfill SET $change WHERE source_id = ?", source)
          ) shouldBe InsufficientPrivilege
        }
      }
    }
  }

  test("a backfill moves whole, by a run of its sequence, and once complete does not change") {
    val source = newSource()
    val history = s"$source/bronze/backfill/history-2024"
    as(Engine) { c =>
      snapshot(c)
      val first = runOn(c, source, history, RunKind.Backfill)()
      insertBackfill(c, source, first)()
      def move(change: String): Int =
        update(c, s"UPDATE control.backfill SET $change WHERE source_id = ?", source)
      def moved(seq: Int, by: RunId) =
        s"""progress = '{"value": $seq}'::jsonb, last_committed_batch_seq = $seq, """ +
          s"updated_by_run = '$by', updated_at = now()"

      move(moved(1, first)) shouldBe 1
      // A later run of it moves it on.
      val second = runOn(c, source, history, RunKind.Backfill)()
      move(moved(2, second)) shouldBe 1

      withClue("in part: ")(
        violated(move("last_committed_batch_seq = NULL")) shouldBe "moved_whole_or_not_at_all"
      )
      withClue("a chunk before the first: ")(
        sqlState(move(moved(0, second))) shouldBe CheckViolation
      )
      withClue("moved by a run of the regular sequence: ") {
        val regular = runOn(c, source, s"$source/bronze", RunKind.Regular)()
        violated(move(moved(3, regular))) shouldBe "backfill_moved_by_a_run_of_its_sequence"
      }

      move(s"${moved(3, second)}, completed_at = now()") shouldBe 1
      // Whoever asks, and whatever it sets: what is complete stays as it is.
      Seq(moved(4, second), "completed_at = NULL", "progress = progress").foreach { change =>
        withClue(s"$change: ") {
          val refused = intercept[SQLException](move(change))
          refused.getSQLState shouldBe CheckViolation
          refused.getMessage should include(s"the backfill $history is complete")
        }
      }
      // Nor the superuser: it is a rule of the table, and not a privilege.
      Using.resource(pg.connectAsSuperuser(Database)) { superuser =>
        sqlState(
          update(
            superuser,
            "UPDATE control.backfill SET completed_at = NULL WHERE source_id = ?",
            source
          )
        ) shouldBe CheckViolation
      }
      query(
        c,
        "SELECT last_committed_batch_seq, completed_at IS NOT NULL FROM control.backfill " +
          "WHERE source_id = ?",
        source
      ) shouldBe Seq(Seq("3", "t"))
    }
  }

  test("a file is taken by a batch that exists, with a size and a time to the millisecond") {
    val source = newSource()
    val run = RunId.generate()
    as(Engine) { c =>
      snapshot(c)
      insertRun(c, source, run)()
      insertBatch(c, source, 1, run)()

      def file(columns: (String, String)*): String =
        insert(
          c,
          "processed_file",
          Seq(
            "source_id" -> text(source),
            "path" -> "'in/a.csv'",
            "size" -> "10",
            "modified_at" -> "'2026-11-18T10:00:00.123Z'",
            "txn_app_id" -> text(s"$source/bronze"),
            "batch_seq" -> "1",
            "status" -> "'TAKEN'"
          )
        )(columns: _*)

      file()
      withClue("the same file again: ")(sqlState(file()) shouldBe UniqueViolation)
      // Written again under its path, it is another file.
      file("size" -> "11")
      file("modified_at" -> "'2026-11-18T10:00:00.124Z'")

      withClue("finer than a millisecond: ")(
        sqlState(file("modified_at" -> "'2026-11-18T10:00:00.1231Z'")) shouldBe CheckViolation
      )
      withClue("a size that is none: ")(
        sqlState(file("path" -> "'in/b.csv'", "size" -> "-1")) shouldBe CheckViolation
      )
      withClue("taken by a batch that is none: ")(
        sqlState(file("path" -> "'in/c.csv'", "batch_seq" -> "2")) shouldBe ForeignKeyViolation
      )

      // A file that could not be read says why, and one that was taken says nothing of it
      // (V9, ADR-0023 §6).
      file("path" -> "'in/d.csv'", "status" -> "'FAILED'", "error" -> "'unreadable: from x'")
      withClue("failed, and not why: ")(
        sqlState(file("path" -> "'in/e.csv'", "status" -> "'FAILED'")) shouldBe CheckViolation
      )
      withClue("failed, for a reason that says nothing: ")(
        sqlState(
          file("path" -> "'in/e.csv'", "status" -> "'FAILED'", "error" -> "' \t'")
        ) shouldBe CheckViolation
      )
      withClue("taken, with an error: ")(
        sqlState(file("path" -> "'in/e.csv'", "error" -> "'unreadable'")) shouldBe CheckViolation
      )
      withClue("neither: ")(
        sqlState(file("path" -> "'in/e.csv'", "status" -> "'SKIPPED'")) shouldBe CheckViolation
      )
      // A row says which it is: an insert that does not is refused, not taken for a file taken.
      withClue("no status: ")(
        sqlState(
          update(
            c,
            "INSERT INTO control.processed_file " +
              "(source_id, path, size, modified_at, txn_app_id, batch_seq) " +
              "VALUES (?, 'in/f.csv', 1, '2026-11-18T10:00:00Z', ?, 1)",
            source,
            s"$source/bronze"
          )
        ) shouldBe NotNullViolation
      )
    }
  }

  test("a run that was skipped says the run that it was skipped for, and no other run says one") {
    val source = newSource()
    val sequence = s"$source/silver"
    val skipped = Seq(
      "layer" -> text(Layer.Silver),
      "status" -> text(RunStatus.SkippedLocked),
      "lease_epoch" -> "NULL",
      "finished_at" -> "now()"
    )
    as(Engine) { c =>
      snapshot(c)
      val silver = "layer" -> text(Layer.Silver)
      val holder = runOn(c, source, sequence, RunKind.Compact)(silver)
      // For a run of any kind, whichever its own is; and one of before V13 does not say it.
      runOn(c, source, sequence, RunKind.Regular)(
        skipped :+ ("skipped_for_run" -> text(holder)): _*
      )
      runOn(c, source, sequence, RunKind.Compact)(
        skipped :+ ("skipped_for_run" -> text(holder)): _*
      )
      runOn(c, source, sequence, RunKind.Regular)(skipped: _*)

      withClue("one that was not skipped: ") {
        violated(
          runOn(c, source, sequence, RunKind.Regular)(silver, "skipped_for_run" -> text(holder))
        ) shouldBe "skipped_for_another_run"
      }
      withClue("one that was skipped for itself: ") {
        val run = RunId.generate()
        violated(
          runOn(c, source, sequence, RunKind.Regular)(
            skipped ++ Seq("run_id" -> text(run), "skipped_for_run" -> text(run)): _*
          )
        ) shouldBe "skipped_for_another_run"
      }
      withClue("for a run that is none: ") {
        sqlState(
          runOn(c, source, sequence, RunKind.Regular)(
            skipped :+ ("skipped_for_run" -> text(RunId.generate())): _*
          )
        ) shouldBe ForeignKeyViolation
      }
    }
  }

  test("a lease is held whole or not at all, by a run that exists when its transaction ends") {
    val key = s"${newSource()}/bronze"
    as(Engine) { c =>
      update(c, "INSERT INTO control.source_lease (lease_key) VALUES (?)", key) shouldBe 1
      query(
        c,
        "SELECT epoch, holder_run_id FROM control.source_lease WHERE lease_key = ?",
        key
      ) shouldBe
        Seq(Seq("0", null))

      val held =
        "instance_id = 'host:1', acquired_at = now(), expires_at = now() + interval '2 minutes'"
      withClue("a holder and nothing else: ") {
        sqlState(
          update(
            c,
            "UPDATE control.source_lease SET holder_run_id = ? WHERE lease_key = ?",
            UUID.randomUUID(),
            key
          )
        ) shouldBe CheckViolation
      }
      withClue("an expiry and no holder: ") {
        sqlState(
          update(c, s"UPDATE control.source_lease SET $held WHERE lease_key = ?", key)
        ) shouldBe CheckViolation
      }

      // The run is written after its lease, so the reference waits for the end of the
      // transaction. A lease that is held by no run does not get past it.
      c.setAutoCommit(false)
      update(
        c,
        s"UPDATE control.source_lease SET holder_run_id = ?, epoch = epoch + 1, $held WHERE lease_key = ?",
        UUID.randomUUID(),
        key
      ) shouldBe 1
      withClue("held by a run that is none: ")(sqlState(c.commit()) shouldBe ForeignKeyViolation)
      c.rollback()
      c.setAutoCommit(true)
      query(
        c,
        "SELECT epoch, holder_run_id FROM control.source_lease WHERE lease_key = ?",
        key
      ) shouldBe
        Seq(Seq("0", null))
    }
  }

  test(
    "a lease is waited for whole or not at all, by a run that exists when its transaction ends"
  ) {
    val source = newSource()
    val key = s"$source/silver"
    as(Engine) { c =>
      snapshot(c)
      // ADR-0033 §1: the lease of the runs of a source into Silver, held by one of them, and a
      // compaction that waits for it.
      val holder = runOn(c, source, key, RunKind.Regular)("layer" -> text(Layer.Silver))
      val waiting = runOn(c, source, key, RunKind.Compact)("layer" -> text(Layer.Silver))
      update(
        c,
        "INSERT INTO control.source_lease " +
          "(lease_key, epoch, holder_run_id, instance_id, acquired_at, expires_at) " +
          "VALUES (?, 4, ?, 'host:1', now(), now() + interval '2 minutes')",
        key,
        holder.uuid
      ) shouldBe 1
      def mark = query(
        c,
        "SELECT coalesce(waiting_run_id::text, 'nobody'), coalesce(waiting_epoch::text, 'none'), " +
          "waiting_until IS NOT NULL, holder_run_id::text, epoch::text " +
          "FROM control.source_lease WHERE lease_key = ?",
        key
      )
      mark shouldBe Seq(Seq("nobody", "none", "f", holder.toString, "4"))

      val notMarks = Seq(
        "a run and nothing else" -> s"waiting_run_id = '$waiting'",
        "a run and its epoch, with no end" ->
          s"waiting_run_id = '$waiting', waiting_epoch = 1, marked_at = now()",
        "a run, its epoch and its end, and not since when" ->
          s"waiting_run_id = '$waiting', waiting_epoch = 1, waiting_until = now()",
        "an end and no run" -> "waiting_until = now() + interval '2 minutes'",
        "an epoch before the first" -> (s"waiting_run_id = '$waiting', waiting_epoch = 0, " +
          "waiting_until = now(), marked_at = now()")
      )
      notMarks.foreach { case (what, set) =>
        withClue(s"$what: ") {
          sqlState(
            update(c, s"UPDATE control.source_lease SET $set WHERE lease_key = ?", key)
          ) shouldBe CheckViolation
        }
      }

      // Set whole, it says nothing of who holds the lease, nor of its epoch.
      val whole =
        "waiting_epoch = 7, waiting_until = now() + interval '2 minutes', marked_at = now()"
      // The lease of a sequence is waited for, whichever (V19, ADR-0035: an erasure waits for
      // those of the runs into Bronze and of the backfills of the sources of its tables, as a
      // compaction for those into Silver, ADR-0033 §1): that of the compaction of a table is not.
      Seq("compaction:file:/srv/lake/silver/sales/orders").foreach { other =>
        update(c, "INSERT INTO control.source_lease (lease_key) VALUES (?)", other) shouldBe 1
        withClue(s"a mark on the lease of $other: ") {
          violated(
            update(
              c,
              s"UPDATE control.source_lease SET waiting_run_id = ?, $whole WHERE lease_key = ?",
              waiting.uuid,
              other
            )
          ) shouldBe "waited_for_of_a_sequence"
        }
      }
      Seq(s"$source/bronze", s"$source/bronze/backfill/history-2024").foreach { other =>
        update(c, "INSERT INTO control.source_lease (lease_key) VALUES (?)", other) shouldBe 1
        withClue(s"a mark on the lease of $other: ") {
          update(
            c,
            s"UPDATE control.source_lease SET waiting_run_id = ?, $whole WHERE lease_key = ?",
            waiting.uuid,
            other
          ) shouldBe 1
        }
      }
      update(
        c,
        s"UPDATE control.source_lease SET waiting_run_id = ?, $whole WHERE lease_key = ?",
        waiting.uuid,
        key
      ) shouldBe 1
      mark shouldBe Seq(Seq(waiting.toString, "7", "t", holder.toString, "4"))
      // And only on condition of that run and that epoch is it taken away.
      def away(epoch: Int) = "UPDATE control.source_lease " +
        "SET waiting_run_id = NULL, waiting_epoch = NULL, waiting_until = NULL " +
        s"WHERE lease_key = ? AND waiting_run_id = ? AND waiting_epoch = $epoch"
      update(c, away(6), key, waiting.uuid) shouldBe 0
      update(c, away(7), key, waiting.uuid) shouldBe 1
      mark shouldBe Seq(Seq("nobody", "none", "f", holder.toString, "4"))
      // Since when it was set stays with a lease that is held, as that of the compaction that
      // waited for it is, and with none that is neither held nor waited for.
      val free = "UPDATE control.source_lease SET holder_run_id = NULL, instance_id = NULL, " +
        "acquired_at = NULL, expires_at = NULL"
      violated(update(c, s"$free WHERE lease_key = ?", key)) shouldBe
        "marked_while_it_is_waited_for_or_held"

      // The run that waits is written in the transaction that sets its mark, or before it.
      c.setAutoCommit(false)
      update(
        c,
        s"UPDATE control.source_lease SET waiting_run_id = ?, $whole WHERE lease_key = ?",
        UUID.randomUUID(),
        key
      ) shouldBe 1
      withClue("waited for by a run that is none: ") {
        sqlState(c.commit()) shouldBe ForeignKeyViolation
      }
      c.rollback()
      c.setAutoCommit(true)
      mark shouldBe Seq(Seq("nobody", "none", "f", holder.toString, "4"))
    }
  }

  test(
    "the engine's role cannot delete, rewrite what identifies a run, define, or read elsewhere"
  ) {
    val denied = Seq(
      // No deletes: a defect in the engine cannot erase a run, a batch or what it was told.
      "DELETE FROM control.ingestion_run",
      "DELETE FROM control.ingestion_batch",
      "DELETE FROM control.config_snapshot",
      "DELETE FROM control.source_state",
      "DELETE FROM control.source_lease",
      "DELETE FROM control.processed_file",
      "DELETE FROM control.backfill",
      "TRUNCATE control.ingestion_run",
      // A run ends, and is counted. Who ran, what, with which configuration and under which
      // epoch never change.
      "UPDATE control.ingestion_run SET run_id = gen_random_uuid()",
      "UPDATE control.ingestion_run SET source_id = 'other'",
      "UPDATE control.ingestion_run SET layer = 'silver'",
      "UPDATE control.ingestion_run SET txn_app_id = 'other/bronze'",
      "UPDATE control.ingestion_run SET instance_id = 'other'",
      "UPDATE control.ingestion_run SET app_version = '9'",
      s"UPDATE control.ingestion_run SET config_hash = '$Hash'",
      "UPDATE control.ingestion_run SET lease_epoch = 9",
      "UPDATE control.ingestion_run SET started_at = now()",
      // Nor do the table that a compaction is for, and the lease that it ran under (V13).
      "UPDATE control.ingestion_run SET compaction_table = 'silver/other'",
      "UPDATE control.ingestion_run SET compaction_lease_key = 'compaction:file:/other'",
      // Nor does the run that one was skipped for.
      "UPDATE control.ingestion_run SET skipped_for_run = gen_random_uuid()",
      // What a compaction that said no commit was found to have committed is written once.
      "UPDATE control.compaction_found SET compacted = NULL",
      "UPDATE control.compaction_found SET found_by_run = gen_random_uuid()",
      "DELETE FROM control.compaction_found",
      // A batch is committed or abandoned. Its plan is the one that was written down.
      "UPDATE control.ingestion_batch SET plan = '{}'::jsonb",
      "UPDATE control.ingestion_batch SET batch_seq = 9",
      "UPDATE control.ingestion_batch SET planned_by_run = gen_random_uuid()",
      "UPDATE control.ingestion_batch SET planned_at = now()",
      // Nor is where it was planned to write: it is the table that recovery asks (V4).
      "UPDATE control.ingestion_batch SET target_table = 'file:///lake/elsewhere'",
      // What a run was told is written once.
      "UPDATE control.config_snapshot SET content = '{}'::jsonb",
      // That a file was taken, and by which batch, is written once: taking it again is an
      // operator's decision (P7).
      "UPDATE control.processed_file SET batch_seq = 9",
      "UPDATE control.processed_file SET size = 0",
      // The schema version is the migrator's to set.
      "INSERT INTO control.schema_version (singleton, version) VALUES (false, 1)",
      "UPDATE control.schema_version SET version = 9",
      // Nor is the identity of the control plane the engine's to give, to change or to drop: a
      // defect in it cannot make this control plane another to its tables (V20, ADR-0037 §8).
      "INSERT INTO control.control_plane (singleton) VALUES (false)",
      "UPDATE control.control_plane SET id = gen_random_uuid()",
      "DELETE FROM control.control_plane",
      // No DDL from the engine, and no way round the rule of what ended.
      "CREATE TABLE control.scratch (id int)",
      "ALTER TABLE control.ingestion_run ADD COLUMN extra text",
      "ALTER TABLE control.ingestion_run DISABLE TRIGGER ingestion_run_ended_stays",
      "DROP TRIGGER ingestion_run_ended_stays ON control.ingestion_run",
      "DROP TABLE control.ingestion_run",
      "SELECT control.refuse_change_of_what_ended()",
      "ALTER TABLE control.backfill DISABLE TRIGGER backfill_complete_stays",
      "SELECT control.refuse_change_of_a_complete_backfill()",
      // Nothing outside its own tables: not the migration history, not the commit coordination.
      "SELECT * FROM control.flyway_schema_history",
      "SELECT * FROM delta_coordination.commit_entry",
      "SELECT * FROM delta_coordination.writer_epoch",
      "INSERT INTO delta_coordination.table_taint (table_uri, reason) VALUES ('t', 'r')"
    )

    as(Engine) { c =>
      denied.foreach { statement =>
        withClue(s"$statement: ") { sqlState(update(c, statement)) shouldBe InsufficientPrivilege }
      }
    }
  }

  test("a control plane has one identity, which the engine reads") {
    // Made with the schema (V20, ADR-0037 §8): the state that a batch says to its table names
    // the control plane that said it, and a run of another is refused.
    val identity = as(Engine) { c =>
      query(c, "SELECT id::text, (made_at <= now())::text FROM control.control_plane")
    }
    identity should have size 1
    java.util.UUID.fromString(identity.head.head).version() shouldBe 4
    identity.head(1) shouldBe "true"

    // And one alone, whoever asks: a second row is refused to the role that made the first.
    as(Migrator) { c =>
      sqlState(update(c, "INSERT INTO control.control_plane DEFAULT VALUES")) shouldBe
        UniqueViolation
      sqlState(update(c, "INSERT INTO control.control_plane (singleton) VALUES (false)")) shouldBe
        CheckViolation
      sqlState(update(c, "UPDATE control.control_plane SET id = NULL")) shouldBe NotNullViolation
    }
  }

  test("no other role has anything in the control plane") {
    val denied = Seq(
      "SELECT * FROM control.ingestion_run",
      "SELECT * FROM control.source_state",
      "SELECT * FROM control.processed_file",
      "SELECT * FROM control.state_change_log",
      "SELECT * FROM control.backfill",
      "SELECT version FROM control.schema_version",
      "SELECT id FROM control.control_plane",
      "INSERT INTO control.source_lease (lease_key) VALUES ('test.source/bronze')",
      "UPDATE control.source_lease SET epoch = epoch + 1",
      "DELETE FROM control.ingestion_batch"
    )

    Seq("ingest_coordination", "ingest_maintenance").foreach { role =>
      as(role) { c =>
        denied.foreach { statement =>
          withClue(s"$role, $statement: ") {
            sqlState(update(c, statement)) shouldBe InsufficientPrivilege
          }
        }
      }
    }
  }
}
