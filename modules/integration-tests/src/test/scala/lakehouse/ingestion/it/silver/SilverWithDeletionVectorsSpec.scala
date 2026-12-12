package lakehouse.ingestion.it.silver

import java.time.{Instant, OffsetDateTime}

import scala.util.Using

import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Profile, Source}
import lakehouse.ingestion.core.control.{Layer, OperatorRequest, RunStatus}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A table of Silver with deletion vectors, through the engine (discovery §17, P11.10 c): what an
 * operator turns on for a table (`delta.enableDeletionVectors`), which nothing of the engine
 * does and nothing of it refuses. A `MERGE` that changes a row then marks the row in its file
 * and writes it in another, where without them it writes the file again
 * (`DeltaOptimizeContractSpec`).
 *
 * Everything that the engine does to such a table is held to what it does to one without: the
 * counts that the commit of a batch is held to (ADR-0032), what a reconciliation and a rebuild
 * read of Silver, the compaction with no lease and under the leases of its writers (ADR-0033),
 * and the ledger of the sequence, which the suite asks after the test.
 */
final class SilverWithDeletionVectorsSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite {

  private def table(name: String, rows: (Int, String)*): Unit =
    asOwner { c =>
      execute(
        c,
        s"CREATE TABLE $name (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
      )
      rows.foreach { case (id, value) =>
        execute(c, s"INSERT INTO $name VALUES ($id, '$value', now() - interval '1 hour')")
      }
    }

  /** A source that loads a table by its watermark, whose deletes are found by its keys. */
  private def changing(name: String): Source = {
    val id = newSourceId().value
    val path = id.replace('.', '/')
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "${pg.jdbcUrl("sales")}"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.$name
           |load: { mode: incremental, watermark: { column: updated_at, safety_margin: 60s } }
           |keys: [id]
           |deletes: { strategy: key_reconciliation }
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  private def sql(statement: String): Unit = asOwner(execute(_, statement))

  private def clockOfTheSource(): Instant = asOwner { c =>
    Using.resource(c.createStatement()) { statement =>
      val rows = statement.executeQuery("SELECT clock_timestamp()")
      rows.next()
      rows.getObject(1, classOf[OffsetDateTime]).toInstant
    }
  }

  private def waitUntilAfter(moment: Instant): Unit = {
    val until = moment.plusSeconds(1)
    val deadline = System.nanoTime() + 120L * 1000000000L
    while (!clockOfTheSource().isAfter(until)) {
      if (System.nanoTime() > deadline) fail(s"the source never said that $until had passed")
      Thread.sleep(200)
    }
  }

  /** Writes a row of the table again, changed at a moment that the next batch of Bronze reads. */
  private def written(name: String, id: Int, value: String): Unit = {
    val at = asOwner { c =>
      Using.resource(c.createStatement()) { statement =>
        val rows = statement.executeQuery(
          s"INSERT INTO $name VALUES ($id, '$value', clock_timestamp() - interval '60 seconds') " +
            "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, updated_at = EXCLUDED.updated_at " +
            "RETURNING updated_at"
        )
        rows.next()
        rows.getObject(1, classOf[OffsetDateTime]).toInstant
      }
    }
    waitUntilAfter(at.plusSeconds(60))
  }

  private def toBronze(of: Source): Outcome = launch(of, reading())

  private def reconcile(of: Source): Outcome =
    reading().reconcile(
      SilverSequence
        .reconciling(of, Nil, None, spark, lakeRoot, database, stagesFrom, connectors.bind(of)),
      versionOf(of)
    )

  private def compact(of: Source, attempts: Int): Compactions.Outcome.Done =
    new Compactions(
      database,
      spark,
      lakeRoot,
      timing,
      retries,
      Profile.Compaction.Default.copy(attemptsWithoutLease = attempts)
    ).compact(of, versionOf(of), Layer.Silver) match {
      case done: Compactions.Outcome.Done => done
      case other => fail(s"nothing was compacted: $other")
    }

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private def rowsOfSilver(of: Source) =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)

  /** The rows of Silver of a source: the key, the name, and whether the row is marked. */
  private def silverOf(of: Source): Seq[(Int, String, Boolean)] =
    rowsOfSilver(of)
      .select("id", "name", EngineColumns.IsDeleted)
      .collect()
      .toSeq
      .map(row => (row.getInt(0), row.getString(1), row.getBoolean(2)))
      .sorted

  /** The files of the table, and how many of them have rows marked by a deletion vector. */
  private def filesOf(of: Source): (Int, Int) = {
    val files = DeltaLog.forTable(spark, silver(of).uri).update().allFiles.collect()
    (files.length, files.count(_.deletionVector != null))
  }

  test("a table of Silver with deletion vectors is written, reconciled, rebuilt and compacted") {
    table("dv_rows", (1, "a"), (2, "b"), (3, "c"))
    val source = changing("dv_rows")
    ingested(toBronze(source))
    ingested(toSilver(source))
    silverOf(source) shouldBe Seq((1, "a", false), (2, "b", false), (3, "c", false))

    // An operator turns them on: the engine has no word of them.
    spark.sql(
      s"ALTER TABLE delta.`${silver(source).uri}` " +
        "SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    filesOf(source) shouldBe ((1, 0))

    // A range that changes a row and adds one: the row is marked in its file, and written in
    // another. The commit is held to what the run counted (ADR-0032), and says the same.
    written("dv_rows", 1, "a2")
    written("dv_rows", 4, "d")
    ingested(toBronze(source))
    val merged = ingested(toSilver(source))
    withClue("the MERGE marked no row with a deletion vector, and the test says nothing: ") {
      filesOf(source)._2 should be > 0
    }
    silverOf(source) shouldBe
      Seq((1, "a2", false), (2, "b", false), (3, "c", false), (4, "d", false))
    merged.counts.rowsWritten shouldBe Some(2L)
    val run = runOf(merged.run)
    (run.status, run.counts.rowsRead, run.counts.rowsWritten) shouldBe
      ((RunStatus.Succeeded, Some(2L), Some(2L)))

    // A reconciliation reads the keys that Silver has, with a row of them marked by a vector,
    // and marks the row whose key the source no longer has.
    sql("DELETE FROM dv_rows WHERE id = 2")
    val reconciled = ingested(reconcile(source))
    reconciled.counts.rowsWritten shouldBe Some(1L)
    silverOf(source) shouldBe
      Seq((1, "a2", false), (2, "b", true), (3, "c", false), (4, "d", false))
    val (before, vectors) = filesOf(source)
    vectors should be > 0

    // A compaction with no lease of its writers: the rows are what they were, and no file has
    // a vector after it.
    val first = compact(source, attempts = Profile.Compaction.Default.attemptsWithoutLease)
    val commit = first.compaction.flatMap(_.commit)
    withClue(s"the compaction said ${first.message}: ") {
      commit.map(_.filesRemoved) shouldBe Some(before.toLong)
      commit.map(_.filesAdded) shouldBe Some(1L)
    }
    filesOf(source) shouldBe ((1, 0))
    silverOf(source) shouldBe
      Seq((1, "a2", false), (2, "b", true), (3, "c", false), (4, "d", false))

    // A range after the compaction, which marks a row of the file that it wrote.
    written("dv_rows", 3, "c2")
    ingested(toBronze(source))
    ingested(toSilver(source)).counts.rowsWritten shouldBe Some(1L)
    filesOf(source)._2 should be > 0
    silverOf(source) shouldBe
      Seq((1, "a2", false), (2, "b", true), (3, "c2", false), (4, "d", false))

    // A compaction under the leases of its writers, its commit held to the epoch of each.
    val second = compact(source, attempts = 0)
    second.compaction.map(_.underLeases) shouldBe Some(true)
    second.compaction.flatMap(_.commit) should not be empty
    filesOf(source) shouldBe ((1, 0))
    holderOfSilver(source) shouldBe None
    silverOf(source) shouldBe
      Seq((1, "a2", false), (2, "b", true), (3, "c2", false), (4, "d", false))

    // A rebuild, after a reset: a row marked first, so that the rebuild writes a table that has
    // vectors over.
    written("dv_rows", 4, "d2")
    ingested(toBronze(source))
    ingested(toSilver(source))
    filesOf(source)._2 should be > 0
    val asked = OperatorRequest.of("ops.oncall", "the table has deletion vectors").value
    actions.resetSilver(source, versionOf(source), asked) shouldBe a[OperatorActions.Outcome.Done]
    ingested(toSilver(source))
    silverOf(source) shouldBe
      Seq((1, "a2", false), (2, "b", false), (3, "c2", false), (4, "d2", false))
    rowsOfSilver(source).count() shouldBe 4L

    // And the reconciliation after it marks the row again.
    ingested(reconcile(source)).counts.rowsWritten shouldBe Some(1L)
    silverOf(source) shouldBe
      Seq((1, "a2", false), (2, "b", true), (3, "c2", false), (4, "d2", false))
  }
}
