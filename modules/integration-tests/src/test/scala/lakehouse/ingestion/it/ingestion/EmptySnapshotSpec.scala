package lakehouse.ingestion.it.ingestion

import java.time.temporal.ChronoUnit
import java.time.{Instant, OffsetDateTime, ZoneOffset}

import scala.util.Using

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, Metadata, Protocol, SetTransaction}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A snapshot of a table that has no rows, end to end (ADR-0028 §8): by the service, on a real
 * PostgreSQL, real Delta and a real control plane. A batch that reads its source whole and finds
 * no row leaves in a table of Bronze that is there a commit of its transaction alone, with no
 * file, which says that the source had no row then: Silver marks as deleted the rows of the
 * source that the last snapshot does not have. Nothing of the table is changed by it, and the
 * snapshots before it stay as they were. Any other batch with no rows leaves its table as it is,
 * and none is made of it (`JdbcIngestionSpec`).
 */
final class EmptySnapshotSpec extends AnyFunSuite with Matchers with JdbcIngestionSuite {

  import EmptySnapshotSpec._

  private def table(name: String): Unit =
    asOwner { c =>
      execute(c, s"CREATE TABLE $name (id int PRIMARY KEY, name text)")
      execute(c, s"INSERT INTO $name VALUES (1, 'a'), (2, 'b')")
    }

  /** What a commit of the table of Bronze of a source has, by its actions. */
  private def commitOf(of: Source, version: Long): Commit = {
    val (at, actions) = DeltaLog.forTable(spark, bronze(of).uri).getChanges(version).toSeq.head
    at shouldBe version
    Commit(
      actions.collect { case SetTransaction(app, seq, _) => app -> seq },
      actions.count(_.isInstanceOf[AddFile]),
      actions.exists(action => action.isInstanceOf[Metadata] || action.isInstanceOf[Protocol])
    )
  }

  /** The rows of Bronze of a source, each with its batch. */
  private def snapshots(of: Source): Seq[(Int, String, Long)] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id", "name", "_batch_seq")
      .collect()
      .map(row => (row.getInt(0), row.getString(1), row.getLong(2)))
      .sortBy(row => (row._3, row._1))
      .toSeq

  private def bronzeApp(of: Source): String = batchId(of, 1).app.value

  private def dies(of: Source, at: FaultPoint): Unit = {
    intercept[Died](launch(of, reading(hookAt(at)(_ => throw new Died))))
    expire(of)
  }

  test("a full load of a table that was emptied is a commit of its transaction alone") {
    table("emptied_whole")
    val source = jdbcSource("public.emptied_whole")
    ingested(launch(source, reading())).outputs shouldBe
      Seq(inBronze(source, 1))
    asOwner(execute(_, "DELETE FROM emptied_whole"))

    val emptied = ingested(launch(source, reading()))

    // The batch read the source whole, found no row, and is in the table by its transaction.
    (emptied.counts.rowsRead, emptied.counts.rowsWritten, emptied.counts.rowsRejected) shouldBe
      ((Some(0L), Some(0L), Some(0L)))
    emptied.outputs shouldBe Seq(inBronze(source, 2))
    commitOf(source, rowsAt(source, 2)) shouldBe Commit(
      Seq(bronzeApp(source) -> 2L),
      files = 0,
      changes = false
    )
    batchOf(emptied.batch).status shouldBe BatchStatus.Committed
    batchOf(emptied.batch).outputs shouldBe Some(
      Vector(inBronze(source, 2))
    )
    // The snapshot before it is as it was: Bronze is appended to.
    snapshots(source) shouldBe Seq((1, "a", 1L), (2, "b", 1L))

    // Each snapshot of no rows is one, and the source with rows again is a snapshot of rows.
    ingested(launch(source, reading())).outputs shouldBe
      Seq(inBronze(source, 3))
    commitOf(source, rowsAt(source, 3)) shouldBe Commit(
      Seq(bronzeApp(source) -> 3L),
      files = 0,
      changes = false
    )
    asOwner(execute(_, "INSERT INTO emptied_whole VALUES (3, 'c')"))
    ingested(launch(source, reading())).outputs shouldBe
      Seq(inBronze(source, 4))
    snapshots(source) shouldBe Seq((1, "a", 1L), (2, "b", 1L), (3, "c", 4L))
    assertLedger(source)
  }

  test("a snapshot of no rows changes nothing of the table, though the source has a column more") {
    table("emptied_wider")
    val source = jdbcSource("public.emptied_wider")
    ingested(launch(source, reading()))
    asOwner { c =>
      execute(c, "DELETE FROM emptied_wider")
      execute(c, "ALTER TABLE emptied_wider ADD COLUMN note text")
    }

    val emptied = ingested(launch(source, reading()))

    emptied.changed.schema.isEmpty shouldBe true
    commitOf(source, rowsAt(source, 2)) shouldBe Commit(
      Seq(bronzeApp(source) -> 2L),
      files = 0,
      changes = false
    )
    spark.read.format("delta").load(bronze(source).uri).columns should not contain "note"

    // The next batch with rows adds it, as the policy of the source says (`add`).
    asOwner(execute(_, "INSERT INTO emptied_wider VALUES (3, 'c', 'n')"))
    val after = ingested(launch(source, reading()))
    after.changed.schema.added.map(_.name) shouldBe Vector("note")
    assertLedger(source)
  }

  test("a window with no rows of a load by a watermark is a commit of its transaction alone") {
    asOwner(
      execute(
        _,
        "CREATE TABLE windowed_empty (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
      )
    )
    stamped("windowed_empty", 1, "a", Start.plus(2, ChronoUnit.HOURS))
    // A day at a time from a start months behind any clock: the windows are the configuration's.
    val source = jdbcSource(
      "public.windowed_empty",
      load = s"""load:
                |  mode: incremental
                |  watermark: { column: updated_at, safety_margin: 1m, start: "$Start" }
                |  max_batch_range: 1d""".stripMargin
    )
    ingested(launch(source, reading())).outputs shouldBe
      Seq(inBronze(source, 1))

    // The second day has no row: its batch is committed, and it is in the table by its
    // transaction, in a commit of no file (ADR-0037 §3). Nothing of the table is changed.
    val window = ingested(launch(source, reading()))

    window.batch shouldBe batchId(source, 2)
    window.outputs shouldBe Seq(inBronze(source, 2))
    batchOf(window.batch).status shouldBe BatchStatus.Committed
    tableVersion(source) shouldBe rowsAt(source, 1) + 1
    commitOf(source, rowsAt(source, 2)) shouldBe Commit(
      Seq(bronzeApp(source) -> 2L),
      files = 0,
      changes = false
    )
    assertLedger(source)
  }

  test("a run that dies after the commit of a snapshot of no rows is rolled forward by the next") {
    table("emptied_once")
    val source = jdbcSource("public.emptied_once")
    ingested(launch(source, reading()))
    asOwner(execute(_, "DELETE FROM emptied_once"))
    dies(source, FaultPoint.AfterBronzeCommit)
    // The table has the batch, and the control plane has it planned.
    commitOf(source, rowsAt(source, 2)) shouldBe Commit(
      Seq(bronzeApp(source) -> 2L),
      files = 0,
      changes = false
    )
    batchOf(batchId(source, 2)).status shouldBe BatchStatus.Planned
    // The source has rows again by then: the batch is the snapshot that was written.
    asOwner(execute(_, "INSERT INTO emptied_once VALUES (3, 'c')"))

    val outcome = launch(source, reading())

    outcome shouldBe Outcome.RolledForward(
      outcome.run,
      batchId(source, 2),
      Seq(inBronze(source, 2)),
      RunCounts(rowsRead = Some(0), rowsWritten = Some(0), rowsRejected = Some(0))
    )
    snapshots(source) shouldBe Seq((1, "a", 1L), (2, "b", 1L))
    assertLedger(source)
  }

  /** A row of a table of changes, stamped as the test says and not by the clock of the server. */
  private def stamped(table: String, id: Int, name: String, at: Instant): Unit =
    asOwner { c =>
      Using.resource(
        c.prepareStatement(s"INSERT INTO $table (id, name, updated_at) VALUES (?, ?, ?)")
      ) { statement =>
        statement.setInt(1, id)
        statement.setString(2, name)
        statement.setObject(3, OffsetDateTime.ofInstant(at, ZoneOffset.UTC))
        statement.executeUpdate(): Unit
      }
    }
}

object EmptySnapshotSpec {

  private val Start = Instant.parse("2026-01-01T00:00:00Z")

  /**
   * A commit of a table, by what it has.
   *
   * @param changes whether it changes the metadata or the protocol of the table
   */
  final private case class Commit(transactions: Seq[(String, Long)], files: Int, changes: Boolean)
}
