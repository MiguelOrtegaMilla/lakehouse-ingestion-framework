package lakehouse.ingestion.it.silver

import java.time.temporal.ChronoUnit
import java.time.{Instant, OffsetDateTime, ZoneOffset}

import scala.util.Using

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the suites of a table read by its watermark into Silver share: the source that reads it a
 * day at a time, with a lookback, a batch of it into Bronze, and a table whose rows the test
 * stamps itself. Its images have an order of the source, as those of a full load and of files do
 * not, and so one of them can come late: stamped before the row that Silver has of its key, and
 * within the stretch that the next batch reads again.
 *
 * The windows are decided by the configuration alone, a `start` and a range that are behind any
 * clock: nothing here depends on the time.
 */
trait WatermarkedSources extends JdbcIngestionSuite with SilverRunsSuite {
  this: TestSuite with Matchers =>

  protected val Start = Instant.parse("2026-01-01T00:00:00Z")

  /** A moment of the `n`th day of 2026, from its first. */
  protected def on(n: Int, hours: Int): Instant =
    Start.plus((n - 1).toLong, ChronoUnit.DAYS).plus(hours.toLong, ChronoUnit.HOURS)

  /**
   * A source of a table of `sales` with a table of Silver, read by `updated_at` a day at a time,
   * with the last six hours before its watermark read again by each batch.
   *
   * @param more what else the file says, whole lines
   * @param id the source: a new one, unless a case says which
   */
  protected def watermarked(
      table: String,
      more: String = "",
      id: String = newSourceId().value
  ): Source = {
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
           |  table: public.$table
           |load:
           |  mode: incremental
           |  watermark: { column: updated_at, safety_margin: 1m, lookback: 6h, start: "$Start" }
           |  max_batch_range: 1d
           |keys: [order_id]
           |$more
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  /** One run of the source into Bronze, which commits a batch, and the version of its commit. */
  protected def bronzeBatch(of: Source): Long =
    ingested(launch(of, reading())).outputs
      .find(_.table == of.targets.bronze.table)
      .value
      .version
      .value

  /** A table of orders whose rows are marked deleted, and never taken away. */
  protected def markedTable(name: String): Unit =
    asOwner(
      execute(
        _,
        s"CREATE TABLE $name (order_id bigint PRIMARY KEY, amount numeric(12,2) NOT NULL, " +
          "deleted boolean NOT NULL, updated_at timestamptz NOT NULL)"
      )
    )

  /** A row of such a table, as the test says it and stamped by the test, not by the server. */
  protected def stamp(table: String, id: Long, amount: Int, deleted: Boolean, at: Instant): Unit =
    asOwner { c =>
      Using.resource(
        c.prepareStatement(
          s"INSERT INTO $table (order_id, amount, deleted, updated_at) VALUES (?, ?, ?, ?) " +
            "ON CONFLICT (order_id) DO UPDATE SET amount = EXCLUDED.amount, " +
            "deleted = EXCLUDED.deleted, updated_at = EXCLUDED.updated_at"
        )
      ) { statement =>
        statement.setLong(1, id)
        statement.setBigDecimal(2, java.math.BigDecimal.valueOf(amount.toLong))
        statement.setBoolean(3, deleted)
        statement.setObject(4, OffsetDateTime.ofInstant(at, ZoneOffset.UTC))
        statement.executeUpdate(): Unit
      }
    }

  /**
   * A table of orders and its source, with a batch of Silver for its first day, and then a batch
   * of Bronze whose four images are, for Silver: two that come late, the orders 3 and 6, stamped
   * before the rows that it has of them; one that is the row that it has, the order 4, which the
   * lookback reads again as it was; and one that is new, the order 5.
   */
  protected def withLateAndUnchanged(name: String): Source = {
    markedTable(name)
    val source = watermarked(name)
    def order(id: Long, amount: Int, at: Instant): Unit =
      stamp(name, id, amount, deleted = false, at)
    order(1, 10, on(1, 10))
    order(3, 30, on(1, 20))
    order(4, 40, on(1, 21))
    order(6, 60, on(1, 22))
    bronzeBatch(source): Unit
    ingested(toSilver(source)): Unit
    order(3, 31, on(1, 19))
    order(6, 61, on(1, 19))
    order(5, 50, on(2, 10))
    bronzeBatch(source): Unit
    source
  }
}
