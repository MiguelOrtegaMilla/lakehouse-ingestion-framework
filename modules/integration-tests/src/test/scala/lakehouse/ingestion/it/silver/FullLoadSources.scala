package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{EngineColumns, Source}
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import org.apache.spark.sql.functions.col
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the suites of a full load into Silver share: a table of `sales` and the source that loads
 * it whole at every batch, a snapshot of it into Bronze, and the rows that Silver has of it.
 */
trait FullLoadSources extends JdbcIngestionSuite with SilverRunsSuite {
  this: TestSuite with Matchers =>

  /** A table of the source, with its rows. */
  protected def table(name: String, rows: (Int, String)*): Unit =
    asOwner { c =>
      execute(c, s"CREATE TABLE $name (id int PRIMARY KEY, name text, removed boolean)")
      rows.foreach { case (id, value) =>
        execute(c, s"INSERT INTO $name (id, name) VALUES ($id, '$value')")
      }
    }

  /**
   * A source that loads a table of `sales` whole at every batch, with a table of Silver that is
   * partitioned by source.
   *
   * @param more what else the file says, whole lines
   */
  protected def whole(
      name: String,
      bronzeTable: Option[String] = None,
      silverTable: Option[String] = None,
      more: String = ""
  ): Source = {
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
           |load: { mode: full }
           |keys: [id]
           |$more
           |targets:
           |  bronze: { table: ${bronzeTable.getOrElse(s"bronze/$path")} }
           |  silver: { table: ${silverTable.getOrElse(
            s"silver/$path"
          )}, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }

  /** One snapshot of the source into Bronze, and the version of its commit. */
  protected def snapshot(of: Source): Long =
    ingested(launch(of, reading())).outputs
      .find(_.table == of.targets.bronze.table)
      .value
      .version
      .value

  protected def sql(statement: String): Unit = asOwner(execute(_, statement))

  /** The rows of Silver of a source: the key, the name, the version of Bronze, and if deleted. */
  protected def silverOf(of: Source): Seq[(Int, String, Long, Boolean)] = {
    val rows = spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
    // A row that is marked has the moment of its mark, and no other row has one.
    rows
      .where(
        col(EngineColumns.IsDeleted) =!= col(EngineColumns.DeletedAt).isNotNull
      )
      .count() shouldBe 0
    rows
      .select("id", "name", EngineColumns.BronzeVersion, EngineColumns.IsDeleted)
      .collect()
      .toSeq
      .map(row => (row.getInt(0), row.getString(1), row.getLong(2), row.getBoolean(3)))
      .sorted
  }
}
