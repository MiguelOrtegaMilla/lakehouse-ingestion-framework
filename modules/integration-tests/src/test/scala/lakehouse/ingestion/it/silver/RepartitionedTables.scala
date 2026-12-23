package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control.{BatchTableChange, TableChange}
import lakehouse.ingestion.engine.delta.TableShape
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.scalatest.TestSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the specs of a rebuild that gives its table another partitioning ask of the table: such
 * a rebuild commits four times (ADR-0028 §9, ADR-0035), and the matrix of faults of Silver and
 * its commands killed with -9 have a run die inside each of the four.
 */
trait RepartitionedTables {
  this: SilverRunsSuite with TestSuite with Matchers =>

  /** The columns that the table of Silver of a source is partitioned by. */
  protected def partitioningOf(of: Source): Seq[String] =
    DeltaLog.forTable(spark, silver(of).uri).update().metadata.partitionColumns

  /** What the table of a source says that it keeps statistics of, as it names each column. */
  protected def statisticsOf(of: Source): Seq[String] =
    TableShape
      .statisticsIn(DeltaLog.forTable(spark, silver(of).uri).update().metadata.configuration)
      .value

  /** The operation of each commit of the table of a source from a version on, in their order. */
  protected def operationsFrom(of: Source, version: Long): Seq[String] =
    DeltaLog
      .forTable(spark, silver(of).uri)
      .getChanges(version)
      .map(_._2.collectFirst { case info: CommitInfo => info.operation }.value)
      .toSeq

  /**
   * The changes of the table that the batch of such a rebuild records, whichever run made each.
   *
   * @param first the version of the table as the rebuild found it
   */
  protected def repartitioningChanges(of: Source, first: Long): Vector[BatchTableChange] = {
    val table = of.targets.silver.value.table
    Vector(
      BatchTableChange(table, first + 1, TableChange.Statistics),
      BatchTableChange(table, first + 2, TableChange.Partitioning),
      BatchTableChange(table, first + 3, TableChange.Statistics)
    )
  }
}
