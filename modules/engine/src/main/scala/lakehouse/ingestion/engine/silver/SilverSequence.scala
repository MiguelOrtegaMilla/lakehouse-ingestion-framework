package lakehouse.ingestion.engine.silver

import io.circe.Json
import lakehouse.ingestion.core.config.{PathTableLocator, RootUri, Source}
import lakehouse.ingestion.core.control.Layer
import lakehouse.ingestion.engine.control.ControlDatabase
import lakehouse.ingestion.engine.delta.{BatchAppend, DeltaTableTransactions}
import lakehouse.ingestion.engine.{FaultPoint, LayerSequence}
import org.apache.spark.sql.SparkSession

/**
 * The sequences of a source in Silver (ADR-0028 §1): read from what Bronze has of the source
 * (`BronzeAsSource`), and written as their plan says (`SilverWriter`). A rebuild puts the
 * changes of a batch in place of the rows that the table has of the source (§9), and a range
 * of the versions of Bronze merges them into those rows (§4). The protocol that runs them is
 * the one that runs those of Bronze (`IngestionService`).
 *
 * Every batch is a commit of its table, one with no changes too (§6): the cursor of the
 * sequence moves by a commit that is made once.
 */
final class SilverSequence private (bronze: BronzeAsSource)
    extends LayerSequence(Layer.Silver, bronze) {

  override def writesNoRows(plan: Json): Boolean = true

  override def writeNoRows(rows: LayerSequence.Rows): Option[BatchAppend.Result] = Some(write(rows))

  override val afterItsCommit: FaultPoint = FaultPoint.AfterSilverCommit

  override val setApartAs: String =
    "as rows of Bronze with a value that is no value of the type that its column declares, " +
      "or with nothing in a column of its key"

  // The state of a sequence of Silver has no reset: the configuration of before is what there is.
  override val otherWayOn: String =
    ": it is the one way on. No command resets what Silver has of a source, so a " +
      "configuration that Silver cannot follow is not gone on under"

  override def write(rows: LayerSequence.Rows): BatchAppend.Result = {
    val writer = new SilverWriter(rows.lake, rows.tables, rows.commits, rows.afterShape)
    val batch = SilverBatch(rows.run, source.id, rows.batch.id, rows.readAt)
    val session = rows.read.rows.sparkSession
    SilverPlan.of(rows.batch.plan) match {
      case Right(_: SilverPlan.Rebuild) =>
        writer.rebuild(
          rows.to,
          batch,
          rows.read.rows,
          bronze.partitionBy(rows.batch.plan, session)
        )
      case Right(_: SilverPlan.Range) =>
        writer.merge(rows.to, batch, rows.read.rows, bronze.keys(rows.batch.plan, session))
      case Left(reason) =>
        throw new IllegalStateException(s"the plan of ${rows.batch.id} $reason")
    }
  }
}

object SilverSequence {

  /**
   * The sequences of `source` in Silver, in a lake.
   *
   * @param key the key of `hmac` of the run, read before anything else was (ADR-0028 §11): for
   *   a source with a column under it, and for no other
   * @param spark the session of the run, whose configuration names the LogStore
   * @param lake the root of the lake of the profile: the tables of the source are under it
   * @param database the control plane, which knows where the batches of Bronze were committed
   * @throws IllegalArgumentException for a source with no table of Silver, or with a column
   *   under `hmac` and no key: what a command refuses before it comes here
   */
  def of(
      source: Source,
      key: Option[MaskKey],
      spark: SparkSession,
      lake: RootUri,
      database: ControlDatabase
  ): SilverSequence =
    new SilverSequence(
      new BronzeAsSource(
        source,
        key,
        new PathTableLocator(lake).locate(source.targets.bronze.table),
        new DeltaTableTransactions(spark),
        new BronzeVersions(spark, database),
        new BronzeRanges(spark)
      )
    )
}
