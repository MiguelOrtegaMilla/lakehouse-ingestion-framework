package lakehouse.ingestion.engine.silver

import java.util.Locale

import io.circe.Json
import lakehouse.ingestion.core.config.{EngineColumns, Source, TableLocation}
import lakehouse.ingestion.core.control.{Layer, TxnAppId}
import lakehouse.ingestion.engine.bronze.BronzeWriter
import lakehouse.ingestion.engine.connector.{
  BoundSource,
  PlanContext,
  Progress,
  RangePlanner,
  ReadContext,
  ReadResult
}
import lakehouse.ingestion.engine.delta.DeltaTableTransactions
import lakehouse.ingestion.engine.failure.RunFailedException
import org.apache.spark.sql.functions.{broadcast, col, to_json}
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.{DataFrame, Encoders, SparkSession}
import org.slf4j.LoggerFactory

/**
 * What the sequences of a source in Silver read: what Bronze has of the source (ADR-0028 §1,
 * §2). It is to a run into Silver what the connector of a source is to a run into Bronze: it
 * plans a batch, reads it, and says what its commit records.
 *
 * '''A plan is a version of the table of Bronze''' (`SilverPlan`): the last that the table has
 * when the batch is planned, which is where the commit of the batch leaves the cursor of its
 * sequence. A sequence whose cursor is there has nothing new, and no batch.
 *
 * '''A read is the changes of the batch''' (`SilverChanges`): the rows of the source in Bronze
 * at the version of the plan, each with the version of its commit (`BronzeVersions`), made
 * into one change for each key, with the rows that Silver cannot take set apart. The rows are
 * read at the version of the plan whatever the table has by then, so a batch that is run again
 * reads what it read.
 *
 * '''What is refused, for good and before a row is read''' (4): a table of Bronze whose
 * columns the configuration of the source does not make into Silver (`SilverSchema`), and a
 * key of `hmac` that is not the one that masked the rows, where the run would mask with it
 * (ADR-0028 §13): where it plans a batch, against the fingerprint of the state of the
 * sequence, and where it runs one, against that of its plan. What a commit records is said of
 * the plan alone, so a batch that its table has is committed whatever the key of the run, and
 * the state takes the fingerprint of its plan.
 *
 * @param key the key of `hmac` of the run, for a source with a column under it
 * @param bronze the table of Bronze of the source
 * @param tables what is asked of the table of Bronze when a batch is planned: its last version
 * @param versions where the rows of each run of Bronze were committed
 */
final class BronzeAsSource(
    of: Source,
    key: Option[MaskKey],
    bronze: TableLocation,
    tables: DeltaTableTransactions,
    versions: BronzeVersions
) extends BoundSource(of) {
  import BronzeAsSource._

  require(of.targets.silver.nonEmpty, s"${of.id} has no table of Silver")
  require(
    !MaskKey.neededBy(of) || key.nonEmpty,
    s"${of.id} has a column under hmac, and its run was given no key"
  )

  private val sequence = TxnAppId.of(of.id, Layer.Silver)
  private val fingerprint: Option[String] = key.map(_.fingerprint)

  override def plan(context: PlanContext): Option[Json] = {
    val state = context.watermark.map { json =>
      SilverCursor
        .of(json)
        .fold(
          reason => throw new IllegalStateException(s"the state of $sequence $reason"),
          identity
        )
    }
    val head = tables.shapeOf(bronze).map(_.version)
    SilverPlan.next(state, head, fingerprint) match {
      case Right(next) => next.map(_.json)
      case Left(SilverPlan.Refused.KeyIsAnother(ofTheState, ofTheRun)) =>
        throw keyIsAnother(s"the state of $sequence", ofTheState, Some(ofTheRun), "planned, read")
      case Left(SilverPlan.Refused.BronzeIsBehind(cursor, last)) =>
        throw RunFailedException.permanent(
          s"Silver has the changes of ${of.id} up to the version $cursor of its table of " +
            s"Bronze, and the table at ${bronze.uri} is at the version $last: it is not the " +
            "table that Silver was made of, or it was taken back to a version of before. " +
            "Nothing was planned, read or written"
        )
    }
  }

  override def read(plan: Json, context: ReadContext): ReadResult = {
    val planned = planOf(plan)
    // A batch is run by the key that its plan has, or by none: its rows are masked here.
    if (planned.hmacKey != fingerprint)
      throw keyIsAnother(
        s"the plan of the batch of $sequence that is planned",
        planned.hmacKey.getOrElse("none"),
        fingerprint,
        "read"
      )
    planned match {
      case rebuild: SilverPlan.Rebuild =>
        val images = imagesAt(rebuild.to, context.spark)
        val schema = schemaOf(images)
        val byRun = versions.of(bronze, of.targets.bronze.table, of.id, rebuild.to)
        if (byRun.placed > 0)
          log.warn(
            s"${byRun.placed} batches of ${of.id} are in its table of Bronze at a version that " +
              "neither the log of the table nor their record has any more: their rows are " +
              "ordered where the number of each batch puts it in its sequence (ADR-0028 §3)"
          )
        val version = unused(VersionColumn, images.columns.toSeq)
        val changes = SilverChanges.of(
          versioned(images, byRun.versions, version),
          version,
          of.id,
          schema,
          key
        )
        ReadResult.Kept(
          rows = changes.changes,
          unparsed = Some(asRecords(changes.setApart)),
          counts = Some(() => counted(changes.counts))
        )
    }
  }

  /**
   * The columns that the table of Silver is partitioned by, as Silver names them, for the batch
   * of a plan: of the configuration of the source and of the table of Bronze at the version of
   * the plan, as its read has them (`SilverSchema`).
   *
   * @throws RunFailedException as `read`, for a table that the configuration does not make
   *   into Silver
   */
  def partitionBy(plan: Json, spark: SparkSession): Seq[String] =
    schemaOf(imagesAt(planOf(plan).to, spark)).partitionBy

  /** The table of Bronze as it was at a version: its rows are read when they are asked for. */
  private def imagesAt(version: Long, spark: SparkSession): DataFrame =
    spark.read.format("delta").option("versionAsOf", version).load(bronze.uri)

  private def schemaOf(images: DataFrame): SilverSchema =
    SilverSchema.of(of, images.schema).fold(reasons => throw unmade(reasons), identity)

  override def progress(plan: Json): Progress = {
    val planned = planOf(plan)
    val first = planned match {
      // A rebuild reads the table whole, as it is at its last version.
      case _: SilverPlan.Rebuild => 0L
    }
    Progress(
      watermark = Some(planned.cursor.json),
      files = None,
      inputs = Some(Json.obj("from" -> Json.fromLong(first), "to" -> Json.fromLong(planned.to)))
    )
  }

  /** A plan is the table up to a version: there is none after it within what it was told. */
  override def more(plan: Json): Option[Json] = None

  override def again(plan: Json): Json = plan

  /** A table of Bronze may have a version more by the time a batch of another run is run. */
  override def wholeWhenRead(plan: Json): Boolean = false

  override def failure(error: Throwable): Option[RunFailedException] = None

  /** Silver follows Bronze by its versions: a backfill of a source is into Bronze. */
  override def ranges: Option[RangePlanner] = None

  private def planOf(plan: Json): SilverPlan =
    SilverPlan
      .of(plan)
      .fold(
        reason => throw new IllegalStateException(s"the plan of a batch of $sequence $reason"),
        identity
      )

  /**
   * The images, each with the version of Bronze of its run in a column of its own, and with
   * nothing there where its run is not known.
   */
  private def versioned(images: DataFrame, byRun: Map[String, Long], version: String): DataFrame = {
    val run = unused(RunColumn, images.columns.toSeq :+ version)
    val known = images.sparkSession
      .createDataset(byRun.toSeq)(Encoders.tuple(Encoders.STRING, Encoders.scalaLong))
      .toDF(run, version)
    images
      .join(broadcast(known), images(quoted(EngineColumns.RunId)) === known(run), "left")
      .select(
        // Nothing, for a row of a run that neither the log nor the control plane knows.
        images.columns.toSeq.map(name => images(quoted(name))) :+
          known(version).cast(LongType).as(version): _*
      )
  }

  /**
   * What a quarantine is written from: the row of Bronze as text, as the engine writes a row
   * as text (`BronzeWriter.RescuedAsJson`), with its file, why, and the version that brought it.
   */
  private def asRecords(setApart: DataFrame): DataFrame =
    setApart.select(
      col(EngineColumns.SourceFile),
      col(EngineColumns.BronzeVersion),
      col(ReadResult.ErrorType),
      col(ReadResult.ErrorDetail),
      to_json(col(ReadResult.Record), BronzeWriter.RescuedAsJson).as(ReadResult.Record)
    )

  /** What the batch counted of itself: a pass over the rows of the source in Bronze. */
  private def counted(counts: DataFrame): ReadResult.Counted = {
    val row = counts.head()
    def of(name: String): Long = row.getAs[Long](name)
    val images = of(SilverChanges.Counts.Images)
    val failedCast = of(SilverChanges.Counts.FailedCast)
    val missingKey = of(SilverChanges.Counts.MissingKey)
    val changes = of(SilverChanges.Counts.Changes)
    val withNoVersion = of(SilverChanges.Counts.WithNoVersion)
    if (withNoVersion > 0)
      log.warn(
        s"$withNoVersion rows of ${source.id} in its table of Bronze were written by a run " +
          "that neither the log of the table nor the control plane knows: they are taken as " +
          s"of the version before any (${BronzeVersions.BeforeAny}), so every other image of " +
          "their key is after them (ADR-0028 §3)"
      )
    log.info(
      s"the batch of $sequence read $images rows of Bronze, which are $changes changes: " +
        s"$failedCast set apart for a value that is no value of its type, $missingKey for a " +
        s"key with nothing in it, ${of(SilverChanges.Counts.WithNoOrder)} taken with nothing " +
        s"in the watermark column, $withNoVersion with no version of Bronze that is known, " +
        s"and ${of(SilverChanges.Counts.ChosenFor)} keys whose last change has the order of " +
        "another"
    )
    ReadResult.Counted(read = images, rows = changes, unparsed = failedCast + missingKey)
  }

  private def unmade(reasons: Vector[String]): RunFailedException =
    RunFailedException.permanent(
      s"Silver is not made of what Bronze has of ${of.id}, at ${bronze.uri}, as the " +
        s"configuration of the source says: ${reasons.mkString("; ")}. Nothing was read or " +
        "written, and the batch stays planned"
    )

  /**
   * The refusal of a run that would mask with a key that is not the one that masked the rows
   * (ADR-0028 §13). The fingerprints say which is which, and nothing of either key.
   *
   * @param where what has the fingerprint of the key that masked them
   * @param done what the run did not do
   */
  private def keyIsAnother(
      where: String,
      had: String,
      has: Option[String],
      done: String
  ): RunFailedException =
    RunFailedException.permanent(
      s"the key of hmac of this run (masks.hmac_key of the profile) is not the one that " +
        s"masked the rows that Silver has of ${of.id}: " +
        has.fold("the run has no key")(mine => s"its fingerprint starts with ${shown(mine)}") +
        s", and $where has ${shown(had)}. With another key every value would have another " +
        s"text, and what joins would no longer join. Nothing was $done or written. Give the " +
        "profile the key that it had, and run again: it is the one way on"
    )
}

object BronzeAsSource {

  private val log = LoggerFactory.getLogger(classOf[BronzeAsSource])

  /** The columns that a read adds to the rows of Bronze, under names that the table has not. */
  private val VersionColumn = "__version_of_bronze"
  private val RunColumn = "__run_of_bronze"

  /** How much of a fingerprint a message has: enough to tell two apart. */
  private val Shown = 12

  private def shown(fingerprint: String): String = fingerprint.take(Shown)

  /** `name`, or it with what makes it the name of none of `columns`, case aside. */
  private def unused(name: String, columns: Seq[String]): String = {
    val taken = columns.map(_.toLowerCase(Locale.ROOT)).toSet
    Iterator.iterate(name)(_ + "_").find(candidate => !taken(candidate)).get
  }

  private def quoted(name: String): String = s"`${name.replace("`", "``")}`"
}
