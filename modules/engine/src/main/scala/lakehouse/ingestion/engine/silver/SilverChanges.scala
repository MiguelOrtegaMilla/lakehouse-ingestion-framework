package lakehouse.ingestion.engine.silver

import java.sql.Timestamp
import java.time.{Instant, ZoneId, ZoneOffset}
import java.util.Locale

import scala.util.Try

import lakehouse.ingestion.core.config.{ColumnSpec, EngineColumns, SourceId}
import lakehouse.ingestion.core.control.Quarantine
import lakehouse.ingestion.engine.connector.ReadResult
import lakehouse.ingestion.engine.failure.RunFailedException
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}

/**
 * What a batch of Silver applies to its table, made of rows of Bronze with no I/O (ADR-0028 §3,
 * §10, §11): nothing is read here and nothing written, and nothing runs until what is given
 * back is asked for its rows.
 *
 * @param changes one change for each key: the columns that Silver takes, with their names,
 *   their types and their masks, and `_source_id`, `_source_order`, `_bronze_version` and
 *   `_is_deleted`. What the batch that writes it adds is its own (`_run_id`, `_batch_seq`,
 *   `_deleted_at`)
 * @param setApart the rows of Bronze that Silver cannot take, as the quarantine of a batch is
 *   given them (`QuarantineWriter`): why (`ReadResult.ErrorType`, one of
 *   `Quarantine.ErrorType.OfSilver`), which columns and as what, with no value
 *   (`ReadResult.ErrorDetail`), the file of the row, and the row of Bronze whole, as a struct
 *   (`ReadResult.Record`), with the version of Bronze that brought it (`_bronze_version`)
 * @param counts one row, of what a run says of its batch (`SilverChanges.Counts`)
 * @param countsWithTheOldest one row: `counts`, and with them the oldest of the changes
 *   (`SilverChanges.Oldest`), of the same pass over the rows. It is what a batch that merges
 *   its changes asks for in place of `counts`, so that what bounds its read of the table costs
 *   it no pass of its own
 */
final case class SilverChanges(
    changes: DataFrame,
    setApart: DataFrame,
    counts: DataFrame,
    countsWithTheOldest: DataFrame
)

object SilverChanges {

  /** The columns of `counts`, each a whole number. */
  object Counts {

    /** The rows of Bronze of the source that the batch was given. */
    val Images = "images"

    /** Those set apart for a value that is no value of its type. */
    val FailedCast = "failed_cast"

    /** Those set apart for a key with nothing in it. */
    val MissingKey = "missing_key"

    /**
     * Those taken with nothing in the watermark column, each the oldest of its key (ADR-0028
     * §3); none for a source that has no such column.
     */
    val WithNoOrder = "with_no_order"

    /**
     * The rows of the source that were given with no version of Bronze: those of a run that
     * whoever read them found nowhere. Each is taken as of the version before any
     * (`BronzeVersions.BeforeAny`), so that every other image of its key is after it; a row
     * that is set apart is counted too.
     */
    val WithNoVersion = "with_no_version"

    /** The changes: the keys of the batch. */
    val Changes = "changes"

    /**
     * The keys whose last change has the order of another change of the key: one was taken,
     * the same at every run, and nothing says that it is the one that the source has.
     */
    val ChosenFor = "chosen_for"

    /**
     * The changes that are deletes because the last snapshot of a full load does not have their
     * key (ADR-0028 §8); none, where the batch was given no snapshot.
     */
    val NotInTheSnapshot = "not_in_the_snapshot"
  }

  /**
   * The oldest of the changes of a batch, by what a change is after the row of its key by
   * (ADR-0028 §4): the order of the source, where one that has none is before any that has one,
   * and the version of Bronze between two of none. A row of the table that is before both is
   * one that every change of the batch is after.
   *
   * @param order the least order of the source among the changes that have one; none, where no
   *   change has one, as in a batch of a full load
   * @param versionWithNoOrder the least version of Bronze among the changes that have no order;
   *   none, where every change has one
   */
  final case class Oldest(order: Option[Instant], versionWithNoOrder: Option[Long])

  object Oldest {

    /** The columns of `countsWithTheOldest` that say it: a moment, and a whole number. */
    val Order = "oldest_order"
    val VersionWithNoOrder = "oldest_version_with_no_order"

    /** Of the row of `countsWithTheOldest`. */
    def of(row: Row): Oldest =
      Oldest(
        Option(row.getAs[Timestamp](Order)).map(_.toInstant),
        Option(row.getAs[java.lang.Long](VersionWithNoOrder)).map(_.longValue)
      )
  }

  /**
   * A snapshot of a full load in Bronze: a batch of its source, which is the whole of it.
   *
   * @param batch its number in the sequence of its source in Bronze, which its rows say
   *   (`_batch_seq`): it may have none, a snapshot of a source with no row
   * @param version the version of Bronze at which it was committed
   */
  final case class Snapshot(batch: Long, version: Long)

  /**
   * The snapshots of a full load among what a batch reads (ADR-0028 §8), by their numbers. The
   * last says which keys are deletes: those that it does not have. Each delete is as of the first
   * snapshot that does not have its key, after the last that had it: when the source was seen
   * without it, whichever batches read the snapshots, so that a rebuild leaves what the ranges
   * left (§9).
   *
   * @param batches at least one, in the order of their numbers, which is that of their versions
   */
  final case class Snapshots(batches: Vector[Snapshot]) {
    require(batches.nonEmpty, "a batch with snapshots has one at least")
    require(
      batches.map(_.batch) == batches.map(_.batch).sorted.distinct,
      "snapshots are given in the order of their numbers, once each"
    )

    def first: Snapshot = batches.head

    def last: Snapshot = batches.last

    /**
     * The version as of which a key is deleted that a snapshot of `seen` had last: that of the
     * first snapshot after it, and that of the first of all where `seen` is nothing, before them.
     */
    def goneAfter(seen: Column): Column =
      coalesce(
        array_min(
          transform(
            filter(
              typedLit(batches.map(one => (one.batch, one.version))),
              one => seen.isNull || one.getField("_1") > seen
            ),
            _.getField("_2")
          )
        ),
        lit(last.version)
      )
  }

  object Snapshots {

    /** The snapshots, in the order of their numbers; none, for no snapshot. */
    def of(batches: Seq[Snapshot]): Option[Snapshots] =
      Option.when(batches.nonEmpty)(Snapshots(batches.distinctBy(_.batch).sortBy(_.batch).toVector))
  }

  /**
   * The columns that `seenOf` gives besides the keys, under names of the engine's own.
   */
  object Seen {

    /** Whether the last snapshot has the key. */
    val InTheLast = "__in_the_last_snapshot"

    /** The version as of which the key is deleted, where the last snapshot does not have it. */
    val GoneAt = "__gone_at"
  }

  // What a session is to say for a text to be the moment that these functions make of it.
  private val SessionTimeZone = "spark.sql.session.timeZone"
  private val TimeParserPolicy = "spark.sql.legacy.timeParserPolicy"
  private val DefaultTimestamp = "spark.sql.timestampType"

  /**
   * The order of the operations is part of what they give:
   *
   *  1. '''The rows of the source''', by `_source_id`: a table of Bronze may hold several.
   *  1. '''Types.''' Every column that declares one is given it (`SilverCast`), and the order
   *     and the mark of a delete are read, from the value as Bronze has it.
   *  1. '''The rows that cannot be taken are set apart''': one with a value that is no value of
   *     its type (`failed_cast`, which says every such column), and then one with nothing in a
   *     column of its key (`missing_key`). They are no change of their key, and the last change
   *     of a key is looked for among the rest.
   *  1. '''The order and the kind of a change''', before any mask: the order of the source is
   *     the moment that its watermark column says, and none where it says nothing, which is
   *     before any (ADR-0028 §3); a delete is a row that the column of its source marks.
   *  1. '''One change for each key''': the last, by the order of the source and then by the
   *     version of Bronze, where a row that was given none is before any, and is written as of
   *     the version before any. Among changes of one order, one is taken, the same at every
   *     run: by the file of its row and then by the row itself, as text.
   *  1. '''A key that the last snapshot does not have is a delete''', where the batch is given
   *     snapshots (ADR-0028 §8): its change is its last image, marked, as of the first snapshot
   *     after the last that had the key (`Snapshots.goneAfter`). A snapshot has a key where it
   *     has a row of it that can be told by its key, whether the row is taken or set apart for
   *     a value of another column: the source has the key, and a row that Silver cannot take is
   *     no delete of it.
   *  1. '''Masks''', on the typed value: `hmac` of its text, so that a value has one text
   *     whatever its source wrote it as; `redact` leaves nothing, of the type of the column.
   *  1. '''Names''', by `SilverName`.
   *
   * @param images rows of the table of Bronze, with every column of it, and one column more
   * @param version the name of that column: the version of Bronze at which each row was
   *   committed, as whoever read the rows found it, and nothing for a row that it found none
   *   for (`Counts.WithNoVersion`). It is no part of the row of Bronze
   * @param key the key of `hmac`, for a source with a column under it
   * @param snapshots the snapshots of a full load that `images` are of, where they are
   * @throws lakehouse.ingestion.engine.failure.RunFailedException permanent, where the session
   *   of `images` would read a text otherwise than this is tested to
   */
  def of(
      images: DataFrame,
      version: String,
      source: SourceId,
      schema: SilverSchema,
      key: Option[MaskKey],
      snapshots: Option[Snapshots] = None
  ): SilverChanges = {
    from(pass(images, version, source, schema, key, snapshots), source)
  }

  /**
   * What a batch makes of its rows of Bronze, in one pass over them (`inOnePass`): what its
   * changes, the rows that it sets apart and its counts are of (`from`), and the keys that its
   * snapshots have (`seenOf`). It is what a batch stages, so that whichever run finishes the
   * batch goes by the same rows (`SilverStaging`). Nothing is read until it is asked for its
   * rows.
   *
   * @throws lakehouse.ingestion.engine.failure.RunFailedException as `of`
   */
  def pass(
      images: DataFrame,
      version: String,
      source: SourceId,
      schema: SilverSchema,
      key: Option[MaskKey],
      snapshots: Option[Snapshots] = None
  ): DataFrame = {
    checked(images, source, schema, key)
    inOnePass(images, version, source, schema, key, snapshots)
  }

  /**
   * The changes of a batch, the rows that it sets apart and its counts, of what a pass made of
   * its rows (`pass`): as it made them, or as they were staged. It goes by the rows alone, and
   * asks nothing of the configuration of the source or of the table of Bronze as they are now: a
   * batch that is finished with the rows that a run before staged has the columns that they
   * have.
   *
   * @param made what `pass` gave, or the same rows read from where they were staged
   */
  def from(made: DataFrame, source: SourceId): SilverChanges = {
    val ofThePass: String => Column = field => col(s"$Pass.$field")
    val apart = ofThePass("apart")
    // The columns of Silver are those before what a change says of itself.
    val ofSilver = made.columns.toSeq.takeWhile(_ != EngineColumns.SourceOrder)

    val changes = made
      .where(!apart)
      .select(
        ofSilver.map(named) ++ Seq(
          lit(source.value).as(EngineColumns.SourceId),
          col(EngineColumns.SourceOrder),
          col(EngineColumns.BronzeVersion),
          coalesce(col(EngineColumns.IsDeleted), lit(false)).as(EngineColumns.IsDeleted)
        ): _*
      )

    val setApart = made
      .where(apart)
      .select(
        ofThePass("file").as(EngineColumns.SourceFile),
        col(EngineColumns.BronzeVersion),
        ofThePass("error").as(ReadResult.ErrorType),
        ofThePass("detail").as(ReadResult.ErrorDetail),
        ofThePass("row").as(ReadResult.Record)
      )

    def howMany(condition: Column): Column = count(when(condition, lit(1)))
    def all(field: String): Column = coalesce(sum(ofThePass(field)), lit(0L))
    val counts = Seq(
      (all("images") + howMany(apart)).as(Counts.Images),
      howMany(ofThePass("error") === Quarantine.ErrorType.FailedCast).as(Counts.FailedCast),
      howMany(ofThePass("error") === Quarantine.ErrorType.MissingKey).as(Counts.MissingKey),
      all("with_no_version").as(Counts.WithNoVersion),
      all("with_no_order").as(Counts.WithNoOrder),
      howMany(!apart).as(Counts.Changes),
      howMany(ofThePass("chosen")).as(Counts.ChosenFor),
      howMany(ofThePass("absent")).as(Counts.NotInTheSnapshot)
    )
    // Of the changes alone, as they are given to be written: a row that is set apart is none.
    val order = col(EngineColumns.SourceOrder)
    val oldest = Seq(
      min(when(!apart, order)).as(Oldest.Order),
      min(when(!apart && order.isNull, col(EngineColumns.BronzeVersion)))
        .as(Oldest.VersionWithNoOrder)
    )

    SilverChanges(
      changes,
      setApart,
      made.agg(counts.head, counts.tail: _*),
      made.agg(counts.head, counts.tail ++ oldest: _*)
    )
  }

  /**
   * The column of what the pass makes that says of each row what is not of Silver, under a name
   * that no column of Silver has: no name of Silver has two underscores together (`SilverName`).
   */
  private val Pass = "__of_the_pass"

  /**
   * What a batch makes of its rows of Bronze, in one pass over them: one row for each key, its
   * last, as Silver has it; and every row that is set apart, with its key where it has one. The
   * rows are sent once to where the rows of their key are, by the columns of the key, typed, and
   * nothing is made of them twice:
   *
   *  - '''before they are sent''', each row has what the pass goes by: its key, its order, the
   *    mark of a delete, and why it is set apart, if it is. Its other values are typed after,
   *    and only those of the row that is kept: a row is sent as Bronze has it, once;
   *  - '''the last rows of a key''' are found by the order of the source and the version of
   *    Bronze, among those that are taken; and the row as text, which tells two of one order
   *    apart, is made of those alone, and not of every row. The one that is kept is the one
   *    that the whole order would put first (`of`), since the whole order is this one and then
   *    that one;
   *  - '''each row that is kept says what the count needs of the rows of its key that are not''':
   *    how many they were, how many had no order or no version, whether another was of its
   *    order, and what the snapshots say of the key. A row that is set apart says its own.
   *
   * @return the columns of a change (`SilverChanges.changes`, but its source), with nothing in
   *   those of a row that is set apart but its key, and `Pass`
   */
  private def inOnePass(
      images: DataFrame,
      version: String,
      source: SourceId,
      schema: SilverSchema,
      key: Option[MaskKey],
      snapshots: Option[Snapshots]
  ): DataFrame = {
    val keys = schema.keys.map { key =>
      schema.columns.find(_.bronze == key).getOrElse {
        throw new IllegalArgumentException(s"the key $key is none of the columns that Silver takes")
      }
    }
    def typed(read: SilverSchema.Read): Column = read.cast.of(named(read.column))
    val failures = schema.reads.flatMap { read =>
      read.declared.map { declared =>
        when(
          SilverCast.failed(named(read.column), typed(read)),
          lit(s"${read.column} as $declared")
        )
      }
    }
    val missing = schema.keys.map(key => when(named(key).isNull, lit(key)))
    // A value that is no value of its type is said before a key with nothing in it.
    val failed = concat_ws("; ", failures: _*)
    val lacking = concat_ws(", ", missing: _*)
    val deleted = schema.deleted.fold(lit(false)) { read =>
      read.to match {
        case BooleanType => coalesce(typed(read), lit(false))
        case _ => typed(read).isNotNull
      }
    }

    // Nothing of Bronze is a column from here on, so no name of a source meets one of these.
    val ofTheSource = images
      .where(col(EngineColumns.SourceId) === source.value)
      .select(
        Seq(
          struct(images.columns.toSeq.filterNot(_ == version).map(named): _*).as("row"),
          named(version).cast(LongType).as("version"),
          schema.order.fold(lit(null).cast(TimestampType))(typed).as("order"),
          deleted.as("deleted"),
          (failed =!= "" || lacking =!= "").as("apart"),
          when(failed =!= "", lit(Quarantine.ErrorType.FailedCast))
            .when(lacking =!= "", lit(Quarantine.ErrorType.MissingKey))
            .as("error"),
          when(failed =!= "", failed).when(lacking =!= "", lacking).as("detail")
        ) ++ keys.zipWithIndex.map { case (column, index) => typed(column.read).as(s"k$index") }: _*
      )

    // By columns, and not by what makes them: Spark sends the rows once for every step below.
    val ofTheKey = Window.partitionBy(keys.indices.map(index => col(s"k$index")): _*)
    val taken = !col("apart")
    def ofTheTaken(condition: Column): Column =
      count(when(taken && condition, lit(1))).over(ofTheKey)
    // The rows that are taken first, and among them the last: by the order of the source, and
    // then by the version of Bronze, where a row with none is before any.
    val lastFirst = ofTheKey.orderBy(
      col("apart").asc,
      col("order").desc_nulls_last,
      col("version").desc_nulls_last
    )
    // Among those of one order, by the file and then by the row as text: two rows that this
    // does not tell apart are the same row.
    val oneOfThem = ofTheKey.orderBy(
      col("apart").asc,
      inRow(EngineColumns.SourceFile, images).desc_nulls_last,
      to_json(col("row")).desc
    )
    val kept = ofTheSource
      // The last snapshot that has the key, by any row of it that has one, taken or set apart.
      .withColumn(
        "seen",
        snapshots.fold(lit(null).cast(LongType)) { _ =>
          max(inRow(EngineColumns.BatchSeq)).over(ofTheKey)
        }
      )
      .withColumn("images", ofTheTaken(lit(true)))
      .withColumn(
        "with_no_order",
        if (schema.order.isEmpty) lit(0L) else ofTheTaken(col("order").isNull)
      )
      .withColumn("with_no_version", ofTheTaken(col("version").isNull))
      .withColumn("rank", rank().over(lastFirst))
      .where(col("apart") || col("rank") === 1)
      // Those that are left of a key are its last, of one order and one version.
      .withColumn("of_one_order", ofTheTaken(lit(true)))
      .withColumn("place", row_number().over(oneOfThem))
      .where(col("apart") || col("place") === 1)
      .withColumn(
        "absent",
        snapshots.fold(lit(false))(all => !(col("seen") <=> lit(all.last.batch)))
      )

    val silver = inSilver(key)
    def ofSilver(column: SilverSchema.Column): Column = {
      val ofTheKey = keys.indexOf(column)
      if (ofTheKey >= 0) silver(column, col(s"k$ofTheKey"))
      else
        when(taken, silver(column, column.read.cast.of(inRow(column.read.column)))).as(column.name)
    }
    kept.select(
      schema.columns.map(ofSilver) ++ Seq(
        when(taken, col("order")).as(EngineColumns.SourceOrder),
        snapshots
          .fold(written("version")) { all =>
            when(taken && col("absent"), all.goneAfter(col("seen"))).otherwise(written("version"))
          }
          .as(EngineColumns.BronzeVersion),
        when(taken, col("deleted") || col("absent")).as(EngineColumns.IsDeleted),
        struct(
          col("apart").as("apart"),
          col("error").as("error"),
          col("detail").as("detail"),
          when(col("apart"), inRow(EngineColumns.SourceFile, images)).as("file"),
          when(col("apart"), col("row")).as("row"),
          when(taken, col("images")).as("images"),
          when(taken, col("with_no_order")).as("with_no_order"),
          when(taken, col("with_no_version"))
            .otherwise(when(col("version").isNull, lit(1L)).otherwise(lit(0L)))
            .as("with_no_version"),
          (taken && col("of_one_order") > 1).as("chosen"),
          (taken && col("absent")).as("absent"),
          col("seen").as("seen")
        ).as(Pass)
      ): _*
    )
  }

  /**
   * The keys that the rows of a batch have, as Silver has them, of what a pass made of the rows
   * (`pass`): each with whether the last of `snapshots` has it (`Seen.InTheLast`) and, where it
   * does not, the version as of which it is deleted (`Seen.GoneAt`), as `of` says both. A row has
   * a key where its key can be typed and has something in each column, whether Silver takes the
   * row or sets it apart for a value of another column (ADR-0028 §8): a row that is set apart
   * keeps its key through the pass. Nothing is read until what is given back is asked for its
   * rows.
   *
   * @param made what `pass` gave of rows of `snapshots`, or the same rows as they were staged
   * @param keys the columns of the key of the source, as Silver names them
   */
  def seenOf(made: DataFrame, keys: Seq[String], snapshots: Snapshots): DataFrame = {
    val ofTheKey = keys.map(named)
    // Under a name that no column of Silver has.
    val seen = col("__seen")
    made
      .where(ofTheKey.map(_.isNotNull).reduce(_ && _))
      .select(ofTheKey :+ col(s"$Pass.seen").as("__seen"): _*)
      .distinct()
      .select(
        ofTheKey ++ Seq(
          (seen === lit(snapshots.last.batch)).as(Seen.InTheLast),
          when(seen =!= lit(snapshots.last.batch), snapshots.goneAfter(seen)).as(Seen.GoneAt)
        ): _*
      )
  }

  /**
   * The keys that a source has, as Silver has those of its rows (ADR-0028 §8): each column of the
   * key first as Bronze has it, with the type of its column there, and then typed, masked and
   * named as `of` makes that of a row of Bronze, so that a key of the source and the key of the
   * row of Silver that came of it are one value. With them, whether a row has a key that tells
   * a row of Silver (`Told`): one with nothing in a column of it, or with a value that cannot be
   * typed, is the key of no row there, since Silver sets such a row apart. Nothing is read until
   * what is given back is asked for its rows.
   *
   * @param keys one row for each row of the source, with the columns of its key, each under its
   *   name in Bronze, case aside (`KeyReader`)
   * @param bronze the columns of the table of Bronze of the source
   * @throws lakehouse.ingestion.engine.failure.RunFailedException as `of`
   * @throws IllegalArgumentException for rows that lack a column of the key
   */
  def keysOf(
      keys: DataFrame,
      source: SourceId,
      schema: SilverSchema,
      bronze: StructType,
      key: Option[MaskKey]
  ): DataFrame = {
    checked(keys, source, schema, key)
    val columns = schema.keys.map(key => schema.columns.find(_.bronze == key).get)
    val silver = inSilver(key)
    val typed = columns.indices.map(index => s"k$index")
    def asBronzeHas(column: SilverSchema.Column): Column = {
      val read = keys.columns.find(caseAside(_) == caseAside(column.bronze)).getOrElse {
        throw new IllegalArgumentException(
          s"the keys of $source have no column ${column.bronze}, of its key"
        )
      }
      // As the write of Bronze holds a value to its column, before Silver types it: a column
      // that Bronze has widened, or has under another type, is compared as Bronze has it.
      val ofBronze = bronze.find(field => caseAside(field.name) == caseAside(column.bronze))
      ofBronze.fold(named(read))(field => named(read).try_cast(field.dataType))
    }
    keys
      .select(columns.zipWithIndex.map { case (column, index) =>
        column.read.cast.of(asBronzeHas(column)).as(typed(index))
      }: _*)
      .select(
        columns.zipWithIndex.map { case (column, index) =>
          silver(column, col(typed(index)))
        } :+ typed.map(col(_).isNotNull).reduce(_ && _).as(Told): _*
      )
  }

  /** The column of `keysOf` that says whether a row has a key that tells a row of Silver. */
  val Told = "__told_by_its_key"

  private def caseAside(name: String): String = name.toLowerCase(Locale.ROOT)

  /** What every function of the changes asks before it makes anything. */
  private def checked(
      images: DataFrame,
      source: SourceId,
      schema: SilverSchema,
      key: Option[MaskKey]
  ): Unit = {
    inItsSession(images.sparkSession)
    val masked = schema.columns.filter(_.mask.contains(ColumnSpec.Mask.Hmac))
    require(
      masked.isEmpty || key.nonEmpty,
      s"$source has columns under hmac (${masked.map(_.bronze).mkString(", ")}) and was given no key"
    )
  }

  /** A typed value of a column as Silver has it: masked, and under its name. */
  private def inSilver(key: Option[MaskKey]): (SilverSchema.Column, Column) => Column = {
    val token = key.map { key =>
      udf((text: String) => if (text == null) null else key.token(text)).withName("hmac")
    }
    (column, value) =>
      (column.mask match {
        case Some(ColumnSpec.Mask.Hmac) => token.get.apply(SilverCast.asText(value))
        case Some(ColumnSpec.Mask.Redact) => lit(null).cast(column.read.to)
        case None => value
      }).as(column.name)
  }

  /** A version as a row is written with it: that before any, for a row that has none. */
  private def written(version: String): Column =
    coalesce(col(version), lit(BronzeVersions.BeforeAny))

  /** A column by its name, whatever the name has in it: a dot is of the name. */
  private def named(name: String): Column = col(quoted(name))

  /** A column of the row of Bronze, once the row is a struct. */
  private def inRow(name: String): Column = col(s"row.${quoted(name)}")

  private def inRow(name: String, images: DataFrame): Column =
    if (images.columns.contains(name)) inRow(name) else lit(null).cast(StringType)

  private def quoted(name: String): String = s"`${name.replace("`", "``")}`"

  /**
   * A text is a moment by the zone and the parser of its session, and these functions are
   * tested with those that the engine gives a run: UTC, the parser of Spark 3 and later, and a
   * timestamp that is a moment (`SparkSilverTypesContractSpec`). `spark.sql.ansi.enabled`
   * changes nothing here, and is not asked for.
   */
  private def inItsSession(spark: SparkSession): Unit = {
    def said(key: String): String = spark.conf.get(key)
    val zone = said(SessionTimeZone)
    val elsewhere = Seq(
      Option.when(
        !Try(ZoneId.of(zone, ZoneId.SHORT_IDS)).toOption
          .exists(_.getRules == ZoneOffset.UTC.getRules)
      )(s"$SessionTimeZone is $zone, and a moment written with no zone is read as of UTC"),
      Option.when(said(TimeParserPolicy).toUpperCase(Locale.ROOT) != "CORRECTED")(
        s"$TimeParserPolicy is ${said(TimeParserPolicy)}, and a format is read as CORRECTED " +
          "reads it"
      ),
      Option.when(said(DefaultTimestamp).toUpperCase(Locale.ROOT) != "TIMESTAMP_LTZ")(
        s"$DefaultTimestamp is ${said(DefaultTimestamp)}, and a timestamp of Silver is a moment " +
          "(TIMESTAMP_LTZ)"
      )
    ).flatten
    if (elsewhere.nonEmpty)
      throw RunFailedException.permanent(
        s"The session of Spark is not one that Silver types a value in: ${elsewhere.mkString("; ")}. " +
          "Nothing was read. Leave these settings to the engine"
      )
  }
}
