package lakehouse.ingestion.engine.silver

import java.io.FileNotFoundException

import scala.annotation.tailrec

import lakehouse.ingestion.core.config.{EngineColumns, SourceId, TableLocation}
import lakehouse.ingestion.engine.delta.TableShape
import lakehouse.ingestion.engine.silver.SilverPlan.Unreadable
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.{DeltaLog, Snapshot, VersionNotFoundException}
import org.apache.spark.sql.catalyst.expressions.{EqualTo, Literal}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, Metadata, RemoveFile}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * The ranges of versions of a table of Bronze as change data (ADR-0028 §2): whether one can be
 * read so, and its read; and how many rows of a source a range has, and the table whole at a
 * version, as its log says before any is read.
 *
 * '''A range is read as Delta reads it''' (`DeltaChangeDataContractSpec`,
 * `DeltaSchemaContractSpec`): every version with the schema of the table as it is when the read
 * is made, from the snapshot of its first version and the commits after it up to its last. Delta
 * refuses the whole range where change data is not on in that snapshot or in a commit of the
 * range that changes the metadata, where one of them has a column of another type than the table
 * has as it is read, and where the log no longer keeps one of its commits. What is told here is
 * told of the same snapshot and the same commits, before the read, so that the plan of a batch
 * is a rebuild that says why where Delta would refuse its range (`BronzeRangesSpec` holds the
 * two to each other).
 *
 * '''What is used of Delta that is not its API''', as for `BronzeVersions`: `DeltaLog.getChanges`,
 * the commits of a log from a version on, from the first that the log keeps; and
 * `DeltaLog.getSnapshotAt`, the table as it was at a version, which is what Delta reads the
 * first version of a range by; and `DeltaHistoryManager.checkVersionExists`, whether the log can
 * still make a version, which is what Delta asks before it reads one. And for how long a table
 * keeps the files of a version, which Delta asks of a version that it reads, after its log: the
 * time of a version (`Snapshot.timestamp`), the retention that the table says
 * (`DeltaLog.tombstoneRetentionMillis`), the clock of the log, and the setting under which Delta
 * holds a read to it (`DeltaSQLConf.ENFORCE_TIME_TRAVEL_WITHIN_DELETED_FILE_RETENTION_DURATION`). For the rows that are counted: the actions of a commit, with
 * what a file says of its records (`AddFile.numLogicalRecords`, of its statistics, less the rows
 * that a deletion vector marks), and the files that a filter does not leave out of a snapshot
 * (`Snapshot.filesForScan`), which is how Delta itself skips the files of a read. `BronzeRangesSpec`
 * holds each count to what a read of the same rows has, on tables written as the engine writes
 * them, compacted, deleted from by an operator, with deletion vectors, and with no statistics.
 *
 * @param spark the session of the run, whose configuration names the LogStore
 */
final class BronzeRanges(spark: SparkSession) {
  import BronzeRanges._

  /**
   * Why the versions of a table after `from`, up to `to`, cannot be read as change data; none,
   * where they can.
   *
   * @param latest the table as a read of it now reads every version of the range: its schema,
   *   and what it says of change data
   */
  def unreadable(
      table: TableLocation,
      from: Long,
      to: Long,
      latest: TableShape
  ): Option[Unreadable] = ranged(table, from, to, latest, counted = None).unreadable

  /**
   * What the versions of a table after `from`, up to `to`, are to a batch that would read them:
   * why they cannot be read as change data, as `unreadable` says it, and how many rows of
   * `source` their change data has, where the log says so. Both of one pass over the commits
   * of the range, which reads no file of rows.
   *
   * The rows are counted of what each commit says of its files (`rowsOf`), so the count is of
   * a range of appends of the engine alone, which is what a table of Bronze is made of. It is
   * what says how a batch keeps its rows while it is written, and nothing of what the batch
   * reads: a range that is not counted is read as any other.
   */
  def read(
      table: TableLocation,
      source: SourceId,
      from: Long,
      to: Long,
      latest: TableShape
  ): Read = ranged(table, from, to, latest, counted = Some(source))

  private def ranged(
      table: TableLocation,
      from: Long,
      to: Long,
      latest: TableShape,
      counted: Option[SourceId]
  ): Read =
    if (TableShape.changeDataColumnsIn(latest.schema).nonEmpty) Read.not(Unreadable.NamedColumn)
    else if (latest.changeData == TableShape.Setting.Off) Read.not(Unreadable.ChangeDataOff)
    else {
      val log = DeltaLog.forTable(spark, new Path(table.uri))
      try
        walked(log, from + 1, to, counted).fold(Read.not(Unreadable.LogCleaned)) {
          case (within, rows) =>
            val first = log.getSnapshotAt(from + 1)
            val all = first.metadata +: within
            if (!keepsFilesOf(log, first)) Read.not(Unreadable.BeyondRetention)
            else if (all.exists(m => !keepsChangeData(m))) Read.not(Unreadable.ChangeDataNotOn)
            else if (all.exists(m => typesDiffer(m.schema, latest.schema)))
              Read.not(Unreadable.TypeChanged)
            else Read(None, rows)
        }
      catch {
        case _: FileNotFoundException => Read.not(Unreadable.LogCleaned)
      }
    }

  /**
   * How many rows a read of the whole table at the version `to` has of `source`, at the most:
   * those of the files that the table has at that version, but for the files whose statistics
   * say that they have no row of the source (the least and the greatest value of the column
   * of the source of a row, or the value of the partition, where the table is partitioned by
   * it). A file with rows of several sources is counted whole, and so is one that keeps no
   * statistics of that column, as Delta keeps them of the first columns of a table alone: the
   * count is then more than the rows, and never less.
   *
   * It runs a query over the files of the table, as Delta has them at that version, and reads
   * no file of rows.
   *
   * @return why they are not counted, for a table where a file does not say how many it has
   */
  def rowsAt(table: TableLocation, source: SourceId, to: Long): Either[String, Long] = {
    val snapshot = DeltaLog.forTable(spark, new Path(table.uri)).getSnapshotAt(to)
    DataTypeUtils
      .toAttributes(snapshot.metadata.schema)
      .find(_.name == EngineColumns.SourceId)
      .toRight(s"the table has no column ${EngineColumns.SourceId}")
      .flatMap { ofARow =>
        // With the number of records of each file, which Delta leaves out unless it is asked.
        val files = snapshot
          .filesForScan(Seq(EqualTo(ofARow, Literal(source.value))), keepNumRecords = true)
          .files
        recordsOf(files).left.map(why => s"the version $to $why")
      }
  }

  /**
   * Whether Delta reads a table at a version, for what the table keeps of the files of its
   * versions: as change data from it, and as the table at it (`versionAsOf`). Delta refuses a
   * version that is not the last of the table where it is older than the table keeps the files
   * of a version for, as the table says it now (`delta.deletedFileRetentionDuration`, seven days
   * by default), whether a `VACUUM` took them or not, and wherever its session says so, as it
   * does by default (`DeltaVacuumContractSpec`). It is told here as Delta tells it as it reads
   * the version (`SnapshotManagement`), and before: of the time of the version, which is that
   * of the file of its commit, and the clock of the log, which reads no file of rows.
   *
   * @param version a version of the table, which its log has
   */
  def keepsFilesOf(table: TableLocation, version: Long): Boolean = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    keepsFilesOf(log, log.getSnapshotAt(version))
  }

  private def keepsFilesOf(log: DeltaLog, at: Snapshot): Boolean = {
    lazy val latest = log.update()
    !spark.sessionState.conf.getConf(RetentionHeld) || at.version == latest.version ||
    at.timestamp >= log.clock.getTimeMillis() - DeltaLog.tombstoneRetentionMillis(latest.metadata)
  }

  /**
   * Whether the log of a table can still make the table as it was at a version: whether it keeps
   * a checkpoint at the version or before it, and every commit from there up to it. Delta reads
   * a version so (`versionAsOf`), and refuses one that it cannot make, once the log is cleaned up
   * after `delta.logRetentionDuration` (`VersionNotFoundException`, which is what this asks).
   */
  def makes(table: TableLocation, version: Long): Boolean =
    try {
      DeltaLog.forTable(spark, new Path(table.uri)).history.checkVersionExists(version, None)
      true
    } catch {
      case _: VersionNotFoundException => false
    }

  /**
   * The changes of the versions of a table after `from`, up to `to`: every row that a commit of
   * the range changed, under the columns of the table as it is now, with the kind of its change
   * and the version of its commit (`TableShape.ChangeDataColumns`).
   */
  def changesOf(table: TableLocation, from: Long, to: Long): DataFrame =
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", from + 1)
      .option("endingVersion", to)
      .load(table.uri)
}

object BronzeRanges {

  /**
   * What a range of versions is to a batch that would read it.
   *
   * @param unreadable why it cannot be read as change data; none, where it can
   * @param rows how many rows of the source its change data has; or why they are not counted,
   *   as for a range that is not read as change data, and for one that was not asked
   */
  final case class Read(unreadable: Option[Unreadable], rows: Either[String, Long])

  object Read {
    def not(why: Unreadable): Read = Read(Some(why), Left("it is not read as change data"))
  }

  /**
   * The metadata of the commits from `first` to `last` that change it, in their order, and how
   * many rows of `counted` their change data has, or why that is not known (`rowsOf`); none,
   * where the log does not keep each of them.
   *
   * @param counted the source whose rows are counted; none, where no count is asked for
   */
  private def walked(
      log: DeltaLog,
      first: Long,
      last: Long,
      counted: Option[SourceId]
  ): Option[(Vector[Metadata], Either[String, Long])] = {
    // Delta lists the log here, from the first commit that it keeps at `first` or after it, and
    // reads each when the iterator is asked for it.
    val commits = log.getChanges(first)
    @tailrec
    def next(
        expected: Long,
        found: Vector[Metadata],
        rows: Either[String, Long]
    ): Option[(Vector[Metadata], Either[String, Long])] =
      if (expected > last) Some((found, rows))
      else if (!commits.hasNext) None
      else {
        val (version, actions) = commits.next()
        if (version != expected) None
        else {
          val more = counted.fold[Either[String, Long]](Left("no count was asked for")) { of =>
            rowsOf(actions, of).left.map(why => s"the version $version $why")
          }
          next(
            expected + 1,
            found ++ actions.collect { case m: Metadata => m },
            for { sum <- rows; these <- more } yield sum + these
          )
        }
      }
    next(first, Vector.empty, Right(0L))
  }

  /**
   * How many rows of `source` the change data of a commit has, of what the commit says of
   * itself and of its files; or why that is not known.
   *
   *  - A commit that changes no row has none: one that makes the table or changes what it says
   *    of itself, and one that writes again the rows that the table had, as a compaction does.
   *  - A commit of a batch of the engine (`BronzeVersions.saidBy`) appends the rows of its
   *    batch, each with its source: those of the files that it adds, for a batch of `source`,
   *    and none for one of another source of the table.
   *  - Any other commit that changes rows is not counted, nor is a file that does not say how
   *    many records it has: what an operator deleted or updated, and what a writer that keeps
   *    no statistics wrote.
   */
  private[silver] def rowsOf(actions: Seq[Action], source: SourceId): Either[String, Long] = {
    val added = actions.collect { case file: AddFile if file.dataChange => file }
    val takesAway = actions.exists {
      case file: RemoveFile => file.dataChange
      case _: AddCDCFile => true
      case _ => false
    }
    if (added.isEmpty && !takesAway) Right(0L)
    else
      BronzeVersions.saidBy(actions) match {
        case None => Left("changes rows, and is the commit of no batch of the engine")
        case Some(_) if takesAway =>
          Left("is of a batch of the engine and takes rows away, which no batch of Bronze does")
        case Some((of, _)) if of != source.value => Right(0L)
        case Some(_) => recordsOf(added)
      }
  }

  /** The records of some files, as their statistics count them, less those marked as deleted. */
  private def recordsOf(files: Seq[AddFile]): Either[String, Long] =
    files.foldLeft[Either[String, Long]](Right(0L)) { (sum, file) =>
      for {
        counted <- sum
        records <- file.numLogicalRecords.toRight(
          "has a file that does not say how many records it has"
        )
      } yield counted + records
    }

  private def keepsChangeData(metadata: Metadata): Boolean =
    TableShape.Setting.of(metadata.configuration, TableShape.ChangeDataProperty) ==
      TableShape.Setting.On

  /**
   * Whether a column, or a field within one, has another type in `at` than in `read`: a column
   * that one of them does not have is no such difference, as Delta reads a column added within a
   * range with nothing in the rows of before it.
   */
  private def typesDiffer(at: DataType, read: DataType): Boolean = (at, read) match {
    case (a: StructType, b: StructType) =>
      a.fields.exists { field =>
        b.fields
          .find(_.name.equalsIgnoreCase(field.name))
          .exists(other => typesDiffer(field.dataType, other.dataType))
      }
    case (a: ArrayType, b: ArrayType) => typesDiffer(a.elementType, b.elementType)
    case (a: MapType, b: MapType) =>
      typesDiffer(a.keyType, b.keyType) || typesDiffer(a.valueType, b.valueType)
    case _ => at != read
  }

  /**
   * Whether Delta refused to read a range as change data, in whatever Spark wrapped it: where
   * change data was not on at a version of it, or a column had another type, or the log no
   * longer keeps one of its commits.
   */
  def refused(failure: Throwable): Boolean =
    causesOf(failure).exists {
      case _: FileNotFoundException => true
      case delta: SparkThrowable => LogCleaned == delta.getCondition
      case _ => false
    } || changedUnderTheRead(failure) || pastItsRetention(failure)

  /**
   * Whether Delta refused to read a table at a version that is older than the table keeps the
   * files of a version for (`keepsFilesOf`): as it reads the version, before any file of rows.
   */
  def pastItsRetention(failure: Throwable): Boolean =
    causesOf(failure).exists {
      case delta: SparkThrowable => TravelBeyondRetention == delta.getCondition
      case _ => false
    }

  /**
   * Whether Delta refused to read a range as change data for what the table became: change data
   * set off, or a column widened. It says nothing of another read of a table, so it is told of
   * a failure that is not known to be of such a read.
   */
  def changedUnderTheRead(failure: Throwable): Boolean =
    causesOf(failure).exists {
      case delta: SparkThrowable => OfTheTable.contains(delta.getCondition)
      case _ => false
    }

  private def causesOf(failure: Throwable): Iterator[Throwable] =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).take(MaxCauses)

  /** The refusals of Delta that a read of change data alone makes, for what the table is. */
  private val OfTheTable =
    Set("DELTA_MISSING_CHANGE_DATA", "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA")

  /** The refusal of Delta of a read of a version whose commit the log no longer keeps. */
  private val LogCleaned = "DELTA_LOG_FILE_NOT_FOUND"

  /** And of a read of a version older than the table keeps the files of a version for. */
  private val TravelBeyondRetention =
    "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"

  /** The setting of a session under which Delta refuses such a read: on, by default. */
  private val RetentionHeld =
    DeltaSQLConf.ENFORCE_TIME_TRAVEL_WITHIN_DELETED_FILE_RETENTION_DURATION

  private val MaxCauses = 64
}
