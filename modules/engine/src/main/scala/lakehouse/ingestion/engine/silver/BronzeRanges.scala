package lakehouse.ingestion.engine.silver

import java.io.FileNotFoundException

import scala.annotation.tailrec

import lakehouse.ingestion.core.config.{EngineColumns, SourceId, TableLocation}
import lakehouse.ingestion.engine.delta.{CommitMetadata, TableShape}
import lakehouse.ingestion.engine.silver.SilverPlan.Unreadable
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.{DeltaLog, Snapshot, VersionNotFoundException}
import org.apache.spark.sql.catalyst.expressions.{EqualTo, Literal}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  CommitInfo,
  FileAction,
  Metadata,
  RemoveFile
}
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
   * Why the versions of a table after `from`, up to `to`, cannot be read as change data, with
   * the file that is not on disk where that is why (`Unreadable.FilesGone`); none, where they
   * can.
   *
   * @param latest the table as a read of it now reads every version of the range: its schema,
   *   what it says of change data, and its last version
   */
  def unreadable(
      table: TableLocation,
      from: Long,
      to: Long,
      latest: TableShape
  ): Option[(Unreadable, Option[Gone])] = {
    val range = ranged(table, from, to, latest, counted = None)
    range.unreadable.map(_ -> range.gone)
  }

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
        walked(log, from + 1, to, counted).fold(Read.not(Unreadable.LogCleaned)) { walk =>
          val first = log.getSnapshotAt(from + 1)
          val all = first.metadata +: walk.metadata
          if (!keepsFilesOf(log, first)) Read.not(Unreadable.BeyondRetention)
          else if (all.exists(m => !keepsChangeData(m))) Read.not(Unreadable.ChangeDataNotOn)
          else if (all.exists(m => typesDiffer(m.schema, latest.schema)))
            Read.not(Unreadable.TypeChanged)
          else
            // Last, and of the files of the range alone that a commit took away since: none,
            // and nothing asked of the disk, for a table that was not compacted after them.
            goneOf(log, walk, to, latest.version).fold(Read(None, walk.rows)) { gone =>
              Read.not(Unreadable.FilesGone).copy(gone = Some(gone))
            }
        }
      catch {
        case _: FileNotFoundException => Read.not(Unreadable.LogCleaned)
      }
    }

  /**
   * How many rows of `source` the commits of a table after `from`, up to `to`, added to it, as
   * each says of itself (`rowsOf`); or why that is not known: a commit that changes rows and is
   * of no run of the engine, a file that does not say its records, or a log that no longer
   * keeps one of those commits. It reads no file of rows, and asks nothing of whether the
   * versions can be read as change data: it is what tells whether the sequence of Silver of a
   * source, at a cursor, has every row that Bronze has of it (ADR-0035).
   */
  def rowsAfter(
      table: TableLocation,
      source: SourceId,
      from: Long,
      to: Long
  ): Either[String, Long] =
    if (to <= from) Right(0L)
    else {
      val gone = s"the log of the table no longer keeps every commit after version $from"
      try
        walked(DeltaLog.forTable(spark, new Path(table.uri)), from + 1, to, Some(source))
          .toRight(gone)
          .flatMap(_.rows)
      catch { case _: FileNotFoundException => Left(gone) }
    }

  /**
   * A file that a read of a range reads, that the table no longer has, and that is not on disk;
   * none, where every such file is there, and where the table has them all still.
   *
   * A range reads what each of its commits says that it changed, as Delta makes change data of
   * it (`DeltaChangeDataContractSpec`): the files of change data that a commit wrote, where it
   * wrote any, and else the files that it added and those that it took away, with a change of
   * the rows. Of those, the table has no more what a commit took away, of the range or after
   * it: a compaction, which writes again what it takes away, with no change of the rows; and so
   * a `VACUUM` may have deleted it. A table keeps such a file for as long as it says
   * (`delta.deletedFileRetentionDuration`), and Delta refuses a read of a version older than
   * that before any file is asked for (`keepsFilesOf`): what is found here is what a `VACUUM`
   * with less than that deleted, which only a session that turns the check of Delta off runs
   * (`DeltaVacuumContractSpec`).
   *
   * The commits of the range were read already (`walked`), and no commit is read again: only
   * those after the range, where the table has any, for what they took away.
   *
   * @param walk what the commits of the range, up to `last`, say
   * @param upTo the last version of the table
   */
  private def goneOf(log: DeltaLog, walk: Walk, last: Long, upTo: Long): Option[Gone] = {
    val since =
      if (upTo <= last) Map.empty[String, Long]
      else {
        val later = scala.collection.mutable.Map.empty[String, Long]
        log.getChanges(last + 1).takeWhile(_._1 <= upTo).foreach { case (version, actions) =>
          actions.foreach {
            case file: RemoveFile => later.getOrElseUpdate(file.path, version): Unit
            case _ => ()
          }
        }
        later.toMap
      }
    def takenAwayAt(path: String): Option[Long] = walk.takenAway.get(path).orElse(since.get(path))
    // What the table has still is not asked of the disk: a file that a commit of the range
    // added, and that no commit took away since.
    val notOfTheTable = walk.read.collect {
      case (file, version, added) if !added => file -> version
      case (file, version, _) if takenAwayAt(file.path).exists(_ > version) =>
        file -> takenAwayAt(file.path).get
    }
    notOnDisk(log, notOfTheTable)
  }

  /**
   * A file of a table at the version `at` that a commit after it took away and that is not on
   * disk; none, where the table at that version reads: its last version, and one whose files
   * are all there. What a rebuild that was planned at that version reads (`goneOf`, for what a
   * `VACUUM` may have deleted).
   */
  def goneAt(table: TableLocation, at: Long): Option[Gone] = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    if (log.update().version <= at) None
    else {
      val added = scala.collection.mutable.Set.empty[String]
      val takenAway = Vector.newBuilder[(FileAction, Long)]
      log.getChanges(at + 1).foreach { case (version, actions) =>
        actions.foreach {
          case file: AddFile => added += file.path: Unit
          // Of the table at that version: not what a commit after it added.
          case file: RemoveFile if !added(file.path) => takenAway += (file -> version)
          case _ => ()
        }
      }
      notOnDisk(log, takenAway.result())
    }
  }

  /** The first of some files, each with the version that took it away, that is not on disk. */
  private def notOnDisk(log: DeltaLog, files: Seq[(FileAction, Long)]): Option[Gone] =
    if (files.isEmpty) None
    else {
      val disk = log.dataPath.getFileSystem(log.newDeltaHadoopConf())
      files.collectFirst {
        case (file, version) if !disk.exists(pathOf(log, file)) =>
          Gone(pathOf(log, file).toString, version)
      }
    }

  /**
   * Whether the table, as it is now, has a file at `path`: one that a read did not find on disk
   * (`missing`). A file that the table has and that is not there is lost to the table, and
   * nothing reads the table without it; one that it does not have was taken away from it, and
   * what it had is in the table still, in other files.
   *
   * @param path the file by its whole path, as a failed read names it
   * @return none, for a file that is not under the directory of the table: it is of another
   */
  def has(table: TableLocation, path: String): Option[Boolean] = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    val file = new Path(path)
    val under = log.dataPath.toUri.getPath.stripSuffix("/") + "/"
    Option.when(file.toUri.getPath.startsWith(under)) {
      val session = spark
      import session.implicits._
      // By its name, which a file of a table alone has, and then by where it is.
      log
        .update()
        .allFiles
        .filter($"path".endsWith(file.getName))
        .collect()
        .exists(add => pathOf(log, add).toUri.getPath == file.toUri.getPath)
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
   * @param gone the file that is not on disk, for a range that is not read for it
   *   (`Unreadable.FilesGone`)
   */
  final case class Read(
      unreadable: Option[Unreadable],
      rows: Either[String, Long],
      gone: Option[Gone] = None
  )

  /**
   * A file that a batch reads and that is not on disk, of the table no more.
   *
   * @param path the file, by its whole path
   * @param takenAwayAt the version of the table whose commit took it away
   */
  final case class Gone(path: String, takenAwayAt: Long) {

    /** What is said of it, after why its range is not read (`Unreadable.FilesGone`). */
    def said: String = s"$path, which the version $takenAwayAt of the table took away"
  }

  object Read {
    def not(why: Unreadable): Read = Read(Some(why), Left("it is not read as change data"))
  }

  /**
   * What the commits of a range say, read once.
   *
   * @param metadata the metadata of those that change it, in their order
   * @param rows how many rows of the source that was asked for their change data has, or why
   *   that is not known (`rowsOf`)
   * @param read the files that a read of the range as change data reads, each with the version
   *   of its commit, and whether the commit added it to the table: the files of change data of
   *   a commit that wrote any, and else what it added and what it took away, with a change of
   *   the rows
   * @param takenAway the files that a commit of the range took away from the table, whether it
   *   changed the rows or not, each with the version of that commit
   */
  final private case class Walk(
      metadata: Vector[Metadata],
      rows: Either[String, Long],
      read: Vector[(FileAction, Long, Boolean)],
      takenAway: Map[String, Long]
  )

  /**
   * What the commits from `first` to `last` say (`Walk`); none, where the log does not keep each
   * of them.
   *
   * @param counted the source whose rows are counted; none, where no count is asked for
   */
  private def walked(
      log: DeltaLog,
      first: Long,
      last: Long,
      counted: Option[SourceId]
  ): Option[Walk] = {
    // Delta lists the log here, from the first commit that it keeps at `first` or after it, and
    // reads each when the iterator is asked for it.
    val commits = log.getChanges(first)
    val read = Vector.newBuilder[(FileAction, Long, Boolean)]
    val takenAway = scala.collection.mutable.Map.empty[String, Long]
    @tailrec
    def next(
        expected: Long,
        found: Vector[Metadata],
        rows: Either[String, Long]
    ): Option[Walk] =
      if (expected > last) Some(Walk(found, rows, read.result(), takenAway.toMap))
      else if (!commits.hasNext) None
      else {
        val (version, actions) = commits.next()
        if (version != expected) None
        else {
          val more = counted.fold[Either[String, Long]](Left("no count was asked for")) { of =>
            rowsOf(actions, of).left.map(why => s"the version $version $why")
          }
          val changeData = actions.collect { case file: AddCDCFile => file }
          if (changeData.nonEmpty) changeData.foreach(file => read += ((file, version, false)))
          else
            actions.foreach {
              case file: AddFile if file.dataChange => read += ((file, version, true))
              case file: RemoveFile if file.dataChange => read += ((file, version, false))
              case _ => ()
            }
          actions.foreach {
            case file: RemoveFile => takenAway.getOrElseUpdate(file.path, version): Unit
            case _ => ()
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
   *  - A commit of a run of the engine that deletes rows (`CommitMetadata.deletion`), an
   *    erasure, has none either: its change data is of the rows that it took away, and the
   *    rows that it wrote again with the files that had them are no change.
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
    val deletes = actions
      .collectFirst { case info: CommitInfo => info.userMetadata }
      .flatten
      .exists(CommitMetadata.ofADeletion)
    if (added.isEmpty && !takesAway) Right(0L)
    else if (deletes) Right(0L)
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
   * The file that a read did not find on disk, by its whole path, where that is what it failed
   * with, in whatever Spark wrapped it: a file of rows that Spark was to read, and no copy that
   * a run keeps of its rows, which is told otherwise (`KeptRows.gone`).
   */
  def missing(failure: Throwable): Option[String] =
    causesOf(failure).collectFirst {
      case spark: SparkThrowable if FileNotThere == spark.getCondition =>
        Option(spark.getMessageParameters).flatMap(said => Option(said.get("path")))
    }.flatten

  /** The path of a file of a table, whole, as its log names it. */
  private def pathOf(log: DeltaLog, file: FileAction): Path = {
    val path = file.toPath
    if (path.isAbsolute) path else new Path(log.dataPath, path)
  }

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

  /** What Spark fails a read with at a file of rows that is not there (`DeltaVacuumContractSpec`). */
  private val FileNotThere = "FAILED_READ_FILE.FILE_NOT_EXIST"

  /** And of a read of a version older than the table keeps the files of a version for. */
  private val TravelBeyondRetention =
    "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"

  /** The setting of a session under which Delta refuses such a read: on, by default. */
  private val RetentionHeld =
    DeltaSQLConf.ENFORCE_TIME_TRAVEL_WITHIN_DELETED_FILE_RETENTION_DURATION

  private val MaxCauses = 64
}
