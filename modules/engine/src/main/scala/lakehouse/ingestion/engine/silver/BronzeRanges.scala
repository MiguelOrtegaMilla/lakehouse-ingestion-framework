package lakehouse.ingestion.engine.silver

import java.io.FileNotFoundException

import scala.annotation.tailrec

import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.engine.delta.TableShape
import lakehouse.ingestion.engine.silver.SilverPlan.Unreadable
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Metadata
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * The ranges of versions of a table of Bronze as change data (ADR-0028 §2): whether one can be
 * read so, and its read.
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
 * first version of a range by.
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
  ): Option[Unreadable] =
    if (TableShape.changeDataColumnsIn(latest.schema).nonEmpty) Some(Unreadable.NamedColumn)
    else if (latest.changeData == TableShape.Setting.Off) Some(Unreadable.ChangeDataOff)
    else {
      val log = DeltaLog.forTable(spark, new Path(table.uri))
      try
        metadataOf(log, from + 1, to).fold[Option[Unreadable]](Some(Unreadable.LogCleaned)) {
          within =>
            val all = log.getSnapshotAt(from + 1).metadata +: within
            if (all.exists(m => !keepsChangeData(m))) Some(Unreadable.ChangeDataNotOn)
            else if (all.exists(m => typesDiffer(m.schema, latest.schema)))
              Some(Unreadable.TypeChanged)
            else None
        }
      catch {
        case _: FileNotFoundException => Some(Unreadable.LogCleaned)
      }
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
   * The metadata of the commits from `first` to `last` that change it, in their order; none,
   * where the log does not keep each of them.
   */
  private def metadataOf(log: DeltaLog, first: Long, last: Long): Option[Vector[Metadata]] = {
    // Delta lists the log here, from the first commit that it keeps at `first` or after it, and
    // reads each when the iterator is asked for it.
    val commits = log.getChanges(first)
    @tailrec
    def next(expected: Long, found: Vector[Metadata]): Option[Vector[Metadata]] =
      if (expected > last) Some(found)
      else if (!commits.hasNext) None
      else {
        val (version, actions) = commits.next()
        if (version != expected) None
        else next(expected + 1, found ++ actions.collect { case m: Metadata => m })
      }
    next(first, Vector.empty)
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
    } || changedUnderTheRead(failure)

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

  private val MaxCauses = 64
}
