package lakehouse.ingestion.engine.delta

import java.io.{BufferedReader, FileNotFoundException, InputStreamReader, IOException}
import java.nio.charset.StandardCharsets.UTF_8

import scala.util.Using
import scala.util.control.NonFatal

import com.fasterxml.jackson.core.JacksonException
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.parquet.example.data.Group
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.api.ReadSupport
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.spark.sql.delta.actions.{Action, Metadata}
import org.apache.spark.sql.types.{DataType, StructType}

/**
 * The columns of a table of Delta as its log says them, read from the files of the log with no
 * session: for a command that starts no Spark and is to look at a table before it gives it to
 * the engine (`maintain-table adopt`).
 *
 * The schema of a table is in the last `metaData` of its log (Delta's protocol): that of the
 * newest commit after the last checkpoint that has one, and otherwise that of the checkpoint,
 * which always has it. A commit is lines of text, one action in each; a checkpoint is Parquet,
 * whole or in parts, and only its `metaData.schemaString` is read of it.
 *
 * It is no reader of a table: it says the names of the columns, and what it cannot read it says
 * that it could not, and never that a table has no columns.
 */
object LoggedSchema {

  private val LogDirectory = "_delta_log"
  private val Commit = """^(\d{20})\.json$""".r
  // `N.checkpoint.parquet`, the parts of one in several files, and one with an id in its name.
  private val Checkpoint = """^(\d{20})\.checkpoint(?:\.[0-9A-Za-z-]+)*\.parquet$""".r

  // The action of a commit that says the schema, as Delta writes it: one object in its line,
  // whose one field is the name of the action.
  private val MetaData = """{"metaData":"""

  // All that is asked of a checkpoint: the column of the schema, and nothing of its files.
  private val Asked =
    "message checkpoint { optional group metaData { optional binary schemaString (UTF8); } }"

  /**
   * The names of the columns of the table at `table`, in their order, as the top level of its
   * schema has them.
   *
   * @return the columns; or why they could not be read, for a log that says its schema in a
   *   form that this does not read. A table without a log is not one of the two
   * @throws java.io.FileNotFoundException there is no log at `table`, or one that holds no
   *   commit: there is no table
   * @throws java.io.IOException the log could not be listed or read
   */
  @throws[IOException]
  def columns(table: Path, conf: Configuration): Either[String, Seq[String]] = {
    val fs = table.getFileSystem(conf)
    val log = new Path(table, LogDirectory)
    val names = fs.listStatus(log).toSeq.map(_.getPath.getName)
    val checkpoint = names.collect { case Checkpoint(version) => version.toLong }.maxOption
    if (checkpoint.isEmpty && !names.exists(Commit.matches))
      throw new FileNotFoundException(s"the log of the table at $table holds no commit")
    val after = names
      .collect { case name @ Commit(version) => version.toLong -> name }
      .filter { case (version, _) => checkpoint.forall(version > _) }
      .sortBy { case (version, _) => -version }

    def unread(e: Throwable): Left[String, Nothing] =
      Left(
        s"a commit of its log says a schema that could not be read (${e.getClass.getSimpleName})"
      )
    val inACommit: Either[String, Option[String]] =
      try
        Right(
          after.iterator
            .flatMap { case (_, name) => inCommit(new Path(log, name), fs) }
            .nextOption()
        )
      catch {
        // What the reader of the actions says of a line that is no action; it is an
        // `IOException` too, and is not one of the storage.
        case e: JacksonException => unread(e)
        case e: IOException => throw e
        case NonFatal(e) => unread(e)
      }
    val said: Either[String, String] = inACommit.flatMap {
      case Some(schema) => Right(schema)
      case None =>
        checkpoint.toRight("its log says its schema in no commit, and has no checkpoint").flatMap {
          version =>
            val parts = names.collect { case name @ Checkpoint(v) if v.toLong == version => name }
            try
              parts.sorted.iterator
                .flatMap(part => inCheckpoint(new Path(log, part), conf))
                .nextOption()
                .toRight(s"the checkpoint of its log at version $version says no schema")
            catch {
              case e: FileNotFoundException => throw e
              // A file that is no Parquet, or not one of the shape of a checkpoint.
              case NonFatal(e) =>
                Left(
                  s"the checkpoint of its log at version $version could not be read " +
                    s"(${e.getClass.getSimpleName}: ${e.getMessage})"
                )
            }
        }
    }
    said.flatMap(named)
  }

  /** The schema that a commit says, if it says one: the text of it, as Delta wrote it. */
  private def inCommit(commit: Path, fs: FileSystem): Option[String] =
    Using.resource(new BufferedReader(new InputStreamReader(fs.open(commit), UTF_8))) { lines =>
      Iterator
        .continually(lines.readLine())
        .takeWhile(_ != null)
        .filter(_.startsWith(MetaData))
        .flatMap(schemaStringOf)
        .nextOption()
    }

  /**
   * The `schemaString` of a line of `metaData`, read as Delta reads the actions of a commit: by
   * its own reader, which needs no session. A line that it does not read is not passed over,
   * for the schema of a commit before it: it throws, and the schema is said not to be read.
   */
  private def schemaStringOf(line: String): Option[String] =
    Action.fromJson(line) match {
      case metadata: Metadata => Option(metadata.schemaString)
      case _ => None
    }

  /** The schema that a file of a checkpoint says, if it is the one that has the `metaData`. */
  private def inCheckpoint(part: Path, conf: Configuration): Option[String] = {
    val asked = new Configuration(conf)
    asked.set(ReadSupport.PARQUET_READ_SCHEMA, Asked)
    Using.resource(
      ParquetReader.builder[Group](new GroupReadSupport, part).withConf(asked).build()
    ) { rows =>
      Iterator
        .continually(rows.read())
        .takeWhile(_ != null)
        .collectFirst {
          case row
              if row.getFieldRepetitionCount("metaData") > 0 &&
                row.getGroup("metaData", 0).getFieldRepetitionCount("schemaString") > 0 =>
            row.getGroup("metaData", 0).getString("schemaString", 0)
        }
    }
  }

  private def named(schema: String): Either[String, Seq[String]] =
    try
      DataType.fromJson(schema) match {
        case columns: StructType => Right(columns.fieldNames.toSeq)
        case other => Left(s"its log says a schema that is no row: ${other.typeName}")
      }
    catch {
      case NonFatal(e) =>
        Left(s"its log says a schema that could not be read (${e.getClass.getSimpleName})")
    }
}
