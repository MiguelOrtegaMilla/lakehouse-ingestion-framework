package lakehouse.ingestion.engine.silver

import java.io.OutputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest

import scala.concurrent.duration.FiniteDuration

import io.circe.Json
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{Profile, SourceId, TableLocation}
import lakehouse.ingestion.core.control.{BatchSeq, RunId, TxnAppId}
import lakehouse.ingestion.engine.delta.{
  BatchWrite,
  CommitMetadata,
  DeltaTableTransactions,
  Lake,
  TableShape
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.CommitContext
import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

/**
 * The staging of a source in Silver (`Staging`): the table where a batch keeps the rows that it
 * makes of Bronze, while it is written.
 *
 * '''The rows of a batch are staged once, in one commit''', under the transaction of the batch
 * and the epoch of its run, by what writes every table of a batch (`BatchWrite.inPlaceOfAll`):
 * the commit takes away what the table had and gives it the rows and the columns of the batch. A
 * commit of Delta is there whole, or not at all; a run that lost its lease commits none
 * (ADR-0019); and a table that has the transaction of a batch has its rows, which are not made
 * again. '''What is staged of a batch is the batch''': whichever run finishes it, it counts,
 * sets apart and writes those rows, as its plan is the plan whichever run reads it (ADR-0005
 * §3). The commit says the plan that its rows were made of, and a batch of that number with
 * another plan is finished by no run.
 *
 * '''The table says nothing of its rows in its log, and keeps no file that it no longer has'''
 * (`Properties`): Delta writes no first and last value of a column with a file, and deletes the
 * files of the versions before at once, where it is asked to. Such a table is read at its last
 * version and at none before it, which Delta refuses (`DeltaStagingContractSpec`): the rows of a
 * batch are read at the version of their commit, which must be the last of the table.
 *
 * '''It is emptied once its batch is committed or given up''': a commit that takes every file
 * away, and a `VACUUM` with no retention, which deletes them. Both inside the context of the
 * run: a `VACUUM` says in the log what it is about to delete before it deletes it, and a run
 * that lost its lease has that refused, and deletes nothing (`PostgresLogStoreVacuumSpec`).
 * Each of their commits says the run that empties the table, its source and sequence, and the
 * batch whose rows it holds (`CommitMetadata.emptiedStaging`), and none names a transaction.
 * A run empties after its batch, and never while it stages: a `VACUUM` with no retention takes
 * the files that no commit holds yet. What a run empties is what the log says that the table
 * holds; an operator's action deletes all that is there (`swept`), the files that a write that
 * stopped before its commit left among them.
 *
 * '''The `VACUUM` is run in a session of its own''' (`forItsVacuum`), for settings that are of
 * a session and that the `VACUUM` alone is to have: in how many tasks the files of the table are
 * listed, and what its commits say. The session of the run is not written to.
 *
 * @param spark the session of the run, whose configuration names the LogStore
 * @param lake where every table written to must be
 * @param tables what is asked of a table about its batches
 * @param context the context of the run that stages and empties
 * @param by the run that stages and empties, and the source and the sequence whose staging it is
 */
final class SilverStaging(
    spark: SparkSession,
    lake: Lake,
    tables: DeltaTableTransactions,
    context: CommitContext,
    by: SilverStaging.By
) {
  import SilverStaging._

  private val writes = new BatchWrite(lake, tables, context)

  /**
   * Stages the rows of a batch, if the table does not have them.
   *
   * @param plan the plan of the batch, as the control plane has it
   * @param rows what the batch makes of its rows of Bronze: asked only where the table does not
   *   have the batch
   * @throws RunFailedException a permanent failure: a table that has the batch under another
   *   plan, or whose last commit is no longer that of the batch; and as `BatchWrite` fails
   */
  def stage(table: TableLocation, batch: BatchWrite.Batch, plan: Json)(
      rows: => DataFrame
  ): Staged = {
    val ofThePlan = fingerprintOf(plan)
    writes.inPlaceOfAll(table, batch, Properties)(
      BatchWrite.Shaped(rows, plan = Some(ofThePlan))
    ) match {
      case written: BatchWrite.Written => Staged(written.version, batch.run, byThisRun = true)
      case BatchWrite.AlreadyThere(Some(version)) => found(table, batch, version, ofThePlan)
      case BatchWrite.AlreadyThere(None) =>
        throw unusable(table, batch, "no commit that the log of the table keeps holds them")
      case other =>
        throw new IllegalStateException(s"the staging of ${batch.id} was written as $other")
    }
  }

  /**
   * What the table has staged of a batch, if it is still what the table has: by a run before this
   * one, or by this run, at an attempt before this one or asked again for its rows.
   */
  private def found(
      table: TableLocation,
      batch: BatchWrite.Batch,
      version: Long,
      ofThePlan: String
  ): Staged = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    val last = log.update().version
    if (last != version)
      throw unusable(
        table,
        batch,
        s"they were staged at its version $version, and the table is at $last: something " +
          "was written to it since"
      )
    val said = saidBy(log, version)
    if (!said.flatMap(CommitMetadata.planOf).contains(ofThePlan))
      throw unusable(
        table,
        batch,
        "the rows that it has under the number of the batch were made of another plan"
      )
    val stagedBy = said.flatMap(CommitMetadata.runOf).getOrElse {
      throw unusable(table, batch, "their commit does not say which run staged them")
    }
    Staged(version, stagedBy, byThisRun = stagedBy == batch.run)
  }

  /**
   * The rows of a batch as they are staged: read at the version of their commit, which is the
   * last of the table.
   */
  def rowsOf(table: TableLocation, staged: Staged): DataFrame =
    spark.read.format("delta").option("versionAsOf", staged.version).load(table.uri)

  /**
   * Whether a batch left something in the table: rows, or files that are not deleted yet. A
   * table that is not there has nothing, and neither has one whose last commit is the end of a
   * `VACUUM`.
   */
  def holdsSomething(table: TableLocation): Boolean =
    tables.shapeOf(table).exists { _ =>
      val log = DeltaLog.forTable(spark, new Path(table.uri))
      val last = log.update().version
      !log
        .getChanges(last)
        .next()
        ._2
        .collectFirst { case info: CommitInfo => info.operation }
        .contains(EndOfAVacuum)
    }

  /**
   * Empties the table where a batch left something in it (`holdsSomething`, `clear`).
   *
   * What is emptied is deleted, so the run is asked for its lease first, and only where there is
   * something to empty: the LogStore refuses the commits of a run whose epoch another replaced,
   * and nobody but the run knows that its own count ran out.
   *
   * @param verify stops a run that has lost its lease
   * @return none, where there was nothing to empty; and where there was, how many files its
   *   `VACUUM` deleted, as the commit that ends it says (`DeltaVacuumContractSpec`)
   * @throws lakehouse.ingestion.engine.control.LeaseLostException for a run that lost its lease,
   *   with the table as it was
   */
  def emptied(table: TableLocation, verify: () => Unit): Option[SilverStaging.Emptied] =
    Option.when(holdsSomething(table)) {
      verify()
      clear(table): Unit
      SilverStaging.Emptied(deletedFiles(table))
    }

  /** How many files the `VACUUM` whose end is the last commit of the table deleted. */
  private def deletedFiles(table: TableLocation): Option[Long] = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    log
      .getChanges(log.update().version)
      .next()
      ._2
      .collectFirst {
        case info: CommitInfo if info.operation == SilverStaging.EndOfAVacuum =>
          info.operationMetrics.flatMap(_.get(SilverStaging.DeletedFiles)).flatMap(_.toLongOption)
      }
      .flatten
  }

  /**
   * Deletes all that the table holds, whatever its log says: the rows that a batch left there,
   * and the files that no commit holds, as a write that stopped before its commit leaves them.
   * A table that is there is emptied and vacuumed, always (`clear`): the `VACUUM` deletes every
   * file that its last version does not have, and its commits are held to the epoch of the run,
   * so a run that lost its lease deletes nothing. A directory with no table, where the first
   * write to it stopped before its commit, has its files deleted, but for its log and what is
   * hidden, which Delta keeps apart; and only those that were last written more than
   * `retention` ago, as a `VACUUM` keeps what is younger than its retention. No log holds those
   * deletes to the epoch of the run, and the run is asked for its lease only before them: one
   * that stops for longer than its lease, after it was asked, may find the directory written to
   * by the run that took the lease over, whose files are younger than that, and are kept.
   *
   * It is what an operator's action does to a staging, which is seldom: a run empties what the
   * log says that the table holds (`emptied`), since a `VACUUM` that looks for the files that no
   * commit holds costs a batch seconds, whatever it finds.
   *
   * @param verify stops a run that has lost its lease: asked wherever the directory is there
   * @param retention for how long after it was last written a file of a directory with no table
   *   is kept: the time to live of the lease of the run
   * @return how many files were deleted
   * @throws lakehouse.ingestion.engine.control.LeaseLostException for a run that lost its lease,
   *   with the table as it was
   */
  def swept(table: TableLocation, verify: () => Unit, retention: FiniteDuration): Long = {
    val directory = new Path(table.uri)
    val files = directory.getFileSystem(spark.sessionState.newHadoopConf())
    if (!files.exists(directory)) 0L
    else {
      lake.confine(table)
      verify()
      val before = leftIn(files, directory)
      if (tables.shapeOf(table).nonEmpty) clear(table): Unit
      else {
        val writtenBefore = System.currentTimeMillis() - retention.toMillis
        before
          .filter(_.getModificationTime < writtenBefore)
          .foreach(file => files.delete(file.getPath, true): Unit)
      }
      (before.size - leftIn(files, directory).size).toLong
    }
  }

  /**
   * How many files the directory of a staging holds, but for its log and what is hidden: none,
   * where there is no directory. After a sweep, what a directory with no table has had for less
   * than the time that the sweep keeps a file for (`swept`).
   */
  def left(table: TableLocation): Long = {
    val directory = new Path(table.uri)
    val files = directory.getFileSystem(spark.sessionState.newHadoopConf())
    if (!files.exists(directory)) 0L else leftIn(files, directory).size.toLong
  }

  /**
   * What is in the directory of a table but for its log and what is hidden, as Delta tells the
   * files of a table from what it keeps apart: what a `VACUUM` deletes, where the table does not
   * have it.
   */
  private def leftIn(files: FileSystem, directory: Path): Seq[FileStatus] =
    files.listStatus(directory).toSeq.filterNot { file =>
      file.getPath.getName.startsWith("_") || file.getPath.getName.startsWith(".")
    }

  /**
   * Empties the table and deletes its files, inside the context of the run. For a batch that is
   * committed or given up, and for what a run that died left: never for a batch that is planned.
   *
   * @return whether there was a table to empty
   */
  def clear(table: TableLocation): Boolean =
    tables.shapeOf(table) match {
      case None => false
      case Some(shape) =>
        lake.confine(table)
        val said = CommitMetadata.emptiedStaging(
          by.run,
          by.source,
          by.sequence,
          tables.lastVersion(table, by.sequence).flatMap(BatchSeq.of(_).toOption)
        )
        context.attribute {
          if (DeltaLog.forTable(spark, new Path(table.uri)).update().numOfFiles > 0)
            emptied(table, shape, said)
          // Delta prints what a `VACUUM` deleted to the standard output of its process
          // (`DeltaVacuumContractSpec`), which is what its command writes, and nothing else:
          // the run says what was deleted, from the commit that ends the `VACUUM`.
          Console.withOut(NotPrinted) {
            DeltaTable.forPath(forItsVacuum(said), table.uri).vacuum(NoRetention): Unit
          }
        }
        true
    }

  /**
   * The session that the `VACUUM` of a table is run in: one made of the session of the run, with
   * its context of Spark, its LogStore and what Delta knows of each table, and a configuration of
   * its own, in which its commits say `said` of themselves (`DeltaUserMetadataContractSpec`).
   *
   * Delta lists the files of a table in as many tasks as Spark lists the files of a source in at
   * the most (`ListedIn`: 10,000, unless a session says otherwise), however few the table has: a
   * table of one file is emptied in thousands of tasks, which take many times what the batch
   * does (`DeltaStagingContractSpec`). Here it is listed in as many as the context runs at a
   * time. The setting is of a session, and the session of the run is not given it, not even for
   * the time of the `VACUUM`: whatever else lists files in that session meanwhile, as the read
   * of a source does, would list them so.
   *
   * A session made so has what the session of the run was built with, and not what was set in
   * it afterwards (`DeltaStagingContractSpec`). Every setting that the engine fixes is given to
   * a session as it is built, the LogStore and that a `VACUUM` says in the log what it deletes
   * before it deletes it among them: the `VACUUM` has both, and a run that lost its lease is
   * refused as before. What is set afterwards is not handed on, and need not be: a `MERGE` sets
   * the transaction of its commit and what the commit says of itself in the session of the run,
   * for itself alone, and takes them off, and the commits of a `VACUUM` name no transaction, here
   * as there. They are of their run by the context of its thread, which is how the LogStore
   * records them and holds them to its epoch; and the jobs of the `VACUUM` are stopped with the
   * run, whose tag is of its thread too.
   */
  private def forItsVacuum(said: String): SparkSession = {
    val own = spark.newSession()
    own.conf.set(ListedIn, spark.sparkContext.defaultParallelism.toString)
    own.conf.set(Profile.EngineSpark.CommitUserMetadata, said)
    own
  }

  private def emptied(table: TableLocation, shape: TableShape, said: String): Unit =
    BatchWrite
      .inPlaceOfEveryRow(
        spark.createDataFrame(java.util.List.of[Row](), shape.schema).write.format("delta")
      )
      .option(CommitMetadata.WriteOption, said)
      .save(table.uri)

  private def saidBy(log: DeltaLog, version: Long): Option[String] =
    log
      .getChanges(version)
      .next()
      ._2
      .collectFirst { case info: CommitInfo => info.userMetadata }
      .flatten

  private def unusable(
      table: TableLocation,
      batch: BatchWrite.Batch,
      why: String
  ): RunFailedException =
    RunFailedException.permanent(
      s"the rows that ${batch.id} staged at ${table.uri} cannot be used: $why. Nothing was " +
        "written, and the batch stays planned. It is so where a command that gives the batch " +
        "up emptied the table and did not get to say that the batch is given up. Give it up " +
        "(abandon-batch --layer silver, with its number), again if it was given up before: " +
        "the next run plans what Bronze has again"
    )
}

object SilverStaging {

  /**
   * What a batch has staged.
   *
   * @param version the version of the table at which its rows are
   * @param by the run that staged them
   * @param byThisRun whether this run staged them, at this attempt or at one before it, or a run
   *   before it did
   */
  final case class Staged(version: Long, by: RunId, byThisRun: Boolean)

  /**
   * The run that stages and empties a staging, and the source and the sequence whose staging it
   * is, as the commits that empty it say them.
   */
  final case class By(run: RunId, source: SourceId, sequence: TxnAppId)

  /**
   * What the table is made with: no first and last value of a column in its log, and no file
   * kept once the table no longer has it.
   */
  val Properties: Map[String, String] = Map(
    "delta.dataSkippingNumIndexedCols" -> "0",
    "delta.deletedFileRetentionDuration" -> "interval 0 hours"
  )

  /** The hours that a `VACUUM` of the table keeps a file that the table no longer has. */
  private val NoRetention = 0.0

  /**
   * In how many tasks, at the most, Spark lists the files of a source, and Delta those of a
   * table that it vacuums: of a session, and 10,000 where none says.
   */
  private val ListedIn = "spark.sql.sources.parallelPartitionDiscovery.parallelism"

  /** Where what Delta prints of a `VACUUM` goes. */
  private val NotPrinted: OutputStream = OutputStream.nullOutputStream()

  /** What Delta calls the commit that ends a `VACUUM`. */
  private val EndOfAVacuum = "VACUUM END"

  /** The count of the commit that ends a `VACUUM` of the files that it deleted. */
  private val DeletedFiles = "numDeletedFiles"

  /**
   * A staging that a run emptied.
   *
   * @param deletedFiles how many files its `VACUUM` deleted; none, where its commit does not say
   */
  final case class Emptied(deletedFiles: Option[Long]) {

    /** As a log says it. */
    def said: String = deletedFiles.fold("its files were deleted") {
      case 1L => "1 file was deleted"
      case n => s"$n files were deleted"
    }
  }

  /**
   * The fingerprint of a plan: of its text with its fields in one order, so that a plan read
   * from the control plane, which keeps no order of them, has the fingerprint that it had.
   */
  def fingerprintOf(plan: Json): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(plan.noSpacesSortKeys.getBytes(UTF_8))
      .map(byte => f"$byte%02x")
      .mkString
}
