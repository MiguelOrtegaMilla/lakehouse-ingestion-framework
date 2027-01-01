package lakehouse.ingestion.engine.delta

import java.time.Instant

import scala.annotation.tailrec
import scala.concurrent.duration._

import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.core.control.{
  BatchId,
  Compaction,
  Deleted,
  RunId,
  TableChange,
  TableTransactions,
  TxnAppId,
  Vacuum
}
import lakehouse.ingestion.engine.failure.RunFailedException
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, FileAction, SetTransaction}
import org.apache.spark.sql.delta.commands.DeletionVectorUtils

/**
 * What a Delta table says of the batches that were written to it, read from its log (ADR-0005
 * §3, steps 2 and 7).
 *
 * '''The table is read again every time it is asked.''' What this process remembers of a table
 * is what it was when the process last looked. Another process may have committed since: a run
 * that died, a zombie, another source of the same table. So each answer starts by listing the
 * log anew (`update`), through the LogStore of the session, which is the coordinated one.
 *
 * '''Both answers are Delta's own.''' A write that names its transaction (`txnAppId`,
 * `txnVersion`) has it recorded by Delta in the commit of its rows, as an action of that commit
 * (`txn` in the log, `SetTransaction` here), and Delta skips the write if the table has that
 * transaction already. So the commit that holds the transaction of a batch is the commit of the
 * batch, and no other is. Nothing is taken from what a commit says of itself
 * (`CommitMetadata`), which any writer of a table may set as it likes.
 *
 * '''The rows of a batch are counted by its commit''' (`commit`). Delta writes in a commit how
 * many rows the write put in the table (`numOutputRows`, of the metrics of its operation),
 * unless the session says not to, which a session of the engine never does
 * (`Profile.EngineSpark.CommitMetrics`). It is the count of the write itself, made where the
 * rows were written: a batch that is read from its source while it is written has no other,
 * and one that was counted before has a second count to be held against the first. A `MERGE`
 * counts there every row that it wrote, those of a file that it wrote again as they were among
 * them: what it put in the table is the rows that it added and those that it changed, which its
 * commit counts apart (`numTargetRowsInserted`, `numTargetRowsUpdated`).
 *
 * '''What is used of Delta that is not its API''' (discovery §5, R3). Delta shows neither
 * answer through a public method, so its own classes are asked, in this file and in no other:
 *  - `Snapshot.transactions`, the last transaction of each application, which Delta keeps in
 *    the state of a table to skip a write that it has, as it is now or at a version
 *    (`DeltaLog.getSnapshotAt`);
 *  - `Snapshot.protocol`, for the features of the writers of a table: whether it keeps the
 *    state of its sequences (`TableShape.keepsStates`, ADR-0037 §5), read and nowhere written;
 *  - `DeltaLog.getChanges`, the commits of a log from a version on, each with its actions, read
 *    one at a time as they are asked for;
 *  - `SetTransaction`, the action itself;
 *  - `CommitInfo.operationMetrics`, what a commit says of its write, in the same commit: the
 *    rows that it wrote, and those that a `MERGE` was given;
 *  - `DeltaLog.minSetTransactionRetentionInterval`, whether a table forgets its transactions.
 *
 * What is assumed of them is pinned by tests of Delta alone, with no code of the engine in
 * them (`DeltaSetTransactionContractSpec`, `DeltaAppendContractSpec`, `DeltaMergeContractSpec`): an upgrade of Delta
 * that changes one fails there, by the name of the assumption, or does not compile here.
 *
 * '''Two things that a table must keep for the answers to hold.'''
 *  - ''Its transactions.'' A table that sets `delta.setTransactionRetentionDuration` has Delta
 *    forget the transaction of an application that has not written for that long. A batch that
 *    was written before would then look as one that never was, and would be written again. No
 *    table of the engine sets that property. One that has it gets no answer here, and a
 *    permanent failure in its place: whatever asks, the recovery of a batch or the write of
 *    one, would decide by an answer that may be wrong.
 *  - ''Its commits, to say where a batch is.'' Delta removes the commits that are older than
 *    `delta.logRetentionDuration`, thirty days unless a table says otherwise, when it writes a
 *    checkpoint. The table still knows that a batch of then is written, since its transactions
 *    are in the checkpoint, and no longer at which version. That is asked when a batch is
 *    written, or soon after by the run that recovers it, and what was answered is kept by the
 *    control plane (`BatchOutput`), which does not forget it with the log.
 *
 * @param spark the session of the run, whose configuration names the LogStore
 * @param firstPage how many commits of a log are read first. The commit of a batch that is
 *   asked for is nearly always among the last of its table: the run has just made it, or the
 *   run before died making it
 */
final class DeltaTableTransactions(
    spark: SparkSession,
    firstPage: Int = DeltaTableTransactions.DefaultFirstPage
) extends TableTransactions {
  import DeltaTableTransactions._

  require(firstPage >= 1, s"a page of a log has a commit at least, not $firstPage")

  override def lastVersion(table: TableLocation, app: TxnAppId): Option[Long] =
    current(table).flatMap { case (_, snapshot) => snapshot.transactions.get(app.value) }

  /**
   * The log is read from its end, a page of commits at a time and each page larger than the
   * one before, until a commit that holds the transaction of the batch is found or the log has
   * no older commit. Delta lets one commit hold it; were there several, by a writer that goes
   * around Delta, it is the last.
   *
   * The log is only read for a batch that the table has, by its state (`lastVersion`). One
   * whose number the table has not reached is in no commit, and saying so takes no reading of
   * a log to its beginning.
   */
  override def committedAt(table: TableLocation, batch: BatchId): Option[Long] =
    commit(table, batch).map(_.version)

  /**
   * The commit of `batch` in `table`: where its rows are, and how many the commit says that it
   * wrote. It is found as `committedAt` is, which is this without the count.
   *
   * @return none, if the batch is not in the table, or its commit is no longer in the log that
   *   the table keeps
   */
  def commit(table: TableLocation, batch: BatchId): Option[BatchCommit] =
    current(table)
      .filter { case (_, snapshot) =>
        snapshot.transactions.get(batch.app.value).exists(_ >= batch.seq.value)
      }
      .flatMap { case (log, snapshot) =>
        @tailrec
        def search(last: Long, size: Long): Option[BatchCommit] = {
          val first = if (size > last) 0L else last - size + 1
          val page = read(log, first, last, batch)
          // A page that does not start where it was asked from starts at the first commit that
          // the log keeps: the older ones went with its cleanup, and what they held is not
          // known any more.
          if (page.found.nonEmpty || first == 0 || !page.first.contains(first)) page.found
          else search(first - 1, larger(size))
        }
        search(snapshot.version, firstPage.toLong)
      }

  /**
   * The sequences that have written a table, each with the last batch of it that the table
   * has, by its transaction, and when the table says that it was written; with for how long
   * the table keeps its log, and whether it keeps the state of its sequences. None, if there
   * is no table there.
   *
   * All of it is in the state of the table that the session has: no commit is read
   * (`DeltaDomainMetadataContractSpec`, the time of a transaction). A transaction under a name
   * that is no sequence of the engine is of another writer, and is not given.
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def written(table: TableLocation): Option[Written] =
    current(table).map { case (log, snapshot) =>
      Written(
        snapshot.version,
        log.deltaRetentionMillis(snapshot.metadata).millis,
        snapshot.protocol.writerFeatures.exists(_.contains(TableShape.KeepsStates)),
        snapshot.setTransactions
          .flatMap { transaction =>
            TxnAppId
              .parse(transaction.appId)
              .toOption
              .filter(_ => transaction.version >= 1)
              .map { sequence =>
                Written.Last(
                  sequence,
                  transaction.version,
                  transaction.lastUpdated.map(Instant.ofEpochMilli)
                )
              }
          }
          .sortBy(_.sequence.value)
          .toVector
      )
    }

  /**
   * For how long a table keeps its log, as it says now (`delta.logRetentionDuration`, or what
   * Delta gives a table that says nothing); none, if there is no table there.
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def keepsLog(table: TableLocation): Option[FiniteDuration] =
    current(table).map { case (log, snapshot) =>
      log.deltaRetentionMillis(snapshot.metadata).millis
    }

  /**
   * The schema of a table as it is now, with the columns of the engine and its metadata; none,
   * if there is no table there. What the rows of a write are shaped against (ADR-0025 §1).
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def schemaOf(table: TableLocation): Option[StructType] = shapeOf(table).map(_.schema)

  /**
   * A table as it is now, as the rows of a write are shaped against it: its schema, whether it
   * widens types, how it is partitioned, and the version of the snapshot that they are of; none,
   * if there is no table there.
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def shapeOf(table: TableLocation): Option[TableShape] =
    current(table).map { case (_, snapshot) =>
      TableShape(
        snapshot.schema,
        snapshot.metadata.configuration.get(TableShape.TypeWideningProperty) match {
          case None => TableShape.TypeWidening.Unset
          case Some(value) if value.trim.equalsIgnoreCase("true") => TableShape.TypeWidening.On
          case Some(_) => TableShape.TypeWidening.Off
        },
        snapshot.version,
        TableShape.Setting.of(snapshot.metadata.configuration, TableShape.ChangeDataProperty),
        snapshot.metadata.partitionColumns,
        TableShape.asksToBeCompacted(snapshot.metadata.configuration),
        TableShape.statisticsIn(snapshot.metadata.configuration),
        snapshot.protocol.writerFeatures.exists(_.contains(TableShape.KeepsStates))
      )
    }

  /**
   * The number of the last batch of a sequence that a table had at a version: what Delta kept of
   * the sequence in the state of the table then (`Snapshot.transactions`), which does not go with
   * the commits that the log lets go, and not what any commit says of itself. A batch with no
   * file is one, by its transaction alone (ADR-0028 §8).
   *
   * @param version a version of the table, which its log has
   * @return none, where the table had no batch of the sequence at that version
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def lastBatchAt(table: TableLocation, app: TxnAppId, version: Long): Option[Long] = {
    val snapshot = DeltaLog.forTable(spark, new Path(table.uri)).getSnapshotAt(version)
    remembering(table, snapshot).transactions.get(app.value)
  }

  /**
   * The commits of a table from version `first` to version `last` that say that they changed it
   * for `batch`, and not its rows (`CommitMetadata.tableChangeOf`), each with its version, in the
   * order of the log (discovery §17, P11.4). What each commit says of itself is all that is read
   * of it, as Delta reads the history of a table: none of its files. Those of the commits that
   * the log no longer keeps are not known.
   */
  def changesWithin(
      table: TableLocation,
      batch: BatchId,
      first: Long,
      last: Long
  ): Vector[(Long, TableChange)] =
    if (first > last) Vector.empty
    else {
      val log = DeltaLog.forTable(spark, new Path(table.uri))
      // The history goes no further than the snapshot that the log has, which this asks for.
      log.update(): Unit
      log.history
        .getHistory(first, Some(last))
        .flatMap { commit =>
          for {
            version <- commit.version
            said <- commit.userMetadata
            change <- CommitMetadata.tableChangeOf(said, batch)
          } yield version -> change
        }
        .sortBy(_._1)
        .toVector
    }

  /**
   * What a compaction of `run` did in `table` after version `after`, as its commit says it: how
   * it compacted (`CommitMetadata.compaction`), the version that it made, and what it counts of
   * the files and the bytes that it took away and added. None, if the run made no commit: an
   * `OPTIMIZE` that finds nothing to put together commits nothing (`DeltaOptimizeContractSpec`).
   *
   * It is found by what the commit says of itself, among the commits that the run made under its
   * own lease, which no other run makes; and it is all in the log, so that it is the same
   * whoever asks: the run itself, or a compaction that comes after one that ended halfway. A run
   * that compacted, failed before its end and compacted again made two, and the last is given.
   * Those of the commits that the log no longer keeps are not known.
   *
   * @param after the version that the table had before the run compacted anything; -1, for the
   *   log from its first commit
   * @throws IllegalStateException for a commit of a compaction that does not count one of the
   *   four: Delta counts them all (`DeltaOptimizeContractSpec`)
   */
  def compactionBy(table: TableLocation, run: RunId, after: Long): Option[Compaction] =
    lookedFor(table, run, after).found

  /**
   * `compactionBy`, with how far back the log was read for it: by whoever looks for the commit
   * of a run that ended with none said, long after it may be. A log keeps its commits for a
   * time and lets them go at a checkpoint, so the commits after `after` may not all be there:
   * what is found among those that are is found, and where none is, whether the run made one
   * among those that are gone is not known (`Looked.whole`).
   */
  def lookedFor(table: TableLocation, run: RunId, after: Long): Looked[Compaction] = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    val last = log.update().version
    if (last <= after) Looked(None, from = after + 1, after)
    else {
      // From the first commit that the log keeps at that version or after it.
      val commits = log.history.getHistory(after + 1, Some(last))
      val from = commits.flatMap(_.version.map(_.toLong)).minOption.getOrElse(last + 1)
      val found = commits
        .flatMap { commit =>
          for {
            version <- commit.version
            how <- commit.userMetadata.flatMap(CommitMetadata.compactionOf(_, run))
          } yield (version, how, commit.operationMetrics.getOrElse(Map.empty))
        }
        .sortBy(_._1)
        .lastOption
        .map { case (version, how, counted) =>
          def count(name: String): Long =
            counted.get(name).flatMap(_.toLongOption).getOrElse {
              throw new IllegalStateException(
                s"the commit $version of the compaction of the run $run in ${table.uri} does " +
                  s"not count $name"
              )
            }
          how.copy(commit =
            Some(
              Compaction.Commit(
                version,
                filesRemoved = count(FilesRemoved),
                bytesRemoved = count(BytesRemoved),
                filesAdded = count(FilesAdded),
                bytesAdded = count(BytesAdded)
              )
            )
          )
        }
      Looked(found, from, after)
    }
  }

  /**
   * For how long a table keeps a file that it has no longer, as it says now
   * (`delta.deletedFileRetentionDuration`), or the week that Delta keeps it for where the table
   * says nothing, with the version of the snapshot that says it; none, if there is no table
   * there. It is what a `VACUUM` of the table goes by, whatever it is asked
   * (`DeltaVacuumContractSpec`).
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def keptFor(table: TableLocation): Option[Kept] =
    current(table).map { case (_, snapshot) =>
      Kept(snapshot.version, DeltaLog.tombstoneRetentionMillis(snapshot.metadata).millis)
    }

  /**
   * How a table stands for a run that is to delete rows from it (ADR-0035): the version that
   * it has, for how long it keeps a file that it has no longer and its log, as it says now, and
   * whether it deletes rows by vectors; none, if there is no table there.
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def standing(table: TableLocation): Option[Standing] =
    current(table).map { case (log, snapshot) =>
      Standing(
        snapshot.version,
        DeltaLog.tombstoneRetentionMillis(snapshot.metadata).millis,
        log.deltaRetentionMillis(snapshot.metadata).millis,
        DeletionVectorUtils.deletionVectorsWritable(snapshot)
      )
    }

  /**
   * Whether a table cleans its log of what is older than it keeps it for, when it writes a
   * checkpoint: every table does, unless somebody told it not to
   * (`delta.enableExpiredLogCleanup`). True, if there is no table there.
   */
  def cleansItsLog(table: TableLocation): Boolean =
    current(table).forall { case (_, snapshot) =>
      DeltaConfigs.ENABLE_EXPIRED_LOG_CLEANUP.fromMetaData(snapshot.metadata)
    }

  /**
   * Whether a file of a table has a deletion vector, as the table is now: a row that the table
   * has no longer and that is in its file still, which no vacuum takes until the file is
   * written again. False, if there is no table there.
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def hidesRows(table: TableLocation): Boolean =
    current(table).exists { case (_, snapshot) =>
      !snapshot.allFiles.filter(col("deletionVector").isNotNull).limit(1).isEmpty
    }

  /**
   * What a run that deletes rows did in `table` after version `after`, as its commits say it
   * (`CommitMetadata.deletion`): the one that deleted the rows, with how many it says that it
   * deleted, and the one that wrote again the files that a deletion vector hid a row in, with
   * the version and the moment of each; and how far back the log was read for them, for
   * whoever looks for the commits of a run that ended without saying what it did.
   *
   * @param after the version that the table had before the run deleted anything
   * @return in `found`, what its commits say; none, if the commits that were read have none
   *   of it
   * @throws IllegalStateException for a commit that deletes and does not count its rows as
   *   Delta has one count them (`DeltaErasureContractSpec`)
   */
  def deletedBy(table: TableLocation, run: RunId, after: Long): Looked[Deleted] = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    val last = log.update().version
    if (last <= after) Looked(None, from = after + 1, after)
    else {
      val commits = log.history.getHistory(after + 1, Some(last))
      val from = commits.flatMap(_.version.map(_.toLong)).minOption.getOrElse(last + 1)
      val ofTheRun = commits
        .filter(_.userMetadata.exists(CommitMetadata.ofTheDeletion(_, run)))
        .flatMap(commit => commit.version.map(_.toLong -> commit))
        .sortBy(_._1)
      val delete = ofTheRun.collectFirst {
        case (version, commit) if commit.operation != Reorg =>
          val counted = commit.operationMetrics.getOrElse(Map.empty)
          val rows = RowsDeleted.flatMap(counted.get).flatMap(_.toLongOption).headOption
          Deleted.Delete(
            version,
            rows.getOrElse {
              throw new IllegalStateException(
                s"the commit $version of the run $run in ${table.uri}, a ${commit.operation}, " +
                  s"does not say how many rows it deleted (${RowsDeleted.mkString(", ")})"
              )
            },
            commit.timestamp.toInstant
          )
      }
      val purge = ofTheRun.reverseIterator.collectFirst {
        case (version, commit) if commit.operation == Reorg =>
          Deleted.Purge(version, commit.timestamp.toInstant)
      }
      Looked(Some(Deleted(delete, purge)).filter(_ != Deleted.Nothing), from, after)
    }
  }

  /**
   * Writes a checkpoint of a table at the version that it has, whether it has one of that
   * version or not. A checkpoint is when Delta takes out of the log of a table the commits that
   * the table keeps no longer (`delta.logRetentionDuration`, thirty days where it says
   * nothing), and it does so then and at no other moment: by blocks, up to a checkpoint that
   * every commit before it is older than that (`DeltaErasureContractSpec`). It is no commit,
   * and no writer of the table is failed by it.
   *
   * @return the version that the checkpoint is of, and the first version whose commit the log
   *   has once it is written; none, if there is no table there
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  def checkpointed(table: TableLocation): Option[(Long, Long)] =
    current(table).map { case (log, snapshot) =>
      log.checkpoint(snapshot)
      val directory = log.logPath
      val commits = directory
        .getFileSystem(log.newDeltaHadoopConf())
        .listStatus(directory)
        .toSeq
        .map(_.getPath.getName)
        .collect { case CommitFile(version) => version.toLong }
      // A log always has the commit of the version that its last checkpoint is of.
      (snapshot.version, commits.minOption.fold(snapshot.version)(math.min(_, snapshot.version)))
    }

  /**
   * What a vacuum of `run` did in `table` after version `after`, as its commits say it: the
   * commit of its start, which a `VACUUM` makes before it deletes anything, with what the table
   * kept its files for and what it was to delete; and that of its end, with what it deleted,
   * where it made it. None, if the run made no commit: its `VACUUM` did not come to start.
   *
   * They are found by what each commit says of itself (`CommitMetadata.vacuum`), among the
   * commits that the run made under its own lease, which no other run makes; and it is all in
   * the log, so that it is the same whoever asks: the run itself, or a vacuum that comes after
   * one that ended halfway. A run that vacuumed, failed and vacuumed again made more than two:
   * the last commit of a start is given, with the commit of an end that came after it. Those of
   * the commits that the log no longer keeps are not known.
   *
   * @param after the version that the table had before the run vacuumed anything; -1, for the
   *   log from its first commit
   * @return what it did, with no horizon, which no commit says
   * @throws IllegalStateException for a commit of a vacuum that does not say what Delta has
   *   each say (`DeltaVacuumContractSpec`)
   */
  def vacuumBy(table: TableLocation, run: RunId, after: Long): Option[Vacuum] =
    lookedForAVacuum(table, run, after).found

  /**
   * `vacuumBy`, with how far back the log was read for it, as `lookedFor` is of `compactionBy`:
   * by whoever looks for the commits of a run that ended with no end said.
   */
  def lookedForAVacuum(table: TableLocation, run: RunId, after: Long): Looked[Vacuum] = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    val last = log.update().version
    if (last <= after) Looked(None, from = after + 1, after)
    else {
      val commits = log.history.getHistory(after + 1, Some(last))
      val from = commits.flatMap(_.version.map(_.toLong)).minOption.getOrElse(last + 1)
      val ofTheRun = commits
        .filter(_.userMetadata.exists(CommitMetadata.ofTheVacuum(_, run)))
        .flatMap(commit => commit.version.map(_.toLong -> commit))
        .sortBy(_._1)
      val found =
        ofTheRun.filter(_._2.operation == VacuumStart).lastOption.map { case (startedAt, started) =>
          def said(of: String, version: Long, what: String, in: Map[String, String]): Long =
            in.get(what).flatMap(_.toLongOption).getOrElse {
              throw new IllegalStateException(
                s"the commit $version of the $of of the vacuum of the run $run in " +
                  s"${table.uri} does not say $what"
              )
            }
          val toDelete = started.operationMetrics.getOrElse(Map.empty)
          val ended = ofTheRun.collectFirst {
            case (endedAt, end) if endedAt > startedAt && end.operation == VacuumEnd =>
              val counted = end.operationMetrics.getOrElse(Map.empty)
              // As Delta writes the value of a parameter: a text of JSON.
              val completed =
                end.operationParameters.get(Status).map(_.replace("\"", "")).contains(Completed)
              // One that says that it failed counts what it had counted by then, if anything.
              def count(what: String): Long =
                if (completed) said("end", endedAt, what, counted)
                else counted.get(what).flatMap(_.toLongOption).getOrElse(0L)
              Vacuum.End(endedAt, count(FilesDeleted), count(DirectoriesVacuumed), completed)
          }
          Vacuum(
            said("start", startedAt, RetentionOfTheTable, started.operationParameters),
            horizon = None,
            Some(
              Vacuum.Start(
                startedAt,
                said("start", startedAt, FilesToDelete, toDelete),
                said("start", startedAt, BytesToDelete, toDelete)
              )
            ),
            ended
          )
        }
      Looked(found, from, after)
    }
  }

  /**
   * The batches of a sequence that the commits of a table from version `first` to version `last`
   * hold, each with the version of its commit, in the order of the log: read from the log one
   * commit at a time, as Delta recorded each transaction with its commit, a commit of no file
   * among them (ADR-0028 §8). Those of the commits that the log no longer keeps are not known.
   */
  def batchesWithin(
      table: TableLocation,
      app: TxnAppId,
      first: Long,
      last: Long
  ): Vector[(Long, Long)] =
    if (first > last) Vector.empty
    else {
      // Delta lists the log here, and reads a commit when the iterator is asked for it.
      val commits = DeltaLog.forTable(spark, new Path(table.uri)).getChanges(first)
      @tailrec
      def next(found: Vector[(Long, Long)]): Vector[(Long, Long)] =
        if (!commits.hasNext) found
        else {
          val (version, actions) = commits.next()
          if (version > last) found
          else {
            val held = actions.collect {
              case SetTransaction(of, seq, _) if of == app.value => seq -> version
            }
            if (version == last) found ++ held else next(found ++ held)
          }
        }
      next(Vector.empty)
    }

  /**
   * The first commit of a table after version `after` and before version `before` that may have
   * changed a row that the sequence `app` writes, as the rows of its source in the table: none,
   * where no commit between the two may have, and where there is none between them, for which
   * nothing is read. It is read from the log one commit at a time, by what each commit did and
   * not by what it says of itself, which its writer sets as it likes.
   *
   *  - '''A commit that changes no row changes none of them:''' one none of whose files says
   *    that it changes data, as a compaction, which writes rows again as they were, and one
   *    with no file, as a change of the table alone.
   *  - '''Nor does a commit that holds the transaction of another sequence:''' a batch of
   *    another source of the table, which writes the rows of its source (ADR-0028 §7).
   *  - '''Any other may have:''' the rows of a writer that names no sequence, as an operator's
   *    `DELETE`, and a commit under the name of `app` itself, which the lease of its source is
   *    there to prevent. So may a commit that the log no longer keeps, which says nothing.
   *
   * @return the version of the first such commit
   */
  def changedBetween(table: TableLocation, app: TxnAppId, after: Long, before: Long): Option[Long] =
    if (before - after <= 1) None
    else {
      // Delta lists the log here, and reads a commit when the iterator is asked for it.
      val commits = DeltaLog.forTable(spark, new Path(table.uri)).getChanges(after + 1)
      @tailrec
      def next(expected: Long): Option[Long] =
        if (expected >= before) None
        else if (!commits.hasNext) Some(expected)
        else {
          val (version, actions) = commits.next()
          if (version != expected || mayChangeTheRowsOf(app, actions)) Some(expected)
          else next(expected + 1)
        }
      next(after + 1)
    }

  /**
   * The log of a table and the table as it is now; none, if there is no table there.
   *
   * @throws RunFailedException a permanent failure, for a table that forgets its transactions
   */
  private def current(table: TableLocation): Option[(DeltaLog, Snapshot)] = {
    val log = DeltaLog.forTable(spark, new Path(table.uri))
    val snapshot = log.update()
    Option.when(snapshot.version >= 0)((log, remembering(table, snapshot)))
  }

  /**
   * A snapshot of a table that keeps its transactions.
   *
   * @throws RunFailedException a permanent failure, for a table that forgets them
   */
  private def remembering(table: TableLocation, snapshot: Snapshot): Snapshot = {
    // Asked as Delta itself asks whether to drop a transaction when it computes a state.
    if (DeltaLog.minSetTransactionRetentionInterval(snapshot.metadata).nonEmpty)
      throw RunFailedException.permanent(
        s"the table at ${table.uri} sets $TransactionRetention: Delta forgets the batches " +
          "that were written to it longer ago than that, and one of them would be written " +
          "again. Nothing is read from its log or written to it until the property is unset"
      )
    snapshot
  }

  /**
   * The commits of a log from version `first` to version `last`, each read whole and looked at
   * for the transaction of `batch`.
   */
  private def read(log: DeltaLog, first: Long, last: Long, batch: BatchId): Page = {
    // Delta lists the log here, and reads a commit when the iterator is asked for it.
    val commits = log.getChanges(first)
    @tailrec
    def next(page: Page): Page =
      if (!commits.hasNext) page
      else {
        val (version, actions) = commits.next()
        if (version > last) page
        else {
          val seen = page.saw(
            version,
            Option.when(holds(actions, batch))(
              BatchCommit(
                version,
                rows(actions),
                rowsGiven(actions),
                sourceClock(actions),
                // Counted before the commit, or it is of no table that the commit changed.
                late(actions).filter(_.asOfVersion < version),
                saidOfItself(actions).flatMap(CommitMetadata.runOf),
                saidOfItself(actions).flatMap(CommitMetadata.stateOf)
              )
            )
          )
          // After the last of the page the iterator is let be: asking it whether there is
          // more costs nothing, and taking what follows would read a commit of no use.
          if (version == last) seen else next(seen)
        }
      }
    next(Page.Empty)
  }
}

object DeltaTableTransactions {

  /** The file of a commit in the log of a table: its version, in twenty digits. */
  private val CommitFile = """(\d{20})\.json""".r

  val DefaultFirstPage = 16

  /** The property of a table that no table of the engine may have. */
  val TransactionRetention = "delta.setTransactionRetentionDuration"

  /** Pages grow by this: a log of any length is listed a few times, and not once a commit. */
  private val Growth = 8L

  private def larger(size: Long): Long =
    if (size > Long.MaxValue / Growth) Long.MaxValue else size * Growth

  /**
   * What a part of a log gave.
   *
   * @param first the oldest version that was read: the one asked from, unless the log does not
   *   keep it any more
   * @param found the commit that holds the transaction looked for
   */
  final private case class Page(first: Option[Long], found: Option[BatchCommit]) {

    /** @param holding the commit at `version`, if it holds the transaction */
    def saw(version: Long, holding: Option[BatchCommit]): Page =
      Page(first.orElse(Some(version)), holding.orElse(found))
  }

  private object Page {
    val Empty: Page = Page(None, None)
  }

  /**
   * Whether a commit holds the transaction of a batch. An action that this version of Delta
   * does not know is read as none, and is passed over with the rest.
   */
  private def holds(actions: Seq[Action], batch: BatchId): Boolean = actions.exists {
    case SetTransaction(app, version, _) => app == batch.app.value && version == batch.seq.value
    case _ => false
  }

  /**
   * Whether a commit may have changed a row that the sequence `app` writes
   * (`DeltaTableTransactions.changedBetween`): one with a file that says that it changes data,
   * which holds the transaction of no other sequence. An action that this version of Delta does
   * not know is read as none: such a commit has files too, where it changes rows.
   */
  private def mayChangeTheRowsOf(app: TxnAppId, actions: Seq[Action]): Boolean = {
    val changesRows = actions.exists {
      case file: FileAction => file.dataChange
      case _ => false
    }
    val ofAnother = actions.exists {
      case SetTransaction(of, _, _) => of != app.value
      case _ => false
    }
    val ofItself = actions.exists {
      case SetTransaction(of, _, _) => of == app.value
      case _ => false
    }
    changesRows && (!ofAnother || ofItself)
  }

  /**
   * What a look in the log of a table found of the commit of a compaction, or of those of a
   * vacuum (`DeltaTableTransactions.lookedFor`, `lookedForAVacuum`).
   *
   * @param found what its commits say; none, if the commits that were read have none of it
   * @param from the first version whose commit was read: the one after `after`, where the log
   *   keeps it, and a later one where it has let commits go
   * @param after the version that the commits were looked for after
   */
  final case class Looked[+A](found: Option[A], from: Long, after: Long) {

    /**
     * Whether every commit after `after` was read: no commit found then says that the run made
     * none. Where it is not, a run of which none was found may have made one in a commit that
     * the log no longer keeps.
     */
    def whole: Boolean = from <= after + 1
  }

  /** The metric of a write that counts the rows it put in the table. */
  val RowsWritten = "numOutputRows"

  /**
   * The metric of an overwrite of the rows of a source that counts the rows of other sources
   * that it wrote again as they were, which its `numOutputRows` counts with its own: those of a
   * file with one of its rows (`DeltaCommitMetricsContractSpec`).
   */
  val RowsCopied = "numCopiedRows"

  /**
   * What the commit of an `OPTIMIZE` counts of the files that it took away and of those that it
   * added, and of their bytes (`DeltaOptimizeContractSpec`).
   */
  val FilesRemoved = "numRemovedFiles"
  val BytesRemoved = "numRemovedBytes"
  val FilesAdded = "numAddedFiles"
  val BytesAdded = "numAddedBytes"

  /**
   * For how long a table keeps a file that it has no longer, as it said at a version.
   *
   * @param version the version of the snapshot that says it
   */
  final case class Kept(version: Long, retention: FiniteDuration)

  /**
   * The sequences that have written a table, as the table said at a version.
   *
   * @param keepsLog for how long it keeps its log (`delta.logRetentionDuration`)
   * @param keepsStates whether it keeps the state of its sequences (`TableShape.keepsStates`)
   * @param sequences each sequence that has a transaction there, in the order of its name
   */
  final case class Written(
      version: Long,
      keepsLog: FiniteDuration,
      keepsStates: Boolean,
      sequences: Vector[Written.Last]
  )

  object Written {

    /**
     * The last batch of a sequence that a table has.
     *
     * @param at when the table says that its transaction was written; none, where the commit
     *   that wrote it did not say
     */
    final case class Last(sequence: TxnAppId, batch: Long, at: Option[Instant])
  }

  /**
   * How a table stood at a version, for a run that deletes rows from it.
   *
   * @param keepsFiles for how long it keeps a file that it has no longer
   *   (`delta.deletedFileRetentionDuration`): a row that is deleted is in such a file until a
   *   vacuum that comes after that
   * @param keepsLog for how long it keeps its log (`delta.logRetentionDuration`)
   * @param deletionVectors whether a `DELETE` of it leaves a row in its file, hidden by a
   *   vector, until the file is written again
   */
  final case class Standing(
      version: Long,
      keepsFiles: FiniteDuration,
      keepsLog: FiniteDuration,
      deletionVectors: Boolean
  )

  /**
   * The operation of the commit that writes again the files in which a deletion vector hides a
   * row (`REORG TABLE … APPLY (PURGE)`), and what a commit that deletes rows counts them in: a
   * `DELETE`, and a `MERGE` that deletes (`DeltaErasureContractSpec`).
   */
  private val Reorg = "REORG"
  private val RowsDeleted = Seq("numDeletedRows", "numTargetRowsDeleted")

  /**
   * The two commits of a `VACUUM`, by the operation that each says, and what each says of it
   * (`DeltaVacuumContractSpec`): the first, for how long the table keeps its files, in a
   * parameter, and the files and the bytes that it is to delete; the second, whether the
   * `VACUUM` completed, in a parameter, the files that it deleted and the directories that it
   * went through.
   */
  private val VacuumStart = "VACUUM START"
  private val VacuumEnd = "VACUUM END"
  private val RetentionOfTheTable = "defaultRetentionMillis"
  private val FilesToDelete = "numFilesToDelete"
  private val BytesToDelete = "sizeOfDataToDelete"
  private val Status = "status"
  private val Completed = "COMPLETED"
  private val FilesDeleted = "numDeletedFiles"
  private val DirectoriesVacuumed = "numVacuumedDirectories"

  /** The metric of a write that counts the files it added to the table. */
  private val FilesWritten = "numFiles"

  /**
   * The metrics of a `MERGE` that count the rows that it added to the table, and those of the
   * table that it changed. Its `numOutputRows` counts with them the rows that it wrote again as
   * they were: every other row of a file with a row that it was given
   * (`DeltaMergeContractSpec`).
   */
  private val RowsAdded = "numTargetRowsInserted"
  private val RowsChanged = "numTargetRowsUpdated"

  /**
   * How many rows a commit says that its write put in the table; none, if it does not say: a
   * commit of a session that records no metrics, or of a writer that goes around Delta. A count
   * that is no whole number is none as well, and is never read as another.
   *
   * A write that added no file put no row there, and its commit counts no rows: rows in place
   * of those of a source, where there are none (`BatchWrite.inPlaceOfItsSource`). It says so by
   * its files. Such a write counts as rows that it wrote the rows of other sources that it
   * copied, and says them apart: they are not of it.
   *
   * A commit that counts the rows that it added and those that it changed is that of a `MERGE`,
   * and they are what it put in the table (`BatchWrite.merged`): none, for one that changed
   * nothing.
   */
  private def rows(actions: Seq[Action]): Option[Long] = {
    val merged = for {
      added <- counted(actions, RowsAdded)
      changed <- counted(actions, RowsChanged)
    } yield added + changed
    merged
      .orElse(counted(actions, RowsWritten).map(_ - counted(actions, RowsCopied).getOrElse(0L)))
      .orElse(counted(actions, FilesWritten).filter(_ == 0L))
  }

  /** The metric of a `MERGE` that counts the rows that it was given. */
  val RowsGiven = "numSourceRows"

  /**
   * How many rows a `MERGE` says that it was given, those that it read from its own table among
   * them (`DeltaMergeContractSpec`); none, for the commit of any other write, or one that does not
   * say.
   */
  private def rowsGiven(actions: Seq[Action]): Option[Long] =
    counted(actions, RowsAdded).flatMap(_ => counted(actions, RowsGiven))

  /**
   * What the commit that holds the transaction of a batch says that its source said the time
   * was, where it is that of a reconciliation (`CommitMetadata.sourceClockOf`).
   */
  private def sourceClock(actions: Seq[Action]): Option[Instant] =
    saidOfItself(actions).flatMap(CommitMetadata.sourceClockOf)

  /** What that commit says of the changes of the batch that came late (`CommitMetadata.lateOf`). */
  private def late(actions: Seq[Action]): Option[CommitMetadata.Late] =
    saidOfItself(actions).flatMap(CommitMetadata.lateOf)

  private def saidOfItself(actions: Seq[Action]): Option[String] =
    actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten

  /** A metric of the commit, where it says it, and it is a whole number. */
  private def counted(actions: Seq[Action], metric: String): Option[Long] =
    actions
      .collectFirst { case info: CommitInfo => info.operationMetrics }
      .flatten
      .flatMap(_.get(metric))
      .flatMap(_.toLongOption)
      .filter(_ >= 0)
}

/**
 * The commit of a batch in a table.
 *
 * @param version the version of the table at which the rows of the batch are
 * @param rows how many rows the commit says that it wrote; none, if it does not say
 * @param rowsGiven for the commit of a `MERGE`, how many rows it says that it was given; none, for
 *   that of any other write
 * @param sourceClock what the commit says that its source said the time was, for the commit of a
 *   reconciliation (`CommitMetadata.sourceClockOf`); none, for that of any other write
 * @param late what the commit says of the changes that came late, for that of a merge that
 *   counted them before it, against a version of the table before this one; none, for that of any
 *   other write, and of an engine of before P12.0. It is what was counted: whether it is true of
 *   the table that the merge read is `BatchWrite.stillSo`'s to say
 * @param run the run that the commit says wrote it; none, for a commit that says none that can
 *   be read: whose the batch is, with `state` (ADR-0037 §8)
 * @param state the state of the sequence that the commit says, with the control plane that it
 *   is of; none, for a commit that says none that can be read, as that of a table that is not
 *   of the rows of a sequence
 */
final case class BatchCommit(
    version: Long,
    rows: Option[Long],
    rowsGiven: Option[Long] = None,
    sourceClock: Option[Instant] = None,
    late: Option[CommitMetadata.Late] = None,
    run: Option[RunId] = None,
    state: Option[CommitMetadata.State] = None
)
