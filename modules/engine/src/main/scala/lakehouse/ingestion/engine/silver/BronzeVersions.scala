package lakehouse.ingestion.engine.silver

import scala.annotation.tailrec

import lakehouse.ingestion.core.config.{RelativePath, SourceId, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, Layer, RunId}
import lakehouse.ingestion.engine.control.{Batches, ControlDatabase, StoredJson}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, SetTransaction}

/**
 * The version of the table of Bronze at which the rows of each run were committed (ADR-0028 §3):
 * the second part of the order of a change, for a read of the table whole, which no change data
 * gives a version to.
 *
 * A row of Bronze says the run that wrote it (`_run_id`), and a run writes one batch, in one
 * commit. Where that commit is, is asked in this order:
 *
 *  1. '''The log of the table''', for as long as it keeps the commit. A commit of the engine
 *     says its run and its batch (`CommitMetadata`), and is believed where the transaction that
 *     Delta recorded with it is that batch: any writer says of its commit what it likes.
 *  1. '''What the batch recorded when it was committed''' (`ingestion_batch.outputs`), for a
 *     commit that the log no longer keeps: the batch that the run took on, as the control
 *     plane has it.
 *  1. '''Where the number of the batch puts it in its sequence''', for a batch that neither
 *     has at a version: one written by a run that died, and finished after the log let its
 *     commit go. It is given the version of the batch before it in its sequence, the last that
 *     has one. Beside a backfill it may then be put before an image committed before it, which
 *     is a limit that is written (ADR-0028, Consequences).
 *
 * A row of a run that neither knows is given no version here. It is taken as of the version
 * before any, counted, and said by its run (`SilverChanges`, `BronzeAsSource`): every other
 * image of its key is after it, one of the first version of the table among them.
 *
 * @param spark the session of the run, whose configuration names the LogStore
 */
final class BronzeVersions(spark: SparkSession, database: ControlDatabase) {
  import BronzeVersions._

  /**
   * @param table the table of Bronze, and `name` what a batch calls it in what it wrote
   * @param to the last version that is read: no commit after it is looked at
   */
  def of(table: TableLocation, name: RelativePath, source: SourceId, to: Long): ByRun = {
    val inTheLog = committed(table, source, to)
    val taken = database.run(Batches.takenBy(_, source, Layer.Bronze))
    resolved(inTheLog, taken, name)
  }

  /** The commits of the batches of `source` that the log keeps, up to `to`, by their run. */
  private def committed(table: TableLocation, source: SourceId, to: Long): Map[RunId, Long] = {
    // Delta lists the log here, from the first commit that it keeps, and reads each when the
    // iterator is asked for it.
    val commits = DeltaLog.forTable(spark, new Path(table.uri)).getChanges(0L)
    @tailrec
    def next(found: Map[RunId, Long]): Map[RunId, Long] =
      if (!commits.hasNext) found
      else {
        val (version, actions) = commits.next()
        if (version > to) found
        else next(found ++ runOf(actions, source).map(_ -> version))
      }
    next(Map.empty)
  }
}

object BronzeVersions {

  /**
   * The version that a row is written with where nothing knows its run, and that a batch is
   * given where no batch before it in its sequence has one: the first of a table. A row of a
   * run that nothing knows is ordered before those of that version too.
   */
  val BeforeAny: Long = 0L

  /**
   * @param versions the version of Bronze of the rows of each run, by the id of the run as a
   *   row has it
   * @param placed how many batches that are committed were given the version that their
   *   number puts them at, for want of their own
   * @param batches the version of each batch of the source that is in the table, found as that
   *   of the rows of its runs is: by the log, by its record, or where its number puts it. A batch
   *   with no rows has one, as a snapshot of no rows (ADR-0028 §8)
   */
  final case class ByRun(
      versions: Map[String, Long],
      placed: Int,
      batches: Map[BatchId, Long] = Map.empty
  )

  /**
   * The run that a commit says it is of, where it is a commit of a batch of `source`: it says
   * so (`CommitMetadata`), and the transaction that Delta recorded with it is the batch that it
   * says. A commit that says anything else of itself, or nothing, is of no run.
   */
  private[silver] def runOf(actions: Seq[Action], source: SourceId): Option[RunId] =
    saidBy(actions).collect { case (of, run) if of == source.value => run }

  /**
   * The source and the run of the batch that a commit is of, as the commit says and as the
   * transaction that Delta recorded with it bears out; none, for a commit of no batch of the
   * engine.
   */
  private[silver] def saidBy(actions: Seq[Action]): Option[(String, RunId)] = {
    val transactions = actions.collect { case SetTransaction(app, version, _) => app -> version }
    for {
      text <- actions.collectFirst { case info: CommitInfo => info.userMetadata }.flatten
      said <- StoredJson.parse(text, SaidOfACommit).toOption.map(_.hcursor)
      of <- said.get[String]("source_id").toOption
      app <- said.get[String]("txn_app_id").toOption
      seq <- said.get[Long]("batch_seq").toOption if transactions.contains(app -> seq)
      id <- said.get[String]("run_id").toOption
      uuid <- scala.util.Try(java.util.UUID.fromString(id)).toOption
      run <- RunId.of(uuid).toOption
    } yield (of, run)
  }

  // What a commit says of itself is a line of a few fields.
  private val SaidOfACommit = StoredJson.Limits.copy(maxCodePoints = 64 * 1024, maxDepth = 8)

  /**
   * The version of the rows of each run, of what the log and the control plane say, with no
   * I/O.
   *
   * @param inTheLog the version of the commit of each run that the log keeps
   * @param taken the batches of the source, each with the runs that took it on and what it
   *   recorded when it was committed
   * @param name the table of Bronze, as a batch names it in what it wrote
   */
  private[silver] def resolved(
      inTheLog: Map[RunId, Long],
      taken: Vector[Batches.Taken],
      name: RelativePath
  ): ByRun = {
    // What each batch has at a version: by the commit of one of its runs, or by its record.
    val recorded: Map[BatchId, Long] = taken.flatMap { one =>
      one.outputs.flatMap(_.find(_.table == name)).flatMap(_.version).map(one.batch -> _)
    }.toMap
    val known: Map[BatchId, Long] =
      recorded ++ taken.flatMap(one => inTheLog.get(one.run).map(one.batch -> _))

    // The batches that have none, each given that of the last batch before it in its sequence
    // that has one.
    val placed: Map[BatchId, Long] = taken
      .map(_.batch)
      .distinct
      .groupBy(_.app)
      .values
      .flatMap { ofOneSequence =>
        ofOneSequence
          .sortBy(_.seq.value)
          .foldLeft((BeforeAny, Vector.empty[(BatchId, Long)])) { case ((last, given), batch) =>
            known.get(batch) match {
              case Some(version) => (version, given)
              case None => (last, given :+ (batch -> last))
            }
          }
          ._2
      }
      .toMap

    val byControlPlane = taken.flatMap { one =>
      known.get(one.batch).orElse(placed.get(one.batch)).map(one.run -> _)
    }.toMap
    val versions = (byControlPlane ++ inTheLog).map { case (run, version) =>
      run.toString -> version
    }
    val committedAndPlaced =
      taken.filter(one => one.outputs.nonEmpty && !known.contains(one.batch)).map(_.batch).distinct
    // A batch that is not committed has no rows in the table, and is none of its batches.
    val committed = taken.filter(_.outputs.nonEmpty).map(_.batch).toSet
    ByRun(versions, committedAndPlaced.size, known ++ placed.filter(one => committed(one._1)))
  }
}
