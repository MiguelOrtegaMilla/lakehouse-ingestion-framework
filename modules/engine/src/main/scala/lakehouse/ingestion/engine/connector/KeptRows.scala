package lakehouse.ingestion.engine.connector

import java.lang.ref.WeakReference

import scala.collection.mutable

import org.apache.spark.SparkContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.UserDefinedExpression
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.storage.StorageLevel

/**
 * The rows of a batch that a run keeps on its disks while it writes them, as a batch of Silver
 * whose plan says so does: made once, by Spark, apart from what they were read of
 * (`Dataset.localCheckpoint`, on disk alone), and let go by hand once they are written. It is
 * with the contract of the connectors, so that what reads a source, of any kind, keeps its rows
 * by it.
 *
 * '''Why by hand.''' Spark lets go of such a copy when nothing refers to it any more and the
 * driver happens to collect it, which a run that goes on to the next batch does not wait for: a
 * command that runs many small batches would leave the copy of each on the disks of its
 * executors for as long as it ran.
 *
 * '''A copy that is no longer there''' is lost, or was let go. An executor that is lost takes
 * what it kept with it, as one of a cluster is when its machine is taken back, and the rows are
 * read again of what they were read of by the attempt after (`lost`). A copy that was let go and
 * is read after is a mistake of what reads it (`readAfterItWasLetGo`): what `letGo` lets go is
 * noted, by the RDD of each copy, for as long as the context of Spark that made it runs, and
 * Spark names the RDD of the block that it did not find. The note is an id for each copy let go,
 * which a run that goes on for long keeps all of.
 *
 * '''What is used of Spark that is not its API''' (`KeptRowsSpec` pins it): the plan of rows
 * that were checkpointed is a `LogicalRDD` over the RDD that holds them, which is what is let
 * go; and where a copy is no longer there, for an executor that is gone or a copy that was let
 * go, a read of it fails with a "Checkpoint block rdd_<id>_<partition> not found", which nothing
 * of Spark tells otherwise, and whose `<id>` is that of the RDD.
 */
object KeptRows {

  /** A copy of `rows` on the disks of the run, made now: what is asked of it reads the copy. */
  def of(rows: DataFrame): DataFrame =
    rows.localCheckpoint(eager = true, StorageLevel.DISK_ONLY)

  /**
   * Lets go of a copy that `of` made: what Spark kept of it is deleted, wherever it is, before
   * this returns. The copy is read no more: a read of it after is a mistake of what reads it
   * (`readAfterItWasLetGo`), as it is noted before it is deleted.
   *
   * @return whether there was something to let go: not for rows that are no such copy
   */
  def letGo(copy: DataFrame): Boolean = {
    val kept = keptOf(copy)
    kept.foreach(rows => LetGo.noted(rows.sparkContext, rows.id))
    kept.foreach(_.unpersist(blocking = true))
    kept.nonEmpty
  }

  /**
   * Lets go of a copy that `of` made as `letGo` does, where what made it failed before it gave
   * it to be read: a read that fails after it kept something lets it go before it says so. The
   * copy is not noted as let go. The failure is told for what it is after this returns, and one
   * that a read of the copy met before, for a copy lost with its executor, is so told (`lost`),
   * and not as of a copy let go.
   *
   * @return as for `letGo`
   */
  def letGoAfterItsReadFailed(copy: DataFrame): Boolean = {
    val kept = keptOf(copy)
    kept.foreach(_.unpersist(blocking = true))
    kept.nonEmpty
  }

  /** What Spark keeps of a copy that `of` made: none, for rows that are no such copy. */
  private def keptOf(copy: DataFrame): Seq[org.apache.spark.rdd.RDD[_]] =
    copy match {
      case made: org.apache.spark.sql.classic.Dataset[_] =>
        made.queryExecution.analyzed.collect { case rows: LogicalRDD => rows.rdd }
      case _ => Nil
    }

  /**
   * Whether `rows` are read from copies that `of` made and from nothing else, by steps that make
   * the same rows each time they are gone over: none that is not deterministic, and no function
   * of a user, which Spark cannot tell is. Such rows are the same at every read of them, as long
   * as the copies are there; a read of a copy that is no longer there fails (`gone`).
   */
  def fixed(rows: DataFrame): Boolean = rows match {
    case made: org.apache.spark.sql.classic.Dataset[_] =>
      val plan = made.queryExecution.analyzed
      val leaves = plan.collectLeaves()
      leaves.nonEmpty &&
      leaves.forall {
        case copy: LogicalRDD => copy.rdd.isCheckpointed
        case _ => false
      } &&
      plan.deterministic &&
      !plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[UserDefinedExpression])))
    case _ => false
  }

  /**
   * A copy that a read found no longer there, as what the read failed with says it.
   *
   * @param block the block of it that Spark did not find, by its name ("rdd_7_0")
   * @param of the id of the RDD of the copy, where Spark names the block as it does
   */
  final case class Gone(block: String, of: Option[Int])

  /** What a read failed with, where it says that a copy that it reads is no longer there. */
  def gone(failure: Throwable): Option[Gone] =
    Iterator
      .iterate(failure)(_.getCause)
      .takeWhile(_ != null)
      .take(MaxCauses)
      .flatMap(cause => Option(cause.getMessage))
      .collectFirst {
        case said if said.contains(Block) && said.contains(NotFound) =>
          NamedBlock
            .findFirstMatchIn(said)
            .fold(Gone("of a copy", None))(named =>
              Gone(named.group(1), named.group(2).toIntOption)
            )
      }

  /**
   * Whether what a read failed with says that a copy that it reads is no longer there, and that
   * it was not let go (`letGo`): an executor that had it is gone.
   */
  def lost(failure: Throwable): Boolean =
    gone(failure).exists(copy => !copy.of.exists(LetGo.contains))

  /**
   * Whether what a read failed with says that a copy that it reads was let go (`letGo`) before
   * the read: a mistake of what read it, which reading again does not mend.
   */
  def readAfterItWasLetGo(failure: Throwable): Boolean =
    gone(failure).exists(_.of.exists(LetGo.contains))

  /**
   * The copies that `letGo` let go, by the id of the RDD of each, in the context of Spark that
   * made them: an id is one context's, and a process has one context running at a time. The
   * context is held weakly, and one that is stopped has nothing noted.
   */
  private object LetGo {
    private var context = new WeakReference[SparkContext](null)
    private val ids = mutable.Set.empty[Int]

    def noted(of: SparkContext, id: Int): Unit = synchronized {
      if (!(context.get eq of)) {
        context = new WeakReference(of)
        ids.clear()
      }
      ids.add(id): Unit
    }

    def contains(id: Int): Boolean = synchronized {
      Option(context.get).exists(!_.isStopped) && ids.contains(id)
    }
  }

  private val Block = "Checkpoint block"
  private val NotFound = "not found"
  private val NamedBlock = """Checkpoint block (rdd_(\d+)_\d+) not found""".r

  // A failure that is its own cause, some way down, is not walked for ever.
  private val MaxCauses = 32
}
