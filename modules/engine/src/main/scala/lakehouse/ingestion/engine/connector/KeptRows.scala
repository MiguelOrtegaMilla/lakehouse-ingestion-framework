package lakehouse.ingestion.engine.connector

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
 * '''What is used of Spark that is not its API''' (`KeptRowsSpec` pins it): the plan of rows
 * that were checkpointed is a `LogicalRDD` over the RDD that holds them, which is what is let
 * go; and where a copy is no longer there, for an executor that is gone or a copy that was let
 * go, a read of it fails with a "Checkpoint block ... not found", which nothing of Spark tells
 * otherwise.
 */
object KeptRows {

  /** A copy of `rows` on the disks of the run, made now: what is asked of it reads the copy. */
  def of(rows: DataFrame): DataFrame =
    rows.localCheckpoint(eager = true, StorageLevel.DISK_ONLY)

  /**
   * Lets go of a copy that `of` made: what Spark kept of it is deleted, wherever it is, before
   * this returns. The copy is read no more.
   *
   * @return whether there was something to let go: not for rows that are no such copy
   */
  def letGo(copy: DataFrame): Boolean = {
    val kept = copy match {
      case made: org.apache.spark.sql.classic.Dataset[_] =>
        made.queryExecution.analyzed.collect { case rows: LogicalRDD => rows.rdd }
      case _ => Nil
    }
    kept.foreach(_.unpersist(blocking = true))
    kept.nonEmpty
  }

  /**
   * Whether `rows` are read from copies that `of` made and from nothing else, by steps that make
   * the same rows each time they are gone over: none that is not deterministic, and no function
   * of a user, which Spark cannot tell is. Such rows are the same at every read of them, as long
   * as the copies are there; a read of a copy that is no longer there fails (`lost`).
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

  /** Whether what a read failed with says that a copy that it reads is no longer there. */
  def lost(failure: Throwable): Boolean =
    Iterator
      .iterate(failure)(_.getCause)
      .takeWhile(_ != null)
      .take(MaxCauses)
      .exists { cause =>
        Option(cause.getMessage).exists(said => said.contains(Block) && said.contains(NotFound))
      }

  private val Block = "Checkpoint block"
  private val NotFound = "not found"

  // A failure that is its own cause, some way down, is not walked for ever.
  private val MaxCauses = 32
}
