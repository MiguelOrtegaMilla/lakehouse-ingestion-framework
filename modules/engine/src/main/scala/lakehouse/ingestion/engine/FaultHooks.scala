package lakehouse.ingestion.engine

import lakehouse.ingestion.core.control.PlannedBatch
import org.apache.spark.sql.DataFrame

/**
 * A point of the protocol of a run (ADR-0005 §3) where a test makes the run stop or fail, or
 * changes the world under it (discovery §12.3). Each comes after a step that leaves something
 * behind for the next run to find, or that the rest of this one is made from.
 *
 * The LogStore has points of its own, inside the commit of a table
 * (`lakehouse.ingestion.logstore.FaultPoint`); these are between the steps of a batch.
 *
 * @param name as the discovery names it
 */
sealed abstract class FaultPoint(val name: String) {
  override def toString: String = name
}

object FaultPoint {

  /** The plan of the batch is written down, and nothing of it is read. */
  case object AfterPlan extends FaultPoint("AfterPlan")

  /**
   * The plan was read, and what was read is kept apart from the source. Nothing is written:
   * what a run that dies here leaves is what one that dies after its plan leaves. For rows
   * that are read as they are written (`ReadResult.OnePass`), the query of them is made, not
   * run: the source was not asked for a row, and is asked for them as they are written.
   */
  case object AfterRead extends FaultPoint("AfterRead")

  /**
   * What was read is counted: the run knows how many rows the batch has and how many of its
   * records were rejected, and has written none of them. It is the last point before a table is
   * written, and every batch that was read gets here. For rows that are read as they are
   * written, what the run knows is whether there is one: it has asked for the first.
   */
  case object AfterCounts extends FaultPoint("AfterCounts")

  /**
   * The records of the batch that were rejected are in the quarantine of its source, and its
   * rows are not in Bronze: the batch is written in part. A batch with no such record does not
   * get here: it has no commit to its quarantine.
   */
  case object AfterQuarantineWrite extends FaultPoint("AfterQuarantineWrite")

  /**
   * The rows of the batch are in its table of Bronze, and the control plane does not know. A
   * batch that wrote no row does not get here: it has no commit.
   */
  case object AfterBronzeCommit extends FaultPoint("AfterBronzeCommit")

  /**
   * The changes of the batch are in its table of Silver, and the control plane does not know.
   * It is to a run into Silver what `AfterBronzeCommit` is to one into Bronze, and every batch
   * of Silver that is written gets here: one with no changes is a commit too (ADR-0028 §6).
   */
  case object AfterSilverCommit extends FaultPoint("AfterSilverCommit")

  /** All that the batch writes is written, and its state is about to be committed. */
  case object BeforeStateCommit extends FaultPoint("BeforeStateCommit")

  /** Those of a run into Bronze, in the order that it reaches them. */
  val All: Seq[FaultPoint] =
    Seq(
      AfterPlan,
      AfterRead,
      AfterCounts,
      AfterQuarantineWrite,
      AfterBronzeCommit,
      BeforeStateCommit
    )

  /**
   * Those of a run into Silver, a reconciliation among them, in the order that it reaches them:
   * the commit of its rows is to another table, and the others are the same steps.
   */
  val OfSilver: Seq[FaultPoint] =
    Seq(
      AfterPlan,
      AfterRead,
      AfterCounts,
      AfterQuarantineWrite,
      AfterSilverCommit,
      BeforeStateCommit
    )
}

/** What a run does when it reaches a fault point. Outside tests: nothing. */
trait FaultHooks {

  /** @param batch the batch that the run is on: every point is after its plan */
  def at(point: FaultPoint, batch: PlannedBatch): Unit

  /**
   * Where a test changes the table of Bronze under a write of `batch`, in the window of
   * ADR-0026: the rows of an attempt are shaped against the table as it was, and the write has
   * not started its transaction. It is no point of the protocol of a run, and not one of
   * `FaultPoint.All`: it leaves nothing behind, and a run that dies here leaves what one that
   * dies after its counts leaves. A write gets here at each of its attempts.
   */
  def afterShape(batch: PlannedBatch): Unit = ()

  /**
   * Where a test changes the rows that a write of `batch` is given, after the run counted them,
   * as a mistake of the engine would: the commit of the write is then held to the count of the
   * run, and refused (ADR-0032). It is no point of the protocol of a run. A write gets here at
   * each of its attempts. Outside tests: the rows as they are.
   */
  def given(batch: PlannedBatch, rows: DataFrame): DataFrame = rows
}

object FaultHooks {

  val Off: FaultHooks = (_, _) => ()
}
