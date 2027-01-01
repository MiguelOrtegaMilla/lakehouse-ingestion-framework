package lakehouse.ingestion.engine

import lakehouse.ingestion.core.control.{PlannedBatch, RunStart}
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

/**
 * A point of a compaction (ADR-0031, ADR-0033) where a test makes it stop or fail, as
 * `FaultPoint` is of the protocol of a batch: a compaction plans no batch, and its points are
 * of its own run. Each comes after a step that leaves something behind for the next compaction
 * of the table to find, or for the runs of the sources that write it. The commit of a
 * compaction has the points of the LogStore inside it, as that of any writer
 * (`lakehouse.ingestion.logstore.FaultPoint`).
 *
 * @param name what a test, and the launcher of the tests, name it by
 */
sealed abstract class CompactionPoint(val name: String) {
  override def toString: String = name
}

object CompactionPoint {

  /**
   * The run holds the lease of the compaction of its table, and has announced its epoch: no
   * compaction that held the lease before commits from here on. It has asked the table nothing,
   * and has not said from which version it looks at it. A run gets here each time that it is
   * tried again.
   */
  case object WithItsLease extends CompactionPoint("WithItsLease")

  /**
   * The last attempt of a compaction of Silver holds the lease of every sequence that writes what
   * it compacts, besides its own, with the epoch of each announced, and has compacted nothing
   * under them (ADR-0033 §1). A compaction that takes the lease of no writer does not get here.
   */
  case object WithTheLeasesOfItsWriters extends CompactionPoint("WithTheLeasesOfItsWriters")

  /**
   * The `OPTIMIZE` of an attempt has ended: its commit is in the table, where there was
   * something to put together, and the control plane does not know. Under the leases of its
   * writers, the run still holds them. An attempt that found nothing to put together gets here
   * too, with no commit.
   */
  case object AfterItsCommit extends CompactionPoint("AfterItsCommit")

  /** Those of a compaction, in the order that it reaches them: the second, under leases alone. */
  val All: Seq[CompactionPoint] = Seq(WithItsLease, WithTheLeasesOfItsWriters, AfterItsCommit)
}

/**
 * A point of a vacuum (ADR-0034) where a test makes it stop or fail, as `CompactionPoint` is of
 * a compaction: a vacuum plans no batch, and its points are of its own run. Its `VACUUM` makes
 * two commits, one before it deletes anything and one after, and each has the points of the
 * LogStore inside it, as that of any writer (`lakehouse.ingestion.logstore.FaultPoint`): a
 * vacuum that is stopped inside the first has deleted nothing, and one that is stopped between
 * the two is stopped at the second.
 *
 * @param name what a test, and the launcher of the tests, name it by
 */
sealed abstract class VacuumPoint(val name: String) {
  override def toString: String = name
}

object VacuumPoint {

  /**
   * The run holds the lease of its table, and has announced its epoch: no vacuum and no
   * compaction that held the lease before commits from here on. It has asked the table nothing.
   * A run gets here each time that it is tried again.
   */
  case object WithItsLease extends VacuumPoint("WithItsLease")

  /**
   * The run has saved in its table the state of the sequences that write it, where one was
   * not saved (ADR-0037 §2), and the control plane has what it found. It has looked for no run
   * in flight, and deleted nothing. A run gets here each time that it is tried again, and not
   * at all where its table is not there, or is the quarantine of a source.
   */
  case object AfterItsStates extends VacuumPoint("AfterItsStates")

  /**
   * The run has looked for the runs in flight that write its table, found none that keeps it
   * from deleting, and written down the version that it looks at its table from: the control
   * plane has it as a vacuum that may have deleted. Its `VACUUM` has not started.
   */
  case object BeforeItsVacuum extends VacuumPoint("BeforeItsVacuum")

  /**
   * The `VACUUM` has ended: its two commits are in the table, what it deleted is deleted, and
   * the control plane does not know.
   */
  case object AfterItsVacuum extends VacuumPoint("AfterItsVacuum")

  /**
   * The run has looked at the log of its table after its `VACUUM` (ADR-0035): the checkpoint is
   * written, the commits that the table keeps no longer are out of its log, the temporary
   * files that nothing needs are collected, and the control plane does not know. No commit says
   * any of it: the next vacuum of the table looks at the log again.
   */
  case object AfterItsLog extends VacuumPoint("AfterItsLog")

  /** Those of a vacuum, in the order that it reaches them. */
  val All: Seq[VacuumPoint] =
    Seq(WithItsLease, AfterItsStates, BeforeItsVacuum, AfterItsVacuum, AfterItsLog)
}

/** What a run does when it reaches a fault point. Outside tests: nothing. */
/**
 * A point of the expiry of a quarantine (ADR-0035) at which a test may do something: its own,
 * as those of a vacuum are. Its `DELETE` is one commit, with the points of the LogStore inside
 * it; where its quarantine deletes rows by vectors, a second commit writes their files again.
 *
 * @param name what a test, and the launcher of the tests, name it by
 */
sealed abstract class ExpiryPoint(val name: String) {
  override def toString: String = name
}

object ExpiryPoint {

  /**
   * The run holds the lease of the compaction of its quarantine, and has announced its epoch.
   * It has asked the table nothing. A run gets here each time that it is tried again.
   */
  case object WithItsLease extends ExpiryPoint("WithItsLease")

  /**
   * The run has written down how its quarantine stands, and before when a record was rejected
   * for it to be deleted: the control plane has it as a run that may have deleted. It has
   * deleted nothing.
   */
  case object BeforeItsDelete extends ExpiryPoint("BeforeItsDelete")

  /**
   * The records are deleted, in a commit of the quarantine, and their files written again
   * where the quarantine deletes by vectors: the control plane does not know.
   */
  case object AfterItsDelete extends ExpiryPoint("AfterItsDelete")

  /** Those of an expiry, in the order that it reaches them. */
  val All: Seq[ExpiryPoint] = Seq(WithItsLease, BeforeItsDelete, AfterItsDelete)
}

/**
 * A point of an erasure (ADR-0035) at which a test may do something: its own. It deletes from
 * each of the tables of its source in a commit, with the points of the LogStore inside it, and
 * where a table deletes rows by vectors a second commit writes their files again.
 *
 * @param name what a test, and the launcher of the tests, name it by
 */
sealed abstract class ErasurePoint(val name: String) {
  override def toString: String = name
}

object ErasurePoint {

  /**
   * The run holds its lease and those of the compaction of its tables, and has announced their
   * epochs. It has asked for the lease of no other sequence, and asked its tables nothing. A
   * run gets here each time that it is tried again.
   */
  case object WithItsLeases extends ErasurePoint("WithItsLeases")

  /**
   * The run has asked which other sequences write its tables, and has asked for the lease of
   * none of them: no lease has its mark. A sequence that starts here, as a backfill does, is
   * one that the run has not asked for, and that nothing keeps from starting. A run gets here
   * once, and with a source that no other sequence writes the tables of, never.
   */
  case object BeforeItsMarks extends ErasurePoint("BeforeItsMarks")

  /**
   * The run has taken the lease of another sequence that writes its tables, and has not
   * announced its epoch: the coordination store has the epoch of the run that held it before
   * in force. A run gets here once for each lease that it takes, and once more for one that it
   * holds from an attempt that failed before it announced it; with a source that no other
   * sequence writes the tables of, never.
   */
  case object WithAWritersLease extends ErasurePoint("WithAWritersLease")

  /**
   * The run holds the lease of every sequence that writes its tables, and has found nothing in
   * the way: no batch of its source planned, and Silver with every row that Bronze has of it.
   * It has looked at no table to delete from it.
   */
  case object BeforeItsDeletes extends ErasurePoint("BeforeItsDeletes")

  /**
   * The rows are deleted from the table of Silver of the source, where it has one, and the
   * control plane does not know: those of Bronze are there still.
   */
  case object AfterSilver extends ErasurePoint("AfterSilver")

  /**
   * The rows are deleted from the table of Bronze too: what Silver set apart of them, and the
   * staging of the source, are as they were.
   */
  case object AfterBronze extends ErasurePoint("AfterBronze")

  /**
   * Everything is deleted, every table has its checkpoint, and the staging is swept: the
   * control plane does not know.
   */
  case object AfterItsDeletes extends ErasurePoint("AfterItsDeletes")

  /** Those of an erasure, in the order that it reaches them. */
  val All: Seq[ErasurePoint] =
    Seq(
      WithItsLeases,
      BeforeItsMarks,
      WithAWritersLease,
      BeforeItsDeletes,
      AfterSilver,
      AfterBronze,
      AfterItsDeletes
    )
}

/**
 * A point of a reset of the state of a sequence (ADR-0037 §9) at which a test may do something:
 * its own. The action says the state to the table of the sequence, in a commit with the points
 * of the LogStore inside it, and then to the control plane, in the transaction that ends it.
 *
 * @param name what a test names it by
 */
sealed abstract class ResetPoint(val name: String) {
  override def toString: String = name
}

object ResetPoint {

  /**
   * The action holds the lease of the sequence, has announced its epoch, and has read what the
   * table has of the sequence. Nothing is said to the table, and the control plane has the
   * state as it was. An action gets here each time that it is tried again.
   */
  case object BeforeItsState extends ResetPoint("BeforeItsState")

  /**
   * The table says the state that the action sets, under the last batch of the sequence that
   * it has, or said it already: the control plane has the state as it was.
   */
  case object AfterItsState extends ResetPoint("AfterItsState")

  /** Those of a reset, in the order that it reaches them. */
  val All: Seq[ResetPoint] = Seq(BeforeItsState, AfterItsState)
}

/**
 * A point of a recovery of the state of a sequence (`OperatorActions.recover`, ADR-0037 §9),
 * at which a test can make it fail or kill its process.
 *
 * @param name what a test names it by
 */
sealed abstract class RecoverPoint(val name: String) {
  override def toString: String = name
}

object RecoverPoint {

  /**
   * The action holds the lease of the sequence, has announced its epoch, and has read what the
   * control plane and the tables have of the sequence. Nothing is said to the table, and the
   * control plane is as it was. An action gets here each time that it is tried again.
   */
  case object BeforeItsState extends RecoverPoint("BeforeItsState")

  /**
   * The table says the state that the action recovers as that of this control plane, or said
   * it already, or the action has nothing to say to it: the control plane is as it was.
   */
  case object AfterItsState extends RecoverPoint("AfterItsState")

  /** Those of a recovery, in the order that it reaches them. */
  val All: Seq[RecoverPoint] = Seq(BeforeItsState, AfterItsState)
}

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

  /**
   * What a compaction does when it reaches a point of its own: it has no batch.
   *
   * @param run the compaction that is there
   */
  def compacting(point: CompactionPoint, run: RunStart): Unit = ()

  /**
   * What a vacuum does when it reaches a point of its own: it has no batch.
   *
   * @param run the vacuum that is there
   */
  def vacuuming(point: VacuumPoint, run: RunStart): Unit = ()

  /**
   * Called when the expiry of a quarantine reaches a point of its own (`ExpiryPoint`), with the
   * run that expires.
   */
  def expiring(point: ExpiryPoint, run: RunStart): Unit = ()

  /**
   * Called when an erasure reaches a point of its own (`ErasurePoint`), with the run that
   * erases.
   */
  def erasing(point: ErasurePoint, run: RunStart): Unit = ()

  /**
   * Called when a reset of the state of a sequence reaches a point of its own (`ResetPoint`),
   * with the run that resets.
   */
  def resetting(point: ResetPoint, run: RunStart): Unit = ()

  /**
   * Called when a recovery of the state of a sequence reaches a point of its own
   * (`RecoverPoint`), with the run that recovers.
   */
  def recovering(point: RecoverPoint, run: RunStart): Unit = ()
}

object FaultHooks {

  val Off: FaultHooks = (_, _) => ()
}
