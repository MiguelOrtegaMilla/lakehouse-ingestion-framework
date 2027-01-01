package lakehouse.ingestion.engine.delta

import java.util.UUID

import scala.util.control.ControlThrowable

import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.core.control.PlannedBatch
import lakehouse.ingestion.engine.control.{ControlDatabase, Recoveries, Runs}

/**
 * Whose a batch is that a table has under its number (ADR-0037 §8, §10): the one rule of it,
 * for the run that finds its batch written and takes it for its sequence's
 * (`IngestionService`), and for the recovery of the state of a sequence, which asks what that
 * run would answer (`StateRecovery`).
 *
 * Delta skips a write under a number that a table has, and a run commits such a batch in the
 * control plane with nothing written. The batch is its sequence's only where its commit says a
 * run that this control plane has, and, in the table of the rows, the state of the sequence
 * with this control plane. Another control plane over the lake, or a copy of this one that was
 * restored while the original went on, plans the same numbers, and its batch is not this
 * one's: the same number is other rows. A copy has the runs that the original had when it was
 * taken, so the run is also to be the one that planned the batch or one of its sequence that
 * took the lease after it, by its epoch, and the state that the commit says, the one that the
 * plan of the batch gives.
 *
 * A commit that the log of the table no longer keeps says nothing. For the table of the rows,
 * the state of the sequence that was saved in the table says whose the batch is, if it names
 * the batch (ADR-0037 §2); for a quarantine nothing does.
 *
 * '''A batch that an operator answered for''' (`Recoveries.answered`, ADR-0037 §9) is its
 * sequence's in every table that has it: the operator took the tables over for this control
 * plane, with the batch planned, where nothing said whose it was.
 *
 * @param controlPlane the identity of this control plane, asked when it is first needed
 */
final class WhoseBatch(
    database: ControlDatabase,
    tables: DeltaTableTransactions,
    states: SequenceStates,
    controlPlane: () => UUID
) {
  import WhoseBatch.Not

  /**
   * Why `batch`, which the table at `in` has under its number, is not taken for its
   * sequence's; none, if it is.
   *
   * @param ofItsRows whether `in` is the table of the rows of the batch, whose commit says the
   *   state of its sequence: a quarantine, and where a batch keeps its rows, are held by the
   *   run of the commit alone
   * @param after the state that the plan of the batch gives, asked only where a commit says one
   */
  def notOf(
      in: TableLocation,
      batch: PlannedBatch,
      ofItsRows: Boolean,
      after: => CommitMetadata.State
  ): Option[String] =
    if (database.run(Recoveries.answered(_, batch.id))) None
    else
      try {
        def notTaken(why: String): Nothing = throw new Not(why)
        val controlPlane = this.controlPlane()
        val held = tables.commit(in, batch.id)
        val whose = held match {
          case Some(commit) =>
            val at = s"its commit, at version ${commit.version},"
            val run = commit.run.getOrElse(notTaken(s"$at does not say the run that wrote it"))
            if (ofItsRows && commit.state.isEmpty)
              notTaken(s"$at says no state of its sequence that can be read")
            (commit.state.map(_.controlPlane), run)
          case None if ofItsRows =>
            states.read(in, batch.id.app) match {
              case SequenceStates.Read.Saved(saved) if saved.batch.contains(batch.id.seq) =>
                (Some(saved.state.controlPlane), saved.run)
              case _ =>
                notTaken(
                  "no commit that its log still keeps holds it, nor does a state of the " +
                    "sequence that was saved in the table name it: nothing says whose it is"
                )
            }
          case None =>
            notTaken("no commit that its log still keeps holds it: nothing says whose it is")
        }
        whose match {
          case (Some(another), _) if another != controlPlane =>
            notTaken(s"it is of the control plane $another, and this one is $controlPlane")
          case (_, run) =>
            database.run(Runs.find(_, run)) match {
              case None =>
                notTaken(s"it is of the run $run, which this control plane does not have")
              case Some(writer) if writer.start.id == batch.plannedBy => ()
              // A batch is written by a run of its sequence that plans batches: the epoch of
              // any other run is that of another lease, and says nothing here.
              case Some(writer) if writer.txnAppId != batch.id.app || !writer.start.kind.plans =>
                notTaken(
                  s"it is of the run $run, which is no run that writes the batches of " +
                    s"${batch.id.app}: a ${writer.start.kind} run of ${writer.txnAppId}"
                )
              // A copy of a control plane has the runs that the original had when it was
              // taken, and each of the two plans its own batch under the next number. A batch is
              // written by the run that planned it or by one that found it planned, and so took
              // the lease of the sequence after the one that planned: by no run of an epoch
              // before. Each taking of a lease counts one epoch more, and an epoch is never
              // lowered (ADR-0036), so the order is that of the takings, whatever a clock said
              // of when a run started or a batch was planned: a clock steps back.
              case Some(writer) =>
                val planner = database.run(Runs.find(_, batch.plannedBy)).flatMap(_.epoch)
                val after =
                  for (its <- writer.epoch; planned <- planner) yield its.value > planned.value
                if (!after.contains(true))
                  notTaken(
                    s"it is of the run $run, which did not plan the batch and did not take the " +
                      s"lease of its sequence after the run ${batch.plannedBy}, which planned " +
                      s"it (the epochs ${writer.epoch.fold("none")(_.toString)} and " +
                      s"${planner.fold("none")(_.toString)}): what it wrote under this number " +
                      "is a batch of another plan"
                  )
            }
        }
        // And of which plan, where the commit says it: the state after the batch is of its plan
        // alone, and a batch of another plan under this number says another. The control plane
        // would record one state for the batch, and its table say another.
        for {
          commit <- held if ofItsRows
          said <- commit.state if said != after
        } notTaken(
          s"its commit, at version ${commit.version}, says another state of its sequence than " +
            "the plan of the batch gives: what was written under this number is a batch of " +
            "another plan"
        )
        None
      } catch { case not: Not => Some(not.why) }
}

object WhoseBatch {

  // Why a batch is not taken, out of the middle of the rule.
  final private class Not(val why: String) extends ControlThrowable
}
