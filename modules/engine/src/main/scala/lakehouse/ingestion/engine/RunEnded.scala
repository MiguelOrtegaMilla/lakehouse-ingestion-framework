package lakehouse.ingestion.engine

import lakehouse.ingestion.core.control.{FailureClass, RunId, RunStatus}
import lakehouse.ingestion.engine.control.LeasedRun
import org.slf4j.{Logger, LoggerFactory, MDC}

/**
 * The line that ends the log of a run (discovery §15): how the run ended, in fields that a tool
 * of logs filters and alerts on without reading the message.
 *
 *  - `event.outcome`, the field of ECS: `success`, `failure` or `unknown`. A run that was
 *    skipped is `unknown`: it is not a failure (§14.1), and not a success either, so that a
 *    source that is skipped every time does not look sound. So is a run that could not learn
 *    whether the transaction that ends it as succeeded was committed (ADR-0022 §6).
 *  - `run_status`: the status of the row of the run, as this process learned it from the
 *    transaction that ended it (`LeasedRun.learned`), by the names of `observability.runs`: the
 *    row has it, and keeps it (D-030). None, where the process did not learn it.
 *  - `error_class`: the class of the failure that the run ended with, where it failed, by the
 *    names of `observability.runs`.
 *
 * It is written once for each run that ends with an outcome, in the context of the run
 * (`LogContext.ofRun`), at INFO, by a logger of its own: the failure itself is logged where it
 * is classified, as an error, with its stack. A process that dies leaves none, and neither does
 * a run that fails before it is recorded with what nothing classified. No value of a source is
 * in it.
 */
object RunEnded {

  /** The names of the fields, as the context of the line has them, and its log writes them. */
  val Outcome = "event.outcome"
  val Status = "run_status"
  val ErrorClass = "error_class"

  /** The values of `event.outcome` of ECS. */
  sealed abstract class EventOutcome(val name: String) {
    override def toString: String = name
  }

  object EventOutcome {
    case object Success extends EventOutcome("success")
    case object Failure extends EventOutcome("failure")
    case object Unknown extends EventOutcome("unknown")
  }

  /** What the line says of how a run ended. */
  final case class Said(
      outcome: EventOutcome,
      status: Option[RunStatus],
      failure: Option[FailureClass]
  ) {
    def message(run: RunId): String =
      s"the run $run ended: $outcome" +
        status.fold("; how its row ended is not known to it")(status => s"; its row says $status") +
        failure.fold("")(failure => s"; it failed ($failure)")
  }

  /** A run that was skipped: another run holds its lease, or a compaction waits for it. */
  val Skipped: Said = Said(EventOutcome.Unknown, Some(RunStatus.SkippedLocked), None)

  /**
   * A run that failed before it held its lease: the control plane could not be asked. It has no
   * row that it knows of.
   */
  def unopened(failure: FailureClass): Said = Said(EventOutcome.Failure, None, Some(failure))

  /**
   * A run that held its lease: one that ended well, where `failure` is none, and one that failed
   * with it otherwise; with its row as the transactions that end it learned it.
   */
  def of(failure: Option[FailureClass], learned: LeasedRun.Learned): Said = {
    val status = learned match {
      case LeasedRun.Learned.Ended(status) => Some(status)
      case _ => None
    }
    failure match {
      case None => Said(EventOutcome.Success, status, None)
      // It was ending as succeeded, and does not know whether it did.
      case Some(failure) if learned == LeasedRun.Learned.NoAnswer(RunStatus.Succeeded) =>
        Said(EventOutcome.Unknown, None, Some(failure))
      case Some(failure) => Said(EventOutcome.Failure, status, Some(failure))
    }
  }

  /** The logger of the line: one name for every kind of run, to filter on. */
  val log: Logger = LoggerFactory.getLogger("lakehouse.ingestion.engine.RunEnded")

  /**
   * Writes the line that ends the log of `run`, on the thread of the run, within its context:
   * the fields are in the context of this line, and of no other.
   */
  def say(run: RunId, said: Said): Unit = {
    val fields =
      Seq(Outcome -> Some(said.outcome.name)) ++
        Seq(Status -> said.status.map(_.name), ErrorClass -> said.failure.map(_.name))
    try {
      fields.foreach { case (field, value) => value.foreach(MDC.put(field, _)) }
      log.info(said.message(run))
    } finally fields.foreach { case (field, _) => MDC.remove(field) }
  }
}
