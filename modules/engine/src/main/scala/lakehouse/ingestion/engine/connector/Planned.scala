package lakehouse.ingestion.engine.connector

import io.circe.{Json, JsonObject}

/**
 * What the plan of a source found: a batch to read, or nothing new, with what the plan saw of
 * the source, which the run that planned nothing records (`ingestion_run.nothing_planned`): a
 * run that ends well with no batch says why, and not only in its log.
 */
sealed trait Planned {

  /** The plan of the batch, if there is one. */
  def batch: Option[Json]
}

object Planned {

  /** A batch to read, as its plan. */
  final case class Batch(plan: Json) extends Planned {
    override def batch: Option[Json] = Some(plan)
  }

  /**
   * Nothing new.
   *
   * @param saw what the plan saw of the source, as its connector names it: no value of a row,
   *   and nothing that is secret. Empty, for a connector that says nothing of it
   */
  final case class NothingNew(saw: JsonObject) extends Planned {
    override def batch: Option[Json] = None
  }

  /** What a plan of `SourceConnector.plan` found, where its connector says nothing more. */
  def of(plan: Option[Json]): Planned = plan.fold[Planned](NothingNew(JsonObject.empty))(Batch)
}
