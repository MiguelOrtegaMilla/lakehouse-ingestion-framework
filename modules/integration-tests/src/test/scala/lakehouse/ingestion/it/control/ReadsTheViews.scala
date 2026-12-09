package lakehouse.ingestion.it.control

import scala.util.Using

import lakehouse.ingestion.it.support.ControlPlaneSchema

/**
 * What a suite reads of the views of lineage and observability, as the role that reads them
 * alone (`ingest_reader`, discovery §17, P11.5).
 */
trait ReadsTheViews { this: ControlPlaneSuite =>

  /** The rows of a query, each value as text, read as `ingest_reader`. */
  protected def read(sql: String, parameters: AnyRef*): Seq[Seq[String]] =
    Using.resource(pg.connect("ingest_reader", ControlPlaneSchema.Database))(
      ControlPlaneSchema.query(_, sql, parameters: _*)
    )
}
