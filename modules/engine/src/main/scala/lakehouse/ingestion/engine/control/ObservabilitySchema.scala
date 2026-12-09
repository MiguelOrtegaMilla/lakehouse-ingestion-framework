package lakehouse.ingestion.engine.control

/**
 * The schema of the views that lineage and observability are read by (discovery §17, P11.5):
 * views over the control plane, and over the coordination of commits where the two schemas are
 * in one database, read by a role that reads them and nothing else (`ingest_reader`).
 *
 * Nothing of the application reads them: they are for whoever looks at a deployment, an
 * operator or a dashboard. Their migrations are applied after those of the two other schemas,
 * against the database of the control plane, by the role that owns all three, whose privileges
 * the views read the tables of the others with.
 */
object ObservabilitySchema {

  val Name = "observability"

  /** The version of the schema that this application was built for: its last migration. */
  val Version = 2

  /** Where the migrations of the schema are, on the classpath of whatever applies them. */
  val Migrations = "classpath:db/migration/observability"
}
