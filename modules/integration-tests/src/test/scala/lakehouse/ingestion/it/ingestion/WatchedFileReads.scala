package lakehouse.ingestion.it.ingestion

import io.circe.Json
import lakehouse.ingestion.core.config.{ConnectorKind, FileConnectorConfig, RootUri, Source}
import lakehouse.ingestion.engine.connector.{
  PlanContext,
  Planned,
  Progress,
  ReadContext,
  ReadResult,
  SourceConnector
}
import lakehouse.ingestion.engine.files.{FileSourceConnector, Landing}

/**
 * The reader of files, as the engine has it, with what a test does to what it reads: each read
 * is given to `around`, which may change how what it kept is let go, and the last one is kept,
 * for the test to let go of too soon, or to look at.
 *
 * @param landing the root of the landing zone, as the suite has it
 */
final class WatchedFileReads(
    landing: RootUri,
    around: ReadResult.Kept => ReadResult.Kept = identity
) extends SourceConnector[FileConnectorConfig] {

  private val files = new FileSourceConnector(new Landing(landing))

  /** The last read, as the engine was given it. */
  @volatile var last: Option[ReadResult.Kept] = None

  override val kind: ConnectorKind = files.kind

  override def plan(
      source: Source,
      config: FileConnectorConfig,
      context: PlanContext
  ): Option[Json] = files.plan(source, config, context)

  override def planned(
      source: Source,
      config: FileConnectorConfig,
      context: PlanContext
  ): Planned = files.planned(source, config, context)

  override def read(
      source: Source,
      config: FileConnectorConfig,
      plan: Json,
      context: ReadContext
  ): ReadResult = {
    val read = around(files.read(source, config, plan, context))
    last = Some(read)
    read
  }

  override def progress(source: Source, config: FileConnectorConfig, plan: Json): Progress =
    files.progress(source, config, plan)

  override def more(source: Source, config: FileConnectorConfig, plan: Json): Option[Json] =
    files.more(source, config, plan)

  override def again(source: Source, config: FileConnectorConfig, plan: Json): Json =
    files.again(source, config, plan)
}
