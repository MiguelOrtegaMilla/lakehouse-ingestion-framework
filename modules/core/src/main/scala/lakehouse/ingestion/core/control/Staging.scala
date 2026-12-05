package lakehouse.ingestion.core.control

import lakehouse.ingestion.core.config.{RelativePath, SourceId}

/**
 * The staging of a source: where a batch of a layer keeps the rows that it makes, while it is
 * written, so that what it counts, what it sets apart and what it writes are of the same rows,
 * whichever run finishes it.
 *
 * It is a table of the lake, one for each source and layer, under a directory that is the
 * engine's own (`RelativePath.Staging`). It holds the rows of one batch at a time, the one that
 * is planned, written whole in one commit under the transaction of the batch; and nothing, once
 * that batch is committed or given up. It is no table that a batch says it wrote, and nothing of
 * the control plane names it.
 *
 * Its rows are those of their layer, with what the layer masks masked; and the rows that the
 * batch sets apart, whole, as the quarantine of the batch will have them: what a source holds,
 * its personal data among it, for as long as its batch is being written.
 */
object Staging {

  /** `_staging/<layer>/<source_id>`, relative to the lake. */
  def table(source: SourceId, layer: Layer): RelativePath =
    RelativePath
      .parse(s"${layer.name}/${source.value}")
      .map(RelativePath.staging)
      .fold(
        // The id of a source is a segment of a path by its own grammar, and so is a layer.
        reason => throw new IllegalStateException(s"the staging of $source/$layer $reason"),
        identity
      )
}
