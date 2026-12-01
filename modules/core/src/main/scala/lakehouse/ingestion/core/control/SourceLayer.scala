package lakehouse.ingestion.core.control

import lakehouse.ingestion.core.config.{ConfigVersion, RelativePath, Source}

/**
 * What a layer is for a source, said of its configuration alone (ADR-0008, ADR-0028 §1): where
 * the sequences of the source in the layer write their rows, and which changes of its
 * configuration what the layer has of it cannot follow. It is asked by whatever acts on a
 * sequence by its layer, a run and an action of an operator alike, so that the two never give
 * one layer two answers.
 */
object SourceLayer {

  /**
   * The table of `source` in `layer`, relative to the lake: none for a source that has none
   * there. A source always has a table of Bronze, and one of Silver if it says so
   * (`targets.silver`).
   */
  def table(source: Source, layer: Layer): Option[RelativePath] = layer match {
    case Layer.Bronze => Some(source.targets.bronze.table)
    case Layer.Silver => source.targets.silver.map(_.table)
  }

  /**
   * Whether `change` is one that what `layer` has of its source cannot follow (ADR-0007,
   * ADR-0028 §13). A change may be of both layers, and a run into one is refused for its own
   * and for no other.
   */
  def cannotFollow(change: ConfigVersion.BreakingChange, layer: Layer): Boolean = layer match {
    case Layer.Bronze => change.breaksBronze
    case Layer.Silver => change.breaksSilver
  }
}
