package lakehouse.ingestion.it.support

import java.util.UUID

import lakehouse.ingestion.engine.delta.CommitMetadata

/**
 * What a batch says of the state of its sequence (ADR-0037 §1), for a batch that a test writes
 * to Bronze by hand, with no run of the engine and no control plane: a writer of Bronze takes no
 * batch without one.
 */
object SaidByHand {

  /** A control plane that is none: no test has one of this identity. */
  val ControlPlane: UUID = UUID.fromString("5a1d0b17-0000-4000-8000-000000000001")

  /** The state of a sequence that has no watermark, as that of a source of files. */
  val NoWatermark: CommitMetadata.State = CommitMetadata.State(ControlPlane, None)
}
