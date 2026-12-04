package lakehouse.ingestion.engine.delta

import java.time.Instant

import scala.util.Try

import io.circe.Json
import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{BatchId, RunId}
import lakehouse.ingestion.engine.control.StoredJson

/**
 * What a commit of the engine says of itself, in the `userMetadata` of the commit (ADR-0005 §3,
 * step 5): the batch that it is the write of, and the run that made it. It is what
 * `DESCRIBE HISTORY` shows next to each version, for whoever reads the history of a table.
 *
 * It describes a commit, and decides nothing. Any writer of a table sets the `userMetadata` of
 * its commits as it likes, so the engine does not read it back: whether a batch is in a table,
 * and at which version, is asked of the transaction that Delta records with the write
 * (`DeltaTableTransactions`).
 *
 * The batch is said whole, by the name of its sequence and its number. ADR-0005 lists the
 * number and the source, which do not tell a batch from the chunk of a backfill with the same
 * number: a backfill has a sequence of its own on the same table (ADR-0005 §2).
 *
 * The commit of rows that change their table, or that leave part of a read out of it, says what
 * (ADR-0025 §11): atomic with the rows, and exact even where the run dies before its state is
 * committed. Names and types alone, and never a value.
 *
 * @param run the attempt that wrote the commit, which need not be the run that commits the
 *   batch in the control plane
 * @param schema what the rows change of the schema of the table; said only where there is
 *   something to say
 * @param sourceClock what the source said the time was when it was asked for what the rows of
 *   the commit are made of, for the commit of a reconciliation (ADR-0028 §8): what it marks is
 *   true of the source at that moment. Said only by a commit that has one
 */
final case class CommitMetadata(
    run: RunId,
    source: SourceId,
    batch: BatchId,
    schema: SchemaChange = SchemaChange.Unchanged,
    sourceClock: Option[Instant] = None,
    plan: Option[String] = None
) {

  /** As it is written in a commit: one line of JSON, with these names, in this order. */
  def text: String = Json
    .fromFields(
      Seq(
        "run_id" -> Json.fromString(run.toString),
        "source_id" -> Json.fromString(source.value),
        "txn_app_id" -> Json.fromString(batch.app.value),
        "batch_seq" -> Json.fromLong(batch.seq.value)
      ) ++ Option.when(!schema.isEmpty)("schema" -> schema.json) ++
        sourceClock.map(at => "source_clock" -> Json.fromString(at.toString)) ++
        plan.map(of => "plan" -> Json.fromString(of))
    )
    .noSpaces
}

object CommitMetadata {

  /** The option of a write to Delta that sets the `userMetadata` of its commit, and of no other. */
  val WriteOption = "userMetadata"

  /**
   * What a commit says that its source said the time was (`sourceClock`), where it says it as
   * the engine writes it. It is asked of the commit that holds the transaction of a batch alone,
   * which a run of its sequence wrote under its lease: any other commit of a table says of
   * itself what its writer likes, and is not asked.
   *
   * @param text the `userMetadata` of a commit
   */
  def sourceClockOf(text: String): Option[Instant] =
    StoredJson
      .parse(text, Said)
      .toOption
      .flatMap(_.hcursor.get[String]("source_clock").toOption)
      .flatMap(said => Try(Instant.parse(said)).toOption)

  /** What a commit says its rows were made of: the fingerprint of the plan of its batch. */
  def planOf(text: String): Option[String] =
    StoredJson.parse(text, Said).toOption.flatMap(_.hcursor.get[String]("plan").toOption)

  /** The run that a commit says wrote it. */
  def runOf(text: String): Option[RunId] =
    StoredJson
      .parse(text, Said)
      .toOption
      .flatMap(_.hcursor.get[String]("run_id").toOption)
      .flatMap(said => Try(java.util.UUID.fromString(said)).toOption)
      .flatMap(RunId.of(_).toOption)

  // What a commit says of itself is a line of a few fields.
  private val Said = StoredJson.Limits.copy(maxCodePoints = 64 * 1024, maxDepth = 8)
}
