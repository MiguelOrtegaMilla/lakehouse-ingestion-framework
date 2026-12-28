package lakehouse.ingestion.engine.delta

import java.util.UUID

import scala.util.Try

import io.circe.{Json, JsonObject}
import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.core.control.{BatchSeq, RunId, TxnAppId}
import lakehouse.ingestion.engine.control.StoredJson
import lakehouse.ingestion.logstore.CommitContext

/**
 * What a sequence says of itself to the table that it writes (ADR-0037 §1): the batch that said
 * it, the state of the sequence before that batch and once it is committed, and whose it is.
 *
 * @param controlPlane the identity of the control plane that said it (ADR-0037 §8)
 * @param run the run that said it: a control plane takes a state for its own only if it has
 *   that run
 * @param batch the batch that said it: the last one of the sequence that wrote anything to the
 *   lake
 * @param before the state of the sequence before that batch, as its layer writes it
 * @param after the state of the sequence once that batch is committed
 * @param backfill for the sequence of a backfill alone: its range and the length of its
 *   chunks, as they were fixed when it was created
 */
final case class SequenceState(
    controlPlane: UUID,
    run: RunId,
    batch: BatchSeq,
    before: Json,
    after: Json,
    backfill: Option[Json] = None
)

object SequenceState {

  /** The version of the document: another is not read. */
  val Format = 1

  private val FormatField = "format"
  private val ControlPlane = "control_plane"
  private val Run = "run"
  private val Batch = "batch"
  private val Before = "before"
  private val After = "after"
  private val Backfill = "backfill"

  /** The document as it is said to a table: one line, its fields in one order. */
  def render(state: SequenceState): String =
    Json
      .fromJsonObject(
        JsonObject.fromIterable(
          Seq(
            FormatField -> Json.fromInt(Format),
            ControlPlane -> Json.fromString(state.controlPlane.toString),
            Run -> Json.fromString(state.run.toString),
            Batch -> Json.fromLong(state.batch.value),
            Before -> state.before,
            After -> state.after
          ) ++ state.backfill.map(Backfill -> _)
        )
      )
      .noSpaces

  /**
   * @return the state that a document says, or why it says none: it is not of this format, or
   *   lacks what a state has. The reason never repeats the document
   */
  def parse(text: String): Either[String, SequenceState] =
    for {
      document <- StoredJson.parse(text)
      fields <- document.asObject.toRight("it is not an object")
      format <- fields(FormatField).flatMap(_.asNumber).flatMap(_.toInt).toRight("it has no format")
      _ <- Either.cond(format == Format, (), s"its format is $format, and $Format is read")
      controlPlane <- textOf(fields, ControlPlane).flatMap { id =>
        Try(UUID.fromString(id)).toOption.toRight(s"its $ControlPlane is not an identity")
      }
      run <- textOf(fields, Run).flatMap(RunId.parse(_).left.map(_ => s"its $Run is not a run"))
      batch <- fields(Batch)
        .flatMap(_.asNumber)
        .flatMap(_.toLong)
        .toRight(s"it has no $Batch")
        .flatMap(BatchSeq.of(_).left.map(_ => s"its $Batch is not the number of a batch"))
      before <- fields(Before).toRight(s"it has no $Before")
      after <- fields(After).toRight(s"it has no $After")
    } yield SequenceState(controlPlane, run, batch, before, after, fields(Backfill))

  private def textOf(fields: JsonObject, name: String): Either[String, String] =
    fields(name).flatMap(_.asString).toRight(s"it has no $name")
}

/**
 * Where the state of a sequence is kept in the table that it writes, and how it is said there
 * (ADR-0037 §5). Nothing of what keeps it is in this interface: a table of Delta has it in a
 * domain of its metadata, said by a commit of Delta Kernel (`KernelSequenceStates`), and a table
 * of state apart is what another implementation would be.
 *
 * '''A state is said in place of the one that was read, or not at all.''' Whoever says a state
 * names the one that it read of the sequence, or that it read none. If the table has another by
 * then, nothing is said, and the answer has what is there: two writers of one sequence, of two
 * control planes or of one and a copy of it, meet here before either has written anything else
 * (ADR-0037 §2, §8).
 *
 * '''The transaction of a batch is what commits it''', and it is in the commit of its rows,
 * which is not made here. But for a batch that writes nothing else to the lake, whose
 * transaction and state are one commit (`commitAlone`, ADR-0037 §3).
 *
 * Every commit is made inside the context of the run that asks (`CommitContext`), so that the
 * LogStore of the engine holds it to the epoch of its lease as it holds a commit of rows.
 */
trait SequenceStates {

  /**
   * The state of a sequence as its table has it (ADR-0037 §2), with nothing scanned.
   *
   * @throws lakehouse.ingestion.engine.failure.RunFailedException a permanent failure, for a
   *   table that forgets its transactions (ADR-0037 §11)
   */
  def read(table: TableLocation, sequence: TxnAppId): SequenceStates.Read

  /**
   * Says `state` for `sequence`, in a commit with nothing else, if the table has `inPlaceOf` for
   * it when the commit is made.
   *
   * @param inPlaceOf the state that whoever asks read of the sequence; none, if it read none
   * @param by the run that says it
   * @throws IllegalStateException for a table that does not keep the state of its sequences:
   *   whoever asks has read it, and the commit would change what the table is
   */
  def say(
      table: TableLocation,
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState],
      by: CommitContext
  ): SequenceStates.Answer

  /**
   * Commits the batch of `state` with nothing else: its transaction and its state in one commit,
   * with no row, on the same condition as `say`. It is the whole of a batch that writes nothing
   * else to the lake.
   */
  def commitAlone(
      table: TableLocation,
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState],
      by: CommitContext
  ): SequenceStates.Answer

  /**
   * The sequences that have a state in a table, in the order of their names: those of every
   * source that writes it, and of each of their backfills. None, for a table that is not there.
   */
  def sequencesIn(table: TableLocation): Vector[TxnAppId]
}

object SequenceStates {

  /** What a table has for a sequence: a state, or a document that is none (and why). */
  type Found = Option[Either[String, SequenceState]]

  /** The state of a sequence as its table has it (ADR-0037 §2). */
  sealed trait Read

  object Read {

    /** There is no table. */
    case object NoTable extends Read

    /** The table keeps the state of its sequences, and has none of this one: it wrote nothing. */
    case object Beginning extends Read

    /** The batch that said the state is committed: the state of the sequence is its `after`. */
    final case class After(said: SequenceState) extends Read

    /**
     * The batch that said the state is not committed: its rows are not in the table, and the
     * state of the sequence is its `before`.
     */
    final case class Before(said: SequenceState) extends Read

    /** The table has no state of the sequence that can be read, and why. */
    final case class Unreadable(why: String) extends Read
  }

  /** What came of saying a state. */
  sealed trait Answer

  object Answer {

    /**
     * It is said, at `version` of the table.
     *
     * @param lost how many times another writer took the version that was asked for first
     */
    final case class Said(version: Long, lost: Int) extends Answer

    /** The table has another state for the sequence than the one named: nothing was said. */
    final case class Anothers(found: Found) extends Answer

    /**
     * Other writers took every version that was asked for, `times` times over: nothing was
     * said, and the table may be asked again.
     */
    final case class VersionLost(times: Int) extends Answer

    /**
     * The epoch of the run that asks is no longer the one in force for its lease: nothing was
     * said, and the run has lost its turn.
     *
     * @param refusal what the LogStore refused the commit with
     */
    final case class OutOfTurn(refusal: Throwable) extends Answer

    /** The table has the transaction of the batch already (`commitAlone`): nothing was said. */
    case object AlreadyCommitted extends Answer
  }

  /**
   * The state of a sequence by what its table has (ADR-0037 §2), with no I/O.
   *
   * @param keeps whether the table keeps the state of its sequences
   * @param found what the table has for the sequence
   * @param transaction the last transaction of the sequence that the table has committed
   */
  def reading(keeps: Boolean, found: Found, transaction: Option[Long]): Read =
    (found, transaction) match {
      case (None, None) =>
        if (keeps) Read.Beginning
        else Read.Unreadable("the table does not keep the state of the sequences that write it")
      case (None, Some(last)) =>
        Read.Unreadable(s"the table has the batch $last of the sequence, and no state of it")
      case (Some(Left(why)), _) =>
        Read.Unreadable(s"what the table has for the sequence is no state: $why")
      case (Some(Right(said)), Some(last)) if last > said.batch.value =>
        Read.Unreadable(
          s"the table has the batch $last of the sequence, and its state is of the batch " +
            s"${said.batch}"
        )
      case (Some(Right(said)), Some(last)) if last == said.batch.value => Read.After(said)
      case (Some(Right(said)), _) => Read.Before(said)
    }

  /** Under what name a sequence has its state in its table. */
  def nameOf(sequence: TxnAppId): String = Prefix + sequence.value

  /** The sequence that has its state under a name, if the name is of one. */
  def sequenceOf(name: String): Option[TxnAppId] =
    Option
      .when(name.startsWith(Prefix))(name.drop(Prefix.length))
      .flatMap(TxnAppId.parse(_).toOption)

  private val Prefix = "lakehouse.ingestion/"
}
