package lakehouse.ingestion.engine.delta

import java.util.UUID

import scala.util.Try

import io.circe.{Json, JsonObject}
import lakehouse.ingestion.core.config.TableLocation
import lakehouse.ingestion.core.control.{BatchSeq, RunId, TxnAppId}
import lakehouse.ingestion.engine.control.StoredJson
import lakehouse.ingestion.logstore.CommitContext

/**
 * The state of a sequence as it is saved in the table that the sequence writes (ADR-0037 §2).
 *
 * The state of a sequence is in the commit of the rows of its last batch (§1), which Delta
 * cleans out of the log of its table in time. What is saved lasts as long as the table: the
 * state that a commit said, before that commit leaves the log, or one that an action of an
 * operator set (§9).
 *
 * '''It counts only for the batch that it names.''' A saved state of the batch 5 in a table
 * whose last batch of the sequence is 7 says nothing of the sequence: it is a state of before.
 * That is what keeps a state that was saved from ever being taken for a later one
 * (`SequenceStates.reading`).
 *
 * @param batch the batch whose state it is: the last batch of the sequence that its table had
 *   when this was said. None, for a sequence that had no batch there
 * @param state the state of the sequence after that batch, with the control plane whose it is:
 *   that of the commit of the batch, for a state that was saved; that of the action, for one
 *   that an action set (§10)
 * @param run the run whose it is, as the control plane is: a control plane takes a state for
 *   its own only if it has that run
 * @param from where it was taken from
 * @param savedBy for a state that was saved, who said it to the table; none, for one that an
 *   action set, which says its own
 */
final case class SequenceState(
    batch: Option[BatchSeq],
    state: CommitMetadata.State,
    run: RunId,
    from: SequenceState.From,
    savedBy: Option[SequenceState.Saver] = None
) {
  require(
    savedBy.nonEmpty == from.saved,
    s"a state taken from ${from.name} " +
      (if (from.saved) "says who saved it" else "is said by the action that set it")
  )
}

object SequenceState {

  /** The version of the document: another is not read. */
  val Format = 1

  /**
   * Where a saved state was taken from (ADR-0037 §2).
   *
   * @param saved whether it is a state that was saved, and not one that an action set
   */
  sealed abstract class From(val name: String, val saved: Boolean)

  object From {

    /** What the commit of the batch says. */
    case object Commit extends From("commit", saved = true)

    /** The state that a `reset-state` set. */
    case object ResetState extends From("reset-state", saved = false)

    /** The state that a `recover-state` took the table over with. */
    case object RecoverState extends From("recover-state", saved = false)

    val all: Seq[From] = Seq(Commit, ResetState, RecoverState)

    def parse(name: String): Option[From] = all.find(_.name == name)
  }

  /** Who said a state that was saved: a control plane, and a run of it. */
  final case class Saver(controlPlane: UUID, run: RunId)

  private val FormatField = "format"
  private val Batch = "batch"
  private val State = "state"
  private val Backfill = "backfill"
  private val ControlPlane = "control_plane"
  private val Run = "run"
  private val FromField = "from"
  private val SavedBy = "saved_by"

  /** The document as it is said to a table: one line, its fields in one order. */
  def render(saved: SequenceState): String =
    Json
      .fromJsonObject(
        JsonObject.fromIterable(
          Seq(
            FormatField -> Json.fromInt(Format),
            Batch -> saved.batch.fold(Json.Null)(number => Json.fromLong(number.value)),
            State -> saved.state.after
          ) ++ saved.state.ofItsBackfill.map(Backfill -> _) ++ Seq(
            ControlPlane -> Json.fromString(saved.state.controlPlane.toString),
            Run -> Json.fromString(saved.run.toString),
            FromField -> Json.fromString(saved.from.name)
          ) ++ saved.savedBy.map(by =>
            SavedBy -> Json.obj(
              ControlPlane -> Json.fromString(by.controlPlane.toString),
              Run -> Json.fromString(by.run.toString)
            )
          )
        )
      )
      .noSpaces

  /**
   * @return the state that a document says, or why it says none: it is not of this format, or
   *   lacks what a saved state has, or says it another way than `render` writes it. The reason
   *   never repeats the document
   */
  def parse(text: String): Either[String, SequenceState] =
    for {
      document <- StoredJson.parse(text)
      fields <- document.asObject.toRight("it is not an object")
      format <- fields(FormatField).flatMap(_.asNumber).flatMap(_.toInt).toRight("it has no format")
      _ <- Either.cond(format == Format, (), s"its format is $format, and $Format is read")
      batch <- fields(Batch).toRight(s"it has no $Batch").flatMap {
        case none if none.isNull => Right(None)
        case number =>
          number.asNumber
            .flatMap(_.toLong)
            .toRight(s"its $Batch is no number")
            .flatMap(BatchSeq.of(_).left.map(_ => s"its $Batch is not the number of a batch"))
            .map(Some(_))
      }
      root = document.hcursor
      state <- CommitMetadata.State
        .of(root.downField(ControlPlane), root.downField(State), root.downField(Backfill))
        .toRight(s"it has no $State with its $ControlPlane that is read")
      run <- runOf(fields, Run)
      from <- textOf(fields, FromField).flatMap(name =>
        From.parse(name).toRight(s"it is taken $FromField nothing that is known")
      )
      savedBy <- fields(SavedBy) match {
        case None => Right(None)
        case Some(by) =>
          for {
            who <- by.asObject.toRight(s"its $SavedBy is not an object")
            plane <- textOf(who, ControlPlane).flatMap(identityOf)
            saver <- runOf(who, Run)
          } yield Some(Saver(plane, saver))
      }
      _ <- Either.cond(
        savedBy.nonEmpty == from.saved,
        (),
        if (from.saved) s"it does not say who saved it ($SavedBy)"
        else s"it says who saved it ($SavedBy), and is taken $FromField ${from.name}"
      )
    } yield SequenceState(batch, state, run, from, savedBy)

  private def textOf(fields: JsonObject, name: String): Either[String, String] =
    fields(name).flatMap(_.asString).toRight(s"it has no $name")

  private def runOf(fields: JsonObject, name: String): Either[String, RunId] =
    textOf(fields, name).flatMap(RunId.parse(_).left.map(_ => s"its $name is not a run"))

  private def identityOf(text: String): Either[String, UUID] =
    Try(UUID.fromString(text)).toOption
      .filter(_.toString == text)
      .toRight(s"its $ControlPlane is not an identity")
}

/**
 * Where the state of a sequence is saved in the table that it writes, and how it is said there
 * (ADR-0037 §2, §6). Nothing of what keeps it is in this interface: a table of Delta has it in a
 * domain of its metadata, said by a commit of Delta Kernel (`KernelSequenceStates`), and a table
 * of state apart is what another implementation would be.
 *
 * '''The state of a sequence is not here, but for what was saved.''' It is in the commit of the
 * rows of its last batch (§1), which this does not read: what a table says of a sequence is
 * what is saved here if it names the last batch of the sequence, and what that commit says if
 * not (§3). Nothing here commits a batch.
 *
 * '''A state is said in place of the one that was read, or not at all.''' Whoever says a state
 * names the one that it read of the sequence, or that it read none. If the table has another by
 * then, nothing is said, and the answer has what is there: a state that is saved never takes the
 * place of one that an action set meanwhile, nor one action that of another (§2).
 *
 * Every commit is made inside the context of the run that asks (`CommitContext`), so that the
 * LogStore of the engine holds it to the epoch of its lease as it holds a commit of rows.
 */
trait SequenceStates {

  /**
   * What a table has saved of a sequence, and whether it is the state of the sequence, by the
   * last batch of the sequence that the table has (ADR-0037 §3). Nothing is scanned, and no
   * commit is read.
   *
   * @throws lakehouse.ingestion.engine.failure.RunFailedException a permanent failure, for a
   *   table that forgets its transactions (ADR-0037 §13)
   * @throws SequenceStates.StorageFailedException the storage of the table failed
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
   * @throws SequenceStates.StorageFailedException the storage of the table failed: the state
   *   may be said, or not
   */
  def say(
      table: TableLocation,
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState],
      by: CommitContext
  ): SequenceStates.Answer

  /**
   * Says the states of several sequences of a table in one commit with nothing else, if the
   * table has for each the state that is named for it when the commit is made: all of them
   * are said, or none is. It is how the states of the sequences of a table are saved
   * (ADR-0037 §2), with one commit for the table, however many sequences write it.
   *
   * @param saying each sequence once, with its state and the one that whoever asks read of it
   * @return `Anothers`, with what the table has for the first sequence that has another state
   *   than the one named: nothing was said, of that sequence or of any other
   * @throws IllegalArgumentException for no sequence, or for one named twice
   * @throws IllegalStateException as `say`
   * @throws SequenceStates.StorageFailedException as `say`
   */
  def sayAll(
      table: TableLocation,
      saying: Seq[SequenceStates.Saying],
      by: CommitContext
  ): SequenceStates.Answer
}

object SequenceStates {

  /** What a table has saved for a sequence: a state, or a document that is none (and why). */
  type Found = Option[Either[String, SequenceState]]

  /**
   * A state to say for a sequence.
   *
   * @param inPlaceOf the state that whoever asks read of the sequence; none, if it read none
   */
  final case class Saying(
      sequence: TxnAppId,
      state: SequenceState,
      inPlaceOf: Option[SequenceState]
  )

  /** What a table has saved of a sequence, by the last batch of it that the table has. */
  sealed trait Read

  object Read {

    /** There is no table. */
    case object NoTable extends Read

    /**
     * The table has no batch of the sequence, and nothing saved of it: the sequence wrote
     * nothing there.
     */
    case object Beginning extends Read

    /**
     * What is saved is the state of the sequence: it names the last batch of the sequence that
     * the table has, or no batch where the table has none of it.
     */
    final case class Saved(said: SequenceState) extends Read

    /**
     * The table has the batch `last` of the sequence, and nothing saved that names it: the
     * state of the sequence is what the commit of that batch says, while the log keeps it.
     *
     * @param before what is saved of a batch before, which says nothing of the sequence now
     */
    final case class InItsCommit(last: Long, before: Option[SequenceState]) extends Read

    /**
     * The table does not keep the state of the sequences that write it (ADR-0037 §5): one that
     * an earlier version of the engine made, or that the engine did not make. Nothing is asked
     * of it, and nothing is said to it.
     */
    case object NotKept extends Read

    /**
     * The table has no state of the sequence that can be read, and why.
     *
     * @param saved the state that is saved, where it is one and cannot be that of the sequence:
     *   it names a batch that the table does not have. An action that sets the state of the
     *   sequence says its own in place of it; none, for what is no state at all
     */
    final case class Unreadable(why: String, saved: Option[SequenceState] = None) extends Read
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
  }

  /**
   * The storage of a table failed while what the table has saved of a sequence was read, or
   * while a state was said to it: a failure of I/O that is neither a refusal of the LogStore
   * nor a failure of its database, each of which says what it is by itself. It is what a file
   * of the log that could not be read is, and not one that was read and is not right.
   *
   * It may pass (ADR-0022): the table is read again. '''A state that was being said may be in
   * the table''', or not: a state is said in place of the one that was read, so that whoever
   * asks again finds what is there (`SequenceStates.say`).
   *
   * @param saying whether a state was being said, and not only read
   */
  final class StorageFailedException(
      val table: TableLocation,
      val sequence: TxnAppId,
      val saying: Boolean,
      cause: Throwable
  ) extends RuntimeException(
        s"the storage of the table at ${table.uri} failed while the state of $sequence " +
          (if (saying) "was said to it" else "that it has saved was read"),
        cause
      )

  /**
   * What a table has saved of a sequence by what it has (ADR-0037 §3), with no I/O.
   *
   * @param keeps whether the table keeps the state of its sequences
   * @param found what the table has saved for the sequence
   * @param transaction the last batch of the sequence that the table has committed
   */
  def reading(keeps: Boolean, found: Found, transaction: Option[Long]): Read =
    (found, transaction) match {
      case _ if !keeps => Read.NotKept
      case (None, None) => Read.Beginning
      case (None, Some(last)) => Read.InItsCommit(last, before = None)
      case (Some(Left(why)), _) =>
        Read.Unreadable(s"what the table has saved for the sequence is no state: $why")
      case (Some(Right(said)), _) =>
        val named = said.batch.map(_.value)
        transaction match {
          case last if named == last => Read.Saved(said)
          case Some(last) if named.forall(_ < last) => Read.InItsCommit(last, before = Some(said))
          // What is saved names a batch, and the table has none of the sequence, or an earlier.
          case last =>
            Read.Unreadable(
              "the state that the table has saved for the sequence is of the batch " +
                s"${named.fold("none")(_.toString)}, " +
                last.fold("and the table has no batch of the sequence")(has =>
                  s"and the last batch of the sequence that the table has is $has"
                ),
              saved = Some(said)
            )
        }
    }

  /** Under what name a sequence has its state in its table. */
  def nameOf(sequence: TxnAppId): String = Prefix + sequence.value

  private val Prefix = "lakehouse.ingestion/"
}
