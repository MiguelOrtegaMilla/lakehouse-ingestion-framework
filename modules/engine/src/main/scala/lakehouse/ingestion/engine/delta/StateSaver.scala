package lakehouse.ingestion.engine.delta

import java.sql.Connection

import scala.annotation.tailrec

import lakehouse.ingestion.core.config.{RelativePath, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, RunId, TxnAppId}
import lakehouse.ingestion.engine.control.{
  Backfills,
  Batches,
  ControlDatabase,
  ControlSchema,
  SavedStates,
  SourceStates
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.logstore.CommitContext
import org.slf4j.LoggerFactory

/**
 * What saves the state of the sequences of a table in the table (ADR-0037 §2): the one code of
 * every run that saves, for every sequence of a table or for one.
 *
 * The state of a sequence is in the commit of its last batch, which Delta cleans out of the log
 * in time. For each sequence that has a transaction in the table, under the last batch that the
 * table has of it, N:
 *
 *  1. '''A state that is saved under N is left as it is''': by a run that saved it, or by an
 *     action that set it, which is the state of the sequence over what the commit of N says.
 *  1. '''The commit of N, if it is in the log''': the state that it says, with its control
 *     plane and its run, whichever control plane that is. It is looked for in the whole of
 *     the log that the table keeps, at every look, before it is said to be out of it.
 *  1. '''Out of the log: nothing is saved, and it is said.''' Where the control plane has N
 *     as the last batch of the sequence, the state of the sequence is only in the control
 *     plane, as it has it now (`SavedStates.Outcome.ControlPlaneOnly`): nothing is lost, the
 *     sequence goes on, and its next batch says a state in its commit. Where it does not, no
 *     place has the state after N (`Lost`): the control plane does not have the sequence, or
 *     has it behind the table, or wrote later batches to a table that does not have them. One
 *     case is said to nobody: a sequence that the control plane has past N with nothing
 *     written to this table after N went on in another table, and its state is there.
 *
 * '''What is saved is what a commit of the table said, and nothing else.''' The control plane
 * has the state of a sequence as it is now, which an action may have set since, in this table
 * or in none: it is not the state after N in this table, and it is never said to one as that.
 * Nor is it compared here with what the commit says: a run of the sequence does that before
 * it plans (ADR-0037 §7), where the answer has a way on.
 *
 * '''A saved state never takes the place of one that was set meanwhile.''' Whoever saves holds
 * the lease of the table, or of one sequence, and an action that sets the state of a sequence
 * holds that of the sequence: the two run at once. Each state is said in place of the one that
 * was read for its sequence, or none is said (`SequenceStates.sayAll`): where the table has
 * another by the time of the commit, every sequence is looked at again, and the one that was
 * set is found saved.
 *
 * '''A state that is saved may be of a batch before the last''', where a batch of the sequence
 * is committed between the look and the commit: it then says nothing of the sequence, whose
 * state is in the commit of the batch that came (`SequenceStates.reading`).
 *
 * '''All the sequences of a table are saved in one commit''', which changes nothing of the
 * table and takes nothing from a batch in flight.
 *
 * What it found is written in the control plane (`SavedStates`), once it is said to the table:
 * a look that ends between the two leaves the state in the table, which says who saved it, and
 * the next look writes that it found it there. A look whose commit fails writes nothing down,
 * of any sequence, and the next one finds it all again.
 *
 * @param attempts how many times the sequences of a table are looked at while what the table
 *   has of them changes under the look
 */
final class StateSaver(
    database: ControlDatabase,
    tables: DeltaTableTransactions,
    states: SequenceStates,
    attempts: Int = StateSaver.DefaultAttempts
) {
  import SavedStates.{Found, Outcome, Whose}
  import SequenceStates.{Answer, Read, Saying}
  import StateSaver._

  require(attempts >= 1, s"the sequences of a table are looked at once at least, not $attempts")

  private lazy val controlPlane = database.run(ControlSchema.identity)

  /**
   * Saves the state of the sequences of a table that is not saved, and writes what it found.
   *
   * @param run the run that saves, which is running
   * @param name the table, by the name that its source gives it
   * @param by the run and the epoch of the lease that it holds: of the table, or of the one
   *   sequence that it saves
   * @param only the sequences to look at; none, for every sequence that has written the table
   * @param inTime asked before the commit that says the states: whether whoever saves still has
   *   time for it. Always, but for a run that saves beside what it was started for, which
   *   gives it a time (`IngestionService`). A commit that has begun is finished
   * @return what it found of each sequence that it looked at, in the order of their names:
   *   also what it had written down already at a look before. Nothing of a sequence whose
   *   last batch there has its commit out of the log, and which went on in another table
   * @throws RunFailedException a transient failure, where other writers took every version
   *   that was asked for, or the table changed under every look
   * @throws lakehouse.ingestion.logstore.EpochNotInForceException the run has lost its turn
   * @throws SequenceStates.StorageFailedException the storage of the table failed
   * @throws StateSaver.OutOfTimeException there was a state to say, and no time to say it in:
   *   nothing was said, and nothing written down
   */
  def save(
      run: RunId,
      name: RelativePath,
      table: TableLocation,
      by: CommitContext,
      only: Option[Set[TxnAppId]] = None,
      inTime: () => Boolean = () => true
  ): Vector[Found] = {
    @tailrec def attempt(left: Int): Vector[Found] = {
      if (left == 0)
        throw RunFailedException.transient(
          s"the state of the sequences of the table at ${table.uri} was not saved: what the " +
            s"table has saved of them changed between a look at it and its commit, at each " +
            s"of $attempts looks. Nothing is lost by it: the table is looked at again"
        )
      tables.written(table) match {
        case None => Vector.empty
        // A table that this version does not write: no run of it has a state there.
        case Some(written) if !written.keepsStates => Vector.empty
        case Some(written) =>
          val looked = written.sequences
            .filter(last => only.forall(_.contains(last.sequence)))
            .flatMap(last => look(run, name, table, written, last))
          val toSay = looked.collect { case one: ToSay => one }
          if (toSay.nonEmpty && !inTime())
            throw new OutOfTimeException(toSay.map(_.saying.sequence))
          Option.when(toSay.nonEmpty)(states.sayAll(table, toSay.map(_.saying), by)) match {
            // A state was set, or saved by another run, between the look and the commit:
            // every sequence is looked at again, and that one is found saved.
            case Some(Answer.Anothers(_)) => attempt(left - 1)
            case Some(Answer.VersionLost(times)) =>
              throw RunFailedException.transient(
                s"the state of ${toSay.map(_.saying.sequence).mkString(", ")} was not " +
                  s"saved in the table at ${table.uri}: other writers took the version " +
                  s"that was asked for, $times times over"
              )
            case Some(Answer.OutOfTurn(refusal)) => throw refusal
            case said =>
              val version = said.collect { case Answer.Said(at, _) => at }
              val all = looked.collect {
                case There(found) => found
                case ToSay(_, found) => found.copy(saidAt = version)
              }
              version.foreach { at =>
                log.info(
                  s"the run $run saved the state of " +
                    toSay
                      .map(one => s"${one.saying.sequence} under #${one.found.batch}")
                      .mkString(", ") +
                    s" in the table at ${table.uri}, at its version $at"
                )
              }
              database.run(connection => all.foreach(recorded(connection, run, _)))
              all
          }
      }
    }
    attempt(attempts)
  }

  /** Writes what a look found, unless it is what the last look of that batch wrote. */
  private def recorded(connection: Connection, run: RunId, found: Found): Unit = {
    val news = found.saidAt.nonEmpty ||
      SavedStates
        .last(connection, found.table, found.sequence, found.batch)
        .forall(last => last.outcome != found.outcome || last.whose != found.whose)
    if (news && !SavedStates.record(connection, run, found))
      log.warn(
        s"the run $run is not running any more, and what it found saved of ${found.sequence} " +
          s"under #${found.batch} (${found.outcome.name}) is not written in the control plane: " +
          "the next look at its table writes it"
      )
  }

  /**
   * What there is to do for one sequence of a table; none, where the table has none of it, or
   * the control plane has the sequence past what the table has.
   */
  private def look(
      run: RunId,
      name: RelativePath,
      table: TableLocation,
      written: DeltaTableTransactions.Written,
      last: DeltaTableTransactions.Written.Last
  ): Option[Looked] = {
    val sequence = last.sequence
    def found(batch: BatchSeq, outcome: Outcome, whose: Option[Whose], commitAt: Option[Long]) =
      Found(
        name,
        sequence,
        batch,
        outcome,
        whose,
        saidAt = None,
        commitAt,
        Some(written.keepsLog),
        // Of the batch that the look is of, and of no other.
        last.at.filter(_ => last.batch == batch.value)
      )
    states.read(table, sequence) match {
      case Read.Saved(said) =>
        said.batch.map { batch =>
          There(
            found(
              batch,
              Outcome.Saved,
              Some(Whose(said.from.name, said.state.controlPlane, said.run)),
              None
            )
          )
        }
      case Read.Unreadable(why, _) =>
        BatchSeq.of(last.batch).toOption.map { batch =>
          log.warn(
            s"the table at ${table.uri} has no state of $sequence that can be read ($why), " +
              "and nothing is saved over it"
          )
          There(found(batch, Outcome.Unreadable, None, None))
        }
      case Read.InItsCommit(number, before) =>
        BatchSeq.of(number).toOption.flatMap { batch =>
          val id = BatchId(sequence, batch)
          // Read to the beginning of the log that the table keeps, at every look: a table of
          // that name may be another than the one that a look before found it out of.
          tables.commit(table, id) match {
            case Some(BatchCommit(version, _, _, _, _, Some(whose), Some(state))) =>
              val mine = SequenceState(
                Some(batch),
                state,
                whose,
                SequenceState.From.Commit,
                Some(SequenceState.Saver(controlPlane, run))
              )
              // What would not be read back as it is said is not said: nothing reads it after.
              if (SequenceState.parse(SequenceState.render(mine)).contains(mine))
                Some(
                  ToSay(
                    Saying(sequence, mine, before),
                    found(
                      batch,
                      Outcome.Saved,
                      Some(Whose(mine.from.name, state.controlPlane, whose)),
                      Some(version)
                    )
                  )
                )
              else {
                log.warn(
                  s"the state that the commit of $id says, at version $version of the table " +
                    s"at ${table.uri}, is not read back as it would be saved, and nothing is " +
                    "saved of it"
                )
                Some(There(found(batch, Outcome.Unreadable, None, Some(version))))
              }
            // In the log, and it says no state, or no run: of no run of the engine.
            case Some(silent) =>
              log.warn(
                s"the commit of $id, at version ${silent.version} of the table at " +
                  s"${table.uri}, says no state of its sequence: it is of no run of the " +
                  "engine, and nothing is saved of it"
              )
              Some(There(found(batch, Outcome.Unreadable, None, Some(silent.version))))
            case None =>
              val (has, wrote) = database.run { connection =>
                (lastOf(connection, sequence), Batches.lastWrittenTo(connection, sequence, name))
              }
              if (has.contains(number)) {
                log.warn(
                  s"the commit of $id is out of the log of the table at ${table.uri}, and the " +
                    "state of its sequence is only in the control plane: nothing is saved of " +
                    "it. The next batch of the sequence says its state"
                )
                Some(There(found(batch, Outcome.ControlPlaneOnly, None, None)))
              } else if (has.exists(_ > number) && wrote.forall(_.value <= number)) {
                // What this table has is not the last batch of the sequence, which went on in
                // another table: its state is in the commit of the batch that came after.
                log.info(
                  s"the table at ${table.uri} has $sequence up to #$number, with the commit of " +
                    "that batch out of its log, and the control plane has the sequence at " +
                    s"#${has.getOrElse(number)}, with nothing written to this table since: its " +
                    "state is not of this table, and nothing of it is saved here"
                )
                None
              } else {
                log.warn(
                  s"the state of $sequence under #$number is lost: the commit of that batch is " +
                    s"out of the log of the table at ${table.uri}, and this control plane " +
                    has.fold("does not have the sequence")(at => s"has the sequence at #$at") +
                    wrote
                      .filter(_.value > number)
                      .fold("")(last =>
                        s", and committed its batch #$last to this table, which does not have " +
                          "it: the table lost batches, or was put back from a copy"
                      ) +
                    ". Nothing is saved"
                )
                Some(There(found(batch, Outcome.Lost, None, None)))
              }
          }
        }
      // The table had a transaction of the sequence, and has none by now, or is not there.
      case Read.NoTable | Read.Beginning | Read.NotKept => None
    }
  }

  /** The last batch that the control plane has of a sequence; none, where it has none of it. */
  private def lastOf(connection: Connection, sequence: TxnAppId): Option[Long] =
    sequence.backfill match {
      case None =>
        SourceStates.find(connection, sequence.source, sequence.layer).map(_.lastCommitted.value)
      case Some(id) =>
        Backfills
          .find(connection, sequence.source, sequence.layer, id)
          .flatMap(_.progress)
          .map(_.lastCommitted.value)
    }
}

object StateSaver {

  private val log = LoggerFactory.getLogger(classOf[StateSaver])

  /** How many times the sequences of a table are looked at while they change under the look. */
  val DefaultAttempts = 5

  /**
   * The states of `sequences` were read from the commits of their batches, and whoever saves
   * had no time left to say them to the table (`StateSaver.save`, `inTime`). Nothing was said.
   */
  final class OutOfTimeException(val sequences: Seq[TxnAppId])
      extends RuntimeException(
        s"the time to save the state of ${sequences.mkString(", ")} in was past before the " +
          "commit that says it"
      )

  /**
   * What a look found that is news, for a person, as it follows what the run that looked says
   * of itself: the states that it saved, and those that it could not save. Nothing of a state
   * that it found saved already, which every look at the table finds again.
   */
  def told(found: Seq[SavedStates.Found]): String = {
    val news = found.filter(one => one.outcome != SavedStates.Outcome.Saved || one.saidAt.nonEmpty)
    if (news.isEmpty) "" else ". " + news.map(toldOf).mkString(". ")
  }

  /**
   * What a look found, for a person, as it follows what the run that looked says of itself,
   * with the states that it found saved already: for the command that is asked to save, which
   * says of each sequence that it is saved, whoever saved it.
   */
  def toldAll(found: Seq[SavedStates.Found]): String =
    if (found.isEmpty) "" else ". " + found.map(toldOf).mkString(". ")

  /** What a look found of one sequence, for a person: a sentence, with no stop at its end. */
  def toldOf(found: SavedStates.Found): String = {
    import SavedStates.Outcome
    val of = s"the state of ${found.sequence} under its batch #${found.batch}"
    (found.outcome, found.whose, found.saidAt) match {
      case (Outcome.Saved, _, Some(version)) =>
        s"${of.capitalize} was saved in the table, at its version $version, from the commit " +
          "of that batch"
      case (Outcome.Saved, whose, _) =>
        s"${of.capitalize} is saved in the table" + whose.fold("")(by => s" (${by.from})")
      case (Outcome.ControlPlaneOnly, _, _) =>
        s"${of.capitalize} was NOT saved: the commit of that batch is out of the log of the " +
          "table, and the state of the sequence is only in the control plane, as the control " +
          "plane has it now. Nothing is lost while the control plane is there: the sequence " +
          "goes on, and its next batch says its state in its commit"
      case (Outcome.Lost, _, _) =>
        s"${of.capitalize} was NOT saved, and is lost: the commit of that batch is out of " +
          "the log of the table, and this control plane does not have that batch as the last " +
          "of the sequence. The next run of the sequence, under the control plane that has " +
          "it, holds its table to what it has before it plans, and says its state with its " +
          "next batch"
      case (Outcome.NoTable, _, _) =>
        s"${of.capitalize} was NOT saved: the control plane has that batch as committed to " +
          s"the table ${found.table.value} of the lake, and there is no table there. It is " +
          "written down, and the sequence is not looked at again until its next batch. Its " +
          "state is only in the control plane"
      case (Outcome.Unreadable, _, _) =>
        s"${of.capitalize} was NOT saved: what the table has saved of the sequence, or the " +
          "commit of that batch, is no state that this version of the engine reads. The log " +
          "of this run has what it found"
    }
  }

  sealed private trait Looked

  /** What the table has of a sequence, with nothing to say to it. */
  final private case class There(found: SavedStates.Found) extends Looked

  /** A state to say, and what is written of it once it is said. */
  final private case class ToSay(saying: SequenceStates.Saying, found: SavedStates.Found)
      extends Looked
}
