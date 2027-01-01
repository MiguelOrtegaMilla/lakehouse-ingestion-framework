package lakehouse.ingestion.engine.operator

import java.util.UUID

import io.circe.Json
import lakehouse.ingestion.core.config.{
  EngineColumns,
  PathTableLocator,
  RelativePath,
  Source,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.connector.BoundSource
import lakehouse.ingestion.engine.control.{
  Backfills,
  Batches,
  ControlDatabase,
  ProcessedFiles,
  Recoveries,
  Runs,
  SourceStates,
  StateChanges
}
import lakehouse.ingestion.engine.delta.SequenceStates.Read
import lakehouse.ingestion.engine.delta.{
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  Lake,
  SequenceState,
  SequenceStates,
  WhoseBatch
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.SilverPlan

/**
 * What `recover-state` finds of a sequence (ADR-0037 §9): whether a run of it would go on as
 * the control plane and its tables are, and, where it would not, what the table says of the
 * sequence and what the control plane is to be told.
 *
 * '''A recovery has something to do only where a table has what the control plane does not.'''
 * The table of the sequence has batches that this control plane did not write there, or never
 * numbered; it has a state saved of the sequence that is of another control plane, of a run
 * that this one does not have, or that is not the one that this one has; it has the batch that
 * is planned, from another, or in a commit that no longer says whose it is; or the quarantine
 * of the source, or where a batch keeps its rows, has numbers past those that the control
 * plane knows. Those are the cases in which a run of the sequence is refused and told of
 * `recover-state`. Where the run would go on, there is nothing to recover, and nothing is
 * touched; where it would be refused for what another command mends (a table that has less
 * than the control plane wrote to it, a batch that is planned for a table that does not have
 * it), the look says that command.
 *
 * '''Where the state comes from''' (§3, decided 2027-01-01). From what the table has saved
 * of the sequence, if it names the last batch that the table has; if not, from what the
 * commit of that batch says, while the log of the table keeps it; and if neither says it, the
 * state is '''lost''', and nothing is deduced: not from the state that this control plane
 * has, which is that of the sequence now and not the one that the batch left, and which a
 * reset of a source that was given another table sets apart from it. The one thing taken
 * from this control plane is the plan of a batch that it has as '''planned''' and that the
 * table has in a commit which says nothing any more: the state after a batch is of its plan
 * alone, and the operator answers that the batch in the table is the one that was planned.
 *
 * It reads, and changes nothing: the action does (`OperatorActions.recover`), under the lease
 * of the sequence, where it looks again. A look that is not under that lease is a picture of
 * a moment: the control plane is read first and its tables after, so a run that goes on
 * meanwhile leaves the tables ahead of what was read, which the look under the lease settles.
 */
final class StateRecovery(
    database: ControlDatabase,
    tables: DeltaTableTransactions,
    states: SequenceStates,
    locator: PathTableLocator,
    confinement: Lake,
    controlPlane: () => UUID
) {
  import StateRecovery._

  private val whose = new WhoseBatch(database, tables, states, controlPlane)

  /** What there is of the sequence `of`, in the control plane and in its tables. */
  def look(of: Of): Look =
    SourceLayer.table(of.source, of.layer) match {
      case None =>
        Look.Refused(
          of.sequence,
          s"${of.source.id} has no table of ${of.layer.name}, and no sequence there"
        )
      case Some(name) => new Looking(of, name).look
    }

  /**
   * The backfills of the source of `of` that its table has batches of, in the layer, each with
   * what there is of it: those that `recover-state --backfill` is asked for, and those that
   * are as the control plane has them. A backfill that was created and committed no chunk is
   * in no table, and is not among them (an accepted limit, decided 2026-12-28).
   */
  def backfillsIn(of: Of): Vector[Look] =
    SourceLayer.table(of.source, of.layer).toVector.flatMap { name =>
      val table = locator.locate(name)
      confinement.confine(table)
      tables
        .written(table)
        .toVector
        .flatMap(_.sequences)
        .map(_.sequence)
        .filter(app => app.source == of.source.id && app.layer == of.layer)
        .flatMap(_.backfill)
        .sortBy(_.value)
        .map(id => look(of.copy(backfill = Some(id))))
    }

  /**
   * The files that the rows of the table of a source in Bronze name (`_source_file`, with the
   * size and the time that each had when it was read, ADR-0037 §1), for a source that is read
   * from files: those that a batch took, whoever wrote it. None, for a table that has no such
   * columns, and for a source of another kind.
   *
   * @param leaving a batch of the sequence that stays planned, and that the table may have:
   *   the files that its rows name are its own to take, when the run that finishes it
   *   commits it, and are left out. Recorded here, they would be files that a batch took
   *   already, and that batch could never be committed
   */
  def filesNamed(
      of: Of,
      spark: org.apache.spark.sql.SparkSession,
      leaving: Option[BatchSeq]
  ): Vector[ProcessedFiles.Named] =
    if (of.layer != Layer.Bronze || of.backfill.nonEmpty || of.landed.isEmpty) Vector.empty
    else
      SourceLayer.table(of.source, Layer.Bronze).toVector.flatMap { name =>
        val table = locator.locate(name)
        confinement.confine(table)
        val columns = Seq(
          EngineColumns.SourceFile,
          EngineColumns.SourceFileSize,
          EngineColumns.SourceFileModifiedAt
        )
        val has = tables.shapeOf(table).toVector.flatMap(_.schema.fieldNames)
        if (!(columns :+ EngineColumns.SourceId :+ EngineColumns.BatchSeq).forall(has.contains))
          Vector.empty
        else {
          import org.apache.spark.sql.functions.{col, lit, unix_millis}
          val ofTheSource = spark.read
            .format("delta")
            .load(table.uri)
            .where(col(EngineColumns.SourceId) === lit(of.source.id.value))
          leaving
            .fold(ofTheSource)(batch =>
              ofTheSource.where(col(EngineColumns.BatchSeq) =!= batch.value)
            )
            .where(columns.map(col(_).isNotNull).reduce(_ && _))
            .select(
              col(EngineColumns.SourceFile),
              col(EngineColumns.SourceFileSize),
              unix_millis(col(EngineColumns.SourceFileModifiedAt))
            )
            .distinct()
            .collect()
            .toVector
            .map(row => ProcessedFiles.Named(row.getString(0), row.getLong(1), row.getLong(2)))
            .sortBy(_.path)
        }
      }

  // One look: what was read of the control plane, then of the tables, and what it comes to.
  final private class Looking(of: Of, name: RelativePath) {
    private val app = of.sequence
    private val source = of.source.id
    private val table = locator.locate(name)
    confinement.confine(table)
    private val ours = controlPlane()

    // The control plane first, and the tables after (see the class).
    private val plane = database.run { connection =>
      val committed = Batches.lastWrittenTo(connection, app, name)
      // What the table had when the state of the sequence was last set by an action, where no
      // batch was written there since: what a run holds the table to (ADR-0037 §7).
      val reset = Recoveries.lastSeen(
        connection,
        app,
        Option.when(of.backfill.isEmpty)((source, of.layer)),
        table.uri,
        committed
      )
      Plane(
        numbered = Batches.last(connection, app).fold(0L)(_.value),
        written = reset.getOrElse(committed.map(_.value)),
        left = Batches.planned(connection, app),
        state = if (of.backfill.isEmpty) SourceStates.find(connection, source, of.layer) else None,
        backfill = of.backfill.flatMap(Backfills.find(connection, source, of.layer, _))
      )
    }
    private val has = tables.lastVersion(table, app)
    private val read = states.read(table, app)
    private val quarantine = locator.locate(Quarantine.table(source, of.layer))
    // The other tables that the sequence writes under the number of a batch, each with the
    // last that it has.
    private val others: Seq[(String, TableLocation, Long)] =
      (Seq("quarantine" -> quarantine) ++
        Option.when(of.layer == Layer.Silver && of.backfill.isEmpty)(
          "staging" -> locator.locate(Staging.table(source, Layer.Silver))
        )).flatMap { case (named, at) =>
        tables.lastVersion(at, app).map(last => (named, at, last))
      }
    // What the table has saved under the name of the sequence, whatever batch it names: what
    // a state is said in place of.
    private val saved: Option[SequenceState] = read match {
      case Read.Saved(said) => Some(said)
      case Read.InItsCommit(_, before) => before
      case Read.Unreadable(_, there) => there
      case _ => None
    }
    private val floor: Long =
      (has ++ others.map(_._3) ++ saved.flatMap(_.batch).map(_.value)).maxOption.getOrElse(0L)
    private val last: Option[BatchSeq] = has.flatMap(BatchSeq.of(_).toOption)
    private val todo = Todo(
      table,
      name,
      StateChanges.TableSeen(table.uri, has),
      there = read != Read.NoTable,
      floor = floor,
      saved = saved,
      before = plane.state,
      planned = plane.left.map(_.id.seq)
    )

    private def under(batch: Option[BatchSeq]): String =
      batch.fold("before its first batch")(number => s"under the batch #$number")

    private def refused(why: String): Look = Look.Refused(app, why)

    // The state that the control plane has of the sequence now; none, for a backfill that it
    // does not have.
    private def stateNow: Option[CommitMetadata.State] = of.backfill match {
      case None => Some(CommitMetadata.State(ours, plane.state.flatMap(_.watermark)))
      case Some(_) =>
        plane.backfill.map { its =>
          CommitMetadata.State(
            ours,
            its.progress.map(_.watermark),
            Some(
              CommitMetadata.State
                .Backfill(its.from, its.to, its.chunk, its.completedAt.nonEmpty)
            )
          )
        }
    }

    // The state of the sequence once `batch` is committed, by its plan alone: what the run
    // that writes it says in its commit (`IngestionService.stateAfter`).
    private def stateAfter(batch: PlannedBatch): CommitMetadata.State =
      CommitMetadata.State(
        ours,
        of.progressOf(batch.plan),
        plane.backfill.map { its =>
          CommitMetadata.State
            .Backfill(its.from, its.to, its.chunk, complete = of.completes(batch.plan))
        }
      )

    // What is said to the table for `state` under `batch`; nothing, where the table says it
    // already, of this control plane and of a run that it has: by this action at an attempt
    // before, or asked before and stopped before the control plane had it.
    private def saying(batch: Option[BatchSeq], state: CommitMetadata.State): Option[Say] = {
      val asItIs = read match {
        case Read.Saved(said) =>
          said.batch == batch && said.state == state &&
          database.run(Runs.find(_, said.run)).nonEmpty
        case _ => false
      }
      Option.when(!asItIs && todo.there)(Say(batch, state))
    }

    // What the table says of the state of the sequence after its last batch, and where: what
    // it has saved, if that names the batch; if not, the commit of the batch, while the log
    // keeps it. Or why nothing says it.
    private def saidByTheTable: Either[String, (Recoveries.TakenFrom, CommitMetadata.State)] =
      read match {
        case Read.Saved(said) => Right(Recoveries.TakenFrom.SavedState -> said.state)
        case _ =>
          last match {
            case None => Left("the table has no batch of the sequence")
            case Some(batch) =>
              val named = saved.fold("nothing is saved there of the sequence")(there =>
                s"what is saved there of the sequence names ${there.batch
                    .fold("no batch")(b => s"the batch #$b")}"
              )
              tables.commit(table, BatchId(app, batch)) match {
                case Some(commit) =>
                  commit.state
                    .map(Recoveries.TakenFrom.Commit -> _)
                    .toRight(
                      s"the commit of the batch #$batch, at version ${commit.version}, says " +
                        s"no state of its sequence that can be read, and $named"
                    )
                case None =>
                  Left(
                    s"the commit of the batch #$batch is out of the log of the table, and $named"
                  )
              }
          }
      }

    // A state that the table says, as the control plane is to have it: of this control plane,
    // and of the kind of its sequence. Or why it is no state of the sequence.
    private def ofThisSequence(
        said: CommitMetadata.State
    ): Either[String, CommitMetadata.State] =
      (of.backfill, said.backfill) match {
        case (None, None) => Right(said.copy(controlPlane = ours))
        case (Some(_), Some(is)) =>
          plane.backfill match {
            case Some(its) if its.from != is.from || its.to != is.to || its.chunk != is.chunk =>
              Left(
                s"it is of a backfill from ${is.from} to ${is.to} in chunks of ${is.chunk}, " +
                  s"and the control plane has $app from ${its.from} to ${its.to} in chunks " +
                  s"of ${its.chunk}: another backfill under the same id"
              )
            case _ if said.watermark.isEmpty =>
              Left("it says nothing of how far the backfill has read")
            case _ => Right(said.copy(controlPlane = ours))
          }
        case (Some(_), None) => Left("it says nothing of what the backfill is")
        case (None, Some(_)) => Left("it is the state of a backfill")
      }

    // The state of the sequence is set to what the table says of its last batch.
    private def fromTheTable(found: String): Look =
      plane.left.filter(batch => last.forall(_.value < batch.id.seq.value)) match {
        // A batch of this control plane that is planned and that the table does not have was
        // planned from the state of before: it is given up first, as for a reset.
        case Some(batch) =>
          refused(
            s"$found. The batch ${batch.id} is planned, and the table does not have it: it " +
              "was planned from the state that the control plane had, and the state of a " +
              "sequence is not recovered over it. Give it up first (abandon-batch --source " +
              s"$source --batch ${batch.id.seq} --reason <text>${of.option}), and ask again"
          )
        case None =>
          // One whose number the table has, or is past: the state of the sequence is taken
          // from the last batch of the table, and this one is not what says it. It is given
          // up here, whoever wrote what the table has under its number, which is not asked.
          val givenUp = plane.left.map { batch =>
            batch.id.seq -> (s"the table at ${table.uri} has the batches of the sequence up " +
              s"to #${last.fold(0L)(_.value)}, at the number of this one or past it, and the " +
              "state of the sequence was recovered from the table (recover-state): what the " +
              "table has under this number is not recorded as the commit of this batch")
          }
          val sets = todo.copy(sets = true, abandoned = givenUp, found = found)
          saidByTheTable.flatMap { case (from, said) =>
            ofThisSequence(said).map(from -> _)
          } match {
            case Right((from, state)) =>
              Look.Recoverable(
                app,
                sets.copy(taken = Some(from -> state), say = saying(last, state))
              )
            case Left(why) => Look.Lost(app, s"$found, and nothing says its state: $why", sets)
          }
      }

    // Whether a batch of the sequence is one that this control plane committed: what a reset
    // of the state goes on from (`OperatorActions.seenOf`).
    private def committedHere(number: Long): Boolean =
      BatchSeq
        .of(number)
        .toOption
        .flatMap(seq => database.run(Batches.find(_, BatchId(app, seq))))
        .exists(_.status == BatchStatus.Committed)

    // The numbers: the table against what the control plane wrote there.
    private def ofItsNumbers: Option[Look] = {
      val planned = plane.left.map(_.id.seq.value)
      val asItWasLeft = has == plane.written || (has.nonEmpty && has == planned)
      Option.when(!asItWasLeft) {
        val knows = plane.written.fold("has no batch of the sequence as written there")(number =>
          s"has #$number as the last batch of the sequence that was written there"
        )
        has match {
          case Some(more) if more > plane.numbered || plane.written.forall(more > _) =>
            fromTheTable(
              s"the table at ${table.uri} has the batches of $app up to #$more, and this " +
                s"control plane $knows" +
                (if (more > plane.numbered)
                   s", and has numbered them up to #${plane.numbered}"
                 else "")
            )
          // Less than the control plane wrote there, and under a number that is no batch
          // that this control plane committed: the table was put back to what another
          // wrote, or to what it had before a recovery of before. A reset goes on from a
          // batch that this control plane committed, and refuses this one: the state is
          // taken from the table, as for one that has more.
          case Some(less) if !committedHere(less) =>
            fromTheTable(
              s"the table at ${table.uri} has the batches of $app up to #$less, and this " +
                s"control plane $knows, and has no batch #$less of the sequence as " +
                "committed: the table was put back to what it had before, under a batch " +
                "that this control plane did not commit"
            )
          case _ =>
            val found = has.fold(
              if (todo.there) s"has no batch of $app" else "is not there"
            )(number => s"has the batches of $app up to #$number")
            refused(
              s"the table at ${table.uri} $found, and this control plane $knows: what the " +
                "control plane wrote there is gone, and there is nothing in the table to " +
                "recover a state from. " + (of.backfill match {
                  case Some(id) =>
                    s"A backfill has no state to reset: the range of $id is read again from " +
                      "its start, as a backfill of its own under another id"
                  case None =>
                    "To go on from the table as it is, the state of the source is reset " +
                      s"(reset-state --source $source${of.option} --reason <text>" +
                      (if (of.layer == Layer.Bronze)
                         ", with --keep-watermark, --watermark or --forget-watermark"
                       else "") + "), which records what the table has"
                })
            )
        }
      }
    }

    // The batch that is planned and that the table has: whose it is there.
    private def ofItsPlannedBatch: Option[Look] =
      plane.left.filter(batch => has.contains(batch.id.seq.value)).flatMap { batch =>
        val after = stateAfter(batch)
        whose.notOf(table, batch, ofItsRows = true, after).map { why =>
          val found = s"the table at ${table.uri} has ${batch.id}, which this control plane " +
            s"has as planned, and $why"
          val anothers = Some(
            batch.id.seq -> (s"the table at ${table.uri} has a batch under the number of " +
              "this one that is another's, and the state of the sequence was recovered from " +
              "the table (recover-state)")
          )
          def taken(from: Recoveries.TakenFrom, said: CommitMetadata.State): Look =
            ofThisSequence(said) match {
              case Right(state) =>
                Look.Recoverable(
                  app,
                  todo.copy(
                    taken = Some(from -> state),
                    sets = true,
                    say = saying(Some(batch.id.seq), state),
                    abandoned = anothers,
                    found = found
                  )
                )
              case Left(not) =>
                Look.Lost(
                  app,
                  s"$found, and nothing says its state: $not",
                  todo.copy(sets = true, abandoned = anothers, found = found)
                )
            }
          // The operator answers for the batch: it stays planned, and the next run takes it,
          // in its table and in the quarantine of its source, which is said where that has
          // the batch as another's too: the answer is for the batch, wherever it is.
          def answered(say: Option[Say]): Look = {
            val setApart = Some(quarantine)
              .filter(tables.lastVersion(_, app).exists(_ >= batch.id.seq.value))
              .flatMap(whose.notOf(_, batch, ofItsRows = false, after))
              .fold("")(why => s"; and the quarantine at ${quarantine.uri} has it too, and $why")
            Look.Recoverable(
              app,
              todo.copy(
                taken = Some(Recoveries.TakenFrom.Plan -> after),
                say = say,
                answered = Some(batch.id.seq),
                found = found + setApart
              )
            )
          }
          tables.commit(table, batch.id) match {
            case Some(commit) =>
              commit.state match {
                case Some(said) => taken(Recoveries.TakenFrom.Commit, said)
                case None =>
                  Look.Lost(
                    app,
                    s"$found, and nothing says its state",
                    todo.copy(sets = true, abandoned = anothers, found = found)
                  )
              }
            case None =>
              read match {
                // What a recovery that did not end said for this batch: it is finished.
                case Read.Saved(said)
                    if said.batch.contains(batch.id.seq) &&
                      said.from == SequenceState.From.RecoverState && said.state == after &&
                      database
                        .run(Runs.find(_, said.run))
                        .exists(by => by.txnAppId == app && by.start.kind == RunKind.Recover) =>
                  answered(None)
                case Read.Saved(said) if said.batch.contains(batch.id.seq) =>
                  taken(Recoveries.TakenFrom.SavedState, said.state)
                // No commit that the log keeps, and no state that names it: nothing says whose
                // the batch is, and the plan of this control plane is what is taken (§8).
                case _ => answered(Option.when(todo.there)(Say(Some(batch.id.seq), after)))
              }
          }
        }
      }

    // What the table has saved of the sequence, against what the control plane has.
    private def ofWhatIsSaved: Option[Look] = read match {
      case Read.Saved(said) =>
        val ofThePlan = plane.left.filter(batch => said.batch.contains(batch.id.seq))
        val expected = ofThePlan.map(stateAfter).orElse(stateNow)
        val by = database.run(Runs.find(_, said.run))
        Option.when(
          said.state.controlPlane != ours || by.isEmpty || !expected.contains(said.state)
        ) {
          val found =
            s"the table at ${table.uri} has a state of $app saved ${under(said.batch)}, " +
              (if (said.state.controlPlane != ours)
                 s"of the control plane ${said.state.controlPlane}, and this one is $ours"
               else if (by.isEmpty)
                 s"of the run ${said.run}, which this control plane does not have"
               else
                 "which is another than the control plane has for " +
                   (if (ofThePlan.nonEmpty) "that batch, by its plan" else "the sequence"))
          plane.left match {
            case Some(batch) if ofThePlan.isEmpty =>
              refused(
                s"$found. The batch ${batch.id} is planned, and the table does not have it: " +
                  "it was planned from the state that the control plane had, and the state " +
                  "of a sequence is not recovered over it. Give it up first (abandon-batch " +
                  s"--source $source --batch ${batch.id.seq} --reason <text>${of.option}), " +
                  "and ask again"
              )
            case left =>
              val givenUp = left.map { batch =>
                batch.id.seq -> (s"the table at ${table.uri} has a state saved under the " +
                  "number of this one that is not the one that its plan gives: the batch " +
                  "there is another's, and the state of the sequence was recovered from the " +
                  "table (recover-state)")
              }
              ofThisSequence(said.state) match {
                case Left(not) =>
                  Look.Lost(
                    app,
                    s"$found, and it is no state of the sequence: $not",
                    todo.copy(sets = true, abandoned = givenUp, found = found)
                  )
                case Right(state) =>
                  // A state that was set before the first batch, in a control plane that has
                  // no batch of the sequence to hold a watermark under.
                  if (said.batch.isEmpty && plane.state.isEmpty && state.watermark.nonEmpty)
                    Look.Lost(
                      app,
                      s"$found: the watermark ${state.watermark.fold("none")(_.noSpaces)}, set " +
                        "before the first batch of the sequence. This control plane has no " +
                        "batch of the sequence, and keeps the watermark of a source under " +
                        "its last batch: it has nowhere to keep that one",
                      todo.copy(found = found),
                      forgottenAlone = true
                    )
                  else
                    Look.Recoverable(
                      app,
                      todo.copy(
                        taken = Some(Recoveries.TakenFrom.SavedState -> state),
                        // With no batch in the table and no state in the control plane, the
                        // sequence is at its beginning in both, and only the table is told.
                        sets = said.batch.nonEmpty || plane.state.nonEmpty,
                        say = saying(said.batch, state),
                        abandoned = givenUp,
                        found = found
                      )
                    )
              }
          }
        }
      // A state that names a batch that the table does not have: said again as the table is.
      case Read.Unreadable(why, Some(_)) =>
        Some(fromTheTable(s"the table at ${table.uri} has no state of $app that can be read: $why"))
      case _ => None
    }

    // What the quarantine of the source has under the number of the batch that is planned.
    private def ofItsQuarantine: Option[Look] =
      plane.left
        .filter(batch => tables.lastVersion(quarantine, app).exists(_ >= batch.id.seq.value))
        .flatMap { batch =>
          whose.notOf(quarantine, batch, ofItsRows = false, stateAfter(batch)).map { why =>
            val found = s"the quarantine at ${quarantine.uri} has ${batch.id}, which this " +
              s"control plane has as planned, and $why"
            if (has.contains(batch.id.seq.value))
              Look.Recoverable(
                app,
                todo.copy(answered = Some(batch.id.seq), found = found)
              )
            else
              refused(
                s"$found. The table of the batch does not have it, so the batch is given up " +
                  s"(abandon-batch --source $source --batch ${batch.id.seq} --reason <text>" +
                  s"${of.option}) and the source is run again: its next batch reads the same " +
                  "under another number"
              )
          }
        }

    // The numbers of the other tables, past those that the control plane knows.
    private def ofItsOtherNumbers: Option[Look] =
      others.filter(_._3 > plane.numbered).maxByOption(_._3).map { case (named, at, number) =>
        Look.Recoverable(
          app,
          todo.copy(found =
            s"the $named of the source at ${at.uri} has the batches of $app up to #$number, " +
              s"and this control plane has numbered them up to #${plane.numbered}"
          )
        )
      }

    def look: Look = read match {
      case Read.NotKept =>
        refused(
          s"the table at ${table.uri} does not keep the state of the sequences that write it: " +
            s"it does not have the feature ${KernelSequenceStates.Feature} of Delta, which " +
            "the engine gives a table with its first write (ADR-0037 §5). It was made by a " +
            "version of the engine before this one, or by something else: there is no state " +
            "in it to recover. Give the source a table that this version makes"
        )
      case Read.Unreadable(why, None) =>
        refused(
          s"the table at ${table.uri} has no state of $app that can be read: $why. It was " +
            "written by another version of the engine, or by something else, and nothing is " +
            "recovered from what cannot be read: the version that wrote it reads it"
        )
      case _ =>
        plane.left.flatMap(batch => batch.target.filter(_ != table.uri).map(batch -> _)) match {
          case Some((batch, planned)) =>
            refused(
              s"the batch ${batch.id} is planned for the table at $planned, and the " +
                s"configuration of $source has its table at ${table.uri} now: give the source " +
                "the table that it had, or give the batch up (abandon-batch --source " +
                s"$source --batch ${batch.id.seq} --reason <text>${of.option}), and ask again"
            )
          case None if of.backfill.nonEmpty && plane.backfill.isEmpty && has.isEmpty =>
            refused(
              s"there is no backfill $app: the control plane has none of that id, and the " +
                s"table at ${table.uri} has no batch of it"
            )
          case None =>
            ofItsNumbers
              .orElse(ofItsPlannedBatch)
              .orElse(ofWhatIsSaved)
              .orElse(ofItsQuarantine)
              .orElse(ofItsOtherNumbers)
              .getOrElse {
                val there = has.fold(
                  if (todo.there) s"the table at ${table.uri} has no batch of $app"
                  else s"there is no table at ${table.uri}"
                )(number => s"the table at ${table.uri} has the batches of $app up to #$number")
                Look.Well(
                  app,
                  s"$there, as this control plane has it" +
                    plane.left.fold("")(batch =>
                      s", with ${batch.id} planned, which the next run of the sequence finishes"
                    ) + ": a run of the sequence goes on as it is"
                )
              }
        }
    }
  }
}

object StateRecovery {

  /**
   * The sequence that a recovery is of.
   *
   * @param reads the source, bound to its connector: what reads the plan of a batch of Bronze.
   *   None, for a sequence of Silver, whose plans are the engine's own
   * @param landed for a source that is read from files, what lists the files that its landing
   *   zone has now, each as a row of Bronze would name it; none, for any other source
   */
  final case class Of(
      source: Source,
      layer: Layer,
      backfill: Option[BackfillId] = None,
      reads: Option[BoundSource] = None,
      landed: Option[() => Vector[ProcessedFiles.Named]] = None
  ) {

    val sequence: TxnAppId =
      backfill.fold(TxnAppId.of(source.id, layer))(TxnAppId.backfill(source.id, layer, _))

    /** The option that names the sequence, to a command that takes a source. */
    def option: String = backfill.fold(layer match {
      case Layer.Bronze => ""
      case Layer.Silver => " --layer silver"
    })(id => s" --backfill $id")

    /** The command that recovers the state of the sequence, but for its profile and sources. */
    def command: String = s"recover-state --source ${source.id}$option --reason <text>"

    private def bound: BoundSource = reads.getOrElse {
      throw RunFailedException.permanent(
        s"the plan of a batch of $sequence is read by the connector of its source, and this " +
          s"version of the application has none for a source of kind " +
          s"'${source.connector.kind}': nothing of the sequence is recovered by it"
      )
    }

    /** The watermark of the sequence once a batch of this plan is committed. */
    def progressOf(plan: Json): Option[Json] = layer match {
      case Layer.Bronze => bound.progress(plan).watermark
      case Layer.Silver =>
        SilverPlan
          .of(plan)
          .fold(
            why => throw new IllegalStateException(s"a plan of $sequence cannot be read: $why"),
            read => Some(read.cursor.json)
          )
    }

    /** Whether a batch of this plan is the last of its backfill. */
    def completes(plan: Json): Boolean = backfill.nonEmpty && bound.more(plan).isEmpty
  }

  // What was read of the control plane, in one go.
  final private case class Plane(
      numbered: Long,
      written: Option[Long],
      left: Option[PlannedBatch],
      state: Option[SourceState],
      backfill: Option[BackfillRecord]
  )

  /** What is said to the table of the sequence: a state, under a batch of it or under none. */
  final case class Say(batch: Option[BatchSeq], state: CommitMetadata.State)

  /**
   * What a recovery does.
   *
   * @param seen what the table has of the sequence: its last batch there
   * @param there whether there is a table
   * @param floor the greatest number of a batch of the sequence that a table of it has
   * @param saved what the table has saved under the name of the sequence, whatever batch it
   *   names: what a state is said in place of
   * @param before the state of the source in the control plane, for its regular sequence
   * @param planned the batch of the sequence that is planned
   * @param taken the state, with this control plane, and where it was taken from
   * @param sets whether the control plane is given that state: not where the operator answers
   *   for a batch that stays planned, nor where the numbers alone are recovered
   * @param say what is said to the table first
   * @param abandoned the planned batch that is given up, with why
   * @param answered the planned batch that the operator answers for
   * @param found what was found, in words
   */
  final case class Todo(
      table: TableLocation,
      name: RelativePath,
      seen: StateChanges.TableSeen,
      there: Boolean,
      floor: Long,
      saved: Option[SequenceState],
      before: Option[SourceState],
      planned: Option[BatchSeq],
      taken: Option[(Recoveries.TakenFrom, CommitMetadata.State)] = None,
      sets: Boolean = false,
      say: Option[Say] = None,
      abandoned: Option[(BatchSeq, String)] = None,
      answered: Option[BatchSeq] = None,
      found: String = ""
  ) {

    /**
     * The batch of the sequence that is planned and that the recovery leaves planned: the
     * next run of the sequence finishes it.
     */
    def staysPlanned: Option[BatchSeq] = planned.filterNot(batch => abandoned.exists(_._1 == batch))

    /** The last batch of the sequence that the table has. */
    def last: Option[BatchSeq] = seen.transaction.flatMap(BatchSeq.of(_).toOption)

    /**
     * This, with a state that an operator gives where nothing says it: said to the table
     * under its last batch of the sequence, and set in the control plane where there is a
     * batch to keep it under.
     */
    def given(state: CommitMetadata.State): Todo = copy(
      taken = Some(Recoveries.TakenFrom.Given -> state),
      sets = last.nonEmpty || before.nonEmpty,
      say = Option.when(there)(Say(last, state))
    )
  }

  /** What there is of a sequence. */
  sealed trait Look {
    def sequence: TxnAppId
  }

  object Look {

    /** A run of the sequence goes on as it is: there is nothing to recover. */
    final case class Well(sequence: TxnAppId, said: String) extends Look

    /** Nothing is recovered, and why: what another command mends, or what nothing does. */
    final case class Refused(sequence: TxnAppId, why: String) extends Look

    /**
     * The table has what the control plane does not, and nothing says the state of the
     * sequence after its last batch: it is lost, and an operator gives one, or reads the
     * source again.
     *
     * @param todo what the recovery does once a state is given (`Todo.given`)
     * @param forgottenAlone whether the one state that can be given is none: the beginning
     */
    final case class Lost(
        sequence: TxnAppId,
        why: String,
        todo: Todo,
        forgottenAlone: Boolean = false
    ) extends Look

    /** The table has what the control plane does not, and says its state. */
    final case class Recoverable(sequence: TxnAppId, todo: Todo) extends Look
  }
}
