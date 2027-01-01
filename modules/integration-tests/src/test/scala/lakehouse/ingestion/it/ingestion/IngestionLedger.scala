package lakehouse.ingestion.it.ingestion

import java.time.Instant
import java.util.UUID

import scala.concurrent.duration.FiniteDuration

import io.circe.Json
import lakehouse.ingestion.core.control.{BatchStatus, Layer, RunId, RunKind, RunStatus}
import lakehouse.ingestion.engine.delta.CommitMetadata

/**
 * What the control plane, the tables of a source and `processed_file` must say of each other
 * once no run of the source is in flight (P7.2): of one sequence of the source, its regular one
 * or that of a backfill, each with its own batches, runs and state, in the tables that they
 * share (P7.6).
 *
 * Each test of a run checks what it is about. This checks what every one of them stands on,
 * whatever the test did before: a batch that is committed is in its table once, and in no
 * other; a batch that was given up is in none; a row says a run, and the run says its batch; the
 * state is that of the last batch, or of the reset after it; each reset was of the state that
 * there was, and went on from its last batch; the files taken are those of the committed plans,
 * but for a reprocess, which reads again those of a committed batch before it and takes none;
 * a file that failed is of the plan of a batch that was given up for it, and is not taken by it
 * (ADR-0023);
 * no run is still running, and the run that committed a batch, or reset the state, succeeded. A
 * test that kills a run, takes its lease over or changes its source asks it of what is left once the
 * next run has finished.
 *
 * A backfill is a sequence whose state is its progress, and the same rules hold of it. And two
 * of its own: its chunks follow each other from the start of its range to its end, each where
 * the last one committed before it ended, with no gap and nothing read twice; and it is
 * complete exactly when its chunks have read up to the end of its range.
 *
 * It is plain data and one pure function, so that every rule is tested on facts made by hand
 * (`IngestionLedgerSpec`): a check that cannot fail proves nothing. What reads the facts is
 * `IngestionSuite.ledgerOf`.
 *
 * '''The sequence of a source into Silver''' (P10.11) is held to the same rules, with its
 * table of Silver as the table of its data, and to what is its own (ADR-0028). A batch of it
 * reads its table of Bronze from a cursor, and each was planned from where the sequence was: the
 * cursor that the last batch committed before it left, or none, after a reset. A row of Silver is
 * written again by each batch that changes it, under the number of that batch: a batch has in
 * its table the rows that its run counted only until a later batch is there, and never more than
 * those; and no row of the source is left under a batch before the last rebuild of the table,
 * which takes the place of every one. And the source has one row for each of its keys.
 *
 * '''The staging of a sequence of Silver''' (P10.12) holds the rows of a batch while it is
 * written, and nothing once no batch is planned: a batch lets go of what it staged before it is
 * committed, and an operator's action sweeps it before it gives one up. A batch whose plan says
 * that it stages its rows has a commit there before it is in its table, and one that keeps them
 * on the disks of its run has none. And once an operator's action has swept it, the staging has
 * no file but those written within a lease of the action, which a sweep of a staging with no
 * table keeps; what a run that died left is the next sweep's.
 *
 * '''What a table says of a sequence is what the control plane has''' (E12, ADR-0037 §1, §14):
 * the commit that holds the transaction of a batch says the state of the sequence after that
 * batch, of this control plane, and it is the state that the plan of the batch gives, which the
 * control plane records when it commits the batch. So the state of the last batch of a sequence
 * is in its table as it is in the control plane, by the rule of the state above; and a table
 * that is ahead of the control plane, by a batch that is written and not committed, says what
 * the commit of that batch will record. Asked of the sequences of Bronze.
 *
 * A planned batch is not a fault: it is what a run that died leaves, and what the next run
 * recovers. Whether that run replays it or rolls it forward is decided by the table of its data
 * alone (ADR-0005 §3, step 2), so that table may have it or not, and its quarantine may have it
 * or not either way: a run that dies after its quarantine is written leaves a batch that the
 * quarantine has and its data table has not, which is replayed.
 */
object IngestionLedger {

  /** A file as `processed_file` keys it: its path under the landing root, its size and time. */
  final case class TakenFile(path: String, size: Long, modifiedMillis: Long)

  /**
   * A batch of the sequence.
   *
   * @param target the location of the table that its data was planned for
   * @param outputs the tables that its commit recorded, by location, each with its version or
   *   none, for a version that was not known
   * @param watermark what its commit moves the watermark to, from its plan
   * @param files the files of its plan, for a batch of files
   * @param reprocessOf the batch whose files it reads again, for a batch of a reprocess
   * @param window the bounds of its plan, for a chunk of a backfill; none, for a plan that has
   *   none
   * @param reads what its plan reads of the table of Bronze, for a batch of Silver
   * @param staged whether its plan says that it keeps the rows that it makes of Bronze in the
   *   staging of its source, for a batch of Silver that makes them; none, for any other
   */
  final case class Batch(
      seq: Long,
      status: BatchStatus,
      target: String,
      committedBy: Option[RunId] = None,
      outputs: Seq[Output] = Nil,
      watermark: Option[Json] = None,
      files: Set[TakenFile] = Set.empty,
      reprocessOf: Option[Long] = None,
      window: Option[Window] = None,
      reads: Option[Reads] = None,
      staged: Option[Boolean] = None
  )

  /**
   * What a batch of Silver reads of the table of Bronze of its source, by its plan (ADR-0028
   * §2): where the sequence was when it was planned, and where its commit leaves it.
   *
   * @param from the cursor that the batch was planned from; none, for a rebuild with no cursor,
   *   the first of a source or the one after a reset
   * @param to the cursor that its commit leaves
   */
  final case class Reads(kind: Reads.Kind, from: Option[Long], to: Long)

  object Reads {

    sealed abstract class Kind(val name: String)

    /** All that Bronze has of the source at `to`, in place of the rows that the table has. */
    case object Rebuild extends Kind("rebuild")

    /** The changes of the versions after `from`, up to `to`. */
    case object Range extends Kind("range")

    /** The keys that the source has, and no version of Bronze: the cursor stays where it was. */
    case object Reconcile extends Kind("reconciliation")

    def reconcile(at: Long): Reads = Reads(Reconcile, Some(at), at)
  }

  /** What a plan of a watermark reads: the rows after `lower`, and not after `upper`. */
  final case class Window(lower: Option[Instant], upper: Instant)

  /**
   * A backfill, for the facts of its sequence: its range `(from, to]`, and whether it is
   * complete. Its progress is the state of the facts.
   *
   * @param chunk the length of its chunks, as it was created with; none, where the facts do not
   *   say it
   */
  final case class Backfill(
      from: Instant,
      to: Instant,
      complete: Boolean,
      chunk: Option[FiniteDuration] = None
  )

  final case class Output(table: String, version: Option[Long])

  /** A run that acted on the sequence, with the batch that it planned or recovered. */
  final case class Run(
      id: RunId,
      batch: Option[Long],
      status: RunStatus,
      rowsWritten: Option[Long] = None,
      kind: RunKind = RunKind.Regular
  )

  final case class State(watermark: Option[Json], lastCommitted: Long, updatedBy: RunId)

  /** A reset of the state by an operator's run, as `state_change_log` has it (ADR-0021 §3). */
  final case class Reset(run: RunId, before: State, after: State)

  /**
   * A commit of a table, with the `txnVersion`s of the sequence that it carries.
   *
   * @param state the state of the sequence that the commit says, as the engine reads it
   *   (`CommitMetadata.stateOf`, ADR-0037 §1); none, for a commit that says none that can be read
   * @param run the run that the commit says wrote it (`CommitMetadata.runOf`); none, for a commit
   *   that says none that can be read
   */
  final case class Commit(
      version: Long,
      txns: Seq[Long],
      state: Option[CommitMetadata.State] = None,
      run: Option[RunId] = None
  )

  /** The rows of the sequence that a table has under one run and one batch number. */
  final case class Rows(run: String, batch: Long, count: Long)

  /**
   * What a recovery did to a sequence (`control.state_recovery`, ADR-0037 §9).
   *
   * @param takenFrom where it took the state from, as its row says it; none, where it
   *   recovered the numbers of the sequence alone
   * @param table the last batch of the sequence that its table had
   * @param watermark the watermark of the state that it took, if it has one
   * @param floor the number that the next batch of the sequence is numbered after
   * @param abandoned the planned batch that it gave up, and `answered` the one that the
   *   operator answered for, which stays planned
   * @param files how many files it says that it recorded as taken
   * @param reached for a backfill, how far the state that it took says that its chunks read
   * @param cursor for a sequence of Silver, the version of Bronze that the state that it took
   *   says; none, where it took the state of a sequence that starts again
   */
  final case class Recovery(
      run: RunId,
      takenFrom: Option[String],
      table: Option[Long],
      watermark: Option[Json],
      floor: Long,
      abandoned: Option[Long] = None,
      answered: Option[Long] = None,
      files: Long = 0,
      reached: Option[Instant] = None,
      cursor: Option[Long] = None
  )

  /**
   * The state of the sequence that a table has saved under its name (ADR-0037 §6).
   *
   * @param batch the batch that it names, and `run` the run
   * @param from what said it: "commit", "reset-state" or "recover-state"
   */
  final case class Saved(batch: Option[Long], state: CommitMetadata.State, run: RunId, from: String)

  /**
   * A table that the source writes, as its log and its rows say.
   *
   * @param commits the commits that its log still keeps, read as files
   * @param keptFrom the first version whose commit the log still keeps; none, for a table that
   *   is not there
   * @param lastTxn the last `txnVersion` of the sequence that Delta says the table has, which
   *   holds what the commits that are no longer kept had
   * @param keysTwice how many keys of the source the table has in more than one row, for a table
   *   of Silver
   */
  final case class Table(
      uri: String,
      commits: Seq[Commit] = Nil,
      keptFrom: Option[Long] = None,
      lastTxn: Option[Long] = None,
      rows: Seq[Rows] = Nil,
      keysTwice: Long = 0,
      saved: Option[Saved] = None
  )

  /**
   * The staging of a sequence of Silver (`SilverStaging`): where a batch keeps the rows that it
   * makes of Bronze while it is written.
   *
   * @param commits the commits that its log keeps, with the numbers of the batches that they
   *   staged
   * @param keptFrom the first version whose commit its log keeps; none, where it has no table
   * @param rows how many rows its last version has
   * @param files when each file under its directory was last written, but for its log and what
   *   is hidden: those of its table, and those that no commit holds
   * @param sweptAt when the run that acted last on the sequence started, where it is an
   *   operator's abandon or reset that succeeded, which swept the staging; none, else
   * @param keptFor for how long after it was last written a sweep keeps a file of a staging with
   *   no table: the time to live of a lease
   */
  final case class Staging(
      uri: String,
      keptFor: FiniteDuration,
      commits: Seq[Commit] = Nil,
      keptFrom: Option[Long] = None,
      rows: Long = 0,
      files: Seq[Instant] = Nil,
      sweptAt: Option[Instant] = None
  )

  /**
   * The facts of one sequence of a source.
   *
   * @param batches the batches of the sequence
   * @param runs the runs that acted on it
   * @param state the state of the source, for its regular sequence; the progress of the
   *   backfill, for that of a backfill
   * @param data every table that a batch of the sequence was planned for, and the one that the
   *   configuration of the source names, with the commits and the rows of the sequence
   * @param resets the resets of the state, in the order they were made
   * @param backfill the backfill whose sequence it is; none, for the regular sequence
   * @param layer the layer that the sequence writes
   * @param staging the staging of the sequence, for one of Silver
   * @param controlPlane the identity of the control plane that the facts are of, which the
   *   commits of the sequence say with its state (ADR-0037 §1). None, for facts that a test
   *   makes of no control plane, whose commits are then not asked for it
   */
  final case class Facts(
      batches: Seq[Batch],
      runs: Seq[Run],
      state: Option[State],
      taken: Set[(TakenFile, Long)],
      data: Seq[Table],
      quarantine: Table,
      resets: Seq[Reset] = Nil,
      backfill: Option[Backfill] = None,
      failed: Set[(TakenFile, Long)] = Set.empty,
      layer: Layer = Layer.Bronze,
      staging: Option[Staging] = None,
      controlPlane: Option[UUID] = None,
      recoveries: Seq[Recovery] = Nil,
      recovered: Set[(TakenFile, RunId)] = Set.empty,
      othersFloor: Long = 0
  ) {

    /**
     * The recovery that says where the sequence was when a batch was planned: the last one
     * that took a state and that the batch is numbered after, if no batch was committed
     * between the two.
     *
     * @param committed the last batch committed before `seq`, if there is one
     */
    def recoveredBefore(seq: Long, committed: Option[Long]): Option[Recovery] =
      recoveries.findLast(recovery =>
        recovery.takenFrom.nonEmpty && recovery.answered.isEmpty && recovery.floor < seq &&
          committed.forall(_ <= recovery.floor)
      )

    /**
     * The number that the batches of the sequence are numbered after, by its recoveries: what
     * a table has up to it may be of a control plane of before.
     */
    def floor: Long = recoveries.map(_.floor).maxOption.getOrElse(0L)

    /**
     * Whether what a table has under a number may be of before a recovery: the number is not
     * after the floor, and this control plane committed no batch under it.
     *
     * `othersFloor` is the same for the rows of a table of Bronze, which do not say their
     * sequence: those of a run of before, of a backfill that was recovered, are among the
     * rows that the facts of the regular sequence of the source are given.
     */
    def ofBefore(seq: Long): Boolean =
      seq <= floor && !batches.exists(batch =>
        batch.seq == seq && batch.status == BatchStatus.Committed
      )
  }

  sealed abstract class Rule(val name: String) {
    override def toString: String = name
  }

  object Rule {
    case object RecordedNotInTable extends Rule("RecordedNotInTable")
    case object InTableNotRecorded extends Rule("InTableNotRecorded")
    case object InTwoCommits extends Rule("InTwoCommits")
    case object AtAnotherVersion extends Rule("AtAnotherVersion")
    case object InAnotherTable extends Rule("InAnotherTable")
    case object AbandonedInTable extends Rule("AbandonedInTable")
    case object PlannedNotLast extends Rule("PlannedNotLast")
    case object TxnOfNoBatch extends Rule("TxnOfNoBatch")
    case object RowsOfNoRun extends Rule("RowsOfNoRun")
    case object RowsOfAnotherBatch extends Rule("RowsOfAnotherBatch")
    case object RowsOfNoWrittenBatch extends Rule("RowsOfNoWrittenBatch")
    case object BatchByTwoRuns extends Rule("BatchByTwoRuns")
    case object RowsNotAsCounted extends Rule("RowsNotAsCounted")
    case object StateNotOfLastBatch extends Rule("StateNotOfLastBatch")
    case object ResetNotChained extends Rule("ResetNotChained")
    case object ResetNotSucceeded extends Rule("ResetNotSucceeded")
    case object ReprocessNotOfCommitted extends Rule("ReprocessNotOfCommitted")
    case object FilesNotAsCommitted extends Rule("FilesNotAsCommitted")
    case object FailedNotOfAbandoned extends Rule("FailedNotOfAbandoned")
    case object StillRunning extends Rule("StillRunning")
    case object CommitterNotSucceeded extends Rule("CommitterNotSucceeded")
    case object ChunksNotTiled extends Rule("ChunksNotTiled")
    case object CompleteNotAsRead extends Rule("CompleteNotAsRead")
    case object NotFromTheCursor extends Rule("NotFromTheCursor")
    case object RowsBeforeARebuild extends Rule("RowsBeforeARebuild")
    case object KeyTwice extends Rule("KeyTwice")
    case object HeldWithNothingPlanned extends Rule("HeldWithNothingPlanned")
    case object StagedOfALocalBatch extends Rule("StagedOfALocalBatch")
    case object WrittenNotStaged extends Rule("WrittenNotStaged")
    case object LeftAfterASweep extends Rule("LeftAfterASweep")
    case object CommitWithoutItsState extends Rule("CommitWithoutItsState")
    case object StateOfAnotherControlPlane extends Rule("StateOfAnotherControlPlane")
    case object StateNotOfItsBatch extends Rule("StateNotOfItsBatch")
    case object CommitOfNoRun extends Rule("CommitOfNoRun")
    case object RecoveryOfNoRun extends Rule("RecoveryOfNoRun")
    case object FloorBelowItsTable extends Rule("FloorBelowItsTable")
    case object RecoveredNotAsSaid extends Rule("RecoveredNotAsSaid")
    case object SavedNotAsSaid extends Rule("SavedNotAsSaid")
  }

  final case class Violation(rule: Rule, message: String) {
    override def toString: String = s"$rule: $message"
  }

  /** Every way in which the facts disagree; none, for a source that is as it should be. */
  def check(facts: Facts): Seq[Violation] =
    tables(facts) ++ txns(facts) ++ rows(facts) ++ state(facts) ++ resets(facts) ++
      files(facts) ++ failed(facts) ++ reprocesses(facts) ++ runs(facts) ++ backfill(facts) ++
      silver(facts) ++ said(facts) ++ recoveries(facts) ++ saved(facts)

  // -----------------------------------------------------------------------------------------------
  // Batches and the commits of the tables
  // -----------------------------------------------------------------------------------------------

  private def holding(table: Table, seq: Long): Seq[Long] =
    table.commits.filter(_.txns.contains(seq)).map(_.version).sorted

  /**
   * Whether a table has a batch whose commit its log no longer keeps: Delta says that it has
   * the number or a later one, and the batch says a version before the first one kept, or none.
   */
  private def beyondTheLog(table: Table, seq: Long, recorded: Output): Boolean =
    table.lastTxn.exists(_ >= seq) &&
      recorded.version.forall(version => table.keptFrom.forall(version < _))

  private def tables(facts: Facts): Seq[Violation] = {
    val all = facts.data :+ facts.quarantine
    val last = facts.batches.map(_.seq).maxOption
    facts.batches.sortBy(_.seq).flatMap { batch =>
      val seq = batch.seq
      def twice(table: Table) = {
        val versions = holding(table, seq)
        Option.when(versions.size > 1)(
          Violation(
            Rule.InTwoCommits,
            s"batch $seq is in ${table.uri} at versions ${versions.mkString(", ")}"
          )
        )
      }
      batch.status match {
        case BatchStatus.Committed =>
          all.flatMap { table =>
            val versions = holding(table, seq)
            val recorded = batch.outputs.find(_.table == table.uri)
            val present = versions.nonEmpty || recorded.exists(beyondTheLog(table, seq, _))
            twice(table).toSeq ++ ((recorded, present) match {
              case (Some(_), false) =>
                Seq(
                  Violation(
                    Rule.RecordedNotInTable,
                    s"batch $seq records ${table.uri}, which has no commit of it"
                  )
                )
              case (None, true) =>
                Seq(
                  Violation(
                    Rule.InTableNotRecorded,
                    s"batch $seq is in ${table.uri} at ${versions.mkString(", ")}, and its " +
                      "commit does not record the table"
                  )
                )
              case (Some(Output(_, Some(version))), true)
                  if versions.size == 1 && versions.head != version =>
                Seq(
                  Violation(
                    Rule.AtAnotherVersion,
                    s"batch $seq records ${table.uri} at $version, and is in it at " +
                      s"${versions.head}"
                  )
                )
              case _ => Nil
            }) ++ elsewhere(facts, batch, table, present)
          }
        case BatchStatus.Abandoned =>
          // A batch writes its quarantine before its data, whatever becomes of it: one that
          // was given up afterwards has its records there (ADR-0018, discovery §13.4).
          // A batch that a recovery gave up is one that its table has of another writer:
          // what the table has under its number is not its commit.
          val ofAnother = facts.recoveries.exists(_.abandoned.contains(seq))
          facts.data.flatMap { table =>
            val versions = holding(table, seq)
            Option.when(versions.nonEmpty && !ofAnother)(
              Violation(
                Rule.AbandonedInTable,
                s"batch $seq was given up, and is in ${table.uri} at ${versions.mkString(", ")}"
              )
            )
          }
        case BatchStatus.Planned =>
          // Its data table has it or not, and its quarantine either way: the next run decides
          // by the data table alone. What it may not be is in two commits, or in another table.
          Option
            .when(!last.contains(seq))(
              Violation(
                Rule.PlannedNotLast,
                s"batch $seq is planned, and batch ${last.getOrElse(0L)} comes after it"
              )
            )
            .toSeq ++ all.flatMap { table =>
            twice(table).toSeq ++
              elsewhere(facts, batch, table, holding(table, seq).nonEmpty)
          }
      }
    }
  }

  /** A batch in a data table other than the one that it was planned for. */
  private def elsewhere(facts: Facts, batch: Batch, table: Table, present: Boolean) =
    Option.when(present && table.uri != batch.target && table.uri != facts.quarantine.uri)(
      Violation(
        Rule.InAnotherTable,
        s"batch ${batch.seq} was planned for ${batch.target}, and is in ${table.uri}"
      )
    )

  /** A number of the source's sequence in a table that no batch has. */
  private def txns(facts: Facts): Seq[Violation] = {
    val known = facts.batches.map(_.seq).toSet
    (facts.data :+ facts.quarantine).flatMap { table =>
      table.commits.flatMap(commit => commit.txns.map(commit.version -> _)).collect {
        // A number of before a recovery is of the control plane that wrote the table then.
        case (version, seq) if !known(seq) && seq > facts.floor =>
          Violation(
            Rule.TxnOfNoBatch,
            s"${table.uri} has batch $seq at version $version, and the control plane has no " +
              "such batch"
          )
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // Rows
  // -----------------------------------------------------------------------------------------------

  private def rows(facts: Facts): Seq[Violation] = {
    val runs = facts.runs.map(run => run.id.toString -> run).toMap
    val batches = facts.batches.map(batch => batch.seq -> batch).toMap

    def ofRuns(read: Table, isData: Boolean): Seq[Violation] = {
      // The rows of a run that the control plane does not have, under a number that a
      // recovery of another sequence of the source took over, are of that sequence.
      val table = read.copy(rows =
        read.rows.filterNot(rows => !runs.contains(rows.run) && rows.batch <= facts.othersFloor)
      )
      val each = table.rows.flatMap { rows =>
        val label = s"${rows.count} rows of ${table.uri} under the run ${rows.run} and batch " +
          rows.batch
        (runs.get(rows.run), batches.get(rows.batch)) match {
          // The rows of a batch of before a recovery, by a run of the control plane of then.
          case (None, _) if facts.ofBefore(rows.batch) => Nil
          case (None, _) =>
            Seq(Violation(Rule.RowsOfNoRun, s"$label: the source has no such run"))
          case (Some(run), _) if !run.batch.contains(rows.batch) =>
            Seq(
              Violation(
                Rule.RowsOfAnotherBatch,
                s"$label: the run took batch ${run.batch.fold("none")(_.toString)}"
              )
            )
          case (_, None) =>
            Seq(Violation(Rule.RowsOfNoWrittenBatch, s"$label: the source has no such batch"))
          // A quarantine keeps the records of a batch that was given up (discovery §13.4).
          case (_, Some(batch)) if isData && batch.status == BatchStatus.Abandoned =>
            Seq(Violation(Rule.RowsOfNoWrittenBatch, s"$label: the batch was given up"))
          case (_, Some(batch)) if isData && batch.target != table.uri =>
            Seq(
              Violation(
                Rule.RowsOfNoWrittenBatch,
                s"$label: the batch was planned for ${batch.target}"
              )
            )
          case _ => Nil
        }
      }
      // One commit writes a batch to a table, so one run.
      val twice = table.rows.groupBy(_.batch).toSeq.sortBy(_._1).collect {
        case (batch, groups) if groups.map(_.run).distinct.size > 1 =>
          Violation(
            Rule.BatchByTwoRuns,
            s"batch $batch has rows of ${table.uri} under the runs " +
              groups.map(_.run).distinct.sorted.mkString(", ")
          )
      }
      // The run that wrote and committed a batch counted its rows from the commit (P6.5). In
      // Bronze a row stays under the batch that wrote it; what a batch of Silver has under it
      // is asked by a rule of its own.
      val counted =
        if (!isData || facts.layer != Layer.Bronze) Nil
        else
          table.rows.groupBy(rows => (rows.batch, rows.run)).toSeq.sortBy(_._1).flatMap {
            case ((seq, run), groups) =>
              for {
                batch <- batches.get(seq).toSeq
                if batch.target == table.uri && batch.committedBy.exists(_.toString == run)
                written <- runs.get(run).flatMap(_.rowsWritten).toSeq
                there = groups.map(_.count).sum
                if written != there
              } yield Violation(
                Rule.RowsNotAsCounted,
                s"the run $run wrote and committed batch $seq, and says $written rows written; " +
                  s"${table.uri} has $there"
              )
          }
      each ++ twice ++ counted
    }

    facts.data.flatMap(ofRuns(_, isData = true)) ++ ofRuns(facts.quarantine, isData = false)
  }

  // -----------------------------------------------------------------------------------------------
  // The state, the files taken and the runs
  // -----------------------------------------------------------------------------------------------

  private def state(facts: Facts): Seq[Violation] = {
    val last = facts.batches.filter(_.status == BatchStatus.Committed).maxByOption(_.seq)
    // The recovery that gave the sequence the state that it has: the one whose run the state
    // says, which no batch was committed after, and no reset made.
    val recovered =
      facts.state.flatMap(state => facts.recoveries.findLast(_.run == state.updatedBy))
    (last, facts.state) match {
      case (_, Some(state)) if recovered.nonEmpty =>
        val recovery = recovered.get
        val wrong = Seq(
          Option.when(recovery.takenFrom.isEmpty || recovery.answered.nonEmpty)(
            "took no state for the control plane"
          ),
          Option.when(state.watermark != recovery.watermark)(
            s"took the watermark ${recovery.watermark.fold("none")(_.noSpaces)}, and the state " +
              s"has ${state.watermark.fold("none")(_.noSpaces)}"
          ),
          Option.when(recovery.table.exists(_ > state.lastCommitted))(
            s"found batch ${recovery.table.getOrElse(0L)} in the table, and the state is at " +
              s"batch ${state.lastCommitted}"
          ),
          last
            .filter(_.seq > state.lastCommitted)
            .map(batch =>
              s"left the state at batch ${state.lastCommitted}, and batch ${batch.seq} is " +
                "committed"
            )
        ).flatten
        wrong.map(why =>
          Violation(
            Rule.StateNotOfLastBatch,
            s"the state was moved by the run ${recovery.run}, a recovery that $why"
          )
        )
      case (None, None) => Nil
      case (None, Some(state)) =>
        Seq(
          Violation(
            Rule.StateNotOfLastBatch,
            s"the source has a state at batch ${state.lastCommitted}, and no committed batch"
          )
        )
      case (Some(batch), None) =>
        Seq(
          Violation(
            Rule.StateNotOfLastBatch,
            s"batch ${batch.seq} is committed, and the source has no state"
          )
        )
      case (Some(batch), Some(state)) if lastReset(facts, batch).nonEmpty =>
        val reset = lastReset(facts, batch).get
        Option
          .when(state != reset.after)(
            Violation(
              Rule.StateNotOfLastBatch,
              s"the state is ${shown(state)}, and the reset by the run ${reset.run} after batch " +
                s"${batch.seq} left it ${shown(reset.after)}"
            )
          )
          .toSeq
      case (Some(batch), Some(state)) =>
        val wrong = Seq(
          Option.when(state.lastCommitted != batch.seq)(
            s"is at batch ${state.lastCommitted}, and the last committed is ${batch.seq}"
          ),
          Option.when(!batch.committedBy.contains(state.updatedBy))(
            s"was moved by the run ${state.updatedBy}, and batch ${batch.seq} was committed by " +
              batch.committedBy.fold("no run")(_.toString)
          ),
          Option.when(state.watermark != batch.watermark)(
            s"has the watermark ${state.watermark.fold("none")(_.noSpaces)}, and the plan of " +
              s"batch ${batch.seq} says ${batch.watermark.fold("none")(_.noSpaces)}"
          )
        ).flatten
        wrong.map(why => Violation(Rule.StateNotOfLastBatch, s"the state $why"))
    }
  }

  /** The last reset after the last batch committed, which the state is then of. */
  private def lastReset(facts: Facts, last: Batch): Option[Reset] =
    facts.resets.lastOption.filter(_.after.lastCommitted == last.seq)

  private def shown(state: State): String =
    s"(watermark ${state.watermark.fold("none")(_.noSpaces)}, batch ${state.lastCommitted}, " +
      s"by ${state.updatedBy})"

  /**
   * Each reset is of the state that there was: that of the reset before it, if no batch was
   * committed between them, or else that of the last batch committed. It moves no batch, and
   * says it was made by its run, a run that resets and that succeeded.
   */
  private def resets(facts: Facts): Seq[Violation] = {
    val committed = facts.batches.filter(_.status == BatchStatus.Committed).map(b => b.seq -> b)
    val byId = facts.runs.map(run => run.id -> run).toMap
    facts.resets.zipWithIndex.flatMap { case (reset, index) =>
      val was = facts.resets
        .take(index)
        .lastOption
        .filter(_.after.lastCommitted == reset.before.lastCommitted)
        .map(_.after)
        .orElse(committed.toMap.get(reset.before.lastCommitted).flatMap { batch =>
          batch.committedBy.map(State(batch.watermark, batch.seq, _))
        })
      // A state that a recovery gave a control plane that had none is in no change before.
      val givenByARecovery = facts.recoveries.exists(recovery =>
        recovery.run == reset.before.updatedBy && recovery.watermark == reset.before.watermark
      )
      val recovers = byId.get(reset.run).exists(_.kind == RunKind.Recover)
      val by = s"the ${if (recovers) "recovery" else "reset"} by the run ${reset.run}"
      Seq(
        Option.when(!was.contains(reset.before) && !givenByARecovery)(
          s"$by says the state was ${shown(reset.before)}, and it was " +
            was.fold("no state of a committed batch")(shown)
        ),
        // A reset moves no batch. A recovery takes the last batch that the table has, which
        // is never before the one that the control plane had.
        Option.when(
          if (recovers) reset.after.lastCommitted < reset.before.lastCommitted
          else reset.after.lastCommitted != reset.before.lastCommitted
        )(
          s"$by moved the last batch from ${reset.before.lastCommitted} to " +
            s"${reset.after.lastCommitted}" + (if (recovers) "" else ": the sequence goes on")
        ),
        Option.when(reset.after.updatedBy != reset.run)(
          s"$by says the state was moved by ${reset.after.updatedBy}"
        )
      ).flatten.map(Violation(Rule.ResetNotChained, _)) ++
        (byId.get(reset.run) match {
          case Some(run) if run.kind == RunKind.Reset && run.status == RunStatus.Succeeded => None
          // A recovery that changed a state that there was wrote the change down as a reset
          // does, and is held to its own row besides (`recoveries`).
          case Some(run) if recovers && run.status == RunStatus.Succeeded => None
          case found =>
            Some(
              Violation(
                Rule.ResetNotSucceeded,
                s"the state was reset by " + found.fold(s"${reset.run}, which is no run") { run =>
                  s"the run ${run.id}, of the kind ${run.kind.name}, which ended ${run.status.name}"
                }
              )
            )
        })
    }
  }

  /** A reprocess takes no file: the files it reads again were taken by the batch it names. */
  private def files(facts: Facts): Seq[Violation] = {
    val committed = facts.batches
      .filter(batch => batch.status == BatchStatus.Committed && batch.reprocessOf.isEmpty)
      .flatMap(batch => batch.files.map(_ -> batch.seq))
      .toSet
    def show(files: Set[(TakenFile, Long)]) =
      files.toSeq.sortBy { case (file, seq) => (seq, file.path) }.map { case (file, seq) =>
        s"${file.path} (${file.size} bytes, ${file.modifiedMillis} ms) by batch $seq"
      }
    show(committed -- facts.taken).map(file =>
      Violation(Rule.FilesNotAsCommitted, s"$file: in a committed plan, and not taken")
    ) ++ show(facts.taken -- committed).map(file =>
      Violation(Rule.FilesNotAsCommitted, s"$file: taken, and in no committed plan")
    )
  }

  /**
   * A file that failed was found by the batch that it names, which was given up for it, and is
   * of its plan; and no batch took it (ADR-0023 §5, §6). A batch that was given up for nothing
   * of the kind recorded none.
   */
  private def failed(facts: Facts): Seq[Violation] = {
    val bySeq = facts.batches.map(batch => batch.seq -> batch).toMap
    val taken = facts.taken.map(_._1)
    facts.failed.toSeq.sortBy { case (file, seq) => (seq, file.path) }.flatMap { case (file, seq) =>
      val what =
        s"${file.path} (${file.size} bytes, ${file.modifiedMillis} ms), failed by batch $seq"
      val ofItsBatch = bySeq.get(seq) match {
        case None => Some(s"$what, which is no batch of the sequence")
        case Some(batch) if batch.status != BatchStatus.Abandoned =>
          Some(s"$what, which is ${batch.status.name}")
        case Some(batch) if !batch.files.contains(file) =>
          Some(s"$what, whose plan does not have it")
        case _ => None
      }
      (ofItsBatch ++ Option.when(taken.contains(file))(s"$what, and taken")).map(
        Violation(Rule.FailedNotOfAbandoned, _)
      )
    }
  }

  /**
   * A batch of a reprocess reads the files of a batch before it that was committed, and no
   * others (ADR-0021 §4).
   */
  private def reprocesses(facts: Facts): Seq[Violation] = {
    val bySeq = facts.batches.map(batch => batch.seq -> batch).toMap
    facts.batches.sortBy(_.seq).flatMap { batch =>
      batch.reprocessOf.toSeq.flatMap { of =>
        val what = s"batch ${batch.seq} reprocesses batch $of"
        (bySeq.get(of) match {
          case None => Some(s"$what, which there is not")
          case Some(earlier) if earlier.status != BatchStatus.Committed =>
            Some(s"$what, which is ${earlier.status.name}")
          case Some(_) if of >= batch.seq => Some(s"$what, which is not before it")
          case Some(earlier) if earlier.files != batch.files =>
            Some(s"$what, and its files are not that batch's")
          case Some(_) => None
        }).map(Violation(Rule.ReprocessNotOfCommitted, _))
      }
    }
  }

  private def runs(facts: Facts): Seq[Violation] = {
    val byId = facts.runs.map(run => run.id -> run).toMap
    facts.runs.filter(_.status == RunStatus.Running).map { run =>
      Violation(Rule.StillRunning, s"the run ${run.id} is still running")
    } ++ facts.batches.filter(_.status == BatchStatus.Committed).sortBy(_.seq).flatMap { batch =>
      batch.committedBy.flatMap(byId.get) match {
        case Some(run) if run.status == RunStatus.Succeeded => None
        case found =>
          Some(
            Violation(
              Rule.CommitterNotSucceeded,
              s"batch ${batch.seq} was committed by " +
                found.fold(batch.committedBy.fold("no run")(id => s"$id, which is no run")) { run =>
                  s"the run ${run.id}, which ended ${run.status.name}"
                }
            )
          )
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // A backfill
  // -----------------------------------------------------------------------------------------------

  /**
   * The chunks of a backfill follow each other: each, whatever became of it, starts where the
   * last chunk committed before it ended, or at the start of the range for the first, and ends
   * after that and no later than the end of the range. And the backfill is complete exactly
   * when the chunks committed have read up to the end of its range.
   */
  private def backfill(facts: Facts): Seq[Violation] = facts.backfill.toSeq.flatMap { range =>
    // A chunk starts where the chunks committed before it read up to, or where the state
    // that a recovery took says, if the recovery came after them (ADR-0037 §9).
    val start = (Option.empty[Long], Option.empty[Instant], Vector.empty[Violation])
    val (last, byItsChunks, untiled) =
      facts.batches.sortBy(_.seq).foldLeft(start) { case ((committed, reached, found), batch) =>
        val from = facts
          .recoveredBefore(batch.seq, committed)
          .flatMap(_.reached)
          .orElse(reached)
          .getOrElse(range.from)
        val wrong = batch.window match {
          case None => Some(s"chunk ${batch.seq} has a plan with no window")
          case Some(Window(lower, _)) if !lower.contains(from) =>
            Some(
              s"chunk ${batch.seq} starts at ${lower.fold("no moment")(_.toString)}, and the " +
                s"chunks committed before it read up to $from"
            )
          case Some(Window(_, upper)) if !upper.isAfter(from) || upper.isAfter(range.to) =>
            Some(s"chunk ${batch.seq} ends at $upper, outside ($from, ${range.to}]")
          case Some(_) => None
        }
        val ends = batch.status == BatchStatus.Committed
        (
          if (ends) Some(batch.seq) else committed,
          if (ends) batch.window.map(_.upper).orElse(Some(from)) else reached,
          found ++ wrong.map(Violation(Rule.ChunksNotTiled, _))
        )
      }
    // A recovery after the last chunk committed says how far the backfill read.
    val reached =
      facts.recoveredBefore(Long.MaxValue, last).flatMap(_.reached).orElse(byItsChunks)
    val read = reached.contains(range.to)
    untiled ++ Option.when(range.complete != read)(
      Violation(
        Rule.CompleteNotAsRead,
        if (range.complete)
          s"the backfill is complete, and its chunks committed read up to " +
            s"${reached.getOrElse(range.from)}, short of ${range.to}"
        else s"the chunks committed read up to ${range.to}, and the backfill is not complete"
      )
    )
  }

  // -----------------------------------------------------------------------------------------------
  // The state of the sequence, as the commits of its batches say it (ADR-0037 §1)
  // -----------------------------------------------------------------------------------------------

  /**
   * The commit that holds the transaction of a batch, in a table of the data of the sequence,
   * says the state of the sequence once that batch is committed: one that can be read, of the
   * control plane of the facts, and what the control plane has for that batch, which is what
   * its plan gives. The watermark that its commit in the control plane records; and, for a
   * chunk of a backfill, the range and the chunk of the backfill, and whether the chunk ends its
   * range. A commit of the regular sequence says nothing of a backfill.
   *
   * It is asked of every such commit that the log keeps, whatever the batch came to: one that
   * is written and not committed says what its commit will record, and so the table is never
   * ahead of the control plane by more than the batch that the control plane planned. The
   * quarantine of a source says no state, and is not asked.
   */
  private def said(facts: Facts): Seq[Violation] = facts.controlPlane.toSeq.flatMap { plane =>
    val batches = facts.batches.map(batch => batch.seq -> batch).toMap
    // Whose a commit is (ADR-0037 §8, §10): the commit that holds the transaction of a batch,
    // in the table of the rows and in the quarantine alike, says a run that the control plane
    // has for the source. A run takes no other for a batch of its sequence.
    val known = facts.runs.map(_.id).toSet
    val ofNoRun = for {
      table <- facts.data :+ facts.quarantine
      commit <- table.commits
      seq <- commit.txns
      if !commit.run.exists(known) && !facts.ofBefore(seq)
    } yield Violation(
      Rule.CommitOfNoRun,
      s"the commit of batch $seq at version ${commit.version} of ${table.uri} says " +
        commit.run
          .fold("no run that can be read")(run => s"the run $run, which the source does not have")
    )
    ofNoRun ++ (for {
      table <- facts.data
      commit <- table.commits
      seq <- commit.txns
      // A commit of before a recovery says the control plane that wrote the table then.
      if !facts.ofBefore(seq)
      at = s"the commit of batch $seq at version ${commit.version} of ${table.uri}"
      violation <- commit.state match {
        case None =>
          Seq(
            Violation(
              Rule.CommitWithoutItsState,
              s"$at says no state of its sequence that can be read"
            )
          )
        case Some(state) =>
          val ofAnother = Option.when(state.controlPlane != plane)(
            Violation(
              Rule.StateOfAnotherControlPlane,
              s"$at says the control plane ${state.controlPlane}, and this one is $plane"
            )
          )
          // A transaction of no batch is told by its own rule.
          val notOfItsBatch = batches.get(seq).toSeq.flatMap { batch =>
            val expected = facts.backfill.map { range =>
              (range.from, range.to, batch.window.exists(_.upper == range.to))
            }
            val saidOfIt = state.backfill.map(of => (of.from, of.to, of.complete))
            val chunk = for {
              range <- facts.backfill
              length <- range.chunk
              of <- state.backfill if of.chunk != length
            } yield s"chunks of ${of.chunk}, and the backfill has chunks of $length"
            Seq(
              Option.when(state.watermark != batch.watermark)(
                s"the watermark ${state.watermark.fold("none")(_.noSpaces)}, and the plan of " +
                  s"the batch gives ${batch.watermark.fold("none")(_.noSpaces)}"
              ),
              Option.when(saidOfIt != expected)(
                s"${saidOfIt.fold("no backfill")(of => s"the backfill $of")}, and the control " +
                  s"plane has ${expected.fold("none")(of => s"$of")} for the batch"
              ),
              chunk
            ).flatten.map(why => Violation(Rule.StateNotOfItsBatch, s"$at says $why"))
          }
          ofAnother.toSeq ++ notOfItsBatch
      }
    } yield violation)
  }

  // -----------------------------------------------------------------------------------------------
  // Recoveries, and the state that a table has saved
  // -----------------------------------------------------------------------------------------------

  /**
   * What a recovery did is written once, by a run that recovers and that succeeded, in the
   * transaction that ends it: a run that recovers and succeeded has one such row, and no other
   * run has any (ADR-0037 §9). Its floor is not below what its table had; the batch that it gave up is given up, and the one that it
   * answered for is one that the control plane still has, and the last that its table had;
   * the files that are recorded as taken by its run are as many as it says, and none of them
   * is in the plan of a batch that is planned or was committed.
   */
  private def recoveries(facts: Facts): Seq[Violation] = {
    val byId = facts.runs.map(run => run.id -> run).toMap
    val batches = facts.batches.map(batch => batch.seq -> batch).toMap
    val ofRuns = facts.recoveries.flatMap { recovery =>
      byId.get(recovery.run) match {
        case Some(run) if run.kind == RunKind.Recover && run.status == RunStatus.Succeeded => None
        case found =>
          Some(
            Violation(
              Rule.RecoveryOfNoRun,
              "a recovery was written by " + found.fold(s"${recovery.run}, which is no run") {
                run =>
                  s"the run ${run.id}, of the kind ${run.kind.name}, which ended " +
                    run.status.name
              }
            )
          )
      }
    }
    val written = facts.recoveries.groupBy(_.run)
    val ofRows = facts.runs
      .filter(run => run.kind == RunKind.Recover && run.status == RunStatus.Succeeded)
      .flatMap { run =>
        val rows = written.get(run.id).fold(0)(_.size)
        Option.when(rows != 1)(
          Violation(
            Rule.RecoveryOfNoRun,
            s"the run ${run.id} recovered and succeeded, and wrote down $rows recoveries"
          )
        )
      }
    // The floor of a recovery is of what it found: that of the sequence is the greatest.
    val floors = facts.recoveries.flatMap { recovery =>
      Option.when(recovery.table.exists(_ > recovery.floor))(
        Violation(
          Rule.FloorBelowItsTable,
          s"the recovery by the run ${recovery.run} found batch " +
            s"${recovery.table.getOrElse(0L)} in its table, and numbers the next after " +
            recovery.floor
        )
      )
    }
    val ofBatches = facts.recoveries.flatMap { recovery =>
      val by = s"the recovery by the run ${recovery.run}"
      Seq(
        recovery.abandoned
          .filterNot(seq => batches.get(seq).exists(_.status == BatchStatus.Abandoned))
          .map(seq => s"$by says that it gave up batch $seq, which is not given up"),
        recovery.answered
          .filterNot(seq => batches.get(seq).exists(_.status != BatchStatus.Abandoned))
          .map(seq => s"$by answers for batch $seq, which the control plane does not have so"),
        recovery.answered
          .filterNot(recovery.table.contains)
          .map(seq =>
            s"$by answers for batch $seq, and its table had " +
              recovery.table.fold("no batch")(last => s"batch $last")
          )
      ).flatten.map(Violation(Rule.RecoveredNotAsSaid, _))
    }
    val recorded = facts.recovered.toSeq.groupMap(_._2)(_._1)
    val ofFiles = (facts.recoveries.map(_.run) ++ recorded.keys).distinct.flatMap { run =>
      val said = written.get(run).map(_.map(_.files).sum)
      val there = recorded.get(run).fold(0L)(_.size.toLong)
      Option.when(!said.contains(there))(
        Violation(
          Rule.RecoveredNotAsSaid,
          s"$there files are recorded as taken by the run $run, and " +
            said.fold("it wrote down no recovery")(files => s"its recovery says $files")
        )
      )
    }
    val taken = facts.recovered.map(_._1)
    val ofPlans = facts.batches
      .filter(batch => batch.status != BatchStatus.Abandoned && batch.reprocessOf.isEmpty)
      .flatMap(batch => batch.files.toSeq.sortBy(_.path).map(_ -> batch.seq))
      .collect {
        case (file, seq) if taken(file) =>
          Violation(
            Rule.RecoveredNotAsSaid,
            s"${file.path} is recorded as taken by a recovery, and is in the plan of batch $seq"
          )
      }
    ofRuns ++ ofRows ++ floors ++ ofBatches ++ ofFiles ++ ofPlans
  }

  /**
   * The state that a table has saved under the name of the sequence is the one that something
   * said (ADR-0037 §6, §9): the commit of the batch that it names, while the log of the table
   * keeps it, and then the plan of that batch, if this control plane committed it; or an
   * action of the control plane, a reset or a recovery, by its run. An action that died after
   * it told the table, and before it wrote the control plane, left the table with its state
   * and a run that did not succeed: the action asked again finishes it.
   */
  private def saved(facts: Facts): Seq[Violation] = {
    val byId = facts.runs.map(run => run.id -> run).toMap
    val batches = facts.batches.map(batch => batch.seq -> batch).toMap
    facts.data.flatMap { table =>
      table.saved.toSeq.flatMap { saved =>
        val named = saved.batch.fold("no batch")(seq => s"batch $seq")
        val what = s"the state that ${table.uri} has saved, of $named and the run ${saved.run}"
        def unfinished(kind: RunKind): Boolean =
          byId.get(saved.run).exists(run => run.kind == kind && run.status != RunStatus.Succeeded)
        val ofThisPlane = Option.when(!facts.controlPlane.forall(_ == saved.state.controlPlane))(
          s"is of the control plane ${saved.state.controlPlane}"
        )
        def watermark(of: Option[Json]): String = of.fold("none")(_.noSpaces)
        val wrong: Seq[String] = saved.from match {
          case "commit" =>
            val commit = for {
              seq <- saved.batch
              commit <- table.commits.find(_.txns.contains(seq))
            } yield commit
            commit match {
              case Some(commit) =>
                Seq(
                  Option.when(!commit.state.contains(saved.state))(
                    s"is not the one that the commit of the batch says, at version " +
                      s"${commit.version}"
                  ),
                  Option.when(!commit.run.contains(saved.run))(
                    s"names another run than the commit of the batch, at version " +
                      s"${commit.version}"
                  )
                ).flatten
              case None =>
                // Out of the log: what the plan of the batch says, where it is of this
                // control plane. Of a batch of before a recovery, nothing says more.
                val committed = saved.batch.flatMap(batches.get).filter { batch =>
                  batch.status == BatchStatus.Committed && batch.target == table.uri
                }
                committed.toSeq.flatMap { batch =>
                  Seq(
                    ofThisPlane,
                    Option.when(saved.state.watermark != batch.watermark)(
                      s"has the watermark ${watermark(saved.state.watermark)}, and the plan " +
                        s"of the batch says ${watermark(batch.watermark)}"
                    )
                  ).flatten
                } ++ Option.when(saved.batch.isEmpty)("is of a commit, and names no batch")
            }
          case "reset-state" =>
            facts.resets.findLast(_.run == saved.run) match {
              case Some(reset) =>
                Seq(
                  ofThisPlane,
                  Option.when(saved.state.watermark != reset.after.watermark)(
                    s"has the watermark ${watermark(saved.state.watermark)}, and the reset " +
                      s"left ${watermark(reset.after.watermark)}"
                  )
                ).flatten
              case None if unfinished(RunKind.Reset) => ofThisPlane.toSeq
              case None => Seq("is of a reset that the control plane does not have")
            }
          case "recover-state" =>
            facts.recoveries.findLast(_.run == saved.run) match {
              case Some(recovery) =>
                Seq(
                  ofThisPlane,
                  Option.when(recovery.takenFrom.isEmpty)("is of a recovery that took no state"),
                  Option.when(saved.state.watermark != recovery.watermark)(
                    s"has the watermark ${watermark(saved.state.watermark)}, and the " +
                      s"recovery took ${watermark(recovery.watermark)}"
                  ),
                  Option.when(saved.batch != recovery.table)(
                    s"names another batch than the one that the recovery found in the table, " +
                      recovery.table.fold("none")(_.toString)
                  )
                ).flatten
              case None if unfinished(RunKind.Recover) => ofThisPlane.toSeq
              case None => Seq("is of a recovery that the control plane does not have")
            }
          case other => Seq(s"is said by $other, which says no state")
        }
        wrong.map(why => Violation(Rule.SavedNotAsSaid, s"$what, $why"))
      }
    }
  }

  // -----------------------------------------------------------------------------------------------
  // A sequence of Silver
  // -----------------------------------------------------------------------------------------------

  private def silver(facts: Facts): Seq[Violation] =
    if (facts.layer != Layer.Silver) Nil
    else
      fromTheCursor(facts) ++ rebuilt(facts) ++ countedInSilver(facts) ++ keys(facts) ++
        staging(facts)

  private def version(cursor: Option[Long]): String =
    cursor.fold("no cursor")(at => s"the version $at of Bronze")

  /**
   * Each batch of Silver, whatever became of it, was planned from where its sequence was: the
   * cursor that the last batch committed before it left, or none, before the first and after a
   * reset, which forgets it (ADR-0028 §13). A reset is refused while a batch is planned, so a
   * batch that is committed or planned came after every reset of the state that the batch
   * before it left; one that was given up came before the reset, or after it.
   */
  private def fromTheCursor(facts: Facts): Seq[Violation] = {
    val ordered = facts.batches.sortBy(_.seq)
    ordered.flatMap { batch =>
      batch.reads.flatMap { reads =>
        val before =
          ordered.filter(b => b.seq < batch.seq && b.status == BatchStatus.Committed).lastOption
        // A recovery after the last batch committed says where the sequence is: the cursor
        // of the state that it took, or none, which starts the sequence again.
        val recovered = facts.recoveredBefore(batch.seq, before.map(_.seq))
        val left = recovered.fold(before.flatMap(_.reads).map(_.to))(_.cursor)
        val reset = recovered.isEmpty &&
          facts.resets.exists(r => before.exists(_.seq == r.before.lastCommitted))
        val was: Set[Option[Long]] =
          if (!reset) Set(left)
          else if (batch.status == BatchStatus.Abandoned) Set(left, None)
          else Set(None)
        Option.when(!was(reads.from))(
          Violation(
            Rule.NotFromTheCursor,
            s"batch ${batch.seq}, a ${reads.kind.name}, was planned from ${version(reads.from)}, " +
              s"and its sequence was at ${version(left)}" +
              (if (reset) s", which a reset after batch ${before.fold(0L)(_.seq)} forgot" else "")
          )
        )
      }
    }
  }

  /** Whether a table has a batch: by a commit of it, or by what the control plane says. */
  private def has(table: Table, batch: Batch): Boolean =
    batch.target == table.uri &&
      (batch.status == BatchStatus.Committed || holding(table, batch.seq).nonEmpty)

  /**
   * A rebuild takes the place of every row that its table has of the source (ADR-0028 §9): none
   * is left under a batch before the last rebuild that the table has.
   */
  private def rebuilt(facts: Facts): Seq[Violation] = facts.data.flatMap { table =>
    val last = facts.batches
      .filter(batch => batch.reads.exists(_.kind == Reads.Rebuild) && has(table, batch))
      .map(_.seq)
      .maxOption
    last.toSeq.flatMap { rebuild =>
      table.rows.filter(_.batch < rebuild).sortBy(rows => (rows.batch, rows.run)).map { rows =>
        Violation(
          Rule.RowsBeforeARebuild,
          s"${rows.count} rows of ${table.uri} under the run ${rows.run} and batch " +
            s"${rows.batch}: batch $rebuild is a rebuild, which took the place of every row"
        )
      }
    }
  }

  /**
   * The run that wrote and committed a batch of Silver counted the rows that it wrote from the
   * commit. Its table has them under the batch until a later batch is there, which writes again
   * the rows that it changes, under its own number; and never more than those. A batch that
   * another run wrote, and this one committed, is not asked: its rows are under that run.
   */
  private def countedInSilver(facts: Facts): Seq[Violation] = {
    val runs = facts.runs.map(run => run.id -> run).toMap
    for {
      batch <- facts.batches.sortBy(_.seq)
      if batch.status == BatchStatus.Committed
      run <- batch.committedBy.toSeq
      written <- runs.get(run).flatMap(_.rowsWritten).toSeq
      table <- facts.data.find(_.uri == batch.target).toSeq
      ofTheBatch = table.rows.filter(_.batch == batch.seq)
      if ofTheBatch.forall(_.run == run.toString)
      there = ofTheBatch.map(_.count).sum
      later = facts.batches.exists(other => other.seq > batch.seq && has(table, other))
      if there > written || (there < written && !later)
    } yield Violation(
      Rule.RowsNotAsCounted,
      s"the run $run wrote and committed batch ${batch.seq}, and says $written rows written; " +
        s"${table.uri} has $there under it" +
        (if (later) ", more than it wrote" else ", and no batch after it is in the table")
    )
  }

  /**
   * What the staging of the sequence holds (P10.12): nothing in its last version while no batch
   * is planned; a commit of each batch whose plan stages its rows and that is in its table, where
   * the log of the staging keeps every commit that it had; none of a batch that keeps its rows
   * on the disks of its run; and, once an operator's action swept it, no file written longer
   * than a lease before the action started.
   */
  private def staging(facts: Facts): Seq[Violation] = facts.staging.toSeq.flatMap { staging =>
    def stagedIn(seq: Long) = staging.commits.exists(_.txns.contains(seq))
    val held = Option.when(
      staging.rows > 0 && !facts.batches.exists(_.status == BatchStatus.Planned)
    )(
      Violation(
        Rule.HeldWithNothingPlanned,
        s"${staging.uri} has ${staging.rows} rows in its last version, and no batch is planned"
      )
    )
    val local = facts.batches.sortBy(_.seq).filter(b => b.staged.contains(false) && stagedIn(b.seq))
    val kept = staging.keptFrom.forall(_ == 0)
    val unstaged = facts.batches.sortBy(_.seq).filter { batch =>
      kept && batch.staged.contains(true) && facts.data.exists(has(_, batch)) &&
      !stagedIn(batch.seq)
    }
    val left = staging.sweptAt.toSeq.flatMap { at =>
      val before = at.minusMillis(staging.keptFor.toMillis)
      val old = staging.files.count(_.isBefore(before))
      Option.when(old > 0)(
        Violation(
          Rule.LeftAfterASweep,
          s"${staging.uri} has $old files written before $before, a lease before the " +
            s"operator's action that acted last on the sequence started, at $at, and swept it"
        )
      )
    }
    held.toSeq ++
      local.map { batch =>
        Violation(
          Rule.StagedOfALocalBatch,
          s"batch ${batch.seq} keeps its rows on the disks of its run, and ${staging.uri} has " +
            "a commit of it"
        )
      } ++
      unstaged.map { batch =>
        Violation(
          Rule.WrittenNotStaged,
          s"batch ${batch.seq} stages its rows and is in its table, and ${staging.uri} has no " +
            "commit of it"
        )
      } ++ left
  }

  /** A source has one row of Silver for each of its keys (ADR-0028 §3). */
  private def keys(facts: Facts): Seq[Violation] =
    facts.data.filter(_.keysTwice > 0).map { table =>
      Violation(
        Rule.KeyTwice,
        s"${table.uri} has ${table.keysTwice} keys of the source in more than one row"
      )
    }
}
