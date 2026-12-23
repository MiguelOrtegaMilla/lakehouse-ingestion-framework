package lakehouse.ingestion.core.control

import java.time.Instant

import io.circe.JsonObject

import lakehouse.ingestion.core.config.{RelativePath, SourceId, Unwritten}

/**
 * Which process ran a run: `<host>:<pid>:<when the process started, in milliseconds>`.
 *
 * It answers "which instance" in the audit trail, and tells two runs of one host apart when
 * they overlap. The start is there because a process id is used again: in a container every
 * process is number 1.
 */
final class InstanceId private (val value: String) extends AnyVal {
  override def toString: String = value
}

object InstanceId {

  val MaxLength = 200

  def of(host: String, pid: Long, started: Instant): InstanceId = {
    // A host name has no ':' and nothing a terminal would obey; what is not one is not kept.
    val name = host.filter(c => c.isLetterOrDigit || c == '.' || c == '-' || c == '_').take(120)
    new InstanceId(s"${if (name.isEmpty) "unknown-host" else name}:$pid:${started.toEpochMilli}")
  }

  /** An id as it is read back from the database. */
  def parse(text: String): Either[String, InstanceId] =
    if (text.isEmpty) Left("is empty")
    else if (text.length > MaxLength) Left(s"is longer than $MaxLength characters")
    else if (text.exists(c => c < 0x21 || c == 0x7f))
      Left("has a space or a control character in it")
    else Right(new InstanceId(text))
}

/**
 * Who asked an operator's action of a source, and why (ADR-0021 §1).
 *
 * Who is the user of the operating system that ran the process, as the process reports it: a
 * datum of the audit trail, which says where to ask, and not an identity that anything verified.
 * Anyone who can run the command with the secret of the engine's role can say they are anyone.
 *
 * @param requestedBy who, as the process says it
 * @param reason why, for a person to read: required, and one line
 */
final case class OperatorRequest private (requestedBy: String, reason: String)

object OperatorRequest {

  val MaxReason = 1000
  val MaxRequestedBy = 200

  /**
   * A request from what the process says of its user and what the command was told.
   *
   * The user is kept as a name: what a name of a user does not have, a character that a
   * terminal would obey among them, is left out, and a user that is nothing that can be kept is
   * `unknown`. The reason is refused rather than changed: it is what a person wrote, and is to
   * be read as they wrote it.
   */
  def of(user: String, reason: String): Either[String, OperatorRequest] = {
    val name = user.filter(c => c.isLetterOrDigit || ".-_@\\".contains(c)).take(MaxRequestedBy)
    val text = reason.trim
    if (text.isEmpty) Left("--reason says nothing: an operator's action says why it was asked for")
    else if (text.codePointCount(0, text.length) > MaxReason)
      Left(s"--reason is longer than $MaxReason characters")
    else
      Unwritten.firstOutside(text, printable) match {
        case Some((codePoint, at)) =>
          Left(
            s"--reason has ${Unwritten.describe(codePoint)} at position $at: a reason is one " +
              "line of text, with no character that a terminal obeys"
          )
        case None => Right(new OperatorRequest(if (name.isEmpty) "unknown" else name, text))
      }
  }

  /** A request as it is read back from the database. */
  def stored(requestedBy: String, reason: String): OperatorRequest =
    new OperatorRequest(requestedBy, reason)

  private def printable(codePoint: Int): Boolean =
    !(Character.getType(codePoint) match {
      case Character.CONTROL | Character.FORMAT | Character.LINE_SEPARATOR |
          Character.PARAGRAPH_SEPARATOR | Character.SURROGATE | Character.UNASSIGNED =>
        true
      case _ => false
    })
}

/**
 * The table that a compaction puts together (ADR-0031 §1, ADR-0033 §5): the table of its source
 * in its layer, or the quarantine of the source there.
 *
 * @param name the table by the name that its source gives it, relative to the lake, as the
 *   outputs of a batch name a table (`BatchOutput`). It is what a person reads, and what tells
 *   the compaction of a quarantine from that of the table of its source
 * @param lease the lease that the compaction runs under: that of the compaction of the table,
 *   by the identity of the table (`LeaseKey.compaction`), and of no sequence
 */
final case class CompactedTable(name: RelativePath, lease: LeaseKey) {
  require(
    lease.ofACompaction,
    s"a compaction runs under the lease of the compaction of its table, and $lease is that of " +
      "a sequence"
  )
}

/**
 * The table that a vacuum deletes the files of that it has no longer (ADR-0034): the table of
 * its source in its layer, or the quarantine of the source there.
 *
 * @param name the table by the name that its source gives it, relative to the lake, as that of a
 *   compaction is (`CompactedTable`)
 * @param lease the lease that the vacuum runs under, which is that of the compaction of the
 *   table (`LeaseKey.compaction`) and none of its own: one run of the two has a table at a time
 */
final case class VacuumedTable(name: RelativePath, lease: LeaseKey) {
  require(
    lease.ofACompaction,
    s"a vacuum runs under the lease of the compaction of its table, and $lease is that of a " +
      "sequence"
  )
}

/**
 * The quarantine that an expiry deletes the records from that it has kept long enough
 * (ADR-0035): that of its source in its layer.
 *
 * @param name the table by the name that its source gives it, relative to the lake, as that of a
 *   compaction is (`CompactedTable`)
 * @param lease the lease that the expiry runs under, which is that of the compaction of the
 *   table (`LeaseKey.compaction`) and none of its own, as a vacuum has it
 */
final case class ExpiredTable(name: RelativePath, lease: LeaseKey) {
  require(
    lease.ofACompaction,
    s"an expiry runs under the lease of the compaction of its table, and $lease is that of a " +
      "sequence"
  )
}

/**
 * What an erasure is of (ADR-0035), as far as the control plane is told: how much, and never
 * what. The keys are in the file that the operator gave the command, and nowhere else.
 *
 * @param keys how many keys it was given
 * @param keepsRejectedMillis for how long its source keeps a record that it rejected
 *   (`quarantine.retention`). The records that Bronze rejected are text that was not read as a
 *   row, which no erasure looks into by key: they go by their age, and this says by when
 */
final case class Erasure(keys: Long, keepsRejectedMillis: Long) {
  require(keys >= 1, s"an erasure is of one key or more: $this")
  require(
    keepsRejectedMillis >= 1,
    s"a source keeps what it rejected for some time, and not for ever: $this"
  )
}

/**
 * What is known of a run when it starts, and never changes: who runs, what, with which
 * configuration (discovery §13.2). The control plane lets none of it be written twice.
 *
 * @param appVersion the version of the application that runs it
 * @param configHash the hash of the configuration it runs with, whose snapshot is stored
 * @param request who asked for it and why: for an operator's action, and for no other run
 * @param backfill the backfill whose sequence it acts on; none, for the regular sequence of its
 *   source. Which a run may act on is its kind's to say (`RunKind.ofRegular`, `ofBackfills`)
 * @param compacts the table that it compacts: for a compaction, and for no other run
 * @param vacuums the table that it vacuums: for a vacuum, and for no other run
 * @param expires the quarantine that it deletes old records from: for an expiry, and for no
 *   other run
 * @param erases what it is given to erase, by how much: for an erasure, and for no other run
 */
final case class RunStart(
    id: RunId,
    source: SourceId,
    layer: Layer,
    kind: RunKind,
    instance: InstanceId,
    appVersion: String,
    configHash: String,
    request: Option[OperatorRequest] = None,
    backfill: Option[BackfillId] = None,
    compacts: Option[CompactedTable] = None,
    vacuums: Option[VacuumedTable] = None,
    expires: Option[ExpiredTable] = None,
    erases: Option[Erasure] = None
) {
  require(
    kind.operators == request.nonEmpty,
    s"a run of the kind $kind says who asked for it and why exactly when an operator asks for it"
  )
  require(
    if (backfill.isEmpty) kind.ofRegular else kind.ofBackfills,
    s"a run of the kind $kind does not act on " +
      backfill.fold("the regular sequence of its source")(id => s"the sequence of the backfill $id")
  )

  require(kind.of(layer), s"a run of the kind $kind does not act on a sequence of $layer")

  require(
    (kind == RunKind.Compact) == compacts.nonEmpty,
    s"a run of the kind $kind says the table that it compacts exactly when it is a compaction"
  )

  require(
    (kind == RunKind.Vacuum) == vacuums.nonEmpty,
    s"a run of the kind $kind says the table that it vacuums exactly when it is a vacuum"
  )

  require(
    (kind == RunKind.Expire) == expires.nonEmpty,
    s"a run of the kind $kind says the quarantine that it expires exactly when it is an expiry"
  )

  require(
    (kind == RunKind.Erase) == erases.nonEmpty,
    s"a run of the kind $kind says how many keys it erases exactly when it is an erasure"
  )

  /**
   * The sequence that its batch belongs to: the regular one, or that of its backfill. A run
   * that plans no batch is of a sequence all the same: the one that it acts on, or, for a
   * compaction, a vacuum, an expiry and an erasure, the regular one of its source and layer,
   * beside whose runs it is seen.
   */
  def txnAppId: TxnAppId =
    backfill.fold(TxnAppId.of(source, layer))(TxnAppId.backfill(source, layer, _))

  /**
   * What it must hold the lease of: its sequence, by the same name. Or, for a compaction, a
   * vacuum and an expiry, the compaction of its table, so that one of them runs on a table at a
   * time, whichever of its sources asked for it (ADR-0031 §1, ADR-0034, ADR-0035).
   *
   * An erasure holds more than one: this one, which is that of the regular sequence of its
   * source in Bronze and the lease that its row is born with, and those of every other sequence
   * of the source and of the compaction of each table that it deletes from (ADR-0035).
   */
  def leaseKey: LeaseKey =
    compacts
      .map(_.lease)
      .orElse(vacuums.map(_.lease))
      .orElse(expires.map(_.lease))
      .getOrElse(backfill.fold(LeaseKey.of(source, layer))(LeaseKey.backfill(source, layer, _)))

  /**
   * Whether the lease that it holds is of a table, and not of a sequence: a compaction, a
   * vacuum and an expiry. Such a run plans no batch and commits none, and a batch of its
   * sequence is of a run of its source.
   */
  def holdsATable: Boolean = compacts.nonEmpty || vacuums.nonEmpty || expires.nonEmpty
}

/**
 * What a compaction did, as its run says it when it ends (ADR-0031 §1). None of it is counted
 * by the run: it is what the run asked for, and what its commit says.
 *
 * @param whole whether it compacted its table whole, or the partition of its source alone,
 *   which it does where the table is partitioned by its source when the compaction reads it
 * @param underLeases whether its last attempt held the lease of every sequence that writes
 *   what it compacted, which a compaction takes once it lost its attempts with none
 *   (ADR-0033): it held them, whatever became of the attempt after
 * @param commit what its commit says; none where it made none: there was nothing to put
 *   together, or it failed
 * @param waitedForLeases whether its last attempt asked for those leases and did not come to
 *   hold them all: its wait ran out, it was asked to stop while it waited, or it lost one of
 *   them meanwhile. It compacted nothing under them, and committed nothing
 */
final case class Compaction(
    whole: Boolean,
    underLeases: Boolean,
    commit: Option[Compaction.Commit],
    waitedForLeases: Boolean = false
) {
  require(
    !waitedForLeases || (!underLeases && commit.isEmpty),
    s"a compaction that waited for the leases of its writers and did not hold them all " +
      s"compacted nothing under them, and committed nothing: $this"
  )
}

object Compaction {

  /**
   * The commit of a compaction, as the log of its table has it: it takes files away and adds
   * files, and no row.
   *
   * @param version the version of the table that it made
   */
  final case class Commit(
      version: Long,
      filesRemoved: Long,
      bytesRemoved: Long,
      filesAdded: Long,
      bytesAdded: Long
  ) {
    require(
      Seq(version, filesRemoved, bytesRemoved, filesAdded, bytesAdded).forall(_ >= 0),
      s"the commit of a compaction counts nothing below zero: $this"
    )
  }
}

/**
 * What a vacuum did (ADR-0034): by what it went, and what its two commits say. It is said by its
 * run when it ends, and, of a vacuum that ended without saying the commit of its end, by the
 * next vacuum of its table, which reads its commits in the log.
 *
 * @param retentionMillis for how long its table keeps a file that it has no longer, which is
 *   what the vacuum went by
 * @param horizon the moment from which its table kept its files when the vacuum looked for the
 *   runs in flight that write it, by the clock of the control plane, which is the clock that
 *   says when each of them started. Its run says it; none, of a vacuum whose commits another
 *   found in the log, which do not say it
 * @param start what the commit of its start says; none where it made none: it failed before, or
 *   it deleted nothing for a run in flight
 * @param end what the commit of its end says; none where it made none. With a start, the vacuum
 *   died or failed between the two, and how many files it deleted is not known
 * @param log what it left of the log of its table, once its `VACUUM` had ended (ADR-0035):
 *   said by its run alone, of a vacuum that got that far. No commit says it, so none, of a
 *   vacuum whose commits another found in the log
 */
final case class Vacuum(
    retentionMillis: Long,
    horizon: Option[Instant],
    start: Option[Vacuum.Start],
    end: Option[Vacuum.End],
    log: Option[Vacuum.Log] = None
) {
  require(retentionMillis >= 0, s"a table keeps a file for no time below none: $this")
  require(
    horizon.forall(_.toEpochMilli >= 0),
    s"the horizon of a vacuum is no moment before 1970: $this"
  )
  require(
    end.forall(ended => start.exists(_.version < ended.version)),
    s"the commit of the end of a vacuum comes after that of its start: $this"
  )
  require(
    log.forall(left => end.exists(_.version <= left.checkpoint)),
    s"a vacuum looks at the log of its table once the commit of its end is in it: $this"
  )

  /**
   * How many of what it was to delete it did not: of a vacuum that says both its commits, where
   * the second says fewer deleted than the first was to delete. A vacuum that is denied the
   * delete of a file completes all the same, and says it nowhere else. Delta counts
   * directories with the files, and among them one that it cannot delete, for the files in it
   * that are not old enough: the count alone does not say that a file was left behind, and
   * whoever vacuums looks at what is there (`Vacuums`).
   */
  def filesLeft: Option[Long] =
    for {
      started <- start
      ended <- end
      left = started.filesToDelete - ended.filesDeleted if left > 0
    } yield left
}

object Vacuum {

  /**
   * What a vacuum left of the log of its table (ADR-0035). A commit of a table says the least
   * and greatest value of the columns of each file that it adds, and stays in the log after
   * the file is deleted; and the LogStore keeps a copy of each commit in a temporary file. So a
   * vacuum writes a checkpoint of its table, at which Delta takes out of the log the commits
   * that the table keeps no longer (`delta.logRetentionDuration`), and collects the temporary
   * files that nothing needs.
   *
   * @param checkpoint the version of the table that the checkpoint is of
   * @param firstCommit the first version whose commit the log still has, after it
   * @param tempsRemoved the temporary files of commits that it removed: of a commit that is
   *   published, or that Delta took out of the log, or of no commit, and older than the moment
   *   from which the table keeps its files
   * @param tempsKept those that it left: of a commit that is not finished, or that is its only
   *   copy, or of no commit and not that old
   */
  final case class Log(checkpoint: Long, firstCommit: Long, tempsRemoved: Long, tempsKept: Long) {
    require(
      Seq(checkpoint, firstCommit, tempsRemoved, tempsKept).forall(_ >= 0),
      s"what a vacuum left of a log counts nothing below zero: $this"
    )
    require(
      firstCommit <= checkpoint,
      s"the log of a table has the commits from its last checkpoint on: $this"
    )
  }

  /**
   * The commit of the start of a vacuum, made before it deletes anything.
   *
   * @param version the version of the table that it made
   * @param filesToDelete the files that the vacuum was to delete
   */
  final case class Start(version: Long, filesToDelete: Long, bytesToDelete: Long) {
    require(
      Seq(version, filesToDelete, bytesToDelete).forall(_ >= 0),
      s"the commit of the start of a vacuum counts nothing below zero: $this"
    )
  }

  /**
   * The commit of the end of a vacuum.
   *
   * @param version the version of the table that it made
   * @param filesDeleted the files that it deleted
   * @param directories the directories of the table that it went through
   * @param completed whether it says that the vacuum completed, and not that it failed
   */
  final case class End(version: Long, filesDeleted: Long, directories: Long, completed: Boolean) {
    require(
      Seq(version, filesDeleted, directories).forall(_ >= 0),
      s"the commit of the end of a vacuum counts nothing below zero: $this"
    )
  }
}

/**
 * What a run counted. Each is there when something counted it: a count that is missing says
 * that nothing did, which is not zero.
 *
 * They are written with the end of the run, in one statement: what ended does not change.
 *
 * @param retries steps that were run again after a transient failure
 * @param writeConflicts writes that were run again because another writer changed the table
 * @param commitContention versions of a table that another writer took first
 * @param rowsSuperseded of a run into Silver: the images that a later image of the same key in
 *   the batch took the place of (ADR-0032 §6)
 * @param rowsNotApplied of a run into Silver: the changes that its `MERGE` was given and did not
 *   apply to the row of their key, which was after them, or was them already (ADR-0028 §4,
 *   ADR-0032 §6)
 * @param rowsLate of `rowsNotApplied`, those whose key had a row after them, which came late: the
 *   others had the values of their row already. None where it is not known, with how many were
 *   not applied known all the same
 * @param rejectedByType the records of `rowsRejected` by why, as their quarantine names them
 *   (`Quarantine.ErrorType`), each once, and a type that has none is not there. None where the
 *   run set nothing apart, which `rowsRejected` says, or does not know why: a run that rolls a
 *   batch forward, whose commits say how many records it set apart, and not why
 */
final case class RunCounts(
    rowsRead: Option[Long] = None,
    rowsWritten: Option[Long] = None,
    rowsRejected: Option[Long] = None,
    bytesRead: Option[Long] = None,
    retries: Option[Int] = None,
    writeConflicts: Option[Int] = None,
    commitContention: Option[Int] = None,
    rowsSuperseded: Option[Long] = None,
    rowsNotApplied: Option[Long] = None,
    rowsLate: Option[Long] = None,
    rejectedByType: Option[Map[String, Long]] = None
)

object RunCounts {
  val Nothing: RunCounts = RunCounts()
}

/** How a run that was running says it ended. That it was abandoned is said by another. */
sealed trait RunEnd {
  def status: RunStatus
  def counts: RunCounts

  /** What it compacted, and how: of a compaction that got as far as its table, and of no other. */
  def compaction: Option[Compaction]

  /** What it vacuumed: of a vacuum that got as far as its table, and of no other. */
  def vacuum: Option[Vacuum]

  /** The run in flight that a vacuum deleted nothing for (ADR-0034): of one that failed so. */
  def keptFor: Option[RunId]
}

object RunEnd {

  /**
   * @param nothingPlanned for a run that planned no batch, what its plan saw of the source: why
   *   there was nothing to read, as the connector of the source says it
   */
  final case class Succeeded(
      counts: RunCounts = RunCounts.Nothing,
      nothingPlanned: Option[JsonObject] = None,
      compaction: Option[Compaction] = None,
      vacuum: Option[Vacuum] = None
  ) extends RunEnd {
    override def status: RunStatus = RunStatus.Succeeded
    override def keptFor: Option[RunId] = None
  }

  /**
   * @param message what went wrong, for a person. Never a secret
   * @param keptFor the run in flight that a vacuum deleted nothing for, which then says by what
   *   horizon it went, and no commit
   */
  final case class Failed(
      failure: FailureClass,
      message: String,
      counts: RunCounts = RunCounts.Nothing,
      compaction: Option[Compaction] = None,
      vacuum: Option[Vacuum] = None,
      keptFor: Option[RunId] = None
  ) extends RunEnd {
    require(
      keptFor.forall(_ => vacuum.exists(_.start.isEmpty)),
      s"a vacuum that deleted nothing for the run ${keptFor.fold("")(_.toString)} says by what " +
        "horizon it went, and no commit"
    )
    override def status: RunStatus = RunStatus.Failed
  }
}

/** Why a run failed, as the audit trail has it. */
final case class RunFailure(failure: FailureClass, message: String)

/**
 * A run as the control plane has it.
 *
 * @param epoch the epoch of the lease it took; none, if it was skipped
 * @param batch the batch it planned or recovered, once it has one
 * @param startedAt by the clock of the database, as every time of the control plane
 * @param compaction what a compaction did, once it ended having got as far as its table
 * @param compactionFrom the version that the table of a compaction had when the run first looked
 *   at it: every commit of the run is after it. None, for a compaction that did not get as far as
 *   its table, or whose table is not there yet, and for every other run
 * @param skippedFor the run that a run was skipped for: the one that held the lease that it asked
 *   for, or the compaction that waited for it. None, for a run that was not skipped, and for one
 *   that was before the control plane kept it
 * @param vacuum what a vacuum did, once it ended having got as far as its table
 * @param vacuumFrom the version that the table of a vacuum had when the run looked at it to
 *   vacuum it: both its commits are after it. None, for a vacuum that did not get as far, or
 *   whose table is not there yet, and for every other run
 * @param keptFor the run in flight that a vacuum deleted nothing for
 */
final case class RunRecord(
    start: RunStart,
    txnAppId: TxnAppId,
    batch: Option[BatchSeq],
    status: RunStatus,
    epoch: Option[Epoch],
    startedAt: Instant,
    finishedAt: Option[Instant],
    counts: RunCounts,
    failure: Option[RunFailure],
    nothingPlanned: Option[JsonObject] = None,
    compaction: Option[Compaction] = None,
    compactionFrom: Option[Long] = None,
    skippedFor: Option[RunId] = None,
    vacuum: Option[Vacuum] = None,
    vacuumFrom: Option[Long] = None,
    keptFor: Option[RunId] = None
)
