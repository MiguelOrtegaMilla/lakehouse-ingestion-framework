package lakehouse.ingestion.logstore.coordination

import java.io.IOException
import java.util.UUID

/**
 * The shared state of the commit protocol (ADR-0004 §3): which tables are coordinated and which
 * writer owns each commit version. It is where the protocol gets the mutual exclusion that the
 * storage does not give.
 *
 * What every implementation guarantees, and `CoordinationStoreContract` tests:
 *
 *  - '''Atomic and linearised.''' Each operation takes effect at one instant, in one order that
 *    all callers observe, whatever thread or process they are in.
 *  - '''Repeatable.''' An operation called again with the same arguments gives the same answer
 *    and changes nothing more. A caller that lost the reply to a call repeats it to learn what
 *    happened.
 *  - '''Append-only.''' Nothing is deleted or rewritten here. An entry goes from incomplete to
 *    complete, a table from clean to tainted, and the epoch of a key to a later one, never
 *    back. Undoing any of them is an operator's decision, taken elsewhere and with other
 *    privileges.
 *  - '''Fail closed.''' An implementation that cannot answer throws an `IOException`. It never
 *    reports "not found" for something it could not look up.
 */
trait CoordinationStore {

  /** The registration of `table`, or `None` if the table is not coordinated. */
  @throws[IOException]
  def registration(table: TableUri): Option[Registration]

  /**
   * Registers `table` unless it already is. The first registration stays: a later call does not
   * change its version or its id.
   *
   * @param registeredVersion `Registration.NotYetCreated`, or the version the table is adopted at
   */
  @throws[IOException]
  def register(
      table: TableUri,
      registeredVersion: Long,
      deltaTableId: Option[String]
  ): RegisterResult

  @throws[IOException]
  def entry(table: TableUri, version: Long): Option[CommitEntry]

  /** The entry with the highest version, compared as a number. */
  @throws[IOException]
  def latestEntry(table: TableUri): Option[CommitEntry]

  /**
   * Gives the claimed version to the claim if nobody has it, if the table's registration is
   * still of the generation the claim names, for a claim that names an epoch, if that epoch is
   * the one in force under its key and the run of the claim is the one that announced it, and
   * so is each epoch of another key that it is held to as well (ADR-0033 §3), and, for a claim
   * that names a base, if every entry after
   * the base and before the version says that its commit does not change the metadata or the
   * protocol of the table: the linearisation point of a commit. Every condition is decided in
   * the one step that takes the version, also against an operator's change of the registration
   * and against an announcement of an epoch that are in flight. A claim that already owns the
   * version, from an earlier call whose reply was lost, is told so again.
   *
   * The entry records what the claim says its commit may change, and the base that it names.
   */
  @throws[IOException]
  def take(claim: Claim): TakeResult

  /**
   * Announces that `epoch` is in force under its key (ADR-0019), as the epoch of the writer
   * `by`, unless a later one is. An epoch only grows: announcing one that is not beyond the one
   * in force changes nothing.
   *
   * An epoch is of the writer that announced it (ADR-0036 §4). The one that announces again
   * the epoch that it has in force, as after a reply that was lost, is answered that it is in
   * force. Another writer that announces the same number is answered whose it is: it is not in
   * turn, and no claim of it under that epoch takes a version.
   *
   * It and `take` exclude each other, for a claim that names an epoch of the same key, as its
   * own or as one that it is held to as well. Once
   * this has returned an epoch, every claim under an earlier one has either taken its version,
   * and its entry is there for whoever reads the registry from now on, or is refused, now and
   * for ever. A writer that announces its epoch before it asks a table anything is therefore
   * answered for good, as far as the writers before it go.
   *
   * A store whose state has a version, as a schema that is migrated, announces nothing while
   * that version is not the one that it was built for, and throws: a process that outlived a
   * migration takes no turn at any work after it.
   *
   * @param by the run that announces: the one that the claims under the epoch name
   * @return the epoch in force under the key once this took effect, and whose it is: that of
   *   `epoch` as `by` announced it (`EpochInForce.isOf`), a later one that was announced
   *   before, or the same number as another writer announced it. A writer that is answered
   *   either of the last two is not in turn
   */
  @throws[IOException]
  def announce(epoch: WriterEpoch, by: UUID): EpochInForce

  /**
   * The epoch in force under each key that has one, and the writer that it is of: the writers
   * that are in turn, of which a claim takes a version.
   *
   * A read of one moment, outside the path of a commit: a later epoch may be in force by the
   * time that it is answered, and only a later one. It is for whoever asks which writers may
   * commit yet, whatever else says that they ended: one that is in turn here commits what it
   * wrote, until another announces a later epoch of its key.
   */
  @throws[IOException]
  def epochsInForce(): Map[String, EpochInForce]

  /**
   * Marks the entry of `version` complete, provided it is the one that points to `tempPath`.
   *
   * @return whether that entry exists; if it does, it is complete from now on
   */
  @throws[IOException]
  def complete(table: TableUri, version: Long, tempPath: String): Boolean

  /**
   * Taints `table`, which must be registered. The first reason stays: tainting a tainted table
   * changes nothing.
   */
  @throws[IOException]
  def taint(table: TableUri, reason: String): Unit
}

sealed trait RegisterResult

object RegisterResult {

  /** @param registration the registration this call made, with the generation it was given */
  final case class Registered(registration: Registration) extends RegisterResult

  /** @param existing the registration that stays, with its own version and id */
  final case class AlreadyRegistered(existing: Registration) extends RegisterResult
}

sealed trait TakeResult

object TakeResult {

  /** The version belongs to the claim. */
  case object Taken extends TakeResult

  /** The version belongs to another claim. */
  final case class TakenBy(owner: CommitEntry) extends TakeResult

  /** The table is not registered, so no version of it can be taken (ADR-0004 §3.5, layer 2). */
  case object NotRegistered extends TakeResult

  /**
   * The table is registered, and not under the generation of the claim: since the writer read
   * the registration, an operator adopted the table again, or reset its registry and the table
   * was registered anew. What the writer checked no longer holds, so it gets no version.
   */
  case object RegistrationChanged extends TakeResult

  /**
   * The claim names an epoch that is not the one in force under its key (ADR-0019): a later one
   * was announced, and the writer has lost its turn, or none was, and the writer never
   * announced its own. It gets no version, and will get none: an epoch only grows.
   *
   * @param inForce the epoch in force under the key of the claim; none, if none was announced
   */
  final case class EpochNotInForce(inForce: Option[Long]) extends TakeResult

  /**
   * The claim is held to the epoch of another key as well, and that one is not the one in force
   * under its key (ADR-0033 §3): the writer held some work of others for its commit, and has
   * lost it. It gets no version, and will get none, as a claim whose own epoch is not in force.
   * Of several that are not, the one that is told is the first in the order of the keys, the
   * claim's own among them.
   *
   * @param epoch the epoch that the claim is held to, and is not in force
   * @param inForce the epoch in force under its key; none, if none was announced
   */
  final case class OtherEpochNotInForce(epoch: WriterEpoch, inForce: Option[Long])
      extends TakeResult

  /**
   * The claim names an epoch, its own or one of another key that it is held to as well, whose
   * number is the one in force under its key, and it was another writer that announced it
   * (ADR-0036 §4): the application numbered two writers alike, and the turn is of the one that
   * announced. It gets no version, and will get none: the writer of an epoch does not change.
   *
   * @param epoch the epoch that the claim names, and is of another writer
   * @param announcedBy the run that announced it; none, for one announced before the store
   *   kept who did
   */
  final case class EpochOfAnotherWriter(epoch: WriterEpoch, announcedBy: Option[UUID])
      extends TakeResult

  /**
   * The claim names a base, and a commit after it may have changed the metadata or the
   * protocol of the table (ADR-0026): what the writer commits was shaped against a table that
   * may no longer be the one there. It gets no version, and would get none at a later one:
   * the entries below a version that can be claimed do not change.
   *
   * @param version the first version after the base whose entry says that its commit may
   *   change them, says nothing, or is not there
   */
  final case class ChangedSinceBase(version: Long) extends TakeResult
}
