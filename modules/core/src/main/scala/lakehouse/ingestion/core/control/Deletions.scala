package lakehouse.ingestion.core.control

import java.time.Instant

import lakehouse.ingestion.core.config.RelativePath

/**
 * A table that a run deletes rows from, as it stood when the run looked at it to do so
 * (ADR-0035): of an erasure, which has one for each table that it deletes from, and of the
 * expiry of a quarantine, which has one. It is written once, under the leases of the run, before
 * the run deletes anything there.
 *
 * @param table the table by the name that its source gives it, relative to the lake
 * @param lease the lease of the compaction of the table, which the run holds
 * @param from the version that the table had: every commit of the run in it is after that one,
 *   and it is where the commits of a run that ended without saying what it did there are looked
 *   for from
 * @param keepsFilesMillis for how long the table then kept a file that it has no longer: a row
 *   that is deleted is in the files that the table had until a vacuum that comes after that
 * @param keepsLogMillis for how long the table then kept its log, which has the least and
 *   greatest values of each file of the table
 * @param deletionVectors whether the table deleted rows by vectors, which leave a row in its
 *   file until the file is written again: the run then purges the table after it deletes
 * @param rejectedBefore for an expiry, the moment before which a record was rejected for it to
 *   be deleted, by the clock of the control plane; none, for an erasure, which deletes by key
 */
final case class Deletion(
    table: RelativePath,
    lease: LeaseKey,
    from: Long,
    keepsFilesMillis: Long,
    keepsLogMillis: Long,
    deletionVectors: Boolean,
    rejectedBefore: Option[Instant] = None
) {
  require(
    lease.ofACompaction,
    s"a run deletes from a table under the lease of its compaction, and $lease is that of a " +
      "sequence"
  )
  require(from >= 0, s"a table has no version below zero: $this")
  require(
    keepsFilesMillis >= 0 && keepsLogMillis >= 0,
    s"a table keeps a file, and its log, for no time below none: $this"
  )
}

/**
 * What a run that deletes rows did in a table that it looked at (ADR-0035): the commits that it
 * made there. It is said by the run itself, with its end, or, of a run that ended without saying
 * it, by the next run that deletes from the table, which reads its commits in the log.
 *
 * @param delete the commit that deleted the rows; none where the run made none there
 * @param purge the commit that wrote again the files in which a deletion vector hid a row,
 *   without it; none where the run made none. In a table that deletes by vectors, a row that
 *   the run deleted is then in its file still, until a run that comes after purges the table
 */
final case class Deleted(delete: Option[Deleted.Delete], purge: Option[Deleted.Purge]) {
  require(
    purge.forall(purged => delete.forall(_.version < purged.version)),
    s"the commit that purges a table comes after the one that deleted from it: $this"
  )

  /** The first of its commits, where it made any. */
  def firstVersion: Option[Long] = (delete.map(_.version) ++ purge.map(_.version)).minOption
}

object Deleted {

  /**
   * The commit that deleted the rows.
   *
   * @param rows how many rows it says that it deleted
   * @param at when it says that it was made, by the clock of its writer
   */
  final case class Delete(version: Long, rows: Long, at: Instant) {
    require(version >= 1 && rows >= 0, s"a commit that deletes counts nothing below zero: $this")
  }

  /**
   * The commit that purged the table.
   *
   * @param at when it says that it was made, by the clock of its writer
   */
  final case class Purge(version: Long, at: Instant) {
    require(version >= 1, s"a commit that purges a table is no first version of it: $this")
  }

  /** Of a run that made no commit in the table. */
  val Nothing: Deleted = Deleted(None, None)
}
