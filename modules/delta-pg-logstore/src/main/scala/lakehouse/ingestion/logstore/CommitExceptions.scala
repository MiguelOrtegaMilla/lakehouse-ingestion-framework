package lakehouse.ingestion.logstore

import java.io.IOException
import java.util.UUID

import lakehouse.ingestion.logstore.coordination.{TableUri, WriterEpoch}

/**
 * The table's registration does not allow the write (ADR-0004 §3.5, layer 2). Nothing was
 * written. Retrying does not help: an operator has to look at the table and at its registry.
 */
sealed abstract class WriteRefusedException(message: String) extends IOException(message)

/**
 * The table is not registered. It was neither created through this LogStore nor adopted, or it
 * is being reached through another path than the one it is registered under.
 */
final class TableNotRegisteredException(val table: TableUri)
    extends WriteRefusedException(
      s"$table is not a coordinated table: it was not created through this LogStore and has " +
        "not been adopted, or this is not the path it is registered under"
    )

/** A commit made outside the protocol was detected on the table, and nobody has cleared it. */
final class TableTaintedException(val table: TableUri, val reason: String)
    extends WriteRefusedException(
      s"$table is tainted and refuses writes until an operator verifies and re-adopts it: $reason"
    )

/**
 * The registry records commits that the table's log does not have: the table was deleted and
 * created again at the same path, or its log was cut short. The entries of its earlier life
 * would be taken for commits of the new one, so the registry has to be reset first.
 */
final class StaleRegistrationException(val table: TableUri, known: String)
    extends WriteRefusedException(
      s"$table is being written from an earlier version than its registry knows: $known. " +
        "If the table was deleted and created again, reset its registry first"
    )

/**
 * The table's registration changed between this writer's look at it and its claim of a version:
 * an operator adopted the table again, or reset its registry and the table was registered anew
 * (ADR-0004 §3.5). What the writer had checked about the table no longer holds, so nothing was
 * written and no version was taken. It is not a refusal of the table: a transaction that starts
 * again, from the table as it is now, may write.
 */
final class RegistrationChangedException(val table: TableUri)
    extends IOException(
      s"the registration of $table changed while a commit to it was being prepared: an operator " +
        "adopted the table again, or reset its registry. Nothing was written; the transaction " +
        "has to start again from the table as it is now"
    )

/**
 * The writer committed under an epoch that is not the one in force under its key (ADR-0019): a
 * later epoch was announced, so another writer has taken the work over, or none was, and the
 * writer never announced its own. Nothing was committed, and no version was taken.
 *
 * It is not a failure that passes. An epoch only grows, so the same commit is refused however
 * often it is made: the writer has lost its turn, and is to stop. What it was writing is the
 * work of whoever holds the turn now.
 *
 * The epoch is the writer's own, or one of another key that it held its commit to as well
 * (ADR-0033 §3): work of others that it held for the commit, and has lost. The message says
 * which: a writer commits under its own epoch, and holds its commit to the others.
 *
 * Or the number of the epoch is the one in force, and it is of another writer: the one that
 * announced it (ADR-0036 §4). The application numbered two writers alike, as the writers of a
 * control plane that was made anew are numbered like those of the one before; an epoch is of
 * one writer, and this one never had the turn.
 *
 * @param epoch the epoch that the commit named, and is not in force for this writer
 * @param inForce the epoch in force under its key; none, if none was ever announced
 * @param ofAnotherKey whether `epoch` is of another key than the writer's own
 * @param ofAnotherWriter for an epoch whose number is the one in force: the run that announced
 *   it, or none inside for one that was announced before the store kept who did
 */
final class EpochNotInForceException(
    val table: TableUri,
    val version: Long,
    val epoch: WriterEpoch,
    val inForce: Option[Long],
    val ofAnotherKey: Boolean,
    val ofAnotherWriter: Option[Option[UUID]] = None
) extends IOException(
      s"version $version of $table was not committed: the writer " +
        (if (ofAnotherKey)
           s"held it to $epoch as well, the epoch of a key that is not the one that it " +
             "commits under"
         else s"commits under $epoch") +
        ", and " + ofAnotherWriter.fold(
          inForce.fold("no epoch of that key was announced")(now => s"the epoch in force is $now")
        )(by =>
          "that epoch is in force as the epoch of another writer, " +
            by.fold("which announced it before the store kept who announces one")(run =>
              s"the run $run, which announced it"
            )
        ) + (if (ofAnotherWriter.nonEmpty)
               ". An epoch is of the run that announced it: this writer never had the turn " +
                 "under it, and no commit of it under that epoch will be taken"
             else if (ofAnotherKey)
               ". The writer has lost what it held of that key, and no commit of it held to " +
                 "that epoch will be taken"
             else ". The writer has lost its turn, and no commit of it will be taken")
    )

/**
 * What the writer commits was shaped against a version of the table, its base, and a commit
 * after that version may have changed the metadata or the protocol of the table (ADR-0026).
 * Nothing was committed, and no version was taken.
 *
 * It is not the exception that Delta answers by trying the next version: the next would be
 * refused too, since what is after the base does not change. Nor is it a refusal of the table,
 * or of the writer: what the writer commits is to be shaped again, against the table as it is
 * now, and committed with that version as its base.
 *
 * @param base the version that what the writer commits was shaped against, or -1
 * @param changedAt the first version after the base that may have changed the table: its entry
 *   says so, says nothing (an entry from before the registry recorded it), or is not there
 */
final class TableChangedSinceBaseException(
    val table: TableUri,
    val version: Long,
    val base: Long,
    val changedAt: Long
) extends IOException(
      s"version $version of $table was not committed: what it commits was shaped against " +
        s"version $base, and the commit of version $changedAt may have changed the metadata or " +
        "the protocol of the table since (its entry says so, says nothing, or is not there). " +
        "It is to be shaped again against the table as it is now"
    )

/**
 * The commit does not say the count of its operation that its writer expects (ADR-0032), or
 * says none that can be read as Delta writes one: nothing of it was committed, and no version
 * was taken. A difference between two counts of what a writer wrote is a mistake of the writer
 * or of what it writes with, which writing again does not mend: Delta does not try the commit
 * again, and the writer is not to.
 *
 * @param expected what the writer expected, as it was when the commit was made
 * @param said the count that the commit says; or why it says none
 */
final class CountNotExpectedException(
    val table: TableUri,
    val version: Long,
    val expected: String,
    val said: Either[String, Long]
) extends IOException(
      s"version $version of $table was not committed: its writer expected the count " +
        s"$expected, and " +
        said.fold(
          why => s"$why (a commit is held to its counts as Delta writes them)",
          n => s"it says $n"
        )
    )

/**
 * The commit does not say of itself what its writer holds it to say (ADR-0037 §1): the state of
 * the sequence of a batch, which the commit of the rows of the batch is to carry. Nothing of it
 * was committed, and no version was taken. It is a mistake of the writer or of what it writes
 * with, which writing again does not mend: Delta does not try the commit again, and the writer is
 * not to.
 *
 * @param expected what the commit was to say of itself, as its writer gave it
 * @param why what the commit says in its place
 */
final class NotSaidException(
    val table: TableUri,
    val version: Long,
    val expected: String,
    val why: String
) extends IOException(
      s"version $version of $table was not committed: its writer holds it to say of itself " +
        s"$expected, and $why (a commit is held to what it says of itself as Delta writes it)"
    )

/**
 * The commit is a `RESTORE` (ADR-0037 §11), by a version or by a time: it would take the files of
 * the table back and leave its transactions, so that the table would say that batches are written
 * whose rows it no longer had, and those batches would never be written again. Nothing of it was
 * committed, and no version was taken. It is refused whoever makes it, and trying again does not
 * mend it.
 */
final class RestoreRefusedException(val table: TableUri, val version: Long)
    extends IOException(
      s"version $version of $table was not committed: it is a RESTORE, which takes the rows of " +
        "the table back to an earlier version and not the batches that the table says are " +
        "written, and a batch that a table says is written is never written to it again: the " +
        "rows that the restore took away would be lost with nothing to say so. No table that " +
        "this LogStore coordinates is restored. What a source wrote wrongly is read again from " +
        "the source (lakehouse-ingestion reset-state, with a watermark set back, or " +
        "lakehouse-ingestion reprocess, for a batch); and a table that is to start again is " +
        "moved away or deleted, forgotten (lakehouse-ingestion maintain-table reset --table " +
        s"$table --reason <text>), and written again from the start by its sources, each after " +
        "a reset-state of its own"
    )

/**
 * The commit took its version and its file could not be given its name (ADR-0017). The commit
 * will appear: the next reader or writer of the table publishes it. The caller must therefore
 * not assume that it failed, and has to look at the table before writing the same data again.
 */
final class CommitPublicationPendingException(
    val table: TableUri,
    val version: Long,
    cause: IOException
) extends IOException(
      s"version $version of $table is committed and its publication is pending: the next " +
        s"reader or writer of the table publishes it (${cause.getMessage})",
      cause
    )

/**
 * A commit that this protocol did not make is in the table's log (ADR-0004 §3.5, layers 3 and
 * 4): some writer runs without this LogStore. Nothing was replaced.
 */
final class UncoordinatedWriteException(val table: TableUri, val version: Long, found: String)
    extends IOException(s"uncoordinated write detected on $table at version $version: $found")

/**
 * The latest commit of the table is recorded as published, and its file is not in the log. The
 * file was deleted, or this is not the storage the table's writers use, or the table was
 * dropped by deleting its directory. A reader would be given an older table for the current
 * one, so nothing is read.
 */
final class CommitMissingException(val table: TableUri, val version: Long)
    extends IOException(
      s"version $version of $table is committed and acknowledged, and its file is not in the " +
        "log: it was deleted, or this is not the storage its writers use. If the table was " +
        "dropped, reset its registry"
    )

/**
 * The entry of a commit points at a temporary file that no longer exists, and the commit is not
 * published: its bytes are gone. Nothing can publish it, and nothing may take its version.
 */
final class UnpublishableCommitException(
    val table: TableUri,
    val version: Long,
    val tempPath: String
) extends IOException(
      s"version $version of $table is committed, and its temporary file $tempPath no longer " +
        "exists: the commit cannot be published, and an operator has to resolve its entry"
    )
