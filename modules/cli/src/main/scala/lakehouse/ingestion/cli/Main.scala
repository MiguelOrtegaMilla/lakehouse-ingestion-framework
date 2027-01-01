package lakehouse.ingestion.cli

import java.io.PrintStream
import java.nio.file.Paths

import scala.util.control.NonFatal

import lakehouse.ingestion.core.Text
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control.{
  BackfillId,
  BackfillRequest,
  BatchSeq,
  Layer,
  LeaseKey,
  OperatorRequest,
  Quarantine,
  RunId
}
import lakehouse.ingestion.core.watermark.BackfillRange
import lakehouse.ingestion.engine.{Failures, FaultHooks}
import lakehouse.ingestion.engine.control.DatabaseFailure
import lakehouse.ingestion.engine.operator.OperatorActions.WatermarkReset
import lakehouse.ingestion.engine.quarantine.QuarantineReader
import org.slf4j.LoggerFactory

/**
 * The entry point of the application: a command and its options.
 *
 *  - `validate` reads a configuration and says everything that is wrong in it, without opening
 *    a connection: it is what a pull request that changes a source is checked with, and what
 *    the other commands do first (ADR-0007: the whole configuration is validated before any
 *    data is touched);
 *  - `migrate` brings the schemas of a deployment to the version of this application. It is the
 *    one command that connects as the role that owns them (ADR-0013 §3), and that role's
 *    password is in no profile: the command is told where it is;
 *  - `run` runs one source into Bronze, a batch a run, as an orchestrator starts it, or into
 *    Silver, of what Bronze has of it (`--layer silver`, ADR-0028 §1; `RunCommand`);
 *  - `reconcile-deletes` holds what Silver has of a source to the keys that the source has, and
 *    marks deleted the rows whose keys it no longer has: a run of its own kind, which whoever
 *    schedules the source starts as it starts `run` (ADR-0028 §8; `ReconcileDeletesCommand`);
 *  - `compact` puts together the files of a table that a source writes, or of its quarantine:
 *    a run of its own kind too, under the lease of the compaction of the table, which whoever
 *    schedules the source starts beside it (ADR-0031, ADR-0033; `CompactCommand`);
 *  - `vacuum` deletes the files that such a table has had no longer for the time that it keeps
 *    them: a run of its own kind, under the lease of the compaction of the table, which
 *    deletes nothing while a write of the table may have a file that old; or, with
 *    `--dry-run`, says what it would delete and is no run (ADR-0034; `VacuumCommand`);
 *  - `expire-quarantine` deletes from the quarantine of a source the records that it has kept
 *    for longer than the source says: a run of its own kind, under the lease of the compaction
 *    of the quarantine (ADR-0035; `ExpireQuarantineCommand`);
 *  - `save-state` saves in the table that a sequence writes the state that the commit of its
 *    last batch says, before Delta cleans that commit out of the log: the sequences of one
 *    source, or those of the control plane that are due, each in a run of its own kind under
 *    the lease of the sequence (ADR-0037 §2; `SaveStateCommand`);
 *  - `recover-state` takes the state of a sequence from the table that it writes, for a control
 *    plane that does not have what the table has: one sequence of a source, or every one of
 *    the configuration, each in a run of an operator under the lease of the sequence; or, with
 *    `--dry-run`, says what it would do and is no run (ADR-0037 §9; `RecoverStateCommand`);
 *  - `erase` deletes the rows of a person from the tables of a source, by the keys that a file
 *    has: a run of an operator, under the lease of every sequence that writes those tables and
 *    that of the compaction of each; or, with `--dry-run`, says how many rows it would delete
 *    and is no run (ADR-0035; `EraseCommand`);
 *  - `abandon-batch`, `reset-state` and `reprocess` are what an operator does to a source that
 *    is stuck, whose configuration changed, or whose files are to be read again; and `backfill`
 *    reads a range of the history of a source on a sequence of its own. Each is a run under a
 *    lease, which says who asked for it and why (ADR-0021; `AbandonBatchCommand`,
 *    `ResetStateCommand`, `ReprocessCommand`, `BackfillCommand`);
 *  - `maintain-table` is what an operator does to a table that the LogStore refuses, or whose
 *    temporary files are to be cleaned. It acts on a table, takes no lease and is no run, and
 *    connects as the role of maintenance, whose password, as the migrator's, is in no profile.
 *    Its `align-epochs` acts on the leases of the control plane instead, whose runs the LogStore
 *    refuses for the epochs of another (`MaintainTableCommand`).
 */
object Main {

  private val log = LoggerFactory.getLogger(getClass)

  /**
   * How a command ended, for whoever started the process: the contract with the orchestrator
   * (discovery §14). The framework does not schedule itself, so the exit code is all that an
   * orchestrator has to tell "run it again" from "do not", and a code has one meaning.
   *
   * All of them are here, those that no command gives yet as well, so that none is given a
   * second meaning by the next command that needs a number.
   */
  object Exit {

    /** The command did what it was asked. */
    val Ok = 0

    /**
     * `SKIPPED_LOCKED`: another run holds the lease of the source (ADR-0006). Nothing was read
     * or written. It is not a failure, and an orchestrator answers it by doing nothing until
     * its next trigger.
     */
    val SkippedLocked = 2

    /** A failure that passes and that outlasted the retries. Running again later may do. */
    val Transient = 3

    /**
     * Something that running again does not mend, until somebody changes something: a
     * configuration that is not valid, a database that refused, a source that the run failed
     * on for good.
     */
    val Permanent = 4

    /** More rows were rejected than the source allows, and the batch was not committed. */
    val DataThreshold = 5

    /**
     * The command line is not one: nothing was looked at. `EX_USAGE` of `sysexits.h`, far from
     * the codes of a run on purpose. It was 2 for a day, which is `SkippedLocked`: an
     * orchestrator would have answered a mistyped command by trying it again at every trigger,
     * for ever.
     */
    val Usage = 64

    /**
     * An exception that nothing classified: a mistake in the application itself. `EX_SOFTWARE`
     * of `sysexits.h`, next to the 64 of a usage error and far from the codes of a run. A run
     * that fails so is recorded as `internal`, with its lease given up; `Main` gives it for what
     * nothing classified in any command (ADR-0022 §3). A fatal error of the JVM is not caught,
     * and ends the process as the JVM ends it.
     */
    val Internal = 70

    /** Every code, with what it is called in a report. */
    val All: Seq[(Int, String)] = Seq(
      Ok -> "ok",
      SkippedLocked -> "skipped: locked",
      Transient -> "transient failure",
      Permanent -> "permanent failure",
      DataThreshold -> "data threshold exceeded",
      Usage -> "usage error",
      Internal -> "internal error"
    )
  }

  /** The role that owns the schemas, unless the command is told another (ADR-0013 §3). */
  val Migrator = "ingest_migrator"

  /** The role that changes the registry of the LogStore, unless the command is told another. */
  val Maintainer = "ingest_maintenance"

  val Usage: String =
    s"""usage: lakehouse-ingestion validate --profile <file> --sources <directory>
       |       lakehouse-ingestion migrate --profile <file> --password <reference> [--user <role>]
       |       lakehouse-ingestion run --profile <file> --sources <directory> --source <id>
       |                               [--layer <layer>] [--max-batches <n>]
       |       lakehouse-ingestion reconcile-deletes --profile <file> --sources <directory>
       |                               --source <id>
       |       lakehouse-ingestion compact --profile <file> --sources <directory> --source <id>
       |                               [--layer <layer>] [--quarantine | --lease-hold <duration>]
       |       lakehouse-ingestion vacuum --profile <file> --sources <directory> --source <id>
       |                               [--layer <layer>] [--quarantine] [--dry-run]
       |       lakehouse-ingestion expire-quarantine --profile <file> --sources <directory>
       |                               --source <id> [--layer <layer>]
       |       lakehouse-ingestion save-state --profile <file> --sources <directory>
       |                               (--source <id> | --due)
       |       lakehouse-ingestion erase --profile <file> --sources <directory> --source <id>
       |                               --keys-file <file> (--reason <text> | --dry-run)
       |       lakehouse-ingestion abandon-batch --profile <file> --sources <directory>
       |                               --source <id> --batch <n> --reason <text>
       |                               [--backfill <id> | --layer <layer>]
       |       lakehouse-ingestion reprocess --profile <file> --sources <directory>
       |                               --source <id> --batch <n> --reason <text>
       |       lakehouse-ingestion reset-state --profile <file> --sources <directory>
       |                               --source <id> --reason <text>
       |                               (--watermark <moment> | --forget-watermark
       |                                | --keep-watermark | --layer silver)
       |       lakehouse-ingestion recover-state --profile <file> --sources <directory>
       |                               (--source <id> [--layer silver | --backfill <id>]
       |                                [--watermark <moment> | --forget-watermark
       |                                 | --keep-watermark | --rebuild] | --all)
       |                               (--reason <text> | --dry-run)
       |       lakehouse-ingestion backfill --profile <file> --sources <directory>
       |                               --source <id> --backfill <id> --from <moment>
       |                               --to <moment> [--chunk <duration>] --reason <text>
       |                               [--max-batches <n>]
       |       lakehouse-ingestion maintain-table (adopt | readopt | reset | collect-temps)
       |                               --profile <file> --password <reference>
       |                               --table <uri> --reason <text> [--user <role>]
       |       lakehouse-ingestion maintain-table align-epochs --profile <file>
       |                               --password <reference> (--key <lease key> | --all)
       |                               --reason <text> [--user <role>]
       |       lakehouse-ingestion quarantine --profile <file> --sources <directory>
       |                               --source <id> [--layer <layer>] [--run <id>]
       |                               [--batch <n> [--backfill <id>]] [--file <path>]
       |                               [--type <type>] [--records <n>]
       |
       |  validate    Reads the profile and every source, and says everything that is wrong in
       |              them. No connection is opened: it runs anywhere, in a moment.
       |  migrate     Brings the schemas of the control plane and of the commit coordination to
       |              the version of this application, in the databases of the profile, as the
       |              role that owns them. With every run stopped: where there is anything
       |              to apply, it applies nothing while a run holds a lease.
       |  run         Runs one source into its table of Bronze, a batch a run: and again, while
       |              the source has more than one batch takes, up to where its first plan saw.
       |              The configuration is validated whole first. SIGTERM or SIGINT lets the
       |              batch in course finish, and starts no other; a second ends it at once.
       |              With --layer silver, it runs the source into its table of Silver, of
       |              what its table of Bronze has: the rows of the source are made again, one
       |              for each key, with its types and its masks. The key of the masks is read
       |              before anything else is, and no command runs both layers.
       |  reconcile-deletes  Finds what the source of a table deleted by its keys
       |              (deletes.strategy: key_reconciliation): reads the keys that the source
       |              has, and nothing else, and marks deleted the rows of its table of Silver
       |              whose keys it no longer has, as of its clock less the safety margin of
       |              its load, and brings back those that are marked and whose keys it has.
       |              A run of its own, under the lease of the Silver of the source, which
       |              finishes first a batch that a run left planned. Started as run is, at the
       |              pace that the deletes of the source need.
       |  compact     Puts together the files of the table of a source, in a commit of no row:
       |              the partition of the source, where its table is partitioned by
       |              _source_id, and the table whole where it is not. With --quarantine, the
       |              quarantine of the source in that layer. A run of its own, under the
       |              lease of the compaction of the table: one of a table at a time, whichever
       |              of its sources asks, and the runs of its sources are not kept out. Where
       |              a write of a source meets it, a compaction of Silver is tried again, a
       |              few times, and then once more under the leases of the sources that write
       |              what it compacts: it waits for them, compaction.lease_wait at most, and
       |              has compaction.lease_hold to commit, or what --lease-hold says, while
       |              their runs into Silver are skipped. The files that it took away stay
       |              until a vacuum deletes them. Started as run is, at the pace that the
       |              files of the table need.
       |  vacuum      Deletes the files of the table of a source that the table has had no
       |              longer for the time that it keeps them (a week, unless the table says
       |              another: delta.deletedFileRetentionDuration), and those as old that no
       |              commit of it names. One table for each invocation: with --quarantine,
       |              the quarantine of the source in that layer. A run of its own, under the
       |              lease of the compaction of the table: a vacuum and a compaction of a
       |              table run one at a time. It deletes nothing while a run that writes the
       |              table has been in flight since before the table keeps its files from,
       |              give or take vacuum.guard_margin, and says which run. With --dry-run it
       |              is no run: it deletes nothing, records nothing, and says what it would
       |              delete. Started as run is, at the pace that the storage of the table
       |              needs.
       |  expire-quarantine  Deletes from the quarantine of a source in a layer the records
       |              that it rejected longer ago than the source keeps one
       |              (quarantine.retention, a week unless it says another). A run of its
       |              own, under the lease of the compaction of the quarantine: an expiry, a
       |              vacuum and a compaction of it run one at a time. What it deletes is in
       |              the files that the quarantine had until a vacuum of it
       |              (vacuum --quarantine) that comes after the time that the table keeps a
       |              file for. Started as run is, before that vacuum.
       |  save-state  Saves in the table that a sequence writes the state that the commit of
       |              its last batch says, before the table lets that commit go from its log
       |              (delta.logRetentionDuration): what a vacuum of the table does first, and
       |              nothing else. With --source, every sequence of a source: before it is
       |              stopped for long. With --due, every sequence of the control plane, of
       |              whichever source, whose last batch was committed longer ago than half
       |              the time that its table keeps its log for and that no run has looked at
       |              since: the list is read from the control plane, and with nothing due no
       |              table is opened. Started every day, beside the vacuum of each table. A
       |              run of its own for each sequence, under its lease: one that a run holds
       |              is skipped, and the others are saved all the same.
       |  erase       Deletes the rows of a person from the tables of a source: from Silver,
       |              from Bronze and from what Silver set apart, by the keys of --keys-file.
       |              It is a run of its own that records who asked for it (the user of the
       |              process) and why, and how many keys, and never a key. It holds the lease
       |              of the source, that of the compaction of each of its tables, and those
       |              of every other sequence that writes them, for which it waits
       |              (compaction.lease_wait). It deletes nothing while a batch of the source
       |              is planned or its Silver is behind its Bronze, and says what to run
       |              first. What it deletes is in the files that each table had until a
       |              vacuum of it that comes after the time that the table keeps a file for,
       |              and it says by when for each. The records that Bronze rejected go by
       |              their age (expire-quarantine). The source is not its to change: a
       |              source that still has the rows brings them back with its next load.
       |
       |  abandon-batch  Gives up the batch of a source that is planned, if the table it was
       |              planned for does not have it: the next run plans anew from the state of
       |              the source. It is a run of its own, under the lease of the source, that
       |              records who asked for it (the user of the process) and why. With
       |              --backfill, the chunk of that backfill that is planned, under its lease:
       |              the next run of the backfill reads its window again. With --layer silver,
       |              the batch of the source in Silver that is planned, under its lease.
       |  reprocess   Reads the files of a committed batch of a source again, into the table
       |              that its configuration names now, as a batch of its own whose run says
       |              who asked and why. The files stay taken by the batch that took them.
       |  reset-state  Resets the state of a source: its watermark is set, forgotten or kept,
       |              and its configuration as it is now is the one that later runs are
       |              compared with, which lets a change through that a run refuses. The
       |              numbers of its batches go on, and the files it took stay taken. A run of
       |              its own, as abandon-batch is. With --layer silver, the state of the
       |              source in Silver: its cursor is forgotten, with the fingerprint of the key
       |              that masked its rows, and the next run into Silver makes them all again
       |              from Bronze, under the configuration and with the key of now. The key is
       |              not read.
       |  recover-state  Takes the state of a sequence from the table that it writes, for a
       |              control plane that does not have what the table has: one made anew over
       |              a lake, or restored from a copy earlier than its tables. The commit of
       |              the last batch of the sequence says its state, and the table has it saved
       |              once that commit is out of its log. The state is said in the table as
       |              that of this control plane and written down, with the numbers of the
       |              batches that the tables of the sequence have and the files that the rows
       |              of the table name, which stay taken. Where the control plane and the
       |              table say the same, nothing is touched. A state that nothing says is
       |              lost: nothing is deduced or written, unless one is given, with
       |              --watermark, --forget-watermark or --keep-watermark, or with --rebuild
       |              for Silver, which is made again from Bronze by its next run. With
       |              --source, one sequence: that of Bronze, that of Silver (--layer silver,
       |              after Bronze) or that of a backfill (--backfill). With --all, every
       |              sequence of every source of the configuration, in the two layers and
       |              their backfills, each on its own: one that is lost or busy does not
       |              stop the others, and the code is that of the one that ended worst. With
       |              --dry-run it says what it would do and writes nothing: no lease and no
       |              run, so it is a picture of a moment. After a control plane is made anew:
       |              migrate, maintain-table align-epochs --all, recover-state --all.
       |  backfill    Reads the range (from, to] of the watermark column of a source: the rows
       |              whose watermark is from exactly are not read, and those at to are. It is
       |              read on a sequence of its own, a chunk a run, beside the regular runs of
       |              the source, which it neither waits for nor moves the state of. The first
       |              invocation under an id creates the backfill; each after it, with the same
       |              arguments, resumes it, until it is complete. What the regular runs read
       |              of the range too is in Bronze twice, and is warned of. Its runs say who
       |              asked and why, and are chained and stopped as those of run are.
       |  maintain-table  What an operator does to a table of the lake that the LogStore
       |              refuses, or whose temporary files are to be cleaned, as the role of
       |              maintenance: adopt one made without the LogStore; readopt a tainted one,
       |              once its log has been looked at and is right; reset the registry of one
       |              that was dropped; collect-temps removes the temporary files that nothing
       |              needs. Each looks at the log of the table first and refuses what it does
       |              not bear out, and is recorded with who asked for it and why. It takes no
       |              lease: stop the writers of the table first. And align-epochs, for the
       |              runs that the LogStore refuses for the epochs of another control plane,
       |              as it does when this one was made anew: it raises the epoch of a lease
       |              to the one that the coordination store has in force, never down, and
       |              deletes nothing, so that no writer of before is in turn again. It leaves
       |              a lease that is held as it is, and ends in 3: run it again.
       |  quarantine  What a source had set apart: its records counted by the run that set
       |              them apart, their file and why, the latest first, without those of the
       |              batches that were given up. It reads, and writes nothing: it is no run,
       |              and takes no lease. With --records, it writes records as they were
       |              received, a line of JSON each, to the standard output and nowhere else:
       |              they may hold personal data. With --layer silver, the rows of Bronze
       |              that Silver could not take, each with the version that brought it.
       |
       |  --profile   the file of the profile, as conf/app/local.yaml
       |  --sources   the directory of the sources, one .yaml file for each, as conf/sources
       |  --source    the id of the source to run, as sales.returns
       |  --layer     run, quarantine, abandon-batch, reset-state, compact, vacuum, expire-quarantine: the layer, one of ${Layer.All
        .map(_.name)
        .mkString(", ")};
       |              bronze unless said
       |  --quarantine  compact, vacuum: the quarantine of the source in the layer, and not
       |              its table
       |  --due       save-state: the sequences of the control plane that are due, of
       |              whichever source, and not those of one source
       |  --all       recover-state: every sequence of every source of the configuration
       |  --rebuild   recover-state --layer silver: for a state that is lost, the next run
       |              into Silver makes the rows of the source again from all that Bronze has
       |  --dry-run   vacuum: each path that a vacuum would delete now, on a line of the
       |              standard output, and nothing deleted. In a table that is partitioned
       |              they say values of its source. erase: how many rows of the keys each
       |              table has now, and nothing deleted; no run, and no lease.
       |              recover-state: what it would do for each sequence, and nothing written;
       |              no run, and no lease
       |  --keys-file  erase: the file with the keys, text of UTF-8. Its first line names the
       |              columns of the key of the source, apart by commas; each line after it
       |              is a key, with a value for each, as the source has it. A value with a
       |              comma or a quote is between double quotes, a quote in it written twice.
       |              A key is never an argument: a list of processes shows those
       |  --lease-hold  compact --layer silver: for how long this compaction may hold the leases
       |              of the sources that write what it compacts, as a configuration writes
       |              it: 45m. compaction.lease_hold of the profile unless said. For a
       |              partition that does not fit in that
       |  --password  where the password of that role is, and never the password itself:
       |              env:NAME or file:/run/secrets/name
       |  --user      migrate: the role that owns the schemas, $Migrator unless said;
       |              maintain-table: the role of maintenance, $Maintainer unless said
       |  --table     maintain-table: the table, as the error of a run names it, in the lake:
       |              file:/data/lake/bronze/sales_orders
       |  --key       maintain-table align-epochs: the key of the lease, as the error of a run
       |              names it: sales.orders/bronze
       |  --all       maintain-table align-epochs: every key that the coordination store has
       |              an epoch of, as after a control plane was made anew
       |  --max-batches  the most batches that run commits, or chunks that backfill does;
       |              no limit unless said
       |  --batch     abandon-batch: the number of the batch to give up, the one that is
       |              planned, or of the chunk with --backfill; reprocess: that of the
       |              committed batch whose files are read; quarantine: that of the batch
       |              whose records are asked for, or of the chunk with --backfill
       |  --reason    why, in one line: kept with the run and with the batch, or in the
       |              maintenance log. erase: the reference of the request, and never who
       |              the person is: it is kept for as long as the control plane is
       |  --watermark  the moment that the source is taken to be ingested up to, as
       |              load.watermark.start is written: 2026-03-01T00:00:00Z
       |  --forget-watermark  the next run plans as a source with no watermark does
       |  --keep-watermark  the watermark stays; only what later runs are compared with is
       |              reset. Its risks are warned of
       |  --backfill  the id of the backfill, as history-2024: lower-case letters, digits, '.',
       |              '_' and '-'. abandon-batch: the backfill whose chunk is given up;
       |              quarantine: the backfill whose chunk --batch names
       |  --run       quarantine: the run that set the records apart, by its id
       |  --file      quarantine: the file of the records, as the counts show it:
       |              sales_returns/2026-03-01.csv
       |  --type      quarantine: why the records were set apart, one of:
       |              ${Quarantine.ErrorType.All.mkString(", ")}
       |              and with --layer silver, one of:
       |              ${Quarantine.ErrorType.OfSilver.mkString(", ")}
       |  --records   quarantine: how many records to write as they were received, the latest
       |              first, from 1 to ${QuarantineReader.MaxRecords}; each has its first
       |              ${QuarantineReader.MaxChars} characters at most. Without it, the counts
       |  --from      where the range starts, as 2025-01-01T00:00:00Z: it is not in the range,
       |              and a row whose watermark is from exactly is not read
       |  --to        where the range ends, which is in it: no later than the clock of the
       |              source less its safety_margin
       |  --chunk     how much of the watermark a chunk reads, as a configuration writes it: 7d,
       |              6h. max_batch_range of the source unless said; the backfill's own when it
       |              is resumed
       |
       |exit codes: 0 the configuration is valid, the schemas are at their version, the run
       |              ended well (a batch committed, nothing new, or a source that is
       |              disabled), the deletes were reconciled, or Silver has nothing of the
       |              source to reconcile, the backfill ended well (chunks committed, or it is
       |              complete), the batch was given up or reprocessed, the state was reset,
       |              the table was maintained, or what was asked of a quarantine was shown,
       |              were it nothing, or the table was compacted, had nothing to put together,
       |              or is not there yet, or it was vacuumed, had nothing to delete, or what a
       |              vacuum would delete was shown, or the records that a quarantine had kept
       |              long enough were deleted, or it had none, or the rows of the keys of an
       |              erasure were deleted, or its tables had none, or how many they have was
       |              shown, or the states of the sequences were saved, or were saved already,
       |              or none was due, or the commit of one is out of the log of its table and
       |              the control plane has its state;
       |            2 another run holds the lease of the source, or of the backfill, or an
       |              erasure holds a lease that the run asked for, or a compaction waits for
       |              it or holds it, or another compaction holds that of the table, or a
       |              vacuum of it does, or an expiry of its records: nothing was done; or a
       |              run holds the lease of a sequence whose state was to be saved, and the
       |              others were saved;
       |            3 a database could not be reached, the run lost its lease, its batch was
       |              given up, a table could not be read, a table is being written while it
       |              is maintained, or a compaction did not come to hold the leases of the
       |              writers of its table in time, or did not fit in the time that it has
       |              under them, or a vacuum deleted nothing for a run in flight that
       |              writes its table, or the storage did not let it delete a file, or an
       |              erasure deleted nothing for a batch of its source that is planned, for
       |              a Silver that is behind its Bronze, or for the leases of the sequences
       |              that write its tables, which it did not come to hold in time, and
       |              running again later may do;
       |            4 the configuration is not valid, a database refused, the run failed for a
       |              reason that running again does not mend, the batch was not given up:
       |              none is planned, another is, or its table has it, or the backfill named
       |              is not there, or the state was not reset: a batch is planned, the source
       |              has no state, or no such watermark, or the source has no table of Silver
       |              that an action, a compaction, a vacuum or an expiry of --layer silver is
       |              on, or the
       |              table keeps its files for less than vacuum.guard_margin and is not
       |              vacuumed, or the batch was not reprocessed: it
       |              was not committed, read no files, or another is planned, or the backfill
       |              was refused: its source reads no range, it has no chunk, to has not
       |              settled, its id has another range or chunk, or its configuration changed
       |              in a way that it cannot follow, or the table was not maintained: its log
       |              or its registry is not in the state that the operation is for, or it is
       |              not in the lake, or the quarantine was not read: the source has no such
       |              run, or no such batch, or nothing was erased: the file of the keys is
       |              not one, a key is no value of its column, the configuration changed in
       |              a way that what was ingested cannot follow, or the key of the masks is
       |              another, or a state was not saved: no place has it, it is no state that
       |              this version reads, or it is due and its source is not in the
       |              configuration;
       |            5 more records were rejected than the source allows: nothing committed;
       |            64 the command line is not one;
       |            70 a failure that nothing classified, a mistake of the application: the log
       |              has it whole; or a batch whose counts do not agree, which stays planned;
       |            128 + n run, reconcile-deletes or backfill was stopped by the signal n before
       |              its first run: nothing was run. One stopped after a run ends in the code
       |              of its last. Or compact was, before it started or while it waited for
       |              the leases of the sources that write what it compacts: nothing was
       |              compacted, and it holds none of them. Or vacuum or expire-quarantine
       |              was, before it started: nothing was deleted. Or erase was, before it
       |              started or while it waited for the leases of the sequences that write
       |              its tables: nothing was deleted""".stripMargin

  def main(args: Array[String]): Unit =
    sys.exit(
      run(
        args.toSeq,
        System.out,
        System.err,
        sys.env.get,
        Stop.onSignals(System.err, onASignal(args.toSeq))
      )
    )

  /**
   * What the command of a command line does when the process is asked to stop, as the warning
   * of the first signal says it (`Stop.onSignals`). `run`, `backfill` and `reconcile-deletes`
   * ask before each run of their chain (P6.10); `compact` asks before it starts and while it
   * waits for the leases of the sources that write its table, and nowhere else (ADR-0033 §2);
   * `vacuum` asks before it starts, and one that has started goes on (ADR-0034), while its dry
   * run does not ask, and so does `expire-quarantine` (ADR-0035); `erase` asks before it
   * starts and while it waits for the leases of the sequences that write its tables, and its
   * dry run does not ask; `save-state --due` and `recover-state --all` ask between two sources; no other command
   * asks.
   */
  def onASignal(commandLine: Seq[String]): String = commandLine.headOption match {
    case Some("run" | "backfill" | "reconcile-deletes") =>
      "the batch in course finishes, and no other starts"
    case Some("compact") =>
      "a compaction that has not started, or that waits for the leases of the sources that " +
        "write its table, stops, and gives up what it holds; one that compacts goes on to its " +
        "commit"
    case Some("vacuum") if !commandLine.contains("--dry-run") =>
      "a vacuum that has not started stops; one that has started goes on to its end"
    case Some("expire-quarantine") =>
      "an expiry that has not started stops; one that has started goes on to its end"
    case Some("erase") if !commandLine.contains("--dry-run") =>
      "an erasure that has not started, or that waits for the leases of the sequences that " +
        "write its tables, stops, and deletes nothing; one that deletes goes on to its end"
    case Some("save-state") if commandLine.contains("--due") =>
      "the states of the source in course are saved, and no other source is started"
    case Some("recover-state") if commandLine.contains("--all") =>
      "the sequences of the source in course are finished, and no other source is started"
    case _ => "the command goes on to its end"
  }

  /**
   * Runs a command line, and gives the exit code of the process.
   *
   * @param out what the command says of what it did
   * @param err errors and warnings, one on each line
   * @param environment how a variable is looked up; the environment of the process, unless a
   *   test says otherwise
   * @param stop whether the process has been asked to stop: its signals, in `main`
   * @param operator who runs the process, as it says: who asked for an operator's action
   * @param hooks what a run of the engine does at its fault points: nothing, but in the launcher
   *   of the tests that holds a process at one to kill it (P7.10). No argument of a command line
   *   sets them, and `main` gives none
   * @param waits how long a writer of the LogStore waits at each of its points, in the commits
   *   of one table: none, but in the launcher of the tests that holds a process inside a commit
   *   to kill it there (P7.10). Only code gives them: a profile or a setting of Spark from
   *   outside that gives one is refused
   */
  def run(
      args: Seq[String],
      out: PrintStream,
      err: PrintStream,
      environment: String => Option[String] = sys.env.get,
      stop: Stop = Stop.Never,
      operator: String = sys.props.getOrElse("user.name", ""),
      hooks: FaultHooks = FaultHooks.Off,
      waits: RunSession.LogStoreWaits = RunSession.NoWaits
  ): Int =
    try command(args, out, err, environment, stop, operator, hooks, waits)
    catch {
      // What nothing classified, in any command: a mistake of the application (ADR-0022 §3).
      // The error says its type and where it was thrown; the log has it whole.
      case NonFatal(unclassified) =>
        log.error(
          "the command ended with a failure that nothing classified, a mistake of the application",
          unclassified
        )
        err.println(s"error: ${Text.printable(Failures.unclassified(unclassified))}")
        Exit.Internal
    }

  private def command(
      args: Seq[String],
      out: PrintStream,
      err: PrintStream,
      environment: String => Option[String],
      stop: Stop,
      operator: String,
      hooks: FaultHooks,
      waits: RunSession.LogStoreWaits
  ): Int = args.toList match {
    case "validate" :: options =>
      parse(options, Set("--profile", "--sources")) match {
        case Right(found) => validate(found("--profile"), found("--sources"), out, err)
        case Left(problem) => usage(problem, err)
      }
    case "migrate" :: options =>
      val asked = for {
        found <- parse(options, Set("--profile", "--password"), optional = Set("--user"))
        // What is wrong is said, and what was typed is not: it may be the password itself.
        password <- SecretRef.parse(found("--password")).left.map(reason => s"--password $reason")
        user <- SqlIdentifier
          .parse(found.getOrElse("--user", Migrator))
          .left
          .map(reason => s"--user $reason")
      } yield (found("--profile"), user, password)
      asked match {
        case Right((profile, user, password)) =>
          migrate(profile, user, password, SecretResolver(environment), out, err)
        case Left(problem) => usage(problem, err)
      }
    case "run" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source"),
          optional = Set("--layer", "--max-batches")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        layer <- layerOf(found.get("--layer"))
        limit <- maxBatchesOf(found.get("--max-batches"))
      } yield (found("--profile"), found("--sources"), source, layer, limit)
      asked match {
        case Right((profile, sources, source, layer, limit)) =>
          RunCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            SecretResolver(environment),
            out,
            err,
            layer,
            limit,
            stop,
            hooks,
            waits
          )
        case Left(problem) => usage(problem, err)
      }
    case "reconcile-deletes" :: options =>
      val asked = for {
        found <- parse(options, Set("--profile", "--sources", "--source"))
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
      } yield (found("--profile"), found("--sources"), source)
      asked match {
        case Right((profile, sources, source)) =>
          ReconcileDeletesCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            SecretResolver(environment),
            out,
            err,
            stop,
            hooks,
            waits
          )
        case Left(problem) => usage(problem, err)
      }
    case "compact" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source"),
          optional = Set("--layer", "--lease-hold"),
          flags = Set("--quarantine")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        layer <- layerOf(found.get("--layer"))
        quarantine = found.contains("--quarantine")
        hold <- found.get("--lease-hold") match {
          case None => Right(None)
          // Only a compaction that takes the leases of its writers has a bound to raise
          // (ADR-0033 §2): one of Bronze, and one of a quarantine, take none.
          case Some(_) if layer != Layer.Silver || quarantine =>
            Left(
              "--lease-hold is of a compaction of a table of Silver (--layer silver), which " +
                "may take the leases of the sources that write it: one of Bronze and one of " +
                "a quarantine (--quarantine) take none, and have no such bound"
            )
          case Some(text) =>
            Durations
              .parse(text)
              .filterOrElse(
                hold =>
                  hold >= Profile.Compaction.ShortestBound &&
                    hold <= Profile.Compaction.LongestBound,
                s"is not from ${Durations.render(Profile.Compaction.ShortestBound)} to " +
                  s"${Durations.render(Profile.Compaction.LongestBound)}, as " +
                  "compaction.lease_hold is"
              )
              .map(Some(_))
              .left
              .map(reason => s"--lease-hold '${shown(text)}' $reason")
        }
      } yield (found("--profile"), found("--sources"), source, layer, quarantine, hold)
      asked match {
        case Right((profile, sources, source, layer, quarantine, hold)) =>
          CompactCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            layer,
            quarantine,
            hold,
            SecretResolver(environment),
            out,
            err,
            stop,
            waits,
            hooks
          )
        case Left(problem) => usage(problem, err)
      }
    case "vacuum" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source"),
          optional = Set("--layer"),
          flags = Set("--quarantine", "--dry-run")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        layer <- layerOf(found.get("--layer"))
      } yield (
        found("--profile"),
        found("--sources"),
        source,
        layer,
        found.contains("--quarantine"),
        found.contains("--dry-run")
      )
      asked match {
        case Right((profile, sources, source, layer, quarantine, dryRun)) =>
          VacuumCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            layer,
            quarantine,
            dryRun,
            SecretResolver(environment),
            out,
            err,
            stop,
            waits,
            hooks
          )
        case Left(problem) => usage(problem, err)
      }
    case "expire-quarantine" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source"),
          optional = Set("--layer")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        layer <- layerOf(found.get("--layer"))
      } yield (found("--profile"), found("--sources"), source, layer)
      asked match {
        case Right((profile, sources, source, layer)) =>
          ExpireQuarantineCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            layer,
            SecretResolver(environment),
            out,
            err,
            stop,
            waits,
            hooks
          )
        case Left(problem) => usage(problem, err)
      }
    case "save-state" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources"),
          optional = Set("--source"),
          flags = Set("--due")
        )
        source <- (found.get("--source"), found.contains("--due")) match {
          case (Some(id), false) =>
            SourceId.parse(id).left.map(reason => s"--source $reason").map(Some(_))
          case (None, true) => Right(None)
          case (Some(_), true) =>
            Left("--source and --due are two ways to say which sequences: give one")
          case (None, false) => Left("--source or --due must be given")
        }
      } yield (found("--profile"), found("--sources"), source)
      asked match {
        case Right((profile, sources, Some(source))) =>
          SaveStateCommand.ofSource(
            Paths.get(profile),
            Paths.get(sources),
            source,
            SecretResolver(environment),
            out,
            err,
            waits
          )
        case Right((profile, sources, None)) =>
          SaveStateCommand.due(
            Paths.get(profile),
            Paths.get(sources),
            SecretResolver(environment),
            out,
            err,
            stop,
            waits
          )
        case Left(problem) => usage(problem, err)
      }
    case "erase" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source", "--keys-file"),
          optional = Set("--reason"),
          flags = Set("--dry-run")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        // A dry run is no run, and nobody's to record: it says no reason.
        request <- (found.get("--reason"), found.contains("--dry-run")) match {
          case (Some(reason), false) => OperatorRequest.of(operator, reason).map(Some(_))
          case (None, true) => Right(None)
          case (Some(_), true) =>
            Left("--reason is given with --dry-run, which deletes nothing and is no run")
          case (None, false) => Left("one of --reason and --dry-run must be given")
        }
      } yield (found("--profile"), found("--sources"), source, found("--keys-file"), request)
      asked match {
        case Right((profile, sources, source, keys, request)) =>
          EraseCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            Paths.get(keys),
            request,
            SecretResolver(environment),
            out,
            err,
            stop,
            waits,
            hooks
          )
        case Left(problem) => usage(problem, err)
      }
    case "abandon-batch" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source", "--batch", "--reason"),
          optional = Set("--backfill", "--layer")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        batch <- batchOf(found("--batch"))
        backfill <- found.get("--backfill") match {
          case None => Right(None)
          case Some(text) =>
            BackfillId
              .parse(text)
              .map(Some(_))
              .left
              .map(reason => s"--backfill '${shown(text)}' $reason")
        }
        layer <- layerOf(found.get("--layer"))
        _ <- Either.cond(
          backfill.isEmpty || layer == Layer.Bronze,
          (),
          "--backfill and --layer silver are given: a backfill is a sequence of Bronze, and " +
            "Silver has none"
        )
        request <- OperatorRequest.of(operator, found("--reason"))
      } yield (found("--profile"), found("--sources"), source, batch, backfill, layer, request)
      asked match {
        case Right((profile, sources, source, batch, backfill, layer, request)) =>
          AbandonBatchCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            batch,
            request,
            SecretResolver(environment),
            out,
            err,
            backfill,
            layer,
            waits
          )
        case Left(problem) => usage(problem, err)
      }
    case "reprocess" :: options =>
      val asked = for {
        found <- parse(options, Set("--profile", "--sources", "--source", "--batch", "--reason"))
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        batch <- batchOf(found("--batch"))
        request <- OperatorRequest.of(operator, found("--reason"))
      } yield (found("--profile"), found("--sources"), source, batch, request)
      asked match {
        case Right((profile, sources, source, batch, request)) =>
          ReprocessCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            batch,
            request,
            SecretResolver(environment),
            out,
            err,
            hooks,
            waits
          )
        case Left(problem) => usage(problem, err)
      }
    case "reset-state" :: options =>
      val modes = Set("--watermark", "--forget-watermark", "--keep-watermark")
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source", "--reason"),
          optional = Set("--watermark", "--layer"),
          flags = modes - "--watermark"
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        layer <- layerOf(found.get("--layer"))
        named = modes.filter(found.contains).toSeq.sorted
        reset <- layer match {
          // The state of Silver is a cursor, which a reset forgets: it has no watermark.
          case Layer.Silver =>
            Either.cond(
              named.isEmpty,
              ResetStateCommand.Reset.OfSilver,
              s"${named.mkString(" and ")} ${if (named.size == 1) "is" else "are"} given with " +
                "--layer silver: the state of Silver is a cursor, which a reset forgets, and it " +
                "has no watermark"
            )
          case Layer.Bronze =>
            (named match {
              case Seq("--watermark") =>
                Timestamps
                  .parse(found("--watermark"))
                  .map(WatermarkReset.At(_))
                  .left
                  .map(reason => s"--watermark '${shown(found("--watermark"))}' $reason")
              case Seq("--forget-watermark") => Right(WatermarkReset.Forget)
              case Seq("--keep-watermark") => Right(WatermarkReset.Keep)
              case Seq() => Left(s"one of ${modes.toSeq.sorted.mkString(", ")} must be given")
              case more => Left(s"${more.mkString(" and ")} are given: one of them is")
            }).map(ResetStateCommand.Reset.OfBronze(_))
        }
        request <- OperatorRequest.of(operator, found("--reason"))
      } yield (found("--profile"), found("--sources"), source, reset, request)
      asked match {
        case Right((profile, sources, source, reset, request)) =>
          ResetStateCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            reset,
            request,
            SecretResolver(environment),
            out,
            err,
            hooks
          )
        case Left(problem) => usage(problem, err)
      }
    case "recover-state" :: options =>
      val modes = Set("--watermark", "--forget-watermark", "--keep-watermark", "--rebuild")
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources"),
          optional = Set("--source", "--layer", "--backfill", "--watermark", "--reason"),
          flags = (modes - "--watermark") ++ Set("--all", "--dry-run")
        )
        // A dry run is no run, and nobody's to record: it says no reason.
        request <- (found.get("--reason"), found.contains("--dry-run")) match {
          case (Some(reason), false) => OperatorRequest.of(operator, reason).map(Some(_))
          case (None, true) => Right(None)
          case (Some(_), true) =>
            Left("--reason is given with --dry-run, which writes nothing and is no run")
          case (None, false) => Left("one of --reason and --dry-run must be given")
        }
        named = modes.filter(found.contains).toSeq.sorted
        which <- (found.get("--source"), found.contains("--all")) match {
          case (None, false) => Left("--source or --all must be given")
          case (Some(_), true) =>
            Left("--source and --all are two ways to say which sequences: give one")
          case (None, true) =>
            val ofOne = (Seq("--layer", "--backfill").filter(found.contains) ++ named).sorted
            Either.cond(
              ofOne.isEmpty,
              None,
              s"${ofOne.mkString(" and ")} ${if (ofOne.size == 1) "is" else "are"} given " +
                "with --all: a layer, a backfill and a state that is given are of one " +
                "sequence, which --source names"
            )
          case (Some(id), false) =>
            for {
              source <- SourceId.parse(id).left.map(reason => s"--source $reason")
              layer <- layerOf(found.get("--layer"))
              backfill <- found.get("--backfill") match {
                case None => Right(None)
                case Some(text) =>
                  BackfillId
                    .parse(text)
                    .map(Some(_))
                    .left
                    .map(reason => s"--backfill '${shown(text)}' $reason")
              }
              _ <- Either.cond(
                backfill.isEmpty || layer == Layer.Bronze,
                (),
                "--backfill and --layer silver are given: a backfill is a sequence of " +
                  "Bronze, and Silver has none"
              )
              given <- (named, layer, backfill) match {
                case (Seq(), _, _) => Right(None)
                case (more, _, _) if more.size > 1 =>
                  Left(s"${more.mkString(" and ")} are given: one of them is")
                case (one, _, _) if request.isEmpty =>
                  Left(s"${one.head} is given with --dry-run, which gives no state")
                case (one, _, Some(_)) =>
                  Left(
                    s"${one.head} is given with --backfill: the state of a backfill is its " +
                      "range and how far it has read, and none is given for it"
                  )
                case (Seq("--rebuild"), Layer.Silver, _) => Right(Some(WatermarkReset.Forget))
                case (Seq("--rebuild"), Layer.Bronze, _) =>
                  Left(
                    "--rebuild is given without --layer silver: it is the state that is " +
                      "given for Silver, and Bronze is given a watermark"
                  )
                case (one, Layer.Silver, _) =>
                  Left(
                    s"${one.head} is given with --layer silver: the state of Silver is a " +
                      "cursor, and it has no watermark; --rebuild is the one state that is " +
                      "given for it"
                  )
                case (Seq("--watermark"), _, _) =>
                  Timestamps
                    .parse(found("--watermark"))
                    .map(moment => Some(WatermarkReset.At(moment)))
                    .left
                    .map(reason => s"--watermark '${shown(found("--watermark"))}' $reason")
                case (Seq("--forget-watermark"), _, _) => Right(Some(WatermarkReset.Forget))
                case (_, _, _) => Right(Some(WatermarkReset.Keep))
              }
            } yield Some(
              (
                source,
                backfill.fold[RecoverStateCommand.Which](
                  RecoverStateCommand.Which.Regular(layer)
                )(RecoverStateCommand.Which.OfBackfill(_)),
                given
              )
            )
        }
      } yield (found("--profile"), found("--sources"), which, request)
      asked match {
        case Right((profile, sources, Some((source, which, given)), request)) =>
          RecoverStateCommand.ofSource(
            Paths.get(profile),
            Paths.get(sources),
            source,
            which,
            request,
            given,
            SecretResolver(environment),
            out,
            err,
            waits,
            hooks
          )
        case Right((profile, sources, None, request)) =>
          RecoverStateCommand.all(
            Paths.get(profile),
            Paths.get(sources),
            request,
            SecretResolver(environment),
            out,
            err,
            stop,
            waits
          )
        case Left(problem) => usage(problem, err)
      }
    case "backfill" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source", "--backfill", "--from", "--to", "--reason"),
          optional = Set("--chunk", "--max-batches")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        id <- BackfillId
          .parse(found("--backfill"))
          .left
          .map(reason => s"--backfill '${shown(found("--backfill"))}' $reason")
        from <- momentOf("--from", found("--from"))
        to <- momentOf("--to", found("--to"))
        range <- BackfillRange.of(from, to).left.map(reason => s"--from and --to: $reason")
        chunk <- found.get("--chunk") match {
          case None => Right(None)
          case Some(text) =>
            Durations
              .parse(text)
              .filterOrElse(_.toMillis > 0, "is no stretch of time: a chunk is 1ms at least")
              .map(Some(_))
              .left
              .map(reason => s"--chunk '${shown(text)}' $reason")
        }
        limit <- maxBatchesOf(found.get("--max-batches"))
        request <- OperatorRequest.of(operator, found("--reason"))
      } yield (
        found("--profile"),
        found("--sources"),
        source,
        BackfillRequest(id, range, chunk),
        request,
        limit
      )
      asked match {
        case Right((profile, sources, source, backfill, request, limit)) =>
          BackfillCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            backfill,
            request,
            SecretResolver(environment),
            out,
            err,
            limit,
            stop,
            hooks,
            waits
          )
        case Left(problem) => usage(problem, err)
      }
    case "quarantine" :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--sources", "--source"),
          optional =
            Set("--layer", "--run", "--batch", "--backfill", "--file", "--type", "--records")
        )
        source <- SourceId.parse(found("--source")).left.map(reason => s"--source $reason")
        layer <- layerOf(found.get("--layer"))
        run <- given(found.get("--run")) { text =>
          RunId.parse(text).left.map(reason => s"--run '${shown(text)}' $reason")
        }
        batch <- given(found.get("--batch"))(batchOf)
        backfill <- given(found.get("--backfill")) { text =>
          BackfillId.parse(text).left.map(reason => s"--backfill '${shown(text)}' $reason")
        }
        _ <- Either.cond(
          backfill.isEmpty || batch.nonEmpty,
          (),
          "--backfill says the sequence of a batch: --batch must be given with it"
        )
        errorType <- given(found.get("--type")) { text =>
          // Why a record is set apart is of its layer: a quarantine of one has none of another.
          val types = layer match {
            case Layer.Bronze => Quarantine.ErrorType.All
            case Layer.Silver => Quarantine.ErrorType.OfSilver
          }
          Either.cond(
            types.contains(text),
            text,
            s"--type '${shown(text)}' is not why a record is set apart" +
              (if (layer == Layer.Bronze) "" else s" in ${layer.name}") + ": one of " +
              types.mkString(", ")
          )
        }
        records <- given(found.get("--records")) { text =>
          text.toIntOption
            .filter(n => n >= 1 && n <= QuarantineReader.MaxRecords && text == n.toString)
            .toRight(
              s"--records '${shown(text)}' is not a number of records, from 1 to " +
                s"${QuarantineReader.MaxRecords}"
            )
        }
      } yield (
        found("--profile"),
        found("--sources"),
        source,
        layer,
        QuarantineCommand.Asking(run, batch, backfill, found.get("--file"), errorType, records)
      )
      asked match {
        case Right((profile, sources, source, layer, asking)) =>
          QuarantineCommand.run(
            Paths.get(profile),
            Paths.get(sources),
            source,
            asking,
            layer,
            SecretResolver(environment),
            out,
            err
          )
        case Left(problem) => usage(problem, err)
      }
    case "maintain-table" :: MaintainTableCommand.AlignEpochs :: options =>
      val asked = for {
        found <- parse(
          options,
          Set("--profile", "--password", "--reason"),
          optional = Set("--user", "--key"),
          flags = Set("--all")
        )
        password <- SecretRef.parse(found("--password")).left.map(reason => s"--password $reason")
        user <- SqlIdentifier
          .parse(found.getOrElse("--user", Maintainer))
          .left
          .map(reason => s"--user $reason")
        only <- (found.get("--key"), found.contains("--all")) match {
          case (Some(key), false) =>
            LeaseKey.parse(key).map(Some(_)).left.map { reason =>
              s"--key '${shown(key)}' is not the key of a lease, as the error of a run names " +
                s"it: $reason"
            }
          case (None, true) => Right(None)
          case (Some(_), true) => Left("--key and --all are not given together")
          case (None, false) => Left("--key or --all must be given")
        }
        request <- OperatorRequest.of(operator, found("--reason"))
      } yield (found("--profile"), only, user, password, request)
      asked match {
        case Right((profile, only, user, password, request)) =>
          MaintainTableCommand.alignEpochs(
            Paths.get(profile),
            only,
            user,
            password,
            request,
            SecretResolver(environment),
            environment,
            out,
            err
          )
        case Left(problem) => usage(problem, err)
      }
    case "maintain-table" :: named :: options if !named.startsWith("--") =>
      val asked = for {
        operation <- MaintainTableCommand.Operation
          .of(named)
          .toRight(
            s"'${shown(named)}' is not an operation of maintain-table: " +
              MaintainTableCommand.Names.mkString(", ")
          )
        found <- parse(
          options,
          Set("--profile", "--password", "--table", "--reason"),
          optional = Set("--user")
        )
        // What is wrong is said, and what was typed is not: it may be the password itself.
        password <- SecretRef.parse(found("--password")).left.map(reason => s"--password $reason")
        user <- SqlIdentifier
          .parse(found.getOrElse("--user", Maintainer))
          .left
          .map(reason => s"--user $reason")
        table <- TableLocation
          .stored(found("--table"))
          .left
          .map(_ =>
            s"--table '${shown(found("--table"))}' is not the location of a table: an " +
              "absolute URI with a path, as the error of a run names it"
          )
        request <- OperatorRequest.of(operator, found("--reason"))
      } yield (operation, found("--profile"), table, user, password, request)
      asked match {
        case Right((operation, profile, table, user, password, request)) =>
          MaintainTableCommand.run(
            operation,
            Paths.get(profile),
            table,
            user,
            password,
            request,
            SecretResolver(environment),
            environment,
            out,
            err
          )
        case Left(problem) => usage(problem, err)
      }
    case "maintain-table" :: _ =>
      usage(
        "maintain-table needs its operation first: " + MaintainTableCommand.Names.mkString(", "),
        err
      )
    case ("--help" | "-h" | "help") :: Nil =>
      out.println(Usage)
      Exit.Ok
    case Nil => usage("no command", err)
    case command :: _ => usage(s"'${shown(command)}' is not a command", err)
  }

  /**
   * The layer that a command is of. One that says none is of Bronze, which is what its command
   * was before a source had another (ADR-0028 §1).
   */
  private def layerOf(option: Option[String]): Either[String, Layer] = option match {
    case None => Right(Layer.Bronze)
    case Some(text) => Layer.parse(text).left.map(reason => s"--layer '${shown(text)}' $reason")
  }

  /** How many batches an invocation commits at most, from 1: none, for no limit. */
  private def maxBatchesOf(option: Option[String]): Either[String, Option[Int]] = option match {
    case None => Right(None)
    case Some(text) =>
      text.toIntOption
        .filter(n => n >= 1 && text == n.toString)
        .map(Some(_))
        .toRight(s"--max-batches '${shown(text)}' is not a number of batches, from 1")
  }

  /** An option that may not be given, read if it is. */
  private def given[A](option: Option[String])(
      read: String => Either[String, A]
  ): Either[String, Option[A]] = option match {
    case None => Right(None)
    case Some(text) => read(text).map(Some(_))
  }

  /** A moment of an option, as `load.watermark.start` is written. */
  private def momentOf(option: String, text: String): Either[String, java.time.Instant] =
    Timestamps.parse(text).left.map(reason => s"$option '${shown(text)}' $reason")

  /** The number of a batch, from 1, written as a number is and no other way. */
  private def batchOf(text: String): Either[String, BatchSeq] =
    text.toLongOption
      .filter(n => text == n.toString)
      .flatMap(BatchSeq.of(_).toOption)
      .toRight(s"--batch '${shown(text)}' is not the number of a batch, from 1")

  private def usage(problem: String, err: PrintStream): Int = {
    err.println(s"error: $problem")
    err.println(Usage)
    Exit.Usage
  }

  /**
   * `--name value` pairs: each of `required` once, each of `optional` once at most. `flags` are
   * optional and take no value: one that is given is found with an empty one.
   */
  private def parse(
      options: List[String],
      required: Set[String],
      optional: Set[String] = Set.empty,
      flags: Set[String] = Set.empty
  ): Either[String, Map[String, String]] = {
    val names = required ++ optional ++ flags
    def go(rest: List[String], found: Map[String, String]): Either[String, Map[String, String]] =
      rest match {
        case Nil =>
          (required -- found.keySet).toSeq.sorted match {
            case Seq() => Right(found)
            case Seq(one) => Left(s"$one must be given")
            case missing =>
              Left(s"${missing.init.mkString(", ")} and ${missing.last} must be given")
          }
        case name :: _ if !names(name) => Left(s"'${shown(name)}' is not an option of this command")
        case name :: _ if found.contains(name) => Left(s"$name is given twice")
        case name :: more if flags(name) => go(more, found + (name -> ""))
        case name :: Nil => Left(s"$name has no value after it")
        case name :: value :: more => go(more, found + (name -> value))
      }
    go(options, Map.empty)
  }

  private def validate(profile: String, sources: String, out: PrintStream, err: PrintStream): Int =
    ConfigLoader.load(Paths.get(profile), Paths.get(sources)) match {
      case Left(errors) =>
        val all = errors.toChain.toVector
        all.foreach(error => err.println(error.message))
        val files = all.map(_.file).distinct.size
        err.println(
          s"${counted(all.size, "error")} in ${counted(files, "file")}. The configuration is not valid."
        )
        Exit.Permanent

      case Right(Loaded(configuration, warnings)) =>
        warnings.foreach(warning => err.println(s"warning: ${warning.message}"))
        out.println(report(profile, configuration))
        Exit.Ok
    }

  /**
   * The profile is validated whole first, and the password is looked for, before a connection
   * is opened. Then each schema in its turn, with every run stopped (`Migrations.migrateAll`).
   */
  private def migrate(
      profile: String,
      user: SqlIdentifier,
      password: SecretRef,
      secrets: SecretResolver,
      out: PrintStream,
      err: PrintStream
  ): Int =
    ConfigLoader.loadProfile(Paths.get(profile)) match {
      case Left(errors) =>
        errors.toChain.toVector.foreach(error => err.println(error.message))
        err.println("The profile is not valid, and nothing was migrated.")
        Exit.Permanent

      case Right(Loaded(valid, warnings)) =>
        warnings.foreach(warning => err.println(s"warning: ${warning.message}"))
        secrets.resolve(password) match {
          case Left(problem) =>
            err.println(s"error: --password $problem")
            Exit.Permanent

          case Right(secret) =>
            val all = Migrations.migrateAll(valid, user, secret) { (target, done) =>
              out.println(migrated(done, target))
            }
            all match {
              case Right(()) => Exit.Ok
              case Left(stopped) =>
                err.println(s"error: ${Text.printable(stopped.message)}")
                stopped match {
                  // Once they have ended, or their leases have run out.
                  case _: Migrations.RunsGoingOn => Exit.Transient
                  case Migrations.Failed(_: DatabaseFailure.Unreachable) => Exit.Transient
                  case Migrations.Failed(_: DatabaseFailure.Refused) => Exit.Permanent
                }
            }
        }
    }

  private def migrated(done: Migrations.Migrated, target: Migrations.Target): String = {
    val what =
      if (done.applied == 0) "nothing to apply"
      else s"${counted(done.applied, "migration")} applied"
    s"${done.schema}: version ${done.version}, $what (${target.connection.url.value})"
  }

  /** What a valid configuration is: its sources, each with the version it would run with. */
  private def report(profile: String, configuration: Configuration): String = {
    val rows = configuration.sources.map { source =>
      Seq(
        source.id.value,
        if (source.enabled) "enabled" else "disabled",
        source.connector.kind,
        source.load.mode.name,
        (source.targets.bronze.table.value +: source.targets.silver.toSeq.map(_.table.value))
          .mkString(", "),
        ConfigVersion.of(configuration.profile, source).hash.take(12)
      )
    }
    val widths = rows.transpose.map(_.map(_.length).max)
    val table = rows.map(
      _.zip(widths).map { case (cell, width) => cell.padTo(width, ' ') }.mkString("  ").trim
    )

    (s"The configuration is valid: $profile, and ${counted(configuration.sources.size, "source")}." +:
      s"The lake is ${configuration.profile.lake.uri}." +: table.map("  " + _)).mkString("\n")
  }

  private def counted(count: Int, what: String): String =
    if (count == 1) s"1 $what" else s"$count ${what}s"

  /** What was typed, as it can be shown: what ASCII does not print is left out. */
  private def shown(text: String): String = text.filter(c => c >= 0x20 && c < 0x7f).take(60)
}
