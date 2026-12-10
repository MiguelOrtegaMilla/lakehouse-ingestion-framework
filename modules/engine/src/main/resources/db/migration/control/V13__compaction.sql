-- A compaction: a run of a kind of its own, under the lease of the table that it compacts
-- (ADR-0031 §1, ADR-0033).
--
-- `compact` puts together the files of a table that a source writes in a layer: the table of
-- the source there, or its quarantine. It is a run of the source and of the layer, of the kind
-- `compact`, which is seen beside the runs of their regular sequence and so is of it, and which
-- plans no batch, commits none and moves no state.
--
-- It is no action of an operator: whoever schedules the source runs it, as a regular run and a
-- reconciliation are run (V10). So it says neither who asked for it nor why. And it is of no
-- backfill: V7 has every kind but `backfill` and `abandon` act on the regular sequence alone.

ALTER TABLE control.ingestion_run
    DROP CONSTRAINT ingestion_run_run_kind_check,
    ADD CONSTRAINT ingestion_run_run_kind_check
        CHECK (run_kind IN
            ('regular', 'abandon', 'reset', 'reprocess', 'backfill', 'reconcile', 'compact')),
    DROP CONSTRAINT asked_for_iff_an_operator_action,
    ADD CONSTRAINT asked_for_iff_an_operator_action
        CHECK ((run_kind IN ('regular', 'reconcile', 'compact')) = (reason IS NULL)),
    ADD CONSTRAINT compaction_takes_no_batch
        CHECK (run_kind <> 'compact' OR batch_seq IS NULL);

-- What a compaction is to put together, said when it starts and never changed, whether it gets
-- its lease or is skipped because another compaction of the table holds it:
--
--  - compaction_table: the table, by the name that its source gives it, relative to the lake, as
--    the outputs of a batch name a table. It is what tells the compaction of a quarantine
--    (`_quarantine/<layer>/<source_id>`) from that of the table of its source.
--  - compaction_lease_key: the lease that it runs under, which is no lease of a sequence, as
--    that of every other run is: `compaction:<table>`, the table by the key that its commits are
--    coordinated under (ADR-0011), so that one compaction of a table runs at a time, whichever
--    of its sources asked for it. It is the `lease_key` of its row of control.source_lease.
ALTER TABLE control.ingestion_run
    ADD COLUMN compaction_table     text CHECK (compaction_table ~ '\S'),
    ADD COLUMN compaction_lease_key text CHECK (compaction_lease_key ~ '^compaction:.*\S'),
    ADD CONSTRAINT compaction_says_its_table_and_its_lease CHECK (
        (run_kind = 'compact') = (compaction_table IS NOT NULL)
        AND (run_kind = 'compact') = (compaction_lease_key IS NOT NULL)
    );

-- What a compaction did, written with its end, as every count of a run is:
--
--  - whole: whether it compacted its table whole, or the partition of its source alone, which it
--    does where the table is partitioned by its source when it is compacted;
--  - under_leases: whether the attempt that ended it held the leases of what writes what it
--    compacted (ADR-0033);
--  - commit: what its commit says, where it made one: the version of the table that it made,
--    and the files and the bytes that it took away and added. None where there was nothing to
--    put together, or it failed.
--
-- Of a compaction that got as far as its table, and ended by itself: one whose table is not
-- there yet says none, and neither does one that was skipped or abandoned. The conflicts that it
-- lost and tried again are counted as those of every run (write_conflicts).
ALTER TABLE control.ingestion_run
    ADD COLUMN compacted jsonb
        CHECK (compacted IS NULL OR (
               jsonb_typeof(compacted) = 'object'
               AND coalesce(jsonb_typeof(compacted -> 'whole') = 'boolean', false)
               AND coalesce(jsonb_typeof(compacted -> 'under_leases') = 'boolean', false)
               AND NOT jsonb_path_exists(
                   compacted,
                   '$ ? (@.type() == "object").keyvalue()
                        ? (@.key != "whole" && @.key != "under_leases" && @.key != "commit")')
               AND NOT jsonb_path_exists(compacted, '$.commit ? (@.type() != "object")')
               AND NOT jsonb_path_exists(
                   compacted,
                   '$.commit ? (!exists(@.version) || !exists(@.files_removed)
                                || !exists(@.bytes_removed) || !exists(@.files_added)
                                || !exists(@.bytes_added))')
               AND NOT jsonb_path_exists(
                   compacted,
                   '$.commit ? (@.type() == "object").keyvalue()
                        ? (@.key != "version" && @.key != "files_removed" && @.key != "bytes_removed"
                           && @.key != "files_added" && @.key != "bytes_added")')
               AND NOT jsonb_path_exists(
                   compacted,
                   '$.commit ? (@.type() == "object").*
                        ? (@.type() != "number" || @ < 0 || @ != @.floor())'))),
    ADD CONSTRAINT compacted_by_a_compaction_that_ended
        CHECK (compacted IS NULL OR (run_kind = 'compact' AND status IN ('SUCCEEDED', 'FAILED')));

-- A lease that a compaction waits for (ADR-0033 §1). The last attempt of a compaction takes the
-- leases of the sequences that write what it compacts, and a chain of runs gives its lease up
-- for milliseconds: so the compaction marks each lease that it waits for, and a marked lease is
-- busy for every run but the one that set the mark.
--
--  - waiting_run_id: the compaction that waits for the lease;
--  - waiting_epoch: the epoch of the lease of that run, which is that of the table that it
--    compacts: only the run that set a mark takes it away, on condition of this epoch;
--  - waiting_until: until when the mark is in force, by the clock of the database. It is set for
--    the time to live of a lease and renewed with the leases of the compaction, so the mark of a
--    compaction that died runs out by itself, and is then anybody's to replace.
--
-- The run that waits is a run that exists when its transaction ends, as the holder of a lease
-- is (V1). A mark says nothing of who holds the lease, which the run that holds it goes on
-- renewing, and gives up as it would.
ALTER TABLE control.source_lease
    ADD COLUMN waiting_run_id uuid REFERENCES control.ingestion_run DEFERRABLE INITIALLY DEFERRED,
    ADD COLUMN waiting_epoch  bigint CHECK (waiting_epoch >= 1),
    ADD COLUMN waiting_until  timestamptz,
    ADD CONSTRAINT waited_for_whole_or_not_at_all CHECK (
        (waiting_run_id IS NULL) = (waiting_epoch IS NULL)
        AND (waiting_run_id IS NULL) = (waiting_until IS NULL)
    );

UPDATE control.schema_version SET version = 13;

-- The engine writes a run of the kind as it writes every other, with its table and its lease in
-- the INSERT that it has (V1), and has no UPDATE of either: what a run is does not change. It
-- writes what the compaction did with the end of the run, as it writes its counts. And it has
-- the whole row of a lease already (V1), the mark among it.
GRANT UPDATE (compacted) ON control.ingestion_run TO ingest_control;
