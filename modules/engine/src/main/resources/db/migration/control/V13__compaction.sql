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
    ),
    -- For what names a compaction with the table that it is of (control.compaction_found), as
    -- V7 has a run named with its sequence.
    ADD CONSTRAINT ingestion_run_of_its_compaction UNIQUE (run_id, compaction_lease_key);

-- What a compaction did, as a document:
--
--  - whole: whether it compacted its table whole, or the partition of its source alone, which it
--    does where the table is partitioned by its source when it is compacted;
--  - under_leases: whether its last attempt held the lease of every sequence that writes what
--    it compacted (ADR-0033): it held them, whatever became of the attempt after;
--  - waited_for_leases: said, and true, of one whose last attempt asked for those leases and did
--    not come to hold them all: its wait ran out, it was asked to stop while it waited, it lost
--    one of them meanwhile, or the announcement of the epoch of a writer was refused. It
--    compacted nothing under them, and says no commit. Apart from under_leases, which it is not
--    (P11.10 c);
--  - commit: what its commit says, where it made one: the version of the table that it made,
--    and the files and the bytes that it took away and added. None where there was nothing to
--    put together, or it failed.
--
-- It is said in two places, and is one document in both: by the run, with its end (compacted,
-- below), and of a compaction that ended with no commit said, by the one that looked for its
-- commit in the log of the table (control.compaction_found).

-- A count, as a document says one: a number of JSON, whole, not below `at_least`, and one that a
-- bigint holds, which is what reads it. Asked of the value itself, and of nothing inside it: a
-- list of a number is no number.
CREATE FUNCTION control.is_a_count(value jsonb, at_least bigint) RETURNS boolean
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN jsonb_typeof(value) = 'number'
                THEN (value #>> '{}')::numeric >= at_least
                     AND (value #>> '{}')::numeric = trunc((value #>> '{}')::numeric)
                     AND (value #>> '{}')::numeric <= 9223372036854775807
                ELSE false END
$$;

-- Each rule asks what a value is by its type, and looks inside it only once it is what it is to
-- be. A path of JSON that filters would look inside a list in its place (the lax mode, which is
-- how a path is read unless it says otherwise), and take a list of a commit for a commit, a
-- list of a number for a number, and an empty list for either: found in review (P11.10 c).
CREATE FUNCTION control.is_what_a_compaction_did(document jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN jsonb_typeof(document) = 'object' THEN
               coalesce(jsonb_typeof(document -> 'whole') = 'boolean', false)
               AND coalesce(jsonb_typeof(document -> 'under_leases') = 'boolean', false)
               AND NOT EXISTS (
                   SELECT FROM jsonb_object_keys(document) AS said
                    WHERE said NOT IN ('whole', 'under_leases', 'waited_for_leases', 'commit'))
               AND (NOT document ? 'waited_for_leases'
                    OR jsonb_typeof(document -> 'waited_for_leases') = 'boolean')
               -- One that waited for the leases and did not hold them all held none of them
               -- as one that compacts under them does, and committed nothing.
               AND NOT (coalesce(document -> 'waited_for_leases' = 'true'::jsonb, false)
                        AND (document -> 'under_leases' = 'true'::jsonb OR document ? 'commit'))
               AND (NOT document ? 'commit'
                    OR CASE WHEN jsonb_typeof(document -> 'commit') = 'object' THEN
                           NOT EXISTS (
                               SELECT FROM jsonb_object_keys(document -> 'commit') AS said
                                WHERE said NOT IN ('version', 'files_removed', 'bytes_removed',
                                                   'files_added', 'bytes_added'))
                           AND control.is_a_count(document #> '{commit,version}', 0)
                           AND control.is_a_count(document #> '{commit,files_removed}', 0)
                           AND control.is_a_count(document #> '{commit,bytes_removed}', 0)
                           AND control.is_a_count(document #> '{commit,files_added}', 0)
                           AND control.is_a_count(document #> '{commit,bytes_added}', 0)
                       ELSE false END)
           ELSE false END
$$;

-- It is asked by the rules of the tables that hold such a document, as whoever writes them.
REVOKE ALL ON FUNCTION control.is_a_count(jsonb, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION control.is_what_a_compaction_did(jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION control.is_a_count(jsonb, bigint) TO ingest_control;
GRANT EXECUTE ON FUNCTION control.is_what_a_compaction_did(jsonb) TO ingest_control;

-- What a compaction did, written with its end, as every count of a run is. Of a compaction that
-- got as far as its table, and ended by itself: one whose table is not there yet says none, and
-- neither does one that was skipped or abandoned. The conflicts that it lost and tried again are
-- counted as those of every run (write_conflicts).
ALTER TABLE control.ingestion_run
    ADD COLUMN compacted jsonb
        CHECK (compacted IS NULL OR control.is_what_a_compaction_did(compacted)),
    ADD CONSTRAINT compacted_by_a_compaction_that_ended
        CHECK (compacted IS NULL OR (run_kind = 'compact' AND status IN ('SUCCEEDED', 'FAILED')));

-- The version that the table of a compaction had when the run first looked at it, written once,
-- under its lease, before it compacts anything: every commit that the run makes is after it,
-- whichever of its attempts makes it. It is where the commit of a run that ended with none said
-- is looked for from (control.compaction_found), since a run that died says nothing of what it
-- did, and one that failed says no commit. None, for a run that did not get as far as its
-- table, or whose table is not there yet: it committed nothing.
ALTER TABLE control.ingestion_run
    ADD COLUMN compaction_from_version bigint CHECK (compaction_from_version >= 0),
    ADD CONSTRAINT looked_at_its_table_as_a_compaction_that_ran CHECK (
        compaction_from_version IS NULL OR (run_kind = 'compact' AND status <> 'SKIPPED_LOCKED')
    ),
    -- A run that says its commit looked at its table first, and its commit is after that. A
    -- version that is no number is the other rule's to refuse.
    ADD CONSTRAINT commit_of_a_compaction_after_what_it_looked_from CHECK (
        NOT coalesce(jsonb_typeof(compacted -> 'commit') = 'object', false)
        OR (compaction_from_version IS NOT NULL
            AND (jsonb_typeof(compacted #> '{commit,version}') IS DISTINCT FROM 'number'
                 OR compacted #> '{commit,version}' > to_jsonb(compaction_from_version)))
    );

-- What was found of a compaction that ended with no commit said (P11.8 f). A run that dies says
-- nothing, and the run that takes its lease over marks it ABANDONED; one that fails says how it
-- tried and no commit, while its OPTIMIZE may have committed before what failed it. What ended
-- stays as it ended (V1), so neither row says what the run compacted, while its commit may be in
-- the table, saying its run. So a compaction of the table that comes after, under the lease of
-- the table and with its epoch announced, after which no commit of an earlier one can come, looks
-- in the log of the table for the commit of each that was abandoned, or failed, having looked at
-- the table, from the version that it looked from, and writes here what it finds, once:
--
--  - run_id: the compaction that ended with no commit said;
--  - found_by_run: the compaction that looked for its commit;
--  - compacted: what the commit says, as the run itself would have said it with its end: whether
--    of the table whole, whether under the leases of its writers, and the commit. None: the log
--    that was read has no commit of it;
--  - looked_from_version: the first version of the log of the table that whoever looked read.
--    A commit of the run is after the version that the run looked at its table from
--    (compaction_from_version), so the look is whole where it starts at the version after that
--    one, and no commit found then says that the run had committed nothing. A log keeps its
--    commits for a time, and lets them go at a checkpoint: where the look starts later, the
--    commits before it are gone, and whether the run committed in them is not known, and will
--    not be (ADR-0033 §6; found in review, P11.10 c).
--
-- Until a compaction of the table runs again, such a compaction has no row here, as a batch that
-- a run left planned waits for the next run of its sequence: what a compaction did is what its
-- row says, or, where its row says no commit, what its row here says.
CREATE TABLE control.compaction_found (
    run_id       uuid        PRIMARY KEY REFERENCES control.ingestion_run,
    found_by_run uuid        NOT NULL REFERENCES control.ingestion_run,
    found_at     timestamptz NOT NULL DEFAULT now(),
    compacted    jsonb
        CHECK (compacted IS NULL OR (
               control.is_what_a_compaction_did(compacted)
               AND coalesce(jsonb_typeof(compacted -> 'commit') = 'object', false))),
    looked_from_version bigint NOT NULL CHECK (looked_from_version >= 0),
    -- The table that both compact, by the lease of its compaction: the run that ended with no
    -- commit said and the one that looked are compactions of one table, as the table itself
    -- holds them, and not only the statement that writes the row (P11.10 c).
    compaction_lease_key text NOT NULL,
    CHECK (found_by_run <> run_id),
    CONSTRAINT found_of_a_compaction_of_the_table
        FOREIGN KEY (run_id, compaction_lease_key)
        REFERENCES control.ingestion_run (run_id, compaction_lease_key),
    CONSTRAINT found_by_a_compaction_of_the_table
        FOREIGN KEY (found_by_run, compaction_lease_key)
        REFERENCES control.ingestion_run (run_id, compaction_lease_key),
    -- A commit that was found is one of the log that was read.
    CONSTRAINT found_in_what_was_read CHECK (
        compacted IS NULL OR compacted #> '{commit,version}' >= to_jsonb(looked_from_version)
    )
);

-- Of a compaction that ended with no commit said, having looked at its table, and of no other
-- run: one that runs has not ended, one that ended well said what it did, and one that did not
-- get as far as its table committed nothing. A run that ended does not change (V1), so what
-- is true of it when the row is written stays true.
CREATE FUNCTION control.refuse_what_is_found_of_no_such_compaction() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM control.ingestion_run run
         WHERE run.run_id = NEW.run_id
           AND run.status IN ('ABANDONED', 'FAILED')
           AND run.compaction_from_version IS NOT NULL
           AND (run.compacted -> 'commit') IS NULL) THEN
        RAISE EXCEPTION 'the run % is no compaction that ended with no commit said, having looked at its table: nothing is found of it', NEW.run_id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

-- Nobody calls it: it runs as the trigger of the table, whoever writes to it.
REVOKE ALL ON FUNCTION control.refuse_what_is_found_of_no_such_compaction() FROM PUBLIC;

CREATE TRIGGER compaction_found_of_one_that_said_no_commit
    BEFORE INSERT ON control.compaction_found
    FOR EACH ROW EXECUTE FUNCTION control.refuse_what_is_found_of_no_such_compaction();

-- The version that a compaction looked at its table from is written once, whoever asks
-- (P11.10 c): it is where the commit of a run that died is looked for from, and one that moved
-- forward would leave a commit behind it. A run that is told the same again keeps it.
CREATE FUNCTION control.refuse_change_of_where_a_compaction_looked_from() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the run % looked at its table from version %, which is written once', OLD.run_id, OLD.compaction_from_version
        USING ERRCODE = 'check_violation';
END;
$$;

REVOKE ALL ON FUNCTION control.refuse_change_of_where_a_compaction_looked_from() FROM PUBLIC;

CREATE TRIGGER ingestion_run_looked_from_once
    BEFORE UPDATE OF compaction_from_version ON control.ingestion_run
    FOR EACH ROW
    WHEN (OLD.compaction_from_version IS NOT NULL
          AND NEW.compaction_from_version IS DISTINCT FROM OLD.compaction_from_version)
    EXECUTE FUNCTION control.refuse_change_of_where_a_compaction_looked_from();

-- The compactions of a table that ended with no commit said, having looked at it: what the next
-- one asks for.
CREATE INDEX ingestion_run_compactions_with_no_commit_said
    ON control.ingestion_run (compaction_lease_key)
    WHERE status IN ('ABANDONED', 'FAILED') AND compaction_from_version IS NOT NULL
          AND (compacted -> 'commit') IS NULL;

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
--
-- And since when (P11.8 h): marked_at, the moment at which the mark was set. The mark goes when
-- the compaction takes the lease, and what it keeps from the runs of the sequence it goes on
-- keeping: so marked_at stays until the compaction gives the lease up, or its mark, or another
-- run takes the lease. It is since when the source has been paused, for whoever looks at it,
-- and nothing is decided by it.
ALTER TABLE control.source_lease
    ADD COLUMN waiting_run_id uuid REFERENCES control.ingestion_run DEFERRABLE INITIALLY DEFERRED,
    ADD COLUMN waiting_epoch  bigint CHECK (waiting_epoch >= 1),
    ADD COLUMN waiting_until  timestamptz,
    ADD COLUMN marked_at      timestamptz,
    ADD CONSTRAINT waited_for_whole_or_not_at_all CHECK (
        (waiting_run_id IS NULL) = (waiting_epoch IS NULL)
        AND (waiting_run_id IS NULL) = (waiting_until IS NULL)
        AND (waiting_run_id IS NULL OR marked_at IS NOT NULL)
    ),
    ADD CONSTRAINT marked_while_it_is_waited_for_or_held CHECK (
        marked_at IS NULL OR waiting_run_id IS NOT NULL OR holder_run_id IS NOT NULL
    ),
    -- Only the lease of the runs of a source into Silver is waited for (ADR-0033 §1): no run
    -- into Bronze and no backfill fails a compaction, and the lease of the compaction of a
    -- table is asked for and never waited for. Held by the table, and not only by what marks
    -- (P11.10 c). No id of a source has a `/` or a `:`.
    ADD CONSTRAINT waited_for_of_the_runs_of_a_source_into_silver CHECK (
        (waiting_run_id IS NULL AND marked_at IS NULL) OR lease_key ~ '^[^/:]+/silver$'
    );

-- The run that a run was skipped for, written with a run that is (P11.8 h): the run that held
-- the lease that it asked for, or the compaction that waited for it. A pause is over in
-- minutes, and the lease then says nothing of it: whoever asks in the morning why a run of the
-- night was skipped reads it here. A run that was skipped before this migration does not say it.
ALTER TABLE control.ingestion_run
    ADD COLUMN skipped_for_run uuid REFERENCES control.ingestion_run,
    ADD CONSTRAINT skipped_for_another_run CHECK (
        skipped_for_run IS NULL OR (status = 'SKIPPED_LOCKED' AND skipped_for_run <> run_id)
    );

-- Two documents of the migrations before this one, held to what their rules were written to
-- hold them to (P11.10 c). The records that a run set apart by type (V11) and the commits that
-- changed the table of a batch for it (V12) are asked by paths of JSON that filter, which look
-- inside a list in the place of a value: a count that is a list of a number, or more than a
-- bigint holds, and an entry or a change that is a list of one, were let through. No run of the
-- engine writes one. The rules that were there stay, and say the rest; these ask each value what
-- it is by its type, and are added, as what is merged is not edited.
CREATE FUNCTION control.is_counts_of_what_was_rejected(document jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN jsonb_typeof(document) = 'object' THEN
               NOT EXISTS (
                   SELECT FROM jsonb_each(document) AS of_a_type
                    WHERE NOT control.is_a_count(of_a_type.value, 1))
           ELSE false END
$$;

CREATE FUNCTION control.is_the_changes_of_a_table(document jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN jsonb_typeof(document) = 'array' THEN
               NOT EXISTS (
                   SELECT FROM jsonb_array_elements(document) AS entry
                    WHERE NOT CASE WHEN jsonb_typeof(entry) = 'object' THEN
                                  coalesce(jsonb_typeof(entry -> 'table') = 'string', false)
                                  AND coalesce(jsonb_typeof(entry -> 'change') = 'string', false)
                                  AND control.is_a_count(entry -> 'version', 0)
                              ELSE false END)
           ELSE false END
$$;

REVOKE ALL ON FUNCTION control.is_counts_of_what_was_rejected(jsonb) FROM PUBLIC;
REVOKE ALL ON FUNCTION control.is_the_changes_of_a_table(jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION control.is_counts_of_what_was_rejected(jsonb) TO ingest_control;
GRANT EXECUTE ON FUNCTION control.is_the_changes_of_a_table(jsonb) TO ingest_control;

ALTER TABLE control.ingestion_run
    ADD CONSTRAINT rejected_by_type_counts_each_type_itself CHECK (
        rejected_by_type IS NULL OR control.is_counts_of_what_was_rejected(rejected_by_type)
    );

ALTER TABLE control.ingestion_batch
    ADD CONSTRAINT table_changes_say_each_value_itself CHECK (
        table_changes IS NULL OR control.is_the_changes_of_a_table(table_changes)
    );

UPDATE control.schema_version SET version = 13;

-- The engine writes a run of the kind as it writes every other, with its table and its lease in
-- the INSERT that it has (V1), and has no UPDATE of either: what a run is does not change. It
-- writes the version that the run looked at its table from while it runs, and what the compaction
-- did with the end of the run, as it writes its counts. It writes the run that another was
-- skipped for with the INSERT of that other, and has no UPDATE of it. And it has the whole row
-- of a lease already (V1), the mark among it.
GRANT UPDATE (compacted, compaction_from_version) ON control.ingestion_run TO ingest_control;

-- It adds what it found of a compaction that ended with no commit said, and reads it. It neither
-- changes nor deletes one: what was found in the log of a table is written once.
GRANT SELECT, INSERT ON control.compaction_found TO ingest_control;
