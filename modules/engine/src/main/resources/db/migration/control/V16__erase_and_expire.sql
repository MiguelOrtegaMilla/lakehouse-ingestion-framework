-- The runs that delete rows: an erasure by key, and the expiry of a quarantine (ADR-0035).
--
-- `erase` deletes the rows of the keys that it is given from every table that a source writes
-- its rows to, and `expire-quarantine` deletes from the quarantine of a source the records that
-- it rejected longer ago than it keeps them for. Each is a run of a kind of its own, which plans
-- no batch, commits none and moves no state, and which is seen beside the runs of the regular
-- sequence of its source: V7 has every kind but `backfill` and `abandon` act on that one alone.
--
--  - `erase` is an action of an operator (ADR-0021): it says who asked for it and why. It is a
--    run of the source and not of a layer of it, since it deletes from the tables of both: its
--    row is of Bronze, where the rows of a source arrive, and the lease of its row is that of
--    the regular sequence of the source there. It takes those of every other sequence of the
--    source, and of the compaction of each table that it deletes from, besides.
--  - `expire` is no action of an operator: whoever schedules the source runs it, as a vacuum is
--    run (V15). It is of the source and of the layer whose quarantine it is of.
--
-- No key that an erasure is given, and no value of a row that either deletes, is written in
-- this schema: how many, in which tables, by which commits and when.

ALTER TABLE control.ingestion_run
    DROP CONSTRAINT ingestion_run_run_kind_check,
    ADD CONSTRAINT ingestion_run_run_kind_check
        CHECK (run_kind IN
            ('regular', 'abandon', 'reset', 'reprocess', 'backfill', 'reconcile', 'compact',
             'vacuum', 'erase', 'expire')),
    DROP CONSTRAINT asked_for_iff_an_operator_action,
    ADD CONSTRAINT asked_for_iff_an_operator_action
        CHECK ((run_kind IN ('regular', 'reconcile', 'compact', 'vacuum', 'expire'))
               = (reason IS NULL)),
    ADD CONSTRAINT erase_and_expire_take_no_batch
        CHECK (run_kind NOT IN ('erase', 'expire') OR batch_seq IS NULL),
    ADD CONSTRAINT erase_of_a_source_by_its_row_of_bronze
        CHECK (run_kind <> 'erase' OR layer = 'bronze'),
    -- For what names a run with its kind (control.deletion).
    ADD CONSTRAINT ingestion_run_of_its_kind UNIQUE (run_id, run_kind);

-- What an erasure is of, said when it starts and never changed, whether it gets its leases or
-- is skipped because another run holds one of them:
--
--  - erasure_keys: how many keys it was given. The keys themselves are in the file that the
--    operator gave the command, and nowhere else;
--  - erasure_keeps_rejected_ms: for how long the source kept a record that it rejected when the
--    erasure ran (`quarantine.retention`), in milliseconds. The records that Bronze rejected
--    are text that was not read as a row, which no erasure looks into by key: they go by their
--    age, with the expiry of the quarantine, and this says by when.
ALTER TABLE control.ingestion_run
    ADD COLUMN erasure_keys              bigint CHECK (erasure_keys >= 1),
    ADD COLUMN erasure_keeps_rejected_ms bigint CHECK (erasure_keeps_rejected_ms >= 1),
    ADD CONSTRAINT erase_says_its_keys_and_what_its_source_keeps CHECK (
        (run_kind = 'erase') = (erasure_keys IS NOT NULL)
        AND (run_kind = 'erase') = (erasure_keeps_rejected_ms IS NOT NULL)
    );

-- What an expiry is of, said when it starts and never changed, as V15 has it of a vacuum:
--
--  - expire_table: the quarantine, by the name that its source gives it, relative to the lake;
--  - expire_lease_key: the lease that it runs under, which is that of the compaction of the
--    table (`compaction:<table>`, V13): one run of the kinds that take it has a table at a time.
ALTER TABLE control.ingestion_run
    ADD COLUMN expire_table     text CHECK (expire_table ~ '\S'),
    ADD COLUMN expire_lease_key text CHECK (expire_lease_key ~ '^compaction:.*\S'),
    ADD CONSTRAINT expire_says_its_table_and_its_lease CHECK (
        (run_kind = 'expire') = (expire_table IS NOT NULL)
        AND (run_kind = 'expire') = (expire_lease_key IS NOT NULL)
    );

-- A table that a run deletes rows from, as it stood when the run looked at it to do so: written
-- once, under the leases of the run, before it deletes anything there. An erasure has one row
-- for each table that it deletes from, and an expiry has one.
--
--  - table_name, lease_key: the table, by the name that its source gives it, and the lease of
--    its compaction, which the run holds: as V13 and V15 say a table;
--  - from_version: the version that the table had. Every commit of the run in it is after that
--    one, and it is where the commits of a run that ended without saying what it did there are
--    looked for from (control.deletion_result);
--  - keeps_files_ms, keeps_log_ms: for how long the table then kept a file that it has no
--    longer, and its log, in milliseconds. A row that is deleted is in the files that the table
--    had until a vacuum that comes after the first, and the least and greatest values of its
--    file are in the log of the table until one that comes after the second: by these, whoever
--    asks is told by when;
--  - deletion_vectors: whether the table deleted rows by vectors, which leave a row in its file
--    until the file is written again: the run then has a commit more to make there, a purge;
--  - rejected_before: for an expiry, the moment before which a record was rejected for it to be
--    deleted, by the clock of this database. None, for an erasure, which deletes by key.
CREATE TABLE control.deletion (
    run_id           uuid        NOT NULL,
    run_kind         text        NOT NULL CHECK (run_kind IN ('erase', 'expire')),
    table_name       text        NOT NULL CHECK (table_name ~ '\S'),
    lease_key        text        NOT NULL CHECK (lease_key ~ '^compaction:.*\S'),
    from_version     bigint      NOT NULL CHECK (from_version >= 0),
    keeps_files_ms   bigint      NOT NULL CHECK (keeps_files_ms >= 0),
    keeps_log_ms     bigint      NOT NULL CHECK (keeps_log_ms >= 0),
    deletion_vectors boolean     NOT NULL,
    rejected_before  timestamptz,
    looked_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, lease_key),
    -- For what says the commits of a run in a table with the version that they are after.
    CONSTRAINT deletion_from_one_version UNIQUE (run_id, lease_key, from_version),
    CONSTRAINT deletion_by_a_run_of_its_kind
        FOREIGN KEY (run_id, run_kind) REFERENCES control.ingestion_run (run_id, run_kind),
    CONSTRAINT expiry_says_before_when_and_erasure_does_not
        CHECK ((run_kind = 'expire') = (rejected_before IS NOT NULL))
);

-- Written by a run that is running, and by no other: one that ended looks at nothing. And an
-- expiry is of one table, which is the one that it said when it started.
CREATE FUNCTION control.refuse_a_deletion_that_no_run_makes() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM control.ingestion_run run
         WHERE run.run_id = NEW.run_id
           AND run.status = 'RUNNING'
           AND (run.run_kind <> 'expire' OR run.expire_lease_key = NEW.lease_key)) THEN
        RAISE EXCEPTION 'the run % is not running, or is an expiry of another table than %: it deletes nothing from it', NEW.run_id, NEW.lease_key
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

-- Nobody calls it: it runs as the trigger of the table, whoever writes to it.
REVOKE ALL ON FUNCTION control.refuse_a_deletion_that_no_run_makes() FROM PUBLIC;

CREATE TRIGGER deletion_by_a_run_that_is_running
    BEFORE INSERT ON control.deletion
    FOR EACH ROW EXECUTE FUNCTION control.refuse_a_deletion_that_no_run_makes();

-- What a run that deletes rows did in a table that it looked at: the commits that it made
-- there, written once.
--
--  - delete_version, rows_deleted, deleted_at: the commit that deleted the rows, how many it
--    says that it deleted, and when it says that it was made, by the clock of its writer. None
--    of the three: the run made no such commit there;
--  - purge_version, purged_at: the commit that wrote again the files in which a deletion vector
--    hid a row, without it, and when it says that it was made. None: the run made none, and in
--    a table that deletes by vectors a row that it deleted is then in its file still, which no
--    vacuum takes, until a run that comes after purges the table.
--
-- It is said by one of two:
--
--  - by the run itself, while it runs, in the transaction of its end (found_by_run is none): a
--    run that ends well says it of every table that it looked at, and one that fails says it of
--    those where it knows what it committed;
--  - of a run that ended without saying it, by a run that deletes from the table after it
--    (found_by_run). A run that dies says nothing, and the run that takes a lease of it over
--    marks it ABANDONED; one that fails may have committed in a table before what failed it,
--    and not know. What ended stays as it ended (V1), while its commits may be in the table,
--    saying its run. So the next run that deletes from the table, under the lease of the
--    compaction of the table and with its epoch announced, after which no commit of an earlier
--    one can come, looks in the log of the table for the commits of each such run, from the
--    version that it looked from, and writes here what it finds:
--     - looked_from_version: the first version of the log that whoever looked read. A commit of
--       the run is after the version that the run looked at its table from, so the look is
--       whole where it starts at the version after that one, and no commit found then says
--       that the run had committed nothing there. A log keeps its commits for a time: where
--       the look starts later, the commits before it are gone, and whether the run committed
--       in them is not known, and will not be.
--
-- Until a run deletes from the table again, a run that ended so has no row here for it: what a
-- run did in a table is what its row here says, and with no row it is not known yet.
CREATE TABLE control.deletion_result (
    run_id              uuid        NOT NULL,
    lease_key           text        NOT NULL,
    from_version        bigint      NOT NULL,
    delete_version      bigint,
    rows_deleted        bigint      CHECK (rows_deleted >= 0),
    deleted_at          timestamptz,
    purge_version       bigint,
    purged_at           timestamptz,
    found_by_run        uuid,
    looked_from_version bigint,
    recorded_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, lease_key),
    CONSTRAINT result_of_a_deletion
        FOREIGN KEY (run_id, lease_key, from_version)
        REFERENCES control.deletion (run_id, lease_key, from_version),
    -- The run that looked deletes from the same table, as the table itself holds it, and not
    -- only the statement that writes the row.
    CONSTRAINT found_by_a_run_that_deletes_from_the_table
        FOREIGN KEY (found_by_run, lease_key) REFERENCES control.deletion (run_id, lease_key),
    CONSTRAINT found_by_another_run CHECK (found_by_run <> run_id),
    CONSTRAINT looked_from_a_version_by_whoever_found_it CHECK (
        (found_by_run IS NULL) = (looked_from_version IS NULL)
    ),
    CONSTRAINT looked_from_after_what_the_run_looked_from
        CHECK (looked_from_version > from_version),
    CONSTRAINT delete_said_whole_or_not_at_all CHECK (
        (delete_version IS NULL) = (rows_deleted IS NULL)
        AND (delete_version IS NULL) = (deleted_at IS NULL)
    ),
    CONSTRAINT purge_said_whole_or_not_at_all CHECK (
        (purge_version IS NULL) = (purged_at IS NULL)
    ),
    -- The commits of a run are after the version that it looked at its table from, and it
    -- purges what it has deleted.
    CONSTRAINT commits_after_what_the_run_looked_from CHECK (
        delete_version > from_version AND purge_version > from_version
    ),
    CONSTRAINT purge_after_the_delete CHECK (purge_version > delete_version),
    -- A commit that was found is one of the log that was read.
    CONSTRAINT found_in_what_was_read CHECK (
        delete_version >= looked_from_version AND purge_version >= looked_from_version
    )
);

-- Said by a run that is running, of itself; or found by one that is running, of a run that was
-- abandoned or failed. A run that ended does not change (V1), so what is true of the one that
-- it is found of stays true.
CREATE FUNCTION control.refuse_a_result_that_no_run_says() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM control.ingestion_run run
         WHERE run.run_id = coalesce(NEW.found_by_run, NEW.run_id)
           AND run.status = 'RUNNING') THEN
        RAISE EXCEPTION 'the run % is not running: it says nothing of what was deleted from %', coalesce(NEW.found_by_run, NEW.run_id), NEW.lease_key
            USING ERRCODE = 'check_violation';
    END IF;
    IF NEW.found_by_run IS NOT NULL AND NOT EXISTS (
        SELECT FROM control.ingestion_run run
         WHERE run.run_id = NEW.run_id
           AND run.status IN ('ABANDONED', 'FAILED')) THEN
        RAISE EXCEPTION 'the run % was neither abandoned nor failed: what it did in % is its own to say', NEW.run_id, NEW.lease_key
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

REVOKE ALL ON FUNCTION control.refuse_a_result_that_no_run_says() FROM PUBLIC;

CREATE TRIGGER deletion_result_by_a_run_that_may_say_it
    BEFORE INSERT ON control.deletion_result
    FOR EACH ROW EXECUTE FUNCTION control.refuse_a_result_that_no_run_says();

-- A run that deletes rows and ends well says what it did in every table that it looked at: its
-- results are written before its end, in the transaction of it.
CREATE FUNCTION control.refuse_an_end_that_says_not_what_was_deleted() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (
        SELECT FROM control.deletion deletion
         WHERE deletion.run_id = NEW.run_id
           AND NOT EXISTS (
               SELECT FROM control.deletion_result result
                WHERE result.run_id = deletion.run_id
                  AND result.lease_key = deletion.lease_key)) THEN
        RAISE EXCEPTION 'the run % looked at a table to delete from it and does not say what it did there: it does not end well', NEW.run_id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

REVOKE ALL ON FUNCTION control.refuse_an_end_that_says_not_what_was_deleted() FROM PUBLIC;

CREATE TRIGGER ingestion_run_that_deleted_says_what
    BEFORE UPDATE OF status ON control.ingestion_run
    FOR EACH ROW
    WHEN (NEW.status = 'SUCCEEDED' AND NEW.run_kind IN ('erase', 'expire'))
    EXECUTE FUNCTION control.refuse_an_end_that_says_not_what_was_deleted();

-- The runs that deleted from a table, which is what the next one asks for to find those that
-- ended without saying what they did there.
CREATE INDEX deletion_by_table ON control.deletion (lease_key);

UPDATE control.schema_version SET version = 16;

-- The engine writes a run of either kind as it writes every other, with what it is of in the
-- INSERT that it has (V1), and has no UPDATE of it: what a run is does not change. It adds the
-- tables that a run looks at and what was done in each, and reads them. It neither changes nor
-- deletes one: each is written once.
GRANT SELECT, INSERT ON control.deletion TO ingest_control;
GRANT SELECT, INSERT ON control.deletion_result TO ingest_control;
