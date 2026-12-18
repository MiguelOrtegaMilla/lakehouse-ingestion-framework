-- A vacuum: a run of a kind of its own, under the lease of the table that it vacuums (ADR-0034).
--
-- `vacuum` deletes the files that a table which a source writes in a layer has no longer, once
-- they are older than the table keeps a file for: the table of the source there, or its
-- quarantine. As a compaction is (V13), it is a run of the source and of the layer, of the kind
-- `vacuum`, which is seen beside the runs of their regular sequence and so is of it, and which
-- plans no batch, commits none and moves no state.
--
-- It is no action of an operator either: whoever schedules the source runs it, and it says
-- neither who asked for it nor why. And it is of no backfill: V7 has every kind but `backfill`
-- and `abandon` act on the regular sequence alone.

ALTER TABLE control.ingestion_run
    DROP CONSTRAINT ingestion_run_run_kind_check,
    ADD CONSTRAINT ingestion_run_run_kind_check
        CHECK (run_kind IN
            ('regular', 'abandon', 'reset', 'reprocess', 'backfill', 'reconcile', 'compact',
             'vacuum')),
    DROP CONSTRAINT asked_for_iff_an_operator_action,
    ADD CONSTRAINT asked_for_iff_an_operator_action
        CHECK ((run_kind IN ('regular', 'reconcile', 'compact', 'vacuum')) = (reason IS NULL)),
    ADD CONSTRAINT vacuum_takes_no_batch
        CHECK (run_kind <> 'vacuum' OR batch_seq IS NULL);

-- What a vacuum is of, said when it starts and never changed, whether it gets its lease or is
-- skipped because another run holds it:
--
--  - vacuum_table: the table, by the name that its source gives it, relative to the lake, as
--    compaction_table has that of a compaction (V13);
--  - vacuum_lease_key: the lease that it runs under, which is that of the compaction of the
--    table (`compaction:<table>`, V13) and no other of its own: one run of the two kinds has a
--    table at a time, whichever of its sources asked for it, and the epoch of that one lease is
--    what the commits of both are held to. It is the `lease_key` of its row of
--    control.source_lease.
--
-- They are columns of their own, and not those of a compaction: every rule of V13 that asks
-- whether a run says a table to compact goes on asking whether it is a compaction.
ALTER TABLE control.ingestion_run
    ADD COLUMN vacuum_table     text CHECK (vacuum_table ~ '\S'),
    ADD COLUMN vacuum_lease_key text CHECK (vacuum_lease_key ~ '^compaction:.*\S'),
    ADD CONSTRAINT vacuum_says_its_table_and_its_lease CHECK (
        (run_kind = 'vacuum') = (vacuum_table IS NOT NULL)
        AND (run_kind = 'vacuum') = (vacuum_lease_key IS NOT NULL)
    ),
    -- For what names a vacuum with the table that it is of (control.vacuum_found), as V13 has
    -- a compaction named with its own.
    ADD CONSTRAINT ingestion_run_of_its_vacuum UNIQUE (run_id, vacuum_lease_key);

-- What a vacuum did, as a document:
--
--  - retention_ms: for how long its table keeps a file that it has no longer, in milliseconds,
--    which is what the vacuum went by: it is given no other;
--  - horizon_ms: the moment from which its table kept its files when the vacuum looked for the
--    runs in flight that write it, in milliseconds since 1970, by the clock of this database,
--    which says when each of them started. Said by the run itself, and not of one whose
--    commits another found: a commit does not say it;
--  - start: what the commit of its start says, where it made one: the version of the table
--    that it made, and the files that the vacuum was to delete, with their bytes;
--  - end: what the commit of its end says, where it made one: the version, the files that it
--    deleted, the directories that it went through, and whether it says that the vacuum
--    completed. A vacuum that is denied the delete of a file completes all the same: that it
--    left files is said by its two counts, and by nothing else.
--
-- A commit of the start with none of the end is of a vacuum that died or failed between the
-- two: how many of the files that it was to delete it deleted is not known. The next vacuum of
-- the table deletes those that are left.
--
-- It is said in two places, and is one document in both: by the run, with its end (vacuumed,
-- below), and of a vacuum that ended with no end said, by the one that looked for its commits
-- in the log of the table (control.vacuum_found).
--
-- Each rule asks what a value is by its type, and looks inside it only once it is what it is to
-- be, as those of V13 do.
CREATE FUNCTION control.is_what_a_vacuum_did(document jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN jsonb_typeof(document) = 'object' THEN
               NOT EXISTS (
                   SELECT FROM jsonb_object_keys(document) AS said
                    WHERE said NOT IN ('retention_ms', 'horizon_ms', 'start', 'end'))
               AND control.is_a_count(document -> 'retention_ms', 0)
               AND (NOT document ? 'horizon_ms'
                    OR control.is_a_count(document -> 'horizon_ms', 0))
               AND (NOT document ? 'start'
                    OR CASE WHEN jsonb_typeof(document -> 'start') = 'object' THEN
                           NOT EXISTS (
                               SELECT FROM jsonb_object_keys(document -> 'start') AS said
                                WHERE said NOT IN ('version', 'files_to_delete',
                                                   'bytes_to_delete'))
                           AND control.is_a_count(document #> '{start,version}', 0)
                           AND control.is_a_count(document #> '{start,files_to_delete}', 0)
                           AND control.is_a_count(document #> '{start,bytes_to_delete}', 0)
                       ELSE false END)
               -- The commit of an end is of a vacuum that started, and comes after that of
               -- its start.
               AND (NOT document ? 'end'
                    OR CASE WHEN jsonb_typeof(document -> 'end') = 'object'
                                 AND control.is_a_count(document #> '{start,version}', 0) THEN
                           NOT EXISTS (
                               SELECT FROM jsonb_object_keys(document -> 'end') AS said
                                WHERE said NOT IN ('version', 'files_deleted', 'directories',
                                                   'completed'))
                           AND control.is_a_count(document #> '{end,version}', 0)
                           AND control.is_a_count(document #> '{end,files_deleted}', 0)
                           AND control.is_a_count(document #> '{end,directories}', 0)
                           AND coalesce(
                                   jsonb_typeof(document #> '{end,completed}') = 'boolean', false)
                           AND CASE WHEN control.is_a_count(document #> '{end,version}', 0)
                                    THEN document #> '{end,version}' > document #> '{start,version}'
                                    ELSE false END
                       ELSE false END)
           ELSE false END
$$;

-- It is asked by the rules of the tables that hold such a document, as whoever writes them.
REVOKE ALL ON FUNCTION control.is_what_a_vacuum_did(jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION control.is_what_a_vacuum_did(jsonb) TO ingest_control;

-- What a vacuum did, written with its end, as every count of a run is. Of a vacuum that got as
-- far as its table, and ended by itself: one whose table is not there yet says none, and
-- neither does one that was skipped or abandoned. And it says by what horizon, which it knows.
ALTER TABLE control.ingestion_run
    ADD COLUMN vacuumed jsonb
        CHECK (vacuumed IS NULL OR control.is_what_a_vacuum_did(vacuumed)),
    ADD CONSTRAINT vacuumed_by_a_vacuum_that_ended
        CHECK (vacuumed IS NULL OR (run_kind = 'vacuum' AND status IN ('SUCCEEDED', 'FAILED'))),
    ADD CONSTRAINT vacuumed_says_its_horizon
        CHECK (vacuumed IS NULL OR vacuumed ? 'horizon_ms');

-- The version that the table of a vacuum had when the run looked at it to vacuum it, written
-- once, under its lease, before it deletes anything: both commits of the run are after it. It
-- is where the commits of a run that ended with no end said are looked for from
-- (control.vacuum_found), as V13 has it of a compaction. None, for a run that did not get as
-- far as vacuuming its table, or whose table is not there yet: it committed nothing.
ALTER TABLE control.ingestion_run
    ADD COLUMN vacuum_from_version bigint CHECK (vacuum_from_version >= 0),
    ADD CONSTRAINT looked_at_its_table_as_a_vacuum_that_ran CHECK (
        vacuum_from_version IS NULL OR (run_kind = 'vacuum' AND status <> 'SKIPPED_LOCKED')
    ),
    -- A run that says the commit of its start looked at its table first, and that commit is
    -- after it. A version that is no number is the other rule's to refuse.
    ADD CONSTRAINT commits_of_a_vacuum_after_what_it_looked_from CHECK (
        NOT coalesce(jsonb_typeof(vacuumed -> 'start') = 'object', false)
        OR (vacuum_from_version IS NOT NULL
            AND (jsonb_typeof(vacuumed #> '{start,version}') IS DISTINCT FROM 'number'
                 OR vacuumed #> '{start,version}' > to_jsonb(vacuum_from_version)))
    ),
    -- A vacuum makes its two commits whether it has anything to delete or not: one that looked
    -- at its table and ended well says the commit of its end, and that it completed.
    ADD CONSTRAINT vacuum_that_ended_well_says_its_end CHECK (
        NOT (run_kind = 'vacuum' AND status = 'SUCCEEDED' AND vacuum_from_version IS NOT NULL)
        OR coalesce(vacuumed #> '{end,completed}' = 'true'::jsonb, false)
    );

-- The run in flight that a vacuum deleted nothing for (ADR-0034). A vacuum deletes the files
-- that no commit of its table names once they are older than the table keeps a file for, and
-- those of a write that has taken longer than that are such files until it commits. So a vacuum
-- that finds a run which writes its table holding its lease since before that horizon deletes
-- nothing, fails, and says here which run it was: written with its end, by a vacuum that had
-- not looked at its table to vacuum it, and so made no commit.
ALTER TABLE control.ingestion_run
    ADD COLUMN kept_for_run uuid REFERENCES control.ingestion_run,
    ADD CONSTRAINT kept_for_a_run_by_a_vacuum_that_deleted_nothing CHECK (
        kept_for_run IS NULL
        OR (run_kind = 'vacuum' AND status = 'FAILED' AND kept_for_run <> run_id
            AND vacuumed IS NOT NULL AND NOT vacuumed ? 'start'
            AND vacuum_from_version IS NULL)
    );

-- What was found of a vacuum that ended with no end said. A run that dies says nothing, and the
-- run that takes its lease over marks it ABANDONED; one that fails says by what horizon it went
-- and no commit, while its VACUUM may have made the commit of its start, deleted files, and
-- that of its end too, before what failed it. What ended stays as it ended (V1), so neither row
-- says what the run deleted, while its commits may be in the table, saying its run. So a vacuum
-- of the table that comes after, under the lease of the table and with its epoch announced,
-- after which no commit of an earlier one can come, looks in the log of the table for the
-- commits of each that was abandoned, or failed, having looked at the table, from the version
-- that it looked from, and writes here what it finds, once:
--
--  - run_id: the vacuum that ended with no end said;
--  - found_by_run: the vacuum that looked for its commits;
--  - vacuumed: what its commits say, as the run itself would have said it with its end, but
--    for the horizon, which no commit says: the commit of its start, and that of its end where
--    it made one. None: the log that was read has no commit of it;
--  - looked_from_version: the first version of the log of the table that whoever looked read.
--    A commit of the run is after the version that the run looked at its table from
--    (vacuum_from_version), so the look is whole where it starts at the version after that one,
--    and no commit found then says that the run had committed nothing, and so deleted nothing.
--    A log keeps its commits for a time, and lets them go at a checkpoint: where the look
--    starts later, the commits before it are gone, and whether the run committed in them is not
--    known, and will not be.
--
-- Until a vacuum of the table runs again, such a vacuum has no row here: what a vacuum did is
-- what its row says, or, where its row says no end, what its row here says.
CREATE TABLE control.vacuum_found (
    run_id       uuid        PRIMARY KEY REFERENCES control.ingestion_run,
    found_by_run uuid        NOT NULL REFERENCES control.ingestion_run,
    found_at     timestamptz NOT NULL DEFAULT now(),
    vacuumed     jsonb
        CHECK (vacuumed IS NULL OR (
               control.is_what_a_vacuum_did(vacuumed)
               AND coalesce(jsonb_typeof(vacuumed -> 'start') = 'object', false)
               AND NOT vacuumed ? 'horizon_ms')),
    looked_from_version bigint NOT NULL CHECK (looked_from_version >= 0),
    -- The table that both vacuum, by the lease that they do it under: the run that ended with
    -- no end said and the one that looked are vacuums of one table, as the table itself holds
    -- them, and not only the statement that writes the row.
    vacuum_lease_key text NOT NULL,
    CHECK (found_by_run <> run_id),
    CONSTRAINT found_of_a_vacuum_of_the_table
        FOREIGN KEY (run_id, vacuum_lease_key)
        REFERENCES control.ingestion_run (run_id, vacuum_lease_key),
    CONSTRAINT found_by_a_vacuum_of_the_table
        FOREIGN KEY (found_by_run, vacuum_lease_key)
        REFERENCES control.ingestion_run (run_id, vacuum_lease_key),
    -- A commit that was found is one of the log that was read.
    CONSTRAINT vacuum_found_in_what_was_read CHECK (
        vacuumed IS NULL OR vacuumed #> '{start,version}' >= to_jsonb(looked_from_version)
    )
);

-- Of a vacuum that ended with no end said, having looked at its table, and of no other run: one
-- that runs has not ended, one that ended well said both its commits, and one that did not get
-- as far as vacuuming its table committed nothing. A run that ended does not change (V1), so
-- what is true of it when the row is written stays true.
CREATE FUNCTION control.refuse_what_is_found_of_no_such_vacuum() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM control.ingestion_run run
         WHERE run.run_id = NEW.run_id
           AND run.run_kind = 'vacuum'
           AND run.status IN ('ABANDONED', 'FAILED')
           AND run.vacuum_from_version IS NOT NULL
           AND (run.vacuumed -> 'end') IS NULL) THEN
        RAISE EXCEPTION 'the run % is no vacuum that ended with no end said, having looked at its table: nothing is found of it', NEW.run_id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

-- Nobody calls it: it runs as the trigger of the table, whoever writes to it.
REVOKE ALL ON FUNCTION control.refuse_what_is_found_of_no_such_vacuum() FROM PUBLIC;

CREATE TRIGGER vacuum_found_of_one_that_said_no_end
    BEFORE INSERT ON control.vacuum_found
    FOR EACH ROW EXECUTE FUNCTION control.refuse_what_is_found_of_no_such_vacuum();

-- The version that a vacuum looked at its table from is written once, whoever asks, as V13 has
-- that of a compaction: one that moved forward would leave a commit behind it. A run that is
-- told the same again keeps it.
CREATE FUNCTION control.refuse_change_of_where_a_vacuum_looked_from() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the run % looked at its table from version %, which is written once', OLD.run_id, OLD.vacuum_from_version
        USING ERRCODE = 'check_violation';
END;
$$;

REVOKE ALL ON FUNCTION control.refuse_change_of_where_a_vacuum_looked_from() FROM PUBLIC;

CREATE TRIGGER ingestion_run_vacuum_looked_from_once
    BEFORE UPDATE OF vacuum_from_version ON control.ingestion_run
    FOR EACH ROW
    WHEN (OLD.vacuum_from_version IS NOT NULL
          AND NEW.vacuum_from_version IS DISTINCT FROM OLD.vacuum_from_version)
    EXECUTE FUNCTION control.refuse_change_of_where_a_vacuum_looked_from();

-- The vacuums of a table that ended with no end said, having looked at it: what the next one
-- asks for.
CREATE INDEX ingestion_run_vacuums_with_no_end_said
    ON control.ingestion_run (vacuum_lease_key)
    WHERE status IN ('ABANDONED', 'FAILED') AND vacuum_from_version IS NOT NULL
          AND (vacuumed -> 'end') IS NULL;

UPDATE control.schema_version SET version = 15;

-- The engine writes a run of the kind as it writes every other, with its table and its lease in
-- the INSERT that it has (V1), and has no UPDATE of either: what a run is does not change. It
-- writes the version that the run looked at its table from while it runs, and what the vacuum
-- did, and the run that it deleted nothing for, with the end of the run, as it writes its
-- counts.
GRANT UPDATE (vacuumed, vacuum_from_version, kept_for_run) ON control.ingestion_run TO ingest_control;

-- It adds what it found of a vacuum that ended with no end said, and reads it. It neither
-- changes nor deletes one: what was found in the log of a table is written once.
GRANT SELECT, INSERT ON control.vacuum_found TO ingest_control;
