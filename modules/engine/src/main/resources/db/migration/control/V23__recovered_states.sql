-- What `recover-state` takes of the state of a sequence from the table that it writes
-- (ADR-0037 §9).
--
-- The state of a sequence is in its table: in the commit of its last batch, and saved there
-- before that commit leaves the log. A control plane that was made anew over a lake, or
-- restored from a copy that is earlier than its tables, has tables with batches that it does
-- not know, and every run of such a sequence is refused. `recover-state` is the action of an
-- operator that takes the state from what the table says, under the lease of the sequence
-- (the kind of run `recover`, V22): it says the state in the table as its own, and then
-- writes down here, in one transaction, the state, the floor of the numbers of the batches of
-- the sequence, the files that the rows of the table name, and what it did.

-- What a recovery did, one row for each run that changed something. A run that found the
-- table and the control plane saying one state writes none.
--
--  - run_id, txn_app_id: the run, of the kind `recover`, and the sequence that it is of: the
--    regular one of a source in a layer, or that of a backfill;
--  - table_uri, table_transaction: where the table of the sequence was, and the last batch of
--    the sequence that it had, by its transaction, asked under the lease of the action. Null
--    transaction: the table had no batch of the sequence, or was not there. Later runs of
--    the sequence hold the table to it, until a batch is committed with an output there or
--    a later action sets the state. Where the control plane had a state of the source, the
--    same transaction writes the change to `state_change_log`, as a reset does, and that row
--    is what counts; where it had none, no state was changed, and this row is the first
--    thing that the control plane has of the sequence;
--  - taken_from: where the state that the control plane has from here on was taken from:
--      'saved state' what the table has saved of the sequence under that batch;
--      'commit'      what the commit of that batch says, read in the log of the table;
--      'plan'        the plan of that batch, which this control plane has as planned and the
--                    table has in a commit that its log no longer keeps and that no saved
--                    state names: the operator answers for it (`answered_batch`), and the
--                    batch stays planned, for the next run to roll forward;
--      'given'       an operator gave it, where nothing has the state after that batch: it
--                    is lost;
--      'beginning'   the table has no batch of the sequence, and none of its state: the
--                    sequence is at its beginning.
--    Null: the state of the sequence was not touched, and the floor of its numbers alone was;
--  - state: that state, as a commit says one: `{ "watermark": …, "complete": … }`, with the
--    range and the chunk of a backfill under `backfill`;
--  - batch_floor: the greatest number that the table of the sequence, the quarantine of its
--    source in the layer, and where a batch keeps its rows while it is written have for the
--    sequence, with the batch that a saved state names. The next batch of the sequence is
--    numbered after the greater of this and of the batches that the control plane has: Delta
--    writes nothing under a number that a table has, without a word;
--  - abandoned_batch: the batch of the sequence that this control plane had planned and the
--    table had in a commit of another, which the same transaction gave up;
--  - answered_batch: the planned batch whose commits, in its table or in the quarantine of
--    its source, say nothing of whose they are any more, and which the operator answered
--    for: the run that finds it written takes it by this row;
--  - files_recorded: how many files the transaction recorded as taken, of those that the
--    rows of the table name (`processed_file.recovered_by_run`);
--  - unfinished_backfills: the ids of the backfills of the source that the table has and
--    that are not complete, or not in this control plane, as the action said them.
CREATE TABLE control.state_recovery (
    recovery_id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               uuid        NOT NULL,
    txn_app_id           text        NOT NULL CHECK (txn_app_id ~ '\S'),
    table_uri            text        NOT NULL CHECK (table_uri ~ '\S'),
    table_transaction    bigint      CHECK (table_transaction >= 1),
    taken_from           text
        CHECK (taken_from IN ('saved state', 'commit', 'plan', 'given', 'beginning')),
    state                jsonb,
    batch_floor          bigint      NOT NULL CHECK (batch_floor >= 0),
    abandoned_batch      bigint      CHECK (abandoned_batch >= 1),
    answered_batch       bigint      CHECK (answered_batch >= 1),
    files_recorded       bigint      NOT NULL DEFAULT 0 CHECK (files_recorded >= 0),
    unfinished_backfills jsonb,
    recovered_at         timestamptz NOT NULL DEFAULT now(),  -- the database's clock
    -- By a run of the sequence that it is of.
    FOREIGN KEY (run_id, txn_app_id) REFERENCES control.ingestion_run (run_id, txn_app_id),
    CONSTRAINT state_recovery_state_iff_taken
        CHECK ((taken_from IS NULL) = (state IS NULL)),
    -- A batch that is answered for is the one that the table has, and stays planned.
    CONSTRAINT state_recovery_answers_for_what_the_table_has
        CHECK (answered_batch IS NULL OR answered_batch = table_transaction),
    CONSTRAINT state_recovery_gives_up_or_answers
        CHECK (abandoned_batch IS NULL OR answered_batch IS NULL),
    CONSTRAINT state_recovery_floor_covers_its_table
        CHECK (table_transaction IS NULL OR batch_floor >= table_transaction)
);

-- Written by a `recover` run that is running, and by no other.
CREATE FUNCTION control.refuse_a_recovery_that_no_run_makes() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM control.ingestion_run run
         WHERE run.run_id = NEW.run_id AND run.status = 'RUNNING' AND run.run_kind = 'recover') THEN
        RAISE EXCEPTION 'the run % is not a recover run that is running: it recovers no state', NEW.run_id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

-- Nobody calls it: it runs as the trigger of the table, whoever writes to it.
REVOKE ALL ON FUNCTION control.refuse_a_recovery_that_no_run_makes() FROM PUBLIC;

CREATE TRIGGER state_recovery_by_a_recover_run_that_is_running
    BEFORE INSERT ON control.state_recovery
    FOR EACH ROW
    EXECUTE FUNCTION control.refuse_a_recovery_that_no_run_makes();

-- The floor of a sequence, which every plan of a batch asks for, and its last recovery.
CREATE INDEX state_recovery_by_sequence ON control.state_recovery (txn_app_id, recovery_id);

-- The files that a recovery records as taken are those that the rows of the table name, by
-- their name, their size and their time (ADR-0037 §1): they were taken by batches that this
-- control plane does not have, so they name the run that recorded them in place of a batch.
ALTER TABLE control.processed_file
    ALTER COLUMN batch_seq DROP NOT NULL,
    ADD COLUMN recovered_by_run uuid REFERENCES control.ingestion_run,
    ADD CONSTRAINT processed_file_of_a_batch_or_recovered
        CHECK ((batch_seq IS NULL) = (recovered_by_run IS NOT NULL)),
    ADD CONSTRAINT processed_file_recovered_as_taken
        CHECK (recovered_by_run IS NULL OR status = 'TAKEN');

UPDATE control.schema_version SET version = 23;

-- The engine adds what a recovery did, and reads it. It neither changes nor deletes a row.
GRANT SELECT, INSERT ON control.state_recovery TO ingest_control;
