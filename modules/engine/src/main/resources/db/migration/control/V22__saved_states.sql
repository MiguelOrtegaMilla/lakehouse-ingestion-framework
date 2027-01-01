-- What is saved of the state of a sequence in the table that it writes (ADR-0037 §2).
--
-- The state of a sequence is in the commit of its last batch, which Delta cleans out of the
-- log of its table in time. Before that, it is saved in the table itself, where it lasts as
-- long as the table: by a vacuum of the table and by an erasure, before the checkpoint that
-- each writes; by `save-state`, when an operator asks; by a run that plans nothing, once its
-- last batch is old; and by the run that completes a backfill.
--
-- `save-state` is a run of a kind of its own, `save`, under the lease of the sequence whose
-- state it saves: of the regular sequence of a source in a layer, or of a backfill of it. It
-- plans no batch, commits none and moves no state, and it is no action of an operator: it
-- changes nothing of what a sequence is, and says neither who asked for it nor why.
--
-- `recover-state` is the action of an operator that takes the state of a sequence from what
-- its table says (ADR-0037 §9), under the same lease: a run of the kind `recover`, which says
-- who asked for it and why. Of a backfill too.

ALTER TABLE control.ingestion_run
    DROP CONSTRAINT ingestion_run_run_kind_check,
    ADD CONSTRAINT ingestion_run_run_kind_check
        CHECK (run_kind IN
            ('regular', 'abandon', 'reset', 'reprocess', 'backfill', 'reconcile', 'compact',
             'vacuum', 'erase', 'expire', 'save', 'recover')),
    DROP CONSTRAINT asked_for_iff_an_operator_action,
    ADD CONSTRAINT asked_for_iff_an_operator_action
        CHECK ((run_kind IN ('regular', 'reconcile', 'compact', 'vacuum', 'expire', 'save'))
               = (reason IS NULL)),
    ADD CONSTRAINT save_and_recover_take_no_batch
        CHECK (run_kind NOT IN ('save', 'recover') OR batch_seq IS NULL),
    -- As V7 has it, with the two kinds that act on the sequence of a backfill besides.
    DROP CONSTRAINT run_of_a_sequence_of_its_kind,
    ADD CONSTRAINT run_of_a_sequence_of_its_kind CHECK (
        CASE
            WHEN txn_app_id = source_id || '/' || layer THEN run_kind <> 'backfill'
            WHEN starts_with(txn_app_id, source_id || '/' || layer || '/backfill/')
                 AND substr(txn_app_id, char_length(source_id || '/' || layer || '/backfill/') + 1)
                     ~ '^[a-z0-9][a-z0-9._-]{0,62}$'
                THEN run_kind IN ('backfill', 'abandon', 'save', 'recover')
            ELSE false
        END
    );

-- What a run that saves found of a sequence in a table, each time that it looked: one row for
-- each sequence that has a transaction in the table, under the last batch that the table has
-- of it.
--
--  - run_id: the run that looked: a vacuum or an erasure, for every sequence of the table, of
--    whichever source; a `save` run, a run that planned nothing and the run that completed a
--    backfill, for their own;
--  - table_name: the table, by the name that its source gives it, relative to the lake;
--  - txn_app_id, batch_seq: the sequence, and the last batch of it that the table had, by its
--    transaction. A sequence of a source that this control plane does not have is written as
--    the table names it;
--  - outcome:
--      'saved'      the table has the state of the sequence saved under that batch;
--      'control plane only'
--                   nothing was saved: the commit of the batch is out of the log of the table,
--                   and this control plane has the batch as the last of the sequence. The
--                   state is in this control plane and nowhere else, until the next batch of
--                   the sequence says one in its commit;
--      'lost'       nothing was saved: the commit of the batch is out of the log of the table,
--                   and this control plane does not have the batch as the last of the
--                   sequence. The table has no state of the sequence, and this control plane
--                   has none of that batch either;
--      'unreadable' nothing was saved: what the table has saved of the sequence, or what the
--                   commit of the batch says, is no state that this version reads;
--  - taken_from: for a state that is saved, where it was taken from, as the table says it:
--    the commit of the batch, or an action that set it. Never the control plane: what is
--    saved in a table is what a commit of that table said;
--  - state_control_plane, state_run: whose the state is, as the table says it: those of the
--    commit of the batch, or of the action. Of another control plane, for a sequence of one;
--  - said_at_version: the version of the table that the commit of this run that saved it
--    made. Null for a state that the run found saved already: by an action, or by a run that
--    saved it and ended without writing it here;
--  - commit_version: the version of the commit of the batch, where the run read it in the
--    log. Null where it was out of the log, or was not looked for;
--      'no table'   nothing was saved: the control plane has the last batch of the sequence
--                   as committed to this table, and there is no table there. It is written
--                   once, by the run that was to save the state, and the sequence is not due
--                   again until its next batch;
--  - keeps_log_ms: for how long the table said that it keeps its log, in milliseconds
--    (`delta.logRetentionDuration`), when the run looked: the commit of a batch is in the log
--    for that long at the least, counted from the commit;
--  - written_at: when the table says that the transaction of the batch was written, where it
--    says it.
--
-- No state is written here: the state of a sequence is in its table, and in the row of the
-- sequence in this schema.
CREATE TABLE control.saved_state (
    saved_state_id      bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id              uuid        NOT NULL REFERENCES control.ingestion_run (run_id),
    table_name          text        NOT NULL CHECK (table_name ~ '\S'),
    txn_app_id          text        NOT NULL CHECK (txn_app_id ~ '\S'),
    batch_seq           bigint      NOT NULL CHECK (batch_seq >= 1),
    outcome             text        NOT NULL
        CHECK (outcome IN ('saved', 'control plane only', 'lost', 'unreadable', 'no table')),
    taken_from          text
        CHECK (taken_from IN ('commit', 'reset-state', 'recover-state')),
    state_control_plane uuid,
    state_run           uuid,
    said_at_version     bigint      CHECK (said_at_version >= 0),
    commit_version      bigint      CHECK (commit_version >= 0),
    keeps_log_ms        bigint      CHECK (keeps_log_ms >= 0),
    written_at          timestamptz,
    recorded_at         timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT saved_state_says_whose_exactly_when_saved CHECK (
        (outcome = 'saved') = (taken_from IS NOT NULL)
        AND (outcome = 'saved') = (state_control_plane IS NOT NULL)
        AND (outcome = 'saved') = (state_run IS NOT NULL)
    ),
    CONSTRAINT saved_state_said_only_where_saved
        CHECK (said_at_version IS NULL OR outcome = 'saved'),
    CONSTRAINT saved_state_keeps_a_log_where_there_is_a_table
        CHECK ((outcome = 'no table') = (keeps_log_ms IS NULL))
);

-- Written by a run that is running, and by no other: one that ended looks at nothing.
CREATE FUNCTION control.refuse_a_saved_state_that_no_run_found() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM control.ingestion_run run
         WHERE run.run_id = NEW.run_id AND run.status = 'RUNNING') THEN
        RAISE EXCEPTION 'the run % is not running: it says nothing of what a table has saved', NEW.run_id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$$;

-- Nobody calls it: it runs as the trigger of the table, whoever writes to it.
REVOKE ALL ON FUNCTION control.refuse_a_saved_state_that_no_run_found() FROM PUBLIC;

CREATE TRIGGER saved_state_by_a_run_that_is_running
    BEFORE INSERT ON control.saved_state
    FOR EACH ROW
    EXECUTE FUNCTION control.refuse_a_saved_state_that_no_run_found();

-- What was last said of a batch of a sequence, which is what a run that saves asks for, what
-- lists the sequences that are due to be saved, and what the views show.
CREATE INDEX saved_state_by_batch ON control.saved_state (txn_app_id, batch_seq, saved_state_id);
-- What was last said of the log of a table, for what lists the sequences that are due.
CREATE INDEX saved_state_by_table ON control.saved_state (table_name, saved_state_id);

UPDATE control.schema_version SET version = 22;

-- The engine adds what a run found, and reads it. It neither changes nor deletes a row: each
-- is written once.
GRANT SELECT, INSERT ON control.saved_state TO ingest_control;
