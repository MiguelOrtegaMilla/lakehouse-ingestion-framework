-- A reconciliation of the deletes of a source: a run of a kind of its own (ADR-0028 §8).
--
-- `reconcile-deletes` reads the keys that a source has and marks deleted the rows of the source
-- in Silver whose keys it does not have. It is a run of the kind `reconcile`, which plans one
-- batch of that kind on the regular sequence of the source in Silver, under its lease, so that
-- no range of the source is merged beside it.
--
-- It is no action of an operator: whoever schedules the source runs it at the pace that its
-- deletes need (ADR-0009), as a regular run is run. So it says neither who asked for it nor why,
-- which until now every kind but the regular one did (V5).
--
-- It is of Silver alone: Bronze takes no row away and marks none.

ALTER TABLE control.ingestion_run
    DROP CONSTRAINT ingestion_run_run_kind_check,
    ADD CONSTRAINT ingestion_run_run_kind_check
        CHECK (run_kind IN ('regular', 'abandon', 'reset', 'reprocess', 'backfill', 'reconcile')),
    DROP CONSTRAINT asked_for_iff_an_operator_action,
    ADD CONSTRAINT asked_for_iff_an_operator_action
        CHECK ((run_kind IN ('regular', 'reconcile')) = (reason IS NULL)),
    ADD CONSTRAINT run_that_reconciles_is_of_silver
        CHECK (run_kind <> 'reconcile' OR layer = 'silver');

-- Its batch is of the regular sequence, as its run is (V7: a run of any kind but `backfill` acts
-- on the regular sequence, which is where this one does).
ALTER TABLE control.ingestion_batch
    DROP CONSTRAINT ingestion_batch_run_kind_check,
    ADD CONSTRAINT ingestion_batch_run_kind_check
        CHECK (run_kind IN ('regular', 'reprocess', 'backfill', 'reconcile')),
    DROP CONSTRAINT batch_of_a_sequence_of_its_kind,
    ADD CONSTRAINT batch_of_a_sequence_of_its_kind CHECK (
        CASE
            WHEN txn_app_id = source_id || '/' || layer
                THEN run_kind IN ('regular', 'reprocess', 'reconcile')
            WHEN starts_with(txn_app_id, source_id || '/' || layer || '/backfill/')
                 AND substr(txn_app_id, char_length(source_id || '/' || layer || '/backfill/') + 1)
                     ~ '^[a-z0-9][a-z0-9._-]{0,62}$'
                THEN run_kind = 'backfill'
            ELSE false
        END
    ),
    ADD CONSTRAINT batch_that_reconciles_is_of_silver
        CHECK (run_kind <> 'reconcile' OR layer = 'silver');

-- What the source said the time was before the keys of a reconciliation were read: what the
-- batch marked is true of the source at that moment, less the safety margin of its load. The
-- commit of the batch in its table of Silver says it too (`source_clock`, in its userMetadata),
-- atomic with the marks; the log of a table is cleaned, and this is what is asked afterwards.
--
-- It is written with the commit of the batch, by the run that read the keys. A run that finds
-- the batch written, and commits it with nothing read, takes it from the commit of the table,
-- and leaves nothing here where the log no longer keeps that commit.
ALTER TABLE control.ingestion_batch
    ADD COLUMN source_clock timestamptz,
    ADD CONSTRAINT source_clock_of_a_reconciliation_that_is_committed
        CHECK (source_clock IS NULL OR (run_kind = 'reconcile' AND status = 'COMMITTED'));

UPDATE control.schema_version SET version = 10;

-- The engine writes a run and a batch of the kind as it writes those of every other, and the
-- clock of the source with the commit of the batch, as it writes what the batch wrote.
GRANT UPDATE (source_clock) ON control.ingestion_batch TO ingest_control;
