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

UPDATE control.schema_version SET version = 10;

-- The engine writes a run and a batch of the kind as it writes those of every other: nothing is
-- granted that it did not have.
