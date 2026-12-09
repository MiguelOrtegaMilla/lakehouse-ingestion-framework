-- What a run says of its batch beyond what it read, wrote and set apart (ADR-0032 §6, P11.3).
--
-- A run into Silver reads images of Bronze and writes rows of Silver, and the two are not the
-- same count: what is between them is what an audit asks for, and what the batch already makes.
--
--  - rows_superseded: the images that a later image of the same key, in the batch, took the
--    place of. Of the pass of the batch over its images; not known to a run that rolls a batch
--    forward, which makes no pass.
--  - rows_late: the changes that were not after the row that Silver had of their key, which the
--    guard of the MERGE left out (ADR-0028 §4): what the MERGE was given, less what it added and
--    changed. None in a rebuild, which writes every change.
--
-- Both are of a run into Silver, and of none other. With them, of a range of Silver:
-- read = rejected + written + superseded + late - marked, where marked are the rows that the
-- last snapshot of a full load does not have, which the MERGE changes and no image brought.
--
-- And two documents, each of one object:
--
--  - rejected_by_type: the records that the batch of the run set apart, by why (the error types
--    of a quarantine), each a whole number, and a type that has none is not there. Of a run that
--    set records apart and knows why: none where rows_rejected says that it set none apart, and
--    none for a run that rolls a batch forward, whose commits say how many and not why.
--  - nothing_planned: what the plan of the run saw where it planned nothing, so that a run that
--    ended in 0 with no batch says why.
--
-- A run that ended before this version has none of them.

ALTER TABLE control.ingestion_run
    ADD COLUMN rows_superseded  bigint CHECK (rows_superseded >= 0),
    ADD COLUMN rows_late        bigint CHECK (rows_late >= 0),
    ADD COLUMN rejected_by_type jsonb
        CHECK (jsonb_typeof(rejected_by_type) = 'object'
               AND rejected_by_type <> '{}'::jsonb
               AND NOT jsonb_path_exists(
                   rejected_by_type, '$.* ? (@.type() != "number" || @ < 1 || @ != @.floor())')),
    ADD COLUMN nothing_planned  jsonb CHECK (jsonb_typeof(nothing_planned) = 'object'),
    ADD CONSTRAINT superseded_and_late_are_of_silver
        CHECK ((rows_superseded IS NULL AND rows_late IS NULL) OR layer = 'silver'),
    ADD CONSTRAINT rejected_by_type_is_of_records_set_apart
        CHECK (rejected_by_type IS NULL OR coalesce(rows_rejected, 0) > 0),
    ADD CONSTRAINT nothing_planned_is_of_a_run_with_no_batch
        CHECK (nothing_planned IS NULL OR batch_seq IS NULL);

-- The engine writes them as a run ends, with what it counted (V1).
GRANT UPDATE (rows_superseded, rows_late, rejected_by_type, nothing_planned)
    ON control.ingestion_run TO ingest_control;

UPDATE control.schema_version SET version = 11;
