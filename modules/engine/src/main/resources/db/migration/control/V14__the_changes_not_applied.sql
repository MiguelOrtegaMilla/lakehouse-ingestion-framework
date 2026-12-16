-- The changes that the MERGE of a range of Silver did not apply, and how many of them came late
-- (ADR-0032 §6, as built in P12.0; discovery §17, P12.0).
--
-- Until P12.0 a change that was given to the MERGE and not applied had come late: the row of its
-- key was after it. One count said both, rows_late (V11). From P12.0 on, a change whose values
-- are those of its row is given and not applied either, so that there are two counts:
--
--  - rows_not_applied: what the MERGE was given, less what it added and changed, as its commit
--    says it;
--  - rows_late: of those, the ones that were not after the row of their key, as V11 has it. The
--    run counts them before the MERGE, in a read of its own, and the commit of the MERGE says
--    them: a run that commits a batch whose rows another wrote has them of that commit. None is
--    there where no such count was made, or where it is not known to be of the table that the
--    MERGE read.
--
-- The rest of rows_not_applied had the values of their rows already: observability.runs says it
-- (observability V5), and it is not kept twice. With them, of a range of Silver:
-- read = rejected + written + superseded + not applied - marked, as V11 has it of rows_late.

ALTER TABLE control.ingestion_run
    ADD COLUMN rows_not_applied bigint CHECK (rows_not_applied >= 0);

-- A run that ended before this version applied every change that did not come late: what it did
-- not apply is what it says came late, and not a guess. What ended does not change, and that
-- rule is lifted for this one statement, by the owner of the table, inside the transaction of
-- the migration, as V3 did.
ALTER TABLE control.ingestion_run DISABLE TRIGGER ingestion_run_ended_stays;
UPDATE control.ingestion_run
   SET rows_not_applied = rows_late
 WHERE rows_late IS NOT NULL;
ALTER TABLE control.ingestion_run ENABLE TRIGGER ingestion_run_ended_stays;

-- The changes that came late are said beside all that were not applied, and never alone. The
-- version before this one said in rows_late every change that was not applied: a run of it that
-- ended after this was applied would say as late those that had the values of their row. The
-- schemas are migrated with every run stopped (ADR-0003), and one that is not has its end
-- refused: its batch stays planned, and the next run of the source commits it.
ALTER TABLE control.ingestion_run
    ADD CONSTRAINT not_applied_is_of_silver
        CHECK (rows_not_applied IS NULL OR layer = 'silver'),
    ADD CONSTRAINT late_are_of_those_not_applied
        CHECK (rows_late IS NULL
            OR (rows_not_applied IS NOT NULL AND rows_late <= rows_not_applied));

COMMENT ON COLUMN control.ingestion_run.rows_not_applied IS
    'Of a run into Silver: the changes that its MERGE was given and did not apply, because the '
    'row of their key was after them (rows_late) or had their values already. 0 in a rebuild, '
    'which writes every change, and none in a run into any other layer (ADR-0032 §6).';
COMMENT ON COLUMN control.ingestion_run.rows_late IS
    'Of rows_not_applied: the changes that came late, since the row of their key was after them. '
    'None where it is not known (ADR-0032 §6).';

-- The engine writes it as a run ends, with what it counted (V1).
GRANT UPDATE (rows_not_applied) ON control.ingestion_run TO ingest_control;

UPDATE control.schema_version SET version = 14;
