-- The commits that changed the table of a batch for it, and not its rows (discovery §17, P11.4).
--
-- A batch whose rows need its table changed first changes it in commits of their own, before the
-- commit of its rows: change data turned on, for a source that a layer follows by the versions
-- of its table; type widening turned on, for rows that widen a column; every row written again
-- under another partitioning, for a batch that writes its table whole. Each commit says the run
-- and the batch that it was made for, and what it changed, and holds no transaction: the commit
-- of the rows of the batch alone does.
--
--  - planned_at_version: the version that the table of the batch had when its plan was written,
--    read just before it by the run that planned it; none where there was no table yet. Every
--    commit that a write of the batch makes comes after its plan, and so after that version.
--    Written with the plan, and never changed, as the plan is not.
--  - table_changes: those commits, as the run that commits the batch finds them in the log of
--    its table, after the version that the table had when the batch was planned, or from the
--    first commit of the log where it had none, to the commit of its own rows: each with the
--    table, by the name that the outputs of the batch give it, the version that it made and
--    what it changed, in the order of the log. Those that a run of the batch made and died after
--    are among them, as a run that finishes the batch finds them. Of a batch that is committed
--    and had any: none where it changed nothing of its table, or the log no longer keeps them.
--
-- Accepted: a table deleted and made again between the plan of a batch and its write starts its
-- versions again, below the one that the plan has, and the commits that changed it for the batch
-- are not looked for: the batch records none of them, and each still says its run and its batch.
--
-- A batch planned or committed before this version has neither.

ALTER TABLE control.ingestion_batch
    ADD COLUMN planned_at_version bigint CHECK (planned_at_version >= 0);

ALTER TABLE control.ingestion_batch
    ADD COLUMN table_changes jsonb
        CHECK (jsonb_typeof(table_changes) = 'array'
               AND jsonb_array_length(table_changes) > 0
               AND NOT jsonb_path_exists(table_changes, '$[*] ? (@.type() != "object")')
               AND NOT jsonb_path_exists(
                   table_changes,
                   '$[*] ? (!exists(@.table) || !exists(@.version) || !exists(@.change))')
               AND NOT jsonb_path_exists(
                   table_changes,
                   '$[*] ? (@.type() == "object").keyvalue()
                        ? (@.key != "table" && @.key != "version" && @.key != "change")')
               AND NOT jsonb_path_exists(
                   table_changes,
                   '$[*] ? (@.table.type() != "string" || !(@.table like_regex "\\S"))')
               AND NOT jsonb_path_exists(
                   table_changes,
                   '$[*].version ? (@.type() != "number" || @ < 0 || @ != @.floor())')
               AND NOT jsonb_path_exists(
                   table_changes,
                   '$[*].change
                        ? (!(@ == "change_data" || @ == "type_widening" || @ == "partitioning"))')),
    ADD CONSTRAINT table_changes_of_a_batch_that_is_committed
        CHECK (table_changes IS NULL OR status = 'COMMITTED');

-- The engine writes the version with the plan, by the INSERT that it has (V1), and has no UPDATE
-- of it; and the commits with the commit of the batch, as it writes what the batch wrote (V1).
GRANT UPDATE (table_changes) ON control.ingestion_batch TO ingest_control;

UPDATE control.schema_version SET version = 12;
