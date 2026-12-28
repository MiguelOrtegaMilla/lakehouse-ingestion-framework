-- A change more that a batch may make of its table before its rows: the table made, with no
-- row (ADR-0037 §4).
--
-- The state of a sequence is said to its table before the quarantine and the rows of a batch,
-- and needs a table to be said to. The first batch of a table that has a row makes it, in a
-- commit of its own that has the columns of its rows and none of them, and says `made`: as the
-- commits that turn change data or type widening on (V12) or say the columns that the table
-- keeps statistics of (V17), it says its run and its batch, and holds no transaction.
--
-- The rule of V12 names the changes that a batch may have made, and is a rule of the column:
-- it is put again with one more, and says the rest as it did.
ALTER TABLE control.ingestion_batch
    DROP CONSTRAINT ingestion_batch_table_changes_check,
    ADD CONSTRAINT ingestion_batch_table_changes_check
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
                    ? (!(@ == "change_data" || @ == "type_widening" || @ == "partitioning"
                         || @ == "statistics" || @ == "made"))'));

UPDATE control.schema_version SET version = 21;
