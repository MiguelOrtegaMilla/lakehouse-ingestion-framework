-- A change more that a batch may make of its table before its rows: the columns that the table
-- keeps statistics of said, or more of them (ADR-0035).
--
-- A table of Delta writes in its log the least and greatest value of its columns for each of its
-- files, of its first columns unless it says which. The engine has the tables of a source say
-- which: the columns of the engine, the keys and the watermark column of the source, and those
-- that the source says, and none that the source says is of a person or hides. A table that a
-- write makes is made saying them; one that is there is told the ones that it has and does not
-- say, in a commit of its own before the rows of the batch, as change data and type widening
-- are turned on (V12), which says `statistics`.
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
                         || @ == "statistics"))'));

UPDATE control.schema_version SET version = 17;
