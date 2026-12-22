-- What a vacuum left of the log of its table (ADR-0035).
--
-- A commit of a table of Delta says the least and greatest value of the columns of each file
-- that it adds, and stays in the log of the table after the file is deleted; and the LogStore
-- keeps a copy of each commit in a temporary file beside the log. A VACUUM touches neither. So
-- a vacuum of the engine, once its VACUUM has ended, writes a checkpoint of its table, at which
-- Delta takes out of the log the commits that the table keeps no longer
-- (delta.logRetentionDuration), and collects the temporary files that nothing needs: those of
-- a commit that is published or that Delta took out of the log, and those of no commit that
-- are older than the moment from which the table keeps its files, which the guard of the
-- vacuum has looked at.
--
-- The run says what it left, with its end, in the document of what it did (vacuumed), under
-- `log`: the version that the checkpoint is of, the first version whose commit the log still
-- has, and how many temporary files it removed and how many it left. No commit of the table
-- says any of it, so a vacuum that died after its VACUUM says none, and neither does what the
-- next vacuum finds of it in the log (control.vacuum_found): that one looks at the log again.
--
-- The function is put again with the rule of `log`, and says the rest as V15 did.
CREATE OR REPLACE FUNCTION control.is_what_a_vacuum_did(document jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN jsonb_typeof(document) = 'object' THEN
               NOT EXISTS (
                   SELECT FROM jsonb_object_keys(document) AS said
                    WHERE said NOT IN ('retention_ms', 'horizon_ms', 'start', 'end', 'log'))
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
               -- What was left of the log is of a vacuum whose VACUUM ended: the checkpoint is
               -- of a version that has the commit of its end, and the log has the commits
               -- from a version that is no later than its checkpoint.
               AND (NOT document ? 'log'
                    OR CASE WHEN jsonb_typeof(document -> 'log') = 'object'
                                 AND control.is_a_count(document #> '{end,version}', 0) THEN
                           NOT EXISTS (
                               SELECT FROM jsonb_object_keys(document -> 'log') AS said
                                WHERE said NOT IN ('checkpoint', 'first_commit',
                                                   'temps_removed', 'temps_kept'))
                           AND control.is_a_count(document #> '{log,temps_removed}', 0)
                           AND control.is_a_count(document #> '{log,temps_kept}', 0)
                           AND CASE WHEN control.is_a_count(document #> '{log,checkpoint}', 0)
                                         AND control.is_a_count(document #> '{log,first_commit}', 0)
                                    THEN document #> '{log,checkpoint}' >= document #> '{end,version}'
                                         AND document #> '{log,first_commit}'
                                             <= document #> '{log,checkpoint}'
                                    ELSE false END
                       ELSE false END)
           ELSE false END
$$;

-- Said by the run that vacuumed, and by no other: what a vacuum finds in the log of a table of
-- the commits of another says nothing of what that one left of the log.
ALTER TABLE control.vacuum_found
    ADD CONSTRAINT found_says_nothing_of_the_log CHECK (vacuumed IS NULL OR NOT vacuumed ? 'log');

UPDATE control.schema_version SET version = 18;
