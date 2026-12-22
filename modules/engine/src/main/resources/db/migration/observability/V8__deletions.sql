-- What was deleted from a table, in the views (discovery §13.5, §17 P12.4; ADR-0035; control
-- V16 to V19): the erasure of the rows of a person, and the expiry of the records of a
-- quarantine.
--
-- The views that were there before are replaced in their place, with the columns that they had
-- and those that are new after them, so that what reads them goes on, and the grant of each
-- stays.
--
-- No view here has a key or a value of a row, as the tables that they read have none: how many
-- keys and rows, in which tables, by which commits, and when.

-- Each vacuum, as V7 has it, and besides what it left of the log of its table (control V18),
-- which a vacuum that succeeded says: the version of the checkpoint that it wrote, the first
-- version whose commit the log still has after it, and how many of the files that the LogStore
-- kept of the commits of the table it collected and how many it left.
CREATE OR REPLACE VIEW observability.vacuums AS
SELECT r.run_id,
       r.source_id,
       r.layer,
       r.vacuum_table                            AS table_path,
       r.status,
       r.instance_id,
       r.started_at,
       r.finished_at,
       r.finished_at - r.started_at              AS took,
       CASE WHEN did.ended ->> 'completed' = 'true' THEN 'yes'
            WHEN did.started IS NOT NULL THEN 'unknown'
            WHEN r.status = 'RUNNING' THEN 'unknown'
            WHEN r.status IN ('FAILED', 'ABANDONED')
                 AND r.vacuum_from_version IS NOT NULL
                 AND (f.run_id IS NULL
                      OR f.looked_from_version > r.vacuum_from_version + 1) THEN 'unknown'
            ELSE 'no' END                        AS deleted,
       (r.vacuumed ->> 'retention_ms')::bigint * interval '1 millisecond' AS retention,
       to_timestamp((r.vacuumed ->> 'horizon_ms')::bigint / 1000.0)       AS horizon,
       (did.started ->> 'version')::bigint         AS start_version,
       (did.started ->> 'files_to_delete')::bigint AS files_to_delete,
       (did.started ->> 'bytes_to_delete')::bigint AS bytes_to_delete,
       (did.ended ->> 'version')::bigint           AS end_version,
       (did.ended ->> 'files_deleted')::bigint     AS files_deleted,
       (did.ended ->> 'directories')::bigint       AS directories_vacuumed,
       r.kept_for_run,
       r.retries,
       r.commit_contention,
       r.vacuum_from_version,
       f.found_by_run,
       f.found_at,
       f.looked_from_version                     AS found_from_version,
       r.skipped_for_run,
       r.error_class,
       r.error_message,
       (r.vacuumed #>> '{log,checkpoint}')::bigint    AS log_checkpoint,
       (r.vacuumed #>> '{log,first_commit}')::bigint  AS log_first_commit,
       (r.vacuumed #>> '{log,temps_removed}')::bigint AS log_temps_removed,
       (r.vacuumed #>> '{log,temps_kept}')::bigint    AS log_temps_kept
  FROM control.ingestion_run r
  LEFT JOIN control.vacuum_found f ON f.run_id = r.run_id
 CROSS JOIN LATERAL (
         -- Each commit, of whichever of the two says it: a vacuum that failed after its start
         -- says that one, and the next vacuum of the table may find its end.
         SELECT coalesce(r.vacuumed -> 'start', f.vacuumed -> 'start') AS started,
                coalesce(r.vacuumed -> 'end', f.vacuumed -> 'end')     AS ended
       ) did
 WHERE r.run_kind = 'vacuum';

COMMENT ON COLUMN observability.vacuums.log_first_commit IS
    'The first version whose commit the log of the table still had after the vacuum: what an '
    'earlier commit said, of the files of the table and the values in them, is in the log no '
    'longer (ADR-0035).';

-- Each table that a run looked at to delete from it, with what it did there: an erasure, from
-- each table of its source that has rows of a person; an expiry, from the quarantine that it
-- is of. Its run says it with its end, or, where the run died or failed without saying it,
-- the next run that deletes from the table says what it found of it in the log of the table
-- (control.deletion_result). The two are read here and nowhere else.
--
-- deleted is what is known of that:
--
--  - 'yes': a commit of the run deleted rows_deleted rows, in delete_version;
--  - 'purge pending': a commit of the run deleted them, in a table whose deletion vectors hide
--    rows, and the run ended without writing again the files in which a vector hides them
--    (its purge), as the run that found its commit says; and no run after it has said that it
--    wrote them again, or that it found no row behind a vector. The rows are in no version of
--    the table, and in a file that the table has still: a vacuum does not delete it;
--  - 'no': the table had no row to delete, or the run made no commit in it, as whoever looked
--    for its commits found;
--  - 'unknown': the run is running; or it died or failed having looked at its table, and no
--    run has deleted from the table since, to look for its commits; or one has, and found
--    none, in a log that no longer kept every commit after the version that the run looked
--    from (found_from_version is then past the version after from_version).
--
-- to_finish is the command that ends a deletion that is not known to be whole: one whose purge
-- is pending, and one of a run that died or failed having looked at its table, which no run
-- has looked for the commits of. An erasure with the same keys deletes what is left, and
-- writes again the files in which a vector hides a row, whichever run hid it; so does an expiry,
-- for a quarantine. finished_by_run is the run after it that did, for a deletion whose purge
-- was pending: the first that deleted from the table after its delete and said, with its end
-- or by its own purge, that no vector hides a row there.
--
-- A row that is deleted is in no version of the table from delete_version on, and still in the
-- files that the table had before, and what the log says of those files may say its values.
-- When they go is said by two pairs of columns, each of what the table said when the run
-- looked at it:
--
--  - files_kept_until: the moment from which a vacuum of the table deletes the files that the
--    deletion left, which is its last commit and the time that the table keeps a file for
--    after it: the purge of the run, or that of the run that finished it, where its purge
--    was pending, and none while it is. files_vacuumed_by is the first vacuum of the table that succeeded with a horizon
--    after that commit, and files_vacuumed_at its end: none yet, where it is NULL;
--  - log_kept_until: the moment from which the log of the table no longer keeps the commits
--    before the deletion, which Delta cleans by whole days when a checkpoint is written: the
--    time that the table keeps its log for, and a day. log_cleaned_by is the first vacuum of
--    the table that succeeded and left a log whose first commit is after the last commit of
--    the deletion, and log_cleaned_at its end.
--
-- The moments of the commits are those that the commits say, by the clock of the process that
-- made them; the horizon of a vacuum is by the clock of this database (ADR-0034).
CREATE VIEW observability.deletions AS
SELECT d.run_id,
       d.run_kind,
       r.source_id,
       d.table_name                               AS table_path,
       r.status,
       r.instance_id,
       r.started_at,
       r.finished_at,
       r.requested_by,
       r.reason,
       r.erasure_keys                             AS keys,
       d.rejected_before,
       CASE WHEN purge.pending THEN 'purge pending'
            WHEN res.delete_version IS NOT NULL THEN 'yes'
            WHEN res.run_id IS NULL THEN 'unknown'
            WHEN res.looked_from_version > d.from_version + 1 THEN 'unknown'
            ELSE 'no' END                         AS deleted,
       res.rows_deleted,
       res.delete_version,
       res.deleted_at,
       res.purge_version,
       res.purged_at,
       d.deletion_vectors,
       later.run_id                               AS finished_by_run,
       CASE WHEN purge.pending
              OR (res.run_id IS NULL AND r.status IN ('ABANDONED', 'FAILED'))
            THEN CASE d.run_kind
                 WHEN 'erase' THEN 'erase --source ' || r.source_id
                      || ' --keys-file <the keys of the run ' || d.run_id || '> --reason <text>'
                 ELSE 'expire-quarantine --source ' || r.source_id
                      || CASE WHEN r.layer = 'silver' THEN ' --layer silver' ELSE '' END
                 END
       END                                        AS to_finish,
       d.keeps_files_ms * interval '1 millisecond' AS keeps_files,
       d.keeps_log_ms * interval '1 millisecond'   AS keeps_log,
       last.at + d.keeps_files_ms * interval '1 millisecond' AS files_kept_until,
       files.run_id                               AS files_vacuumed_by,
       files.finished_at                          AS files_vacuumed_at,
       last.at + d.keeps_log_ms * interval '1 millisecond' + interval '1 day'
                                                  AS log_kept_until,
       cleaned.run_id                             AS log_cleaned_by,
       cleaned.finished_at                        AS log_cleaned_at,
       d.from_version,
       d.looked_at,
       res.found_by_run,
       res.looked_from_version                    AS found_from_version,
       r.error_class,
       r.error_message
  FROM control.deletion d
  JOIN control.ingestion_run r ON r.run_id = d.run_id
  LEFT JOIN control.deletion_result res
    ON res.run_id = d.run_id AND res.lease_key = d.lease_key
  LEFT JOIN LATERAL (
         -- The run after it that left no row behind a vector: the first that looked at the
         -- table once the delete was there and either purged, whoever says so, or ended well
         -- with no purge, which a run does only where no vector hides a row. Its purge is the
         -- commit from which the files are no longer the table's; with none, they were not by
         -- the version that it looked from.
         SELECT d2.run_id,
                coalesce(res2.purged_at, d2.looked_at)        AS at,
                coalesce(res2.purge_version, d2.from_version) AS version
           FROM control.deletion d2
           JOIN control.deletion_result res2
             ON res2.run_id = d2.run_id AND res2.lease_key = d2.lease_key
          WHERE d2.lease_key = d.lease_key
            AND d2.run_id <> d.run_id
            AND d2.from_version >= res.delete_version
            AND (res2.purge_version IS NOT NULL OR res2.found_by_run IS NULL)
          ORDER BY d2.from_version, d2.looked_at, d2.run_id
          LIMIT 1
       ) later
    -- Asked of a deletion that another run found, with its delete and without its purge, in a
    -- table whose vectors hide rows: a run that says its own deletion has purged what it hid.
    ON d.deletion_vectors
   AND res.delete_version IS NOT NULL
   AND res.purge_version IS NULL
   AND res.found_by_run IS NOT NULL
 CROSS JOIN LATERAL (
         SELECT d.deletion_vectors
                AND res.delete_version IS NOT NULL
                AND res.purge_version IS NULL
                AND res.found_by_run IS NOT NULL
                AND later.run_id IS NULL AS pending
       ) purge
 CROSS JOIN LATERAL (
         -- The last commit of the deletion, where it made one: the purge of a table with
         -- deletion vectors comes after the commit that deletes, and is that of the run that
         -- finished it where its own is not there. None, while its purge is pending.
         SELECT CASE WHEN NOT coalesce(purge.pending, false)
                     THEN greatest(res.deleted_at, res.purged_at, later.at) END         AS at,
                CASE WHEN NOT coalesce(purge.pending, false)
                     THEN greatest(res.delete_version, res.purge_version, later.version) END
                                                                                          AS version
       ) last
  LEFT JOIN LATERAL (
         SELECT v.run_id, v.finished_at
           FROM control.ingestion_run v
          WHERE v.run_kind = 'vacuum'
            AND v.vacuum_lease_key = d.lease_key
            AND v.status = 'SUCCEEDED'
            AND v.vacuumed #>> '{end,completed}' = 'true'
            AND to_timestamp((v.vacuumed ->> 'horizon_ms')::bigint / 1000.0) > last.at
          ORDER BY v.finished_at, v.run_id
          LIMIT 1
       ) files ON true
  LEFT JOIN LATERAL (
         SELECT v.run_id, v.finished_at
           FROM control.ingestion_run v
          WHERE v.run_kind = 'vacuum'
            AND v.vacuum_lease_key = d.lease_key
            AND v.status = 'SUCCEEDED'
            AND (v.vacuumed #>> '{log,first_commit}')::bigint > last.version
          ORDER BY v.finished_at, v.run_id
          LIMIT 1
       ) cleaned ON true;

COMMENT ON COLUMN observability.deletions.deleted IS
    'What is known of what the run deleted from the table: yes (a commit of it deleted '
    'rows_deleted rows), purge pending (it did, and the rows are still in a file of the table, '
    'behind a deletion vector), no, or unknown (ADR-0035).';
COMMENT ON COLUMN observability.deletions.to_finish IS
    'The command that ends a deletion whose purge is pending, or that of a run that died or '
    'failed and whose commits no run has looked for; NULL for one that is whole (ADR-0035).';
COMMENT ON COLUMN observability.deletions.finished_by_run IS
    'The run after it that left no row of the table behind a deletion vector, for a deletion '
    'that ended without its purge; NULL for any other (ADR-0035).';
COMMENT ON COLUMN observability.deletions.keys IS
    'How many keys an erasure was given. The keys are in no table of the control plane '
    '(ADR-0035).';
COMMENT ON COLUMN observability.deletions.files_kept_until IS
    'The moment from which a vacuum of the table deletes the files that the deletion left: '
    'its last commit and the time that the table kept a file for (ADR-0035).';
COMMENT ON COLUMN observability.deletions.files_vacuumed_by IS
    'The first vacuum of the table that succeeded with a horizon after the last commit of the '
    'deletion; NULL while the files that it left are still there (ADR-0035).';
COMMENT ON COLUMN observability.deletions.log_kept_until IS
    'The moment from which the log of the table no longer keeps the commits before the '
    'deletion, once a checkpoint is written: the time that the table kept its log for, and a '
    'day (ADR-0035).';
COMMENT ON COLUMN observability.deletions.log_cleaned_by IS
    'The first vacuum of the table that succeeded and left a log whose first commit is after '
    'the last commit of the deletion; NULL while the log still has commits before it '
    '(ADR-0035).';

-- Each run, as V7 has it, and besides, of an erasure, how many keys it was given; of an expiry,
-- its quarantine; and of both, how many rows they deleted, in every table together, as
-- observability.deletions has them one by one: NULL for a run that says none.
-- skipped_for_kind says an erasure and an expiry too, for a run that found a lease held by one.
CREATE OR REPLACE VIEW observability.runs AS
SELECT r.run_id,
       r.source_id,
       r.layer,
       r.run_kind,
       r.txn_app_id,
       r.batch_seq,
       r.status,
       r.instance_id,
       r.app_version,
       r.config_hash,
       r.lease_epoch,
       r.started_at,
       r.finished_at,
       r.finished_at - r.started_at AS took,
       r.rows_read,
       r.rows_written,
       r.rows_rejected,
       r.rows_superseded,
       r.rows_late,
       r.rejected_by_type,
       r.bytes_read,
       r.retries,
       r.write_conflicts,
       r.commit_contention,
       r.nothing_planned,
       r.error_class,
       r.error_message,
       r.requested_by,
       r.reason,
       r.skipped_for_run,
       busy.run_kind                AS skipped_for_kind,
       r.compaction_table,
       c.committed                  AS compaction_committed,
       c.version                    AS compaction_version,
       r.rows_not_applied,
       r.rows_not_applied - r.rows_late AS rows_unchanged,
       r.vacuum_table,
       v.deleted                    AS vacuum_deleted,
       r.kept_for_run,
       r.erasure_keys,
       r.expire_table,
       (SELECT sum(d.rows_deleted) FROM control.deletion_result d
         WHERE d.run_id = r.run_id) AS rows_deleted
  FROM control.ingestion_run r
  LEFT JOIN control.ingestion_run busy ON busy.run_id = r.skipped_for_run
  LEFT JOIN observability.compactions c ON c.run_id = r.run_id
  LEFT JOIN observability.vacuums v ON v.run_id = r.run_id;

-- Each run in flight, as V7 has it, and besides an expiry, which runs under the lease of the
-- compaction of its quarantine and under no other, with that quarantine. An erasure is here by
-- the lease of its source, once, though it holds others.
CREATE OR REPLACE VIEW observability.runs_in_flight AS
SELECT r.run_id,
       r.source_id,
       r.layer,
       r.run_kind,
       r.txn_app_id,
       r.batch_seq,
       r.instance_id,
       r.started_at,
       b.planned_at,
       l.expires_at                              AS lease_expires_at,
       greatest(r.started_at, b.planned_at)      AS last_moved_at,
       now() - greatest(r.started_at, b.planned_at) AS since_last_moved,
       r.compaction_table,
       r.vacuum_table,
       r.expire_table
  FROM control.ingestion_run r
  JOIN control.source_lease l
    ON l.lease_key = coalesce(r.compaction_lease_key, r.vacuum_lease_key, r.expire_lease_key,
                              r.txn_app_id)
   AND l.holder_run_id = r.run_id
   AND l.expires_at > now()
  LEFT JOIN control.ingestion_batch b
    ON b.txn_app_id = r.txn_app_id AND b.batch_seq = r.batch_seq
 WHERE r.status = 'RUNNING';

-- A sequence that is kept from running by a run that is not of it, as V6 has it for a
-- compaction, and besides for an erasure, which holds the lease of its source, and waits for
-- and then holds that of every other sequence that writes one of its tables (ADR-0035): the
-- Silver of its source, its backfills, and the sources that share a table with it.
--
-- The columns that V6 names of a compaction say one, and are NULL for an erasure. The run
-- that keeps the sequence out, whatever it is, is paused_by_run, with its kind, its source
-- and its instance; and lease_key is the lease, which says the backfill where the sequence
-- is one.
CREATE OR REPLACE VIEW observability.paused_sources AS
WITH kept AS (
    SELECT l.lease_key,
           'waiting'::text      AS phase,
           l.marked_at          AS since,
           l.waiting_until      AS until,
           l.waiting_run_id     AS run_id,
           CASE WHEN l.expires_at >= now() THEN l.holder_run_id END AS waits_for_run
      FROM control.source_lease l
     WHERE l.waiting_until >= now()
    UNION ALL
    SELECT l.lease_key,
           'holding',
           coalesce(l.marked_at, l.acquired_at),
           l.expires_at,
           l.holder_run_id,
           NULL
      FROM control.source_lease l
     WHERE l.expires_at >= now()
       -- The lease of a sequence, and not that of the compaction of a table, which keeps out
       -- no run of a source.
       AND l.lease_key NOT LIKE 'compaction:%'
       -- And one that no mark in force is waiting for: that one is said by its mark.
       AND NOT coalesce(l.waiting_until >= now(), false)
)
SELECT split_part(k.lease_key, '/', 1) AS source_id,
       split_part(k.lease_key, '/', 2) AS layer,
       k.phase,
       k.since                         AS paused_since,
       now() - k.since                 AS paused_for,
       k.until                         AS paused_until,
       k.waits_for_run,
       CASE WHEN r.run_kind = 'compact' THEN k.run_id END      AS compaction_run,
       CASE WHEN r.run_kind = 'compact' THEN r.source_id END   AS compaction_source,
       r.compaction_table,
       CASE WHEN r.run_kind = 'compact' THEN r.instance_id END AS compaction_instance,
       k.lease_key,
       k.run_id                        AS paused_by_run,
       r.run_kind                      AS paused_by_kind,
       r.source_id                     AS paused_by_source,
       r.instance_id                   AS paused_by_instance
  FROM kept k
  JOIN control.ingestion_run r ON r.run_id = k.run_id AND r.run_kind IN ('compact', 'erase');

GRANT SELECT ON observability.deletions TO ingest_reader;
