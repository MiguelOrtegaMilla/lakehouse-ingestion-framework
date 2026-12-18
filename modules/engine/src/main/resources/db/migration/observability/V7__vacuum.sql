-- The vacuum of a table, in the views (discovery §13.5, §17 P12.3; ADR-0034; control V15).
--
-- The views that were there before are replaced in their place, with the columns that they had
-- and those that are new after them, so that what reads them goes on, and the grant of each
-- stays.

-- Each vacuum, with what it did. Its row in the control plane says it, or, where that says no
-- commit of its end, what the next vacuum of its table found of it (control.vacuum_found): a
-- run that died, or that failed, may have deleted all the same. The two are put together here
-- and nowhere else: whatever shows a vacuum reads it of this view.
--
-- A VACUUM makes two commits: one before it deletes, which says how many files it is to delete
-- and their bytes, and one after, which says how many it deleted. deleted is what is known of
-- that:
--
--  - 'yes': the commit of its end is known, and says that the VACUUM completed. files_deleted
--    is how many files it deleted, which is below files_to_delete where the storage did not
--    let it delete one: its run then failed, and the next vacuum deletes what is left;
--  - 'no': it deleted nothing. Its table was not there yet, or a run in flight that writes it
--    kept it from deleting (kept_for_run), or it failed or died before its VACUUM, as whoever
--    looked for its commits found, or without getting as far as its table;
--  - 'unknown': it is running; or the commit of its start is known and that of its end is not,
--    or says that the VACUUM failed: it deleted some of files_to_delete, and how many is not
--    known; or it died or failed having looked at its table, and no vacuum of the table has
--    looked for its commits yet; or one has, and found none, in a log that no longer kept every
--    commit after the version that the run looked from (found_from_version is then past the
--    version after vacuum_from_version): that one is not known, and stays so.
--
-- retention is the time that the table kept a file for when the vacuum looked, and horizon the
-- moment from which it kept them, by the clock of this database: the VACUUM went by the clock
-- of its process, a moment later.
CREATE VIEW observability.vacuums AS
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
       r.error_message
  FROM control.ingestion_run r
  LEFT JOIN control.vacuum_found f ON f.run_id = r.run_id
 CROSS JOIN LATERAL (
         -- Each commit, of whichever of the two says it: a vacuum that failed after its start
         -- says that one, and the next vacuum of the table may find its end.
         SELECT coalesce(r.vacuumed -> 'start', f.vacuumed -> 'start') AS started,
                coalesce(r.vacuumed -> 'end', f.vacuumed -> 'end')     AS ended
       ) did
 WHERE r.run_kind = 'vacuum';

COMMENT ON COLUMN observability.vacuums.deleted IS
    'What is known of what the vacuum deleted: yes (the commit of its end says that it '
    'completed), no, or unknown (ADR-0034).';
COMMENT ON COLUMN observability.vacuums.horizon IS
    'The moment from which the table kept its files when the vacuum looked for the runs in '
    'flight that write it, by the clock of the control plane (ADR-0034).';
COMMENT ON COLUMN observability.vacuums.kept_for_run IS
    'The run in flight that writes the table and that the vacuum deleted nothing for '
    '(ADR-0034).';

-- Each run, as V5 has it, and besides, of a vacuum: its table, what is known of what it
-- deleted, as observability.vacuums has it, and the run that it deleted nothing for.
-- skipped_for_kind says a vacuum too, for a compaction or a vacuum that found the lease of
-- its table held by one.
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
       r.kept_for_run
  FROM control.ingestion_run r
  LEFT JOIN control.ingestion_run busy ON busy.run_id = r.skipped_for_run
  LEFT JOIN observability.compactions c ON c.run_id = r.run_id
  LEFT JOIN observability.vacuums v ON v.run_id = r.run_id;

-- Each run in flight, as V4 has it, once: by the lease that it runs under, which is that of its
-- sequence, by the same name, or, of a compaction and of a vacuum, that of the compaction of
-- its table. And with the table that it vacuums.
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
       r.vacuum_table
  FROM control.ingestion_run r
  JOIN control.source_lease l
    ON l.lease_key = coalesce(r.compaction_lease_key, r.vacuum_lease_key, r.txn_app_id)
   AND l.holder_run_id = r.run_id
   AND l.expires_at > now()
  LEFT JOIN control.ingestion_batch b
    ON b.txn_app_id = r.txn_app_id AND b.batch_seq = r.batch_seq
 WHERE r.status = 'RUNNING';

GRANT SELECT ON observability.vacuums TO ingest_reader;
