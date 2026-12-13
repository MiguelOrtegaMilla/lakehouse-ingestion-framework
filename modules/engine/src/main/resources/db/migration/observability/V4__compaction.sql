-- The compaction of a table, in the views (discovery §13.5, §17 P11.8; ADR-0033).
--
-- And why a batch of Silver read its table of Bronze whole. The views that were there before
-- are replaced in their place, with the columns that they had and those that are new after
-- them, so that what reads them goes on, and the grant of each stays.

-- Each compaction, with what it did. Its row in the control plane says it, or, where that says
-- no commit, what the next compaction of its table found of it (control.compaction_found,
-- ADR-0033 §6): a run that died, or that failed, may have committed all the same. The two are
-- put together here and nowhere else: whatever shows a compaction reads it of this view.
--
-- committed is what is known of its commit:
--
--  - 'yes': it committed, and the version, the files and the bytes are those of its commit;
--  - 'no': it committed nothing. There was nothing to put together, or it failed or died
--    before, as whoever looked for its commit found, or without getting as far as its table;
--  - 'unknown': it is running, or it died or failed having looked at its table, and no
--    compaction of the table has looked for its commit yet; or one has, and found none, in a
--    log that no longer kept every commit after the version that the run looked from
--    (found_from_version is then past the version after compaction_from_version): that one is
--    not known, and stays so. The table may be compacted.
CREATE VIEW observability.compactions AS
SELECT r.run_id,
       r.source_id,
       r.layer,
       r.compaction_table                        AS table_path,
       r.status,
       r.instance_id,
       r.started_at,
       r.finished_at,
       r.finished_at - r.started_at              AS took,
       CASE WHEN did.document -> 'commit' IS NOT NULL THEN 'yes'
            WHEN r.status = 'RUNNING' THEN 'unknown'
            WHEN r.status IN ('FAILED', 'ABANDONED')
                 AND r.compaction_from_version IS NOT NULL
                 AND (f.run_id IS NULL
                      OR f.looked_from_version > r.compaction_from_version + 1) THEN 'unknown'
            ELSE 'no' END                        AS committed,
       (did.document ->> 'whole')::boolean       AS whole,
       (did.document ->> 'under_leases')::boolean AS under_leases,
       CASE WHEN did.document IS NOT NULL
            THEN coalesce((did.document ->> 'waited_for_leases')::boolean, false)
       END                                       AS waited_for_leases,
       (did.document #>> '{commit,version}')::bigint       AS version,
       (did.document #>> '{commit,files_removed}')::bigint AS files_removed,
       (did.document #>> '{commit,bytes_removed}')::bigint AS bytes_removed,
       (did.document #>> '{commit,files_added}')::bigint   AS files_added,
       (did.document #>> '{commit,bytes_added}')::bigint   AS bytes_added,
       r.write_conflicts,
       r.compaction_from_version,
       f.found_by_run,
       f.found_at,
       f.looked_from_version                     AS found_from_version,
       r.skipped_for_run,
       r.error_class,
       r.error_message
  FROM control.ingestion_run r
  LEFT JOIN control.compaction_found f ON f.run_id = r.run_id
 CROSS JOIN LATERAL (
         -- The one of the two that has the commit: a compaction that failed says how it
         -- tried, and no commit, and so its own is not the whole of it.
         SELECT CASE WHEN r.compacted -> 'commit' IS NOT NULL THEN r.compacted
                     ELSE coalesce(f.compacted, r.compacted) END AS document
       ) did
 WHERE r.run_kind = 'compact';

-- Each run, as V3 has it, and besides:
--
--  - skipped_for_run, skipped_for_kind: of a run that was skipped, the run that held the lease
--    that it asked for, or the compaction that waited for it, and its kind;
--  - compaction_table, compaction_committed, compaction_version: of a compaction, its table,
--    whether it committed and the version that it made, as observability.compactions has them.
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
       c.version                    AS compaction_version
  FROM control.ingestion_run r
  LEFT JOIN control.ingestion_run busy ON busy.run_id = r.skipped_for_run
  LEFT JOIN observability.compactions c ON c.run_id = r.run_id;

-- Each run in flight, as V3 has it, once: by the lease that it runs under, which is that of its
-- sequence, by the same name, or, of a compaction, that of its table. A compaction may hold
-- the leases of the sources that write its table besides (ADR-0033 §1), and V3 has a row for
-- each lease of a run. And with the table that it compacts, which tells the compaction of a
-- quarantine from that of the table of its source.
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
       r.compaction_table
  FROM control.ingestion_run r
  JOIN control.source_lease l
    ON l.lease_key = coalesce(r.compaction_lease_key, r.txn_app_id)
   AND l.holder_run_id = r.run_id
   AND l.expires_at > now()
  LEFT JOIN control.ingestion_batch b
    ON b.txn_app_id = r.txn_app_id AND b.batch_seq = r.batch_seq
 WHERE r.status = 'RUNNING';

-- Each source whose runs into a layer are skipped for a compaction, now (ADR-0033 §1): the
-- compaction marked the lease of their sequence, and waits for the run that holds it
-- ('waiting'), or it has taken it ('holding'), and compacts, or waits for the leases of the
-- other sources of the table. Only while the mark or the lease is in force: one that a
-- compaction which died left behind keeps nobody out once it has run out.
--
--  - paused_since: the moment at which the compaction marked the lease, through both;
--  - paused_until: when the mark or the lease runs out, unless the compaction renews it;
--  - waits_for_run: the run of the source that the compaction waits for;
--  - compaction_source: the source that the compaction was asked for, which may be another of
--    the same table.
CREATE VIEW observability.paused_sources AS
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
)
SELECT split_part(k.lease_key, '/', 1) AS source_id,
       split_part(k.lease_key, '/', 2) AS layer,
       k.phase,
       k.since                         AS paused_since,
       now() - k.since                 AS paused_for,
       k.until                         AS paused_until,
       k.waits_for_run,
       k.run_id                        AS compaction_run,
       r.source_id                     AS compaction_source,
       r.compaction_table,
       r.instance_id                   AS compaction_instance
  FROM kept k
  JOIN control.ingestion_run r ON r.run_id = k.run_id AND r.run_kind = 'compact';

-- Every batch, as V2 has it, and besides, of a batch of Silver:
--
--  - plan_kind: what it reads (ADR-0028 §2): the table of Bronze whole ('rebuild'), the
--    versions after the last batch ('range'), or the keys of the source ('reconcile');
--  - rebuild_why: of a rebuild, why it did not read the versions after the last batch, as its
--    plan says it, by one of the codes of SilverPlan.Unreadable: 'named_column',
--    'change_data_off', 'change_data_not_on', 'type_changed', 'log_cleaned', 'beyond_retention'
--    or 'files_gone'. None, for a rebuild that has no batch to go on from: the first of a
--    source, and the first after a reset. Where the batch before it was given up, that one says
--    why, in its row.
CREATE OR REPLACE VIEW observability.batches AS
SELECT b.source_id,
       b.layer,
       b.run_kind,
       b.txn_app_id,
       b.batch_seq,
       b.status,
       b.planned_by_run,
       b.planned_at,
       b.planned_at_version,
       b.target_table,
       b.plan - 'hmac_key_fingerprint' AS plan,
       b.reprocess_of,
       b.input_bronze_versions          AS bronze_versions_read,
       b.source_clock,
       b.committed_by_run,
       b.committed_at,
       b.outputs,
       b.table_changes,
       b.abandoned_by_run,
       b.abandoned_at,
       b.abandon_reason,
       b.abandon_detail,
       CASE WHEN b.layer = 'silver' THEN b.plan ->> 'kind' END AS plan_kind,
       CASE WHEN b.layer = 'silver' THEN b.plan ->> 'why' END  AS rebuild_why
  FROM control.ingestion_batch b;

GRANT SELECT ON observability.compactions, observability.paused_sources TO ingest_reader;
