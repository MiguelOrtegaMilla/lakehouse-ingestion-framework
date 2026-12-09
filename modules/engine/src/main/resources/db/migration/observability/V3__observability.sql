-- Observability, as the control plane has it (discovery §15, §17 P11.5): each run with what it
-- counted; how fresh each source is in each layer; and each run that holds its lease, with how
-- long since it last moved. What a reader takes for late, or for stuck, is the reader's to say:
-- the views give ages, and no threshold.

-- Each run, with what it counted and how long it took (ADR-0032), as it ended or as it is.
CREATE VIEW observability.runs AS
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
       r.reason
  FROM control.ingestion_run r;

-- How fresh each source is in each layer that it was run into: the last batch of its sequence
-- that was committed and how long ago, and its last run, of those that an orchestrator runs
-- (regular, and a reconciliation of its deletes), with how it ended. For Silver, the version of
-- Bronze that it has the changes of the source up to, and how many versions of its table of
-- Bronze the batches of any source made after it: a commit of no batch, as a compaction, is not
-- one, and one that Silver read is never counted as one behind.
CREATE VIEW observability.freshness AS
WITH last_run AS (
    SELECT DISTINCT ON (r.source_id, r.layer)
           r.source_id, r.layer, r.run_id, r.status, r.started_at, r.finished_at
      FROM control.ingestion_run r
     WHERE r.run_kind IN ('regular', 'reconcile')
     ORDER BY r.source_id, r.layer, r.started_at DESC, r.run_id DESC
),
last_commit AS (
    SELECT s.source_id, s.layer, s.last_committed_batch_seq, b.committed_at, s.watermark
      FROM control.source_state s
      JOIN control.ingestion_batch b
        ON b.txn_app_id = s.source_id || '/' || s.layer
       AND b.batch_seq = s.last_committed_batch_seq
),
bronze_of AS (
    -- The table of Bronze of a source: the one that its last batch of Bronze wrote rows to.
    SELECT DISTINCT ON (v.source_id) v.source_id, v.table_path
      FROM observability.table_versions v
     WHERE v.layer = 'bronze' AND v.made_by = 'rows' AND v.table_path NOT LIKE '\_quarantine/%'
     ORDER BY v.source_id, v.committed_at DESC
),
bronze_made AS (
    SELECT v.table_path, max(v.version) AS version
      FROM observability.table_versions v
     WHERE v.layer = 'bronze'
     GROUP BY v.table_path
)
SELECT r.source_id,
       r.layer,
       c.last_committed_batch_seq                AS last_batch,
       c.committed_at                            AS last_committed_at,
       now() - c.committed_at                    AS since_last_commit,
       r.run_id                                  AS last_run,
       r.status                                  AS last_run_status,
       r.started_at                              AS last_run_started_at,
       r.finished_at                             AS last_run_finished_at,
       CASE WHEN r.layer = 'silver'
            THEN (c.watermark ->> 'bronze_version')::bigint END AS bronze_version_read,
       CASE WHEN r.layer = 'silver'
            THEN greatest(m.version - (c.watermark ->> 'bronze_version')::bigint, 0)
       END                                       AS bronze_versions_behind
  FROM last_run r
  LEFT JOIN last_commit c ON c.source_id = r.source_id AND c.layer = r.layer
  LEFT JOIN bronze_of o ON o.source_id = r.source_id
  LEFT JOIN bronze_made m ON m.table_path = o.table_path;

-- Each run that holds the lease of its sequence, in force, with how long since it last moved:
-- since the plan of its batch, or since it started where it planned none, or found its batch
-- planned by a run before it. A run whose source is stuck under it is one of these, whose age
-- grows while its lease is renewed.
CREATE VIEW observability.runs_in_flight AS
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
       now() - greatest(r.started_at, b.planned_at) AS since_last_moved
  FROM control.ingestion_run r
  JOIN control.source_lease l ON l.holder_run_id = r.run_id AND l.expires_at > now()
  LEFT JOIN control.ingestion_batch b
    ON b.txn_app_id = r.txn_app_id AND b.batch_seq = r.batch_seq
 WHERE r.status = 'RUNNING';

GRANT SELECT ON observability.runs, observability.freshness, observability.runs_in_flight
    TO ingest_reader;
