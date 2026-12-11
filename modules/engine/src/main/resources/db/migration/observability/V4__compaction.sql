-- The compaction of a table, in the views (discovery §13.5, §17 P11.8; ADR-0033).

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
