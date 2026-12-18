-- A source that is paused for a compaction, once (P12.2 c).
--
-- paused_sources gave a source twice where a compaction died holding the lease of its sequence
-- and another marked it while that lease was still in force: once as 'holding', for the one
-- that died, and once as 'waiting', for the one that waits for that lease to run out. It is one
-- pause. A lease with a mark in force is now said by the mark alone: its row says who waits for
-- the lease, and the run that holds it (waits_for_run), the one that died. The lease is said
-- as 'holding' only where no mark is in force.
--
-- paused_since is what it was, the moment at which the source was first kept out: where a
-- compaction holds the lease and another marks it, the control plane keeps the moment of the
-- first mark (Leases.mark), and not that of the second.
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
       k.run_id                        AS compaction_run,
       r.source_id                     AS compaction_source,
       r.compaction_table,
       r.instance_id                   AS compaction_instance
  FROM kept k
  JOIN control.ingestion_run r ON r.run_id = k.run_id AND r.run_kind = 'compact';
