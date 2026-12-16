-- Each run, as V4 has it, and besides, of the changes that the MERGE of a batch of Silver was
-- given and did not apply (ADR-0032 §6, as built in P12.0; control V14):
--
--  - rows_not_applied: how many they were, for either reason;
--  - rows_unchanged: those of them that had the values of their row already, which are the ones
--    that did not come late. None where how many came late is not known.
--
-- rows_late is where it was, and is what it was: the changes that came late. The new columns are
-- after every other, which is where a view that is replaced takes them.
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
       r.rows_not_applied - r.rows_late AS rows_unchanged
  FROM control.ingestion_run r
  LEFT JOIN control.ingestion_run busy ON busy.run_id = r.skipped_for_run
  LEFT JOIN observability.compactions c ON c.run_id = r.run_id;

COMMENT ON COLUMN observability.runs.rows_not_applied IS
    'Of a run into Silver: the changes that its MERGE was given and did not apply: rows_late and '
    'rows_unchanged. 0 in a rebuild, and none in a run into any other layer (ADR-0032 §6).';
COMMENT ON COLUMN observability.runs.rows_late IS
    'Of rows_not_applied: the changes that came late, since the row of their key was after them. '
    'None where it is not known (ADR-0032 §6).';
COMMENT ON COLUMN observability.runs.rows_unchanged IS
    'Of rows_not_applied: the changes whose row had their values already. None where how many '
    'came late is not known (ADR-0032 §6).';
