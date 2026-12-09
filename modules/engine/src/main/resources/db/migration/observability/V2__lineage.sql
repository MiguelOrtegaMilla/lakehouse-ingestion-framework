-- Lineage, as the control plane has it (discovery §6.4, §17 P11.5): each batch with what it read
-- and where it wrote, each version of a table with the batch that made it, and each file with the
-- batch that took it. Source -> Bronze -> Silver is read by them: a batch of Silver says the
-- versions of Bronze that it read, which table_versions says the batches of.
--
-- Of the control plane alone, which holds the whole lineage of a batch since P11.4. The
-- fingerprint of the key that Silver masks with, which the plan of a batch of Silver keeps, is
-- left out: no lineage needs it.

-- Every batch, as the control plane has it.
CREATE VIEW observability.batches AS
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
       b.abandon_detail
  FROM control.ingestion_batch b;

-- Each version of a table that a batch made: the commit of its rows ('rows'), at a version that
-- may not be known where a run found the batch written by another and the log no longer said
-- where, and each commit that changed the table for it ('change_data', 'type_widening',
-- 'partitioning'). The table by the name that the source gives it, as the batch has it.
CREATE VIEW observability.table_versions AS
SELECT written."table" AS table_path,
       written.version,
       'rows'::text AS made_by,
       b.source_id,
       b.layer,
       b.run_kind,
       b.txn_app_id,
       b.batch_seq,
       b.committed_by_run,
       b.committed_at
  FROM control.ingestion_batch b
 CROSS JOIN LATERAL jsonb_to_recordset(
         CASE WHEN jsonb_typeof(b.outputs) = 'array' THEN b.outputs ELSE '[]'::jsonb END
       ) AS written("table" text, version bigint)
 WHERE b.status = 'COMMITTED'
UNION ALL
SELECT changed."table",
       changed.version,
       changed.change,
       b.source_id,
       b.layer,
       b.run_kind,
       b.txn_app_id,
       b.batch_seq,
       b.committed_by_run,
       b.committed_at
  FROM control.ingestion_batch b
 CROSS JOIN LATERAL jsonb_to_recordset(
         CASE WHEN jsonb_typeof(b.table_changes) = 'array' THEN b.table_changes
              ELSE '[]'::jsonb END
       ) AS changed("table" text, version bigint, change text)
 WHERE b.status = 'COMMITTED';

-- Each file that a batch of a source of files took, or could not read, with the batch.
CREATE VIEW observability.files AS
SELECT f.source_id,
       f.path,
       f.size,
       f.modified_at,
       f.status,
       f.error,
       f.txn_app_id,
       f.batch_seq,
       b.status     AS batch_status,
       b.committed_at
  FROM control.processed_file f
  JOIN control.ingestion_batch b USING (txn_app_id, batch_seq);

GRANT SELECT ON observability.batches, observability.table_versions, observability.files
    TO ingest_reader;

-- Each commit of a table that the LogStore coordinated, with the run that made it, where it was
-- told it: made where the coordination of commits is in this database, and not where it is in a
-- database of its own, which a deployment may choose (ADR-0004); there, whoever reads joins
-- delta_coordination.commit_entry and observability.batches by run_id. A commit of the engine
-- says its run and its batch in what it says of itself too.
--
-- Made once, as this migration is applied: a deployment that brings the coordination into this
-- database afterwards does not have it. A migration of the coordination that changes a column
-- that it names is refused while it is there, and drops it first.
DO $$
BEGIN
  IF to_regclass('delta_coordination.commit_entry') IS NOT NULL THEN
    EXECUTE $view$
      CREATE VIEW observability.commits AS
      SELECT e.table_uri,
             e.version,
             e.complete,
             e.created_at,
             e.completed_at,
             e.writer_instance,
             e.run_id,
             e.epoch,
             r.source_id,
             r.layer,
             r.run_kind,
             r.txn_app_id,
             r.batch_seq,
             r.status AS run_status
        FROM delta_coordination.commit_entry e
        LEFT JOIN control.ingestion_run r ON r.run_id = e.run_id
    $view$;
    EXECUTE 'GRANT SELECT ON observability.commits TO ingest_reader';
  END IF;
END
$$;
