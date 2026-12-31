-- Where the state of each sequence is, in a view (discovery §13.5, §17 E12; ADR-0037 §2;
-- control V22).
--
-- The commit of the last batch of a sequence says its state, and a table lets a commit go from
-- its log once it is older than the table keeps its log for. Before that the state is saved
-- in the table itself: by a vacuum of the table, by an erasure, or by save-state. This view
-- says, for each sequence, which of the two it is, and what is to be done before it is
-- neither.
--
-- It is read from the control plane alone, as save-state --due reads what is due: no table is
-- opened for it. So what it says of a sequence that no run has looked at since its last batch
-- is what follows from the time of that batch, and not what the log of its table has.

-- One row for each sequence that has committed a batch to a table: that of a source in a
-- layer, and that of each backfill.
--
--   state        saved                the table has the state under that batch saved in it
--                in its commit        no run has looked since the batch: its commit says the
--                                     state, and is younger than half the time that its table
--                                     keeps its log for. Nothing is to be done
--                due                  the commit is older than that half: save-state --due
--                                     saves it, and so does a vacuum of its table
--                past its log         the commit is older than the table keeps its log for, and
--                                     no run has looked: it is out of the log at the first
--                                     checkpoint since, and then the state is only in the
--                                     control plane. to_save says so, or saves it
--                control plane only   a run looked, and the commit was out of the log: the
--                                     state is in the control plane and nowhere else, until
--                                     the next batch of the sequence
--                lost                 a run looked, the commit was out of the log, and the
--                                     control plane did not have that batch as the last
--                unreadable           what the table has saved, or the commit, is not what
--                                     this version of the engine reads
--   batch_seq    the last batch that the control plane has of the sequence, which the state is
--                under; committed_at, when it was committed, by the clock of the control plane
--   keeps_log    for how long the tables of that batch are taken to keep their logs: the least
--                of what the last run that looked at each found, and thirty days, which is what
--                Delta keeps one for unless the table says otherwise, where none has looked
--   due_at       when the commit is, or was, older than half of that; leaves_log_at, older than
--                the whole of it
--   looked_at    when a run last looked at the sequence under that batch, by which run, in
--                which table, and what it found: the batch that the table has as the last of
--                the sequence, which is that one unless the state is lost; the version of the
--                table at which the state was said, where that run said it; and what the state
--                was taken from
--   to_save      the command that saves the state, or says that its commit is out of the log,
--                where the state is due or past its log; null in every other state: one that is
--                only in the control plane is said in the commit of the next batch of its
--                sequence, and of one that is lost or not read the next run of the sequence
--                says what it finds, with the command for it
CREATE VIEW observability.saved_states AS
WITH sequence AS (
    SELECT source_id || '/' || layer AS txn_app_id,
           NULL::text                AS backfill_id,
           last_committed_batch_seq  AS batch_seq
      FROM control.source_state
    UNION ALL
    SELECT txn_app_id, backfill_id, last_committed_batch_seq
      FROM control.backfill
     WHERE last_committed_batch_seq IS NOT NULL
), last AS (
    SELECT batch.txn_app_id,
           batch.source_id,
           batch.layer,
           sequence.backfill_id,
           batch.batch_seq,
           batch.committed_at,
           COALESCE((
               SELECT min(known.keeps_log_ms)
                 FROM jsonb_array_elements(batch.outputs) AS output
                CROSS JOIN LATERAL (
                    SELECT said.keeps_log_ms
                      FROM control.saved_state said
                     WHERE said.table_name = output ->> 'table'
                     ORDER BY said.saved_state_id DESC
                     LIMIT 1
                ) known
           ), 2592000000) * interval '1 millisecond' AS keeps_log
      FROM sequence
      JOIN control.ingestion_batch batch USING (txn_app_id, batch_seq)
     WHERE batch.status = 'COMMITTED'
       AND jsonb_array_length(COALESCE(batch.outputs, '[]'::jsonb)) > 0
)
SELECT last.source_id,
       last.layer,
       last.backfill_id,
       last.txn_app_id                              AS sequence,
       CASE WHEN looked.outcome IS NOT NULL THEN looked.outcome
            WHEN last.committed_at < now() - last.keeps_log THEN 'past its log'
            WHEN last.committed_at < now() - last.keeps_log / 2 THEN 'due'
            ELSE 'in its commit' END                AS state,
       last.batch_seq,
       last.committed_at,
       last.keeps_log,
       last.committed_at + last.keeps_log / 2       AS due_at,
       last.committed_at + last.keeps_log           AS leaves_log_at,
       looked.recorded_at                           AS looked_at,
       looked.run_id                                AS looked_by_run,
       looked.batch_seq                             AS looked_at_batch,
       looked.table_name                            AS table_path,
       looked.said_at_version,
       looked.taken_from,
       CASE WHEN looked.outcome IS NULL
                 AND last.committed_at < now() - last.keeps_log / 2
            THEN 'save-state --source ' || last.source_id
       END                                          AS to_save
  FROM last
  LEFT JOIN LATERAL (
      SELECT saved.*
        FROM control.saved_state saved
       WHERE saved.txn_app_id = last.txn_app_id
         AND saved.batch_seq >= last.batch_seq
       ORDER BY saved.saved_state_id DESC
       LIMIT 1
  ) looked ON true;

GRANT SELECT ON observability.saved_states TO ingest_reader;
