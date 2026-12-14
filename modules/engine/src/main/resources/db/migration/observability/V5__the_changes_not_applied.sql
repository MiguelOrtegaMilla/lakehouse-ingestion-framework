-- The changes that the MERGE of a batch of Silver did not apply, by a name that says so
-- (ADR-0032 §6, as built in P12.0).
--
-- observability.runs read control.ingestion_run.rows_late as rows_late, which counted the
-- changes that came late, and from P12.0 counts those that were their row already as well
-- (control V14). The column of the view is renamed in its place: its grant stays, and nothing
-- else of the view changes.

ALTER VIEW observability.runs RENAME COLUMN rows_late TO rows_not_applied;

COMMENT ON COLUMN observability.runs.rows_not_applied IS
    'Of a run into Silver: the changes that its MERGE was given and did not apply, because the '
    'row of their key was after them (they came late) or had their values already. None in a '
    'rebuild and in a run into any other layer (ADR-0032 §6).';
