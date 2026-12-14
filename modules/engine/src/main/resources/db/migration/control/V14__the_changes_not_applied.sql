-- What rows_late counts, from P12.0 on (ADR-0032 §6, as built in P12.0; discovery §17, P12.0).
--
-- rows_late (V11) counts what the MERGE of a range of Silver was given, less what it added and
-- changed. Until P12.0 those were the changes that were not after the row that Silver had of
-- their key, which came late. From P12.0 on, a change whose values are those of its row is given
-- and not applied either, and is in the same count: no metric of Delta tells the two apart.
--
-- The column keeps its name: the views of observability V3 and V4 read it by it, and they are
-- applied after every migration of this schema, so that a column renamed here would fail them
-- on a database that has none of them yet. What reads the count, the engine and the view of the
-- runs (observability V5), names it rows_not_applied; this says what it counts, where the column
-- is.

COMMENT ON COLUMN control.ingestion_run.rows_late IS
    'Of a run into Silver: the changes that its MERGE was given and did not apply, because the '
    'row of their key was after them (they came late) or had their values already. Read as '
    'rows_not_applied by the engine and by observability.runs. None in a rebuild, which writes '
    'every change, and in a run into any other layer (ADR-0032 §6).';

UPDATE control.schema_version SET version = 14;
