-- The leases that an erasure waits for (ADR-0035, ADR-0033 §1).
--
-- An erasure deletes the rows of the keys that it is given from the tables of its source, of
-- Bronze and of Silver, and no row of the person is to come back to them behind it: it holds
-- the lease of every sequence of its source, the regular one of Bronze, which is that of its
-- row, that of Silver and those of its backfills, so that none of them plans a batch, or
-- finishes one, while it deletes. And a table that several sources write is written under it
-- by the others: an append under a `MERGE` that deletes fails it, whatever it deletes by, so
-- an erasure holds the leases of the sequences of those sources too, as the last attempt of a
-- compaction holds those of its writers.
--
-- It takes them as a compaction does: marked, each, and taken as it comes free (V13). Until
-- now only the lease of the runs of a source into Silver was waited for, which is all that a
-- compaction asks for. An erasure waits for those of the runs into Bronze and of the backfills
-- besides: so the lease of any sequence may be waited for, and that of the compaction of a
-- table still may not, which is asked for and never waited for.
ALTER TABLE control.source_lease
    DROP CONSTRAINT waited_for_of_the_runs_of_a_source_into_silver,
    ADD CONSTRAINT waited_for_of_a_sequence CHECK (
        (waiting_run_id IS NULL AND marked_at IS NULL) OR lease_key !~ '^compaction:'
    );

UPDATE control.schema_version SET version = 19;
