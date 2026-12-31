-- What the table of a sequence had of it when its state was reset (ADR-0037 §7).
--
-- The control plane is a copy of what a table says of the sequences that write it, and a run
-- plans only where its table is at the batch that the control plane left it at: the last batch
-- that it committed with an output there. A table that has less was lost, replaced, or put
-- back from a copy, and the run is refused until an operator resets the state of the source,
-- which is the operator answering for the table as it is.
--
-- That answer is kept here, with the change that it is part of: where the table was, and the
-- last batch of the sequence that it had, by its transaction, asked under the lease of the
-- action. Later runs hold the table to it, until a batch is committed with an output there.
-- The state after the change stays what `after` is, and nothing else.
ALTER TABLE control.state_change_log
    ADD COLUMN table_uri         text,
    -- The last batch of the sequence in the table. Null with a `table_uri`: the table had no
    -- batch of the sequence, or was not there.
    ADD COLUMN table_transaction bigint CHECK (table_transaction >= 1),
    -- A change that says nothing of its table says no transaction of it: those of before this
    -- version, which hold no table to anything.
    ADD CONSTRAINT state_change_log_table_seen
        CHECK (table_transaction IS NULL OR table_uri IS NOT NULL);

UPDATE control.schema_version SET version = 21;
