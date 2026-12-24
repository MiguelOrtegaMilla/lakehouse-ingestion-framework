-- Nobody forgets an epoch: the application that numbers its writers again takes its numbers up
-- from the epochs that are in force here (ADR-0036).
--
-- V4 had the maintenance role forget the epochs of a key, for when the application that numbers
-- the writers of that key starts its numbers again, as a control plane that is made anew does:
-- its writers are refused until then, which is fail closed. But a row that is deleted takes
-- away all that kept out the writers of before. One that held the epoch 12, and was stopped
-- inside a commit, is in turn again as soon as the new numbers come to 12; and one that took
-- an epoch and was stopped before it announced it announces it into a key with no row, or with
-- a lower one, and is in force. Nothing that this schema has tells either from the writer whose
-- turn it is: an epoch is a number under a key.
--
-- So an epoch in force is not deleted by anybody but the owner of the schema, and what mends
-- the refusal is on the other side: the application raises its own numbers to the epoch that is
-- in force here, and goes on from there (for the engine, `maintain-table align-epochs`, which
-- raises the epoch of a lease of its control plane). Every writer of before then holds an epoch
-- below the one in force, for good.
REVOKE DELETE ON delta_coordination.writer_epoch FROM ingest_maintenance;

-- An epoch in force is of the writer that announced it, and of no other.
--
-- Until now an epoch was a number under a key, and whoever named the number that was in force
-- was in turn. Two writers name one number when the application that numbers them does not
-- number them one by one: the writers of a control plane that was made anew, which count up
-- from 1 on their own while each is refused, come to the epoch in force of a writer of the
-- control plane of before, and were in turn beside it; and so was a writer of before that took
-- the number after the one in force and had not announced it, beside the writer of after that
-- takes the same.
--
-- From here on an announcement says which run makes it, and the row keeps it. An announcement
-- of the epoch that is in force is the same announcement again for the run that made it, as
-- after a reply that was lost, and is refused to any other. A claim that names an epoch takes
-- its version only while that epoch is in force and was announced by its own run. So under
-- one epoch of one key there is one writer, whoever gave it the number.
--
-- An epoch that was announced before this migration says no run: it is of no writer that
-- claims from here on. Migrations are applied with every run stopped, and the next run of a
-- key takes the epoch after it.
ALTER TABLE delta_coordination.writer_epoch ADD COLUMN announced_by uuid;

-- Whoever asks, and whatever it sets: the writer of an epoch changes only with a later epoch.
CREATE FUNCTION delta_coordination.refuse_another_writer() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the epoch % in force under % is of the writer that announced it: it is not given to another',
        OLD.epoch, OLD.epoch_key
        USING ERRCODE = 'check_violation';
END;
$$;

REVOKE ALL ON FUNCTION delta_coordination.refuse_another_writer() FROM PUBLIC;

CREATE TRIGGER writer_epoch_keeps_its_writer
    BEFORE UPDATE ON delta_coordination.writer_epoch
    FOR EACH ROW WHEN (NEW.epoch = OLD.epoch AND NEW.announced_by IS DISTINCT FROM OLD.announced_by)
    EXECUTE FUNCTION delta_coordination.refuse_another_writer();

GRANT UPDATE (announced_by) ON delta_coordination.writer_epoch TO ingest_coordination;

-- The operation is recorded here as the others are, with who asked and why: it is of a key of
-- epochs, and of no table. Its row is written before the application changes its numbers, which
-- are in another database: the two are not one transaction, and a change of them that is not
-- recorded is the worse of the two things that a failure between them can leave.
--
-- Its detail: the epoch in force under the key (`epoch`), which the application numbers the
-- writers of the key from, and the number that it had come to (`numbered_from`).
ALTER TABLE delta_coordination.maintenance_log
    ALTER COLUMN table_uri DROP NOT NULL,
    ADD COLUMN epoch_key text CHECK (epoch_key ~ '\S'),
    DROP CONSTRAINT maintenance_log_operation_check,
    ADD CONSTRAINT maintenance_log_operation_check
        CHECK (operation IN ('adopt', 'readopt', 'reset', 'collect_temps', 'align_epochs')),
    ADD CONSTRAINT of_a_table_or_of_a_key CHECK (
        (operation = 'align_epochs') = (epoch_key IS NOT NULL)
        AND (operation = 'align_epochs') = (table_uri IS NULL)
    );

GRANT INSERT (epoch_key) ON delta_coordination.maintenance_log TO ingest_maintenance;

UPDATE delta_coordination.schema_version SET version = 7;
