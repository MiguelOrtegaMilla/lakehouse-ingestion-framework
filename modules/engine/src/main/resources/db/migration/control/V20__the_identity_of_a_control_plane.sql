-- The identity of a control plane (ADR-0037 §8).
--
-- The state of a sequence is kept in its table, and the control plane has a copy of it. A
-- table says which control plane said its state, so that one that was made anew over a lake is
-- told from the one that wrote it: a run of another control plane is refused, and
-- `recover-state` is what takes a table over, by an operator who says why.
--
-- The identity is made here, once: with the schema, on a database that is new, and by this
-- migration on one that was there, which is the control plane that it was and has a name from
-- here on. No migration after this one changes it, and `migrate` run again leaves it.
--
-- It does not tell a control plane from a copy of itself: a database restored from a backup
-- has the identity of the original. What tells those two apart is the run that a state names
-- (ADR-0037 §8), and nothing here.
CREATE TABLE control.control_plane (
    singleton boolean     PRIMARY KEY DEFAULT true CHECK (singleton),
    id        uuid        NOT NULL DEFAULT gen_random_uuid(),
    -- When it was made: a control plane that is later than the first commits of the tables
    -- that it is pointed at was made over them, which is what an operator looks for.
    made_at   timestamptz NOT NULL DEFAULT now()
);
INSERT INTO control.control_plane DEFAULT VALUES;

-- The engine reads it, to say it with the state of each batch. It is not the engine's to give,
-- to change or to drop.
GRANT SELECT ON control.control_plane TO ingest_control;

UPDATE control.schema_version SET version = 20;
