-- What a commit may change, and the base that it names (ADR-0026).
--
-- A writer may shape what it commits against a version of the table, its base, and another
-- writer may change the table after that version and before the commit: a column added, a type
-- widened, a property set. Delta checks the commits after the version that its own transaction
-- read, and not those before it. From here on every entry records whether its commit may change
-- the metadata or the protocol of the table, read by the LogStore from the lines of the commit,
-- and a claim that names a base takes its version only where no entry after the base may have.
--
-- The check is part of the transaction that takes the version. It needs no lock: once the
-- version before is taken, the entries below it are what they will be, since a version is
-- taken only after the one before it, and the commit path cannot update these columns.

-- Whether the commit has a metaData or a protocol line, or a line that the LogStore does not
-- know: true; whether it has none: false. None, for an entry made before this migration, which
-- a claim takes as "may have changed" (fail closed).
--
-- The base that the commit named: the version that what it commits was shaped against, or -1
-- where there was no table. None, for a commit that named none.
ALTER TABLE delta_coordination.commit_entry
    ADD COLUMN changes_metadata boolean,
    ADD COLUMN based_on         bigint,
    ADD CONSTRAINT based_on_before_version CHECK (based_on >= -1 AND based_on < version);

-- An entry taken from here on says what its commit may change. The constraint is not checked
-- against the entries that are there (NOT VALID), which say nothing. It is what a LogStore of
-- the version before this one meets if it is still running when this migration is applied: its
-- claims are refused, and it commits nothing more, where it would have gone on with entries
-- that say nothing, and that every writer that names a base would be refused for. An entry of
-- then that is completed now is not held to it.
ALTER TABLE delta_coordination.commit_entry
    ADD CONSTRAINT changes_metadata_said CHECK (changes_metadata IS NOT NULL OR complete) NOT VALID;

-- Nothing to grant. The commit path inserts both columns with the INSERT that it has, and may
-- update only complete and completed_at (V1): what a commit may change, and the base that it
-- named, are never rewritten.

UPDATE delta_coordination.schema_version SET version = 6;
