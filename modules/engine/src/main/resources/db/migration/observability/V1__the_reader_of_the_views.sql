-- The schema of the views that lineage and observability are read by (discovery §17, P11.5).
--
-- The bootstrap makes it, owned by ingest_migrator, as it makes control and delta_coordination,
-- and makes the role that reads it, ingest_reader. The views come in the migrations after this
-- one. A view reads the tables that it names with the privileges of its owner, who owns the
-- tables of the other two schemas too: ingest_reader is given the views alone, and has nothing
-- in control or in delta_coordination.

GRANT USAGE ON SCHEMA observability TO ingest_reader;
