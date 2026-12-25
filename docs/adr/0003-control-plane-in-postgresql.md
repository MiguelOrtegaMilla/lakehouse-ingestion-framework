# ADR-0003 — Control plane in PostgreSQL

| | |
|---|---|
| **Status** | Accepted (D2, 2026-09-25) |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0005](0005-batch-wal-and-idempotent-writes.md), [ADR-0006](0006-source-leases-with-epoch-fencing.md) |

## Context

The engine keeps operational metadata next to the data it writes:
- incremental state (watermarks, processed files);
- source leases;
- the batch write-ahead log;
- the run audit trail;
- configuration snapshots.

Several instances, possibly on different machines or clusters, read and write it concurrently.

## Decision

The control plane lives in **PostgreSQL** (database `ingestion_control`, schema `control`), with schema migrations managed by Flyway. Data, quarantine and the Delta log stay in the lake.

**This is not a workaround for the local filesystem.** The reasons below hold identically on S3, ADLS or GCS, and in managed platforms:

| Need | Why a transactional RDBMS is the right tool | Why Delta tables are not |
|---|---|---|
| **Leases need compare-and-set** (`UPDATE … WHERE holder IS NULL OR expires_at < now() RETURNING epoch`) | Single-row atomic conditional update, server clock, sub-millisecond | Delta has no row-level CAS; the closest thing is a whole-table optimistic commit, far too coarse for a lock, and conflict-prone under contention |
| **One atomic transaction across watermark + batch + run** | A single `COMMIT` over three rows in three tables | Delta commits are atomic **per table**; three tables mean three commits, so a crash between them leaves the state inconsistent. Multi-table transactions are only emerging through catalog-managed tables. |
| **Operational queries** (joins across runs, batches, leases, freshness views, dashboards) | Indexed, relational, cheap point lookups; Grafana reads it natively | Small-row, high-frequency point reads and updates are the worst workload for a columnar table format (small files, log growth, frequent compaction) |
| **Many concurrent small writers** (every instance writes audit rows) | Row-level concurrency is the RDBMS's core competence | Every audit row would be a commit to a shared table: pure contention |

**Industry precedent.** Airflow (metadata DB), Airbyte (config/state DB on PostgreSQL), Dagster, Hive Metastore, and the catalogs that coordinate table formats (Unity Catalog, Nessie, Polaris) all keep this kind of state in a transactional service, next to the lake rather than inside it.

**Placement.** In the local profile, one PostgreSQL 17 container hosts:
- the source database;
- `ingestion_control`, with schema `control` (this ADR) and schema `delta_coordination` (ADR-0004).

Separate roles:
- the source role is read-only;
- the control role reads and writes `control`;
- the coordination role reads and writes only the coordination tables.

In production these would be separate instances. The coordination store sits on the commit path and needs the stricter availability.

*As built (P4.2 to P4.6, reviewed in P4.7, 2026-11-18):* migration V1 of the schema `control`, the command `migrate`, and `ControlDatabase` with the repositories that run on it.

- **The tables of V1** are `ingestion_run`, `ingestion_batch`, `source_state`, `source_lease`, `config_snapshot` and `schema_version`. The rest of the model comes with the phases that use it, each in a migration of its own: a migration that is merged is not edited.
- **What the database guarantees, whatever the code does.** A run that is not `RUNNING` and a batch that is not `PLANNED` cannot be changed, by a trigger, whoever asks. At most one batch of a sequence is planned. The holder of a lease is a run that exists. A row cannot say of itself what cannot be: a run that is running and finished, a batch that is committed by no run. The names of the statuses, layers, kinds of run and classes of failure are those of the model, held to it by a test.
- **The engine checks the version of the schema when it opens its connection, and migrates nothing.** `migrate` applies the migrations as the role that owns the schemas, with a password that is in no profile. The build forbids Flyway to `engine`.
- **`ControlDatabase` is a pool of two connections**: one for the run, one for the heartbeat of its lease. Several runs in one process would share them, and a heartbeat that waits for a connection is a renewal that is late: how many runs a process has at once, and with how many connections, is P5's to settle.
- **The repositories are functions on a connection**, with no interface over them: whoever calls them decides what is one transaction. They are tested against a real PostgreSQL, as the role of the engine.
- **The JSON that is stored is read back by the safe reader of the configuration** (`StoredJson`), and the engine has no JSON parser of its own: the one that circe has was refused by the dependency review, and its fixed versions are built for a Scala newer than the build's (discovery §17, P4.4).

*Updated in P12.0 (decided 2026-12-16):* **the schemas are migrated with every run stopped, and `migrate` sees to it.**

A run works in batches and ends; no version of the engine is built to work beside another on one control plane. What made it worth a check: a process of the version before, still running after V14, could have finished a batch whose commit the new version made, and recorded as late every change that was not applied, those with the values of their row among them. The rows were right, and the audit trail was not, for good.

- **`migrate` refuses while a lease is held**, before it touches any of the three schemas, and ends in 3 (discovery §14.1). It asks only where there is anything to apply. A lease is what says that a run is alive: the `RUNNING` of a run that died stays until the next run of its source, and would have it refused for ever.
- **No lease is taken from then until the last schema is migrated** (`MigrationLock`): an advisory lock of the database of the control plane, which `migrate` has alone on a connection of its own, over the three schemas, whichever database the coordination is in. The transaction that takes a lease has it shared. It asks for it and does not wait: it may have read a table that a migration is to alter, and the two would wait for each other on connections that the database does not relate. And it is no lock on the table of the leases, which V13 altered: `migrate` would have waited for itself.
- **Each lease is taken on condition of the version of the schema**, read under that lock, and not only when the process connects: a process that chains runs, or that was starting, takes none once the schema is at another version.
- **And so is a lease told to the run that asks for it again** (*as built P12.8*, found by the review in a clean session). A run that did not hear what the transaction of its lease did asks again, and is told what that one wrote (`LeasedRun.open`). That path took the lock of no migration and looked at no version: between the two askings the lease may have run out, with nothing then in the way of `migrate`, and the run would have gone on, its lease renewed, over schemas that its process was not built for. It asks under the lock, as the first asking did (`MigrationLock.enterAgain`): while the schemas are migrated it is told of no lease and tries again (3), and once they were it ends for good (4). It has read and written nothing by then, and the run that takes its lease next ends what its first asking left.
- **Known limits.** A process that is frozen for longer than its lease, and that nobody took the lease of, is taken for one that died, and goes on with its run if it wakes. And the engine of before P12.0 does not take the lock, nor look at the version again: for the migration to V14, the guide asks for its processes to be stopped. What one that was not would record is refused by V14 itself: the changes that came late are said beside all that were not applied, or not at all. The run ends with its batch planned, and the next run of the source commits it.

| Alternative | Why not |
|---|---|
| Migrations that the version before can work beside (expand, then contract) | What a service that cannot stop needs. Each change would be two releases, and each of them tested beside the other, for an engine whose runs end |
| A trigger that puts right what the version before writes | Decided against: code for a coexistence that is not supported |
| The sessions that are open on the database | They would tell a process that is starting as well. A connection whose machine is gone stays for as long as TCP takes to notice, and the role that migrates would need to see the sessions of others |
| To document it alone | Nothing says so to who forgets |

## Alternatives

| Option | Verdict |
|---|---|
| Delta tables for state and audit | Rejected: see the table above. Still fine for *exporting* audit to the lake for analytics (future). |
| Files (one JSON per source) | No CAS, no multi-object atomicity, no queries. Rejected. |
| etcd / ZooKeeper for leases + a DB for audit | Two new infrastructure components for no gain over PostgreSQL. Rejected. |
| Embedded DB (H2/SQLite) | Cannot be shared by several processes or machines. Rejected. |

## Consequences

- There is no single transaction spanning data and state. That is solved by the WAL + idempotent-write protocol (ADR-0005), a trade-off worth being able to explain.
- The audit trail is queried through JDBC/SQL, not Spark. Joined views (`v_table_commits`) link runs to Delta versions.
- PostgreSQL becomes a hard dependency of every run. It already is one, as a source and as the commit coordinator.
