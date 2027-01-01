# Architecture

What the framework is made of, and why, in one read. Each part ends where the full reasoning is: a decision record ([`docs/adr/`](../adr/README.md)), or the [discovery document](00-architecture-discovery.md), which is the history of how each decision was reached, phase by phase, and is not needed to follow this one.

## What it is

A batch ingestion engine on Apache Spark and Delta Lake. A source, a table of a relational database or files dropped in a directory, is one YAML file; the engine takes it to a Bronze table as it was sent, and from there to a Silver table with one row for each key, typed, named and masked. Gold, the business logic of each use, is out of scope on purpose.

Two things were asked of it beyond loading data, and the design follows from them:

- **A run may die at any moment**, and the next one leaves the tables and the state as if it had not.
- **Several processes run at once**, on one source by mistake and on one table on purpose, and no commit, row or count is lost or written twice.

**Scope of what is shown.** Everything here is built and tested on one machine: several processes of the engine, Spark in local mode, Delta tables on a local disk (`file://`), and one PostgreSQL. The design keeps what it coordinates in PostgreSQL, and not in a JVM, a machine or the clock of a client ([ADR-0011](../adr/0011-storage-profiles.md)), so that it is not a design of one machine; but that is said, and not shown: a Spark cluster over object storage (`s3a://`) and two clusters in a cloud are later phases (E1 and E2 of [the plan](00-architecture-discovery.md#17-revised-phase-plan)), and are not claimed.

## The parts

```mermaid
flowchart LR
  subgraph Sources
    PG[(Table of a database)]
    FS[/Files in a landing directory/]
  end
  Y[sources/*.yaml · profile] --> CLI
  subgraph App["A process for each run, any number at once"]
    CLI[CLI: one command, one exit code] --> ENG[Engine]
    ENG --> CON[Connector: plan, read]
    ENG --> WR[Writers: Bronze append · Silver MERGE]
    WR --> DL[Delta Lake transaction]
    DL --> LS[PostgresLogStore]
  end
  subgraph PGC["PostgreSQL"]
    CP[(control: runs · batches · state · leases)]
    CO[(delta_coordination: one entry a commit)]
    OB[(observability: views)]
  end
  subgraph Lake["Delta tables on the lake"]
    B[(Bronze)]
    S[(Silver)]
    Q[(Quarantines)]
  end
  PG --> CON
  FS --> CON
  ENG <-->|lease, plan, state, audit| CP
  LS <-->|takes version N| CO
  LS -->|publishes N.json| Lake
  WR -->|data files| Lake
  CP -.-> OB
  CO -.-> OB
```

There is no server and no scheduler. A run is a process that something else starts (cron, an orchestrator, a person), does one thing, and says how it went by its exit code: 0 done, 2 another run holds the source, 3 try again later, 4 not until something is changed, 5 the data, 70 a bug ([the contract](00-architecture-discovery.md#141-exit-codes-the-contract-with-the-orchestrator), [ADR-0022](../adr/0022-the-classification-of-failures-and-the-retries-of-a-run.md)).

**Two stores, and what each is for.** The lake has the data, as Delta tables. PostgreSQL has everything that has to be decided by one writer at a time: who runs a source, what a batch is, where a source has got to, which process took a version of a table. PostgreSQL is there because those are transactions between processes, which a table format on a file system does not give ([ADR-0003](../adr/0003-control-plane-in-postgresql.md)); it would be there in a cloud too.

Four mechanisms keep the two consistent. Each protects one thing:

| Mechanism | What it protects | Where | Record |
|---|---|---|---|
| **Lease of a source**, with an epoch | One run at a time moves the state of a source and a layer, and a run that lost its turn commits nothing | `control.source_lease`; the epoch in every commit | [0006](../adr/0006-source-leases-with-epoch-fencing.md), [0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md), [0036](../adr/0036-the-epochs-of-another-control-plane-are-taken-up.md) |
| **Write-ahead log of batches**, and Delta's idempotent write | A batch is in its table once, however many runs try it | `control.ingestion_batch`; `txnAppId` and `txnVersion` in the Delta log | [0005](../adr/0005-batch-wal-and-idempotent-writes.md) |
| **PostgresLogStore** | One writer makes version N of a table, on storage that cannot say so itself | `delta_coordination.commit_entry` | [0004](../adr/0004-postgresql-coordinated-delta-logstore.md) |
| **Delta's optimistic concurrency** | A commit is not made wrong by one that went in beside it | The Delta log | [0010](../adr/0010-concurrent-write-conflict-handling.md) |

## A run

```mermaid
sequenceDiagram
  autonumber
  participant R as Run (one process)
  participant C as control (PostgreSQL)
  participant S as Source
  participant T as Delta table
  R->>C: take the lease of source/layer (epoch + 1)
  Note over R,C: held by another run: end in 2
  R->>T: announce the epoch to the LogStore
  R->>C: a batch left PLANNED by a run that died?
  alt there is one
    R->>T: does the table have batch n?
    Note over R,T: yes: commit the state, read nothing · no: run its plan again, as written
  else none
    R->>S: plan the next batch (a window of the source's clock, or a list of files)
    R->>C: write the plan down: batch n, PLANNED
  end
  R->>S: read what the plan says
  R->>T: write under (sequence, n): a second write of n adds nothing
  R->>C: one transaction: state, batch COMMITTED, run SUCCEEDED, if the epoch is still this run's
```

The run and the batch are different things ([ADR-0005](../adr/0005-batch-wal-and-idempotent-writes.md)). A **run** is an attempt, with an id of its own (a UUIDv7, made in the process, which sorts by time). A **batch** is a piece of data: a window of time or a set of files, numbered by the control plane in the **sequence** of its source and layer. Being idempotent is a property of the batch: its number goes into the Delta commit, and Delta refuses a number that the table already has from that sequence. So the two steps that cannot be made one, writing the rows and moving the state, do not have to be: whichever of them the process dies between, the next run asks the table and finishes the batch.

What a batch reads is decided when it is planned, and never by what it happened to read. An incremental load reads a window of the source's own clock that ends a margin before its present, so that a transaction still open is read by the batch after ([ADR-0020](../adr/0020-the-watermark-of-an-incremental-load.md)); a file source reads the list of files that its plan names, each by its path, size and time ([ADR-0018](../adr/0018-a-run-gives-up-a-batch-whose-source-changed.md)).

**Silver is the same protocol**, on a sequence of its own with its own lease ([ADR-0028](../adr/0028-the-silver-of-a-source.md)). Its source is the Bronze table, and its state is the last version of Bronze that it has: a batch reads a range of versions as Delta's change data, keeps the last image of each key, types and masks it, and merges it by key with a guard of order, so that an older change never overwrites a newer row. Nothing in the engine is special to a layer: a lease, a plan, a write under a number, one transaction.

## A commit

Delta needs the storage to refuse a second writer of the same version of a table. A local file system does not, and neither does S3 with Delta's default LogStore for it, by Delta's own documentation and code ([ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md) §1.2): two writers each see version N free, each write it, and one commit is replaced by the other with no error to either. On a local disk this was measured before anything was built ([the RED spike](../spikes/logstore-red.md)): commits that their writers were told had succeeded were lost. On S3 it was read, and not run.

```mermaid
sequenceDiagram
  autonumber
  participant W as Writer
  participant P as delta_coordination (PostgreSQL)
  participant L as _delta_log
  W->>P: is the entry of N-1 complete? (if not, finish it first)
  W->>L: write the commit to a temporary file
  W->>P: INSERT entry (table, N), with the epoch and the run
  Note over W,P: the primary key decides: one writer has N, the other is told to try N+1
  W->>L: publish N.json from the temporary file, atomically
  W->>P: mark the entry complete
```

`PostgresLogStore` is an implementation of Delta's `LogStore` interface, the same extension point and the same protocol family as Delta's own `S3DynamoDBLogStore`, with PostgreSQL as what says who has a version ([ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md)). A writer that dies after its entry and before its file is finished by the next writer or reader, from the temporary file; a table that was written around the LogStore is marked and refused until an operator has looked at it. It is a module of its own, with no dependency on the rest of the engine.

The same claim is where the engine holds a commit to more than a version, by what the entry names (the epoch and the base) and by what the LogStore reads in the commit before it claims (the counts): the **epoch** of the lease it was made under, refused once a later run has announced its own, and of the run that announced it ([ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0036](../adr/0036-the-epochs-of-another-control-plane-are-taken-up.md)); the **version of the table** that its rows were shaped against, refused if the schema moved since ([ADR-0026](../adr/0026-a-commit-names-the-version-its-rows-were-shaped-against.md)); and the **counts** that its run said, refused if the commit has others ([ADR-0032](../adr/0032-a-commit-is-held-to-the-rows-that-its-run-counted.md)). Whatever several writers could do to one another is refused there, at the one point that all of them pass.

## The decisions that shape the rest

**A source is configuration, validated whole before anything is touched** ([ADR-0007](../adr/0007-metadata-format.md)). YAML in git, one file a source and one profile for where it runs; a field that is not known is an error, a secret is a reference and never a value, and every run records the hash of the configuration it ran with. A change that the data already ingested cannot follow, another key or another table, is found by comparing two of them, and refused with what to do.

**A connector plans and reads; the engine does the rest** ([the contract](00-architecture-discovery.md#12-engine-and-connector-contract)). A connector says what the next batch is, as a plan that can be written down and read again, and reads it into a DataFrame. Leases, the log of batches, the write, the quarantine, the retries and the audit trail are the engine's, once, for every kind of source: a new kind is a connector, and no change to the engine. Two are built, files (CSV, JSON, Parquet) and JDBC.

**Bronze keeps what was sent; Silver makes it usable; neither has business logic** ([ADR-0008](../adr/0008-layer-responsibilities.md)). Bronze is append-only, with the types of the source, or text for CSV and JSON, and the columns that say where a row came from. Silver holds the state of each key now. What Bronze cannot parse, and what Silver cannot type, goes whole to a quarantine table beside it, which a command reads, and a source says how much of that a batch may have before it fails.

**A source that changes is held to its table by a policy of its own** ([ADR-0025](../adr/0025-the-schema-policy-of-a-source.md)). For a new column, one that is missing and one whose type changed, the source says: add, rescue, set to null, widen or fail. The decision is made without touching the table and applied in the commit of the rows, and a rename is an alias that the source declares, since nothing in the data tells it from a column dropped and another added.

**What an operator does is a run, under the same lease** ([ADR-0021](../adr/0021-operator-actions-and-backfills.md)). Giving a batch up, resetting the state, reading files again, loading a stretch of history: each is audited with who asked and why, and cannot meet a run of the source halfway. A backfill is a sequence of its own, and runs beside the regular load of the same table.

**The engine maintains every table that it writes** ([ADR-0031](../adr/0031-a-compaction-beside-ingestion.md), [0033](../adr/0033-how-a-compaction-takes-the-leases-of-its-writers.md), [0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md), [0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)). `compact`, `vacuum`, `expire-quarantine` and `erase` are runs too, beside the runs that write, each under a lease of its table. Two of them take the leases of the writers as well: a compaction of a table that a `MERGE` writes, in its last attempt, and an erasure, always. `erase` deletes the rows of a person by key from Silver, from Bronze and from what Silver set apart, with the keys in no log, commit or row of the control plane, and the views say until when a table still has the bytes. What Bronze rejected is text that no key tells: it goes by its age, with `expire-quarantine`.

**A failure is classified once, where the run ends** ([ADR-0022](../adr/0022-the-classification-of-failures-and-the-retries-of-a-run.md)). What may pass is tried again from where the run is durable, within a budget of time; what will not pass ends at once, in a code that says so, with a message that says what to do. A run whose last answer from PostgreSQL was lost reads its own row before it says how it ended.

## Where the data and the state are

| Where | What | Written by |
|---|---|---|
| `control` (PostgreSQL) | Runs and the configuration each ran with; batches, with their plans; the state of each sequence (watermark, cursor, files taken); leases; backfills; what an erasure, a compaction and a vacuum did. Rows are added and ended, and not rewritten | The engine, as one role with no DDL |
| `delta_coordination` (PostgreSQL) | One entry for each commit of each table; the tables that the LogStore knows, and those it refuses; the epoch in force of each lease; the log of what an operator mended | The LogStore, as another role; what an operator mends (`maintain-table`), as a third |
| `observability` (PostgreSQL) | Views of the two above, read by a role that reads nothing else: `runs`, `batches`, `table_versions`, `files`, `commits`, `freshness`, `runs_in_flight`, `compactions`, `paused_sources`, `vacuums`, `deletions`, `saved_states` | Nobody: they are views |
| Bronze tables | The rows of a source as sent, with `_run_id`, `_batch_seq`, `_ingested_at`, `_source_id`, the file of a row with its size and its time for files (`_source_file`, `_source_file_size`, `_source_file_modified_at`), and `_rescued_data` for what of a record did not fit its columns | A run, by append |
| Silver tables | One row for each key, with `_source_order`, `_bronze_version`, `_is_deleted`, `_deleted_at`, and the run and batch that last wrote it | A run, by `MERGE` |
| Quarantines | What a batch set apart, whole, with why; kept for as long as its source says | A run |

**Lineage** is those columns and views: a row says its run and its batch; a batch says what it read (a window, or files) and which version of which table it made; a version of a table says the run that committed it ([how to read them](../operations/running-a-source.md)). It is of rows and batches, and not of columns.

The schemas are changed by migrations alone, applied by a command (`migrate`) as a role that no run is, with every run stopped ([ADR-0013](../adr/0013-application-security-baseline.md)). What can go wrong with the data and the secrets, and what stops it, is in [the threat model](../security/threat-model.md).

## The code

| Module | What it has | Depends on |
|---|---|---|
| `core` | The model of a source and of a profile and their validation; what a run, a batch and a state are; how a window of time and a batch of files are planned: no Spark | nothing |
| `delta-pg-logstore` | `PostgresLogStore` and its coordination store. Usable by itself, by any Delta writer | Delta's storage interface |
| `engine` | The protocol of a run, the connectors, the writers of Bronze and Silver, the repositories of the control plane, the maintenance | `core`, `delta-pg-logstore` |
| `cli` | One `Main`: arguments, wiring, exit codes | `engine` |
| `integration-tests` | Every test that needs PostgreSQL, Delta or a process of its own | all |

The build fails on a library that a module is not to have (Spark in `core` or in the LogStore, which depends on no other module either), on a cycle between the packages of `core` or of `engine`, and on production code that no command reaches ([ADR-0012](../adr/0012-module-structure.md)). I/O is at the edges: what a batch is and what a policy decides are functions of values, tested without a session.

## How it is shown

What is claimed is shown against the real thing: the tests run against a real PostgreSQL, real Delta tables and real files, and a fault is the real thing broken where it is reasonable to break it, and a point of the code at which a run is made to die where it is not ([how the tests are organised](../testing/tests-and-ci.md)). The two doubles that exist, a coordination store in memory and a simulated Delta, are each held to the tests of what it stands for, and show the protocol of the LogStore in one JVM and the decision of recovery of the control plane; nothing below is shown by them alone.

| Claim | What shows it |
|---|---|
| No commit is lost with several writers | The same harness on Delta's own LogStore and on this one, with a verifier that reads the commit files as bytes: [RED](../spikes/logstore-red.md) and [GREEN](../spikes/logstore-green.md), and a workflow that repeats it every week |
| A run that dies at any point is finished by the next | A matrix of faults at every point of the engine, and the real commands killed with `kill -9` at each of those points, in a workflow of their own, whole every week and a few cells on every pull request; a ledger compares the control plane with the tables after each (before the erasure, in the cells of one: what it deletes is no batch's to account for) |
| Several processes on shared tables, with a compaction beside them | The demo of several processes: sources, a compactor and random kills, held to a verifier ([what it does](../testing/tests-and-ci.md#the-demo-of-several-processes)) |
| A person erased is in no file | A test that reads the bytes of every file of the lake after the erasure and the vacuums |
| What Spark and Delta are assumed to do | Contract tests with no code of the engine, which fail on an upgrade that breaks an assumption |
| Each decision is in the code | [A table](00-architecture-discovery.md#22-decisions-that-the-code-enforces-where-and-what-shows-it) of every decision with the code that enforces it and its tests, which CI holds to the repository |

## Where each question is answered

| Question | Read |
|---|---|
| What problem it solves, and why not an existing tool | The [README](../../README.md); [the comparison](comparison.md) |
| The flow of data, and the layers | This document; [ADR-0008](../adr/0008-layer-responsibilities.md) |
| The engine and the contract of a connector | This document; [discovery §12](00-architecture-discovery.md#12-engine-and-connector-contract) |
| The metadata of a source | [Adding a source](../configuration/adding-a-source.md), [the reference](../configuration/reference.md), [ADR-0007](../adr/0007-metadata-format.md) |
| Load strategies and state | [ADR-0005](../adr/0005-batch-wal-and-idempotent-writes.md), [ADR-0020](../adr/0020-the-watermark-of-an-incremental-load.md), [ADR-0009](../adr/0009-delete-detection.md), [ADR-0021](../adr/0021-operator-actions-and-backfills.md) |
| Schema evolution | [ADR-0025](../adr/0025-the-schema-policy-of-a-source.md), [0026](../adr/0026-a-commit-names-the-version-its-rows-were-shaped-against.md), [0027](../adr/0027-a-field-within-a-struct-follows-the-policy-as-a-column-does.md) |
| Errors, retries and quarantine | [ADR-0022](../adr/0022-the-classification-of-failures-and-the-retries-of-a-run.md), [0023](../adr/0023-a-file-that-cannot-be-read.md), [0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md); [the runbooks](../runbooks/README.md) |
| Concurrency between instances | [ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md), [0006](../adr/0006-source-leases-with-epoch-fencing.md), [0010](../adr/0010-concurrent-write-conflict-handling.md), [0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md), [0033](../adr/0033-how-a-compaction-takes-the-leases-of-its-writers.md) |
| Audit, lineage and observability | [Running it](../operations/running-a-source.md); [ADR-0032](../adr/0032-a-commit-is-held-to-the-rows-that-its-run-counted.md) |
| Security and governance | [The threat model](../security/threat-model.md), [ADR-0013](../adr/0013-application-security-baseline.md), [ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) |
| Everything that it guarantees, and the test of each | [The guarantees](guarantees.md) |
| How it is run, from an empty lake to an erasure | [The demo](../demo.md), with the report of a run |
| Testing | [Tests and CI](../testing/tests-and-ci.md) |
| Performance | Measured where a decision needed a number, and not tuned: the plan leaves it to a phase of its own (E3) |
| Trade-offs | The alternatives of each [decision record](../adr/README.md) |
| What it does not do, and what is known to be limited | [Known limitations](known-limitations.md) |
| What it uses of Delta and of Spark that is not their public interface | [The internal interfaces](internal-interfaces.md) |
| Where it could run, and what each platform would have to let it do | [The platforms](platforms.md) |
| What comes next | [The plan of phases](00-architecture-discovery.md#17-revised-phase-plan) |
