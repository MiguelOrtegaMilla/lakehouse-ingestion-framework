# lakehouse-ingestion-framework

[![CI](https://github.com/MiguelOrtegaMilla/lakehouse-ingestion-framework/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MiguelOrtegaMilla/lakehouse-ingestion-framework/actions/workflows/ci.yml)

A metadata-driven ingestion framework on Apache Spark and Delta Lake: adding a source is writing configuration, not code. It takes tables of a relational database (JDBC) and files that are dropped in a directory into the Bronze layer of a lakehouse, as they were sent, and makes the Silver layer of them: the rows of each source, one for each key, typed, named and masked. It is built to stay correct when a run dies halfway and when several instances run at the same time.

It runs on one machine, with no cloud service: Spark in local mode, Delta Lake on a local disk, and one PostgreSQL in Docker.

> **Status: Bronze and Silver, with their lineage and observability (P11).** Files and JDBC into Bronze, in full and incrementally, once whatever happens: a process killed at any point, a lease taken over, two processes writing one table. Every run is audited, and an operator has commands for a source that is stuck. A failure is classified once and ends in a code that says what to do, a run that may pass rides it out within a budget, and a source whose schema changes is held to its table by a policy of its own. Silver is made of Bronze by the same engine, as one more sequence of a source: a rebuild of all that Bronze has of it, then ranges of versions of Bronze read as change data and merged by key, with a guard of order, under the number of their batch. A column is typed, renamed and masked as the source says, deletes are marked from the snapshots of a full load or by reconciling the keys of the source, and several sources write one table, each in its partition. What every run, batch and compaction did is in views of the control plane, read by a role that reads nothing else, and each line of the log is JSON with the run that it is of; a table is compacted beside the runs that write it. A demo of several processes at once, a compaction among them and some killed with -9, is held to a verifier every week. What a `lookback` or a backfill reads again unchanged is not written again in Silver (P12.0). Next comes P12, the documentation of the whole ([the plan](docs/architecture/00-architecture-discovery.md#17-revised-phase-plan)).

## What it does, and what shows it

Each line is something the framework is to guarantee, with the test that fails if it does not. Nothing here is shown by a mock: the tests run against a real PostgreSQL, real Delta tables and real files.

| It guarantees | How | What shows it |
|---|---|---|
| **A source is configuration.** One YAML file for each source, validated whole before anything is touched | A field that is not known is an error, a secret is never written out, and a run records the hash of the configuration it ran with | `sbt "cli/run validate …"`; [how to add a source](docs/configuration/adding-a-source.md) |
| **A batch is in its table once**, however many times it is run | The plan of a batch is written down before anything is read, the write to Delta carries the number of the batch, and the state, the batch and the run are committed in one transaction ([ADR-0005](docs/adr/0005-batch-wal-and-idempotent-writes.md)) | `IngestionServiceSpec`, and a ledger that compares the control plane with the tables after every test of recovery |
| **A run that dies is finished by the next one** | The next run asks the table whether it has the batch: if it has, the batch is committed with nothing read; if not, its plan is run again as it was written | `FaultMatrixSpec`: more than a hundred cells, a run that dies at each point of the engine and inside its commits, for every kind of batch. `KilledRunSpec`: the same with the real command and `kill -9` |
| **One run at a time on a source**, and a run that lost its turn writes nothing | A lease in PostgreSQL with an expiry and a heartbeat; its epoch is named by every commit, and the commit is refused once a later run has announced its own ([ADR-0006](docs/adr/0006-source-leases-with-epoch-fencing.md), [ADR-0019](docs/adr/0019-a-commit-names-the-epoch-of-its-lease.md)) | `LeaseFencingSpec`, `LeaseLossSpec`, and the column of the matrix where a lease is taken over |
| **Several processes write one Delta table and no commit is lost**, on a local file system, where Delta by itself does lose them | A Delta `LogStore` that takes each version of a table in PostgreSQL before the commit exists ([ADR-0004](docs/adr/0004-postgresql-coordinated-delta-logstore.md)) | With Delta's own LogStore a commit was lost in 7 runs of 7 when the race was forced; with this one, none of 10,954 commits in 33 runs, writers and PostgreSQL killed among them ([results](docs/testing/tests-and-ci.md#results-deltas-default-logstore-and-postgreslogstore)) |
| **An incremental load loses no change** that is committed within a margin | A batch reads a window of the clock of the source, fixed when the batch is planned, and never the highest value that it happened to read ([ADR-0020](docs/adr/0020-the-watermark-of-an-incremental-load.md)) | `WatermarkPlanSpec`, `GeneratedTableSpec`: a table changed from a seed, with ties and transactions left open, read after each round |
| **Every run can be asked about**: who ran what, with which configuration, how many rows, how it ended | Tables of the control plane that the engine can add to and cannot rewrite | `ControlSchemaSpec`; the views at the end of the demo below |
| **An operator has a way out, and it is audited** | Giving a batch up, resetting the state of a source, reading files again and loading a history are each a run under a lease, with who asked and why ([ADR-0021](docs/adr/0021-operator-actions-and-backfills.md)); a table that the LogStore refuses is mended by a command that records what it did | `AbandonBatchSpec`, `ResetStateSpec`, `ReprocessSpec`, `BackfillBesideRunSpec`: a backfill beside the incremental load of the same table, in two processes, one of them killed; `MaintainTableCommandSpec` |
| **A failure ends in a code that says what to do** (3 again later, 4 not until something is changed, 5 the data, 70 a bug) | One classifier where a run ends; what passes is tried again where the run is durable, within a budget of time; a run whose last answer was lost reads its own row before it says how it ended ([ADR-0022](docs/adr/0022-the-classification-of-failures-and-the-retries-of-a-run.md), [the codes](docs/architecture/00-architecture-discovery.md#141-exit-codes-the-contract-with-the-orchestrator)) | `FailureClassesSpec`, `RetriesSpec` and `LostAnswerSpec`, with the control plane, the source and the coordination database cut for real by a proxy |
| **A file that cannot be read stops its source, or is skipped and recorded**, as the source says | Each file of a batch that fails is read alone; a file cut short, one that may not be opened, one not of its encoding, and one with a value or a line too long for memory are named, and never what they hold ([ADR-0023](docs/adr/0023-a-file-that-cannot-be-read.md)) | `UnreadableFilesSpec`, with files broken for real; `SparkUnreadableFileContractSpec`, what Spark raises for each |
| **What a source sent is kept as it sent it** | A line of JSON is a record only as it was written; CSV says its dialect and its encoding, and a batch is read as it was planned; a record that cannot be parsed is kept whole in a quarantine, which a command reads ([ADR-0024](docs/adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md)) | `JsonRecordsSpec`, `CsvDialectSpec`, `QuarantineCommandSpec` |
| **No value of a source reaches a log** at the level that a process logs at | Delta writes no statistics of a row where it logs them, the log of the application takes out what Spark's parser of CSV says it parsed, and Spark, Delta, Parquet and Hadoop, which log the paths of files with the values of the columns that partition a table in them, log at `WARN` | `RunCommandLogsSpec` and `SilverRunCommandLogsSpec`, which look at every line of the log of a run, in the JVM and in processes of their own |
| **Silver has one row for each key of a source, and a batch of Silver is in its table once** | A batch reads a range of versions of Bronze that its plan fixes, keeps the last image of each key, and merges it with a guard of order under the number of the batch; a change older than the row of its key changes nothing, and one that has its values is not written again ([ADR-0028](docs/adr/0028-the-silver-of-a-source.md)). Its rows are made of Bronze once, and kept until they are written: on the disks of the run, or staged in the lake from a size, so that the run that finishes a batch that another left need not make them again ([ADR-0029](docs/adr/0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md)) | `SilverFaultMatrixSpec` and `SilverStagedFaultMatrixSpec`: a run into Silver that dies or loses its lease at each point, for each kind of batch; `KilledSilverRunSpec` with `kill -9`; `SilverEquivalenceSpec`; `SilverSameRowSpec`, a change that is its row already; a ledger of Silver after every test |
| **A row is typed, named and masked as its source says**, and one that cannot be is set apart | Eight types and the formats of dates, names in `snake_case`, and a mask: `hmac`, a token of the value by a key that is never in the configuration, which still joins, or `redact`; a value that does not cast goes to the quarantine of Silver with its row of Bronze | `SilverCastSpec`, `SilverChangesSpec`, `MaskKeySpec`, and the demo below, checked by SQL against the source |
| **What the source deleted is marked, and never removed** | The last snapshot of a full load says which keys are gone; `reconcile-deletes` reads the keys that a table of the source has, and marks the rest as of its clock less the margin of its load | `FullLoadDeletesSpec`, `ReconcileDeletesSpec`, `GeneratedSilverFullLoadCommandSpec` |
| **Several sources and several processes write one table of Silver** | In a table partitioned by its source (`partition_by: [_source_id]`), each source writes its own partition and its `MERGE` names it, so writers of different sources do not meet; where they do, in a table partitioned otherwise, Delta's conflict is tried again within the budget of the run | `SilverFanInSpec`, in two processes; `SilverConflictSpec`, with a real conflict of Delta |
| **A table is compacted beside the runs that write it**, with none of its rows changed and no source kept out for longer than a bound | `compact` puts the files of a table together under a lease of the table. Bronze is only appended to, and nothing that a run writes fails its compaction; a table of Silver is tried with no lease, and then once under the leases of the sources that write it, which it marks so that their runs skip, with a bound on its wait and on its time ([ADR-0033](docs/adr/0033-how-a-compaction-takes-the-leases-of-its-writers.md)). What one that died had committed is found by the next | `CompactionSpec`, `CompactionUnderLeasesSpec`, `CompactionFoundSpec`; `KilledCompactionSpec`, killed with `kill -9` at each point |
| **What a table has no longer is deleted beside the runs that write it**, and never the file of a write that has not committed | `vacuum` deletes the files that a compaction or a `MERGE` took away, and those that a write that died left, by the time that the table keeps them for, under the lease that `compact` takes. It deletes nothing while a run that writes the table has been in flight for longer than that, and says how such a run is ended if it has died; `--dry-run` says what it would delete. What one that died had deleted is found by the next ([ADR-0034](docs/adr/0034-the-vacuum-of-the-tables-of-the-engine.md)) | `VacuumSpec`, `VacuumGuardSpec`, `VacuumBesideRunsSpec`; `VacuumFaultMatrixSpec` and `KilledVacuumSpec`, killed with `kill -9` at each point |
| **A person is erased from the lake by a command**, and what was rejected is kept for a time | `erase` deletes the rows of the keys of a source from Silver, from Bronze and from what Silver set apart, under every lease that writes those tables: the keys are in a file, and in no log, commit or row of the control plane. `expire-quarantine` deletes the records that a quarantine has kept for longer than its source says. What either deleted is in the files and the log of its table until the vacuum after, which the views say with its dates, and a table says which of its columns it keeps statistics of, never a personal one. What one that died had deleted is found by the next ([ADR-0035](docs/adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)) | `ErasureSpec`, `ExpirationSpec`, `DeletionViewsSpec`; `ErasureFaultMatrixSpec` and `KilledErasureSpec`, killed with `kill -9` at each point; `ErasedBytesSpec`, which looks for the bytes of a person in every file of the lake |
| **What happened can be read, as lineage and as observability** | Views of the control plane: each batch with what it read and wrote, each version of a table with the batch that made it, each run with its counts, how fresh a source is, a run that holds its lease and moves nothing, what a compaction did and which sources it pauses, what a vacuum deleted, what an erasure deleted and until when its table keeps it. A role reads them and nothing else; each line of the log is JSON, with its run, source, layer and batch | `LineageViewsSpec`, `ObservabilityViewsSpec`, `CompactionViewsSpec`, `ReaderRoleSpec`, `RunLogContextSpec` |

The [table of decisions](docs/architecture/00-architecture-discovery.md#22-decisions-that-the-code-enforces-where-and-what-shows-it) has all 248 of them, each with the code that enforces it and its tests, and CI fails when a row names something that is no longer there.

## How it works

```mermaid
flowchart LR
    T[(Table of a database)] --> C
    F[/Files in a directory/] --> C
    subgraph P["One process for each run of a source"]
        C[Connector: plan and read] --> E[Engine: write and commit]
    end
    E -->|append, once| B[(Bronze: Delta)]
    E -->|records that cannot be parsed| Q[(Quarantine: Delta)]
    E <-->|lease, plan, state, audit trail| CP[(Control plane: PostgreSQL)]
    B <-.->|each commit takes its version| CO[(Commit coordination: PostgreSQL)]
    Q <-.-> CO
    B -->|a range of versions, as change data| SE
    subgraph PS["One process for each run of a source into Silver"]
        SE[Engine: one row for each key, typed and masked]
    end
    SE -->|MERGE by key, once| S[(Silver: Delta)]
    SE -->|rows that do not cast| SQ[(Quarantine of Silver)]
    SE <-->|lease, plan, cursor, audit trail| CP
    S <-.-> CO
```

A run of a source is one process, started by whatever schedules it, and its exit code is all that it says back:

1. It takes the **lease** of the source, or ends at once if another run holds it (exit code 2).
2. It looks for a batch that a run before it left **planned**. If there is one, it finishes that one first.
3. Otherwise the connector **plans** the next batch, files or a window of time, and the plan is written down before anything is read.
4. It **reads** what the plan says and **writes** it to Delta under the number of the batch: a second write of the same batch adds nothing.
5. It **commits**, in one transaction of PostgreSQL: the state of the source, the batch, the run and the lease.

A run into Silver (`run --layer silver`) is the same protocol, on a sequence of its own with its own lease. Its state is a cursor, the last version of the table of Bronze that Silver has; its first batch is a rebuild of all that Bronze has of the source, and each after it a range of versions, which it reads as the change data of Delta. A batch keeps the last image of each key, types, renames and masks its columns, and merges them into the rows of its source, where a change older than the row of its key changes nothing, nor does one that has its values already. Bronze keeps every image as it arrived, and Silver the state of each key now.

The whole design, with the alternatives that were weighed, is in the [discovery document](docs/architecture/00-architecture-discovery.md) and in 30 [decision records](docs/adr/README.md).

## A source is a file

Adding a source is writing one file, [`conf/sources/<id>.yaml`](conf/sources/sales.orders.yaml): what is read, how it is loaded, and into which tables. Where the application runs is another file, the profile ([`conf/app/local.example.yaml`](conf/app/local.example.yaml)): its lake, its databases, how long it waits.

```bash
sbt "cli/run validate --profile conf/app/local.example.yaml --sources conf/sources"
```

```text
The configuration is valid: conf/app/local.example.yaml, and 2 sources.
The lake is file:///home/CHANGE_ME/lakehouse-data/lake.
  sales.orders   enabled  jdbc  incremental  bronze/sales/orders, silver/sales/orders  4131f9fb8e21
  sales.returns  enabled  file  new_files    bronze/sales/returns                      05793aa7991e
```

The last column is the start of the hash of the configuration that each source would run with. For a profile of your own, copy the example to `conf/app/local.yaml`, which git ignores, and put the directories of your machine in it.

`validate` reads the profile and every source and says everything that is wrong in them, each mistake with its file and its field. It opens no connection, so it runs anywhere in a moment, and it ends in 0 for a valid configuration and in 4 for one that is not.

- **A file is not trusted.** YAML is read without a loader that could construct anything, with limits on size, nesting and aliases, and no tag. Names and paths are allow-lists: `orders; DROP TABLE orders` is no table, and `bronze/../../x` is no path.
- **Nothing in a file is a secret.** A password is written as where it is (`env:NAME`, `file:/run/secrets/name`), and one that is written out is refused and never repeated in an error.
- **A field that the model does not have is an error**, with the one that was probably meant. A misspelt `watermark` does not become a full load that nobody asked for.
- **A configuration has a version**: the SHA-256 of the profile and the source as they ran, defaults included. A change that what is already ingested cannot follow, another key or another table to read from, is found by comparing two of them.

[Adding a source](docs/configuration/adding-a-source.md), step by step. [The reference](docs/configuration/reference.md) of every field, which a test holds to the code.

## Run the demo

About ten minutes, most of them the first download. It needs Linux, or WSL2 on Windows: the commands are those of bash, which PowerShell does not run. And Docker, JDK 17 and `sbt` ([environment](docs/setup/dev-environment.md)).

```bash
scripts/dev-secrets.sh                                     # a random password for each role, and the key of the masks, in docker/secrets/ (git-ignored)
docker compose -f docker/docker-compose.yml up -d --wait   # PostgreSQL: the control plane, the coordination store and a demo database
sed "s|/home/CHANGE_ME|$HOME|" conf/app/local.example.yaml > conf/app/local.yaml
mkdir -p ~/lakehouse-data/lake ~/lakehouse-data/landing/sales/returns

source scripts/dev-env.sh                                  # the passwords, and the key of the masks of Silver, into this shell
sbt "cli/run migrate --profile conf/app/local.yaml --password env:INGEST_MIGRATOR_PASSWORD"
```

```text
control: version 19, 19 migrations applied (jdbc:postgresql://localhost:5432/ingestion_control)
delta_coordination: version 6, 6 migrations applied (jdbc:postgresql://localhost:5432/ingestion_control)
observability: version 8, 8 migrations applied (jdbc:postgresql://localhost:5432/ingestion_control)
```

**A command reads its passwords from the environment of its shell**, by the references of its configuration (`env:INGEST_CONTROL_PASSWORD`), and never from a file of the configuration. `source scripts/dev-env.sh` exports them into the shell that it is sourced from, and into no other: a new terminal sources it again. Run as a command, it says so and exports nothing.

**Under sbt, the exit code of a command is not what sbt ends in.** A command run as `sbt "cli/run …"` that ends in anything but 0 has sbt print `[error] nonzero exit code returned from runner: N`, where N is the code of the command, and sbt itself ends in 1, whatever N was. The codes ([below](#how-it-is-tested), and [what each means](docs/operations/running-a-source.md#running-a-source)) are those of the command as a deployment runs it, with no sbt, which comes with the package of E1.

**A table, loaded incrementally.** The source [`sales.orders`](conf/sources/sales.orders.yaml) reads `public.orders` by its column `updated_at`, four weeks a batch. A demo makes the table, as the source system would, and `run` loads it:

```bash
sbt "integration-tests/Test/runMain lakehouse.ingestion.it.demo.SalesOrders --create"
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

```text
public.orders was made, with 2253 rows changed in 50 rounds of a week, from 2026-01-01T00:00:00Z to 2026-12-16T22:30:03Z.

The run 01a280fc-7ea2-… of sales.orders committed the batch sales.orders/bronze#1: 76 rows read, 76 written, 0 rejected, into bronze/sales/orders at version 0.
The run 01a280fc-c82b-… of sales.orders committed the batch sales.orders/bronze#2: 119 rows read, 119 written, 0 rejected, into bronze/sales/orders at version 1.
…
The run 01a280fd-a6d3-… of sales.orders committed the batch sales.orders/bronze#13: 120 rows read, 120 written, 0 rejected, into bronze/sales/orders at version 12.
The invocation of sales.orders made 13 runs and committed 13 batches.
```

The numbers are of a table made on 2026-12-16: there is a batch more every four weeks. Each batch is a run of its own, with its lease and its row in the audit trail; kill the process at any moment and run the command again, and it goes on from the batch that was left.

Each command says what it did on the standard output, as above. Its log goes to the error output, a JSON object a line with the run, the source, the layer and the batch that the line is of ([Running it](docs/operations/running-a-source.md#where-a-command-logs), with how to read it with `jq`): the application's at `INFO`, and Spark's, Delta's, Parquet's and Hadoop's at `WARN`. `INGEST_SPARK_LOG_LEVEL=info` gives theirs back, with the values of the columns that partition a table of Silver in the paths of the files that they read ([Running it](docs/operations/running-a-source.md#what-a-run-logs-of-what-its-source-holds)).

**Silver, of what Bronze has.** The same command with `--layer silver` makes the rows of the source in Silver: one for each order, with the types and the names that the source declares, and the email of the customer as a token of the key of the masks:

```bash
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
```

```text
The run 01a280fe-050b-… of sales.orders committed the batch sales.orders/silver#1: 2253 rows read, 2253 written, 0 rejected, into silver/sales/orders at version 0.
```

The first batch of a source is a rebuild of all that Bronze has of it; each after it reads the versions of Bronze that are new since, as change data.

**Only what changed.** The demo changes some orders, and the next invocation reads those, once the minute of margin that the source allows its transactions has passed; Silver then takes the versions of Bronze that are new:

```bash
sbt "integration-tests/Test/runMain lakehouse.ingestion.it.demo.SalesOrders --changes"
sleep 61
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
```

```text
public.orders was changed at moments after 2026-12-16T22:34:16Z and up to 2026-12-16T22:35:16Z: 9 rows inserted, 6 updated and 2 deleted. A run reads them once the clock of the database is a minute past 2026-12-16T22:35:16Z.

The run 01a28100-08f0-… of sales.orders committed the batch sales.orders/bronze#14: 14 rows read, 14 written, 0 rejected, into bronze/sales/orders at version 13.

The run 01a28100-9ecb-… of sales.orders committed the batch sales.orders/silver#2: 14 rows read, 14 written, 0 rejected, into silver/sales/orders at version 1.
```

The 14 rows are the orders that the minute changed and that are there to be read, each once, as the minute left it: an order changed twice is one row, and one that was deleted is not read. Run sooner than the minute, a batch reads only the changes that are older than the margin, and the next one the rest: none is lost, and none is read twice.

**What the source deleted.** A deleted order is not seen by a load by a column. `reconcile-deletes` reads the keys that the table of the source has, and nothing else, and marks deleted in Silver the orders that it no longer has; they stay in Silver, marked, and in Bronze as they were ([Running it](docs/operations/running-a-source.md#deletes-found-by-the-keys-of-a-source-reconcile-deletes)):

```bash
sbt "cli/run reconcile-deletes --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

```text
The run 01a28101-4372-… of sales.orders reconciled the deletes of the source by the batch sales.orders/silver#3: 2260 keys of the source read, 2 rows of Silver marked deleted or brought back, into silver/sales/orders at version 2.
```

**A stretch of history, beside the regular load.** A backfill reads a range of the same column on a sequence of its own, with its own lease, so the regular runs of the source neither wait for it nor are moved by it. What it reads again is in Bronze twice, and in Silver once:

```bash
sbt 'cli/run backfill --profile conf/app/local.yaml --sources conf/sources --source sales.orders --backfill march-again --from 2026-03-01T00:00:00Z --to 2026-03-15T00:00:00Z --chunk 7d --reason "two weeks of March read again, to show a backfill"'
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
```

```text
The run 01a28102-06d8-… of sales.orders created the backfill march-again: it reads (2026-03-01T00:00:00Z, 2026-03-15T00:00:00Z] of updated_at, in chunks of 7d. The rows whose updated_at is 2026-03-01T00:00:00Z exactly are not read; those at 2026-03-15T00:00:00Z are.
warning: the regular sequence of sales.orders reads the rows whose updated_at is after 2026-01-01T00:00:00Z, its load.watermark.start: all of (2026-03-01T00:00:00Z, 2026-03-15T00:00:00Z] is read by both, and is in Bronze twice, each copy with its run, unless a reset of the state took the watermark of the source past it.
The run 01a28102-06d8-… of sales.orders committed the chunk 1 of the backfill march-again: 41 rows read, 41 written, 0 rejected, into bronze/sales/orders at version 14.
The run 01a28102-5aae-… of sales.orders committed the chunk 2 of the backfill march-again: 30 rows read, 30 written, 0 rejected, into bronze/sales/orders at version 15.
The backfill march-again of sales.orders is complete: it has read (2026-03-01T00:00:00Z, 2026-03-15T00:00:00Z].
The invocation of the backfill march-again of sales.orders made 2 runs and committed 2 chunks.

The run 01a28102-ad6c-… of sales.orders committed the batch sales.orders/silver#4: 71 rows read, 0 written, 0 rejected, into silver/sales/orders at version 3.
```

Each of the 71 images that the backfill read again has the values of the row that Silver has of its key, so the batch writes none of them: 71 read, 0 written. Whoever reads what changed in Silver sees no change where there was none. Silver still has one row for each order, 2260 there and 2 marked deleted, with the values of `public.orders`; an image older than the row of its key would have changed nothing either, and is counted apart, as one that came late.

**Its tables compacted.** Each batch of Bronze appends a file, and the backfill one for each chunk: 16 small files by now. `compact` puts them together beside the runs that write the table, which go on, and changes no row: Delta writes the same rows again, in a commit that says the run of the compaction ([Running it](docs/operations/running-a-source.md#compacting-a-table-compact)). The partition of the source in Silver has one file already, since each `MERGE` writes again the file that it changes, and there the compaction ends well with nothing committed:

```bash
sbt "cli/run compact --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
sbt "cli/run compact --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
```

```text
The run 01a28104-9ede-… compacted the table bronze/sales/orders, at file:///…/lake/bronze/sales/orders: 16 files (100557 bytes) written again as 1 file (50665 bytes), at version 16.

The run 01a28105-2c55-… found nothing to put together in the partition of sales.orders in silver/sales/orders, at file:///…/lake/silver/sales/orders: nothing was committed.
```

The runs go on over the compacted tables. The next batch of Silver reads the versions of Bronze that are new, the compaction's among them, which changes no row and gives it none:

```bash
sbt "integration-tests/Test/runMain lakehouse.ingestion.it.demo.SalesOrders --changes"
sleep 61
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
sbt "cli/run reconcile-deletes --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

```text
public.orders was changed at moments after 2026-12-16T22:42:49Z and up to 2026-12-16T22:43:49Z: 9 rows inserted, 6 updated and 2 deleted. A run reads them once the clock of the database is a minute past 2026-12-16T22:43:49Z.

The run 01a28107-df68-… of sales.orders committed the batch sales.orders/bronze#15: 14 rows read, 14 written, 0 rejected, into bronze/sales/orders at version 17.

The run 01a28108-8e52-… of sales.orders committed the batch sales.orders/silver#5: 14 rows read, 14 written, 0 rejected, into silver/sales/orders at version 4.

The run 01a28109-48b4-… of sales.orders reconciled the deletes of the source by the batch sales.orders/silver#6: 2267 keys of the source read, 2 rows of Silver marked deleted or brought back, into silver/sales/orders at version 5.
```

**What happened, asked of the views.** The views of the schema `observability` are the lineage and the observability of the lake ([Running it](docs/operations/running-a-source.md#lineage-and-observability-the-views)), and the role `ingest_reader` reads them and nothing else: the tables of the control plane are refused to it.

```bash
views() { docker compose -f docker/docker-compose.yml exec postgres psql -U ingest_reader -d ingestion_control -c "$1"; }
views "SELECT run_kind, txn_app_id AS sequence, status, count(*) AS runs,
              sum(rows_read) AS rows_read, sum(rows_written) AS rows_written, sum(rows_rejected) AS rejected
         FROM observability.runs WHERE source_id = 'sales.orders' GROUP BY 1, 2, 3 ORDER BY 2, 1"
```

```text
 run_kind  |                 sequence                 |  status   | runs | rows_read | rows_written | rejected
-----------+------------------------------------------+-----------+------+-----------+--------------+----------
 compact   | sales.orders/bronze                      | SUCCEEDED |    1 |           |              |
 regular   | sales.orders/bronze                      | SUCCEEDED |   15 |      2281 |         2281 |        0
 backfill  | sales.orders/bronze/backfill/march-again | SUCCEEDED |    2 |        71 |           71 |        0
 compact   | sales.orders/silver                      | SUCCEEDED |    1 |           |              |
 reconcile | sales.orders/silver                      | SUCCEEDED |    2 |      4527 |            4 |        0
 regular   | sales.orders/silver                      | SUCCEEDED |    4 |      2352 |         2281 |        0
```

What each batch of Silver was given and did not write: the changes that came late, since Silver had a newer row of their key, and those whose row had their values already. Batch 4 is the backfill, read again and unchanged; batches 3 and 6 are the reconciliations, which are not asked for here.

```bash
views "SELECT batch_seq, rows_read, rows_written, rows_not_applied, rows_late, rows_unchanged
         FROM observability.runs
        WHERE source_id = 'sales.orders' AND layer = 'silver' AND run_kind = 'regular' ORDER BY batch_seq"
```

```text
 batch_seq | rows_read | rows_written | rows_not_applied | rows_late | rows_unchanged
-----------+-----------+--------------+------------------+-----------+----------------
         1 |      2253 |         2253 |                0 |         0 |              0
         2 |        14 |           14 |                0 |         0 |              0
         4 |        71 |            0 |               71 |         0 |             71
         5 |        14 |           14 |                0 |         0 |              0
```

Each batch of Silver, with the versions of Bronze that it read and the version of Silver that it made; and each version of Bronze, with the batch that made it. Version 16 is the compaction's, which is no batch: `compactions` has it.

```bash
views "SELECT batch_seq, run_kind, status, plan_kind, bronze_versions_read, outputs
         FROM observability.batches WHERE source_id = 'sales.orders' AND layer = 'silver' ORDER BY batch_seq"
views "SELECT version, made_by, run_kind, batch_seq FROM observability.table_versions
        WHERE table_path = 'bronze/sales/orders' AND version >= 12 ORDER BY version"
```

```text
 batch_seq | run_kind  |  status   | plan_kind |  bronze_versions_read  |                     outputs
-----------+-----------+-----------+-----------+------------------------+--------------------------------------------------
         1 | regular   | COMMITTED | rebuild   | {"to": 12, "from": 0}  | [{"table": "silver/sales/orders", "version": 0}]
         2 | regular   | COMMITTED | range     | {"to": 13, "from": 13} | [{"table": "silver/sales/orders", "version": 1}]
         3 | reconcile | COMMITTED | reconcile |                        | [{"table": "silver/sales/orders", "version": 2}]
         4 | regular   | COMMITTED | range     | {"to": 15, "from": 14} | [{"table": "silver/sales/orders", "version": 3}]
         5 | regular   | COMMITTED | range     | {"to": 17, "from": 16} | [{"table": "silver/sales/orders", "version": 4}]
         6 | reconcile | COMMITTED | reconcile |                        | [{"table": "silver/sales/orders", "version": 5}]

 version | made_by | run_kind | batch_seq
---------+---------+----------+-----------
      12 | rows    | regular  |        13
      13 | rows    | regular  |        14
      14 | rows    | backfill |         1
      15 | rows    | backfill |         2
      17 | rows    | regular  |        15
```

What each compaction did, how fresh each layer of the source is, and which sources a compaction keeps out now:

```bash
views "SELECT layer, status, committed, version, files_removed, files_added, bytes_removed, bytes_added
         FROM observability.compactions WHERE source_id = 'sales.orders' ORDER BY started_at"
views "SELECT layer, last_batch, last_run_status, bronze_version_read, bronze_versions_behind
         FROM observability.freshness WHERE source_id = 'sales.orders' ORDER BY layer"
views "SELECT count(*) AS paused FROM observability.paused_sources"
```

```text
 layer  |  status   | committed | version | files_removed | files_added | bytes_removed | bytes_added
--------+-----------+-----------+---------+---------------+-------------+---------------+-------------
 bronze | SUCCEEDED | yes       |      16 |            16 |           1 |        100557 |       50665
 silver | SUCCEEDED | no        |         |               |             |               |

 layer  | last_batch | last_run_status | bronze_version_read | bronze_versions_behind
--------+------------+-----------------+---------------------+------------------------
 bronze |         15 | SUCCEEDED       |                     |
 silver |          6 | SUCCEEDED       |                  17 |                      0

 paused
--------
      0
```

Silver was checked against `public.orders` before the compaction, after it and at the end, by Spark and SQL: one row for each key, 2267 there and 4 marked deleted, which are the keys that the source no longer has; the values of the source, and the email as the token of the key of the masks, never in clear. And every row of both tables, by a hash of all its columns, the same before and after the compaction.

Files work the same way, with the source [`sales.returns`](conf/sources/sales.returns.yaml): drop a CSV in `~/lakehouse-data/landing/sales/returns`, and `run --source sales.returns` takes it once it is a minute old. That, the exit codes, and the commands of an operator (`abandon-batch`, `reset-state`, `reprocess`) are in [Running it](docs/operations/running-a-source.md). `docker compose -f docker/docker-compose.yml down -v` removes the demo's database.

**What a source set apart.** A record of CSV with more values or fewer than its header is set apart, kept whole in the quarantine of its source, and by default no record may be (`quality.max_rejected_ratio`): the run ends in 5, with nothing written to Bronze.

```bash
printf 'id,amount\n1,10\n2,20\n3,30,extra\n4\n5,50\n' > ~/lakehouse-data/landing/sales/returns/returns-1.csv
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.returns"      # ends in 5
sbt -error "cli/run quarantine --profile conf/app/local.yaml --sources conf/sources --source sales.returns --records 20" > rejected.jsonl
```

```text
error: The run 01a221d2-fc06-… of sales.returns failed (data): 2 of the 5 records of sales.returns/bronze#1 were set apart, […] The batch is not committed, and nothing of it was written to Bronze: it stays planned.
```

`rejected.jsonl` has the two records, a line of JSON each and nothing else, and the warning that they may hold personal data is on the error output:

```text
{"run_id":"01a221d2-fc06-…","backfill":null,"batch_seq":1,"batch_status":"PLANNED","source_file":"sales/returns/returns-1.csv","error_type":"unparsed","error_detail":null,"quarantined_at":"2026-11-28T11:03:29.102136Z","raw_record":"3,30,extra","raw_record_chars":10,"truncated":false}
{"run_id":"01a221d2-fc06-…","backfill":null,"batch_seq":1,"batch_status":"PLANNED","source_file":"sales/returns/returns-1.csv","error_type":"unparsed","error_detail":null,"quarantined_at":"2026-11-28T11:03:29.102136Z","raw_record":"4","raw_record_chars":1,"truncated":false}
```

Under sbt the file is the records alone only when the command ends in 0: with another code, sbt adds two lines of its own to it ([Running it](docs/operations/running-a-source.md#what-a-source-had-set-apart-quarantine) says what to do with the batch, and with the file).

## How it is tested

| Level | What it is | Command | Needs |
|---|---|---|---|
| Pure logic | Configuration, planning of files and of windows, the model of the control plane | `sbt core/test cli/test` | Nothing: seconds |
| The LogStore, one JVM | Its protocol with every fault injected between two steps | `sbt delta-pg-logstore/test` | Nothing |
| Integration | Every component against a real PostgreSQL (Testcontainers), real Delta and real files; the security controls, each with a test that fails without it | `sbt integration-tests/test` | Docker |
| Faults in one JVM | A run that dies, a lease that is taken over and a source that changes, at each point of the engine and inside its commits, for every kind of batch, into Bronze and into Silver, and for a batch of Silver that stages its rows | `sbt "integration-tests/testOnly *FaultMatrixSpec"` | Docker: about forty minutes |
| Faults for real | The command killed with `kill -9` at a point, and run again; a backfill and the regular load in two processes; two sources into one table of Silver in two processes | `sbt "integration-tests/testOnly *KilledRunSpec *KilledSilverRunSpec *BackfillBesideRunSpec *SilverFanInSpec"` | Docker |
| Stress | Several writer processes on one table, killed and cut off from PostgreSQL, checked by a verifier that reads the log by itself | `sbt stress` | Docker: minutes, and memory |
| Demo of several processes | Two sources and a compactor, each the command in processes of its own, on tables of Bronze and of Silver that they share, until they have shown how they meet, with a process killed with -9 now and then, as its seed has it; held to a verifier, the ledger and the generator | `scripts/demo-engine.sh` | Docker: up to half an hour, and memory |

CI runs all but the stress runs and the demo whole on every pull request, with the formatting, the dependency rules between modules, a rule that fails on code that only tests reach, and a review of the dependencies. [Every suite, what CI does, the demo of several processes, and the results of the stress runs](docs/testing/tests-and-ci.md).

```bash
sbt scalafmtCheckAll scalafmtSbtCheck checkBoundaries checkUnconnected Test/compile test   # what CI runs: needs Docker
```

## What is in the repository

Java 17 · Scala 2.13.17 · Apache Spark 4.1.4 · Delta Lake 4.4.1 · sbt 1.13.1 · PostgreSQL 17 ([why these](docs/adr/0014-stack-versions-pinned-at-p1.md)).

| Module | Responsibility |
|---|---|
| `core` | The configuration and its validation, the planning of a batch, the model of the control plane and the decision of recovery. No Spark, no JDBC |
| [`delta-pg-logstore`](modules/delta-pg-logstore/README.md) | The PostgreSQL-coordinated Delta `LogStore`. It depends on no other module, and can be taken out as a library |
| `engine` | The connectors (files, JDBC), the writers of Bronze, of Silver and of the quarantines, the changes that a batch of Silver makes of Bronze and its staging, the repositories of the control plane, and one run of one source in a layer |
| `cli` | The commands: `validate`, `migrate`, `run`, `reconcile-deletes`, `backfill`, `abandon-batch`, `reset-state`, `reprocess`, `compact`, `vacuum`, `expire-quarantine`, `erase`, `maintain-table`, `quarantine`, and their exit codes |
| `integration-tests` | The tests against real services, the fault injection, the stress harness and its verifier |

What a module may depend on is enforced by the build ([ADR-0012](docs/adr/0012-module-structure.md)): `sbt checkBoundaries` reads the classpath as it is resolved, and fails as well on two packages of `core` or of `engine` that depend on each other. `sbt checkUnconnected` fails on code of production that no code of production reaches; what is left so on purpose is in [`project/unconnected.txt`](project/unconnected.txt), each with its reason.

## Where to read more

| To know | Read |
|---|---|
| How to add a source, and every field of the configuration | [Adding a source](docs/configuration/adding-a-source.md), [the reference](docs/configuration/reference.md) |
| How to run it, the exit codes, and what an operator does | [Running it](docs/operations/running-a-source.md) |
| What to do when a command fails, from its exit code and its message | [The runbooks](docs/runbooks/README.md) |
| Why each thing is as it is | [The discovery document](docs/architecture/00-architecture-discovery.md), [the decision records](docs/adr/README.md) |
| How multi-writer tables are made safe, and the proof | [ADR-0004](docs/adr/0004-postgresql-coordinated-delta-logstore.md), the write-ups of the spikes: [RED](docs/spikes/logstore-red.md) and [GREEN](docs/spikes/logstore-green.md) |
| What can go wrong with the data and the secrets, what stops it, and what a deployment is to keep closed | [The threat model](docs/security/threat-model.md), [the register of dependencies](docs/security/dependency-triage.md) |
| The tests, CI and the stress runs | [Building, testing and continuous integration](docs/testing/tests-and-ci.md) |
| What is known not to be done yet | [Open items](docs/architecture/00-architecture-discovery.md#open-items-and-accepted-exceptions) |

## What it does not do yet

Lineage is of a table and a batch, and of a row by its columns, and not of a column; the numbers of a run are in the control plane and its views, with no metrics or traces outside them: OpenLineage, Prometheus and OpenTelemetry are extensions. The files that a compaction takes away are deleted by `vacuum`, by the time that their table keeps them for; a person is erased from the lake by `erase`, by the keys of each source that has their rows, and what a quarantine has kept for longer than its source says by `expire-quarantine`; the source and the files of its landing zone are erased by whoever owns them, before that. Silver keeps the state of each key now, and no history of it: the versions of a key over time (SCD2), and exact versions of Silver for reproducible snapshots, are extensions. A delete is seen by a reconciliation as often as it is run, and a full load must read its whole table, since a key that a snapshot lacks is marked deleted. Masks, types and names are of the columns of the first level: a struct keeps its fields as Bronze has them. `quarantine` as a value of the schema policy, for the rows of a batch that the policy refuses, is a candidate for later. It runs on one machine and a local disk; a cluster and object storage are extensions that the design allows for and that are not built. What is known to be left, phase by phase, is in [the open items](docs/architecture/00-architecture-discovery.md#open-items-and-accepted-exceptions).

## License

[Apache License 2.0](LICENSE).
