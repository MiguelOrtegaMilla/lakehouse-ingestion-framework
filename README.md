# lakehouse-ingestion-framework

[![CI](https://github.com/MiguelOrtegaMilla/lakehouse-ingestion-framework/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/MiguelOrtegaMilla/lakehouse-ingestion-framework/actions/workflows/ci.yml)

A metadata-driven ingestion framework on Apache Spark and Delta Lake: adding a source is writing configuration, not code. It takes tables of a relational database (JDBC) and files that are dropped in a directory into the Bronze layer of a lakehouse, as they were sent, and makes the Silver layer of them: one row for each key, typed, named and masked. It is built to stay correct when a run dies halfway and when several instances run at once, and to show it.

> **Scope: one machine and a local disk.** Everything here is built and tested with Spark in local mode, Delta Lake on a local file system and one PostgreSQL in Docker. Object storage (`s3a://`) with a cluster is a phase of its own (E1), and two clusters and a cloud the one after it (E2), both after [what comes first](docs/architecture/00-architecture-discovery.md#17-revised-phase-plan): neither is claimed. It is batch, and it ends at Silver. [What is out of scope, and what is known not to be done](docs/architecture/known-limitations.md).

## What is checked

Three things that it is built for, each with its number and with what anyone can run to get it again.

| | The number | What shows it |
|---|---|---|
| **Several processes write one Delta table, and no commit is lost** | **10,954 commits acknowledged in 33 runs, none lost** (of November 2026; four of them are controls of one writer); 4,000 of them by eight writers at once. With the same harness Delta's own LogStore, on a local file system, lost an acknowledged commit in 7 runs of 7 when the race was held open, and in 2 of 7 when it was left to chance | The write-ups of [the result](docs/spikes/logstore-green.md) and of [what it is compared with](docs/spikes/logstore-red.md); `sbt stress`, which [a workflow](.github/workflows/stress.yml) runs every week |
| **A command killed with `kill -9` at any point is finished by the next** | **124 cells**: the real commands (`run` into Bronze and into Silver, `reconcile-deletes`, `abandon-batch`, `compact`, `vacuum`, `erase`, `expire-quarantine`, `reset-state`, `recover-state`), each killed at one point of its protocol or inside one of its commits, and then run again and held to what the tables and the control plane are to have | [`KilledRunSpec`](modules/integration-tests/src/test/scala/lakehouse/ingestion/it/ingestion/KilledRunSpec.scala) and six more like it. All 124 run in [a workflow of their own](.github/workflows/kill-every-point.yml) every week, and 15 of them on every pull request; the same points in one JVM, in [the matrices of faults](docs/testing/tests-and-ci.md) |
| **A person who is erased is in no file of the lake**, once no table keeps the files and the log of before | After `erase`, a vacuum of each table once it has not had a file for the time that it keeps one (a week unless the table says another; seconds in the test), and one more once its log is older than the time that it keeps it for (thirty days unless the table says another; a day in the test, which ages the log), every file under the lake is searched, in its bytes and in the rows of each file of Parquet read back, for the key of the person, a value and the mask of the value: **none of the three is found**, where the same search finds them before in the files of Bronze, of Silver and of what Silver set apart, and in the logs of the first two. What Bronze rejected is text that no key tells: it goes by its age (`expire-quarantine`), and the test has none | [`ErasedBytesSpec`](modules/integration-tests/src/test/scala/lakehouse/ingestion/it/erasure/ErasedBytesSpec.scala); [ADR-0035](docs/adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) |

[Everything else that it guarantees](docs/architecture/guarantees.md), each with the test that fails if it does not, and [the 341 decisions](docs/architecture/00-architecture-discovery.md#22-decisions-that-the-code-enforces-where-and-what-shows-it) with the code that enforces each: CI fails when a row names something that is no longer there.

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

A run into Silver is the same protocol on a sequence of its own, and so is a backfill. A compaction, a vacuum and an erasure plan no batch: each is a run under leases, recorded as a run is. The two things that the rest stands on are the lease with its epoch, which a commit names and the table refuses once a later run has announced its own, and the Delta `LogStore` that takes each version of a table in PostgreSQL before the commit exists. [The architecture in one read](docs/architecture/architecture.md); [why not a tool that exists](docs/architecture/comparison.md).

## A source is a file

Adding a source is writing one file. This is [`conf/sources/sales.orders.yaml`](conf/sources/sales.orders.yaml), without the lines of its comments. The password is said by where it is, and never written:

```yaml
id: sales.orders
owner: team-sales
connector:
  type: jdbc
  connection:
    url: "jdbc:postgresql://localhost:5432/sales"
    user: sales_ro
    password: { secretRef: "env:SALES_RO_PASSWORD" }
    tls: { mode: disable }   # the database is on this machine
  table: public.orders
load:
  mode: incremental
  watermark:
    column: updated_at
    safety_margin: 1m
    lookback: 0s
    start: "2026-01-01T00:00:00Z"
  max_batch_range: 28d
keys: [order_id]
deletes: { strategy: key_reconciliation }
schema: { on_new_column: add, on_missing_column: "null", on_type_change: fail }
columns:
  customer_email: { pii: email, silver: { mask: hmac } }
quality: { max_rejected_ratio: 0.01 }
targets:
  bronze: { table: bronze/sales/orders }
  silver: { table: silver/sales/orders, partition_by: [_source_id] }
freshness_sla: 2h
```

Where the application runs is another file, the profile ([`conf/app/local.example.yaml`](conf/app/local.example.yaml)): its lake, its databases, how long it waits. `validate` reads the profile and every source and says everything that is wrong in them, each mistake with its file and its field, without opening a connection:

```bash
sbt "cli/run validate --profile conf/app/local.example.yaml --sources conf/sources"
```

```text
The configuration is valid: conf/app/local.example.yaml, and 2 sources.
The lake is file:///home/CHANGE_ME/lakehouse-data/lake.
  sales.orders   enabled  jdbc  incremental  bronze/sales/orders, silver/sales/orders  4131f9fb8e21
  sales.returns  enabled  file  new_files    bronze/sales/returns                      05793aa7991e
```

The last column is the start of the hash of the configuration that each source would run with. A field that the model does not have is an error, and a secret that is written out is refused: a password is written as where it is (`env:NAME`, `file:/run/secrets/name`). [Adding a source](docs/configuration/adding-a-source.md), step by step; [the reference](docs/configuration/reference.md) of every field, which a test holds to the code.

## Run it

It needs Docker with compose, a JDK 17 and sbt ([the environment](docs/setup/dev-environment.md)), and about 4 GB of free memory.

```bash
scripts/demo.sh
```

It makes a PostgreSQL and a directory of its own, and takes the two example sources from an empty lake to an erasure: six batches of a table of a database into Bronze and into Silver, the changes of the source and its deletes, two weeks read again by a backfill, a compaction and a vacuum, the state of each sequence saved in its table, a file with records that cannot be parsed, and the rows of three keys erased. Each step is the command line in a process of its own, and the script stops at the first one that does not end in the code that it is to end in or does not say what it is to say. At the end it compares the tables of the lake with the table of the source, row by row:

```text
== 9. The lake against the source, row by row
$ target/demo/bin/sales-orders --verify --lake target/demo/sales/lake --url jdbc:postgresql://localhost:5433/sales
  public.orders has 1090 rows. Silver has 1090 rows and 2 more that are marked deleted; Bronze has 1097 images of 1092 keys.
  The lake holds to the source: one row of Silver for each key, with the values of the source and no email in clear, the keys that the source no longer has marked deleted, the image of every row in Bronze.
  ✓ Silver and Bronze hold to the table of the source
…
The demo held: 50 checks in 11 steps, in 699 s.
```

That run was with the project built; from a clean clone, its first build takes two minutes more. [What each step does, with the report of a run](docs/demo.md); every pull request runs it, as a job of its build, and [a workflow](.github/workflows/demo.yml) runs it in `main` every week.

**Several processes at once, and `kill -9`.** The other demo is two sources and a compactor, each the command line in processes of its own, on a table of Bronze and one of Silver that they share, with a process killed now and then as a seed has it, until they have shown how they meet; then a verifier holds the tables to what was delivered. [What it does and how it is read](docs/testing/tests-and-ci.md#the-demo-of-several-processes); [a workflow](.github/workflows/demo-engine.yml) runs it every week.

```bash
scripts/demo-engine.sh   # up to half an hour
```

## How it is tested

What is claimed here is shown against the real thing: the tests of the engine and of its commands run against a real PostgreSQL, real Delta tables and real files, and a fault is the real thing broken where it can be (a connection cut by a proxy, a file cut short, a process killed), and a point of the code at which a run is made to die where it cannot. Two doubles exist, each held to the suite of tests of what it stands for: a coordination store in memory, with which the protocol of the LogStore is tested in one JVM with every fault of its store (`FaultyCoordinationStore`), and a simulated Delta, with which the decision of recovery was tested before the engine wrote a table (`ProtocolInvariantsSpec`, `BatchesSpec`). There are the tests of the logic, which need nothing; those of each component against real services; a matrix of faults at every point of the engine in one JVM; the real commands killed with `kill -9`; the stress harness with its verifier, which reads the commit files as bytes; contract tests of what Spark and Delta are assumed to do, with no code of the engine; and the two demos. CI runs all of them on every pull request but the stress runs, the demos whole and the commands killed with `kill -9`, of which it runs 15 cells of the 124 and a weekly workflow all of them, with the formatting, the rules of dependency between modules, a rule against code that only tests reach, the links of these documents and a review of the dependencies. [Every suite, what CI does and the results of the stress runs](docs/testing/tests-and-ci.md).

```bash
sbt scalafmtCheckAll scalafmtSbtCheck checkBoundaries checkUnconnected Test/compile test   # the sbt part of what CI runs, which runs the tests in parts: needs Docker
```

## What is in the repository

Java 17 · Scala 2.13.17 · Apache Spark 4.1.4 · Delta Lake 4.4.1 · sbt 1.13.1 · PostgreSQL 17 ([why these](docs/adr/0014-stack-versions-pinned-at-p1.md), and [PostgreSQL](docs/adr/0002-technology-stack.md)).

| Module | Responsibility |
|---|---|
| `core` | The configuration and its validation, the planning of a batch, the model of the control plane and the decision of recovery. No Spark |
| [`delta-pg-logstore`](modules/delta-pg-logstore/README.md) | The PostgreSQL-coordinated Delta `LogStore`. It depends on no other module, and can be taken out as a library |
| `engine` | The connectors, the writers of Bronze, of Silver and of the quarantines, the repositories of the control plane, and one run of one source in a layer |
| `cli` | The commands and their exit codes: `validate`, `migrate`, `run`, `reconcile-deletes`, `backfill`, `abandon-batch`, `reset-state`, `reprocess`, `compact`, `vacuum`, `save-state`, `recover-state`, `expire-quarantine`, `erase`, `maintain-table`, `quarantine` |
| `integration-tests` | The tests against real services, the fault injection, the stress harness and its verifier, and the demos |

What a module may depend on is enforced by the build ([ADR-0012](docs/adr/0012-module-structure.md)).

## Where to read more

| To know | Read |
|---|---|
| How the parts fit, in one read | [The architecture](docs/architecture/architecture.md) |
| Why not Airbyte, dlt, NiFi or Auto Loader, and what each gives that this does not | [The comparison](docs/architecture/comparison.md) |
| What is out of scope, and what is known not to be done | [The known limitations](docs/architecture/known-limitations.md) |
| Everything that it guarantees, and the test of each | [The guarantees](docs/architecture/guarantees.md) |
| How to add a source, and every field of the configuration | [Adding a source](docs/configuration/adding-a-source.md), [the reference](docs/configuration/reference.md) |
| How to run it, the exit codes, and what an operator does | [Running it](docs/operations/running-a-source.md) |
| What to do when a command fails, from its exit code and its message | [The runbooks](docs/runbooks/README.md) |
| Why each thing is as it is, and what was weighed | [The 36 decision records](docs/adr/README.md), [the discovery document](docs/architecture/00-architecture-discovery.md), which is the history of the decisions |
| How multi-writer tables are made safe, and the proof | [ADR-0004](docs/adr/0004-postgresql-coordinated-delta-logstore.md), and the write-ups of the spikes: [RED](docs/spikes/logstore-red.md) and [GREEN](docs/spikes/logstore-green.md) |
| What can go wrong with the data and the secrets, and what stops it | [The threat model](docs/security/threat-model.md), [the register of dependencies](docs/security/dependency-triage.md) |
| The tests, CI and the stress runs | [Building, testing and continuous integration](docs/testing/tests-and-ci.md) |

## License

[Apache License 2.0](LICENSE).
