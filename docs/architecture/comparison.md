# Comparison with existing tools

"Why not use a tool that exists?" In a company, for sources that a tool already connects to, one should: each of the tools below does more than this project in what it was made for, and is run by many more people. This project does not compete with them. It builds, small and in the open, the parts that they hide, the ones that have to be understood to operate or debug any of them: how a batch gets into a table once when its process may die, how one writer at a time is kept on a source, and how a table format gets from its storage a guarantee that the storage does not give.

What follows says, for each tool, **what it gives managed** and **what this engine had to solve by hand** for the same concern. What is said of a tool is what its own documentation says, on the pages that are linked, read on **2026-12-24**; where those pages do not say something, this document does not either. What is said of this engine is in its decision records and held by its tests.

## At a glance

| Concern | Airbyte | dlt | Apache NiFi | Databricks Auto Loader | This engine |
|---|---|---|---|---|---|
| What it is | A platform of connectors, each a Docker image | A Python library | A service that is always on, with flows drawn in a web UI | A Structured Streaming source for files in cloud storage | A batch command over Spark and Delta, one process a run |
| Where it remembers how far it got | Configuration and job history in the database of the platform, which also keeps the state of each connection | In the working directory of the pipeline and in a table of the destination, from which it is restored | Its own repositories, with a write-ahead log | A key-value store (RocksDB) in the checkpoint of the stream | A control plane in PostgreSQL, apart from the lake |
| Guarantee that its documentation states | At least once; a mode that deduplicates by primary key | Load packages loaded atomically; a failed load is loaded again | Guaranteed delivery | Exactly once, for files that are not written again | A batch is in its table once; a run that died is finished by the next |
| A source whose schema changes | A choice for each connection: propagate, approve by hand, or stop | Evolves by default; contracts that freeze or discard | Not read | Modes: add new columns, rescue, fail; a `_rescued_data` column | A policy for each source: add, rescue, null, widen or fail; a `_rescued_data` column |
| Rows deleted at the source | Change data capture, with a column that marks a delete | A `hard_delete` hint | Not read | Not applicable: files | A full snapshot, or a reconciliation of keys; no CDC |
| Several writers on one table | Not stated in the pages read | "Do not run pipelines with the same name and working dir in parallel on the same machine" | Not read | Not read | The point of the project: several processes, one Delta table, a local disk |

## Airbyte

Read: [sync modes](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/), [Incremental Append + Deduped](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/incremental-append-deduped), [schema change management](https://docs.airbyte.com/platform/using-airbyte/schema-change-management), [CDC](https://docs.airbyte.com/platform/understanding-airbyte/cdc), [the Airbyte protocol](https://docs.airbyte.com/platform/understanding-airbyte/airbyte-protocol), [the high-level view](https://docs.airbyte.com/platform/understanding-airbyte/high-level-view).

**What it gives managed.** Connectors as Docker images that speak one protocol, whatever each is written in. A sync is full or incremental, and an incremental one goes on from a cursor that the platform keeps as the state of the connection. The documentation states the guarantee plainly, "an at-least-once delivery guarantee", and gives a mode that leaves a final table "unique per primary key". Each connection chooses what happens when its source changes its schema: propagate the changes of fields, propagate all of them, approve each by hand, or stop the syncs. Change data capture from the log of a database, with the deletes as records.

**The same idea here.** A contract that a connector implements and an engine that does the rest; the state of each source in a database of the platform; a decision for each source on what a change of schema does.

**What this engine had to solve by hand.**
- *Once, and not at least once.* A batch is planned and written down before it is read, and its number goes into the Delta commit, which refuses a number that the table has ([ADR-0005](../adr/0005-batch-wal-and-idempotent-writes.md)): Bronze has no duplicate to take out later, and Silver deduplicates by key for another reason, that a source sends a row more than once.
- *Deletes without CDC.* With no log of the database to read, a delete is seen by a full snapshot or by a run that compares keys ([ADR-0009](../adr/0009-delete-detection.md)), as often as it is run. Airbyte's CDC is what this project would need to do better, and it is an extension that is not built.
- *Two connectors.* Files and JDBC, in the process of Spark, against a catalogue of connectors that this project does not try to have.

## dlt

Read: [incremental loading](https://dlthub.com/docs/general-usage/incremental-loading), [cursor](https://dlthub.com/docs/general-usage/incremental/cursor), [merge loading](https://dlthub.com/docs/general-usage/merge-loading), [state](https://dlthub.com/docs/general-usage/state), [schema evolution](https://dlthub.com/docs/general-usage/schema-evolution), [schema contracts](https://dlthub.com/docs/general-usage/schema-contracts), [Delta and Iceberg](https://dlthub.com/docs/dlt-ecosystem/destinations/delta-iceberg), [the filesystem destination](https://dlthub.com/docs/dlt-ecosystem/destinations/filesystem), [performance](https://dlthub.com/docs/reference/performance).

**What it gives managed.** A library that "runs anywhere Python runs". A cursor for incremental loads, kept in the state of the pipeline; write dispositions (`append`, `replace`, `merge`) with several strategies of merge, SCD2 among them, and a `hard_delete` hint. The state is in the working directory and in a table of the destination, and "when faced with a clean start, it will try to restore the state from the destination". A schema that evolves by default, with a variant column for a value that does not fit the type of its column, and contracts that freeze a schema or discard what does not fit it. Data is extracted into load packages "in order to load them atomically", and a load that failed is loaded again by the next run. It writes Delta tables through its filesystem destination.

**The same idea here.** A cursor and a state; policies for a schema that changes; a load that is written down before it is applied and finished by the next run.

**What this engine had to solve by hand.**
- *State outside the destination, for several processes.* dlt restores its state from the destination, and its documentation says not to run a pipeline of one name and working directory in parallel on one machine. Here several processes are the normal case, so the state, the lease that says who runs a source, and the log of batches are rows of a database with transactions, and every commit to a table is held to the lease that it was made under ([ADR-0003](../adr/0003-control-plane-in-postgresql.md), [ADR-0006](../adr/0006-source-leases-with-epoch-fencing.md), [ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md)). The cost is real: a control plane that is lost has to be recovered apart from the lake, which dlt's design avoids ([known limitations](known-limitations.md)).
- *History of a key.* dlt has an SCD2 strategy. Silver here has the state of each key now, and its history is an extension.

## Apache NiFi

Read: [the overview](https://nifi.apache.org/nifi-docs/overview.html), [the user guide](https://nifi.apache.org/nifi-docs/user-guide.html) (its first part and its section on execution engines).

**What it gives managed.** A system that is always on and moves data between systems as it arrives, with flows built in a web interface, where a change takes effect at once. Queues between the steps of a flow that "can have upper bounds on load, which enable back pressure", and an order of priority for what waits in them. "Fine-grained data provenance for all data received, forked, joined cloned, modified, sent, and ultimately dropped", recorded and indexed as objects go through. Guaranteed delivery, by a write-ahead log and a content repository of its own. A zero-leader cluster, whose coordinator ZooKeeper elects.

**The same idea here.** An audit trail of what happened to the data, and the lineage of a row.

**What this engine had to solve by hand.**
- *A different shape.* NiFi is a service that holds data in flight; this is a command that starts, moves a batch and ends, with its configuration in git and no interface. There is no back pressure because there is no flow: a batch is bounded by its plan (a range of time, a number of files), and what does not fit is the next batch.
- *Provenance of a batch, not of each object.* A row says the run and the batch that wrote it, a batch what it read and the version of the table that it made ([the architecture](architecture.md#where-the-data-and-the-state-are)). What NiFi records for each object as it is forked and joined, this does not.

## Databricks Auto Loader

Read: [Auto Loader](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/), [schema inference and evolution](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema), [file detection modes](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/file-detection-modes), [production](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/production), [FAQ](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/faq).

**What it gives managed.** A Structured Streaming source, `cloudFiles`, that finds new files in cloud storage by listing a directory or by the notifications of the storage, and remembers them: "their metadata is persisted in a scalable key-value store (RocksDB) in the checkpoint location". Files are processed exactly once; one that is written again is not read again unless the stream is told to, and then "Auto Loader cannot guarantee which file version will be processed". It infers a schema and evolves it by a mode (`addNewColumns`, `rescue`, `failOnNewColumns`, `none`), keeps what does not fit in a `_rescued_data` column, and writes records that cannot be parsed to a path of their own. With the `AvailableNow` trigger it runs as a batch. The pages read name cloud storage and Databricks; they do not say that it runs on open source Spark.

**The same idea here.** The nearest relative of the file connector: files are not moved, a registry says which were taken, a policy says what a new column does, and what does not fit is rescued under the same name.

**What this engine had to solve by hand.**
- *The registry of files, as rows.* Which files a batch takes is a plan written in PostgreSQL before any is read, each known by its name, its size and its time; a batch whose files changed between its plan and its read is given up and planned again ([ADR-0018](../adr/0018-a-run-gives-up-a-batch-whose-source-changed.md)). A file written again under its name is another file, and is ingested again: Bronze keeps what was received.
- *The file that cannot be read.* Cut short, of another encoding, with a line too long for memory: each is told apart by what Spark raises for it, and stops its source or is skipped and recorded, as the source says ([ADR-0023](../adr/0023-a-file-that-cannot-be-read.md), [ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md)).
- *No notifications, no stream.* A directory is listed by each run, on a local disk. The scale that file notifications are for is not this project's.

## Delta Lake's own support for several writers

Read: [storage configuration](https://docs.delta.io/latest/delta-storage.html), [concurrency control](https://docs.delta.io/latest/concurrency-control.html), [catalog-managed tables](https://docs.delta.io/latest/delta-catalog-managed-tables.html), [table batch reads and writes](https://docs.delta.io/latest/delta-batch.html) (for the idempotent write, in part).

**What it gives.** Delta's transactions rely on three guarantees of the storage, one of them mutual exclusion: "Only one writer must be able to create (or rename) a file at the final destination." Its documentation says which storages give it: HDFS has "full transactional guarantees for concurrent reads and writes from multiple clusters", as do the object stores of Azure and Google; "S3 currently does not provide mutual exclusion"; and "you should not use the local file system for testing concurrent writes". For S3 it has a `LogStore`, `S3DynamoDBLogStore`, which "uses DynamoDB to provide the mutual exclusion that S3 is lacking", described as experimental and "only safe when all writers use this LogStore implementation as well as the same DynamoDB table and region". And from Delta 4.0.1 a table can be catalog-managed: "the catalog coordinates commit atomicity", and such a table is not reached by its path. Above the storage, optimistic concurrency says which operations conflict, and a writer may give each write an application id and a version so that a write done twice is skipped.

**What this engine uses as it is.** Optimistic concurrency, whose conflicts a run tries again or plans again ([ADR-0010](../adr/0010-concurrent-write-conflict-handling.md)); and the idempotent write, which is what puts the number of a batch into its commit.

**What this engine had to solve by hand.**
- *Mutual exclusion on a local file system.* The case that the documentation says not to rely on is the one this project runs on, and the loss was measured first, with Delta's default `LogStore` and several processes ([RED](../spikes/logstore-red.md)). `PostgresLogStore` is the same extension point and the same idea as `S3DynamoDBLogStore`, with PostgreSQL in the place of DynamoDB: an entry for each version, which one writer can insert, before the commit file exists ([ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md)), and the same harness with no commit lost ([GREEN](../spikes/logstore-green.md)).
- *What a commit is held to, besides its version.* The entry also says the epoch of the lease that the commit was made under, the version of the table that its rows were shaped against, and the rows that its run counted; a commit that does not match is refused before it has a version ([ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0026](../adr/0026-a-commit-names-the-version-its-rows-were-shaped-against.md), [ADR-0032](../adr/0032-a-commit-is-held-to-the-rows-that-its-run-counted.md)).
- *What it does not have.* The caveat is the same as the one of `S3DynamoDBLogStore`: it is safe while every writer of a table uses it, and a table written around it is marked and refused. A catalog that coordinates the commits is where Delta is going, and would take the place of this `LogStore`; it needs a catalog server, which this project chose not to run.

## Metadata-driven frameworks built in-house

There is no documentation to read here, and nothing in this part is from a source that can be cited: it is the pattern as it is commonly described, of large organisations that ingest hundreds of sources with one generic Spark job, a table or a file of metadata for each ingestion, and a corporate scheduler above it.

**The same idea here.** Exactly this project's: configuration, and not code, for each source; one engine; an audit trail.

**What this engine had to solve by hand.** Such a framework can lean on its scheduler to run one job at a time on a source, and on its platform for the rest. This one leans on neither: that two triggers overlap, that a retry starts while the first attempt is still alive, that two sources write one table, are cases that the engine itself has to get right, and that its tests make happen.

## What they give that this does not

Stated once, so that nothing above reads as a claim to the contrary: connectors for hundreds of systems; change data capture; streaming; a web interface; a managed service that somebody else operates; the history of a key; a scale that is proven by its users. This project is tested on one machine and a local disk ([known limitations](known-limitations.md)).

## What this had to build, and why it is worth showing

- A batch that is in its table once, by a write-ahead log and an idempotent commit, with every point at which a process may die tried.
- A lease with fencing, held at the commit and not only at the state.
- Mutual exclusion for a table format on storage that does not give it, measured without it and with it.
- A policy for a schema that changes, decided before the table is touched and held under concurrent writers.
- The line between Bronze and Silver, and maintenance and erasure beside the runs that write.
