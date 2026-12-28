# ADR-0037 — The state of a sequence is kept in its table, and the control plane has a copy

| | |
|---|---|
| **Status** | Accepted (E12, 2026-12-28); not built. The facts and the measures that it stands on are tests with no code of the engine (`DeltaDomainMetadataContractSpec`, `DeltaKernelDomainContractSpec`, `StateInTheTableMeasureSpec`) |
| **Supersedes** | [ADR-0005](0005-batch-wal-and-idempotent-writes.md), in where the state of a sequence is: it was in the control plane alone, and the table had the number of the last batch. The protocol of a batch, its numbering and the idempotent write stand. And the design that discovery §17 gave E12 on 2026-12-24, a state made again from what a table lets one deduce |
| **Related** | [ADR-0003](0003-control-plane-in-postgresql.md), [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0020](0020-the-watermark-of-an-incremental-load.md), [ADR-0021](0021-operator-actions-and-backfills.md), [ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md), [ADR-0028](0028-the-silver-of-a-source.md), [ADR-0032](0032-a-commit-is-held-to-the-rows-that-its-run-counted.md), [ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md), [ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md) |

## Context

The rows of a sequence are in a Delta table and its state is in PostgreSQL: the number of its last batch, the bound of its last window, the files that it has read, the version of Bronze that its Silver has read to. The two are written one after the other ([ADR-0005](0005-batch-wal-and-idempotent-writes.md)), and the protocol recovers a run that dies between them. What it does not recover is a control plane that is lost, or restored from a copy earlier than its tables: the tables have batches that the control plane does not remember. Since P12.6 such a run is refused (discovery §20), and the ways out are the control plane that wrote the table or a table of its own for the source.

The design of 2026-12-24 made the state again from the table: the last batch from its transactions, the watermark from the statistics of a column, the files from the rows. It deduces, and each deduction has a case where it is wrong.

Decided on 2026-12-28, before anything was built:

- **The table is the source of truth, and PostgreSQL a copy.** The state of a sequence goes with its rows, so that the two cannot disagree, and a recovery reads it and deduces nothing.
- **No compatibility with the tables of 1.0.0.** Nobody uses the engine yet. A table without its state is refused, with a clear message.
- **It must not close the door to several nodes and several clusters** (E1, E2).

What Delta has for it was looked for first, with no code of the engine (E12, step a):

- **What a commit says of itself does not last.** The `commitInfo` of a commit, where `userMetadata` is, is in no checkpoint, and is gone when Delta cleans the log. The transactions of a table (`txn`) and its domains of metadata (`domainMetadata`) are in the checkpoint and outlive both (`DeltaDomainMetadataContractSpec`, "a domain outlives the commit that said it, and what a commit says of itself does not").
- **A domain cannot go in the commit of the rows.** delta-spark has no public way to say a domain, in 4.4.1 or in 4.5.0 (read in the sources of both): not in `DeltaTable`, not in the options of a write, not in a setting. A `MERGE` opens a transaction of its own and commits the actions that it made, and nothing public reaches it. The transaction of a batch (`txnAppId`, `txnVersion`) is what a write can say.
- **Delta Kernel says a domain by a public method.** `Transaction.addDomainMetadata`, in `delta-kernel-api`, which delta-spark 4.4.1 depends on at its own version: it is in the classpath already.

So the state cannot be in the same commit as the rows. It can be in the same table, in a commit of its own, tied to the commit of the rows by the number of the batch.

## Decision

### 1. The state of a sequence is a domain of its table

Each sequence has one domain in the table that it writes, named after it (`lakehouse.ingestion/<source>/<layer>`, and the id of a backfill for a backfill, which is a sequence of its own, [ADR-0021](0021-operator-actions-and-backfills.md)). Its value is a JSON object:

| Field | What it is |
|---|---|
| `format` | The version of this object, for the day it changes |
| `control_plane` | The identity of the control plane that said it (§8) |
| `batch` | The number of the last batch that was planned for the table |
| `before` | The state of the sequence before that batch |
| `after` | The state of the sequence once that batch is committed |

`before` and `after` hold what the control plane keeps today as the state of a sequence, by its kind of load: the bound of the last window of an incremental load ([ADR-0020](0020-the-watermark-of-an-incremental-load.md)), the version of Bronze that Silver has read to and the fingerprint of the key of its masks ([ADR-0028](0028-the-silver-of-a-source.md)), nothing for a full load.

**The files that a source has read are not in the domain**, which would grow without bound. They are in the rows: each row of Bronze names the file that it came from, as today, and from here on its size and its modification time too, which is what the engine tells a file that changed by. A recovery takes the set from the rows (§7).

A sequence that shares its table with others has its own domain there, and they do not get in each other's way: two commits that say two domains from one version both commit, and a domain said while a `MERGE` or an append of another source is in flight fails neither (`DeltaDomainMetadataContractSpec`).

### 2. The order of a batch, and how the state is read

1. The batch is planned in the control plane, as today.
2. Its source is read.
3. **A commit with no rows says the domain**: batch N, with the state before and after. It is made under the lease of the sequence and its epoch, through the LogStore of the engine.
4. **The rows are committed, with the transaction N**, as today.
5. The control plane records the batch and its state, which is now a copy.

The transaction of the rows is what commits the batch, as it always was: it is in the same commit as the rows. The domain says what that commit means.

| What the table has | The state of the sequence |
|---|---|
| The feature, no domain of the sequence and no transaction of it | The beginning |
| A transaction equal to `batch` | `after`: the batch is committed |
| A transaction less than `batch`, or none | `before`: the batch was planned, and nothing of it is in the table |
| Anything else: a transaction and no domain, a transaction greater than `batch`, a table without the feature | No state that can be read: the table is refused |

A batch that is given up ([ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), `abandon-batch`) after its domain was said leaves the table at `before`, and the next plan says its own number over it. No number is used twice: `batch` is the greatest that was ever planned for the table.

A writer that lost its lease and commits the rows of a batch late, after the domain of the next was said, is refused by its epoch at the LogStore, as today ([ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md); `PostgresLogStoreDeltaSpec`, "Delta's commit under an epoch that a later one replaced is refused, and not tried again"). The commit of the domain is held to the epoch in the same way (`DeltaKernelDomainContractSpec`, "a commit of Kernel under an epoch that a later one replaced is refused").

### 3. Every batch that is committed leaves its transaction, with rows or without

Today a batch whose files are empty is committed in the control plane and leaves nothing in its table, which it does not even make, and one whose records were all rejected writes no data (`IngestionServiceSpec`). From here on every batch that the control plane has as committed leaves its transaction in its table (decided 2026-12-28).

**A batch with no rows for its table is one commit**: the transaction N and the domain, with nothing else. Kernel makes it (`DeltaKernelDomainContractSpec`, "a batch of no rows is one commit of Kernel, with its transaction and its domain"): delta-spark reads the transaction, a write of the batch under its number is skipped, and Kernel does not take the number twice. That is why the domain is said after the read (step 3) and not before it: a batch that turns out to have no rows costs one commit, and not two.

### 4. A table is made before its first batch, with the feature

A domain needs a table to be in, and a feature of the table (`domainMetadata`). The feature is of the writers of a table alone: it raises the protocol from (1, 2) to (1, 7), readers are not held to it, and a writer that is not the engine has to support version 7.

The first commit that says a domain to a table without the feature gives it the feature, and so carries the metadata and the protocol of the table, which the LogStore takes for a change of the table under every other writer ([ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md)). **So the feature is given as the table is made** (decided 2026-12-28): the run that finds no table makes it, with an append of no rows that has the schema of what it read and the properties of the table, the feature among them. It is a write by the public interface, as the first write of a table is today. The domain said to a table made so is a commit of two lines, and changes nothing of the table (`DeltaKernelDomainContractSpec`, "a table made with the feature takes a domain with no change of what it is").

**A run that dies between making the table and saying its domain** leaves a table with the feature and no state, which reads as the beginning: what it is. The run that follows plans its batch as the first.

*Left for the step that builds it, with a test:* such a table has the schema of a read whose batch was never committed. A batch read again has the same one. If the files changed meanwhile ([ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md)), the next read may differ, and the policy of the source would judge it against a table that no row was ever written to. The proposal is that a table with no transaction of any sequence is made again by the run that writes to it first.

### 5. The commit of the domain is made with Delta Kernel, behind an interface of the engine

**Kernel, and only what is needed of it** (decided 2026-12-28): the commit that says a domain, the commit of a batch with no rows, and the reading of a domain. The transaction of a batch goes on being read with delta-spark, as today.

What is used, all of it public: `Table.forPath`, `Table.createTransactionBuilder`, `TransactionBuilder.withDomainMetadataSupported`, `withTransactionId`, `withMaxRetries` and `build`, `Transaction.addDomainMetadata` and `commit`, `Table.getLatestSnapshot`, `Snapshot.getDomainMetadata`, `DefaultEngine.create`, and the Hadoop setting that names the LogStore of a scheme to Kernel (`io.delta.kernel.logStore.<scheme>.impl`), which the engine sets to its own.

- **Its commit goes through the LogStore of the engine**, on the thread that asks: the registry has the commit with its run, and a commit under an epoch that another replaced is refused. This was the condition for using it.
- **It shares the table with delta-spark.** Batches with their transaction, a `MERGE`, a `DELETE` and a checkpoint between its commits, and each reads what the other wrote. Kernel writes no checksum file where delta-spark writes its own, and nothing fails for it. A commit that a dead writer took and did not publish is written after.
- **It is built with no retries, and the engine retries.** By itself Kernel asks for a version again up to 200 times after a failure of its storage, which is what a refusal of the LogStore is to it: a commit refused for its epoch took 2,963 ms to fail so, and 23 ms with none. With none, the two failures are told apart by their causes (`DeltaKernelDomainContractSpec`, "a transaction of Kernel with no retries that another writer beat to its version is told so, and not as one whose epoch is not in force"): a version that another writer took has the file that was there (`FileAlreadyExistsException`), and the engine starts the transaction again from the table as it is, up to a number of times; an epoch that is not in force has that refusal (`EpochNotInForceException`), and the run ends.
- **It adds no dependency.** `delta-kernel-api` and `delta-kernel-defaults` 4.4.1 are in the graph of delta-spark 4.4.1.
- **Its interfaces are marked `@Evolving`.** Between 4.4.1 and 4.5.0 nothing of the list above changes or is deprecated (read from the classes of both). The public `Snapshot` loses nine methods in that one version, `getLatestTransactionVersion` among them, which is why the transaction is not read with it. `DeltaKernelDomainContractSpec` is the alarm: it uses what the engine will use, and fails to compile or to pass when that changes.

**The place of the state is behind an interface of the engine, with no type of Kernel or of Delta in it** (decided 2026-12-28): what the state of a sequence in a table is, to say the plan of a batch, to commit a batch with no rows. Its answers are of the engine too: said, the version was lost, the epoch is not in force. Its tests are written against the interface, as a contract that another implementation would have to pass.

### 6. A run compares its copy with the table before it plans

Every run reads the state of its sequence from the table before it plans a batch, from the snapshot and with no scan: 10 ms with Kernel on a table loaded anew, beside the 6 ms of the question that a run asks its table today.

| What it finds | What it does |
|---|---|
| The copy and the table say the same | It plans |
| A batch planned in the copy that the table has as planned, or has not heard of | The recovery of [ADR-0005](0005-batch-wal-and-idempotent-writes.md), as today |
| The table is ahead of the copy: a control plane restored from an earlier copy, or made anew | Refused, and the message names `recover-state` |
| The copy is ahead of the table, or the table is another: its target was changed, or the table replaced | Refused until a `reset-state`, with the command in the message (decided 2026-12-28) |
| A table with no state that can be read (§2) | Refused |

This takes the place of the guard of P12.6, which compared numbers alone.

An action of an operator that sets the state of a sequence (`reset-state`) says it in the table, as a commit of the domain, and then in the copy.

### 7. `recover-state` reads the state, and deduces nothing

An action of an operator, a run of its own under the lease of the sequence, with `--reason` ([ADR-0021](0021-operator-actions-and-backfills.md)): it reads the state of the sequence from its table and writes it to the control plane. A batch that the table has as planned and not committed is not made up: the copy is left at `before`, and the next plan takes the number after it. The audit trail that was lost is not made again.

For a source of files it takes the files that the rows of Bronze name, with their size and their time: 376 ms for the thousand files of a million rows, and 640 ms for a hundred thousand files, on the machine that measured it.

**What the rows do not name is a limit, and accepted** (decided 2026-12-28): a file that left no row in Bronze, because it was empty, was skipped as one that cannot be read, or had all its records rejected. After a recovery such a file is read again. Its records may be in the quarantine twice. And if the configuration of the source changed since, a file that was rejected then may be taken now. `recover-state --dry-run` lists the files of the landing zone that would be read again, and writes nothing.

**What the two columns cost** (`StateInTheTableMeasureSpec`, on a narrow table of a million rows; the percentages are over a table that has the path of the file already, as every table of Bronze has today):

| Rows for each file of the source | Bytes more a row | The table grows |
|---|---|---|
| 1,000 | 2.5 | 11.5 % |
| 10 | 11.6 | 43.1 % |

Accepted (decided 2026-12-28). A table with wider rows grows by the same bytes and a smaller share.

### 8. The identity of the control plane is a field of the state

A control plane has an identity, made when its schema is. The state says which one wrote it, and a run of another is refused: it is how two control planes over one lake are told from one. `recover-state` is what takes a table over, by an operator who says why.

It is a field, and not part of the `txnAppId` (weighed, as discovery §17 asked): in the name of the transaction it would make the numbers of two control planes impossible to mix, and would change the naming of ADR-0005, what `_batch_seq` means and the views, and leave the history of a table in two sequences. The refusal gives the same safety without them.

### 9. A RESTORE is refused by the LogStore

A `RESTORE` takes the files of a table back to a version, and neither its transactions nor its domains (`DeltaDomainMetadataContractSpec`, "a table restored to a version of before has the rows of then, and not its state of then"): the table says that a batch is committed whose rows it no longer has, and that batch written again is skipped. Nothing of the engine sees it today: through its LogStore the commit is taken as any other, with no run to its name (`DeltaKernelDomainContractSpec`, "a RESTORE through the LogStore of the engine is a commit as any other, which says what it is").

**The LogStore refuses a commit whose operation is `RESTORE`** (decided 2026-12-28), by version or by time, which have one name. It reads the first line of a commit already, for its counts ([ADR-0032](0032-a-commit-is-held-to-the-rows-that-its-run-counted.md)), and the operation is in it. The message says the way to go.

What else brings rows back was looked at:

- **A clone of an earlier version** is another table, with the rows of that version and neither the domains nor the transactions of its source (`DeltaDomainMetadataContractSpec`, "a clone of a version of before has the rows of it and nothing of its state"). It would read as the beginning, with rows in it. A table comes to the engine by `maintain-table adopt`, and that is where one with rows of the engine and no state is to be refused: for the step that builds the reading of the state.
- **A write in place of every row** brings none back, and keeps both.

**A command that restores a table and its state together** is a phase of its own after this one (discovery §17, E14). What this record leaves ready for it: the state of a version is in the snapshot of that version; `before` and `after` are whole in the domain, so that a state can be said again under a number that goes on rising; and the refusal of the LogStore is of a commit that no run of the engine vouches for, which a command of the engine can be let through.

### 10. An erasure and the files of the landing zone

An erasure deletes rows ([ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)). If it deletes the last rows that name a file, and the file is still in the landing zone, a recovery would read the file again, and the person with it. The guide has the order already: the source, the landing zone, and then `erase`.

An erasure that would delete the last rows of a file that is still in the landing zone is refused, and names the files. It goes on with an option by which the operator says that those files are to stay. It does not refuse otherwise: a file that has other rows left, or is gone from the landing zone, is no risk. *What the check costs was not measured*; it is for the step that builds it.

### 11. A table that forgets its transactions

A table that sets `delta.setTransactionRetentionDuration` forgets its transactions after that time, and the state of its sequence would read as `before`: the batch would be written again. The engine refuses to read or write such a table already, wherever it asks a table for its transactions, and a profile cannot set the property by default. From here on each layer has its test of it: Bronze has one, and Silver and the quarantines get theirs.

## Alternatives

### The three ways to say the state before the rows

Measured on one machine, with a local disk and PostgreSQL in a container, as the median of twenty (`StateInTheTableMeasureSpec`). The batch beside them is a file of ten records through the engine from end to end: 2,026 ms. The commit of more was to cost less than a tenth of a small batch.

| | A domain, by Kernel (chosen) | A domain, by a transaction of delta-spark | A row in a table of state apart |
|---|---|---|---|
| The commit of more | 41 ms, 2.0 % of the batch | 676 ms, 33.4 % | 672 ms appended, 33.2 %; 1,252 ms merged, 61.8 % |
| What it uses | A public interface, marked `@Evolving` | Classes that are not public: `OptimisticTransaction`, `DomainMetadata`, `DeltaOperations` | The public interface of delta-spark, and nothing else |
| The state and the rows | One table: copied, restored and deleted together | One table | Two tables, which can be restored, deleted or vacuumed apart |
| One domain more in a table with a thousand | 52 ms | 788 ms | Not measured |
| Where the version of Delta is not chosen | Needs Kernel in the runtime, and that it takes the LogStore of the engine | Needs classes that a platform may change or not have | Needs nothing but Delta |

**By Kernel** is the only one within the cost, and the only one of the first two that stands on a public interface. What it risks is that interface changing, which a test watches.

**By a transaction of delta-spark** costs sixteen times as much. Why was not looked into, and may be reducible. It would add to what the engine uses that is not public ([the inventory](../architecture/internal-interfaces.md)), in the path of every batch.

**A table of state apart** is what stays possible where there is no Kernel: a second implementation of the interface of §5 (decided 2026-12-28: not built). What it would need: a table of state for each table of the engine, made with it; a row appended before the rows of a batch, and the reading rule of §2 with the transaction of the table of the rows; the claims of two tables at the LogStore; its own compaction and vacuum, since it grows by a commit for each batch; `erase`, `vacuum`, the restore of E14 and `adopt` taught that a table is two; and a decision on its cost, a third of a small batch, which is over what was set here. What `platforms.md` says of each platform is what would call for it ([the platforms](../architecture/platforms.md)).

### Others

- **The state in the commit of the rows.** What was asked for first. Not possible with a `MERGE`, nor with an append by the public interface.
- **The state in `userMetadata`.** A write can say it, and it is gone at the first cleaning of the log. A source that stops for longer than the log is kept would lose its state.
- **The state deduced from the table** (the design of 2026-12-24). It needs no change to the tables. Each deduction has a case where it is wrong: a watermark from statistics that a table does not keep, a batch that left no transaction.
- **The identity of the control plane in the `txnAppId`.** §8.
- **Kernel with its own retries.** It retries a refusal that is the end of a run two hundred times.

## Consequences

- **The tables of 1.0.0 are not read.** They have no feature and no domain, and are refused. The number of the version that carries this is decided at its tag.
- **A commit more for each batch with rows**: 41 ms here, on a local disk. On object storage it was not measured, and a commit there costs more: it is to be measured where E1 runs. A batch with no rows is one commit, where today it is none.
- **The protocol of every table of the engine is (1, 7)**, with `domainMetadata`. A reader is not held to it; a writer that is not the engine is.
- **The engine depends on an interface that may change between versions of Delta.** An upgrade runs `DeltaKernelDomainContractSpec` first.
- **`OPTIMIZE`, `DELETE`, `REORG … PURGE`, `VACUUM`, a checkpoint and the cleaning of the log leave the state where it is** (`DeltaDomainMetadataContractSpec`), so the compaction, the vacuum, the erasure and the expiry of the engine need nothing for it.
- **A table with the domains of a thousand sequences** has a checkpoint of 83 KB where one domain makes 21 KB, and Kernel loads it in 13 ms. The domain of a backfill that ended stays.
- **The control plane is still what coordinates**: the leases, the epochs and the claim of each version are in PostgreSQL, and no run starts without it. What changes is that a control plane that is lost no longer takes the state of its sources with it.
- **For several clusters (E1, E2):** any process that can read a table can read the state of its sequences, and a second control plane is refused by its identity. A run does not take a table over by itself: with two control planes alive, each would be in turn by its own epochs, and nothing would hold one to the other. Taking over is an operator's, by `recover-state`.

**Limits, accepted:**

- The files that left no row in Bronze are read again after a recovery (§7).
- A table cannot be restored until the command of E14 is built (§9).
- A batch that was planned and not committed when the control plane was lost may have left its rejected records in the quarantine, and they are there twice once it is read again.

**Left for the steps that build it**, each with its test: the table with no rows whose schema is of a read never committed (§4); `adopt` and a table with rows and no state (§9); what the check of an erasure against the landing zone costs (§10); what the views read of a commit that says no `userMetadata`, as the commit of a domain cannot; and what the state says of the configuration that a sequence was loaded with ([ADR-0021](0021-operator-actions-and-backfills.md)).
