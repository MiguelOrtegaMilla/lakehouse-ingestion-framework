# ADR-0037 — The state of a sequence is kept in its table, and the control plane has a copy

| | |
|---|---|
| **Status** | Accepted (E12, 2026-12-28), and corrected that day after its review (§2, §4, §6, §7 and §8 say where); not built. The facts and the measures that it stands on are tests with no code of the engine (`DeltaDomainMetadataContractSpec`, `DeltaKernelDomainContractSpec`, `StateInTheTableMeasureSpec`) |
| **Supersedes** | [ADR-0005](0005-batch-wal-and-idempotent-writes.md), in where the state of a sequence is: it was in the control plane alone, and the table had the number of the last batch. The protocol of a batch, its numbering and the idempotent write stand. And the design that discovery §17 gave E12 on 2026-12-24, a state made again from what a table lets one deduce |
| **Related** | [ADR-0003](0003-control-plane-in-postgresql.md), [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0010](0010-concurrent-write-conflict-handling.md), [ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0020](0020-the-watermark-of-an-incremental-load.md), [ADR-0021](0021-operator-actions-and-backfills.md), [ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md), [ADR-0028](0028-the-silver-of-a-source.md), [ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md), [ADR-0032](0032-a-commit-is-held-to-the-rows-that-its-run-counted.md), [ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md), [ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md), [ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md) |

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
| `run` | The run that said it (§8) |
| `batch` | The number of the batch that said it: the last one that wrote anything to the lake for the sequence (§2) |
| `before` | The state of the sequence before that batch |
| `after` | The state of the sequence once that batch is committed |
| `backfill` | For the sequence of a backfill alone: its range and the length of its chunks, as they were fixed when it was created (§7) |

`before` and `after` hold what the control plane keeps today as the state of a sequence, by its kind of load: the bound of the last window of an incremental load ([ADR-0020](0020-the-watermark-of-an-incremental-load.md)), the version of Bronze that Silver has read to and the fingerprint of the key of its masks ([ADR-0028](0028-the-silver-of-a-source.md)), the progress of a backfill, nothing for a full load.

**The files that a source has read are not in the domain**, which would grow without bound. They are in the rows: each row of Bronze names the file that it came from, as today, and from here on its size and its modification time too, which is what the engine tells a file that changed by. A recovery takes the set from the rows (§7).

A sequence that shares its table with others has its own domain there, and they do not get in each other's way: two commits that say two domains from one version both commit, and a domain said while a `MERGE` or an append of another source is in flight fails neither (`DeltaDomainMetadataContractSpec`).

### 2. The order of a batch, and how the state is read

**The domain is the first thing that a batch writes to the lake** (corrected 2026-12-28, after the review of this record): before its staging, before its quarantine and before its rows.

| | A batch of Bronze, and one of Silver that does not stage | A batch of Silver that stages its rows ([ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md)) |
|---|---|---|
| 1 | The plan, in the control plane | The plan, in the control plane |
| 2 | The read, which writes nothing | **The domain**, batch N |
| 3 | **The domain**, batch N, with the state before and after | The read, which writes the staging under N |
| 4 | The quarantine, under N, where records were set apart | The quarantine, under N |
| 5 | The rows, with the transaction N | The rows, with the transaction N |
| 6 | The batch and its state, in the control plane | The batch and its state, in the control plane |

Whether a batch stages is in its plan, so the order of a batch is known before it reads. The domain is said under the lease of the sequence and its epoch, through the LogStore of the engine, as every write of the batch is.

Why first. The quarantine and the staging are written under the number of the batch, and Delta skips a write under a number that a table has. A domain said after them would leave, at a death between, a quarantine with a number that the state does not have; and two writers that plan the same number would each find the other's records there, taken for their own. Said first, the domain is where two writers of one sequence meet before either has written anything else (§8).

The transaction of the rows is what commits the batch, as it always was: it is in the same commit as the rows. The domain says what that commit means.

| What the table has | The state of the sequence |
|---|---|
| The feature, no domain of the sequence and no transaction of it | The beginning |
| A transaction equal to `batch` | `after`: the batch is committed |
| A transaction less than `batch`, or none | `before`: the batch said its domain, and its rows are not in the table |
| Anything else: a transaction and no domain, a transaction greater than `batch`, a table without the feature | No state that can be read: the table is refused |

**What `batch` is, and is not.** It is the last batch of the sequence that wrote anything to the lake: no quarantine, no staging and no table has a number of this sequence in this table greater than it. It is not the greatest number that was ever planned. A batch that is given up before it says its domain ([ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), `abandon-batch`) has a number that the control plane alone knows, and nothing in the lake has it. One that is given up after its domain leaves the table at `before`, and the next batch says its own number over it. So the number of the next batch is never taken from the domain alone: the control plane has every number that it gave, and where it is lost, the floor of §7.

A writer that lost its lease and commits the rows of a batch late, after the domain of the next was said, is refused by its epoch at the LogStore, as today ([ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md); `PostgresLogStoreDeltaSpec`, "Delta's commit under an epoch that a later one replaced is refused, and not tried again"). The commit of the domain is held to the epoch in the same way (`DeltaKernelDomainContractSpec`, "a commit of Kernel under an epoch that a later one replaced is refused").

### 3. Every batch that is committed leaves its transaction, with rows or without

Today a batch whose files are empty is committed in the control plane and leaves nothing in its table, which it does not even make, and one whose records were all rejected writes no data (`IngestionServiceSpec`). From here on every batch that the control plane has as committed leaves its transaction in its table (decided 2026-12-28).

- **A batch that writes nothing else to the lake is one commit**: no staging, no record set apart and no row. The transaction N and the domain go together, with nothing else, and the state reads as `after` at once. Kernel makes it (`DeltaKernelDomainContractSpec`, "a batch of no rows is one commit of Kernel, with its transaction and its domain"): delta-spark reads the transaction, a write of the batch under its number is skipped, and Kernel does not take the number twice. This is why a batch that does not stage says its domain after its read: it knows by then.
- **A batch with records set apart and no row** says its domain, writes its quarantine, and then commits its transaction alone: two commits in its table.
- **A batch that staged and has no row** has said its domain before its read, and commits its transaction as a batch of Silver with no rows does today.

### 4. A table is made before its first batch, with the feature

A domain needs a table to be in, and a feature of the table (`domainMetadata`). The feature is of the writers of a table alone: it raises the protocol from (1, 2) to (1, 7), readers are not held to it, and a writer that is not the engine has to support version 7.

The first commit that says a domain to a table without the feature gives it the feature, and so carries the metadata and the protocol of the table, which the LogStore takes for a change of the table under every other writer ([ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md)). **So the feature is given as the table is made** (decided 2026-12-28): the run that finds no table makes it, with an append of no rows that has the schema of its batch and the properties of the table, the feature among them. It is a write by the public interface, as the first write of a table is today. The domain said to a table made so is a commit of two lines, and changes nothing of the table (`DeltaKernelDomainContractSpec`, "a table made with the feature takes a domain with no change of what it is").

**A run that dies between making the table and saying its domain** leaves a table with the feature and no state, which reads as the beginning: what it is. The run that follows plans its batch as the first.

**Two sources that share a table, and make it at once.** One of the two commits takes version 0. The other is told by Delta of the first, and is tried again against the table that is there, as the first writes of two sources to one table are today ([ADR-0010](0010-concurrent-write-conflict-handling.md); `PostgresLogStoreEndToEndSpec`, `SilverConflictSpec`, "two sources whose first batches make one table of Silver at once both have their rows"): its rows are judged by the policy of its source against the schema of the first.

**A table that nothing was ever written to may be made again.** A table made for a batch that was never committed has the schema of a read that nobody kept. If the files changed meanwhile ([ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md)), the next read may differ, and the policy of the source would judge it against a table that no row was ever written to. The run that writes to such a table first gives it the schema of its own batch, in place, by a write of no rows that replaces the schema. The table is never deleted for it. The condition is of the whole table, and not of the sequence (corrected 2026-12-28):

- **no transaction of any sequence**, and
- **no domain of any sequence**: nobody has said a batch to it, and
- **no file of data.**

A table that another source shares fails it as soon as that source says its first domain, and is then a table as any other, judged by the policy.

**And it holds until the commit.** The commit that replaces the schema names the version at which the run looked, and is refused if any commit came after it, of whatever kind: a domain of another source among them, which [ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md) would let through, since a domain changes nothing that rows are shaped against. This asks one thing more of the LogStore than it has. The run that is refused looks again, and finds a table that is no longer empty. The other way round, a source that made the table and has its schema replaced before it says its domain is refused at the commit of its rows by ADR-0026 as it is, and shapes them again against the table.

*For the step that builds it, with a test of two sources:* a source that made the table and said its domain, and another that comes with another schema, which does not replace it; and the two at once, at each point, where one of them is refused and looks again.

### 5. The commit of the domain is made with Delta Kernel, behind an interface of the engine

**Kernel, and only what is needed of it** (decided 2026-12-28): the commit that says a domain, the commit of a batch that writes nothing else, and the reading of a domain. The transaction of a batch goes on being read with delta-spark, as today.

What is used, all of it public: `Table.forPath`, `Table.createTransactionBuilder`, `TransactionBuilder.withDomainMetadataSupported`, `withTransactionId`, `withMaxRetries` and `build`, `Transaction.addDomainMetadata`, `getReadTableVersion` and `commit`, `Table.getLatestSnapshot` and `getSnapshotAsOfVersion`, `Snapshot.getDomainMetadata`, `DefaultEngine.create`, and the Hadoop setting that names the LogStore of a scheme to Kernel (`io.delta.kernel.logStore.<scheme>.impl`), which the engine sets to its own.

- **Its commit goes through the LogStore of the engine**, on the thread that asks: the registry has the commit with its run, and a commit under an epoch that another replaced is refused. This was the condition for using it.
- **It shares the table with delta-spark.** Batches with their transaction, a `MERGE`, a `DELETE` and a checkpoint between its commits, and each reads what the other wrote. Kernel writes no checksum file where delta-spark writes its own, and nothing fails for it. A commit that a dead writer took and did not publish is written after.
- **It is built with no retries, and the engine retries.** By itself Kernel asks for a version again up to 200 times after a failure of its storage, which is what a refusal of the LogStore is to it: a commit refused for its epoch took 2,963 ms to fail so, and 23 ms with none. With none, the two failures are told apart by their causes (`DeltaKernelDomainContractSpec`, "a transaction of Kernel with no retries that another writer beat to its version is told so, and not as one whose epoch is not in force"): a version that another writer took has the file that was there (`FileAlreadyExistsException`), and the engine starts the transaction again from the table as it is, up to a number of times; an epoch that is not in force has that refusal (`EpochNotInForceException`), and the run ends.
- **A domain is said in place of the one that the run read, or not at all** (corrected 2026-12-28; §8). The transaction says the version that it read (`getReadTableVersion`). The domain of the sequence at that version must be the one that the run compared with its copy before it planned (§6), or nothing is said. And Kernel refuses a commit that says a domain which another commit said after that version (`DeltaKernelDomainContractSpec`: the same domain twice from one version, and one of the two commits). The engine starts again from the table as it is, and finds the domain of the other. *The two halves are public and the second is tested; the whole, as one test, is of the step that builds it.*
- **It adds no dependency.** `delta-kernel-api` and `delta-kernel-defaults` 4.4.1 are in the graph of delta-spark 4.4.1.
- **Its interfaces are marked `@Evolving`.** Between 4.4.1 and 4.5.0 nothing of the list above changes or is deprecated (read from the classes of both). The public `Snapshot` loses nine methods in that one version, `getLatestTransactionVersion` among them, which is why the transaction is not read with it. `DeltaKernelDomainContractSpec` is the alarm: it uses what the engine will use, and fails to compile or to pass when that changes.

**The place of the state is behind an interface of the engine, with no type of Kernel or of Delta in it** (decided 2026-12-28): what the state of a sequence in a table is, to say the domain of a batch in place of the one that was read, to commit a batch that writes nothing else. Its answers are of the engine too: said, the version was lost, the domain is another's, the epoch is not in force. Its tests are written against the interface, as a contract that another implementation would have to pass.

### 6. Before a run plans: the numbers of three tables, and the state

Two checks, under the lease and before anything is planned. Neither takes the place of the other (corrected 2026-12-28).

**The numbers, as today** ([ADR-0005](0005-batch-wal-and-idempotent-writes.md), As built P12.6 and P12.8). No batch is planned under a number that a table has. The run asks every table that its sequence writes under the number of a batch for the last one that it has: **its own, the quarantine of its source in the layer, and the staging of a sequence that has one**. A quarantine is of a source and not of the table that the source is given, so it can have numbers that the domain of a new table does not: without this check, the records set apart by the batch that used such a number again would be skipped by Delta, and counted as written. The control plane is ahead of all three, or nothing is planned.

**The state, new.** The run reads the domain of its sequence from the snapshot of its table, with no scan: 10 ms with Kernel on a table loaded anew, beside the 6 ms of the question that a run asks its table today. It compares it with its copy.

| What the copy has | What the table has | What the run does |
|---|---|---|
| No batch planned | The state of the copy, said by a run that the control plane has | It plans |
| Batch N planned | The transaction N: the rows are there, or the one commit of a batch that wrote nothing else | **It rolls the batch forward** ([ADR-0005](0005-batch-wal-and-idempotent-writes.md) §3, step 7), as today. The table is ahead of the copy by the batch that the copy planned, and by nothing else: this is no refusal |
| Batch N planned | The domain N, and no transaction N | It runs the plan again. The domain is not said twice |
| Batch N planned | The domain of the batch before, as the copy has it | It runs the plan again, and says the domain |
| Batch N given up | The domain N, and no transaction N | It plans the next: the state is `before`, which is the state of the copy |
| Anything | A domain or a transaction of a batch that the copy does not know; a domain said by a run that the control plane does not have, or by another control plane (§8) | **Refused.** The table is ahead of the copy: a control plane restored from an earlier copy, made anew, or another. The message names `recover-state` |
| Anything | The numbers of the copy, and another state | **Refused.** An action that sets the state did not end (§7), and the message names it and `recover-state` |
| A batch committed | No transaction of it: the target of the source was changed, the table replaced or put back from a copy | **Refused** until a `reset-state`, with the command in the message (decided 2026-12-28) |
| Anything | No state that can be read (§2) | **Refused** |

In every row but the last four the planned batch, where there is one, is held to the three tables as today: its quarantine and its staging are written again under its number, which Delta skips where they are there.

### 7. `recover-state` and `reset-state` write the table first, and then the copy

**Everything that sets the state of a sequence says it in the table, and then in the control plane**: a batch, `reset-state` and `recover-state` alike. What dies between the two leaves the table ahead of the copy, which the check of §6 refuses with the command that finishes it. The other order would leave a copy that the table does not bear out, and the table is what a recovery reads.

**`recover-state`** is an action of an operator, a run of its own under the lease of the sequence, with `--reason` ([ADR-0021](0021-operator-actions-and-backfills.md)). On a control plane that was made anew, or restored, the order is:

| | What | If it dies after it |
|---|---|---|
| 1 | `migrate`, where the control plane is new | Nothing of the lake was touched. Run it again |
| 2 | `maintain-table align-epochs` ([ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md)): the epochs of the leases are raised to those that the coordination store has in force | The leases are raised and no state is recovered: every run of the sequence is refused by §6, and names `recover-state`. It never lowers an epoch, and is run again as it was |
| 3 | `recover-state` takes the lease, announces its epoch, and reads the state from the table. Without step 2 its epoch is refused by the store, with the command of step 2 in the message, and nothing is written | Nothing was written |
| 4 | **It says the domain again, as it is, with its own control plane and its own run in it** (corrected 2026-12-28). Without this the next run would find a domain of another control plane, and be refused | The table says this control plane, and the copy has nothing: every run is refused by §6, and names `recover-state`, which run again finds its own domain, says nothing, and goes on with step 5 |
| 5 | In one transaction of the control plane: the state, the floor of the numbers, the files, and the row of the action | Done |

- **The state** is the one that §2 reads. A batch that the table has as said and not committed is not made up: the copy is left at `before`, and the audit trail that was lost is not made again.
- **The floor** is the greatest number that the domain, the transactions of the table, those of the quarantine of the source and those of its staging have (corrected 2026-12-28). The next batch is numbered after the greater of the floor and what the control plane knows, as the design of 2026-12-24 had it.
- **The files**, for a source of files, are those that the rows of Bronze name, with their size and their time: 376 ms for the thousand files of a million rows, and 640 ms for a hundred thousand files, on the machine that measured it.
- **A staging that the batch of a lost control plane left** is emptied before the next plan, as what a batch that is no longer planned leaves is today.

**`reset-state`** ([ADR-0021](0021-operator-actions-and-backfills.md) §3) is refused with a batch planned, as today. It says the domain with the state that it sets, under the number that the domain has, and then records it in the control plane with its reason. If it dies between the two, the table has the state that was set and the copy the one of before: every run is refused by §6, and the action run again as it was says nothing new to the table and ends in the control plane. `recover-state` ends it too, by taking what the table says, with its own reason in place of the one that was lost.

`abandon-batch` writes nothing to the table: a batch that is given up leaves the state at `before`, whether the control plane remembers that it was given up or not.

**A backfill** ([ADR-0021](0021-operator-actions-and-backfills.md) §5) has a domain of its own, with its range and the length of its chunks, as they were fixed when it was created, and its progress as its state. **`recover-state --backfill <id>` makes it again in the control plane**, with its range, its chunk and its progress, complete or not, and the command of the backfill run again as it was resumes it. This takes the place of what the design of 2026-12-24 had, a backfill created again under another id. What is not recovered is who created it and why: the run and the reason of the recovery stand for them. A backfill that was created and said no chunk has nothing in the table, and is created again by its command. *The operator names the id:* Kernel reads a domain by its name and lists none by a public method; whether a dry run lists the backfills of a table by what is not public is of the step that builds it.

**What the rows do not name is a limit, and accepted** (decided 2026-12-28): a file that left no row in Bronze, because it was empty, was skipped as one that cannot be read, or had all its records rejected. After a recovery such a file is read again. Its records may be in the quarantine twice. And if the configuration of the source changed since, a file that was rejected then may be taken now. `recover-state --dry-run` lists the files of the landing zone that would be read again, and writes nothing.

**What the two columns cost** (`StateInTheTableMeasureSpec`, on a narrow table of a million rows; the percentages are over a table that has the path of the file already, as every table of Bronze has today):

| Rows for each file of the source | Bytes more a row | The table grows |
|---|---|---|
| 1,000 | 2.5 | 11.5 % |
| 10 | 11.6 | 43.1 % |

Accepted (decided 2026-12-28). A table with wider rows grows by the same bytes and a smaller share.

### 8. Whose a domain is: the control plane, and the run

A control plane has an identity, made when its schema is. The state says which one wrote it, and a run of another is refused: it is how a control plane that was made anew over a lake is told from the one that wrote it. `recover-state` is what takes a table over, by an operator who says why.

It is a field, and not part of the `txnAppId` (weighed, as discovery §17 asked): in the name of the transaction it would make the numbers of two control planes impossible to mix, and would change the naming of ADR-0005, what `_batch_seq` means and the views, and leave the history of a table in two sequences. The refusal gives the same safety without them.

**The identity does not tell a control plane from a copy of itself** (found by the review of this record, 2026-12-28). A PostgreSQL that is restored from a copy has the identity of the original. If the original is not gone, the two are one control plane to this field. What tells them apart is the run:

- **The domain names the run that said it, and a run takes a domain for its own control plane's only if the control plane has that run.** A copy does not have the runs that came after it was taken, and the original does not have those of the copy: each is refused at the first domain that the other said (§6).
- **And a domain is said in place of the one that was read, or not at all** (§5). Two runs that plan the same number from the same state, one in each, both come to say the domain first, before either has written anything else (§2): one says it, and the other finds a domain of a run that it does not have, and is refused with nothing written.

So the state of a sequence is not written by two control planes, with one identity or with two, and neither takes a batch of the other for its own.

**What this does not make of two control planes over one lake: supported.** It is a limit, and it stays:

- Their leases do not see each other. What holds two of their writers to one turn is the coordination store, where they share it ([ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md) §4: an epoch is of the run that announced it), and where each has a copy of it, the LogStore, which taints a table that has a commit that its registry does not ([ADR-0004](0004-postgresql-coordinated-delta-logstore.md)).
- The maintenance of one does not see the runs of the other: a vacuum counts the runs in flight of its own control plane ([ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md)), and an erasure takes the leases of its own ([ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)).
- **The runbook of a control plane that is restored says it first** (the step of the runbooks): the original is stopped for good, its roles revoked or its database gone, before the copy runs anything but `migrate`.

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

### 12. What the tests of the steps cover

The matrices of faults of each step that builds this have a death **between each pair of writes**, in the order of §2, §4 and §7, each in two ways: with the control plane kept, where the next run finishes the batch; and **with the control plane lost after it**, made anew and restored from a copy taken before the batch, where `recover-state` and the run after it do. The ledger says the same of both: each row of the source is in its table once, and what is twice in a quarantine is what §7 names.

| The writes of | Between which a run dies |
|---|---|
| A batch | The plan, the table made (§4), the domain, the staging, the quarantine, the rows, the control plane; and the one commit of a batch that writes nothing else |
| `reset-state` | The domain and the control plane |
| A control plane made anew | `align-epochs`, the domain of `recover-state`, and its transaction in the control plane |
| A backfill | The same as a batch, for a chunk, and its recovery half way |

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
- **The domain said last, just before the rows** (what this record had first). A batch with no rows would always be one commit. But the quarantine and the staging would be written before the state knew of the batch, and two writers of one sequence would meet there, where Delta skips the second and says nothing (§2).
- **The comparison of the state in place of the guard of the numbers** (what this record had first). The quarantine is of the source and not of its table, and has numbers that the state of a new table does not (§6).

## Consequences

- **The tables of 1.0.0 are not read.** They have no feature and no domain, and are refused. The number of the version that carries this is decided at its tag.
- **A commit more for each batch that writes something**: 41 ms here, on a local disk. On object storage it was not measured, and a commit there costs more: it is to be measured where E1 runs. A batch that writes nothing is one commit, where today it is none, and one with records set apart and no row is two.
- **The protocol of every table of the engine is (1, 7)**, with `domainMetadata`. A reader is not held to it; a writer that is not the engine is.
- **The engine depends on an interface that may change between versions of Delta.** An upgrade runs `DeltaKernelDomainContractSpec` first.
- **`OPTIMIZE`, `DELETE`, `REORG … PURGE`, `VACUUM`, a checkpoint and the cleaning of the log leave the state where it is** (`DeltaDomainMetadataContractSpec`), so the compaction, the vacuum, the erasure and the expiry of the engine need nothing for it.
- **A table with the domains of a thousand sequences** has a checkpoint of 83 KB where one domain makes 21 KB, and Kernel loads it in 13 ms. The domain of a backfill that ended stays.
- **The control plane is still what coordinates**: the leases, the epochs and the claim of each version are in PostgreSQL, and no run starts without it. What changes is that a control plane that is lost no longer takes the state of its sources with it.
- **For several clusters (E1, E2):** any process that can read a table can read the state of its sequences, and a second control plane is refused, by its identity or by the runs that it does not have (§8). A run does not take a table over by itself: taking over is an operator's, by `recover-state`. Two control planes over one lake stay unsupported (§8).

**Limits, accepted:**

- The files that left no row in Bronze are read again after a recovery (§7).
- A table cannot be restored until the command of E14 is built (§9).
- A batch that said its domain and was not committed when the control plane was lost may have left its rejected records in the quarantine, and they are there twice once it is read again.
- Two control planes over one lake, a control plane and a copy of it among them (§8).

**Left for the steps that build it**, each with its test: the commit that is refused if anything came after the version that it names, which the LogStore does not have (§4); the table of Silver made before the read of a batch that stages, from the schema that the batch will have (§2); what Silver reads of the commit of a whole snapshot with no row in Bronze, which Kernel would write with no `userMetadata`: if it needs what delta-spark writes there, that batch is two commits; `adopt` and a table with rows and no state (§9); what the check of an erasure against the landing zone costs (§10); what the views read of a commit that says no `userMetadata`, as the commit of a domain cannot; and what the state says of the configuration that a sequence was loaded with ([ADR-0021](0021-operator-actions-and-backfills.md)).
