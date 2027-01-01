# ADR-0037 — The state of a sequence is kept in its table, and the control plane has a copy

| | |
|---|---|
| **Status** | Accepted (E12, 2026-12-28). **Made again on 2026-12-29, before any of it reached `main`**: the state of a sequence goes in the commit of the rows of its batch, and no longer in a commit of its own before them, which is among the alternatives with its measures and why it was left. Built so far, of what stands: the interface of the saved state and its commit by Kernel (§6), the identity of a control plane (§10), and the transaction that every committed batch of Bronze leaves (§4). The rest is not built. The facts and the measures that it stands on are tests with no code of the engine (`DeltaDomainMetadataContractSpec`, `DeltaKernelDomainContractSpec`, `StateInTheTableMeasureSpec`) |
| **Supersedes** | [ADR-0005](0005-batch-wal-and-idempotent-writes.md), in where the state of a sequence is: it was in the control plane alone, and the table had the number of the last batch. The protocol of a batch, its numbering and the idempotent write stand. And the design that discovery §17 gave E12 on 2026-12-24, a state made again from what a table lets one deduce |
| **Related** | [ADR-0003](0003-control-plane-in-postgresql.md), [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0010](0010-concurrent-write-conflict-handling.md), [ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0020](0020-the-watermark-of-an-incremental-load.md), [ADR-0021](0021-operator-actions-and-backfills.md), [ADR-0025](0025-the-schema-policy-of-a-source.md), [ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md), [ADR-0028](0028-the-silver-of-a-source.md), [ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md), [ADR-0032](0032-a-commit-is-held-to-the-rows-that-its-run-counted.md), [ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md), [ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md), [ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md) |

## Context

The rows of a sequence are in a Delta table and its state is in PostgreSQL: the number of its last batch, the bound of its last window, the files that it has read, the version of Bronze that its Silver has read to. The two are written one after the other ([ADR-0005](0005-batch-wal-and-idempotent-writes.md)), and the protocol recovers a run that dies between them. What it does not recover is a control plane that is lost, or restored from a copy earlier than its tables: the tables have batches that the control plane does not remember. Since P12.6 such a run is refused (discovery §20), and the ways out are the control plane that wrote the table or a table of its own for the source.

The design of 2026-12-24 made the state again from the table: the last batch from its transactions, the watermark from the statistics of a column, the files from the rows. It deduces, and each deduction has a case where it is wrong.

Decided on 2026-12-28, before anything was built:

- **The table is the source of truth, and PostgreSQL a copy.** The state of a sequence goes with its rows, so that the two cannot disagree, and a recovery reads it and deduces nothing.
- **No compatibility with the tables of 1.0.0.** Nobody uses the engine yet. A table without its state is refused, with a clear message.
- **It must not close the door to several nodes and several clusters** (E1, E2).

What Delta has for it was looked for first, with no code of the engine (E12, step a). A table has three places where a writer can leave something that is not a row:

| | What a commit says of itself (`commitInfo`, where `userMetadata` is) | The transactions of a table (`txn`) | Its domains of metadata (`domainMetadata`) |
|---|---|---|---|
| Who can say it | Any write by the public interface, a `MERGE` among them, in the commit of its rows | A write by the public interface, in the commit of its rows: a name and a number | No public way in delta-spark, in 4.4.1 or in 4.5.0, and none into the commit of a `MERGE`. Delta Kernel says one by a public method (`Transaction.addDomainMetadata`), in a commit of its own |
| How long it lasts | Until Delta cleans the commit out of the log: at a checkpoint, once the commit is older than the table keeps its log for (`delta.logRetentionDuration`, thirty days unless the table says otherwise). It is in no checkpoint | For as long as the table: it is in the checkpoint | For as long as the table: it is in the checkpoint |

(`DeltaDomainMetadataContractSpec`, "a domain outlives the commit that said it, and what a commit says of itself does not"; the sources of both versions for what is not public.)

So what can go in the commit of the rows does not last, and what lasts cannot go in the commit of the rows. The design of 2026-12-28 took the second: the state in a domain, said by a commit of its own before the rows of each batch. It was built for Bronze up to its measure, and the measure found what a commit more costs: delta-spark works out the state of a table again at each version at which it is asked for its transactions, so a batch with two commits took 0.6 s to 1.5 s more, more the more files its table has (Alternatives).

Decided on 2026-12-29: **the state goes in the commit of the rows, and the domain is where it is saved before that commit leaves the log.**

## Decision

### 1. The state of a sequence is in the commit of its last batch

The commit that carries the rows of a batch and its transaction says, in what it says of itself, the state of the sequence once that batch is committed. It is one commit: the rows, the number of the batch and the state are in the table together, or none of them is.

It is a field more of what every commit of the engine says already (its run, its source, its layer, the number of its batch, its counts; `CommitMetadata`):

| Field of `state` | What it is |
|---|---|
| `format` | The version of this object, for the day it changes |
| `control_plane` | The identity of the control plane that the run of the commit is of (§10) |
| `after` | The state of the sequence once the batch is committed |
| `backfill` | For the sequence of a backfill alone: its range and the length of its chunks, as they were fixed when it was created (§9) |

`after` holds what the control plane keeps today as the state of a sequence, by its kind of load: the bound of the last window of an incremental load ([ADR-0020](0020-the-watermark-of-an-incremental-load.md)), the version of Bronze that Silver has read to and the fingerprint of the key of its masks ([ADR-0028](0028-the-silver-of-a-source.md)), the progress of a backfill and whether it has read its range whole, nothing for a full load. None of it is a value of a person: the column of a watermark cannot be one that holds personal data (D-256), so the state adds nothing to what an erasure has to take out of a log ([ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)).

**It is said in Bronze, in the `MERGE` of Silver and in the commit of a batch that has no rows** (§4), by the public interface: the option of a write, and the setting of the session that a `MERGE` reads, which is how those commits say their run and their counts today.

**The LogStore holds the commit of a batch to its state, as it holds it to its counts** (decided 2026-12-29; [ADR-0032](0032-a-commit-is-held-to-the-rows-that-its-run-counted.md)): a commit made in the context of the rows of a batch that does not say the state that its run gave it gets no version. A commit of rows with no state is what this design cannot see until the control plane is lost, and the LogStore reads that line of every commit already.

**The files that a source has read are not in the state**, which would grow without bound. They are in the rows: each row of Bronze names the file that it came from, as today, and from here on its size and its modification time too, which is what the engine tells a file that changed by. A recovery takes the set from the rows (§9).

**There is no state before a batch.** A batch that is planned and not committed has nothing in its table but what its quarantine and its staging have under its number (§3): the table says the state of the batch before it, which is the state of the sequence.

### 2. The state is saved in a domain before its commit leaves the log

What a commit says of itself is gone when Delta cleans the commit out of the log. A sequence that is stopped for longer than its table keeps its log would have a transaction in its table and no state. **So the state of a sequence is saved in a domain of its table** (`lakehouse.ingestion/<source>/<layer>`, and the id of a backfill for a backfill, which is a sequence of its own, [ADR-0021](0021-operator-actions-and-backfills.md)), which lasts as long as the table does. It is said when it is needed, and not with each batch.

| Field of the domain | What it is |
|---|---|
| `format` | The version of this object |
| `batch` | The number of the batch whose state it is: the transaction that the table had of the sequence when the domain was said. None, for a sequence that has no transaction in the table |
| `state` | The state of the sequence after that batch |
| `backfill` | As in §1 |
| `control_plane`, `run` | Whose the state is: those of the commit of the batch, for a state that was saved; those of the action, for one that an action set (§9) |
| `from` | Where it was taken from: `commit`, what the commit of the batch says; `reset-state`; `recover-state`. Never the copy of the control plane (changed 2026-12-31, below) |
| `saved_by` | For a state that was saved: the control plane and the run that said the domain |

**A domain counts only for the batch that it names.** A domain of batch 5 in a table whose transaction is 7 says nothing of the state of the sequence: it is a state of before. This is what keeps a state that was saved from ever being taken for a later one (§3).

**Who saves** (decided 2026-12-29). Delta goes on cleaning its log as it does, by what the table says, and the engine calls nothing that is not public for it: what [ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) says of a log that lets its commits go stands as it is.

| Who | When | Which sequences |
|---|---|---|
| `vacuum` ([ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md)) | Before it does anything else to the table, and so before its checkpoint, which is when Delta cleans. Also when its guard lets it delete nothing | Every sequence that has a transaction in the table and whose domain does not name it |
| `erase` | Before the checkpoint that it writes of each table | The same |
| `save-state --source <id>` | When an operator asks: before a source is stopped or disabled for long | Every sequence of the source: its Bronze, its Silver and its backfills |
| `save-state --due` (decided 2026-12-31) | Every day, from whatever launches the runs | Every sequence of the control plane, of whichever source, in the configuration or not, whose last batch is not saved and was committed longer ago than half the time that its table keeps its log for, or to a table that no run has looked at |
| `reset-state`, `recover-state` | Always: they set the state, and say it (§9) | Their own |
| A run that plans nothing (decided 2026-12-29) | Once the transaction of its last batch is older than half the time that the table keeps its log for. At best (decided 2026-12-31): one that cannot save warns, and ends as it would have | Its own |
| The run that completes a backfill (decided 2026-12-29) | With the last chunk committed. At best, as the run that plans nothing | That of the backfill |

**A source that runs and has nothing to read writes no commit**: a source of files that runs every day and has had nothing new for a month has its last commit go out of the log though the source is not stopped. So a run that plans nothing saves the state of its sequence, once the transaction of its last batch is older than half the time that the table keeps its log for. The age of a transaction is in the snapshot that the run has, with no search of the log, and the domain is said once for each such stop. **A backfill that ended runs no more**, and its table may be one that nobody vacuums: the run that completes it saves its state, one commit for each backfill. Neither is in the path of a batch that has something to write.

`compact` and `expire-quarantine` write no checkpoint of their own, and save nothing. A quarantine and a staging have no sequence whose state is theirs, and nothing is saved there.

**Where a saved state is taken from** (changed 2026-12-31). The saver looks, for each sequence, at the transaction that the table has, N:

1. **The commit of batch N, if it is in the log**: the state that it says, with its control plane and its run, whichever control plane that is. The log is read backwards from its end, as the engine does to finish a batch that another run left, down to the first commit that the table keeps and at every look, before the commit is said to be out of it.
2. **Out of the log: nothing is saved, and it is said** (in the output of the command, a warning, and the record of the save). Where the control plane has batch N as the last of the sequence, the state of the sequence is **only in the control plane**: nothing is lost, the command ends in 0, the source goes on, and its next batch says a state in its commit. Where it does not, the state after N is **lost**: the table has none, and this control plane has none of that batch. A sequence that the control plane has past N, with nothing written to this table since, went on in another table, and nothing is said of it here.

**What is saved in a table is what a commit of that table said, and never what the control plane has** (decided 2026-12-31). Until that day this section had a second place to take a state from, the copy of the control plane where the commit was out of the log and the control plane had batch N as committed, and a rule that compared the two where both were there, saved nothing where they differed, and ended the command that was saving with a code that is not 0. Both are taken out, and the outcome of a save that said "the two disagree" with them.

- **Why.** The review of the saver before its commit found a way for the copy to be saved as a state that it is not. What the control plane has is the state of the sequence now, and not the state after batch N in a given table: `reset-state` keeps the number of the last batch and changes the state, and where the table that the configuration names is not there it writes the control plane alone (§9). A source that leaves a table that it shares, and is reset where it goes, leaves the control plane with its number N and a state that was never the one after N in the table that it left. A vacuum of that table, asked for by the source that stays, would have saved that state there under N, with nothing said, once the commit of N was out of the log; and with the commit still in the log it would have found the two in disagreement at every vacuum, with no command on that table that mends it.
- **What closing it would have taken.** A column in the batch that says which run wrote the copy and for which table, a rule that the copy counts only when the commit of batch N wrote it, and a remembered disagreement that outlives its commit. Three rules to make a copy safe, against one that needs none: a state is saved from the commit that said it.
- **What it costs.** The state of a sequence whose last commit left the log before anything saved it stays in the control plane alone until the next batch of the sequence, where before a later vacuum would have copied it to the table. What keeps a sequence from getting there is that something saves within the time that the log is kept: the vacuum of the table, the run of a source that has nothing to read, and `save-state --due`, which is there for this.
- **Where a commit and a control plane that differ are found.** By the run of the sequence, before it plans (§7), which holds the state that the table has saved to the one that the control plane has: once a save has copied what the commit said, the next run is refused, with the two ways on, `reset-state` to go on from what the control plane has and `recover-state` to go on from what the table has. A run reads no commit for this, so that before any save the run goes on with what the control plane has, as it does since §7 was built.

**A saved state does not replace one that was set meanwhile.** The saver holds the lease of the table, and `reset-state` that of the sequence: the two can run at once. A domain is said in place of the one that the saver read, or not at all (§6): where a `reset-state` said its domain in between, the saver finds it, sees that it names the transaction of the table, and saves nothing. It has its test.

**All the sequences of a table are saved in one commit**, which changes nothing of the table and takes nothing from a batch in flight (`DeltaDomainMetadataContractSpec`: a domain said while a `MERGE` or an append of another source is in flight fails neither).

**A saver that cannot save writes no checkpoint.** If the commit of a domain fails, the run of the vacuum or of the erasure ends there, as any failure of it does, and is tried again: its checkpoint, which may clean the commit that was to be saved, comes after.

**How often.** The commit of a batch is in the log for at least the time that the table keeps its log for, counted from the commit, and Delta goes by whole days. **A vacuum of each table within that time is enough**, and nothing more is asked of a table that takes batches all the time. **The guide recommends a margin: a vacuum at half the time that the table keeps its log for, or sooner** (decided 2026-12-29). A vacuum that runs exactly as often as the log is kept has no room for one that fails, is held by its guard or runs late. With what the guide gives a table that holds personal data, seven days for its files and for its log ([ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)), a vacuum a week is what an erasure needs to be done with a person and is too tight for this: the guide gives such a table a vacuum every three days, which is under half of seven, or more often. A table whose log is kept for a shorter time than before loses at its next checkpoint the commits that the new time leaves out: the guide says to run `vacuum` before the property is lowered.

**What is not saved is seen** (decided 2026-12-29). Each save is recorded in the control plane: the sequence, the batch, where the state was taken from, and what the table said of its log. A view of `observability` lists the sequences with what is known of the state of their last batch: saved; not saved yet, with the time of its commit and how long the table keeps its log, so that the ones that come near that time are there to be alerted on; only in the control plane; and lost. And each command that saves says in its output what it saved and what it could not.

**`save-state`** (decided 2026-12-29, and its two ways on 2026-12-31). It does what the vacuum does for the sequences that it is asked for, by the same code, and nothing else: it deletes nothing and writes no checkpoint. It takes the lease of each sequence, so that the state that it saves is the last, and where a run holds one it says so, saves nothing of that sequence and goes on with the others. Run again, it finds the domains that it said and says nothing. It says what it saved, for which batch and from where.

- **`save-state --source <id>`**, by hand: every sequence of one source. The guide recommends it before a source is stopped or disabled for longer than its tables keep their logs.
- **`save-state --due`**, every day, from whatever launches the runs: every sequence of the control plane whose last batch is not saved and was committed longer ago than half the time that its table keeps its log for, or to a table that no run has looked at, of whichever source, and whether or not the configuration still has it: a state is saved in the table that the control plane has its last batch in, from the commit of that batch. The list comes from the control plane, with no table opened: a day with nothing due ends in 0 within the time of a query. A sequence whose lease is held is skipped and said, and stops none of the others; the code of the command says whether any of them failed. The guide recommends it as a daily task, beside the vacuum of each table, and the demo runs it.

### 3. The order of a batch, and how the state is read

| | A batch of Bronze, and one of Silver that does not stage | A batch of Silver that stages its rows ([ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md)) |
|---|---|---|
| 1 | The plan, in the control plane | The plan, in the control plane |
| 2 | The read, which writes nothing | The read, which writes the staging under N |
| 3 | The quarantine, under N, where records were set apart | The quarantine, under N |
| 4 | **The rows, the transaction N and the state after N, in one commit** | **The rows, the transaction N and the state after N, in one commit** |
| 5 | The batch and its state, in the control plane | The batch and its state, in the control plane |

It is the order of 1.0.0. Nothing is written to the table before the rows, and no table has to be there before the batch (§5).

**What the table says of a sequence**, with N the transaction that it has of it:

| What the table has | The state of the sequence |
|---|---|
| No table; or no transaction of the sequence and no domain of it | The beginning. With no table, only for a sequence that never had an output in one (§4, §7) |
| No transaction, and a domain that names no batch | What the domain says: a state set before the first batch (§9) |
| The transaction N, and a domain that names N | What the domain says: a state that was saved, or that an action set under that number |
| The transaction N, a domain of an earlier batch or none, and the commit of N in the log | What that commit says |
| The transaction N, and neither | **It is not in the table.** A run whose control plane has batch N goes on with what the control plane has (§7). With no control plane it is lost, and `recover-state` says so (§9) |
| A domain that names a batch after N; a commit of N that says no state; a table without the feature of §5 | No state that can be read: the table is refused |

**The state is never deduced, and never taken from another batch.** A transaction lasts as long as its table (§13), so a table always says which batch of a sequence was the last; and a state counts only if it names that batch. A sequence whose state is gone is known to be so.

The transaction of the rows is what commits the batch, as it always was. A writer that lost its lease and commits the rows of a batch late is refused by its epoch at the LogStore, as today ([ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md)).

### 4. Every batch that is committed leaves its transaction, with rows or without

In 1.0.0 a batch whose files are empty is committed in the control plane and leaves nothing in its table, and one whose records were all rejected writes no data. From here on every batch that the control plane has as committed leaves its transaction in its table (decided 2026-12-28; built for Bronze), but for one: a batch with no row whose table is not there yet, below.

- **A batch with no row is a commit with no row**: an append of nothing that has the transaction N, and says its state as the commit of any batch does. It is made by the public interface of delta-spark.
- **A batch with records set apart and no row** writes its quarantine and then that commit.
- **A batch of Silver with no row** commits its transaction as it does today, with its state.

**A batch with no row whose table is not there makes no table, and leaves nothing in one** (decided 2026-12-28): the first batches of a source whose files are empty, or whose records were all set apart. Its read may have no column at all, and a table made of it would have the columns of the engine alone, for the policy of the source to judge its first rows against. It is committed in the control plane with no output, as in 1.0.0. Its records set apart, where it has any, go to the quarantine of its source under its number, which the guard of the numbers holds (§7). The table is made by the first batch that has a row, and from then on every batch of the sequence leaves its transaction there.

So a sequence with no table is at the beginning **only if no batch of it ever had an output in its table**: the control plane has the outputs of every batch. Where one had, the table is lost, and the run is refused (§7).

### 5. A table is made by its first write, with the feature

A domain needs a feature of the table (`domainMetadata`). It is of the writers of a table alone: it raises the protocol from (1, 2) to (1, 7), readers are not held to it, and a writer that is not the engine has to support version 7.

A commit that says a domain to a table without the feature gives it the feature, and so carries the metadata and the protocol of the table, which the LogStore takes for a change of the table under every other writer ([ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md)). **So the first write of a table gives it the feature, among its properties** (decided 2026-12-28), and the domain said to it later is a commit of two lines that changes nothing of the table (`DeltaKernelDomainContractSpec`, "a table made with the feature takes a domain with no change of what it is").

**The first write is that of the rows of the first batch that has any, as in 1.0.0** (decided 2026-12-29). The table that the design of 2026-12-28 made before the first batch, with no row, is not made: nothing is said to a table before the rows. With it go its commit, the race of two processes that make one table at once, the table that was made and never written to, and the refusal that named it (Alternatives).

**Two sources that share a table, and make it at once**, are what they are in 1.0.0: one of the two first writes takes version 0, and the other is told by Delta and tried again against the table that is there ([ADR-0010](0010-concurrent-write-conflict-handling.md)).

A table without the feature is one of 1.0.0, or one that the engine did not make, and is refused.

### 6. A domain is said with Delta Kernel, behind an interface of the engine

**Kernel, and only what is needed of it** (decided 2026-12-28): the commit that says a domain, and the reading of one. It is no longer in the path of a batch but for one reading, of some 15 ms as measured, before a run plans (§7). The transaction of a batch goes on being read with delta-spark, as today.

What is used, all of it public: `Table.forPath`, `Table.createTransactionBuilder`, `TransactionBuilder.withDomainMetadataSupported`, `withMaxRetries` and `build`, `Transaction.addDomainMetadata`, `getReadTableVersion` and `commit`, `Table.getLatestSnapshot` and `getSnapshotAsOfVersion`, `Snapshot.getDomainMetadata`, `DefaultEngine.create`, and the Hadoop setting that names the LogStore of a scheme to Kernel (`io.delta.kernel.logStore.<scheme>.impl`), which the engine sets to its own.

- **Its commit goes through the LogStore of the engine**, on the thread that asks: the registry has the commit with its run, and a commit under an epoch that another replaced is refused (`DeltaKernelDomainContractSpec`, "a commit of Kernel under an epoch that a later one replaced is refused"). This was the condition for using it. The epoch is that of the lease that the run holds: of the table for a vacuum and an erasure, of the sequence for `save-state`, `reset-state` and `recover-state`.
- **It shares the table with delta-spark.** Batches with their transaction, a `MERGE`, a `DELETE` and a checkpoint between its commits, and each reads what the other wrote. Kernel writes no checksum file where delta-spark writes its own, and nothing fails for it. It writes no checkpoint and cleans no log by itself.
- **It is built with no retries, and the engine retries.** By itself Kernel asks for a version again up to 200 times after a failure of its storage, which is what a refusal of the LogStore is to it: a commit refused for its epoch took 2,963 ms to fail so, and 23 ms with none. With none, the two failures are told apart by their causes (`DeltaKernelDomainContractSpec`): a version that another writer took has the file that was there, and the engine starts the transaction again from the table as it is, up to a number of times; an epoch that is not in force has that refusal, and the run ends.
- **A domain is said in place of the one that was read, or not at all** (decided 2026-12-28; built, `KernelSequenceStatesSpec`). The transaction says the version that it read. The domain of the sequence at that version must be the one that the run read, or nothing is said. And Kernel refuses a commit that says a domain which another commit said after that version. The engine starts again from the table as it is, and finds the domain of the other.
- **It adds no dependency.** `delta-kernel-api` and `delta-kernel-defaults` 4.4.1 are in the graph of delta-spark 4.4.1.
- **Its interfaces are marked `@Evolving`.** Between 4.4.1 and 4.5.0 nothing of the list above changes or is deprecated (read from the classes of both). `DeltaKernelDomainContractSpec` is the alarm: it uses what the engine uses, and fails to compile or to pass when that changes.

**What is not known yet, and is the first thing that the step of Bronze fixes**: that Kernel 4.4.1 says a domain to a table that has change data, type widening or deletion vectors on, which the tables of the engine may have. Its sources say that it writes such tables; no test of this repository has run it. If one of the three fails, the step stops there: the saving of §2 needs another way for that table.

**The saved state is behind an interface of the engine, with no type of Kernel or of Delta in it** (decided 2026-12-28; built): what the domain of a sequence in a table is, and to say one in place of the one that was read. Its answers are of the engine too: said, the version was lost, the domain is another's, the epoch is not in force. Its tests are written against the interface, as a contract that another implementation would have to pass. What the design of 2026-12-28 had more in it, the commit of a batch with nothing else and the reading of a state before and after, is taken out in the step that builds the copy.

### 7. Before a run plans: the numbers of three tables, and the state

Two checks, under the lease and before anything is planned. Neither takes the place of the other.

**The numbers, as today** ([ADR-0005](0005-batch-wal-and-idempotent-writes.md), As built P12.6 and P12.8). No batch is planned under a number that a table has. The run asks every table that its sequence writes under the number of a batch for the last one that it has: **its own, the quarantine of its source in the layer, and the staging of a sequence that has one**. The control plane is ahead of all three, or nothing is planned.

**The state.** The run has the transaction of its sequence from the question that it asks its table today, and reads the domain of the sequence with Kernel. It reads no commit: with the control plane sound, the commit of the last batch may be out of the log, and that stops nothing.

| What the copy has | What the table has | What the run does |
|---|---|---|
| Batch N committed, and none planned | The transaction N, and no domain that names N | **It plans** (decided 2026-12-29). The state is in the control plane, whether the commit of N and a domain of before are there or not: a source that runs every three months is not stopped with its control plane sound |
| The same | The transaction N, and a domain that names N: the state of the copy, of this control plane and of a run that it has | It plans |
| The same | The transaction N, and a domain that names N with another state | **Refused.** An action that sets the state did not end (§9), and the message names it and `recover-state` |
| The same | The transaction N, and a domain that names N, of another control plane or of a run that this one does not have | **Refused.** Another control plane took the table over (§10). The message names `recover-state` |
| No batch that ever had an output in the table of the sequence | No table, or no transaction of the sequence | It plans: the beginning (§4). The first batch that has a row makes the table |
| Batch N planned | The transaction N | It looks at whose that commit is (§8), and **rolls the batch forward** ([ADR-0005](0005-batch-wal-and-idempotent-writes.md) §3, step 7), as today. The table is ahead of the copy by the batch that the copy planned, and by nothing else |
| Batch N planned | The transaction of the batch before | It runs the plan again |
| Anything | A transaction of a batch that the copy does not know | **Refused.** The table is ahead of the copy: a control plane restored from an earlier copy, made anew, or another. The message names `recover-state` |
| A batch committed that had an output in the table | No table, or no transaction of it, or an earlier one: the target of the source was changed, the table lost, replaced or put back from a copy | **Refused** until a `reset-state`, with the command in the message (decided 2026-12-28). What the table has is held to the last batch of the copy that had an output in it |
| Anything | No state that can be read (§3) | **Refused** |

Where a batch is planned, the domain is compared with what the control plane has for the batch that the domain names: the state of its row if it is committed, that of its plan if it is planned.

### 8. A batch whose transaction is in a table already

Delta skips a write under a number that a table has. In 1.0.0 the engine takes such a batch for its own, in its table, its quarantine and its staging: a batch that another run of the sequence wrote and did not finish. The design of 2026-12-28 had two writers of one sequence meet at the domain, before either had written anything; here they meet at the first write that Delta skips. **So a write that finds its number in a table looks at whose the commit is before it takes it** (decided 2026-12-29): the commit that has the transaction says its control plane and its run, and the control plane must have that run. It is the rule of §10, asked where the engine learns that its number is there, in the table of the sequence, in the quarantine and in the staging alike. Another's commit ends the run with the batch planned and nothing taken, and the message names `recover-state`.

**Where that commit is out of the log, and no domain names its batch, the run is refused** (decided 2026-12-29). It can be only for a batch that was left planned for longer than its table keeps its log, with no vacuum meanwhile, since a vacuum saves the state of a transaction that is in the table, planned in the control plane or not.

1. The domain of the sequence, if it names N: it says the control plane and the run of that commit.
2. Neither: nothing in the table says whose the commit is, and **the run is refused**, with the batch planned. The message names `recover-state`, by which an operator answers for the table and says why: it says the domain of N, with the state that the plan of the batch has in the control plane, and the run that follows rolls the batch forward. For a quarantine or a staging, which have no domain, the row of that action in the control plane is what the run finds.

The other way was to roll the batch forward with a warning, as 1.0.0 does without one. It would take for its own, in a case that nobody is looking at, the one commit that it cannot tell from another's.

**What this is weaker in than the design of 2026-12-28**: the loser of two writers of one sequence may have written before it is stopped. Its records set apart may be in the quarantine, or its rows in its staging, under a number that the other writer's batch then finds there, and refuses for not being its own. Neither commits its batch in its control plane for the rows of the other. Two writers of one sequence are two control planes over one lake, which stays unsupported (§10).

### 9. `recover-state`, `reset-state`, and the backfills

**Everything that sets the state of a sequence says it in the table, and then in the control plane**: a batch, `reset-state` and `recover-state` alike. What dies between the two leaves the table ahead of the copy, which the check of §7 refuses with the command that finishes it.

**`recover-state`** is an action of an operator, a run of its own under the lease of the sequence, with `--reason` ([ADR-0021](0021-operator-actions-and-backfills.md)). On a control plane that was made anew, or restored, the order is:

| | What | If it dies after it |
|---|---|---|
| 1 | `migrate`, where the control plane is new | Nothing of the lake was touched. Run it again |
| 2 | `maintain-table align-epochs` ([ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md)): the epochs of the leases are raised to those that the coordination store has in force | The leases are raised and no state is recovered: every run of the sequence is refused by §7, and names `recover-state`. It never lowers an epoch, and is run again as it was |
| 3 | `recover-state` takes the lease, announces its epoch, and reads the state from the table, by the rule of §3. Without step 2 its epoch is refused by the store, with the command of step 2 in the message, and nothing is written | Nothing was written |
| 4 | **It says the domain, under the number that the table has, with its own control plane and its own run in it** | The table says this control plane, and the copy has nothing: every run is refused by §7, and names `recover-state`, which run again finds its own domain, says nothing, and goes on with step 5 |
| 5 | In one transaction of the control plane: the state, the floor of the numbers, the files, the planned batch that is given up, the row of the action, and the end of its run | Done |

- **The state** is the one that §3 reads: the domain if it names the transaction of the table, the commit of that batch if it is in the log. **Of this control plane, only the plan of the row of that batch says a state, and the state that the control plane has of the source now never does** (changed 2027-01-01): that state is the one of now, and not the one that the batch left, and a `reset-state` of a source that was given another table sets the two apart, which is the fault that what saves a state had and no longer has (As built, what saves a state). So where the table has neither a saved state nor the commit:
  - **the control plane has that batch as committed**: a run of the sequence goes on by itself, and `recover-state` has nothing to do. It says so and ends in 0, with no lease taken, no run recorded and nothing said to the table. The state of that batch is in the control plane alone until the next batch of the sequence (§2);
  - **the control plane has it as planned**: the plan of the batch is what says the state, and the operator answers that what the table has under that number is the batch of that plan. The state of the plan is said to the table, the batch stays planned, and the next run of the sequence commits it with nothing read (§8);
  - **the control plane does not have it: the state of the sequence is lost, and `recover-state` says so, ends in 4 and writes nothing**: the transaction is there, nothing says what came after it, and nothing is made up. It takes a control plane lost, a sequence stopped for longer than its table keeps its log, and no vacuum of the table nor `save-state` in that time. An operator then gives the state (decided 2027-01-01): in Bronze with the options of `reset-state`, `--watermark <time>`, `--forget-watermark`, or `--keep-watermark` where the control plane has a state to keep; in Silver with `--rebuild`, since Bronze is whole and the next run into Silver makes the rows of the source again from all of it. A backfill has no state that can be given: its range is read again as a backfill of its own. A state is given only where nothing says one.
- **The floor** is the greatest number that the domain, the transactions of the table, those of the quarantine of the source and those of its staging have. The next batch is numbered after the greater of the floor and what the control plane knows.
- **The files**, for a source of files, are those that the rows of Bronze name, with their size and their time: 376 ms for the thousand files of a million rows, and 640 ms for a hundred thousand files, on the machine that measured it.
- **A staging that the batch of a lost control plane left** is emptied before the next plan, as what a batch that is no longer planned leaves is today.
- **With no table** (decided 2026-12-28) it works too: the state is that of the beginning, and the floor comes from the quarantine of the source.

**`reset-state`** ([ADR-0021](0021-operator-actions-and-backfills.md) §3) is refused with a batch planned, as today. It says the domain with the state that it sets, under the number that the table has, in place of the domain that it read, and then records it in the control plane with its reason. From then on the domain is the state of the sequence, over what the commit of that batch says (§3), until the next batch commits. If it dies between the two writes, every run is refused by §7, and the action run again as it was says nothing new to the table and ends in the control plane. `recover-state` ends it too. For a sequence with no transaction in a table that is there, the domain names no batch; with no table there, the state is set in the control plane alone, and a control plane that is lost before the first batch takes it with it.

`abandon-batch` writes nothing to the table: a batch that is given up was never in it.

**A backfill** ([ADR-0021](0021-operator-actions-and-backfills.md) §5) is a sequence of its own. The commit of each of its chunks says its range and the length of its chunks, as they were fixed when it was created, and as its state its progress and whether it has read its range whole, which is said and not deduced from a bound. **`recover-state --backfill <id>` makes it again in the control plane** (decided 2026-12-28), with its range, its chunk and its progress, complete or not, and the command of the backfill run again as it was resumes it. What is not recovered is who created it and why: the run and the reason of the recovery stand for them.

**`recover-state` of a source says which backfills of it the table has that are not complete, and so does its dry run** (decided 2026-12-28). For each one that the control plane does not have, or has behind the table, it says its id, its range, its chunk, how far it got, and the command that recovers it; and of one whose state is not in the table, that it is not. The action prints them as a warning, records their ids in its row, and does not fail for them.

*How they are found* (changed 2026-12-29). By the transactions of the table: a backfill that committed a chunk has one, under the name of its sequence, and the engine reads the transactions of a table already (`Snapshot.transactions`, in [the inventory](../architecture/internal-interfaces.md)). The listing of the domains of a table by a member that is not public, which the design of 2026-12-28 chose, is not needed, and its row leaves the inventory with the code that used it.

*What no listing finds* is a backfill that was created and has committed no chunk: it has nothing in the table. **It is a limit, and accepted** (decided 2026-12-28).

**What the rows do not name is a limit, and accepted** (decided 2026-12-28): a file that left no row in Bronze, because it was empty, was skipped as one that cannot be read, or had all its records rejected. After a recovery such a file is read again. Its records may be in the quarantine twice. And if the configuration of the source changed since, a file that was rejected then may be taken now. `recover-state --dry-run` lists the files of the landing zone that would be read again, and writes nothing.

**What the two columns cost** (`StateInTheTableMeasureSpec`, on a narrow table of a million rows; the percentages are over a table that has the path of the file already, as every table of Bronze has today):

| Rows for each file of the source | Bytes more a row | The table grows |
|---|---|---|
| 1,000 | 2.5 | 11.5 % |
| 10 | 11.6 | 43.1 % |

Accepted (decided 2026-12-28). A table with wider rows grows by the same bytes and a smaller share.

### 10. Whose a state is: the control plane, and the run

A control plane has an identity, made when its schema is (built). The state says which one wrote it, in the commit of a batch and in a domain, and a run of another is refused: it is how a control plane that was made anew over a lake is told from the one that wrote it. `recover-state` is what takes a table over, by an operator who says why.

It is a field, and not part of the `txnAppId` (weighed, as discovery §17 asked): in the name of the transaction it would make the numbers of two control planes impossible to mix, and would change the naming of ADR-0005, what `_batch_seq` means and the views, and leave the history of a table in two sequences.

**The identity does not tell a control plane from a copy of itself.** A PostgreSQL that is restored from a copy has the identity of the original. If the original is not gone, the two are one control plane to this field. What tells them apart is the run: **a commit or a domain is of a control plane only if the control plane has the run that it names.** A copy does not have the runs that came after it was taken, and the original does not have those of the copy.

Where each of the two is stopped:

| What a run finds | Where | What it has written by then |
|---|---|---|
| A transaction of a batch that its control plane does not know | Before it plans (§7) | Nothing |
| A domain that names the transaction of the table, of a run that it does not have: the other took the table over | Before it plans (§7) | Nothing |
| The number of its own planned batch in a table, in a commit of a run that it does not have: both planned the same number | At the write that Delta skips (§8): its staging, its quarantine or its rows | What it wrote before that write: its staging, or its records set apart |
| An epoch that a run of the other announced, where they share the coordination store; a table with a commit that its registry does not have, where each has its own | At the claim of a version, by the LogStore ([ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md) §4, [ADR-0004](0004-postgresql-coordinated-delta-logstore.md)) | The same |

So neither takes a batch of the other for its own, and the rows of a batch are in the table once. With two coordination stores each may win one table of a batch, the quarantine one and the rows the other, and both end stopped.

**The run that the last commit of a sequence names, and the one that its domain names, are never deleted from the control plane** (decided 2026-12-28). Nothing deletes a run today. The day that the history of a control plane is cleaned, the cleaning leaves them. *For the step that builds the copy:* the copy of a state names the run that said it by a foreign key.

**What this does not make of two control planes over one lake: supported.** It is a limit, and it stays:

- Their leases do not see each other. What holds two of their writers to one turn is the coordination store, where they share it, and where each has a copy of it, the LogStore, which taints a table that has a commit that its registry does not.
- The maintenance of one does not see the runs of the other: a vacuum counts the runs in flight of its own control plane ([ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md)), and an erasure takes the leases of its own ([ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)). A vacuum of one saves the states of the sequences of the other as their commits say them, with their control plane and their run, and never from its own copy, which does not have them.
- **The runbook of a control plane that is restored says it first** (the step of the runbooks): the original is stopped for good, its roles revoked or its database gone, before the copy runs anything but `migrate`.

### 11. A RESTORE is refused by the LogStore

A `RESTORE` takes the files of a table back to a version, and neither its transactions nor its domains (`DeltaDomainMetadataContractSpec`, "a table restored to a version of before has the rows of then, and not its state of then"): the table says that a batch is committed whose rows it no longer has, and that batch written again is skipped.

**The LogStore refuses a commit whose operation is `RESTORE`** (decided 2026-12-28), by version or by time, which have one name. It reads the first line of a commit already, for its counts ([ADR-0032](0032-a-commit-is-held-to-the-rows-that-its-run-counted.md)), and the operation is in it. The message says the way to go.

What else brings rows back was looked at:

- **A clone of an earlier version** is another table, with the rows of that version and neither the domains nor the transactions of its source. It would read as the beginning, with rows in it. A table comes to the engine by `maintain-table adopt`, and that is where one with rows of the engine and no state is to be refused: for the step of the runbooks.
- **A write in place of every row** brings none back, and keeps both.

**A command that restores a table and its state together** is a phase of its own after this one (discovery §17, E14). What it will find here (asked 2026-12-29): the transaction that a sequence had at a version is in the snapshot of that version, and its state is in the commit of that batch. For the sequence that wrote near the version that is restored the commit is there: a version can be restored while its files are kept, which by what Delta gives a table is a shorter time than its log is. **The limit is real for another sequence of the same table that had been stopped, at that version, for longer than the table keeps its log**: its last commit may be gone though the version is there. Then its state is in the domain, if it was saved, and in the row of that batch in the control plane, which keeps every batch; with neither, the command refuses for that sequence.

### 12. An erasure and the files of the landing zone

An erasure deletes rows ([ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)). If it deletes the last rows that name a file, and the file is still in the landing zone, a recovery would read the file again, and the person with it. The guide has the order already: the source, the landing zone, and then `erase`.

An erasure that would delete the last rows of a file that is still in the landing zone is refused, and names the files. It goes on with an option by which the operator says that those files are to stay. It does not refuse otherwise. *What the check costs was not measured*; it is for the step that builds it.

### 13. A table that forgets its transactions

A table that sets `delta.setTransactionRetentionDuration` forgets its transactions after that time: the batch would be written again, and nothing would say which batch a state is to name. The engine refuses to read or write such a table already, wherever it asks a table for its transactions, and a profile cannot set the property by default. From here on each layer has its test of it: Bronze has one, and Silver and the quarantines get theirs.

### 14. What the tests of the steps cover

The matrices of faults of each step that builds this have a death **between each pair of writes**, in the order of §3 and §9, each in two ways: with the control plane kept, where the next run finishes the batch; and **with the control plane lost after it**, made anew and restored from a copy taken before the batch, where `recover-state` and the run after it do. The ledger says the same of both: each row of the source is in its table once, and what is twice in a quarantine is what §9 names. And an oracle says, after each run and at each point of a fault, that what the table says of a sequence is what the control plane has.

| The writes of | Between which a run dies |
|---|---|
| A batch | The plan, the staging, the quarantine, the rows with their state, the control plane; and the commit of a batch with no row |
| A save | The domain and its record in the control plane; and a `reset-state` between its read and its commit |
| `reset-state` | The domain and the control plane |
| A control plane made anew | `align-epochs`, the domain of `recover-state`, and its transaction in the control plane |
| A backfill | The same as a batch, for a chunk, and its recovery half way |

And the cases of a commit that is out of the log, with a log that is cleaned for the test: a run with its control plane sound, which goes on; a vacuum, which saves nothing from the control plane and says that the state is only there; a `recover-state` with the state saved, and one with the state lost, which says so.

## Alternatives

### The state in a commit of its own before the rows (the design of 2026-12-28)

What this record had until 2026-12-29, and what was built of it for Bronze. The state of a sequence was its domain: each batch said it, by Kernel, as **the first thing that it wrote to the lake**, with the state before and after it, and the transaction of the rows said which of the two held. A table was made before its first batch, with no row, for the domain to be said to. Two writers of one sequence met at the domain, before either had written anything else, and the state lasted as long as the table with nothing to save.

**What it cost a batch.** Measured on one machine, with a local disk and PostgreSQL in a container: a file of ten records through the engine from end to end, on tables of Bronze that have files already, the three in turn, as the median of twelve. The commit of more was to cost less than a tenth of such a batch.

| The files of the table | No state, as 1.0.0 | The state in the commit of the rows (chosen) | The state in a commit before them | What the commit of more costs |
|---|---|---|---|---|
| 100, in a process that runs batch after batch | 1,020 ms | 1,073 ms | 1,623 ms | 603 ms, 59 % |
| 100, in a process of its own | 1,424 ms | 1,446 ms | 2,014 ms | 590 ms, 41 % |
| 10,000, batch after batch | 1,094 ms | 1,206 ms | 1,950 ms | 856 ms, 78 % |
| 10,000, in a process of its own | 1,544 ms | 1,530 ms | 2,180 ms | 636 ms, 41 % |
| 100,000, batch after batch | 2,183 ms | 2,158 ms | 3,674 ms | 1,491 ms, 68 % |
| 100,000, in a process of its own | 3,288 ms | 3,342 ms | 4,676 ms | 1,388 ms, 42 % |

The batch that says its state in its commit reads the domain of its sequence before it plans, as §7 has it; it does not save, and the first batch of a table was not measured. The code that the fourth column measured is not in the repository, since that design was left before it was committed: its numbers are those of 2026-12-29, and are not to be had again from a test. The measure that the repository keeps is of the step that builds the copy, a batch that reads the domain of its sequence beside one that reads none.

- **Why a commit costs that.** delta-spark works out the state of a table again, with jobs, at each version at which it is asked for the transactions of the table, and a write that names its transaction asks, as the engine does before and after it. A commit more is a version more. Of the 603 ms, reading the domain and saying it are 77; the jobs that work out the state of the version of more are 232 ms with 100 files and 1,067 ms with 100,000; and some 300 ms are around them. **The cost is not fixed: it grows with the files of the table.**
- **The checkpoint, twice as often.** A table has a checkpoint every ten commits, which a batch with two commits writes every five batches: the batch that writes it takes 0.8 s more with 100 files and 3.5 s more with 100,000.
- **Just before and just after a checkpoint** no batch of the three differs.
- **What the engine pays without any of this**: one working out of the state for each batch in a process that runs batch after batch, and two in a process of its own, which is why the first column grows from 1.0 s to 2.2 s and 3.3 s (discovery §17, E3).
- **In a batch of a minute**, a file of thirteen to fifteen million records in a process of its own, three of each: with 100 and with 10,000 files the two cannot be told apart, since one batch differs from the next by more than that, and with 100,000 the batch with a commit more took 68.0 s and the other 65.3 s.
- **What this record had before** (2026-12-28): the commit by Kernel at 2.0 % of a small batch. It was measured wrong: its 41 ms were divided by a batch that ran after a commit of Kernel each time, and so had the cost of that commit inside it.

**Why it was left** (decided 2026-12-29). Its cost is over what was set, in every case, and grows with the table. And the other design is the one that was asked for first, the state in the commit of the rows, which is one write where this had two and a protocol between them. What went with it:

- the state before and after a batch, and the reading of which holds;
- the table made before its first batch: its commit, its point of fault, the race of two processes that make one table at once inside `DeltaTable.create` (Delta looks at the directory when it analyses and again when it runs, and fails if another process made it in between), the table made and never written to, and the refusal that named it;
- the table of Silver that would have had to be made before the read of a batch that stages;
- Kernel in the path of every batch, and its commit lost to another writer, tried again up to a number of times, with eight sources on one table;
- twice the commits, the checkpoints and the claims of a version in PostgreSQL.

What it had and this does not: a state that lasts with nothing to save (§2); two writers of one sequence that meet before either has written (§8); and a state that any process reads from the snapshot of a table, where here a state that is not saved is read from a commit of the log.

### How the saved state is kept

The state in the commit of the rows was among the alternatives of this record until 2026-12-29, left for what §2 answers: a source that stops for longer than the log is kept would lose it. Four ways to save it were weighed.

| | How | A table that several sources write, one of them stopped | Who never runs a vacuum | What [ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) says of the log |
|---|---|---|---|---|
| The cleaning of the log turned off in the tables of the engine, and done by the vacuum alone, after it saves | `delta.enableExpiredLogCleanup` off; the vacuum calls the cleaning | Sound | Loses no state. Its log and its checkpoints grow without bound | Holds, but it is the vacuum and not Delta that cleans: the cleaning with the property off has no public way (`DeltaLog.cleanUpExpiredLogs` is not public, and that of Kernel is in a package that is not) |
| Each sequence saves its own state now and then | A commit of the domain every so many batches, or so much time | **Loses the state**: the checkpoint that another source writes cleans the last commit of the one that is stopped, after its last save | The same | Stands |
| Everything that writes a table saves first the sequences whose commit is old | A rule in every writer | Sound | Sound | Stands |
| **The vacuum saves, and Delta cleans as it does (chosen)** | §2 | Sound with a vacuum within the time that the table keeps its log for. Without one, the state of the stopped source is in the control plane alone | The state of a sequence that is stopped for longer than its table keeps its log is in the control plane alone | Stands, with no call that is not public |

**The first** was what the study of 2026-12-29 recommended. It never leaves a state unsaved, and it costs a destructive call that is not public, the vacuum as the only thing that shortens a log, and the part of P12.4 that leaves the cleaning to Delta made again.

**The second** alone is not sound, in a table of one source either: the checkpoint of a vacuum or of an erasure cleans too.

**The third** puts a rule in every writer, saves inside the batch of another source, which one day takes much longer with nothing to say why, and stands on margins of time.

**The fourth** was looked at for a case where it loses a state with nothing said, and none was found (2026-12-29). What holds it is §3: a transaction lasts as long as its table, and a state counts only for the batch that it names, so a state that was not saved is never replaced by an older one. What it does lose, and says, is the state of a sequence whose control plane is lost after the sequence was stopped for longer than its table keeps its log with no vacuum of the table in that time. The cases that were tried:

| The case | What happens |
|---|---|
| A domain of an earlier batch, and the commit of the last out of the log | The domain does not count. With the control plane, the run goes on with what it has; without, `recover-state` says that the state is lost |
| A save and a batch at once | The domain names a batch that is no longer the last, and counts for nothing: the commit of the new batch is there |
| A save and a `reset-state` at once | The domain is said in place of the one that was read: the save finds the domain of the action, and says nothing (§2) |
| A save that finds the commit of the last batch out of the log | Nothing is saved, and it is said: the state is in the control plane alone until the next batch of the sequence, which says one in its commit (§2, changed 2026-12-31: the copy of the control plane is not saved) |
| A `reset-state` that died between the table and the control plane | Its domain names the transaction of the table: nothing is saved over it, and the run is refused before it plans (§7) |
| Another control plane that took the table over | Its domain names the transaction of the table: the run of the first is refused before it plans (§7) |
| A batch left planned, with its rows in the table, for longer than the log is kept | A vacuum in that time saves its state from its commit. Without one, the run is refused, with the command (§8) |
| A vacuum that cannot save | It writes no checkpoint (§2) |
| The time that a table keeps its log for, lowered | The commits that the new time leaves out go at the next checkpoint: the guide says to run `vacuum` first |

### The three ways to say a domain

Measured as the median of twenty (`StateInTheTableMeasureSpec`). They were weighed for a commit with each batch; they stand for the commit of a save.

| | By Kernel (chosen) | By a transaction of delta-spark | A row in a table of state apart |
|---|---|---|---|
| The commit, by itself | 41 ms | 676 ms | 672 ms appended; 1,252 ms merged |
| What it uses | A public interface, marked `@Evolving` | Classes that are not public: `OptimisticTransaction`, `DomainMetadata`, `DeltaOperations` | The public interface of delta-spark, and nothing else |
| The state and the rows | One table: copied, restored and deleted together | One table | Two tables, which can be restored, deleted or vacuumed apart |
| One domain more in a table with a thousand | 52 ms | 788 ms | Not measured |
| Where the version of Delta is not chosen | Needs Kernel in the runtime, and that it takes the LogStore of the engine | Needs classes that a platform may change or not have | Needs nothing but Delta |

**By a transaction of delta-spark** costs sixteen times as much by itself because it works out the state of the version that it writes within its commit, the same work that a commit of Kernel leaves for the write after it.

**A table of state apart** is what stays possible where there is no Kernel: a second implementation of the interface of §6 (decided 2026-12-28: not built). With the state in the commit of the rows it would hold the saved states alone, written by the vacuum, and no longer a row for each batch. What [the page of the platforms](../architecture/platforms.md) says of each platform is what would call for it.

### Others

- **The state deduced from the table** (the design of 2026-12-24). It needs no change to the tables. Each deduction has a case where it is wrong: a watermark from statistics that a table does not keep, a batch that left no transaction.
- **The identity of the control plane in the `txnAppId`.** §10.
- **Kernel with its own retries.** It retries a refusal that is the end of a run two hundred times.
- **A commit of a batch that is out of the log, taken for the run's own with a warning.** §8.
- **The saved state taken from the control plane always, where the control plane has it.** It reads no commit. But the table is what a state is read from, and the copy what it is compared with: the commit is taken where it is there. *And, since 2026-12-31, the copy is taken nowhere:* it is the state of the sequence now, which an action may have set since in another table or in none, and not the state after a batch in this table (§2).
- **`compact` saves too.** It holds the lease of the table. It writes no checkpoint, so nothing is cleaned for its sake, and a commit more in every compaction would be a version more for the batch after it.
- **A backfill that says its domain as it is created**, so that one with no chunk is in the table too. Not built (decided 2026-12-28; §9).
- **A table made by a first batch that has no row**, so that every committed batch leaves its transaction with no exception. The table would have the schema of a read of nothing (§4).
- **The comparison of the state in place of the guard of the numbers.** The quarantine is of the source and not of its table, and has numbers that the state of a new table does not (§7).

## Consequences

- **The tables of 1.0.0 are not read.** They have no feature and their commits say no state, and are refused. The number of the version that carries this is decided at its tag.
- **A batch is the commits that it is in 1.0.0**, and measures as one of 1.0.0 (Alternatives). A batch that writes no row is one commit, where in 1.0.0 it is none. On object storage it was not measured: it is to be measured where E1 runs.
- **A vacuum of each table, within the time that the table keeps its log for, is part of running the engine**, as it is already for an erasure to be done with a person; the guide gives half that time, or less (§2). Without it nothing fails while the control plane is sound: what is at stake is the state of the sequences that were stopped for longer than that, if the control plane is then lost.
- **The protocol of every table of the engine is (1, 7)**, with `domainMetadata`. A reader is not held to it; a writer that is not the engine is.
- **The engine depends on an interface that may change between versions of Delta**, outside the path of a batch. An upgrade runs `DeltaKernelDomainContractSpec` first.
- **`OPTIMIZE`, `DELETE`, `REORG … PURGE`, `VACUUM`, a checkpoint and the cleaning of the log leave a domain and a transaction where they are** (`DeltaDomainMetadataContractSpec`). The cleaning of the log takes the state that a commit says, which is what §2 is for.
- **A table with the domains of a thousand sequences** has a checkpoint of 83 KB where one domain makes 21 KB, and Kernel loads it in 13 ms. The domain of a backfill that ended stays.
- **The control plane is still what coordinates**: the leases, the epochs and the claim of each version are in PostgreSQL, and no run starts without it. What changes is that a control plane that is lost no longer takes the state of its sources with it.
- **For several clusters (E1, E2):** any process that can read a table can read the state of its sequences, from its domain or from the commit of its last batch, and a second control plane is refused, by its identity or by the runs that it does not have (§10). A run does not take a table over by itself: taking over is an operator's, by `recover-state`. Two control planes over one lake stay unsupported.

**Limits, accepted:**

- **The state of a sequence that was stopped for longer than its table keeps its log, with no vacuum of the table nor `save-state` in that time, is in the control plane alone**, and stays there until the next batch of the sequence: no later save copies it to the table (§2, changed 2026-12-31). If the control plane is lost before that batch, `recover-state` says that the state is lost, and an operator says one by hand (§9).
- A batch that was left planned for that long, with no vacuum, and whose number is in a table, is refused until an operator answers for it (§8).
- The loser of two writers of one sequence may leave its staging or its records set apart before it is stopped (§8).
- The files that left no row in Bronze are read again after a recovery (§9).
- A table cannot be restored until the command of E14 is built, and that command will not have the state of a sequence that was stopped for longer than the log is kept, and not saved, before the version that it restores (§11).
- Two control planes over one lake, a control plane and a copy of it among them (§10).
- A backfill that was created and committed no chunk is not in the table, and a control plane that is lost takes it with it: its command is launched again (§9).
- The batches of a source that had no row before its table was made leave nothing in the lake, and a state set by `reset-state` before there is a table is in the control plane alone: a control plane that is lost does not know of them (§4, §9).

**Proposed with this record, and decided on 2026-12-29**: the LogStore holds the commit of a batch to its state (§1); a run that plans nothing saves the state of its sequence once its last transaction is older than half the time that its table keeps its log for, and the run that completes a backfill saves its state (§2). And, of what the record chose within what was asked: a batch left planned whose commit is out of the log and that no domain names is refused (§8); a save that finds the commit and the copy in two states saves nothing, shows it and does not end in 0 (§2); a saver that cannot save writes no checkpoint; `save-state` takes the leases of the sequences; and `compact` saves nothing.

**Left for the steps that build it**, each with its test: that Kernel says a domain to a table with change data, type widening or deletion vectors (§6), first of all; how a write learns that Delta skipped it, at a point of wait (§8); what the search of a commit costs in a log of thirty days of a table that takes a commit a minute (§2); the foreign key from the copy of a state to the run that said it (§10); the first write of a table of Silver, with the feature (§5); `adopt` and a table with rows and no state (§11); what the check of an erasure against the landing zone costs (§12); the option by which an operator says a state that was lost (§9); and what the state says of the configuration that a sequence was loaded with ([ADR-0021](0021-operator-actions-and-backfills.md)).

## As built (E12, the step of Bronze, 2026-12-28 to 2026-12-30)

What is built is Bronze, up to the commit of its rows: §1, §3, §4, §5, §8 and §10 for a table of Bronze and its quarantine. Silver (§1, §8), the control plane as a copy (§7), `reset-state` as a commit, the saving of a state and `recover-state` (§2, §9) are the steps after it.

- **The interface of the saved state** (§2, §6; `SequenceStates`, `KernelSequenceStates`). A state is said to a table in place of the one that was read, or not at all, with Delta Kernel through the LogStore of the engine. Until the step that saves a state, production only reads it, for a batch whose commit is out of the log (§8). That Kernel says a domain to a table with change data, a column widened or deletion vectors is fixed (`DeltaKernelDomainContractSpec`).
- **The identity of a control plane** (§10; migration V20 of `control`, `ControlSchema.identity`): made with the schema, one for a control plane, and never changed.
- **Every batch of Bronze that is committed leaves its transaction** (§4; `BronzeWriter.transactionAlone`): a batch with no row is a commit of its transaction alone, which says its state; one whose table is not there yet makes none.
- **A table is made by the rows of its first batch, with the feature** (§5; `BronzeWriter.OfItsTable`). The table made before its first batch, which the design of 2026-12-28 needed, was built and taken out again, with its migration.
- **The commit of the rows says the state** (§1; `CommitMetadata.State`, `IngestionService.stateAfter`): the control plane, what the sequence keeps after the batch, and for a chunk its backfill. It is of the plan of the batch alone, so the run that writes a batch that another planned says the same.
- **The LogStore holds the commit to it** (§1; `CommitContext.saying`, `CommitSaid`, `NotSaidException`): a commit in the context of the rows of a batch that does not say that state gets no version, and the run ends as a mistake of the application (70), as for a count.
- **What a commit says of the schema is said in a short form where it is long, and its state always whole** (`CommitMetadata.said`, `SchemaChange.byItsCounts`; decided 2026-12-30, in place of the limit that the step first had). What a commit says of itself is read within 64 KiB, and the same line says what the rows change of the schema of the table. Where the line would pass that, about 1,500 columns of short names added, widened or missing at once in a table that is there, or some hundreds of long ones, the lists of the columns give way to how many they are, `"schema": {"trimmed": true, "counts": {…}, "rescued_data_added": …}`: the run, the batch, the counts of its rows and the state of the sequence are never trimmed. No batch that its policy takes is refused for the length of what it changes. Nothing of the engine reads the lists back from a commit: the batch that a run finds written says no change of its table, the views are of the control plane, and the row of a batch keeps none. The line of the run, in its log and in what `run` prints, has the change as the write made it, and says how many columns and that its commit does not say which, never that nothing changed. **A commit whose state would not be read back is not written** (`BatchWrite.readBack`): a watermark longer than what is read of a commit, or nested deeper than it is read, is refused before anything is written, as a permanent failure, since a table with a batch whose state nothing reads would be refused at every run. In 1.0.0 a commit of very many columns was written whole, and nothing read it back.
- **Whose a commit is** (§8, §10; `IngestionService.heldToItsWriter`, `BatchWrite.AlreadyThere`). The run learns that its number is in a table at three places: before a write, after a write that Delta gave as good and whose commit does not say the run of the write, and at a transaction of its sequence that another writer committed under the write. At each, in the table of the rows and in the quarantine, the batch is the sequence's only where its commit says a run that the control plane has and, in the table of the rows, the state that the plan gives with this control plane.
- **And which run: by the epoch of its lease, not by a clock** (decided 2026-12-30). A copy of a control plane has the runs that the original had when it was taken, so the run of the commit is to be the one that planned the batch, or one of its sequence, of a kind that plans batches, that took the lease after the planner: of a greater epoch. Each taking of a lease counts one more and an epoch is never lowered ([ADR-0036](0036-the-epochs-of-another-control-plane-are-taken-up.md)), where the moments that the first form compared are of a clock that steps back. A run of another sequence, or of a kind that writes no batch, is refused for that, whatever its epoch: an epoch orders the takings of one lease.
- **A row names its file by its size and its time** (§1, §9; `FileSourceConnector.withItsFile`): `_source_file_size` and `_source_file_modified_at`, from the plan of the batch. A table that a source with no file made gains them with the first batch of files ([ADR-0025](0025-the-schema-policy-of-a-source.md), As built E12).
- **`abandon-batch` says no more than this**: a batch that its table has is committed by the next run where its commit is of this control plane.

**Accepted as limits** (decided 2026-12-30), each in [the limits](../architecture/known-limitations.md#coordination-and-recovery):

- **The quarantine, with two control planes alive at once.** A run looks at the quarantine of its source where it finds its number there. A batch that sets no record apart does not write the quarantine and does not look at it, so the records that another control plane set apart under the same number, between the plan of this batch and its write, stay there. To look would be a read of a second table for every batch, for a case that is not supported.
- **Until `recover-state` is built**, a batch left planned whose commit is out of the log, with no saved state that names it, stops its source with no way on but tables of its own. No version is tagged before that step.

**The tests**: `IngestionServiceSpec`, `WhoseCommitSpec`, `OnePassIngestionSpec`, `BackfillSpec`, `BronzeWriterSpec`, `CommitMetadataSpec`, `KernelSequenceStatesSpec`, `PostgresLogStoreDeltaSpec`, `FileSourceConnectorSpec`; the oracle of the ledger, which holds each commit of a batch to its state (`IngestionLedger`), under the matrix of failures and the kill at every point. Two control planes in two processes are of the step that has them (h).

## As built (E12, the step of Silver, 2026-12-30)

What is built is Silver up to the commit of its rows: §1, §3, §5, §8 and §10 for a table of Silver, the quarantine of Silver of a source, and the staging that a batch keeps its rows in. The steps after it are those that the step of Bronze names.

- **The commit of the rows of a batch of Silver says the state** (§1; `SilverBatch.state`, `BatchWrite.merge`): the control plane, and the cursor of the plan with the fingerprint of the key of its masks, which is all that a sequence of Silver keeps. By each way that Silver writes: a rebuild in place of its table or of the rows of its source, the `MERGE` of a range, a reconciliation, and a batch with no rows, which is a commit of its transaction alone. That the one commit of a `MERGE` holds the transaction and what the session says of it, and that an overwrite of the rows of a source does, were fixed first with no code of the engine (`DeltaMergeContractSpec`, `DeltaReplaceWhereContractSpec`). The commits that a write makes before that of its rows, of statistics, of a type widened and of another partitioning, hold no transaction and say no state.
- **The LogStore holds each of them to it** (§1), as for Bronze: `SilverSequence` gives the write the state that its commit is to say, beside its count.
- **A table of Silver is made with the feature** (§5; `KernelSequenceStates.OfItsTable`) by the rows of its first batch, by either way of a rebuild. A write tells Delta the feature only for a table that it makes: one that is there without it is given nothing (`DeltaDomainMetadataContractSpec`), and is refused by the step that refuses a table without its state.
- **The commit of a batch of Silver says its change of the schema in the same short form** (decided 2026-12-30), and a batch is refused only for a state that would not be read back, before anything is changed of its table (`BatchWrite.readBack`, asked as soon as the rows are shaped, before the commits that a write makes ahead of that of its rows: another partitioning, other statistics, type widening). It matters more in Silver than in Bronze: a batch of Silver takes at once every column that its range of Bronze brings, so what two batches of Bronze were given in parts is one batch of Silver; and a source says in every batch the columns of its table that its rows lack, which in a table of several sources are those of the others. Each such commit says how many, and its state whole. As the step first built it such a batch was refused, with a table of the source alone, made anew, as its way on.
- **The LogStore reads what a long commit says of itself** (`CommitSaid.texts`; a fault of the step of Bronze, found by the test of that limit from end to end and fixed before this step). The text of a commit was found in its line with a pattern that the JVM matches by a call for each character, and a commit of some tens of thousands of characters, as that of a batch that adds four hundred columns, ended its write with a `StackOverflowError`. No test of the step of Bronze wrote a long commit through a writer that the LogStore held to its state.
- **Whose a commit is, in Silver** (§8, §10; `SilverSequence.ownedByItsCommit`). The rule of Bronze, at the same three places, for the table of Silver and the quarantine of Silver of a source: a batch found written, a write that Delta skipped, by a writer or by a `MERGE`, and a transaction that another writer committed under the write.

- **A commit under the number of a batch that says no run is another's, in every table** (`BatchWrite.attempts`, `BatchWrite.readBack`; decided 2026-12-30). As the two steps first built it, a write whose commit says no state, of a quarantine or of the rows that a batch keeps while it is written, took the commit that it found under its number for its own unless it said another run: one that said none at all, made between the question of the write and its commit, was taken. Every commit that the engine makes under the number of a batch says its run, by a writer and by a `MERGE`, in the table of the rows, a quarantine and a staging, so the rule is now the one of the table of the rows everywhere: the commit is the write's only where it says the run of the write, and any other is looked at before the batch is taken, which refuses one with no run. So that it holds by itself, a write reads its run back of what its commit would say before it writes, with a state or with none; what a commit says of the schema gives way to its counts where it is long, so the line of a commit with no state is always read. `QuarantineWriterSpec`.
- **And in the staging** (`ReadContext.Batch.heldToItsWriter`, `BronzeAsSource.rowsOf`). A batch that is staged under its number by another run is finished with the rows that are there, with nothing read of Bronze. They are the batch's only where the commit that staged them is of a run of its sequence in this control plane, by the rule of the run alone, as a quarantine: the commit of a staging says its run and the plan of its rows, and no state. It is asked where the read of an attempt finds the staging written by another run, before a row of it is taken. A staging that is not the batch's has one way on, which the refusal says: the batch is given up, which has what is staged deleted before the next batch is planned, and the source is run again. A batch that is in its table is not given up, in Silver as in Bronze: its way on is `recover-state`. Not tested through Silver, where the code is that of Bronze and its tests: a quarantine found at the write, a transaction committed under a `MERGE` by another writer, and a batch with no rows.
- **The verifier of the demo of several processes** (`MultiInstanceVerifier`) holds every commit of a batch, in the table of its rows, to a state, and every state that a commit says to the control plane of the demo.

**What a batch of Silver costs with it** (`SilverBatchMeasureSpec`; a range of ten rows merged into a table whose log has that many files, the median of eight, in ms, before and after, each run twice in turn):

| Files in the log | Batches of one process | A process for each batch |
|---|---|---|
| 100 | 3,186 → 3,350 | 3,700 → 3,559 |
| 10,000 | 2,962 → 2,968 | 3,407 → 3,598 |
| 100,000 | 4,727 → 4,599 | 5,523 → 5,539 |

No difference is measured: the six go from 3.8 % less to 5.6 % more with no pattern, and two runs of the same commit are up to 8 % apart. A batch of Silver has no commit more and no read more.

**Accepted as limits, or open**, each in [the limits](../architecture/known-limitations.md#coordination-and-recovery):

- **Until `recover-state` is built**, a batch of Silver that its table has in a commit of another control plane stops its source, as one of Bronze: a batch that is in its table is not given up ([ADR-0005](0005-batch-wal-and-idempotent-writes.md)).
- **The quarantine of Silver with two control planes alive at once**, as that of Bronze.
- **Silver reads what another control plane wrote to Bronze**: open, for the step of two control planes alive. A run into Bronze does not take the batch of another, but its rows are in the table, and Silver reads a table of Bronze by its versions, whoever committed them.
- **A staging of another plan is refused for its plan first.** Two control planes that plan one number at different versions of Bronze stage rows of different plans, and `SilverStaging.found` refuses a staging of another plan before whose it is is asked, with its own reason. Nothing is taken, and the way on is the same: the batch given up.

**The tests**: `SilverStateInItsCommitSpec`, `SilverWhoseCommitSpec`, `SilverWriterSpec`, `SilverMergeSpec`, `ReconcileDeletesSpec`, `CommitSaidSpec`, `MultiInstanceVerifierSpec`, `MultiInstanceFactsSpec`; the ledger of Silver, which holds each commit of a batch to its state and to a run of the control plane, under the matrices of failures of Silver and the kill at every point.

## As built (E12, the control plane as a copy, 2026-12-31)

What is built is the control plane as a copy of what its tables say: the two checks of §7 before a run plans, `reset-state` as a commit of its table and then a transaction of the control plane (§9), the refusal of a `RESTORE` by the LogStore (§11), and the refusal of a table that forgets its transactions in Silver and in the quarantines (§13). What saves a state, `recover-state` and the rest of §9 are the steps after it, in the second pull request.

- **Three facts were fixed first**, with no code of the engine (`DeltaMergeContractSpec`, `DeltaDomainMetadataContractSpec`). The text of a `MERGE` is a setting of the session, and Spark puts the value of a reference in its place: another setting, a property of the JVM, a variable of the environment. A table that is there without the feature does not gain it with an overwrite of another schema and another partitioning, and Kernel reads no domain of it, without failing. A `RESTORE`, by a version, by a time or by SQL, says `"operation":"RESTORE"` in the first line of its commit, and no other commit does.
- **A commit says a dollar by its number** (`CommitMetadata`; added with the step, for the first fact). What a commit of a `MERGE` says of itself goes through a setting of the session, so a watermark or the name of a column with a dollar and a brace in it would have been read as a reference, and replaced. Every dollar of what the engine has a commit say is written as its escape, which is read back as a dollar and is a reference to nothing. No text that a commit has today changes: none had a dollar.
- **The saved state, cut down to what saves one and reads one** (§2; `SequenceState`, `SequenceStates.read`, `SequenceStates.say`). A saved state names its batch, or none where the table has no batch of the sequence, the state, its control plane and its run, where it came from (a commit, the control plane, `reset-state`, `recover-state`) and, for the first two, who saved it. What the design of 2026-12-28 needed and this one does not is out: the commit of a state alone before the rows, and the listing of the domains of a table, with its row of [the inventory](../architecture/internal-interfaces.md). Whether a table keeps the state of its sequences is read from its protocol (`TableShape.keepsStates`), with no job and nothing asked of Kernel for a table that does not.
- **The numbers, before a run plans** (§7; `IngestionService.Attempt.heldToItsTable`, `Batches.lastWrittenTo`, `StateChanges.lastTable`). Under its lease and its epoch, and before it plans or finishes a batch, a run, a `reprocess`, a `reconcile-deletes` and a backfill that is not complete hold the last batch of the sequence that the table has to what the control plane has of that table: the last batch that it committed with an output there, or what the last `reset-state` saw of it if that came after, or the batch that is planned. A table with a batch after those is ahead of the control plane, and the refusal names `recover-state`. A table with less, or none, was lost, replaced, put back from a copy, or is another one after a change of the target of the source, and the refusal names `reset-state`, with what the table has and what the control plane wrote to it. With a batch planned, the message has `abandon-batch` first and then `reset-state`, in their order. A backfill is not reset: its range is read again under another id.
- **What a reset saw of its table is recorded with it** (migration V21 of `control`: `state_change_log.table_uri` and `table_transaction`). It is what lets the source go on after the reset in a table that has less than the control plane wrote, and it holds only for that table and until the next batch is written there.
- **The state, before a run plans** (§7; `heldToWhatIsSaved`). The run reads what the table has saved of its sequence, with Kernel, and no commit. A state saved under the last batch is to be of this control plane, of a run that it has, and the state that the control plane has for that batch: that of its row where it is committed, that of its plan where it is planned. Another state is an action that did not end, and the message names the action asked again as it was, and `recover-state`; one of another control plane, or of a run that this one does not have, is a table that was taken over, and names `recover-state`. A state saved under a batch that the table does not have, and a document that this version does not read, are no state (§3). A table without the feature is not written by this version, and the message says to give the source a table that this version makes. Every one of them is a permanent failure (4), with nothing planned, read or written.
- **`reset-state` reads its table, and takes nothing over** (§7, §10; `OperatorActions.seenOf`, `savedIn`). Under its lease, and before anything is changed, the action asks the table for the last batch of its sequence. It is refused where that batch is not one that this control plane committed, and where the table has a state saved under it by another control plane or by a run that this one does not have: a reset goes on from a table that has less than was written to it, and is never how a table that another wrote is taken. Both refusals name `recover-state`.
- **`reset-state` says the state in the table, and then in the control plane** (§9; `OperatorActions.sayToItsTable`, `ResetPoint`), in Bronze and in Silver. The commit is made with Kernel under the lease and the epoch of the action, under the last batch of the sequence that the table has and in place of what the table had saved. With no table, the state is set in the control plane alone. In a table that has no batch of the sequence, the state names no batch, and counts until the first batch is committed there. A state that is there already, under that batch and equal, is not said again.
- **What dies between the two** leaves the table with a state that the control plane does not have. Every run of the source is refused by the check above, and the message names the action. Asked again as it was, the action finds what it said, makes no commit, and ends in the control plane; asked with another state, it says that one in place of the first. The same holds for a reset whose commit was made with its answer lost, which the action finds on its next attempt, and for one whose lease was taken between the two.
- **A reset that fails after the table has its state says so.** Its message has what the table says, or may say where the commit failed with no answer, and that the action is to be asked again, in place of saying that nothing was changed. A commit of the state that the LogStore refuses for its epoch ends the action as one that lost its lease. What the control plane would refuse to store, and a state that would not be read back as it is written, are refused before the table is told.
- **The LogStore refuses a commit that is a `RESTORE`** (§11; `CommitSaid.operation`, `RestoreRefusedException`), whoever makes it: the engine makes none, and one made from outside takes back the rows of a table and neither its transactions nor its saved states. The operation is read at the depth of the `commitInfo`, never inside a text. The refusal names the ways on: a `reset-state` with the watermark set back, or `reprocess`; or `maintain-table reset` and a `reset-state` of each source of the table.
- **A table that forgets its transactions** (§13) is refused where a run asks it for its batches, in a table of Silver and in the quarantine of either layer, as it was in Bronze (`TablesThatForgetSpec`). No code of the engine was needed.

**What the read costs a batch** (`SavedStateReadMeasureSpec`; a batch of ten rows from end to end, the engine as it is beside one with nothing that reads a saved state, in turn, the median of twelve, in ms):

| Files in the log | Bronze, batches of one process | Bronze, a process for each batch | Silver, batches of one process | Silver, a process for each batch |
|---|---|---|---|---|
| 100 | 1,104 beside 1,075 | 1,466 beside 1,457 | 2,711 beside 2,731 | 2,922 beside 2,939 |
| 10,000 | 1,165 beside 1,148 | 1,536 beside 1,570 | 3,000 beside 2,996 | 3,395 beside 3,438 |
| 100,000 | 1,931 beside 1,879 | 2,566 beside 2,560 | 4,878 beside 5,000 | 5,636 beside 5,666 |

The read is one for each batch and takes 13 to 18 ms at every size. The twelve differences go from 2.4 % less to 2.8 % more, with no pattern: it is the spread of the measure. The tables of the measure have no state saved, and the numbers are of one machine with a local disk. What the measure does not separate is the rest of the check, which both batches make: one question to the table that the run asked already, and two of the control plane.

**Accepted as limits, or open**, each in [the limits](../architecture/known-limitations.md#coordination-and-recovery):

- **Until `recover-state` is built**, the refusals that name it have no command behind them: a table ahead of its control plane, a table that another control plane took over, and a batch left planned whose commit is out of the log. No version is tagged before that step.
- **A failure that starts inside Kernel while a saved state is read or said**, with no cause that the classification of failures knows, ends the run as a mistake of the application (70), and is not tried again. No class is given to what no test makes fail ([ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md)). Whether Kernel keeps the cause of a commit that the LogStore leaves pending is not fixed by a fact either: where it does not, a reset whose answer is lost ends in 70 with the message above, and is asked again.
- **A backfill whose table was lost stays not complete.** Its range is read under another id, and the first one is never finished nor closed.
- **The last batch with an output in a table is looked for backwards** (`Batches.lastWrittenTo`), one batch at a time: a source whose batches write nothing to its table, because every record is rejected or because its target was changed and nothing was written since, has the whole of its sequence walked at each run. Not measured.
- **The oracle of the tests has no rule for a saved state.** That the control plane and the table say one state after a reset is held by the check of the run alone.

**Tests of earlier phases that follow the decisions of this step.** `MaintainTableCommandSpec` (P12.8): after `maintain-table reset` of a table that is gone the run no longer makes the table again, and is refused until a `reset-state`; for an adopted table the refusal of the engine comes before that of the LogStore. `SilverOneSourceSpec`, `SilverTableChangesSpec` and `SilverStateInItsCommitSpec`: the commits of a table of Silver after a reset are counted from the commit of the reset.

**The tests**: `StateBeforeAPlanSpec` and `SilverStateBeforeAPlanSpec`, with a test for each row of the table of §7 and for each death of a reset; `TablesThatForgetSpec`; `SequenceStateSpec`, `KernelSequenceStatesSpec`, `CommitSaidSpec`, `PostgresLogStoreWriteSpec`, `DeltaKernelDomainContractSpec`, `BatchesSpec`, `ControlSchemaUpgradeSpec`.

## As built (E12, what saves a state, 2026-12-31)

What is built is §2: what saves the state of a sequence in its table before its commit leaves the log, what is written down of each look, and where it is seen. `recover-state` (§9) is the step after it.

- **Seven facts were fixed first**, with no code of the engine (`DeltaKernelFailuresContractSpec`): what Kernel fails with where it reads a table and where it commits to one. Kernel keeps the cause of a failure under its own exceptions. It lists the log of a table through the LogStore, as delta-spark does: its read publishes a commit that is taken and not published, and fails where the database of the coordination does not answer. A file of the log that is cut fails with an exception of the parser, which is one of I/O by its type and not by what it is.
- **A failure of the storage of a table under its saved state passes** (`SequenceStates.StorageFailedException`; [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md)): where one of the causes of a failure inside Kernel is of I/O, and not of the parser, the run fails as transient and is tried again. What the LogStore refuses, and what its database fails with, is classified by what it is, as it was. This closes what the step before left open for a failure inside Kernel. The same failure of I/O where delta-spark reads the log has no class, as in 1.0.0 ([open items](../architecture/00-architecture-discovery.md#open-items-and-accepted-exceptions)).
- **What a look found is written down** (migration V22 of `control`: `control.saved_state`, and the kinds of run `save` and `recover`): for each sequence of a table that a run looked at, the batch, what was found of its state (`saved`, `control plane only`, `lost`, `unreadable`), what a saved state was taken from and whose it is, the version at which the run said it, the version of the commit, and for how long the table keeps its log. Only a run that is running writes a row, and a look that finds what the last one found writes none.
- **What saves** (`StateSaver`) looks at every sequence that has a transaction in the table, and says all that are to save in one commit (`SequenceStates.sayAll`), which Delta shows as `Manual Update` and which changes nothing else of the table. A state is taken from the commit of its batch, which is looked for to the beginning of the log at every look, and from nowhere else (§2, decided 2026-12-31). What it says is read back before it is said. The commit is a compare-and-set on what the table had saved of each sequence: a state that an action set meanwhile is not written over, and the look is made again.
- **A vacuum saves before anything else** (`Vacuums`, `VacuumPoint.AfterItsStates`): at each attempt, also where a run in flight keeps it from deleting, and never in a quarantine, which has the state of no sequence. A vacuum that cannot save ends there as transient, with no commit of a `VACUUM`, no file deleted and no checkpoint. **An erasure saves before the checkpoint that it writes of each table** (`Erasures`), after its delete and its purge, under the leases that it holds, and not in what Silver set apart: one that cannot save fails as transient, with its rows deleted, and the next one, which finds no row of its keys, saves and writes the checkpoint.
- **`save-state --source <id>`** (`OperatorActions.save`, `SaveStateCommand`): a run of kind `save` for each sequence of the source, its Bronze, its Silver and its backfills, each under the lease of its sequence and with the configuration of the source. A sequence whose lease is held is a run that was skipped, and the others are saved.
- **`save-state --due`** reads what is due from the control plane, in one statement (`SavedStates.due`), and opens no table and no session of Spark where nothing is: the last batch of each sequence that was committed to a table, with no look at the sequence written down since, where the commit is older than half the time that its table keeps its log for, or where no run has looked at the table yet. Then, for each sequence that is due and no other, a run of kind `save` under the lease of the sequence, with a session for each source and the control plane opened once.
  - **A state is saved in the table that its last batch was committed to, as the control plane has it** (`OperatorActions.save` of a `SavedStates.Due`; decided 2026-12-31): the table, the sequence and the batch are in the row of the batch, and what says the state is the commit of that batch. The configuration is asked nothing for it. So **a source that the configuration no longer has is saved as any other**, and said: its run is recorded with the configuration that its last batch was committed with. A source that was retired does not end the command of every day in an error.
  - **For how long a table keeps its log is what the last look at it found** (`saved_state.keeps_log_ms`). **A table that no run has looked at is due at once** (decided 2026-12-31): it is looked at once, which writes down what it keeps, and is judged by that from then on. The thirty days of Delta were taken for such a table before, and a table that says seven, as the guide recommends where the data of a person is erased, was looked at after its commit had left the log. A table whose log retention is made shorter afterwards is judged by the value before until a run looks at it: accepted, and the guide says to run `save-state --source` after it. A setting of the profile was weighed, and left out: it would be one value for every table, and what a table says is what Delta goes by.
  - **The code is that of the sequence that ended worst** (decided 2026-12-31): 70, 4, 5, 3, 2 for one that was skipped with none failed, 0. A state that is only in the control plane ends in 0: nothing is lost, and the next batch says it. One that is lost or not read ends in 4, as an error.
  - **A signal** between two sources lets the one in course end, and starts no other.
- **A run that plans nothing saves its own sequence where it is due** (`IngestionService.savedIfDue`; decided 2026-12-29), in Bronze and in Silver: it asks the control plane whether the last batch of its sequence is older than half the time that its table keeps its log for, as the table says it then (`DeltaTableTransactions.keepsLog`, `SavedStates.isDue`), with no look written down since, and looks at its table only where the answer is yes. What it finds is written down, so the runs after it ask and do nothing more: a source that runs every day with nothing new makes one commit for each batch that grows old, and none in the other runs (`StatesSavedByARunSpec`). A run has its table at hand, so it goes by no time that was written down, and a table that no run has looked at is not due at once for it: every source would make a commit in its first run with nothing new. **What the question costs a run** (measured 2027-01-01, `RecoverStateMeasureSpec`; decided 2026-12-31 that it asks its table, and not a time that was written down): 4 to 6 ms, for how long the table keeps its log as it says now and one statement of the control plane, at 100, 10,000 and 100,000 files in the log. The run that finds nothing new, from end to end and the median of twelve, with the question and with it taken out for the measure: 106 and 83 ms, 63 and 56, 55 and 95 in the runs of one process; 549 and 638, 557 and 557, 1,112 and 1,032 with a process for each run. No difference that the measure tells from its own noise.
- **The run that completes a backfill saves the state of its sequence** (`savedAtItsEnd`; decided 2026-12-29), after the commit of its last chunk and before the control plane has it as committed, while it is still the run that is running. A run that dies between the two leaves the chunk planned, and the one that rolls it forward saves.
- **Those two save at best** (`IngestionService.besideItsEnd`; decided 2026-12-31): a run that found nothing new, or that has the last chunk of its backfill in its table, and cannot save, says so with a warning and ends as it would have. Whatever it fails with, at any of its steps: the question of whether the state is due, the read of the table, the commit that says the state, what is written down of it. A run does not fail for a copy of a state that its commit still says; and a run that failed there was tried again whole, planned again, and failed again for as long as the control plane did not answer, until it lost its lease (the test that found it: `LostAnswerSpec`, a control plane cut for three seconds as the run ends). Nothing is written down by a look that failed, so the state is as due as it was: `save-state --due` lists it, the view has it as `due`, and the next run, a vacuum or `save-state` saves it.
  - **Once, and within a third of the time to live of the lease** (`LeaseTiming.heartbeat`, 40 s under the lease of two minutes; `RunJobs.partWithin`), counted from before the question. Once it is past, the jobs of Spark that read the table for it are stopped, and no commit is begun. A lease that was renewed on time is good for half its time to live when the save begins, so the run has a sixth of it left to say its end in, with no renewal since. What is not stopped is a call that is under way: one to the control plane or to the database of the LogStore, which has the timeouts of its database (five seconds to connect and ten for a statement, unless the profile says otherwise), and a commit that had begun, which is one claim of a version.
  - **A lease that is lost is still that.** What says so is let through, and so is whatever the save fails with once the run knows that it lost its lease: the run ends as one that lost it.
  - A vacuum, an erasure and `save-state` are not at best: saving is what they are for, or what they do before a checkpoint, and one that cannot save fails.
- **Where it is seen** (migration V9 of `observability`: `saved_states`): one row for each sequence, with its state. `saved`, `control plane only`, `lost` and `unreadable` are what the last look found; where no run has looked since the last batch, `in its commit`, `due` or `past its log` by the time of that batch, and `due` where no run has looked at its table. `to_save` is `save-state --due`, which saves it whether or not the configuration has its source. Read from the control plane alone, as `--due` is.

**Two facts that the tests met.** A commit of delta-spark that follows one of Kernel runs a job of Spark once it is published, to make the state of the table again: a test that holds a vacuum between its two commits starts with the states saved. And Kernel has a LogStore of its own for a table, beside that of delta-spark: a point of failure that counts the commits of a process counts those of each apart (`FaultHooks` of the LogStore).

**Accepted as limits, or open**, each in [the limits](../architecture/known-limitations.md#coordination-and-recovery):

- **A state whose commit left the log before anything saved it is in the control plane alone until the next batch of its sequence.** It is said, by whatever looks and in the view, and nothing is lost while the control plane is there. What prevents it is a vacuum of each table within half the time that it keeps its log for, or `save-state --due` every day.
- **A difference between what a commit says and what the control plane has is not found by what saves.** The run finds it where it compares the two before it plans (§7), which reads what is saved and no commit: so from the first look that saved the state on, and not before.
- **`save-state --due` goes by the last look at a table for how long it keeps its log**, as above: a retention that is made shorter is not known until the next look.
- **A run that finds nothing new, or that completes a backfill, and cannot save says so only in its log**, and ends in 0, as above.
- **A sequence that is due and whose table is not there is written down once** (decided 2027-01-01; it was looked at every day, with nothing written). The run that was to save it records the look with the outcome `no table` (`SavedStates.Outcome.NoTable`; V22, which is of this pull request, has the outcome and lets that look alone say no time of a log): `save-state --due` says it and ends in 0, the view `saved_states` says it, and the sequence is not due again until its next batch. Only under `--due`: `save-state --source` goes by the table that the configuration names, and says what it finds there.
- **The whole log of a table is read at each look for a sequence whose commit is out of it** and whose state is said to be only in the control plane, or lost: once for each run that looks at the table, until the next batch of the sequence. Not measured (E3).
- **The oracle of the tests has no rule for a saved state**, as before: it is the step after this one.

**Tests of earlier phases that follow the decisions of this step.** A vacuum makes one commit more, before the two of its `VACUUM`, where its table has a state to save: `VacuumSpec`, `VacuumViewsSpec`, `VacuumBesideRunsSpec`, `VacuumControlPlaneFaultSpec`, `VacuumFaultMatrixSpec`, `KilledVacuumSpec` and `VacuumCommandSpec` (P12.3) count from there, and those that hold or kill a vacuum inside a commit of its `VACUUM` start with the states saved. An erasure says what it saved: `EraseCommandSpec` and two tests of `ErasureSpec` (P12.4), and the fixture of the suites of the erasure starts with the states saved, so that an erasure makes the commits that it made. `ControlSchemaSpec`, `StatusesSpec` and `MigrateCommandSpec` have the table and the two kinds of run.

**The tests**: `StatesSavedByAVacuumSpec`, with the two forms of a source that was pointed at another table and reset; `StatesSavedByAnErasureSpec`; `StatesSavedByARunSpec`, with each step that a run cannot save at, its time and its lease; `LostAnswerSpec`; `SaveStateCommandSpec`; `SavedStatesViewSpec`; `BackfillSpec`; `KernelSequenceStatesSpec` and `SequenceStatesContract`, for `sayAll`; `DeltaKernelFailuresContractSpec`; `FailuresSpec`; `ControlSchemaSpec`; `MainSpec`.

## As built (E12, `recover-state`, 2027-01-01)

What is built is §9: the command that every refusal of §7 and §8 names, for one sequence and for all of them, and what it leaves in the control plane.

**When there is something to recover.** `recover-state` looks first with no lease, and acts only where a run of the sequence would be refused for what its table has:

| What the look finds | What the command does |
|---|---|
| A run of the sequence would plan: the control plane has the last batch of the table as committed, and what is saved agrees | Nothing. It says that the sequence is well, and ends in 0 with no lease and no run |
| The table has a batch that the control plane does not have, and its commit is in the log | The state is taken from the commit (`commit`) |
| The same, with the commit out of the log and a saved state that names the batch | From the saved state (`saved state`) |
| The same, and nothing says the state | Lost: 4, nothing written, unless a state is given (`given`) |
| A state saved under the last batch by another control plane, or by a run that this one does not have | Taken over: said again as this control plane's |
| The batch that is planned is in the table by a commit of a run that this control plane does not have | The state is taken from that commit, and the planned batch is given up **in the transaction of the state** (decided 2027-01-01) |
| The batch that is planned is in the table, and nothing says whose it is | The operator answers for it by its plan (`plan`): it stays planned |
| A batch is planned that the table does not have, with something else to recover | Refused (4): `abandon-batch` first, with its command in the message |
| The table has less than the control plane wrote, and its last batch is one that this control plane committed | Refused (4): that is `reset-state`, which the message gives whole |
| The table has less, and its last batch is none that this control plane committed | Recovered from the table: a reset refuses such a batch, and neither command sends to the other |
| Only the quarantine of the source, or the staging of Silver, has numbers after those of the control plane | The numbers alone are recovered: no state is taken or touched |
| There is no table | The state of the beginning (`beginning`), and the floor from the quarantine |

**What it writes** (migration V23 of `control`, decided 2027-01-01):

- **`control.state_recovery`**, one row for each recovery, written by a run of kind `recover` that is running, in the transaction that ends it: the table and the last batch that it had, where the state was taken from and the state, the floor, the planned batch that was given up or answered for, how many files were recorded, and the backfills that the table has and the control plane does not. It is never changed.
- **The floor**: the next batch of a sequence is numbered after the greatest of what the control plane knows and the floors of its recoveries (`Batches.last`, `Batches.plan`). The floor of a recovery is of what it found, in the table, in the quarantine of the source and where a batch of Silver keeps its rows.
- **The files** that the rows of a table of Bronze name, and that the control plane does not have, are rows of `control.processed_file` that name the run of the recovery in place of a batch. **Those of a batch that stays planned are left to it**: recorded as taken, they would keep that batch from ever being committed.
- **The state** of a source is written as a batch writes it. Where the control plane had a state, the change is also a row of `control.state_change_log`, as that of a reset is; where it had none there is no such row, since that table has had a state before every change since P7, and the row of the recovery is what says what it saw of the table. One rule reads both (`Recoveries.lastSeen`), and a run holds its table to it before it plans (§7).
- **A backfill** is made again with its range, its chunk, its progress and whether it is complete, or left as it is where the control plane has it so already.
- **The configuration** that the recovery is asked with is the one that later runs are compared with, as that of a reset is.

**One transaction** has all of it with the end of the run (decided 2027-01-01). What dies before it leaves the table with the state and the control plane without: every run is refused and names the command, which asked again finds its own state in the table, says nothing more, and ends. A state that was given and said by a recovery that died is finished by asking again with the same option, and is refused with another.

**`recover-state --all`** (decided 2027-01-01) takes every source of the configuration in order: its sequence in Bronze, the backfills that the control plane has or that its table has, and its sequence in Silver. Each is recovered on its own, under its own lease and as its own run; one that is lost, refused or held by a run does not stop the others, and the code is that of the one that ended worst, as in `save-state --due`. What is well is said and not touched. A signal lets the sequences of the source in course end, and starts no other source.

**`--dry-run`** is the look alone: no lease, no run, nothing written. It says what would be done for each sequence, the backfills that are not complete, how many files would be recorded and which files of the landing zone would be read again, and ends with a line that says that it is a picture of a moment, which a run or an action may change (decided 2027-01-01). With `--all` it ends with the count of each: well, to recover, lost, refused.

**The order after a control plane is lost** is `migrate`, `maintain-table align-epochs --all`, `recover-state --all`, and then the runs. The first run of a sequence before its epochs are aligned is refused by the coordination store, with a message that says the epoch; it is the guide that gives the order.

**A separate review before the commit** asked whether the command can make up or lose a state, and whether it can leave a source with no way on. It found no path on which a state is taken from what the control plane has now, nor one on which a reset is said over. It found five faults, each fixed with its test: the files of a batch that stays planned were recorded as taken; a table put back after a recovery sent `reset-state` and `recover-state` to each other; the recovery of a backfill that the control plane already had failed after the table was told; a state that was given and said by a run that died was refused when asked again; and a batch that was given up was said to be another's without asking.

**The oracle of the tests has its rules** (`IngestionLedger`, open since the step of the control plane as a copy): what a table has up to the floor of a recovery, under numbers that this control plane did not commit, is of the control plane of before and is held to nothing; a number under the floor that is committed again is found by whose its commit is; a recovery is written once by a run that recovers and succeeded; the state of a source is the one that its last recovery took until a batch commits; the files of a recovery are as many as it says and in the plan of no batch that is planned or committed; and **the state that a table has saved is the one that something said**, the commit of the batch that it names, the plan of that batch once the commit is out of the log, or a reset or a recovery of the control plane, by its run.

**What it takes** (measured 2027-01-01; `RecoverStateMeasureSpec`, `RecoverAllMeasureSpec`; the numbers are of one machine, with a local disk, a PostgreSQL in a container beside it and `local[2]`):

| What | The look of a dry run | The recovery |
|---|---|---|
| A sequence of Bronze whose table has 1,000 files of another source, and whose rows name 1,000 files | 1.0 to 1.3 s | 1.3 to 1.5 s |
| The same with 100,000 files, and 100,000 files named | 3.2 to 4.6 s | 6.1 to 11.0 s, the longest taken from the commit and the others from a saved state |
| `recover-state --all` of 100 sources, each with a table of its own of one batch, by the command | 142 s | 159 s, 1.6 s for each sequence; asked again, with every sequence well, 104 s |

- **A recovery of one sequence grows with the files that the rows of its table name**, which it reads in one pass over the files of the source, passing over those whose statistics say another source, and writes in its one transaction: a hundred thousand rows of `control.processed_file` in the 6 to 11 s. It does not grow with the files of the other sources of a shared table beyond what the log of the table costs to load.
- **`--all` is a second to a second and a half for each sequence**, most of it the log of each table loaded for the first time by delta-spark and by Kernel, and it is the same whether or not there is something to recover: the look is what costs. It is a command for after a loss, run once, and nothing of it was made faster: what would be is one look for the sequences of a table, which is E3's.
- **A run pays nothing that is seen for what the recovery added to it.** The floor of the numbers is in the statement that numbers a batch. The last batch with an output in a table (`Batches.lastWrittenTo`), asked before each plan, is 0.4 ms for a sequence of one batch and 7.9 ms for one of 10,000 batches of which only the first wrote to the table, the worst that it has; the run that asks it and finds nothing new takes 83 ms beside 70 ms.

**Accepted as limits, or open**, each in [the limits](../architecture/known-limitations.md#coordination-and-recovery):

- **A file with no row in the table is read again** (§9), and so is one all of whose rows an erasure deleted. The dry run counts them.
- **A batch that is given up because the table has its number from another writer stays given up**, whatever that writer was: where it was the run of this control plane before a restore, its rows are in the table under a batch that the control plane has as given up, and what that batch set apart is not shown by `quarantine`.
- **The operator answers for a batch, and not for a table**: the answer for a batch that stays planned holds for its quarantine as well, and the message says what the quarantine has under that number.
- **A rebuild of Silver after the control plane was lost orders by the source alone the rows of Bronze whose commit is out of the log**: the control plane of before had the version of each such batch, and the new one does not, so they are put before every other image of their key, counted and warned of. Where a key has several such rows that the source itself does not order, which of them Silver keeps is not decided.
- **A reprocess of a batch of before the recovery is not possible**: the control plane does not have its plan.

**Tests of earlier steps that follow this one**: the messages that name `recover-state` say the whole command, in `StateBeforeAPlanSpec` and `SilverStateBeforeAPlanSpec` (the step of the control plane as a copy), and `MigrateCommandSpec` lists the new table.

**The tests**: `RecoverStateSpec`, with each row of the table above, each point that a recovery dies at, its lease taken over and a state saved while it looks; `SilverRecoverStateSpec`; `RecoverStateCommandSpec`, which loses the control plane for real and brings back a table read incrementally with its Silver, files with their Silver, two sources in one table of Bronze and a backfill half done, and holds each table to what its source has; `LostAnswerSpec`, the transaction of a recovery made with its answer lost; `ControlSchemaSpec`; `IngestionLedgerSpec`; and `KilledStateCommandsSpec`, `reset-state` and `recover-state` killed with `-9` in a process of their own, before the table is told and once it is: a reset of Bronze that forgets a watermark and one of Silver, and a recovery of Bronze, of Silver and of a backfill, ten cells in a seventh job of *Kill at every point*, one of them in every build. (A reset that keeps the state says to the table the state that the control plane has: killed between the two it leaves nothing to ask again, and the run after it goes on.)
