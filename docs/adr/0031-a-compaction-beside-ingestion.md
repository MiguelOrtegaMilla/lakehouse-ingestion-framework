# ADR-0031 — A compaction beside ingestion

| | |
|---|---|
| **Status** | Accepted (P11.2, 2026-12-08, on the review of the user); built in P11.8 (2026-12-11), as ADR-0033 amends it: §3 and §4 in b, §1 in d, §2 in d and e, and §5, no `VACUUM` of Bronze nor of Silver, holds to the end of P11 |
| **Amends** | [ADR-0010](0010-concurrent-write-conflict-handling.md): an `OPTIMIZE` is a writer of the tables of the engine, with the conflicts that P11.1 pinned. [ADR-0021](0021-operator-actions-and-backfills.md): a compaction is a run of its own sequence, as a backfill is, under a lease of its own. Each keeps its text and points here. |
| **Amended by** | [ADR-0033](0033-how-a-compaction-takes-the-leases-of-its-writers.md) (P11.8, 2026-12-10): §1, the command compacts the quarantine of a source too, by a flag, as a table of Bronze is compacted; §2, how the last attempt comes to hold the leases of its writers, with a mark on each, a bound on its wait and one on how long it holds them, and its commit held to their epochs too; and §3, a table that asks to be compacted after a write is compacted by no run. The text below is as it was accepted. |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0006](0006-source-leases-with-epoch-fencing.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0028](0028-the-silver-of-a-source.md), [ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md), discovery §17 (P11), §20 |

## Context

Every batch of the engine is a commit, and every commit of a write is at least one file: a table that takes a batch every few minutes is a table of small files in days, which costs every read of it. Delta puts the files of a table together with `OPTIMIZE`, a writer of the table like any other, with conflicts of its own; and the plan of the phases has the demo of P11 run one beside the processes of the engine (§17), which nothing of the engine does yet (§20).

What Delta 4.4.1 does was pinned before this was written (P11.1; `DeltaOptimizeContractSpec`, `DeltaVacuumContractSpec`, `DeltaChangeDataContractSpec`):

- **An `OPTIMIZE` changes no row and no metadata.** One commit of `add` and `remove` with `dataChange` false, no transaction, which the LogStore takes as no change of the table (ADR-0026). It takes what its session says of its commits; its commit is on the thread that runs it, and its jobs have the tags of that thread. It can be told one partition, and only by a column that the table is partitioned by.
- **Its conflicts.** Under a write of its partition it fails the write with `ConcurrentAppendException`, but an append: the engine retries such a conflict (ADR-0022). A write under it that takes a file away fails it with `ConcurrentDeleteReadException`: a `MERGE` that changes a row, an overwrite of a source, a `MERGE` given what is gone. An append, and a `MERGE` that only adds, fail it not. **Delta does not try an `OPTIMIZE` again.** Of another partition, nothing fails; a change of the metadata fails no `OPTIMIZE`, nor the other way; of two of one partition, the second fails.
- **Bronze is only appended to**, so nothing that the engine writes to Bronze fails an `OPTIMIZE` of it, and the reverse. A table of Bronze is not partitioned by its source: its `OPTIMIZE` is of the table whole, the files of the sources of a fan-in together.
- **Silver reads Bronze after a compaction as before.** A range with an `OPTIMIZE` in it gives each row once, read of the files that the appends added; one of an `OPTIMIZE` alone gives nothing.
- **The compaction that Delta makes after a write** (`autoCompact`), where a table or a session turns it on, remembers what it compacted for the life of its JVM: a partition that a process has not compacted is compacted after its first write that leaves more than one file, whatever its minimum. A run of the engine is a process, so it would compact at almost every run.
- **A `VACUUM` by the retention of the table** deletes nothing that ingestion needs: no file of a write that has not committed, and no file of a version that Delta still reads, since Delta reads no version older than that retention but the last (P11.1, which mended the engine for it). With less retention than the table says, which only a session that turns the check off can run, it deletes what a range of Silver or a write in flight still needs.

## Decision

### 1. A compaction is a command of the engine, and a run of its own sequence

`compact --source <id> --layer bronze|silver` puts together the files of what the source writes: the partition of the source, where its table is partitioned by `_source_id`, as a table of Silver that several sources write is so that their `MERGE` meet not (ADR-0010 §3, ADR-0028); the table whole where it is not, as a table of Bronze is not, and as a table of Silver may be (`targets.silver.partition_by`). A compaction of a whole table of several sources meets the writes of all of them, which §2 measures for its own source alone. It is no operation of `maintain-table`, which mends the registry of the LogStore as a role that writes no table, and no setting of a table.

It is a run of the source that asked for it, in its layer, of the kind `compact`, under a lease of the table that it compacts, by the identity of the table (ADR-0011), and not of its source, as a backfill is under a lease of its own (ADR-0021): one compaction of a table at a time, whichever of its sources asked, since two of one partition or of one table fail one another (P11.1), and a lease of each source would let two sources of a table compact it at once (*found in the review of the user, 2026-12-08*). It is recorded, with its instance and its epoch, and its commit is named by its run and held to its epoch (ADR-0019), so that a compaction that lost its lease commits nothing. It commits no batch and moves no state: its commit says that it is a compaction of its run, as the commits that change a table and not its rows will (P11.4), and the views of P11.5 show it beside the runs of the source. What it did is what its commit counts (files and bytes taken away and added), which the views read; the run records its attempts and the conflicts that it lost.

### 2. How it is coordinated with the runs of its source

*Measured on one machine, with a local disk and `local[2]`; on object storage a commit and a compaction take longer, and the window in which they meet is wider: to be measured in E2.* (`CompactionBesideIngestionMeasureSpec`, a stress run: a writer that does not stop, a run of the source into Bronze and one into Silver after it, again and again in one process, with no time between them; five compactions of each way, twelve to eighteen seconds apart, for the writer to leave files to put together.)

Three ways were measured for Silver: **with no lease**, the `OPTIMIZE` tried again at once when it loses, as Delta does not; **under the lease of the source**, taken as a run takes it, which the runs of the source then skip; and **with no lease for N attempts, and then the lease** (N = 3). And, as the control, the `OPTIMIZE` of the table of Bronze with no lease. Four writers: **upserts**, whose batches each change a key that Silver has, small (a key added and one changed) and large (20,000 keys added and 100 of the latest changed); and **inserts, with corrections**, whose batches add keys and, one in three, change some of the latest, at 5,000 keys a batch (50 changed) and at 20,000 (100 changed).

| Writer | Way | Compactions that ended, and the files of the partition before each | Attempts | A compaction took | It waited for the lease | What the runs of the source paid |
|---|---|---|---|---|---|---|
| Upserts, small (twice) and large | Silver, each way | 45 of 45, of one file each: nothing to put together | 1 each | 0.1 to 7.9 s, the wait for the lease among it | up to 7.6 s, under the lease | nothing but one run skipped, of 19, under the lease |
| Upserts, small (twice) and large | Bronze, no lease | 15 of 15, of 2 to 77 files | 1 each | 0.5 to 5.2 s | — | nothing |
| Inserts, with corrections, 5,000 | Silver, no lease | 5 of 5, of 1 to 10 files | 1 each | 0.3 to 4.0 s | — | 2 conflicts tried again, in 14 runs |
| Inserts, with corrections, 5,000 | Silver, under the lease | 5 of 5, of 1 to 3 files | 1 each | 1.4 to 3.0 s | 0.01 to 0.9 s | 3 runs skipped, of 18 |
| Inserts, with corrections, 5,000 | Silver, 3 attempts and then the lease | 5 of 5, of 1 to 3 files, none of which took the lease | 1 each | 0.3 to 2.0 s | — | nothing, in 15 runs |
| Inserts, with corrections, 5,000 | Bronze, no lease | 5 of 5, of 4 to 73 files | 1 each | 1.7 to 3.4 s | — | nothing |
| Inserts, with corrections, 20,000 | Silver, no lease | 5 of 5, of 2 to 13 files | 1, 1, 1, 1, 2 | 2.7 to 6.4 s | — | 2 conflicts tried again, in 17 runs |
| Inserts, with corrections, 20,000 | Silver, under the lease | 5 of 5, of 1 to 4 files | 1 each | 3.7 to 9.5 s | 1.1 to 6.0 s | 8 runs skipped, of 23 |

What it says:

- **Bronze needs no coordination.** It is appended to and nothing else, and neither side failed the other, at any size measured: as P11.1 has it, a fact of Delta and not of timing.
- **A table of Silver written by upserts has nothing to compact.** The `MERGE` of a range writes again, as one file, every file of the partition with a row that it is given (Delta repartitions by the partition before it writes): each batch that changes a key leaves the partition in one file, and an `OPTIMIZE` finds nothing to put together, and meets nothing. What such a table costs is the other way round, the whole partition written again at every batch: the cost of a `MERGE`, which is E3's.
- **The lease costs the compaction its wait for the run of the source that holds it**, up to a run's length, and costs the runs of the source the triggers that come while the compaction holds it: one in nineteen where the compaction had nothing to do, a sixth to a third where it took seconds.
- **Silver written by inserts, with corrections, is where the two meet**: the partition gains a file at every batch, the compaction has work, a batch that corrects takes a file away. With no lease, a compaction lost now and then and ended at its next attempt, and the runs of the source paid a conflict tried again now and then, each within their budget (ADR-0022), a few seconds; under the lease, no compaction lost, and the triggers of the source that came while it held the lease were skipped, a sixth to a third of them.

The decision, on that:

- **Bronze: no lease of the source, and no attempt more.** Nothing that the engine writes to Bronze fails a compaction, nor the other way, by what Delta is and not by how fast it is: the compaction holds its own lease alone.
- **Silver: no lease of its writers for N attempts, and then their leases.** A compaction that loses to a commit of what it compacts is tried again at once, on the table as it is then, up to `compaction.attempts_without_lease` times (in the profile, 3 unless it says otherwise, measured on one machine and to be measured on object storage); one that loses that often takes the leases of what writes what it compacts, as a run takes a lease, waits for the runs that hold them to end, and compacts once more, which nothing can then fail. Most compactions end with no lease, at the cost to ingestion of a conflict tried again now and then; and none is left to lose for ever where the partition is written as often as it is compacted, which a wider window on object storage makes likelier, at the cost of the triggers of the source skipped while it holds the lease. With the lease, the compaction commits under the epoch of its own run, and gives the lease of the source up as soon as its commit is made.
- **The leases of the last attempt are those of what writes the part that is compacted** (*found in the review of the user, 2026-12-08*). The partition of a source, or a table that one source writes: the lease of that source in Silver. A whole table of Silver of several sources, which the configuration lets be partitioned by a key and not by its source (ADR-0010 §3): the leases of every source of the configuration that names the table, taken one at a time in the order of their keys and kept while the rest are waited for. A run never waits for a lease, it skips its trigger (ADR-0006), so a compaction that holds some while it waits for the others blocks nobody for good, and waits at most for the runs that were running to end; meanwhile the triggers of every source of the table are skipped. A table of Bronze needs no lease of its writers: they append, which fails no compaction, and the lease of the table keeps the only writer that does, another compaction, out; what is left is a change of an operator outside the engine, which a compaction meets as a conflict, tried again, and ends in 3 for the next trigger once its attempts are spent.
- **A table of Silver of several sources is better partitioned by its source, to be compacted**: its compaction is then of one partition and pauses one source, and not all of them. The reference of `targets.silver.partition_by` says so (P11.8); the engine does not require it, as it compacts the other way too.
- **What was not taken.** No lease ever: it ended here, and leaves a compaction to lose for as long as its partition is written, with nothing that bounds it. The lease always: no compaction loses, and every compaction skips the triggers of its source while it holds the lease, a sixth to a third of them here, to save a conflict that the runs retry within their budget. For a whole table of several sources: attempts with no bound and a warning, a compaction that may never end, which is a hole of several writers left open; and to require that such a table be partitioned by its source before it is compacted, which refuses what the configuration accepts, and which is recommended instead.
- *Found on the way:* with 20,000 rows a batch the partition reached some 800,000 rows, and the compaction, one task that rewrites it, could not get the memory of execution of a JVM of 1 GB while the `MERGE` of the writer ran at once (the way with three attempts and Bronze were measured for that writer at 5,000 rows a batch). A compaction rewrites up to `spark.databricks.delta.optimize.maxFileSize` of a partition in one task: the memory of an executor bounds what one compaction can put together, which a cluster has more of (E1).

### 3. The compaction that Delta makes after a write is never the engine's

No session of the engine turns it on, and a profile may not (`spark.databricks.delta.autoCompact.enabled`, fixed off, as the other settings that the engine fixes). A run that writes to a table that turns it on (`delta.autoOptimize.autoCompact`) warns of it, with its cost: Delta remembers what it compacted for the life of a process, a run is a process, and so the table is compacted after almost every batch, in the run of the batch, which lengthens it; it is compacted all the same, and correctly (P9 held its commit to the base of the write). A command that compacts is what the engine offers instead.

### 4. The check of the retention of a `VACUUM` is the engine's

A profile may not turn off `spark.databricks.delta.retentionDurationCheck.enabled`, and the engine fixes it on in every session, as it fixes the others. With it on, a `VACUUM` deletes nothing younger than the table says: no file that a write has not committed, and no file of a version that a range of Silver reads (the engine rebuilds a range older than that, P11.1). The engine never turned it off: the `VACUUM` of its staging deletes with no retention because the table of the staging says so (ADR-0029), which the check allows.

### 5. No `VACUUM` of Bronze or Silver in P11

A compaction leaves the files that it took away where they are, until a `VACUUM` deletes them, which reclaims the space and is what makes a deletion of a row reach the disk. Both are of the erasure of personal data (P12), which decides who runs it and when; until then an operator runs it, by the retention of the table, which the check of §4 holds. How long a table keeps them is the table's (the guide of a source says what raising it costs).

## Alternatives

- **The compaction that Delta makes after a write.** Nothing to build, and coordinated by being inside the write. It compacts after almost every run, since a run is a process (P11.1), in the time of the batch, and whoever owns the table, not the engine, decides it.
- **An operation of `maintain-table`.** It runs as the role of maintenance of the LogStore, which writes no table and takes no lease: a compaction is a writer of the table, under the epoch of a run, and is to be seen with the runs of its source.
- **A run that compacts the partition of its source after its batch**, under the lease of the source that it holds: no conflict of its own source by construction. It puts the cost of a compaction in the time of a batch, at a moment that ingestion and not the owner of the table chooses, and the brief asks for a compaction beside ingestion, as a second writer (the demo of P11).
- **The options of §2 that were not taken**, with what was measured of them, are there.

## Consequences

- A table of the engine can be compacted while the engine writes it, with its conflicts known and handled: none in Bronze, and in Silver as §2 decides.
- A compaction is recorded as a run, with its lease and its epoch, and its commit is found by it.
- The engine refuses to compact by itself in the write, and warns of a table that does.
- The files that a compaction took away stay until a `VACUUM` that P12 decides; meanwhile an operator's, by the retention of the table.
- What was measured is of one machine, and is to be measured again on object storage (E2).
