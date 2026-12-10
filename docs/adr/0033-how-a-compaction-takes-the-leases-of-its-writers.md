# ADR-0033 — How a compaction takes the leases of its writers, and no compaction after a write

| | |
|---|---|
| **Status** | Accepted (P11.8, 2026-12-10): §4 built in P11.8 b, the rest to be built in P11.8 c to e |
| **Amends** | [ADR-0031](0031-a-compaction-beside-ingestion.md) §2: how the last attempt of a compaction comes to hold the leases of its writers, for how long it waits for them, and which epochs its commit is held to; and §3: a table that asks to be compacted after a write is compacted by no run of the engine. [ADR-0006](0006-source-leases-with-epoch-fencing.md): a lease may be asked for ahead by a compaction that waits for it, and is then busy for every other run. [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md): a commit may be held to more than one epoch. Each keeps its text and points here. |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0021](0021-operator-actions-and-backfills.md), [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md), discovery §17 (P11.8), §20 |

## Context

ADR-0031 was accepted before a line of the compaction was written, and four things of it did not hold once the plan of P11.8 was made against the code, and its facts were pinned (P11.8 a; `DeltaOptimizeContractSpec`, `PostgresLogStoreDeltaSpec`).

- **A compaction that waits for a lease may never get it.** §2 has the last attempt take the leases of its writers "as a run takes a lease", and wait "for the runs that hold them to end". An invocation of `run` is a chain of runs, each with its own lease (`Chain`, P6.10): the lease is given up and asked for again within milliseconds, for as long as the source has more. A compaction that asks now and then loses to it almost every time, and meanwhile keeps the leases that it already took.
- **Taken one at a time, each kept while the next is waited for, the leases pause a source for the sum of the waits.** The first source of a table in the order of the keys waits for the runs in flight of every other, one after another, each of which may have just started.
- **A run that never ends keeps its lease for ever**: one that hangs renews it (§20, the inference of Parquet). A compaction that waits for that lease with others in its hands blocks their sources for as long.
- **A session that says whether Delta compacts after a write is obeyed whatever its table says**, on or off (P11.8 a). §3 fixes the setting off in every session of the engine and says that a table that asks for it "is compacted all the same": it is not, by that very setting.

And one risk was named in the plan and left open: the commit of the last attempt is held to the epoch of the lease of the table alone, so a compaction that lost the lease of a source as it committed would commit all the same.

## Decision

### 1. A compaction that waits for a lease marks it, and the lease is then busy for every other run

A row of a lease may say that a compaction waits for it: the run that waits, the epoch of the lease of that run, which is that of the table that it compacts, and until when, by the clock of the database.

- **While a mark is in force, the lease is busy for every run but the one that set it.** A run of the source that asks for it is skipped, as for a lease that is held (ADR-0006): no run waits for a lease, and that stands. The run that holds the lease is not touched: it renews it, commits its batch and gives it up as it would.
- **So it is for the commands of an operator that take that lease.** The leases that a compaction marks are those of the runs of a source into Silver (ADR-0031 §2), which `reset-state --layer silver`, `abandon-batch --layer silver` and `reconcile-deletes` take, as `run --layer silver` does (ADR-0021, ADR-0028). While a mark is in force each of them is recorded as `SKIPPED_LOCKED` and ends in 2 with nothing changed, as under a lease that is held (ADR-0021 §1, point 2), and says that a compaction waits for the lease, and which run. No lease of a run into Bronze and none of a backfill is ever marked: a compaction of Bronze takes the lease of no writer.
- **The compaction takes the lease the moment it is free**, or has run out, as a run takes a lease: the run that held it and let it run out is ended as abandoned, the epoch of the lease is one more, and the compaction announces it to the LogStore before it compacts (ADR-0019), so that a run of the source that lost its lease to it commits nothing after.
- **A mark runs out by itself.** It is set for the time to live of a lease, and renewed with the leases of the compaction, by its heartbeat. A compaction that dies leaves its marks to run out, and no source is kept from its lease beyond that.
- **Only the run that set a mark takes it away, under its epoch.** A mark that ran out is anybody's to replace.
- **The marks are set on the leases of every writer at once, in the order of their keys, and the leases are then taken as they come free**, in whatever order (*decided 2026-12-10*). Where a lease has the mark of another compaction that is alive, the compaction waits for that mark to go before it sets the next: what is waited for is in one order for every compaction, so no two wait for each other. The pause of a source is then from its mark to the commit of the compaction: the wait for the longest run in flight among the writers, and not for their sum, and then the compaction itself, which the consequences say more of.
- **Only the last attempt of a compaction marks a lease** (ADR-0031 §2). A run of a source marks nothing.

### 2. The wait has a bound

`compaction.lease_wait`, in the profile: five minutes unless it says otherwise, which is a judgment and no measurement. It is counted from the first mark. A compaction that does not hold every lease by then takes its marks away, gives up the leases that it took, and ends as a conflict, in 3, for its next trigger, with nothing compacted in that attempt and the run that it waited for named.

### 3. The commit of the last attempt is held to the epoch of every lease that it holds

The lease of the table and those of its writers. A context of commits takes more than one epoch, and the claim of a version takes it only while each is the one in force under its key: the rows of the keys are locked together in the transaction of the claim, in the order of the keys. A compaction that lost the lease of a source, which a run of the source took and announced, is refused at its commit and commits nothing (*decided 2026-12-10*). The entry of the commit says the epoch of the lease of its own run, that of the table, as before.

An attempt with no lease of a writer, and a compaction of Bronze, are held to the epoch of the table alone, as ADR-0031 has it.

### 4. No run of the engine compacts a table after it writes to it

The session of a run has `spark.databricks.delta.autoCompact.enabled` off, as ADR-0031 §3 has it, and so a table that asks to be compacted after a write (`delta.autoOptimize.autoCompact`) is not, by any run (*decided on the fact, 2026-12-10*). A run that writes to such a table says so, once for each table: that the table asks for it, that the engine does not do it, and that the command `compact` is what puts the files of a table together. It says it in its log, as a warning of the run, and on the error output of its command, as a line of `warning:`, once for an invocation however many runs it makes: it is of how the table is configured and asks whoever started the run to do something, as the warning of a lake under `/tmp` does (*decided 2026-12-10*). A session that is not the engine's compacts the table as the table says. Built in P11.8 b (`TableThatAsksToBeCompactedSpec`).

## Alternatives

- **To ask for the lease again and again, with no mark.** Nothing to build in the path of a run. Whether the compaction ever takes the lease is then a matter of timing, against a chain that gives it up for milliseconds.
- **The leases one at a time, each kept while the next is waited for** (ADR-0031 §2 as written). The pause of a source is the sum of the waits, and the first in the order pays for every other.
- **All the leases or none, tried again.** No source is paused while the compaction waits. It may never find them all free at once.
- **A queue on the lease for every run.** It would have runs wait for a lease, which ADR-0006 decided against, for a need that the last attempt of a compaction alone has.
- **No bound on the wait.** One setting less, and a run that hangs would block the sources of every lease that the compaction took.
- **The commit held to the epoch of the table alone.** A compaction changes no row, so one that commits after it lost a lease harms no data. Its last attempt would then be safe from the writers of its table by timing and not by construction, and would leave a commit named by a run that the control plane ended.
- **The setting of the session left unset, and refused in a profile.** The table would decide, as ADR-0031 §3 describes: compacted at almost every run, in the time of its batch, under the lease of its source alone.

## Consequences

- The table of the leases has a mark (migration V13 of the control plane), and `Leases.acquire` one more reason to answer that a lease is busy. It is in the path of every run.
- The claim of a version of the LogStore checks one epoch or several. It is in the path of every commit that names an epoch.
- **The pause of a source has a part that is bounded and a part that is not.** A source whose lease is marked skips its triggers from the mark until the compaction commits, or gives up. First the wait, from the first mark until the compaction holds every lease: the longest run in flight among the writers of the table, and never more than `compaction.lease_wait` (§2). Then the `OPTIMIZE` itself, under the leases, and nothing bounds how long that takes. What it has to write again is the files of what it compacts that are smaller than the size at which Delta leaves a file alone (`spark.databricks.delta.optimize.minFileSize`, 1 GB unless the session says otherwise, by the configuration of Delta 4.4.1, which no test of the engine pins): it grows with the table, and for a table or a partition that was never compacted, or that is smaller than that size, it is all of it. For that long the sources that write what is compacted take nothing into Silver.
- **What keeps that pause short is what is compacted.** A table of Silver that is partitioned by its source is compacted a partition at a time, that of the source that asked: one source is paused, for as long as its partition takes, and not every source for as long as the table takes. The reference of `targets.silver.partition_by` recommends it for a table of several sources (ADR-0031 §2), and for a large table before any other (P11.8 i). And the leases are the exception: a compaction takes them only once it lost `compaction.attempts_without_lease` times with none, which none of the five that were measured that way did (ADR-0031 §2, on one machine), and one that is run often has less to put together each time. Nothing here bounds what the last attempt compacts, nor how long it holds the leases.
- An operator cannot act on the Silver of a source while its lease is marked or held by a compaction (§1): the command is skipped, in 2, and is run again once the compaction is over. One who cannot wait ends the process of the compaction, whose marks and leases then run out within the time to live of a lease.
- The writers of a table are those of the configuration (ADR-0031 §2). One that the configuration does not name is not marked, and may still fail the last attempt, which then ends in 3 and names the run that won.
- A table that asks to be compacted after a write is compacted by `compact` alone, when whoever schedules its sources runs it.
