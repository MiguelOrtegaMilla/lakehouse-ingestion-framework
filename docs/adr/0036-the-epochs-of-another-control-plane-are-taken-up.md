# ADR-0036 — The epochs of another control plane are taken up, never forgotten, and an epoch is of the run that announced it

| | |
|---|---|
| **Status** | Accepted (P12.6, 2026-12-24); built in P12.6 |
| **Supersedes** | [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), the consequence "the epochs are kept by the coordination store, and numbered by the control plane", in what it has an operator do: the epochs of a key are no longer forgotten with the maintenance role. And its As built of P7.2, in what the run that is refused says. And points 2, 4 and 5 of its decision, in what is in force: an epoch is in force for the run that announced it, and for no other that names the same number (§4). The rest of ADR-0019 stands. |
| **Related** | [ADR-0003](0003-control-plane-in-postgresql.md), [ADR-0004](0004-postgresql-coordinated-delta-logstore.md) (the maintenance log, which has rows of a key of epochs from here on), [ADR-0006](0006-source-leases-with-epoch-fencing.md), [ADR-0013](0013-application-security-baseline.md) (the role of maintenance, which deletes no epoch from here on), [ADR-0021](0021-operator-actions-and-backfills.md), [ADR-0033](0033-how-a-compaction-takes-the-leases-of-its-writers.md) |

## Context

The epochs in force are kept by the coordination store, and numbered by the control plane ([ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md)). A control plane that is made anew over a coordination store that is kept, as one that is restored from nothing while the lake and its registry stay, numbers the epochs of its leases from 1, under keys whose epochs in force are later. Every run is refused, which is fail closed, and says so (4).

ADR-0019 had an operator forget the epochs of those keys: `DELETE FROM delta_coordination.writer_epoch`, with the maintenance role. Writing the runbook for it (P12.6) asked what that statement lets back in, and a review of the design with fresh eyes found two writers that it does, neither of which a look at the leases of the control plane sees:

- **A writer of the control plane of before, stopped inside a commit.** It held the epoch 12 of a key. With the row gone, the runs of the new control plane announce 1, 2, 3 and on. When one announces 12, the commit of the writer of before, which names 12, is in turn.
- **A writer of this control plane that took its lease and was stopped before it announced its epoch.** It holds 1. Another run took the lease over, with 2, and was refused for the 12 of before. With the row gone, the first announces 1 into a key with no row, or with a lower one, and is in force.

Both were written as tests against the statement (`EpochAlignmentSpec`, red with the `DELETE`: the commit of the first is taken, and the announcement of the second is in force).

An epoch is a number under a key, and nothing that the store has tells the writer of before from the one whose turn it is. What kept the first out was the row that the statement deletes.

A second review, of the command that §2 builds, and the runbook run for real found that the number alone lets two writers in without any deletion (P12.6, 2026-12-24):

- **The runs of a control plane that nobody aligned count up on their own.** Each run that is refused took its lease at the epoch after the one before. With 3 in force, the third run holds 3: its announcement changed nothing, which the store answered as "in force", and it went on beside the writer of before that holds 3. No operator did anything. Written as a test, it was red: the commit of the writer of before was taken after the run of after had written its batch.
- **A writer of before that took the epoch after the one in force, and had not announced it.** Once the control plane is aligned, its next run takes that same number. Whichever of the two announces first, the other announces the number that is in force, and is in turn.
- **A run whose lease ran out, and is raised under it.** `align-epochs` leaves the row of a lease that ran out with the run that held it. One that holds several leases, as an erasure does, reads the epoch of each from its row when it asks for them again, and so takes the raised number, which is that of the writer of before, for its own.

In all three the application numbered two writers alike, and the store took the number for the writer.

## Decision

### 1. Nothing forgets an epoch: the control plane takes its numbers up from the store

What mends the refusal changes the control plane, and not the store. The epoch of the lease of a key is raised to the epoch that the store has in force under that key, so that the next run that takes the lease takes the epoch after it, and every run after that a later one. Every writer of before then holds an epoch below the one in force, for good:

- the writer stopped inside a commit holds one that is at most the epoch that the lease is raised to, and the first run after takes a later one;
- the writer that had not announced holds one below it, and is told so when it announces.

**An epoch is never lowered** (*decided 2026-12-24*): the lease is left with the greater of the two numbers, and one that is at the epoch in force, or beyond it, is left as it is. Raising a lease further than needed costs nothing; lowering one would be the deletion again.

### 2. It is an operation of `maintain-table`, named for what it does: `align-epochs`

`maintain-table align-epochs (--key <lease key> | --all) --profile <file> --password <reference> --reason <text>` (*decided 2026-12-23*, an operation of `maintain-table` with a reason and its row of the log; *2026-12-24*, that it raises and does not delete, and its name).

- **`--key`** is the key that the error of the refused run names. **`--all`** is every key that the store has an epoch of: after a control plane was made anew, every lease is behind, those of the sources, of the backfills and of the compaction of each table, and a key that is left out is found by the run that it refuses, which may be weeks later.
- **A lease that is held, and has not run out, is left as it is**, as `migrate` applies nothing while a run holds a lease: its holder would lose it at its next renewal for an epoch that it did not take. The command says the run that holds it, aligns the others, and ends in 3. A lease that has run out is raised: whoever held it holds an epoch below the one that the next holder takes, as before.
- **Under the lock of the row of the lease**, as a lease is taken, and not while the schemas are migrated: no run takes the lease between the look and the change.
- **A key that is of no lease of the engine** is said, with a warning, and nothing is done about it.
- **It is recorded as the other operations are**: a row of `delta_coordination.maintenance_log` of the key, with who asked, why, the epoch in force and the number that the lease was at. The row is written before the lease is raised. The log is in the coordination database and the lease in the control plane, which are not one transaction: a failure between the two leaves a row with no change behind it, and asking again raises the lease and writes another. No lease is raised without its row.

It connects to the coordination database as the role of maintenance, as the other operations do, and to the control plane as the profile says, as a run does. It needs no Spark, takes no lease, and is no run.

### 3. The role of maintenance deletes no epoch

Migration V7 of `delta_coordination` takes the `DELETE` on `writer_epoch` away from `ingest_maintenance`, which V4 had granted for the statement of ADR-0019. An epoch in force is deleted by the owner of the schema alone, which no process of the application is. The run that is refused names the command, and the statement no longer.

### 4. An epoch is of the run that announced it

*Decided 2026-12-24.* The store keeps, with the epoch in force under a key, the run that announced it (`writer_epoch.announced_by`), and holds both the announcement and the claim to it:

- **An announcement of a later epoch** puts it in force as the epoch of the run that announces, as before.
- **An announcement of the epoch that is in force** is the same announcement again for the run that made it, and is answered that it is in force: a run whose reply was lost asks again and goes on. For any other run it changes nothing, and is answered whose the epoch is. That run is not in turn: the engine ends it for good (4), with nothing read or written.
- **A claim that names an epoch** takes its version only while that epoch is in force **and** the run of the claim is the one that announced it, for its own epoch and for each one of another key that it holds its commit to (ADR-0033 §3). A claim under the number in force of another run is refused as one out of its turn is, once, and its message says whose the epoch is. A claim that names an epoch names its run.
- **The writer of an epoch changes only with a later epoch**, whoever asks: a trigger of the table refuses any other change of it.
- **An epoch that was announced before V7 says no run, and is of none.** Migrations are applied with every run stopped; the next run of a key takes the epoch after it.

So under one epoch of one key there is one writer, however the application came to number two alike. The three cases of the Context are closed where the version is taken, and not by a rule that each path of the engine has to keep: the run that comes to the number in force is refused as those before it were; of the two that took the same number, the one that announced is in turn and the other is refused; and the run whose lease was raised under it is not the run that announced the raised number.

A version that a claim took is still its own when it asks again, whatever was announced since (ADR-0019, point 7): the claim is told by its temporary path, which no other claim has.

**What it does not do** is make `align-epochs` necessary for safety. A control plane that nobody aligns still comes to the epochs in force by its own refused runs, one number for each, and the run that takes the number after the one in force goes on: every writer of before is then below it. That is safe, and it is neither quick, with an epoch of thousands, nor recorded. `align-epochs` is the way that an operator asks for and the maintenance log keeps.

## Alternatives

- **Forget the epochs, refused while a lease of the key is live** (the first design of P12.6). The live lease is not what the two writers above have: the first is of a control plane that is gone, and the second lost its lease. And the check and the deletion would be two transactions in two databases.
- **Forget the epochs, and wait first** for longer than any writer could be stopped. No bound is known for a process that is stopped, and the operator who waits has nothing to look at.
- **Announce a far epoch from the new control plane** (start its numbers at a million). It moves the collision, and a control plane that is made anew twice meets it again.
- **Qualify the key by the identity of its control plane**, so that the store tells one control plane from another. It is the one alternative that would also catch a control plane of before that still gives leases (see the limit below), and it changes the key of every commit entry, the claim, and the leases of a compaction over several keys. Not built: what it adds is a misuse that the runbook rules out before the command is run.
- **For §4: have `align-epochs` take the lease over**, clearing the run that held it and marking it abandoned, and have a refused run leave its lease at the number that it found. Each closes one of the three cases in the control plane, and the next path that numbers two writers alike is open again. The store is where a version is taken, and one rule there holds for every path (*decided 2026-12-24*).
- **For §4: refuse an announcement of the epoch in force from anybody**, with no run kept. A run whose reply was lost could not tell its own announcement from another's, and would be refused for it.

## Consequences

- **A control plane that is made anew costs one command**, and the lake is written again with every writer of before kept out. The runbook is [`docs/runbooks/align-epochs.md`](../runbooks/align-epochs.md).
- **A key that the new control plane has never used has a row of its lease** once it is aligned, at the epoch of before, with no holder: it is what its first run takes its epoch after.
- **Known limit: a control plane of before that still gives leases.** Two control planes that number the writers of the same keys over one store are one writer to it, and once the second is aligned their epochs interleave. The one of before is gone, or nothing is run against it, before `align-epochs` is asked for: it is the first step of the runbook. Nothing in the store keeps a second control plane out: its runs are refused only until its numbers pass those in force (§4), and from then on each control plane shuts out the runs of the other with every lease that it gives. No two of them write under one epoch, and each run commits whole batches or nothing; but two control planes that plan the batches of one table are not one sequence, and the one that finds batches in its table that it does not remember plans none ([ADR-0005](0005-batch-wal-and-idempotent-writes.md), As built P12.6).
- **Known limit: a writer whose process opened its store before V7 was applied** (found by the review of §4 with fresh eyes, 2026-12-24; *decided 2026-12-24*: it stays a limit, and nothing is built for it). The rule of §4 is in the statements of the store, and a process that opened its store before the migration keeps the statements of before, which are still valid against V7: its claim checks the number alone. What keeps it from happening is the rule that the schemas are migrated with every run stopped ([ADR-0003](0003-control-plane-in-postgresql.md)): every process is stopped before `migrate`, which refuses while a lease is held. What `migrate` cannot see is a process that holds no lease at that moment: one that is stopped with its lease run out, or one between two runs of a command that chains them. After a migration of `control` such a process takes no lease, since each lease is taken on condition of the version of that schema. V7 is of `delta_coordination` alone, and a process reads the version of that schema once, when it opens its store: here it is the operator who has stopped it, and nothing in the engine. And it takes more than that process: its control plane made anew, and the number of its epoch the same as another writer's. A trigger on `commit_entry`, which would refuse an entry whose epoch is not in force as the epoch of its run, was not built: it is code for two versions of the engine at work on one store, which that rule is there in place of. For the migrations to come (*decided 2026-12-24*, for the close of P12): the store reads the version of its schema with each announcement of an epoch, so that such a process is refused at its next run; it does not reach a process of the version before V7.
- **Not tested from end to end: the run whose lease is raised under it, through the erasure that reads the raised number** (`LeasedRun.heard`). The test announces the raised number as that run would; the path that reads it from the row is read, and not run (discovery §20, for the close).
- **The `DELETE` that earlier versions of the documentation gave is not to be run**, by any role. A deployment where it was run has no writer of before to fear once every process of then has ended: an epoch that was forgotten cannot be brought back, and the keys go on from the numbers of the control plane.

## As built (P12.6, 2026-12-24)

- **Migration V7 of `delta_coordination`** (the schema is at version 7): `REVOKE DELETE ON writer_epoch FROM ingest_maintenance`; `maintenance_log` takes the operation `align_epochs`, with `epoch_key` in place of `table_uri`, one or the other by a constraint, and the grant of the new column.
- **`EpochMaintenance`** (`delta-pg-logstore`): the epochs in force, and the record of a key whose writers are numbered from one of them, which is written only of the epoch that the store has in force when it is. `PostgresRegistryMaintenance` implements it.
- **`Leases.raise`** and **`EpochAlignment`** (`engine`): each key in a transaction of its own of the control plane, under `MigrationLock.enter` and the lock of its row, with the record before the change.
- **`MaintainTableCommand.alignEpochs`** (`cli`): each key is said as it is dealt with, so that what was done before a failure is on the output. 0, or 3 if a lease is held; 3 or 4 by the class of a failure, as the other operations.
- **`EpochAnnouncement`**: the run that is refused names the command with its key, and `--all`. The one that is refused for the number in force of another run says whose it is, and that nothing is left to raise: its lease is at that number, and the next run takes the one after.
- **§4.** V7 adds `writer_epoch.announced_by`, the trigger `writer_epoch_keeps_its_writer` and the privilege of the commit path to set the column. `CoordinationStore.announce(epoch, by)` answers an `EpochInForce` (the number, and the run that it is of); `TakeResult.EpochOfAnotherWriter` is what a claim under the number of another run is answered, and `EpochNotInForceException.ofAnotherWriter` what its commit fails with. `WriterEpochs.announce` takes the run, which every caller of the engine has: a run announces the epoch of its own lease, and a compaction or an erasure that of each lease that it took, under its own run, which is the run of its commits.
- **Tests of §4.** `CoordinationStoreContract`, for the store in memory and for PostgreSQL: "an epoch is of the run that announced it", which of several epochs a claim is told of, a claim that names an epoch and no run, and sixteen runs that announce one epoch at once, into a key with no epoch and into one with an earlier epoch whose writer is claiming, of which one is in turn. `PostgresLogStoreWriteSpec`: the commit that is refused, asked once, with whose the epoch is, for its own epoch and for one that it is held to. `CoordinationSchemaSpec`: the trigger, against the commit path and a superuser. `CoordinationSchemaUpgradeSpec` "V7": an epoch of before is of no run, and the next is. `EpochAlignmentSpec`: the three cases of the Context, the first red before §4, and an epoch of before V7, which the first run of a control plane made anew is refused for.
- **Tests.** `EpochAlignmentSpec`: the two writers of the Context, refused (each was red with the `DELETE`); an epoch never lowered; a lease that is held; every key at once, of a source, a backfill and a compaction, with one held and one of no lease; no lease raised without its row. `LeasesSpec` "the epoch of a lease is raised and never lowered". `MaintainTableCommandSpec`: the command that the error names, `--all` with a lease held (3, then 0), a key that the store has no epoch of, a role that may not write the log (4), a control plane that cannot be reached (3). `CoordinationSchemaSpec` and `CoordinationSchemaUpgradeSpec` "V7": the privileges and the constraint, over rows of before. `MainSpec`: the command line. `IngestionServiceSpec` and `CompactionControlPlaneFaultSpec`: the refused run and the refused compaction go on once their lease is raised.
