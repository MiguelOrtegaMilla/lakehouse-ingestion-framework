# ADR-0029 — A batch of Silver keeps the rows that it makes of Bronze while it is written: in the staging of its source from a size, and on the disks of its run below it

| | |
|---|---|
| **Status** | Accepted (P10.12 a2, 2026-12-06) |
| **Amends** | [ADR-0028](0028-the-silver-of-a-source.md) §2: a range that is planned and can no longer be read is given up, unless its batch staged its rows and the log of Bronze still makes the version of its plan, which finishes it with them (§4, §5); and a batch that is run again after Bronze took a column has that column, unless it staged its rows, which it is finished with as they were staged (§4). ADR-0028 §9: a rebuild that is finished with what it staged reads no row of Bronze. [ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md): the range of Silver that a run gives up is one that did not stage its rows (§5). [ADR-0005](0005-batch-wal-and-idempotent-writes.md) §3, step 4: the read of a batch of Silver that a run before staged is what it staged (§4). [ADR-0021](0021-operator-actions-and-backfills.md) §2 and §3: `abandon-batch --layer silver` and `reset-state --layer silver` delete what the staging of the source holds before the transaction that ends them (§7). Each keeps its original text and points here. |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0006](0006-source-leases-with-epoch-fencing.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md), [ADR-0030](0030-a-batch-is-finished-under-the-configuration-it-was-planned-under.md) |

## Context

A batch of Silver makes its rows of Bronze in one pass (`SilverChanges`): the changes of the keys, and the rows that Silver cannot take, set apart. What the run then asks of them is asked of that pass, each time: how many there are, the records of its quarantine, its write, and the keys of the last snapshot of a full load. Spark has no copy of a pass, and makes it again from Bronze for each question: a batch read Bronze four or five times (`SilverReadsOfBronzeSpec`, P10.12 a2.1).

And a batch that a run left planned was made again of Bronze by the run that finished it, as the run of a batch of Bronze reads its source again (ADR-0005 §3). The rows were of the plan, but their making was of the run that finished the batch: of its configuration, and of what it asked of Bronze then. A batch stopped for the rows that it set apart had its quarantine written by one run and its rows made by another.

Keeping the rows of a batch somewhere apart from Bronze answers both, and costs something wherever they are kept. In the lake, a table: some seconds for each batch, its commits and the deletion of its files, whatever its size. On the disks of the run, a copy of Spark's: nothing more than the pass, and lost with the process, or with the executor that had it.

## Decision

### 1. Two ways, which write the same rows

A batch keeps the rows that it makes of Bronze one of two ways, and asks everything of them after its read:

- **Staged**, in a table of the lake (§2), once, and read at the version of that commit. A run that finishes the batch is given those rows, and reads nothing of Bronze (§4).
- **On the disks of its run**, in a copy that Spark holds apart from Bronze (`Dataset.localCheckpoint`, on disk alone, compressed: `spark.rdd.compress` is set by the engine and refused in a profile). It is made once for each attempt at the batch, and a run that finishes the batch makes it again of Bronze.

The two count the same rows, set the same apart and write the same (`SilverLocalBatchSpec`). Which one a batch goes by is what it costs.

A `MERGE` reads what it is given twice, and Delta copies it first, on the local disks of the executors, unless it reads tables of Delta alone (`spark.databricks.delta.merge.materializeSource`, `auto`; `DeltaMergeContractSpec`). A staged range is not copied so. A range on the disks of its run would be: a copy of its copy, a job more for every batch, and its rows once more on those disks, to guard against a loss of Delta's copy that its own copy is as exposed to. Its `MERGE` is told to copy nothing, for itself alone, and its session is given back what it said (`BatchWrite.Merge.fixed`, where every leaf of its rows is such a copy, by steps that are deterministic and with no function of a user; `KeptRows.fixed`). *Measured on one machine, decided by the user (2026-12-08):* some 0.3 s less for a batch of twenty rows, which took three, and the same rows written. A range of a full load is given with its copy the rows that its last snapshot does not have, read of its table and of the keys of the copy (ADR-0028 §8): that is made once where Delta copies it, and at each of the two reads where it does not, which costs more than the copy (`DeltaMergeContractSpec`), so its `MERGE` is left to Delta.

### 2. The staging

- **One table for each source:** `_staging/silver/<source_id>`, a name that no source can have. The LogStore registers a table once, and only an operator removes a registration (ADR-0004 §3.5): a table for each batch would leave a registration for ever, or give the path of a commit the power to remove one.
- **One commit for each batch**, which takes the place of what the table had and gives it the rows and the columns of the batch (`BatchWrite.inPlaceOfAll`), under the transaction of the batch and the epoch of its run, as every table of a batch is written. The commit says the plan that the rows were made of, by its fingerprint. A table that has the batch is not written again; one that has its number under another plan, or that was written after it, is used by no run: a permanent failure, whose way on is to give the batch up.
- **The table keeps nothing that it does not need:** no first and last value of a column in its log, so that no value of a row is there, and no file once its version is gone.
- **It is emptied once the rows are in Silver, and before the batch is committed**, under the lease of the run: a commit that takes every file away and a `VACUUM` with no retention, which says in the log what it deletes before it deletes it, so that a run that lost its lease has that refused. What is emptied is deleted, so the run is asked for its lease first, and only where the log says that there is something to empty. A run that dies after that leaves a batch that its table has, which is committed with nothing read.
- **The `VACUUM` runs in a session of its own.** Delta lists the files of a table in as many tasks as Spark lists those of a source in, ten thousand where nothing says otherwise: a table of one file was emptied in 10,034 tasks. That session lists them in as many as the context runs at a time, and the session of the run is never written to.
- **What a batch that is no longer planned left there is emptied before the next batch is planned**, by what the log says.

### 3. Which way, by the size of the batch, written in its plan

- **A batch stages its rows from `silver.staging.from_rows` rows of Bronze** (a profile; a million where it says nothing; 0 for every batch), and keeps them on the disks of its run below it. A batch whose rows were not counted stages them.
- **The rows are counted when the batch is planned, before one is read**, and the plan says how many (`bronze_rows`) and how the batch keeps them (`keeps`): a range, by what each commit of its versions says of the files that a batch of the source added; a rebuild, by the files that the table has at its version, as Delta skips those of a read, which is the number where each file is of one source and more where a file has the rows of several, never fewer. A count that cannot be made, as for a commit of an operator, leaves the plan with none, and the run says why.
- **A run that finishes a batch keeps its rows as its plan says**, whatever its profile says by then. A plan of before plans said it is staged.
- **The value of the profile is no part of what a run is compared with** (ADR-0030): a batch is made of the same rows either way. It is in the version of a configuration only where it is not the default, so that the configurations of before keep their hash.
- **Why a million.** It is not where the two ways cost a batch the same: on one machine, with a local disk and two cores, the batch that kept its rows on the disks of its run took less at every size, up to three million rows. It is where staging costs a batch less than a fifth more, and making the batch again takes fifteen seconds or more. Seconds for each batch of ranges, the median:

  | Rows of Bronze | On the disks of its run | Staged | More |
  |---|---|---|---|
  | 10 | 2.90 | 8.23 | 184 % |
  | 1,000 | 2.49 | 6.45 | 159 % |
  | 100,000 | 4.36 | 7.66 | 76 % |
  | 300,000 | 7.19 | 11.85 | 65 % |
  | 1,000,000 | 14.42 | 17.17 | 19 % |
  | 3,000,000 | 37.81 | 44.12 | 17 %, within what one run differs from the next |

  What staging buys is a batch that the run which finishes it does not make again, and no copy of its rows on the disks of its run. It does not keep the rows of Bronze off those disks: the one pass of every batch (`SilverChanges`) sends each row of Bronze whole, before any mask, through the shuffle of the window that orders the changes of a key, and Spark writes the files of a shuffle to the local disks of the executors (`spark.local.dir`), whichever way the batch keeps its rows. Up to P10.12 h this section said that a staged batch leaves rows on no disk of an executor (found by the review of P10.12). The value for a deployment is to be measured where it runs.

### 4. What is staged is the batch

A batch that a run staged is finished with those rows by whichever run finishes it, as its plan is the plan whichever run reads it. No row of Bronze is read, not even whether its range can still be read, and the run says which run staged them. A run is held to the configuration of the plan of the batch anyway (ADR-0030), so the rows are of the configuration that finishes them.

**But Bronze is asked one thing first: whether its log still makes the version of the plan.** The write of a batch asks the table of Bronze at that version for the keys of the source, what Silver is partitioned by, and the snapshots of a full load, whether it staged its rows or not. Delta cleans the log of a table up after `delta.logRetentionDuration`, thirty days by default, and a batch may stay planned for longer (ADR-0028 §2): a batch whose version the log no longer makes is given up, as a fact of its source (ADR-0018), a range or a rebuild, staged or on the disks of its run, with nothing of it written; what it staged is emptied before the next batch is planned, and the next plan reads the table whole. Until P10.12 the batch ended in 70 at every run, and a rebuild that kept its rows on the disks of its run did too: found by the review of P10.12, and reproduced (`SilverStagedBatchSpec`, `SilverRangesSpec`). That the staging say what the write asks of Bronze, so that a staged batch asks nothing of it, is pending (discovery §20).

*As built (P11.1, 2026-12-08):* the same holds of a version that Delta no longer reads for what the table keeps of the files of a version: one older than `delta.deletedFileRetentionDuration`, seven days unless the table says otherwise, which is not the last of the table, is refused as change data and as the table at it, whether a `VACUUM` took the files or not. The batch is given up before it is read, staged or not, a range or a rebuild; and where Delta refuses it first, as the write asks the table at that version, it is a conflict of the run, whose next attempt gives the batch up (`BronzeAsSource`, `BronzeRanges.keepsFilesOf`; `SilverRangesSpec`, `SilverStagedBatchSpec`).

So **a batch that is run again after Bronze took a column does not take it, where it staged its rows**: they are as they were staged. The next batch takes it. A batch that keeps its rows on the disks of its run makes them again of Bronze, and takes it, as ADR-0028 §2 has it.

### 5. A range that can no longer be read

The two ways differ here, and are kept apart:

- **A batch that keeps its rows on the disks of its run gives its range up**, with nothing of it written, as ADR-0028 §2 and ADR-0018 have it, and the next plan is a rebuild.
- **A batch that staged its rows is finished with them**, where the log of Bronze still makes the version of its plan (§4). They are the rows of the fixed versions of its plan, and Silver is as it would have been with the range readable. The next plan sees that the range after it cannot be read, and is the rebuild: it comes a batch later. One whose version the log no longer makes is given up, as the other way gives it up.

A batch that was to stage its rows and did not get to is given up, as one that keeps them on the disks of its run.

### 6. Letting go, as the plan says

Once the rows are in Silver, a batch that staged them has its staging emptied (§2). One that kept them on the disks of its run has the copy of its run let go there and then: Spark lets go of such a copy only when nothing refers to it and the driver happens to collect it, which a command that goes on to the next batch does not wait for. The copy of an attempt that a run makes again is let go as the next is made. A copy that is no longer there, as when the executor that had it is gone, fails the batch with a failure that passes (ADR-0022): the batch stays planned, and its rows are made again of Bronze.

### 7. What an operator does to a staging

- **`abandon-batch --layer silver` sweeps the staging first, and gives the batch up after**, under the lease of the action, which is asked for it before anything is deleted: what the batch staged, whatever its plan says. The other way round, an action that stops between the two would leave the rows of a batch that is no longer planned in the lake, not masked, with nothing that says so until a run of the source comes, and the source whose batch is given up is often the one that is not run again soon. An action that stops between the two leaves the batch planned with nothing staged: no run finishes it, the run says so with the way on, and the action, asked again, gives it up. A batch that its table has is refused, as before, with nothing deleted.
- **`reset-state --layer silver` sweeps it before it resets the state**, so that a source that is reset and not run again keeps nothing there.
- **A sweep deletes all that is there, whatever the log says:** a table that is there is emptied and vacuumed, always, which deletes the files that a write left with no commit, as a process killed before its commit leaves them. A directory with no table, where the first write to it stopped before its commit, has its files deleted but for its log and what is hidden, which no log holds to the epoch of the action; so only those written more than a lease before are deleted, as a `VACUUM` keeps what is younger than its retention, and the files of a run that took the lease over while the action was stopped are kept.
- **An action that fails after it deleted says what it deleted, whatever it fails for**: its lease lost, a refusal of the control plane, or an answer that never came. Where the transaction that ends it was not committed, it says that the batch was not given up or the state not reset, and the command that asks it again, in place of saying that nothing was changed; where it cannot learn whether it was, that it deleted before that transaction. Up to P10.12 the action said so only where it lost its lease (found by the review of P10.12; `SilverStagedBatchSpec`).
- **A run does not sweep.** It empties what the log says, before it plans and once its rows are written: a `VACUUM` that looks for what no commit holds costs a batch some three seconds, whatever it finds (*decided by the user*).

## Alternatives

- **Staging every batch.** One way, and no copy on a disk of an executor. But some seconds for each batch, whatever its size, which a batch of a few rows is made again sooner than, and which batches every few seconds could not pay: streaming is a possible extension (discovery §12.4).
- **The disks of the run for every batch.** The cheapest at every size measured. But a large batch, a rebuild or a range after a pause, is made again whole by the run after one that died, and a copy is lost with the executor that had it, which a cluster loses more often than a machine.
- **Staged rows used again only where the configuration and the version of the application are those that staged them, and made again otherwise.** More flexible, but the quarantine of the first attempt, which is written, and the rows of the second may then be of two configurations. ADR-0030 holds every batch to the configuration of its plan, so the case does not arise.
- **A table for each batch.** A registration of the LogStore for ever for each, or the power to remove one in the path of a commit (§2).
- **Give the batch up, and empty the staging after.** An action that stops between the two leaves rows not masked in the lake with nothing that says so (§7).
- **Sweep with a `VACUUM` before every plan.** Some three seconds for every batch, for files that only a process killed inside a commit leaves (§7).
- **Spark's cache (`persist`, in memory and on disk).** It drops what it holds when memory runs short, and the pass is made again without a word; a copy on disk alone is made once.

## Consequences

- **Bronze is read once by a batch, and not at all by the run that finishes a batch that staged its rows** (`SilverReadsOfBronzeSpec`).
- **Temporary space, for a batch that stages its rows** (measured locally): about the Parquet of the source in Silver, in the lake, while the batch is planned; and, on the local disks of the executors, the shuffle of its ordering, which every batch has whichever way it goes and which holds each row of Bronze whole: about 150 bytes for each row, of the narrow rows that were measured.
- **Limits, written:**
  - The value of `from_rows` was measured on one machine, with a local disk, two cores, narrow rows and few batches; on object storage commits and `VACUUM` cost more, and losing an executor is more common. It is to be measured there.
  - A batch that keeps its rows on the disks of its run is made again by a run of another version of the application, if one finishes it: nothing holds that. The rule of operation is that an engine is not upgraded with batches planned.
  - The count of a rebuild is an upper bound in a table of several sources with more columns than Delta keeps statistics of: such a batch may stage rows that it need not. Planning a rebuild asks one query more of the files of the table.
  - A copy on the disks of a run is lost with them, and the batch is then made again whole.
  - A staged range that can no longer be read is finished, and the rebuild comes a batch later (§5); a batch that staged its rows does not take a column that Bronze took between its attempts (§4).
  - The quarantine of a batch that was given up is marked as such in the control plane and not in its table: whoever reads the table by hand joins it with the batches.
  - What a run killed inside the commit of a staging left with no commit stays until the next sweep of an operator, or until the `VACUUM` of the next batch that stages its rows (§7). The protection of personal data is to delete the directory of the staging of a source too (P12).
  - The files of a staging with no table are deleted by the file system, held to the lease alone, and only those older than a lease (§7).
  - That a batch committed its staging before the rows of its table is not checked as an order between the two tables: the registry of the LogStore keeps no number that grows with each commit, and the times of commits are of clocks. The ledger checks that a batch went the way that its plan says, staged or not (P10.12 a2.7a).
  - A small batch of Silver takes some two and a half seconds whichever way it goes: that floor is not the staging's.
  - **The rows of Bronze, not masked, are on the local disks of the executors** in the files of the shuffle of every batch (§3), compressed and not encrypted, until Spark cleans the shuffle up or the application ends, whichever way the batch keeps its rows: `from_rows` does not keep them off those disks. What is kept of them in the staging, and in a copy on the disks of a run, is masked but for the rows that a batch sets apart. The procedure of P12 for personal data is to name those directories, and `spark.io.encryption.enabled`, which encrypts what Spark writes there.
  - **The threshold is in rows of Bronze, and not in bytes**: a batch of few rows that are very wide keeps them on the disks of its run, with no bound of size. A threshold in bytes too is pending (discovery §20).
  - **The age of a file is told by two clocks** (§7): a sweep compares the clock of the driver with the time at which the storage says that a file was changed, and the `VACUUM` with no retention of a run does the same with its own. With the driver behind the storage, files look younger than they are and are kept: the `VACUUM` of a run then has its log say that it ended with the files there, and they stay until the `VACUUM` of the next batch that stages its rows. With it ahead by more than a lease, a sweep could delete the files that a run which took the lease over, while the action was stopped, had just written: it needs both at once. A local disk has one clock; it is a limit of object storage, to be measured with `from_rows` (E3).

## As built (P10.12 a2, 2026-12-06)

What it is built on was pinned first with no code of the engine (`DeltaStagingContractSpec`, `PostgresLogStoreVacuumSpec`, `SilverReadsOfBronzeSpec`). The staging is `SilverStaging`, the way of a batch `SilverPlan.Keeps`, the copy on the disks of a run `KeptRows`, and the sweep of an operator `SilverStaging.swept`, from `OperatorActions`. The tests: `SilverStagingSpec`, `SilverStagedBatchSpec`, `SilverLocalBatchSpec`, `KeptRowsSpec`, `SilverPlannedBatchSpec` (each case in both ways), the ledger of the staging (`IngestionLedger`, four rules), the matrix of faults of a run whose batches stage their rows (`SilverStagedFaultMatrixSpec`, 29 cells), and the staging killed with -9 in processes (`KilledSilverRunSpec`, six cells, a job of their own of the workflow *Kill at every point*). The discovery (§17, *As built, P10.12 a2*) has each step.
