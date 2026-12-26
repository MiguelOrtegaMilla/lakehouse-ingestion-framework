# ADR-0034 — The vacuum of the tables of the engine

| | |
|---|---|
| **Status** | Accepted (P12.3, 2026-12-18, with its plan); built in P12.3 (2026-12-18 to 2026-12-22): the facts of Delta in a, the control plane in b, the engine and its guard, §4, in c, the command, the dry run, §8, and the views in d, and its concurrency and its faults in e. What §4 says of a lease that ran out, of a run that counts by its batch and of how a run that keeps a vacuum back is ended was decided on 2026-12-22, with what c to e had built in hand, and the last two were built that day |
| **Amends** | [ADR-0031](0031-a-compaction-beside-ingestion.md) §5: the `VACUUM` of Bronze and of Silver is a command of the engine; §1: the lease of the compaction of a table is that of its vacuum too; and what its context and §4 say of a `VACUUM` by the retention of the table, that it deletes no file of a write that has not committed, which holds of a write that takes less than that retention and of no other (§4 here). [ADR-0021](0021-operator-actions-and-backfills.md): a vacuum is a run of a kind of its own, and no action of an operator. Each keeps its text and points here. |
| **Amended by** | [ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) (P12.4, 2026-12-22): a vacuum looks at the log of its table too, once its `VACUUM` is whole: it writes a checkpoint, which is when Delta cleans a log, and collects the temporary files of the LogStore that nothing needs, and says both in the row of its run (§5 there; a fourth point of a vacuum, after its log); §4, its guard counts neither an expiry of a quarantine nor an erasure, which hold the lease of the table as it does; and what Consequences left to P12.4 is built there. The text below is as it was accepted. |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0005](0005-batch-wal-and-idempotent-writes.md), [ADR-0006](0006-source-leases-with-epoch-fencing.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md), [ADR-0028](0028-the-silver-of-a-source.md), [ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md), [ADR-0033](0033-how-a-compaction-takes-the-leases-of-its-writers.md), discovery §14.1, §17 (P12.3), §20 |

## Context

A compaction writes the rows of a table again in fewer files and leaves the files that it took away where they are, and so does every `MERGE` of Silver with the files that it writes again. ADR-0031 §5 left what deletes them to P12, and to an operator until then. Two things need it: the space, which a table that is compacted often gives back to nobody, and the erasure of a person (P12.4), which reaches the disk only when the file that had the row is deleted.

**What a `VACUUM` of Delta 4.4.1 is** was pinned before any code of the engine (P12.3 a, `DeltaVacuumContractSpec`; a commit refused by its epoch, `PostgresLogStoreVacuumSpec`):

- **It is whole unless it is told otherwise.** A `VACUUM` lists the directory of the table and deletes what no commit names. One that is `LITE`, by its statement or by `spark.databricks.delta.vacuum.lite.enabled`, reads what to delete from the log alone and leaves the files that no commit ever named: those of a write that died. No commit says which of the two it was.
- **It makes two commits, always**, with nothing to delete too: one before it deletes, with how many files it is to delete and their bytes, and one after, with how many it deleted, the directories that it went through and whether it completed. Neither says the moment from which it deleted.
- **It goes by the time that the table keeps its files for**, `delta.deletedFileRetentionDuration`, a week where the table says nothing. A time given to the statement is ignored, with a warning, be it shorter or longer; zero is heard, and refused by Delta's check unless the table says zero. The check compares with what the table says, and not with a week: a table that says an hour is vacuumed by the hour with the check on.
- **A dry run is a statement of SQL alone**, which gives a row for each path that it would delete, with no bound, makes no commit, writes nothing and deletes nothing. A path of a partitioned table has the values of its partition columns.
- **The age of a file that no commit names is what the storage says of it**, against the clock of the process that vacuums. The file of a write that is held at its commit is kept while it is younger than the table keeps a file for, and deleted once it is older; the write commits all the same, and the table then names a file that is not there.
- **A `VACUUM` that dies after it deleted leaves the commit of its start and none of its end**, and the next one makes its own two and ends nothing of the first. One whose delete is stopped, its job cancelled, makes the commit of its end all the same, which says that it failed (P12.3 e).
- **A `VACUUM` that the storage does not let delete a file neither fails nor warns**: the commit of its end says that it completed, with fewer files deleted than the commit of its start said.
- **Its commits fail no write, and no write fails them.** With `spark.databricks.delta.vacuum.logging.enabled`, on by default, it says in the log what it is about to delete before it deletes it, so a run whose epoch is no longer in force has that commit refused by the LogStore, and deletes nothing.
- **Delta prints** how many files and directories it deleted on the output of the process.

**What a vacuum of Bronze does to Silver, which reads Bronze by ranges of versions**, was asked before the plan was accepted, and the answer is that nothing has to wait for the cursor of Silver:

1. A `VACUUM` deletes no file of the table as it is. Bronze is appended to, so what Silver has not read is in the table still, but for what a compaction wrote again.
2. What was written again is deleted once it was taken away longer ago than the table keeps a file for, and the version that added it is older than that.
3. Delta refuses to read a version that is not the last and is older than that time, whether a `VACUUM` ran or not (P11.1), and the engine then reads Bronze whole, as it is (`beyond_retention`, ADR-0028).

So a Silver that falls behind by more than the retention of its Bronze pays a rebuild and loses no row, with a vacuum or without one.

**A batch that a run left halfway** needs no file that a vacuum deletes. A batch of Bronze is finished by asking the table for its transaction and reading the source again: the files of the write that died are of no commit. A batch of Silver that was planned and not written reads its range again, and is given up before it reads if the range has grown too old; one that was written is rolled forward by the log of Silver; and one in the staging is in a table that this command does not touch (ADR-0029). A file of Bronze that a vacuum deletes between the plan of a batch of Silver and its read fails the read as a conflict, once, and the attempt after gives the batch up, with a rebuild after it.

**What is left is one hole: a write that takes longer than its table keeps a file for.** Its file is older than what a `VACUUM` deletes before any commit names it. With a week no write does. A table whose owner says an hour is another matter, and the erasure of a person is a reason to say less than a week.

## Decision

### 1. A vacuum is a command of the engine, of one table, and a run of a kind of its own

`vacuum --source <id> --layer bronze|silver [--quarantine]` vacuums the table of a source in a layer, or its quarantine there: **one table for each invocation** (*decided 2026-12-18*), as `compact`. Whoever schedules the sources goes through them; there is no `--all`.

- **Every table that the engine writes for a source is one that it vacuums**: Bronze, Silver, and the quarantine of each layer. The staging of Silver is not: the batch that fills it empties it (ADR-0029), and what a batch that died left there is of P12.4.
- Its run is of the kind `vacuum`: no batch, no state, and no action of an operator, so it says neither who asked for it nor why. It reads no source, needs neither a connector nor the landing zone, and vacuums the table of a source that is disabled.
- A table that is not there yet ends well, with nothing done. `--layer silver` for a source with no table of Silver is refused before anything is opened, in 4.

### 2. By the time that the table keeps its files for, and by no other

The engine gives its `VACUUM` no time, and Delta would ignore one. What a table keeps a file for is the table's, `delta.deletedFileRetentionDuration`, and whoever owns the table says it; the profile has no setting for it, and the configuration of a source has none either. Whether the erasure of a person needs one is decided with it (P12.4; *decided 2026-12-22*).

Three settings of the session make a `VACUUM` one of the engine, and a profile that sets any of them is refused:

- `spark.databricks.delta.vacuum.lite.enabled`, off: whole, so that the files of a write that died are deleted too (reserved in P12.3 c).
- `spark.databricks.delta.vacuum.logging.enabled`, on: what it is about to delete is in the log first, where a commit of a run that lost its lease is refused (reserved with the staging of Silver, ADR-0029).
- `spark.databricks.delta.retentionDurationCheck.enabled`, on (ADR-0031 §4).

The `VACUUM` runs in a session of its own, made of that of its run, where the three are said again and where the directory of the table is listed in as many tasks as the context runs at a time. What Delta prints of it is not printed: the run says what it did.

### 3. Under the lease of the compaction of its table, and under no lease of a source

A vacuum takes the lease that a compaction of its table takes, `compaction:<table>` (ADR-0031 §1), and its key keeps that name. So **a vacuum and a compaction of a table run one at a time, and so do two vacuums of it**, whichever of its sources asked for them: the second is skipped, in 2, and is told the run that holds the lease and whether it is a vacuum or a compaction, by either command.

- **That is what keeps the files of a compaction in flight from a vacuum.** An `OPTIMIZE` writes files that no commit names until its own, and it is no run of a source that §4 looks for.
- **It takes the lease of no source, and marks none.** Its commits fail no write, so it pauses nothing: the runs of the sources of the table go on, and no action of an operator is skipped for it.
- **Its epoch is announced to the LogStore before its `VACUUM`**, and both its commits name it (ADR-0019). A vacuum that lost its lease to another has the commit of its start refused, which comes before its delete: it deletes nothing. Its jobs are those of its run, and are stopped the moment it finds its lease lost.

### 4. It deletes nothing while a write of the table may have a file older than the table keeps

**The rule** (*decided 2026-12-18*). Before it deletes anything, a vacuum asks the control plane for the runs in flight that write its table. While one of them started before the moment from which the table keeps its files, the horizon, and a margin, the vacuum deletes nothing: it makes no commit, ends as a run that failed for a reason that passes, in 3, and names that run, in what it says and in its row (`kept_for_run`). A run writes a file only after it started, so the file of one that started after the horizon is younger than it. With the week of a table that says nothing, the rule stops no vacuum but under a run that has been in flight for a week.

**Which runs count.** Those that the control plane has as running and that hold a lease, in the layer of the table, of whatever sequence and kind but a compaction and a vacuum, which the lease of §3 keeps apart. And of those:

- **the runs of the sources that the configuration gives the table to**, as the vacuum reads it; and
- **any run that holds the lease of a sequence whose batch in course was planned for the table**, whatever the configuration says of its source now (*decided and built 2026-12-22*). A run goes by the configuration that it started with, which may have given the table to a source that has another table now, or that is no longer there. The plan of a batch says where the batch writes, as the run that planned it had it (`ingestion_batch.target_table`, V4 of the control plane), and it is written down before anything of the batch is written (ADR-0005): no run has a file in a table with no batch planned for it. The run that finishes a batch that another planned is found by the same batch.
- **The quarantine of a source** is the table of no batch. Its place is made of the id of its source and of its layer, whatever the configuration says, and the runs of that source write it and no other: those are looked for.

**A run whose lease ran out counts for as long as it is running** (*decided 2026-12-22*; as first decided, only a lease in force did). A lease that ran out says that a run may be taken over, and not that it is gone: until another run takes it, no later epoch is announced, and a process that was stopped for as long as that and goes on commits what it wrote (ADR-0019). So a run that died, of a source that nobody runs again, keeps the vacuums of its table back once it is older than the table keeps a file for, and until it is ended.

**So a vacuum that is kept back says how that run is ended**, where it has died (*decided 2026-12-22*): by a run of its sequence, which takes the lease over, ends it and finishes its batch, or by giving its batch up, each with its command, but for where the profile and the sources are. Where the command is `run`, it says as well that a source which is disabled is enabled first (*from P12.8*): `run` does nothing for one, and a vacuum is an operator's, which goes on for it.

```text
error: the run 01a2…9d deleted nothing in bronze/sales/returns, at file:/…/lake/bronze/sales/returns: the run 01a2…4b of sales.returns (regular) writes the table, and started at 2026-12-22T09:12:44.103Z, which is not after the moment from which the table keeps its files, 2026-12-22T09:20:07.512Z (it keeps them for 1h), by more than vacuum.guard_margin, 5m. A file of its write that no commit names yet may be older than the table keeps one for, and a VACUUM would delete it. Its lease, of sales.returns/bronze, ran out, and no run has taken it over: it may have died. It is ended by a run of its sequence (run --source sales.returns), which takes the lease over, ends it and finishes its batch 12, or by giving that batch up (abandon-batch --source sales.returns --batch 12 --reason <text>). Where sales.returns is disabled (enabled: false), it is enabled first: a run of it does nothing while it is. A vacuum that is asked for once that run has ended deletes what there is to delete
```

A run that holds its lease still is said so, with what ends it should it have died; and one that counts by its batch alone, that the configuration does not give the table to its source now.

**Three clocks, and a margin.** When a run started is by the clock of the control plane, and so is the horizon that a vacuum records. The `VACUUM` deletes by the clock of its process and by the time that the storage gives each file, and it reads its clock after the control plane was asked. So:

- **The margin is added to the horizon**: a run counts if it started before the horizon and `vacuum.guard_margin`, five minutes unless the profile says, between a second and a day. It is what the three clocks, and that delay, are taken to differ by: a judgment, and no measurement.
- **A table that keeps its files for less than the margin is vacuumed by no run**: the vacuum ends in 4 and says so. A run that starts after the vacuum looked is safe from it only by the time that the table keeps a file for, which would be within what the clocks may differ by.
- **A `VACUUM` that would start more than half the margin after the look is not started**: the vacuum fails for a reason that passes, with nothing deleted, and looks again at its next attempt.

**What is left open, and known** (*decided 2026-12-22: not built*). A process that is stopped inside Delta, between the start of its `VACUUM` and the moment at which Delta reads its clock, for longer than half the margin, goes by a later horizon than the one that it looked with. Closing it is giving Delta the clock of the vacuum, which its `VACUUM` takes of a class that Spark keeps to its own packages (`org.apache.spark.util.Clock`): code of the engine in a package of Spark, for a pause of minutes at one point of one command, on a table that keeps its files for little more than the margin.

### 5. What a vacuum did is what its two commits say

A vacuum records, in the row of its run: for how long the table kept a file when it looked, the horizon, the version from which it looked at the table (`vacuum_from_version`, written once, before its `VACUUM`), and of its two commits their versions, the files and the bytes that it was to delete, the files that it deleted and the directories that it went through. They are read from the log of the table, by the run that the commits name (`DeltaTableTransactions.vacuumBy`), and not counted by the engine. It records the versions that its commits lost to other writers and took again, as a compaction does (`commit_contention`).

How it ends is by those commits:

- **Well**, where the commit of its end says that it completed and deleted what the commit of its start said. With nothing to delete, its two commits say zero.
- **As failed for a reason that passes**, where it deleted fewer files than it was to: the storage did not let it, and Delta says nothing else of it. A vacuum that is asked for again deletes what is left. And so where its commits do not say that it completed. *As built in P12.6 ([below](#as-built-p126-2026-12-24-a-directory-that-delta-counts-and-cannot-delete)):* the two counts are of directories too, and a vacuum looks at what is there before it takes a count for a file left behind.
- **As failed for good**, where its `VACUUM` went by a shorter time than the one that the vacuum looked with: the table was changed between the two, from outside the engine. What it deleted is deleted, and a run that wrote the table meanwhile is to be looked at.

### 6. What a vacuum that did not end well had done is said by the next vacuum of its table

A vacuum that died, or that failed without learning of its commits, says none in its row, and the row of a run that ended is not changed (D-030). The next vacuum of the table, with its lease and its epoch announced, asks the control plane for the vacuums of the table that looked at it and said no end, and reads the log of the table for each from the version that it looked from. What it finds goes in a row of its own (`control.vacuum_found`), with who looked and when, as for a compaction (ADR-0033 §6):

- the commit of its start alone: it was to delete so many files, and how many it deleted is not known;
- the commits of its start and of its end, where its answer was lost; or of an end that says that it failed, which Delta makes for a `VACUUM` whose delete was stopped, and the LogStore takes while no other run has taken the lease;
- none: it deleted nothing; or none in a log that no longer keeps every commit since then, which is not known, and stays so.

Whatever one that died deleted was to be deleted, and the vacuum that finds it deletes what is left. The view `vacuums` puts the two rows together, and says of each vacuum whether it deleted: `yes`, `no` or `unknown`.

### 7. A signal lets a vacuum end

A `SIGTERM` or a `SIGINT` that comes before the vacuum starts ends the command in 128 + n, with no run. One that comes after lets it go on to its end, as a batch in course is finished (*decided 2026-12-18*): a `VACUUM` that is stopped halfway has deleted some of what it was to delete, and says less of it. A second signal cuts it short, and it is then a vacuum that died (§6).

### 8. A dry run is no run

`vacuum --dry-run` says what a vacuum of the table would delete now, with Delta's `DRY RUN`, and deletes nothing (*decided 2026-12-18*; that it is no run, 2026-12-22). It takes no lease, writes no row in the control plane and makes no commit in the table, so nothing says afterwards that it was asked but the log of its process; and it may be asked beside a compaction or a vacuum of the table.

- **The paths go to the standard output, a line each, and nowhere else.** A path of a partitioned table has values of its source, and no value of a source is in the log at INFO: the log has how many paths there were. What is said of them goes to the error output, as `quarantine --records` does.
- **It asks the guard too, and reads only.** It warns where a run in flight would keep a vacuum from deleting, with how that run is ended, and where the table keeps its files for less than the margin.
- It ends in 0, or by the class of what failed it: 3, 4 or 70.

A vacuum that runs later goes by a later moment, and finds those files and any that have grown old since.

### 9. Its codes

0, the table was vacuumed, had nothing to delete, or is not there yet; 2, a compaction or another vacuum of the table holds its lease; 3, a database did not answer, the lease was lost, a run in flight kept it from deleting (§4), or the storage did not let it delete all; 4, what running again does not mend, a table that keeps its files for less than the margin among it; 64, 70 and 128 + n as every command. It never ends in 5 (discovery §14.1).

## Alternatives

- **A vacuum that waits for the cursor of the Silver that is furthest behind.** No rebuild for a vacuum. A Silver that is stopped would keep the files of its Bronze for ever, and with them what the erasure of a person is to delete; and Delta refuses the old range with no vacuum at all (context).
- **`--all`, or every table of the lake in one invocation.** One line in a schedule. A table that fails would be told from the others by reading its output, where a code for an invocation says it; and the orchestrator has the list of the sources already.
- **A time of the engine, in the profile or in the command.** Delta ignores any but zero, and zero is what the check is there to refuse.
- **`LITE`.** It lists nothing, and is faster on a large table. It leaves the files that no commit ever named, which are what a run that died leaves and what an erasure must not leave.
- **A lease of its own, apart from that of the compaction.** A vacuum and a compaction could run together. A compaction in flight has files that no commit names, and would need the guard to look for it, by its own clock, where one lease keeps them apart with nothing to build.
- **The leases of the writers of the table, as the last attempt of a compaction takes them.** No guard: no run would be in flight. Every vacuum would pause every source of its table, for a danger that a table with a week of retention does not have.
- **The guard by the leases in force alone** (as decided on 2026-12-18). A run that died would stop keeping vacuums back once its lease ran out, with nothing for an operator to do. A process that was stopped and comes back commits, where nothing took its lease, with a file that a vacuum deleted meanwhile: the rule would hold by timing.
- **The margin taken from the horizon.** It reads as the careful side and is the other: it would count fewer runs.
- **The runs of the sources of the configuration alone** (as built in P12.3 c). Nothing to ask of the batches. A run of a source that the configuration no longer gives the table to would not be seen (closed on 2026-12-22, for a join more in the question).
- **The runs with a batch planned for the table alone.** It is the exact rule: a file is written after its plan. A batch planned before V4 of the control plane says no table, and a run of a source of the table is counted before it plans, too, which costs a vacuum a wait and no file. The two together.
- **The clock of the vacuum given to Delta.** It would close what §4 leaves open. Code of the engine in a package of Spark, to be kept with each version of it.
- **A dry run as an audited run of the kind `vacuum`, marked as one that deleted nothing.** Who asked what would be in the control plane. A lease, an epoch and a row for a read, a mark that every view would have to leave out, and a dry run that is skipped beside a compaction.
- **A vacuum that stops at a signal.** The orchestrator would have its slot back sooner. What it deleted would be known by a commit of its start alone.
- **What a vacuum that died had done, written in its own row.** The row of a run that ended would change (D-030; ADR-0033, alternatives).

## Consequences

- The control plane has the kind `vacuum`, what a vacuum did and the table of what was found of one that did not end well (V15 of `control`), and `observability` the view `vacuums` and what `runs` and `runs_in_flight` say of one (V7). Both are applied with every run stopped, as every migration.
- The profile has one setting more, `vacuum.guard_margin`, and one setting of Spark more that it may not say.
- **A table that keeps its files for less than `vacuum.guard_margin` is never vacuumed**: whoever shortens the one shortens the other, or the table keeps what it has.
- **A run that died and is not taken over keeps the vacuums of its table back**, from the moment at which it is older than the table keeps a file for less the margin: a week later for a table that says nothing, and within the hour for one that says an hour. Each vacuum ends in 3 and says how to end it. For a source that the configuration no longer has, its commands need it back.
- A vacuum makes two commits in its table each time, with nothing to delete too: two versions of a log that Delta cleans at its checkpoints.
- **A reader from outside the engine that has been reading a version for longer than the table keeps a file for** fails on a file that is gone, as with any `VACUUM` by the retention of a table. The engine's own read of old versions is that of Silver, which is rebuilt.
- What is left open of §4 is a pause of the process inside Delta before it reads its clock, of more than half the margin.
> **Amended by [ADR-0035](0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)** (P12.4, 2026-12-22): of the line below, the log of a table is this command's too. A vacuum that deleted all that it was to writes a checkpoint of its table, so that Delta takes out the commits that the table keeps no longer, and collects the temporary files that the LogStore keeps of each commit. The rest is of `erase` and of `expire-quarantine`.

- **Not of this command**: the staging of Silver and what a batch that died left there, the records of a quarantine that have grown old, and what a `VACUUM` does with the files of change data of a `DELETE`, all of the erasure of a person (P12.4); the log of a table, which Delta cleans; and when a vacuum is run, which is whoever schedules the sources'.

**Tests.** `DeltaVacuumContractSpec` and `PostgresLogStoreVacuumSpec` pin what Delta and the LogStore do. `VacuumGuardSpec` asks the guard of a real PostgreSQL, and `VacuumSpec` holds what a vacuum does with its answer, what it records and what it finds of one before it. `VacuumCommandSpec` runs the command, its dry run and its codes, and `VacuumViewsSpec` the views. `VacuumBesideRunsSpec` has a vacuum of Bronze under the read of a batch of Silver, a run held at its commit with its file written, and runs under each commit of a vacuum; `VacuumBesideAProcessSpec`, a vacuum and a run in two processes, with the ledger. `VacuumFaultMatrixSpec` and `KilledVacuumSpec` kill it at each of its points and inside each of its commits, and `VacuumControlPlaneFaultSpec` cuts it off from its control plane.

## As built (P12.6, 2026-12-24): a directory that Delta counts and cannot delete

Found by running the runbook of an erasure for real: the vacuum of Bronze that came after an `erase` ended in 3, every time, with "1 file that the storage did not let it delete", and with no file left behind.

**The fact of Delta** (`DeltaVacuumContractSpec`). What the commit of the start of a `VACUUM` counts, `numFilesToDelete`, is of files and of directories. A directory is counted where no file that the table keeps is in it and no file in it is old enough to delete: that of the change data of a `DELETE` or a `MERGE` (`_change_data`), whose files no version of the table has and which nothing but their age keeps; and that of a partition whose first file a write that has not committed, or that died, wrote. Delta does not delete a directory that holds a file, so the commit of the end says one fewer: the two counts differ as they do where the storage denies a delete. Once the files are old enough, a `VACUUM` deletes them and does not count the directory; the `VACUUM` after that one finds it with nothing in it, and deletes it.

**What §5 took for a file left behind was that directory.** A table of Bronze that a Silver reads has change data, and the erasure of a person writes the rows that it took out there. For as long as the table kept those files, a week, each vacuum of it failed, and did not come to the checkpoint nor to the temporary files of the LogStore, which is what the erasure needs of it (ADR-0035 §5). No test had vacuumed a table within that time: the tables of the tests keep a file for seconds, and each test waited until Delta would delete what the erasure left.

**The decision.** Where the two counts differ, the vacuum asks Delta what a `VACUUM` of the table would delete now, which deletes nothing and names each path (§8), and looks at each:

- **a file** is one left behind: old enough, of no version that the table keeps, and there. The run fails for a reason that passes, as before, and now names the files.
- **a directory that holds something** is one of those that Delta counts and cannot delete. It is no failure: the run ends well, does its work on the log, and says the directory in its message.
- **a directory that holds nothing** is one that this `VACUUM` emptied, which the next deletes, or one that the storage did not let it delete. The count tells them apart: where the `VACUUM` left more undeleted than there are directories that hold something, the run fails, and names the empty ones.

The look costs a listing of the table, and is made only where the counts differ. It is made a moment after the `VACUUM`, by a later time: a file that became old enough between the two is taken for one left behind, which it is, and a vacuum asked for again deletes it.

**As built (P12.8, decided 2026-12-25): the vacuum says how many, and names none.** The messages above named the paths that were left, the first five: in what the run says, in its row (`error_message`) and in its log at INFO. A path under a partitioned table has the values of its partition in it, which are values of the source, and no message that is kept has one (D-118; found by the review in a clean session). The messages say how many files and directories, and the command that lists them, the dry run of the vacuum, which prints each on its output and keeps none; the log has each path at DEBUG.

**Rejected.** To list the table before every `VACUUM`, and know by name what it was to delete: a second listing in every vacuum, for a case that most have not. To take the count for good where nothing was deleted: a vacuum that the storage denied every delete says the same. To write the change data of an erasure elsewhere, or not at all: Delta writes it, and Silver reads the deletes of Bronze from it.

**Tests.** `DeltaVacuumContractSpec` (the directory of the change data of a `DELETE` through three `VACUUM`s). `ErasureSpec` (the three tables of a source vacuumed right after an erasure of it). `VacuumSpec` (a directory with a young file fails no vacuum; an empty one that the storage keeps fails it; the files left behind are named). `ErasedBytesSpec` vacuums each table within what it keeps before it shortens that. `ExpirationSpec` pins that a quarantine has no such directory after an expiry, whether the expiry took whole files or wrote one again.

## As built (P12.8, 2026-12-25): a run that another ended counts while it is in turn

**What §4 did not see** (found by the review in a clean session). The run that takes a lease over ends the one that held it, as `ABANDONED`, in the transaction that takes the lease, and announces its own epoch after, before it asks a table anything (ADR-0019). Between the two the coordination store has the run that was ended in turn still: its epoch is the one in force, and the store takes its commits. A run that takes the lease over and ends there, because its configuration was refused, the store did not answer or it was killed, leaves it so for as long as nothing else announces a later epoch of that lease. The guard counted the runs that the control plane has as running, and so not that one: a process of it that was only stopped could have a file of its write deleted by a vacuum, and commit it afterwards.

**The rule** (*decided 2026-12-25*). A vacuum reads from the coordination store, before it asks the control plane, the epoch in force of each lease and the run that announced it (`CoordinationStore.epochsInForce`, by `writer_epoch.announced_by`, V7 of its schema): a read, with no migration and outside the path of a commit. A run that is among them, that the control plane has as `ABANDONED`, and that would count were it in flight (its source or its batch, its layer, its kind and when it started), keeps the vacuum from deleting, as one in flight does: where the two disagree about a run, nothing is deleted. Its row says the run (`kept_for_run`), and its message what puts it out of turn, with the command: a run of its sequence, which announces a later epoch, or giving its batch up.

```text
… Another run took its lease, of sales.returns/bronze, and ended it, and announced no epoch of its own: the epoch that it announced, 7, is in force still, and a process of it that goes on commits what it wrote. It is put out of turn by a run of its sequence (run --source sales.returns), which announces a later epoch. A vacuum that is asked for once a later epoch of that lease is in force deletes what there is to delete
```

**The store before the control plane.** A run announces before it writes a file, so one that announces after the store was read has no file older than that moment; and one that is in turn when the store is read and is ended by the time that the control plane is asked counts by this rule, where it would have counted as in flight a moment before. A run that ended by itself, well or not, writes no more and does not count, whatever epoch is in force: that is every source that last ran before the horizon. Nor does a compaction, a vacuum or an erasure that announced the epoch of a writer and was ended: the lease of its table is the vacuum's, whose epoch is announced.

**What it costs.** One more statement for each vacuum and each dry run, to the coordination store, of a row for each lease that ever had a writer; and a vacuum that cannot read the store deletes nothing, and ends in 3 (in 4, on a store whose schema is not the one of its process).

**Tests.** `VacuumSpec` (a run that announced, stalled, and was taken over by one that ended before it announced: the vacuum and its dry run are kept back, and delete once a run announces a later epoch), `VacuumGuardSpec` (which runs count, and what each is told), `CoordinationStoreContract` (the epochs in force as they are read, in memory and in PostgreSQL).
