# ADR-0032 — A commit is held to the rows that its run counted, and the LogStore refuses one that counts others

| | |
|---|---|
| **Status** | Accepted (P11.2, 2026-12-08, after review); built in P11.3 (2026-12-09) |
| **Amends** | [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md) §1 and §3: a count that the guard refuses is of the class `internal`, and ends in 70, as a mistake of the application; it is classified, and its message is recorded, which the engine writes and which holds no value of a source. [ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md): a commit names, beside its base, the count that its run expects of it, and the LogStore reads it in the first line of the commit. [ADR-0005](0005-batch-wal-and-idempotent-writes.md) §3, step 2: a batch that is rolled forward is recorded with the counts of its commits. Each keeps its text and points here. |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0028](0028-the-silver-of-a-source.md), discovery §15, §20 |

## Context

What a run read, wrote and set apart is recorded with it (`ingestion_run`, discovery §15), and where two of those counts are made apart they are compared: today after the commit of the table that they compare, before the commit of the state, and a difference is a warning (`IngestionService.written`). A warning is no guard, and a failure there would be none either: the batch is in its table by then, visible to whoever reads it and to Silver, and the next run finds it there and rolls it forward, which checks nothing, records nothing read and ends in 0. The alarm would sound once and stop by itself (decided against on 2026-12-08, with this question).

What a batch reads and writes, by class, where two counts are made apart (the rest are identities, which hold by how they are made):

| Class of batch | Counted apart | Today |
|---|---|---|
| Bronze, files (a regular batch and `reprocess`) | rows of the copy that the read keeps = `numOutputRows` of the commit of the data; records not parsed = `numOutputRows` of the commit of the quarantine. Together: read = written + rejected | A warning after each commit |
| Bronze, a database (incremental, full, a chunk of a backfill) | none: read, written and the commit are one count. The scan of the write counts the rows that came of the source in an execution of its own, which ends before the commit (`SparkJdbcContractSpec`) | — |
| Silver, a range | (1) the images read of Bronze = the rows of the source in the range by the log of Bronze, where the log says it (`BronzeRanges.read`); (2) the quarantine = rows set apart; (3) `numSourceRows` of the `MERGE` = the changes, where the batch is given no snapshot, and at least them where it is, with the rows that the last snapshot does not have | Nothing |
| Silver, a rebuild | (1) as a range, of the table whole at a version, where the log's count is a bound in a table of several sources with no statistics of the column of the source (§20): at most it; (2) as a range; (3) `numOutputRows` = the changes | A warning, of (3) |
| Silver, a reconciliation; an operator's action; a snapshot of no rows | none | — |

In Silver the identities are two: images = set apart + changes + images that a later image of the same key in the batch took the place of; and `numSourceRows` = written + changes that were not after the row that Silver had of their key, which the guard of the `MERGE` leaves out (ADR-0028 §4). Read is not written plus rejected there, and what is between is what an audit asks for.

The facts of Delta and Spark that a guard at the commit stands on were pinned before this was written (P11.1): the first line of a commit is its `commitInfo`, and each count of the operation is in it as a name and a value of digits in quotes that are not escaped, once, and in no other line, whatever the rows or the commit say of themselves; a commit that loses its version is given again with the same counts; a session that records no counts writes none (`DeltaCommitMetricsContractSpec`). A `MERGE` counts as given the rows that it was given, copied or not (same). The scan of a read of a database counts its rows in an execution that ends before the commit, and a local master tries no task again (`SparkJdbcContractSpec`).

## Decision

### 1. The counts are held before the commit of the data, or at it, and never after

- **Before anything is written**, where both counts are the engine's: (1) of Silver, the images of a range or of a rebuild against the log of Bronze, after the count of the batch (`AfterCounts`), before its quarantine.
- **At the commit, by the LogStore**, where one count is the commit's: the quarantine and the data of Bronze, (2) and (3) of Silver, and the data of a read of a database against the rows that the engine counted of it as the write read them.
- **Nothing is held after the commit of the data.** The commit of the state follows only a commit that the guard took.

### 2. The guard is the LogStore's, as the base is (ADR-0026)

The writer enters the context of the commit with the table and what it expects of the commit, on the thread that writes, as it enters it with the base of a write: `expecting(table, count)`, where a count is the name of a count of the operation and a number, exactly or at least. The first commit of that table that the block writes is held to it; a commit that Delta tries again at the next version is held again, and has the same counts (P11.1). A commit of the table after it names nothing, as a compaction that Delta makes after a write does not (ADR-0026); nor does a commit of another table.

The LogStore reads the count in the first line of the commit, which is its `commitInfo`, by the form that P11.1 pinned and with no parser of JSON, as it reads the name of an action (ADR-0026 §2): a name in quotes that are not escaped, a colon, and digits in quotes. A commit whose count is not the one expected is refused before it takes a version, with both numbers (`CountNotExpectedException`), and Delta does not try it again. **A commit with no count, under an expectation, is refused**: fail closed. That is why the engine fixes `spark.databricks.delta.history.metricsEnabled` in every session, which a profile may not set (since P6.5; the refusal of a profile says so from P11.3), and why the form of the counts is pinned by `DeltaCommitMetricsContractSpec`, which an upgrade of Delta that changes it fails before any commit is refused for it.

The LogStore knows a name and a number, and nothing of the engine: a library that another writer could use as it is.

*As built (P11.10 c, 2026-12-13):* a count of the rows in the files that a commit adds may be left unsaid by a commit that adds none, which is then held as one that says 0. That is decided once its lines are written, before its version is taken. And a count may be expected less another count of the commit (below, in the As built of P11.10 c).

*As built (P11.10 f, 2026-12-13):* a count is expected exactly, or asked for at the commit. The count expected at least is gone, with the one write that had it (below, in the As built of P11.10 f).

### 3. What each class of batch is held to

| Class | Before the write | At the commit |
|---|---|---|
| Bronze, files | — | the quarantine: `numOutputRows` = records not parsed; the data: `numOutputRows` = rows read |
| Bronze, a database | — | the data: `numOutputRows` = the rows of the read, counted by the engine as the write reads them, asked for as the commit is made (below) |
| Silver, a range | images = rows of the range by the log, where the log says it | the quarantine as Bronze's; the `MERGE`: `numSourceRows` = changes exactly, with no snapshot, and at least the changes with one |
| Silver, a rebuild | images = rows by the log, or at most them where that count is a bound | the quarantine; the overwrite: `numOutputRows` = changes |
| Reconciliation, operator, a snapshot of no rows | — | — |

*As built (P11.10 c, 2026-12-13):* the overwrite of a rebuild of a source of a table of several is held to `numOutputRows` less `numCopiedRows` = changes, exactly: the rows of other sources that it copies are not of it. A rebuild with no change adds no file, and says neither (below, in the As built of P11.10 c).

*As built (P11.10 f, 2026-12-13):* the `MERGE` of a range with snapshots of a full load is held to `numSourceRows` = changes + the rows that it marks, exactly. The rows that it marks are counted before it (below, in the As built of P11.10 f).

**The count of a read of a database** is the engine's own: an accumulator of Spark over the rows that the read gives the write, as they come of the source, in the stage of the write. The write of such a read is one stage, its scan and its writer together, with nothing between them that a stage before could be run again for; Spark applies the updates of an accumulator of a task that failed to none, and those of an action once for each of its parts, whatever ran twice; and the driver has them all when the job of the write ends, before Delta commits. The expectation of such a write is a number asked for at the commit, not before it: the context holds a function, and the LogStore asks it as it reads the commit. The probe of a first row is a job of its own (P6.5), and is not counted.

*Changed in review (2026-12-08):* the proposal read the count that Spark keeps of the scan (`SQLAppStatusStore`; P11.1 pinned that it is the rows of the source, in an execution that ends before the commit). That store is fed by a bus of events that it reads apart from the job and after it, and that drops events when it falls behind: read at the commit, its count may be short, a refusal with nothing wrong, at any load. Its count stays as what a test may hold the engine's to.

**In a cluster** (*asked in the review*), a task that fails is tried again, a task may be run twice by speculation, and an executor that is lost has its tasks run again. By what Spark says of an accumulator in an action, none of them counts a row twice; it is not measured, since a local master tries no task again (P11.1), and is E1's to measure. Were it to count one twice, the commit would be refused and the run would end in 70, with nothing of the batch in its table: the next run runs the batch again, reads the window of its plan again (ADR-0020: its bounds are fixed, its rows are those that the source has then), counts them again, and is taken where nothing ran twice. A false refusal is an alarm and a read again, not a source that stays stopped; one that came at every run would be an executor that fails at every batch, which is to be seen as well.

### 4. A count that is refused stops the source, until somebody acts

The run ends as `FAILED`, class `internal`, in 70: a mistake of the application, not of what it was given, and an alert. ADR-0022 has `internal` for what nothing classified; it is here a class that something gives, with its own message, which the engine writes and which holds the two counts and no value of a source, and which is recorded (amending §3 of ADR-0022, which records only the type of what nothing classified). Its batch stays planned, as nothing of it reached its table but its quarantine, which is the first that a batch writes and which a run again skips (ADR-0005).

The next run finds the batch planned and **runs it again**: its table does not have it, so it is not rolled forward. The same plan gives the same rows, and the same difference: the source ends in 70 at every trigger, with both numbers, until a release of the engine mends what made it, or an operator gives the batch up (`abandon-batch`, ADR-0021), which is recorded with who and why. Its rows never reach Silver.

### 5. A batch that is rolled forward is recorded with the counts of its commits

The guard held every commit that a table has of a batch from P11.3 on, so the counts of its commits are the batch's: a run that rolls a batch forward, or that finds it written by another writer of its sequence, records the counts of those commits (written and rejected), and read as their sum where the guard held both. The counts of a run are those of the batch that it committed, whichever run made them. A batch committed before P11.3 is recorded with what its commits say, and was held to nothing.

*As built (P12.0):* the commit of a range of Silver says besides how many of its changes came late, which such a run records too (below, in the As built of P12.0).

### 6. What Silver records between read and written

Two counts more of a run into Silver, which are what an audit asks for between what was read and what was written, and which the batch already makes: **`rows_superseded`**, the images that a later image of the same key in the batch took the place of; and **`rows_late`**, the changes that were not after the row that Silver had of their key, which the guard of the `MERGE` left out. The first is of the pass of the batch; the second is `numSourceRows` less what the `MERGE` added and changed. With them, read = rejected + written + superseded + late − marked, where marked are the rows that the last snapshot of a full load does not have, which the `MERGE` changes and which no image brought. A migration of `control` adds them, null for every other run.

*As built (P12.0):* a change whose values are those of its row is not applied either. `rows_late` is still what it is here, and is counted apart; `rows_not_applied` is the two together, and takes its place in the sum (below, in the As built of P12.0).

## Alternatives

- **Fail the run after the commit of the data, as decision 3 of the plan of P11 first had it.** The alarm sounds once: the next run rolls the batch forward, checks nothing and ends in 0, and the rows are in Bronze and in Silver by then.
- **Mark the batch, and have the run that would roll it forward refuse it.** The alarm stays, but the rows are visible from the commit on, Silver reads them, and an action of an operator is to be added to take the batch as it is.
- **Count the files of the write before its commit**, by writing through Delta's own transaction (`OptimisticTransaction.writeFiles`, the counts of its files, then `commit`). It holds the count before the commit with no help of the LogStore, and makes the path of Bronze again: the policy of the schema, the transaction of a batch and the widening of a type are written by the writer of a `DataFrame` today, each pinned by a contract test.
- **The count that Spark keeps of the scan of a read of a database** (`SQLAppStatusStore`), which the proposal had: no step of the engine over the rows, and the count of the source itself. Its store is fed apart from the job, after it, by a bus that drops events when it falls behind, so that a count read at the commit may be short (§3).
- **Keep the warning.** What was decided against: a warning in a log is not an audit that answers how many rows a batch read and wrote.

## Consequences

- No batch whose counts differ reaches its table. What a table has of a batch was held to the counts of its run, and the audit says read, written and rejected for every batch, rolled forward or not.
- A source stops on a mistake of the application, and is not left to run on with rows lost: by design, with 70 at each trigger and both numbers, until somebody acts.
- The LogStore reads one line of a commit that it writes, by a form that a contract test pins. A release of Delta that changes it has every commit with an expectation refused, which that test fails first.
- The count of a read of a database is a step of the engine over each of its rows, which the plan cannot see through, and costs what P11.3 measures; that it counts no row twice in a cluster is to be measured in E1, and a run that it refused falsely is mended by the next, which reads the window again.
- `rows_written` of a rolled-forward batch is the batch's and not zero, and the counts of a run change meaning there: what the batch that it committed has, and not what that run did. The views of P11 read them so.
- Every commit that a run writes with an expectation is held whether the run wrote it or not; a commit of an operator or of a compaction names none, and is held to none.
- What is not held: a reconciliation, whose count of keys is no count of rows; and a range of Silver whose count the log of Bronze does not say (a commit of an operator, or a file with no statistics), which is held at its commit still, and not before it.

## As built (P11.3, 2026-12-09)

- **In `delta-pg-logstore`:** `CommitContext.expecting(table, count)` with `CommitContext.Expected` (exactly, at least, or a number asked for at the commit), entered with the base of a write and spent as it is; `CommitCounts`, which reads a count in the first line of a commit with no parser of JSON; and `CountNotExpectedException`, thrown by `PostgresLogStore.write` before the coordination store is asked.
- **In `engine`:** each writer is given what its commit is held to (`BatchWrite.Held`, by `LayerSequence` and `SilverSequence`); the count of a read of a database is an accumulator of the engine over the rows given to the write (`IngestionService.countedInto`), counted again at each attempt; a read of Bronze by Silver is held to its plan before anything is written (`BronzeAsSource.heldToItsPlan`); a refusal is `RunFailedException.internal`, classified by `Failures`. A batch that is rolled forward, or that another writer of its sequence wrote, has the counts of its commits (`LayerSequence.readOf`).
- **§6, in migration V11 of `control`** (the schema is at version 11), with `LayerSequence.supersededOf` and `lateOf`. What a run that rolls a batch forward does not know is not recorded: what its pass took the place of, which it does not make. The same migration has two columns that this record does not decide, decided with the plan of P11.3: the records set apart by type (`rejected_by_type`) and what the plan of a run that planned nothing saw (`nothing_planned`), discovery §15 and §17.
- **Three rules of P6.5 are superseded**, decided: two counts that differ, which went on with a warning; a commit with no count, which was committed with the counts of its run not known; and a batch that another writer of its sequence wrote, which its run counted nothing of. Each test of them is renamed and says which rule it replaces (`OnePassIngestionSpec`), and discovery §22 has it in D-072.
- **Tests.** `CommitCountsSpec`, `PostgresLogStoreWriteSpec` and `PostgresLogStoreDeltaSpec`, the guard with Delta itself; `CountsHeldSpec`, `SilverCountsHeldSpec`, `JdbcIngestionSpec` and `QuarantineWriterSpec`, each class of batch refused, again at the next run, and written whole once mended, by a seam of tests that loses a row between the count and the write (`FaultHooks.given`); and the facts that it stands on, `DeltaCommitMetricsContractSpec` and `SparkJdbcContractSpec`.

## As built (P11.10 c, 2026-12-13): the count of an overwrite of the rows of a source

Found by the demo of several processes (P11.9). A source that shared its table of Bronze had its first batch of Silver run before its rows reached Bronze: a rebuild with no change into a table of Silver of several sources. Its commit was refused for saying no count, at every run, and the batch stayed planned.

Found with it: a rebuild of a source into a table of several that is not partitioned by the source, after a compaction of the whole table, is refused too. Its commit counts the rows of the other sources that it copies, and the batch stays planned as well.

- **What Delta writes.** `DeltaCommitMetricsContractSpec` pins these facts now; those of P11.1 had that overwrite with rows alone, and of files of one source.
  - An overwrite of the rows of a source (`replaceWhere`), of no row, says no `numOutputRows` and adds no file. That holds making the table and to one that is there, partitioned or not. An append, an overwrite of every row and a `MERGE` of no row say 0.
  - Such an overwrite writes again the rows of other sources that are in a file with one of its own, and counts them in `numOutputRows`, and apart in `numCopiedRows`. A compaction of a table that is not partitioned by the source is of the whole table, and leaves such files. Where the overwrite adds a file, it says both; where it adds none, neither.
- **§2, the guard.** A writer may say that the count that it expects is of the rows in the files that the commit adds (`CommitContext.Expected.inTheFilesAdded`).
  - A commit that does not say such a count is held as one that says 0, where no line of it is an `add` (a `cdc` is no file of data). One with an `add` is refused, as a commit with no count is.
  - That is decided once the lines of the commit are written to its temporary file, before its version is taken, as what it may change is (ADR-0026 §2). A refused commit has its temporary file discarded, and takes nothing. Every other commit is still held by its first line, before anything is asked.
  - A count of the rows that a `MERGE` was given is never such a count: a `MERGE` that adds no file may have been given rows.
  - A writer may expect a count less another count of the commit (`Expected.less`). A commit that says both is held to the one less the other; one that says neither is a commit that says no count, as above; one that says one alone is refused by its first line.
- **§3, Silver.** The overwrite of the rebuild of a source of a table of several is held to `numOutputRows` less `numCopiedRows` = changes, exactly, in the files that it adds (`BatchWrite`, the way `InPlaceOfItsSource`). The rows that a batch wrote, which the run records, are counted the same way (`DeltaTableTransactions`). A rebuild of the table of one source overwrites every row, copies none, and its commit says its count.
- **A rebuild with no change is still planned and written** (ADR-0028 §6; decided 2026-12-13):
  - Not planning it would not spare the guard: a rebuild after a reset whose every row Silver sets apart takes the rows of the source away, and adds no file.
  - The batch moves the cursor, so the batch after it is a range and not another rebuild.
- **Tests.**
  - `SilverSharedRebuildSpec`, red before each fix:
    - the first batch of a source whose rows are not in its table of Bronze yet, making the table of Silver and in one that another source made;
    - a rebuild whose every row Silver sets apart;
    - the rebuild of a source after a reset, in a table not partitioned by the source that the compaction of the engine made into one file of both sources.
  - `PostgresLogStoreWriteSpec`, `CommitLinesSpec` and `CommitCountsSpec`: the guard alone.

## As built (P11.10 f, 2026-12-13): the marks of a range of a full load are counted

Found by the closing documentation of P11, as the row of §3 was written for discovery §22. The `MERGE` of a range with snapshots of a full load is given its changes, and the rows that the last snapshot does not have, which it marks (ADR-0028 §8). The `MERGE` reads those rows from the table itself. Its commit was held to at least the changes, since the rows that it marks were not counted. So a row lost of what the `MERGE` was given was taken, as long as no fewer than the changes were left. A seam of tests that drops the mark of a key had the batch committed, the key left there in Silver, and no error.

- **What a range marks is counted before its write**, by the definition by which the `MERGE` reads it (`SilverWriter.marking`, over `againstTheSnapshot`): the rows of the source there, against the keys of the snapshots and those of the changes.
  - It is one read of the table, of the columns of the key alone.
  - The run already read the table so, to warn of a snapshot that marks more than half of the rows of the source. The count is of that same read, which now reads the keys of the changes besides. No read of the table is added.
- **The commit is held to `numSourceRows` = changes + marks, exactly.**
  - The `MERGE` still reads the rows that it marks in its transaction, as ADR-0028 §8 has it: a write to them meanwhile fails it.
  - Between the count and the `MERGE`, no other writer writes the rows of the source, under its lease (ADR-0019). Were the two to differ, the commit is refused, and the next run writes the batch again. Such a false refusal is an alarm, as §3 says of the count of a read of a database.
- **The count expected at least is gone** (`CommitContext.Expected.atLeast`): it had no other use.
- **Not chosen, for now** (decided 2026-12-13): to keep the marks once, where the changes of their batch are kept, on the disks of the run or in the staging (ADR-0029), and to give that copy to the `MERGE`.
  - It reads the table once for the marks, where a staged batch reads it twice today, once at each read of the `MERGE`. It is a candidate of E3, to be measured before and after (discovery §20).
  - It reads the marks before the transaction of the `MERGE`, and in a staged batch maybe in another run. A row deleted meanwhile, as by a `DELETE` by hand for the erasure of P12, would be inserted again by its mark. So a mark is first to update alone, and never insert.
- **Tests.**
  - `SilverCountsHeldSpec`: a range of a full load whose `MERGE` loses a mark. Red before this, with the batch committed and its key not marked; refused now, and written whole by the next run.
  - `PostgresLogStoreDeltaSpec` holds a `MERGE` to an exact count.
  - The sources of a full load of the specs of Silver are in one place (`FullLoadSources`).

## As built (P12.0, 2026-12-16): what the `MERGE` does not apply, and how much of it came late

From P12.0, a change whose values are those of its row is given to the `MERGE` and not applied (ADR-0028, As built P12.0). The second count of §6, `numSourceRows` less what the `MERGE` added and changed, then holds two things: the changes that came late, and those that are their row already. In a full load the second are most of its rows, and would hide the few of the first, which may say that something is wrong with the source. No metric of Delta tells them apart (`DeltaMergeContractSpec`), so the engine counts the late ones itself (decided 2026-12-15).

- **Three numbers are said of a run into Silver:**

  | Number | What it is | Where it is kept |
  |---|---|---|
  | `rows_not_applied` | what the `MERGE` was given, less what it added and changed, by its commit | `control.ingestion_run` (V14), `observability.runs` (V5) |
  | `rows_late` | of those, the changes that are not after the row of their key, as §6 has it | the same; null where it is not known |
  | `rows_unchanged` | the rest, whose row had their values already | `observability.runs` alone, by subtraction |

  Read = rejected + written + superseded + not applied − marked. V14 gives a run that ended before it the count that it had, as both: up to then, all that was not applied had come late.
- **The late ones are counted in one read of Silver before the `MERGE`** (`SilverWriter.lateAmong`), of the rows of the source, marked ones among them, against the changes of the batch, by the very condition by which the `MERGE` leaves them out. The marks of a snapshot are not counted: a mark is always after its row.
  - **It is of the version that the attempt shaped its rows against,** which its commit names as its base (ADR-0026). An attempt that is made again counts again.
  - **It is bounded by the oldest of the changes:** the least of their orders and, for those with none, the least of their versions of Bronze. The pass that counts the changes says both, so that they cost no read more. They are given as literals, since Delta leaves files out by a value and not by what a join or a query says (`DeltaDataSkippingContractSpec`). The engine reads no statistics of Delta's itself: those of a timestamp are cut to the millisecond, and a comparison by hand would be wrong.
  - **Delta is asked first which files the bound leaves** (`Dataset.inputFiles`). Where it leaves none, none of the changes came late and no file is read.
- **Where it cannot be known, it is said to be not known,** with a warning, and the total is recorded all the same:
  - the table was changed between the count and the commit by a commit that may have changed rows of the source, or by one that the log no longer keeps (`DeltaTableTransactions.changedBetween`). What a commit did is told by its files and its transaction, and not by what it says of itself: a compaction and the batch of another source change nothing of the source;
  - more were counted than the commit left out;
  - the run that writes the batch did not count its changes first, so that there is no bound (decided 2026-12-16).
- **It is a count for the audit, and ends no run.** The guard of this record holds the commit to `numSourceRows`, exactly, as before; nothing holds `rows_late` at the commit, and no difference in it refuses a batch. V14 refuses the end of a run that says late changes and no total, or more of them than the total (`late_are_of_those_not_applied`), which the engine never writes: it is for the engine of before, if a run of it outlived the migration (ADR-0003).
- **§5, a batch that is rolled forward:** the commit of the `MERGE` says how many came late and at which version they were counted (`late`, with `rows` and `as_of_version`, in its `userMetadata`). A run that commits a batch that another wrote reads them there, and holds them to the same rule of the commits between. A commit made before P12.0 says nothing of it: not known. A reader passes over a field that it does not have, so the engine of before reads such a commit as any other (`CommitMetadataSpec`).
- **What it costs,** measured on one machine, with a local disk and two cores (`DeltaBoundedReadMeasureSpec`, medians of seven):

  | The batch | Files that the bound leaves | The count | The `MERGE` of the batch |
  |---|---|---|---|
  | By a watermark with no `lookback`, or a full load | none, of a table of 10,000 rows or of 1,000,000 | 75–92 ms, one job | 1.8–2.5 s |
  | With a `lookback` | the last one, of 4 or of 16 | 237–280 ms | 1.8–2.5 s |
  | A backfill over the whole table, 10,000 rows | all 4 | 247–275 ms | 2.0 s |
  | A backfill over the whole table, 1,000,000 rows | all 16 | 670–725 ms | 4.3–6.2 s |

  It says that the fixed cost is a job, whatever the size of the table, and that a backfill pays by the rows that the bound leaves. It does not say what a table of thousands of millions of rows costs, nor a cluster, nor object storage: the last two rows are no slope to extend. There is no switch to turn the count off; E3 is to decide whether a backfill needs one (discovery §20), which `rows_late` null already allows.
- **Where the bound helps:** Delta keeps statistics of the first 32 columns of a table, and the columns of the engine come after those of the source. `_source_order` has them in a source of up to 31 columns where the table is partitioned by `_source_id`, and of 30 where it is not; `_bronze_version`, up to 30 and 29. Each field of a struct counts as one. A wider table is counted the same, with every file of the source read.
- **Tests.**
  - `SilverLateChangesSpec` holds the count to an oracle: on a copy of the table, a `MERGE` with the guard alone leaves out exactly the late ones. With it, another source in the table, a table with no statistics of the order, two orders in one millisecond, and each way in which the count is not known.
  - `SilverCountsHeldSpec` and `KilledSilverRunSpec`: a batch that another run wrote, staged or died in.
  - `GeneratedSilverCommandSpec`, by command and read from the view: 34 read, 4 written, 30 not applied, of which 2 late and 28 unchanged.
  - `ControlSchemaUpgradeSpec`: a run of version 13, read after V14.
  - Mutants, of each bound, of the commits between, of the rows marked and of those of another source: one had survived, a count at a version before the last, for which a test was added.
