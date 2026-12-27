# ADR-0035 — The erasure of a person, and the retention of a quarantine

| | |
|---|---|
| **Status** | Accepted (P12.4, 2026-12-22, with its plan and its decisions D1 to D6); built in P12.4 (2026-12-22 and 2026-12-23): the facts of Delta in a, the control plane in b, the statistics that a table keeps in c1 and the log of a table in its vacuum in c2, the expiry of a quarantine in d, the engine of the erasure in e, the command, its dry run and the views in f, and its concurrency and its faults in g. Three facts of a changed the plan and were decided the same day (§2 and §5: the checkpoint of an erasure, a table whose vectors hide rows, and the temporary files of the LogStore), and so was what the two reviews found (§3: the leases of the other sources of a table, and no backfill beside an erasure; §5: a personal column that partitions a table; §8: a purge that is pending) |
| **Amends** | [ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md), Consequences: a vacuum looks at the log of its table too, with a checkpoint that lets Delta clean it and the temporary files of the LogStore that nothing needs; and §4: its guard counts neither an erasure nor an expiry. [ADR-0033](0033-how-a-compaction-takes-the-leases-of-its-writers.md) §1: a lease is asked for ahead by an erasure too, of a sequence into Bronze as of one into Silver. [ADR-0031](0031-a-compaction-beside-ingestion.md) §1: the lease of the compaction of a table is taken by an expiry of it and by an erasure that deletes from it. [ADR-0028](0028-the-silver-of-a-source.md): a column that holds personal data or is masked partitions no table of Silver, and a table says which of its columns it keeps statistics of. [ADR-0021](0021-operator-actions-and-backfills.md): an erasure is an action of an operator, an expiry is a run of a kind of its own, and no backfill starts beside an erasure of its source. Each keeps its text and points here. And what the discovery said of the erasure, a procedure of an operator (§11). |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0006](0006-source-leases-with-epoch-fencing.md), [ADR-0008](0008-layer-responsibilities.md), [ADR-0010](0010-concurrent-write-conflict-handling.md), [ADR-0013](0013-application-security-baseline.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md), [ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md), discovery §14.1, §17 (P12.4), §20 |

## Context

A person asks to be forgotten, and the law gives a month to answer. Up to P12 the answer was a procedure of an operator: a `DELETE` in each table, and a `VACUUM` after the time that the table keeps its files for. Bronze is kept as the source gave it, and that is what this deletion goes against: it is the one change of a row of Bronze that the engine makes.

**A `DELETE` takes a row out of the versions of a table from its commit on, and out of nowhere else.** Where a row, or a value of it, is after that was pinned before any code of the engine (P12.4 a, `DeltaErasureContractSpec`, Delta 4.4.1; the files of the LogStore, `PostgresLogStoreEndToEndSpec`):

- **The file that had the row**, which the table has no longer and whoever reads an earlier version does, and the file of change data that the delete writes with the row in it. A `VACUUM` deletes both once the table has not had them for the time that it keeps a file, and not before.
- **The log of the table.** Each commit that adds a file says the least and greatest value of the columns of the file, of the first thirty-two unless the table says which. The commit that removes the file says none, and neither does a checkpoint of a file that is removed; the commit that added it keeps them, and so does every checkpoint of before. No `VACUUM` reads the log. Delta cleans it when it writes a checkpoint and at no other moment, a table that nothing writes to never; by whole days; and by stretches, the commits before a checkpoint together, once the last of them is older than the table keeps its log for. A table keeps its log for at least as long as its files, which Delta holds it to.
- **The temporary files of the LogStore**, which keeps each commit under a second name beside the log, with all that the commit says. Delta knows nothing of them, and they outlive the commit.
- **A table whose deletion vectors hide rows**, which is its owner's to turn on and no table's by default. A delete there writes a vector, and the row stays in a file that the table has, which no `VACUUM` deletes; the least and greatest values of that file still count the row. `REORG TABLE … APPLY (PURGE)` writes the files again without what a vector hides, fails no write under it, and commits nothing where no vector is; the `VACUUM` after it deletes the old file and the vector. A delete that takes every row of a file removes the file, with no vector.
- **What a commit says of itself.** That of a `DELETE` has its condition, with the literal of the key. That of a `MERGE` whose source is the keys, as fixed rows, has its condition and no key. No log of Spark or of Delta has a key at any level.
- **A delete fails an append under it**, whatever it deletes by, in a table that is not partitioned: a conflict, as a `MERGE` of Silver has them.

**And the row is in more places than its table**: in Silver as in Bronze, marked as deleted or not; in what Silver set apart, which is a row of Bronze with its key; in what Bronze rejected, which is text that no key tells; in the staging of a batch of Silver that died ([ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md)); in the name of a directory, where its column partitions the table; in the source, which brings it back with its next load, and in the files that the source left in its landing zone.

## Decision

### 1. An erasure is a command of the engine, by the keys of one source

`erase --source <id> --keys-file <file> --reason <text>` deletes the rows of the keys from the tables of one source (*decided 2026-12-17*, a command and not a procedure; *2026-12-22*, by key alone, D4). A person whose rows several sources have is erased from each, with the keys that each has: the engine knows a person by nothing else, and keeps no list of who was erased.

- **The keys are in a file, and in nothing that the engine keeps.** Not on the command line, which a list of processes shows; not on either output, in the log at any level, in the control plane, nor in a commit. What is kept is how many. What is wrong with the file is said by the number of a line.
- **`--reason` is a reference of the request, and never data of the person**: it is kept with the run for as long as the control plane is.
- **It is an action of an operator** ([ADR-0021](0021-operator-actions-and-backfills.md)), a run of the kind `erase` with who asked and why, of the sequence of its source into Bronze, with no batch. It goes on for a source that is disabled.

### 2. What it deletes, and how

From Silver, then from Bronze, then from what Silver set apart; and it empties the staging of the source. In that order a run that dies has deleted first where the row is read from.

- **A row is deleted, in Silver as in Bronze, whether Silver marks it as deleted or not**, and every image of it that Bronze has. In a table that several sources write, the rows of its own source alone: the same key of another source is another row.
- **By a `MERGE` whose source is the keys, as fixed rows** of the plan, which no file and no commit has. A key is told in each table as the table has it: in Bronze as the source gave it, in Silver as the configuration types it and under its mask where the key is masked.
- **Then a purge, in a table where a vector hides a row** (*decided 2026-12-22*; as first planned, such a table was refused): of this run or of one before it, since a run that died may have left one. It is asked of a table that has a vector alone: a purge of a table with change data writes again what a `MERGE` wrote, vectors or none.
- **Then a checkpoint of the table, at the version that the run left it at** (*decided 2026-12-22*). The commits of before, which say the least and greatest key of the files that had the row, are then one stretch that ends at the erasure, and go together by its date; without it they would wait for the next checkpoint of a table that few commits are made to.
- **Each commit says its run**, and nothing of what it deleted but how many rows, which Delta counts.
- **What Bronze rejected is not deleted by a key**: it goes by its age (§7).

### 3. It holds every lease that writes its tables

An append under a delete is a conflict, and a row that a run writes after the erasure looked is a row that it did not delete. So an erasure runs alone in its tables.

- **The lease of its source and that of the compaction of each of its tables, from its start, all or none**, in the transaction that writes the run. A compaction, a vacuum, an expiry or another erasure that holds one keeps it out: it is skipped, in 2, and holds nothing.
- **The leases of the other sequences that write those tables, before it deletes anything**, by the marks of a compaction ([ADR-0033](0033-how-a-compaction-takes-the-leases-of-its-writers.md) §1) and within its wait, `compaction.lease_wait`: the runs of its source into Silver; its backfills; and, of the sources that share a table with it, their runs into Bronze and their backfills where the table is of Bronze, and their runs into Silver where it is of Silver (*decided 2026-12-22*: the whole of it, and not the retries of a conflict alone). A sequence into Bronze could not be marked until now (V19 of `control`). One that does not hold them all in time deletes nothing, and ends in 3.
- **Its commits are held to the epoch of each lease that it holds** ([ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md)), and it announces each before it touches a table: of those that an attempt before this one took as well (the first review of g found an attempt that failed between taking a lease and announcing it, and whose next attempt was refused by its own lease).
- **No backfill starts beside an erasure of its source** (*decided 2026-12-22*). An erasure asks once for the backfills that there are; the run of a backfill locks the row of the lease of its source in the transaction that writes it, and is skipped, in 2, where an erasure holds that lease or waits for it. An erasure asks for the backfills that a run is in flight for too, whether their first run has created them or not, and, once it holds everything, asks again which there are: where one appeared that it did not ask for, it deletes nothing and says to ask again.
- **It loses a lease as any run does**: it stops, commits nothing more, and what it deleted stays deleted.

### 4. It deletes nothing while a row of the keys may be on its way, or may be told another way

Looked at under its leases, before the first delete (*decided 2026-12-22*, D5), each with the commands that mend it:

- **A batch of the source that is planned and not committed**, in any of its sequences, may have read the row, and the run that finishes it would write it after the erasure: 3, with the run that finishes the batch and the action that gives it up.
- **A Silver that is behind its Bronze** has not every row that it is to have: 3, with the run to make first.
- **A configuration that changed so that what was ingested cannot follow it**, as a run of the source is refused for, would tell the keys by another column, type or mask: 4. So is a key of the masks that is not the one that Silver was written with, and a key of the file that is no value of its column, said by its place in the file.

A run that stops for one of these once it has deleted from a table, in an attempt after the first, says how many rows it had deleted from each.

**As built, P12.8: a key is written exactly as a value of its column, or it is refused** (*decided 2026-12-25*; found by the review of the whole phase). A key is text, and it is told in a table by the type that its column has there. The cast of Spark that gives a text that type takes more than a value written whole (`SparkSilverTypesContractSpec`): `12.345` is 12.35 in a column of `decimal(12,2)`, `2026` is the first day of that year in a column of dates, a day with anything after it is that day, and a double is the nearest one to whatever was written. A key written so was the key of another row, and the erasure deleted that row and said that it had deleted the person's. A whole number was never taken so: `12.7` is no value of one.

So a key is refused, with 4 and nothing deleted, unless the value that it is read as is the one that it says (`ExactText`): a whole number as digits; a decimal with no digit after those that its column keeps, but zeros (`12.5` and `12.350` are 12.50, and `12.345` is not); a float or a double as the number that Java writes its value as; a date as `yyyy-MM-dd` and no more; a moment with its hour and its minutes at the least, to the microsecond, with its offset after the seconds or none. It is asked of the text of the key, with no session: as the type of the column in Bronze, and, of a column that Bronze has as text, as the type that Silver gives it, where Silver gives the text a value at all. A text that Silver gives no value stays the key of the rows that have it as it is, which Silver set apart. Every row is still reached: by the value that its table has it under, written whole. The dry run refuses the same keys.

**A key is said by its line.** Whatever the engine says of a key, when it is given or once it has typed it, it says by the line of the file that the key is on (`the key of line 3`), which the command tells it; before this, what the engine said once it had typed a key was by its place among the keys, one less than its line.

### 5. What a table keeps of a row beyond its rows, and what takes each away

| Where | What takes it away | When |
|---|---|---|
| The files that the table had, and those of change data | `vacuum` ([ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md)) | The first vacuum after the time that the table keeps a file for, from the commit of the erasure |
| A file of the table behind a deletion vector | The purge of the erasure (§2), and then the row above | With the erasure |
| The least and greatest values in the log | The list of the columns that the table keeps statistics of; and `vacuum`, which writes a checkpoint | The vacuum after the time that the table keeps its log for, and a day |
| The temporary files of the LogStore | `vacuum` | With the commits that they are of |
| The staging of a batch of Silver | The erasure | With the erasure |
| What Silver set apart | The erasure, by key; `expire-quarantine`, by age | With the erasure |
| What Bronze rejected | `expire-quarantine` (§7) | After `quarantine.retention` |
| The name of a directory | No table is partitioned by a personal column | Refused by the configuration |
| The source, and its landing zone | Whoever owns them, before the erasure | Not the engine's |

- **A table says which of its columns it keeps statistics of** (*decided 2026-12-22*, D1): those that the engine adds, the keys and the watermark of its sources, and the columns that a source says so of, `columns.<name>.statistics: true`, which is said of a column that is of no person. Never one that a source says holds personal data or masks, a key among them; and no source may ask for the statistics of a column that another source of the same table hides. The table is told when it is made, and one that exists in a commit of its own before the rows, when its list changes. **A column that a source comes to say is of a person, or to mask, is taken out of what its table says** (*as built P12.8, decided 2026-12-25*; found by the review of the whole phase: a run only added to the list, so the key of a table that was said `pii` afterwards kept its statistics in every file written from then on), by the next batch of the source, in that commit; the files that the table had keep the values that they were written with until they are written again, as an erasure writes those of the rows that it deletes. A key that is of a person and not said to be has its least and greatest values in the log until the log lets them go. **The watermark column is none that a source says is of a person** (*as built P12.8, decided 2026-12-25*; found by the review of the whole phase): its value is the order of a row, which the engine keeps as it is in a column of its own (`_source_order`), with the statistics of a column of the engine and under no mask, in Bronze and in Silver, so that the mark would have hidden nothing of it. The configuration is refused, as one that masks it already was.
- **A vacuum looks at the log of its table** (*decided 2026-12-22*, D2), once its `VACUUM` is whole and under its lease: it writes a checkpoint, which is when Delta takes out the commits that the table keeps no longer, and collects the temporary files of the LogStore that nothing needs: those of a commit that is published whole or that Delta has cleaned, and, of those that no commit took, the ones older than its horizon, under its guard (*decided 2026-12-22*; never that of a commit that is halfway, which its writer needs). What it left of the log is in the row of its run.
- **How long a table keeps its files and its log is the table's**, which its owner sets and the engine does not (ADR-0034 §2). With what Delta gives a table, seven days for its files and thirty for its log, the files of an erasure are gone within the month and its log is not. An erasure reckons both dates for each table, records them, and warns of a table that keeps either past a month, or that does not clean its log. The guide gives seven days for both.
- **A column that holds personal data, or that Silver masks, partitions no table** (*decided 2026-12-22*, found by the review of e): its value would be in the name of a directory and in every commit that adds or removes a file there, where a mask hides nothing of before and no erasure deletes. The configuration is refused, and says how a table that is partitioned so already is written again: until it is, no command takes that configuration, the erasure among them.
- **Neither a mask nor the engine reaches what is outside the lake**: the source, its landing zone, a copy of the lake, and the disks of a process that was killed while it read ([ADR-0013](0013-application-security-baseline.md); [the threat model](../security/threat-model.md#personal-data), P12.5, from which what a process keeps on its disks is of its user alone and encrypted, so that what a killed process leaves is read by nobody: D-242, D-244). The order of an erasure is the source, the landing zone, and then `erase`.

### 6. What an erasure did is what its commits say

As a vacuum ([ADR-0034](0034-the-vacuum-of-the-tables-of-the-engine.md) §5 and §6), and by the same rule: the row of a run that ended does not change (D-030).

- **Before it deletes from a table a run records that it looks at it** (`control.deletion`): the table, the version that it is at, and how long it keeps its files and its log. What it did there (`control.deletion_result`: the version, the rows and the moment of its delete, and those of its purge) it says in the transaction that ends it, and it does not end well without one for each table that it looked at.
- **What a run that died or failed did, the next run that deletes from the table reads in its log**, by the commits that say that run, and records in a row of its own, with the run that found it. Where the log no longer goes back to where that run looked from and has no commit of it, it records that it is not known. An erasure that is asked for again, with the same keys, deletes what is left: whatever the first deleted was to be deleted.
- **An attempt does not do again what an attempt of its run committed**: it asks the log of the table first.
- **A run that fails says nothing of what it did** *(noted in P12.8, 2026-12-25)*: it ends with its failure, and the next run that deletes from the table reads what it committed, as of one that died. The comment of the migration that made the two tables (V16) says that a run that fails says it of the tables where it knows what it committed, which was not built: the migration is of `main`, where a file does not change, so it is said here.

### 7. A quarantine keeps a record for a time, and `expire-quarantine` deletes the older ones

A record that was rejected is kept whole, as it came, with whatever it has of a person, and no key tells it. So it goes by its age (*decided 2026-12-22*, D3).

- **`quarantine.retention`, of a source**, seven days unless it says otherwise, and no value for "for ever".
- **`expire-quarantine --source <id> [--layer silver]`** deletes the records of a quarantine that were rejected before a cut: the moment of the control plane less that time, recorded before it deletes and used by every attempt. A run of the kind `expire`, no action of an operator, under the lease of the compaction of the quarantine and no lease of a source; its delete and its purge say its run, and what it did is recorded as §6 has it. It has no dry run: `quarantine` shows what a quarantine has.
- **The quarantine of Silver is deleted from by key as well**, by an erasure (§2).

### 8. The views say what was deleted, and whether it is gone

`observability.deletions` (V8), a row for each table that an erasure or an expiry looked at: whether it deleted, and how many rows; until when the table keeps the files and the log of it; and the vacuums by which each was gone. A deletion that ended without its purge, in a table whose vectors hide rows, is `purge pending`, with the command that ends it, and is not said to be gone by any vacuum until a run after it has written the files again (the review of g found it said gone). A run that died or failed and that nobody has looked for yet has the command that ends it too. An erasure in flight is in `runs_in_flight`, and in `paused_sources` for each sequence that it keeps out.

### 9. A dry run is no run

`erase --dry-run` says how many rows of the keys each table has now. It holds no lease, writes nothing and is no run; it refuses the configuration and the keys that an erasure refuses.

**As built, P12.8** (found by the review of the whole phase). It refuses the key of the masks that an erasure refuses too: with another key than the one that Silver was written with, the keys are those of no row of Silver, and the dry run counted none and ended well, which reads as a person who has no row there. It is refused as the erasure is, by the fingerprint of the key in the state of the sequence of Silver, with nothing asked under a lease. What an erasure asks under its leases, of a batch that is planned and of a Silver that is behind, a dry run still does not ask, and its line says so.

### 10. Its codes

Discovery §14.1. Both commands give 0, 2, 3, 4, 64, 70 and 128 + n, and never 5. A signal ends an erasure before it starts or while it waits for the leases of the other sequences, with nothing deleted; one that comes after lets it go on to its end.

## Alternatives

- **A procedure of an operator, in SQL** (as the discovery had it). No code. The literal of the key in the commit of each `DELETE`, no lease against the runs of the source, nothing recorded, and each of the places of §5 left to whoever remembers it.
- **A mark in Silver, and Bronze left as it is.** Bronze stays immutable. The row stays readable in both.
- **A list of the erased, applied to every load.** A person does not come back from the source. The engine would keep the keys of the people who asked to be forgotten, for ever. The source is erased first instead.
- **By any column, `--by`.** One command for a person whose key is not known. A scan of every table, a value on the command line or in a file that is no key, and rows deleted by a column that tells no row.
- **The keys on the command line.** Simpler to call. In the list of processes and the history of a shell.
- **A `DELETE` by an `IN` list.** One statement. Its commit says the keys.
- **Refusing a table with deletion vectors** (as first planned). No purge. A table that its owner made faster could not forget a row.
- **The engine sets how long a table keeps its log.** The month would hold with no word of the owner. A setting of a table that is its owner's (ADR-0034 §2), and a rebuild of Silver from Bronze goes back no further than that.
- **Statistics of no column.** Nothing of a row in the log. Every `MERGE` of Silver and every read of a range would open every file.
- **The conflicts of an erasure tried again, with no lease of another source.** No pause for the sources that share a table. A source that writes often keeps the erasure from ever committing, and what a run wrote after the erasure looked would stay.
- **The lock of a backfill in the transaction that creates it** (as first decided, 2026-12-22). The run of a backfill holds its lease from the transaction before, and would write to Bronze under it; the check is where the run is written.
- **What a deletion did, in the row of its run.** One row. A run that died says nothing, and the row of a run that ended does not change.
- **An expiry with a dry run.** As a vacuum has. `quarantine` reads the records already, by their age too.

## Consequences

- **A person is erased from the lake by one command for each source**, with a record of who asked, when, and until when each table keeps what it deleted.
- **An erasure pauses every sequence that writes its tables**, the other sources of a shared table among them, for as long as it deletes: seconds for a few keys, and for the wait of its leases before that.
- **The month is the owner's to keep**: by a vacuum of each table on a schedule, and by a table that keeps its log for less than Delta gives it. The engine says the dates, and warns.
- **A lake of before P12.4 changes with no command**: its tables are told their columns of statistics at the next write of a source, and a query that filters by a column that is not among them skips no file by it. A table of Silver partitioned by a personal column is refused until it is written again.
- **A key that is of a person is to be said so** (`pii`), or its least and greatest values stay in the log for as long as the table keeps it.
- **Bronze is no longer only appended to**: a commit of an erasure removes rows of it. A range of Silver reads no row in such a commit, and a rebuild of Silver from Bronze does not bring the row back.
- **Left open** (discovery §20): the disks of a process that was killed, which are the threat model's. Two more were open when this was written and were closed at the close (P12.8, 2026-12-25), each by the tests named below: the second look of an erasure at the backfills in flight, which no test held, and two faults of `expire-quarantine` that the tests of the erasure covered and its own did not.

**Tests.** `DeltaErasureContractSpec` pins what Delta does, and `PostgresLogStoreEndToEndSpec` the temporary files. `ErasureSpec`, `ExpirationSpec`, `KeysFileSpec`, `EraseCommandSpec` and `ExpireQuarantineCommandSpec` test the two commands, and `DeletionViewsSpec` the views. `ErasureFaultMatrixSpec` kills an erasure at each of its points and inside each commit, `KilledErasureSpec` and `KilledExpirySpec` with `kill -9`, in a job of their own of *Kill at every point*; `ErasureControlPlaneFaultSpec` cuts it off from its control plane, and `ErasureBesideAProcessSpec` runs it beside the runs of its source in processes of their own. `ErasedBytesSpec` looks for the values of a person in the bytes of every file of the lake and in every row of the control plane, and finds them until the erasure and the vacuums, and not after. *At the close (P12.8, 2026-12-25):* the second look of an erasure at the backfills (§3) has a point of its own before it, `ErasurePoint.BeforeItsMarks`, at which `ErasureSpec` starts a backfill and the matrices kill the erasure; and `ExpirationControlPlaneFaultSpec` holds what an expiry ends as when its control plane is cut, and when it comes back past its lease to a commit that the LogStore refuses.
