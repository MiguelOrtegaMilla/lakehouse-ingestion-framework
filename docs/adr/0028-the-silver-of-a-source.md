# ADR-0028 — The Silver of a source is a sequence of its own, which reads Bronze by its versions and keeps one row for each key

| | |
|---|---|
| **Status** | Accepted (P10.2, 2026-12-01) |
| **Supersedes in part** | [ADR-0009](0009-delete-detection.md): how the rows that a full load no longer has, and the keys that a reconciliation does not find, are marked. No `MERGE` has a clause for the rows that it was not given (`WHEN NOT MATCHED BY SOURCE`): the rows that are missing are read by the `MERGE` itself, from the partition of its source (§8). The strategies of ADR-0009 stand, and so does that every delete is soft. [ADR-0008](0008-layer-responsibilities.md): the guard of the `MERGE`, `source.updated_at >= target.updated_at`. A change is applied where its order is after that of the row, and the order is that of the source and then the version of Bronze (§3, §4). [ADR-0010](0010-concurrent-write-conflict-handling.md) §3: the engine puts the partition of the writers of a table in the condition of a `MERGE` whatever column it is. It does so for `_source_id`, and for no other (§7). [ADR-0025](0025-the-schema-policy-of-a-source.md), Consequences: a stream of the change data as the way preferred through a widening of Bronze. Silver reads ranges of versions, and reads all of Bronze where a range cannot be read (§2). |
| **Amends** | [ADR-0005](0005-batch-wal-and-idempotent-writes.md) §6 and ADR-0010 §5: the settings that name the transaction of a `MERGE` are set just before it and always taken off after it (§5). ADR-0025 §11, a batch with no rows writes nothing: a whole snapshot with no rows leaves a commit in Bronze, of its transaction alone (§8), and every batch of Silver is a commit of its table (§6). [ADR-0007](0007-metadata-format.md) and [ADR-0021](0021-operator-actions-and-backfills.md) §3: what a run into Silver is refused for, and the reset of the state of Silver (§13). |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0006](0006-source-leases-with-epoch-fencing.md), [ADR-0013](0013-application-security-baseline.md), [ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0020](0020-the-watermark-of-an-incremental-load.md), [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md), [ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md), [ADR-0027](0027-a-field-within-a-struct-follows-the-policy-as-a-column-does.md) |

## Context

Up to P9 a source ends in Bronze. What Silver is was decided at Phase 0: one row for each key, typed, with the names normalised, the deletes marked and the personal data hidden (ADR-0008); read from Bronze by the versions of its table, since with several writers the number of a batch is not the order of its commit (ADR-0005 §5, ADR-0010 §4); written by a `MERGE` that is idempotent by two settings of its session, "to be verified in P10" (ADR-0005 §6); with the deletes of ADR-0009; and with the writers of one table kept apart by its partitioning (ADR-0010 §3). The configuration of a source says what Silver needs of it since P3 (`keys`, `deletes`, `columns.<name>.pii` and `.silver.mask`, `targets.silver`), and a lease, a sequence and a state have a layer since P4. Nothing reads Bronze.

Seven open items of the discovery (§20) wait for it: the rows of a table that was emptied, which a full load does not write; Silver made for images of rows and for events of change alike; a run into Silver that nothing refuses for a breaking change; a write that meets a real conflict of Delta; the ranges of versions that a widening of Bronze cuts; the personal data of a column that nobody declared; and the fields of an object of JSON that differ only in their case, which leaves P10 with this ADR (Consequences).

### What Delta 4.4.1 does (P10.1)

Pinned with no code of the engine by `DeltaMergeContractSpec`, `DeltaChangeDataContractSpec` and `DeltaReplaceWhereContractSpec`; the discovery (§20) has each fact at length. Those that this decision turns on:

- **The transaction of a `MERGE`.** A `MERGE` in a session that names a transaction by `spark.databricks.delta.write.txnAppId` and `txnVersion` has it recorded in the commit of its rows, and the table knows it as it knows the one of a write. One whose transaction the table has is not committed. One that changes no row commits its transaction all the same, with no file. A `MERGE` whose transaction another commits under it fails with `ConcurrentTransactionException`.
- **The settings stay in the session.** Every write of the session after them takes them, an append by a writer with no option among them, and is then recorded under the transaction of the `MERGE`, or not written at all. A writer that names its own by its options is recorded under its own. `txnVersion.autoReset.enabled` takes the version off and leaves the sequence, which is half a transaction, and half a transaction merges nothing. The transaction is that of the session of the table of the `MERGE`, whichever is active on the thread.
- **The change data of a table of appends** is its rows, each with the version of its commit, with nothing more written for it. A read of a range of versions opens the files that the commits of the range added, and reads the commits of the range from the log, and no other of either. It is turned on for a table that is there by `ALTER TABLE`, in a commit of the metadata and of the protocol.
- **The ranges that are not read:** one that starts before the commit that turned change data on (`DELTA_MISSING_CHANGE_DATA`), one that starts before the first commit that the log keeps (`DELTA_LOG_FILE_NOT_FOUND`), and one that starts before a widening of a type (P9.1), each even where it ends before. A commit with no file gives no change and fails no read, and is in the log with its transaction.
- **A read has the schema of the table as it is when it is made**, and not that of its range: a range that ends before a column was added has the column, with nothing in it.
- **A `MERGE` with the partition of its rows as a literal in its condition** is failed by no write to another partition. Without the literal any write to its table fails it, an append too (`ConcurrentAppendException`). A write to its own partition fails it always.
- **A `MERGE` with a clause for the rows that it was not given** reads every partition and writes again every file that has such a row, whatever its conditions say: any write to the table fails it, and it fails the `MERGE` of another source. A `MERGE` with no such clause, given the rows of its partition that are missing, which it reads from the table itself, reads and writes its partition alone; that read is made when the `MERGE` is run, and is checked as what the `MERGE` reads of its table is.
- **Columns that the table does not have.** Not told to evolve its schema, a `MERGE` of all the columns of its rows leaves them out without a word. Told to (`withSchemaEvolution`), it adds them in the commit of its rows. A column added to a table fails the `MERGE` that it is committed under (`MetadataChangedException`), of whatever partition.
- **An overwrite of the rows of one partition** (`replaceWhere`) under `txnAppId` and `txnVersion` is one commit, not made twice, which takes no row of another partition and makes the table that is not there. With `mergeSchema` it adds a column, or widens one in a table with type widening. It gives its table no other schema; an overwrite of the whole table does.

## Decision

**The Silver of a source is a sequence of its own, `<source_id>/silver`, run by the engine that runs its Bronze. It reads Bronze by the versions of its table, a range of them or all of it, and keeps in its table one row for each key: the last change of the key, by an order that every change has. Each of its batches is one commit of that table, under the transaction of the batch.**

### 1. A sequence of its source, run by the same engine

- **The sequence is `<source_id>/silver`** (ADR-0005 §2): its lease, its epoch, its batches and its state, beside those of `<source_id>/bronze`. The two run at once. One appends to Bronze, and the other reads Bronze as it was at a version.
- **The protocol is that of ADR-0005 §3, in the engine that Bronze has.** A sequence brings two things to it. What it reads: Bronze, by a connector of the engine's own, whose plan is a range of versions or the whole table and whose progress is a version (§2). And how it writes: an append, for Bronze; a `MERGE`, for a range; an overwrite of the rows of a source, for a rebuild (§9). The lease, the write-ahead log of batches, recovery, the retries, the exit codes and the actions of an operator are the ones that there are.
- **`run <source> --layer silver` runs it**, up to the last version that Bronze had at its first plan. `run <source>` is Bronze, as it was, and no command runs both. A source with no `targets.silver` has no Silver to run, and is refused (4).
- **The engine is made to take a sequence of any layer before anything of Silver is written** (P10.5), with nothing of what Bronze does changed, shown by the specs of the engine, whole.

### 2. Silver reads Bronze by its versions: a range, or all of it

- **The cursor is the version of the table of Bronze up to which the changes of the source are in Silver.** It is the state of the sequence (`source_state`, with the layer `silver`), and the commit of a batch moves it to the upper end of its plan, in the transaction of ADR-0005 §3, step 7. ADR-0005 §5 and ADR-0010 §4 stand.
- **A plan is one of two, fixed when it is written.**
  - **A range, `(from, to]`:** `from` is the cursor, and `to` the last version of Bronze when the batch is planned. It is read as change data, from `from + 1` to `to`, both in it, for the rows of the source. In a table of Bronze that several sources write the range has the commits of them all, and the cursor of a source moves over them.
  - **A rebuild:** all that Bronze has of the source at the version `to`, read from the table at that version, which takes the place of the rows of the source in Silver (§9).
- **A plan is a rebuild where there is no cursor**, for the first plan of a source and after a reset (§13), **and where the range cannot be read**: change data was not on at its first version, a type was widened within it, or the log no longer keeps one of its commits. It is told when the batch is planned, from the log of Bronze and from the schema of the table at the two ends of the range. The plan of a rebuild says which of the two it is, with its cursor where it has one: that decides what the rebuild keeps (§9).
- **A range that is planned and can no longer be read is given up.** The log of a table keeps its commits for thirty days, and a batch may be planned and not run for longer. The run gives it up as ADR-0018 has it, with nothing of it in its tables, and the next run plans a rebuild.
- **Change data is turned on by the writer of Bronze, for a source that has `targets.silver`:** by the write that makes its table, and for a table that is there by `ALTER TABLE` before its next batch, where the table does not have it, naming its base (ADR-0026 §6), as type widening is turned on (ADR-0025 §4). A table whose source has no Silver pays nothing. The engine never turns it off, and nothing else of how Bronze commits changes.
- **The rows of a plan do not change; its columns may.** A read has the schema of Bronze as it is when it is made. A batch that is run again after Bronze took a column has that column, with nothing in the rows of before, and Silver follows it as it follows any column (§12).
- **Lineage** (discovery §6.4): a batch of Silver records the versions of Bronze that it read (`ingestion_batch.input_bronze_versions`, there since P4) and the version of Silver that it wrote. Each row says the version of Bronze of its last change (§4).

### 3. A change of a key, and its order

- **What Silver applies is a change of a key:** the key, an order, a kind, an upsert or a delete, and for an upsert an image of the row. A row of Bronze is an upsert, and a delete where its source marks it deleted (§8). A key that a whole snapshot does not have is a delete. Events of change, with CDC, would be another mapping to the same model, with the kind that each event says. This closes the item of §20 on the two kinds of Bronze.
- **The key is `keys` with `_source_id`**, as the configuration has it since P3.
- **The order has two parts, compared in this order:**
  1. **The order of the source, where it has one:** the value of the watermark column of the image, which is a timestamp (ADR-0020 §1). A full load and a source of files have none. With CDC it would be the LSN.
  2. **The version of Bronze at which the batch of the image was committed.** In a range it is the version that the change data gives each row. In a rebuild, where no change data is read, each row of Bronze says its run (`_run_id`), a run writes one batch, and the version of its commit is read from the log of the table, where each commit of a batch says its run, for as long as the log keeps it, and after that from what the batch recorded when it was committed (`ingestion_batch.outputs`).
- **An image with nothing in the watermark column has no order of the source, and none is before any.**
  - Its source reads no such row: a row whose watermark column is null is in no window, and the column is never read as text (ADR-0020). So such an image is of another time of the source in the same table of Bronze, as a full load before the source was given a watermark, which a rebuild with no cursor reads.
  - It is not set apart. It is of the rows that no window will read again, so Silver would lose them at the change, and they may be more than `quality.max_rejected_ratio` allows, with nothing for an operator to do about it.
  - It is before every change of its key that has an order of the source, whatever their versions, and among those that have none the version of Bronze says. That is the order of every row of a source with no watermark, so every source has one comparison.
  - An image with none that was read after one that has an order is not applied, and its row keeps the values of before. The run says how many images it took with none.
- **Not the number of a batch,** which orders the batches of one sequence and says nothing of a chunk of a backfill beside a batch of the regular sequence; **nor `_ingested_at`**, which is a clock of the engine.
- **A batch gives one change for each key: the last, by this order.** Two changes of a key with one order, two rows of one commit with no order of the source or with the same one, cannot be told apart: one is taken, the same at every run (by the file of the row, and then by its values), and the run says how many keys it chose for.
- **A row whose key has nothing in it, or whose key or order cannot be typed, is set apart** (§10). An order that cannot be typed is a value that is there and is no timestamp.

### 4. One row for each key: the guard

- **A row of Silver keeps the order of the last change applied to it**, in two columns of the engine: `_source_order` and `_bronze_version`.
- **A change is applied where its order is after that of the row, and nowhere else.** An order of the source that is none is before any, on either side (§3). An upsert makes the row its image, and a row that was marked is back. A delete marks the row, `_is_deleted`, with the moment that the engine marked it, `_deleted_at`, and leaves its values. A key that the table does not have is inserted. No row is taken away.
- **So late data changes nothing that is newer, and a change is applied once.** Each change has an order of its own, and the comparison is strict. ADR-0008 has `>=` on the one column that it compared, where the same value had to pass.
- **An image that Bronze read again is a later change of the same values**, by its version, and is applied: its row is written again as it was. A source with a `lookback` writes its last stretch again at every range.

### 5. The transaction of a `MERGE` is named just before it, and always taken off after it

- **The two settings are set on the session of the run just before the `MERGE` is run, and both are taken off when it returns:** committed, skipped because the table had it, or failed. Nothing else is written in the session between the two.
- **`txnVersion.autoReset.enabled` is not used.** It leaves half a transaction in the session, which fails the next `MERGE`.
- **Every other write of a run names its own transaction by its options**, as since P5: the quarantine, and a rebuild.
- **A run has a session of its own** (ADR-0005 §6, ADR-0010 §5), and the table of the `MERGE` is made from it.
- **The test:** after a `MERGE` of the engine, and after one that fails, an append with no option in the same session leaves a commit with no transaction, and a second `MERGE` of the session under the next number is written.

### 6. Every batch of Silver is one commit of its table

- **A range is one `MERGE`, whatever it holds.** Where no row of it is of the source, or no change of it is after the row that the table has, the commit is of the transaction alone, with no file. The engine does not look first whether there is anything to merge. Delta commits the transaction of a `MERGE` that changed nothing in any case (P10.1), and whether a range changes anything is not known until its rows are compared with the table.
- **So the table is asked for every batch**, as recovery asks it (ADR-0005 §3, step 2), and every batch of Silver has a version of its table: the cursor moves by a commit that is made once.
- **Bronze stays as it is:** a batch with no rows writes nothing (P5.8), but for the whole snapshot of §8.
- A rebuild is a commit always, since it takes rows away (§9), and so is a reconciliation that finds nothing.

### 7. Several sources of one table

- **The condition of a `MERGE` names the partition of its source as a literal, `_source_id`,** where the table is partitioned by it. Its sources then write at once without meeting (P10.1).
- **A table that several sources write and that is partitioned by a key alone has no such literal.** The values of a key are known only once the rows are read. The `MERGE`s of its sources meet as conflicts, which are retried (ADR-0010, ADR-0022). Such a table is valid, as since P3, and the reference says what it costs.
- **A conflict is retried from step 2 of ADR-0005**, on a fresh snapshot, within the budget of the run. A `ConcurrentTransactionException` is not: it goes to recovery (ADR-0010 §1).

### 8. Deletes

Every delete is soft, and a later upsert of the key brings the row back (§4).

- **A column of the source that marks a row** (`deletes.strategy: deleted_flag`): an image whose column says so is a delete, with the order of the image. The column is a boolean, which says so by `true`, or a date or a timestamp, which says so by having a value, as Silver types it (§10): a column that is text in Bronze is declared one of them. A column of any other type is refused, since a text `false` would mark its row.
- **A full load: what its last snapshot does not have.** Each batch of a full load is the whole of its source. The rows of the source in Silver that are not marked, and whose key the last snapshot of the range does not have, are deletes, at the version of that snapshot. The snapshots before it in the range give their images, and mark nothing.
- **A snapshot with no rows is a commit of Bronze.** A batch that is a whole snapshot and has no rows appends nothing under its transaction: a commit of the transaction alone, with no file and no change of the schema (P6.2). It is what says to Silver that the table was emptied. Only for a plan that its connector says is the whole of its source (`wholeWhenRead`), and for a table that is there; any other batch with no rows writes nothing, as since P5.8. Which batches a range has is read from the log of Bronze, where a commit with no file has its transaction.
- **An incremental load with no such column: reconciliation** (`deletes.strategy: key_reconciliation`). `reconcile-deletes <source>` is a run of a kind of its own, `reconcile`, which plans one batch of the Silver sequence of the source, under its lease, so that no range is merged beside it. It is no action of an operator: whoever schedules the source runs it at the pace that its deletes need (ADR-0009).
  - It reads the keys that the source has, and nothing else, in one statement, in a session that writes nothing and with every name quoted (ADR-0013 §1), after it asks the source its clock, `T`.
  - The keys read are given the names, the types and the masks that the keys of Silver have, and are then compared.
  - **A row of the source in Silver that is not marked, whose order of the source is before `T − safety_margin` or is none (§3), and whose key is not among them, is marked,** and has that moment as its order of the source from then on. The margin is that of the load (`load.watermark.safety_margin`), and it supposes what ADR-0020 §3 supposes: a transaction of the source that has taken its timestamp commits within it. A key that such a transaction is writing while the keys are read is not among them; its image is after the mark, and brings the row back with its values.
  - **A row that is marked, and whose key is among them, is back, with the order that it has,** which is that of its mark. The image that the source wrote when the key came back is after it, and is applied when it reaches Silver, which is behind Bronze, as Bronze is behind the source.
  - So an image that waited in Bronze from before a mark does not bring its row back, and one after it does.
  - Its plan names no range: run again, it reads the keys again, at the clock of then. What it marks is true of the source at the `T` that its commit records.
  - **The tests** (P10.9): a key that is deleted, marked, written again and reconciled again before its image reaches Silver has the values of that image once it does; and a key written by a transaction that is open while the keys are read, and that commits within the margin, is back by its image.
- **The rows that are missing are read by the `MERGE` itself.** What the `MERGE` is given is the changes of the batch and, with them, the rows of the partition of the source that are missing, read from the table by what it is given. It reads and writes that partition alone, and the read is its transaction's (P10.1). No `MERGE` of the engine has a clause for the rows that it was not given.

### 9. A rebuild

- **It is what the ranges would have left.** The rows of the source in Bronze at the version of the plan give one change for each key, the last by §3, with the deletes of a column that marks and of the last snapshot (§8).
- **It overwrites the rows of its source, under the transaction of the batch,** by the options of a write. In a table that several sources write, the rows where `_source_id` is the source's (`replaceWhere`). In a table that its configuration gives to one source, the whole table, which is refused where the table has rows of another source.
- **It makes the table that is not there,** partitioned as its source says.
- **What a reconciliation marked is not in Bronze, and why a plan is a rebuild decides what becomes of it** (§2).
  - **A rebuild from a cursor keeps it.** Its range could not be read: Bronze was widened, its log was cleaned, or change data was turned on late. Nobody asked for the rebuild, and nothing of the configuration by which Silver is made has changed since its rows were written, or the run would have been refused (§13): the keys, their masks and the key of `hmac` are the same.
    - For a source of `key_reconciliation`, every row of the source that the table has marked was marked by a reconciliation, since the strategy is of that configuration too.
    - Each is read from the rows that the rebuild overwrites, and is a delete of the rebuild, with the order and the moment that its row has (`_source_order`, `_bronze_version`, `_deleted_at`). By the guard of §4 it marks the row that Bronze gives for its key, where no image is after it.
    - A marked row has the values of the last image that Bronze has of it, which may be one that came after the mark and was older than it. A row that a reconciliation brought back is live by what Bronze has, with the order of its last image.
  - **A rebuild with no cursor keeps none of it.** After a reset the keys, their masks or the strategy may be others, which is what a reset is for, and the rows that the table has cannot be matched with those that the rebuild makes. The rows that a reconciliation marked are back until the next one marks them, and for a source of `key_reconciliation` the run says that it is to be reconciled.
  - **The tests:** a source that was reconciled, and whose Bronze is then widened, has after its rebuild the rows marked that were, each with its order and its moment, and an image after a mark brings its row back (P10.9). The same source after `reset-state --layer silver` has them all back, and its run says so (P10.10).
- It reads all that Bronze has of the source.

### 10. Types, names, and the rows that cannot be typed

- **A column has the type that its source declares for it:** `columns.<name>.silver.type`, one of `string`, `boolean`, `int`, `long`, `double`, `decimal(p,s)`, `date` and `timestamp`, with `columns.<name>.silver.format` for the last two. No type written as Spark writes it, and no expression. Validated with the rest of the configuration, with no connection.
- **A column with no type declared keeps the one that it has in Bronze:** text stays text, a column of a database or of Parquet keeps its type, and a struct, an array and a map are taken as they are.
- **A value that is there, and whose cast gives nothing, is a failure of the cast,** and its row is set apart: to the quarantine of Silver of the source, `_quarantine/silver/<source_id>` (discovery §13.4), with the row of Bronze whole, the version that brought it, and the column and the type that failed (`failed_cast`). A row whose key has nothing is set apart too (`missing_key`). Never a value in a log. `quality.max_rejected_ratio` holds for a batch of Silver as for one of Bronze: more than it allows, and the batch is not committed (5). `quarantine --layer silver` reads it.
- **Names are in `snake_case`,** at the top level, by a function of the name alone. Two columns that come to one name fail the run (4), which names both, and so does one that comes to a name of the engine's; the way on is a rename in Bronze (`schema.renames`). Those that a file names are refused when the configuration is validated. The configuration names a column as Bronze has it, everywhere.
- **The columns of the engine in Silver** are `_source_id`, `_source_order`, `_bronze_version`, `_is_deleted`, `_deleted_at`, and the `_run_id` and `_batch_seq` of the batch of Silver that last wrote the row. The four that are new are names that no column of a source may have. The other columns of the engine in Bronze are not taken, `_rescued_data` among them.
- **What a format of a country writes otherwise** (`12,5`), and any rule beyond a type and a format, is not the framework's: such a value is set apart.

### 11. Masks, and the columns that Silver takes

- **`hmac` is HMAC-SHA256 of the value as text,** computed in a function of the engine with a key that the profile gives by reference (`masks.hmac_key`), asked for when a run starts if a source that it runs has such a mask. The column becomes text. The key is no literal of a plan of Spark, so it is in no log and on no page of its UI, which a test holds. It is pseudonymisation: the same value gives the same text, so the column still joins, and it is personal data still.
- **The key is read when the command starts, before anything else is:** before the session of Spark, any connection, the lease and the plan. A key that cannot be read, and one of fewer than 32 bytes, which is what RFC 2104 asks of a key of this hash, end the command (4) by the name of its reference, with nothing read and no run recorded, as a configuration that is not valid does.
- **A fingerprint of the key is kept with what the key masked.** It is the HMAC-SHA256, with the key, of a fixed text of the engine's: it says of the key no more than the text of any masked value does. The plan of each batch of a source with such a mask has it, and the state of the sequence has that of its last batch, with its cursor. It is of the sequence and not of the table, since the sources of one table are made again one at a time. A run with a key of another fingerprint is refused (§13).
- **`redact` leaves nothing in the column,** which keeps its type.
- **Refused when the configuration is validated:** `redact` on a key, and any mask on the watermark column, whose value is the order of the row. A key under `hmac` is a key.
- **`targets.silver.columns` says which columns Silver takes:** `all`, the default, or `declared`, the keys and the columns that the source names under `columns`. With `all`, a column that the source adds, and that nobody declared, reaches Silver with no mask. This closes the item of §20 on the personal data of a column that the configuration does not declare.
- **The sources of one table declare the same type for a column of the same name in Silver,** validated as their partitioning is: text under `hmac`, and otherwise the type that each declares. The format is each source's own, since it is of how its text is read, and two sources that write their dates in two ways give one column of dates.

### 12. Columns that Bronze adds, and a table that changes under a write

- **The rows of a write are compared with the table of Silver before it,** by a decision with no I/O, as those of Bronze are (ADR-0025 §1).
  - A column that the table does not have is added, in the commit of the rows: the policy of the source was applied in Bronze, and Silver follows what Bronze took.
  - A column of the table that the rows do not have, as one that another source added, has nothing in them.
  - A type narrower than that of the table is cast to it.
  - A type wider, which only a rebuild meets (§2), widens the table, with type widening turned on first where the table does not have it (ADR-0025 §4).
  - Any other type is a permanent failure (4), which names the column and the two types, but in the rebuild of a table of one source, which writes the table with the schema of its rows (§13).
- **A `MERGE` is told to evolve its schema only where the decision adds a column,** and an overwrite is given `mergeSchema`, or the schema of its rows, only where the decision changes the table. Never the setting of the session. Told always, Delta would decide what the engine did not, a type among it.
- **The write names the version of the table that its rows were compared with** (ADR-0026). A table that changed since, by a refusal of the LogStore or a `MetadataChangedException`, is compared again: a conflict within the budget of the run (3 when it runs out), counted in `write_conflicts`.
- **The change is recorded in the commit of the rows,** by names and types (ADR-0025 §11).

### 13. A configuration that Silver cannot follow

- **Silver is made from Bronze by a part of the configuration of its source. Where that part changes, the rows that Silver has were made by another.** It is: `keys`; `load.mode`, which says whether a batch is a whole snapshot; `load.watermark.column`, whose value is the order of a row; `deletes`; the type, the format and the mask of a column; `targets.silver.columns`, and under `declared` which columns are named; the table of Silver and its partitioning; and the table of Bronze and the lake, since the cursor is a version of that table.
- **A run into Silver is refused for such a change** (4), against the configuration of the run that last moved the state of the sequence, as a run into Bronze is for its own (ADR-0007). It names what changed and the way on. This closes the item of §20 on a run into Silver that nothing refuses.
- **The way on is `reset-state --layer silver`,** the action of ADR-0021 §3 on the sequence of Silver: it forgets the cursor, under the lease, with who asked and why, and is refused while a batch is planned. The next plan is a rebuild with no cursor, which leaves no row made by the old configuration, and no mark of a reconciliation (§9). The numbers of the sequence go on.
- **A key of `hmac` that is not the one that masked the rows is refused too** (4). The same value would have another text, and what joined would no longer join, with no word of it. A run of a source with such a mask is refused where the fingerprint of its key (§11) is not that of the state of its sequence, or of a batch that is planned. It names the two ways on: the key of before, or `reset-state --layer silver`, after which the rebuild masks every row of the source with the key of now and the state has its fingerprint. It is detection, and no rotation: the sources of one table are refused, and made again, each for itself, and between the first and the last the table has the texts of two keys (discovery §20).
- **A type in a table that several sources write.** No overwrite of the rows of one source gives a table another type (P10.1). A change that is a widening is made by the rebuild of each source. Any other is refused by the rebuild (§12), and the way on, which the refusal names, is another table for those sources.
- **A mask declared late** hides the column from the rebuild on. The values of before are in the history of the table until it is vacuumed (P12 has the procedure).

## Alternatives

- **A stream of the change data, with `Trigger.AvailableNow`** (preferred on 2026-11-28, ADR-0025). It reads through a widening with no setting of Delta's own. But it has no upper end: it takes the last version when it starts, so a plan would not say what a batch reads, and a batch run again would read more than was planned. It reads in batches of its own, several commits for one plan. Its checkpoint is a second state beside the control plane. And its failures come wrapped in an exception of the stream, outside the classification of ADR-0022.
- **A range split at a widening**, the part before it read with the schema of a version, by a setting internal to Delta. It saves a rebuild, which a widening causes once. Left to E3, to be measured.
- **Row tracking, with the version of the commit on each row**, as the cursor. One way to read for a range and for a rebuild, and an exact version for ever. It changes how Bronze commits, which the stress runs verified as it is. Left to E3.
- **A service of its own for Silver.** A second copy of recovery, the retries, the leases, the exit codes and the actions of an operator.
- **`WHEN NOT MATCHED BY SOURCE`, with the partition as its condition** (ADR-0009). It marks the right rows, and reads and writes again every partition of the table (P10.1): in a table of several sources each snapshot would cost the whole table, and fail the writers of the others.
- **The rows that are missing found by a read before the `MERGE`.** Another transaction, which nothing checks against the `MERGE`.
- **`WHEN NOT MATCHED BY SOURCE` where a table has one source.** Two ways to mark a delete, and the one that a table would change to when a second source comes.
- **A `MERGE` told to evolve its schema always.** One way for every `MERGE`, and Delta free to change what the engine did not decide.
- **`ALTER TABLE … ADD COLUMNS` before the `MERGE`.** Two commits, the first under no transaction: a run that dies between them leaves a column that no rows came with.
- **Nothing written for a range with nothing in it,** as a batch of Bronze with no rows. The engine would have to learn whether a range changes anything before it merges it, by a read of the table that the `MERGE` makes again, and a batch of Silver would or would not be in its table.
- **The batches of a range asked of the control plane.** A batch that is in Bronze and still planned, left by a run that died, would be passed over for ever. The log of the table has every commit.
- **The order by the number of the batch, or by `_ingested_at`** (§3). **`>=` as the guard** (ADR-0008): a change that was applied would be applied again.
- **The clock of the source, `T`, as the order of a mark, and of a row that a reconciliation brings back.** An image written before the keys were read, and merged after, would be older than its row and never applied: a key that came back would keep the values of before it was deleted, and one written by a transaction still open would stay marked.
- **A rebuild that never keeps what a reconciliation marked.** One kind of rebuild. A widening of Bronze, or a log that was cleaned, would bring the deleted rows of a source back until its next reconciliation, with nobody having asked for it. **One that always keeps it,** after a reset too: wrong where the keys or their masks changed, which is what a reset is for. **A reconciliation chained to the rebuild that follows a reset** would close what is left of the gap, and have a run into Silver need the source.
- **The keys of a reconciliation written to Bronze,** as snapshots of keys. A rebuild would then have them. Bronze would hold rows that are no rows of the source.
- **An image with no order of the source set apart,** as a row with no key is. Strict, and one rule for what cannot be ordered. The rows of a source that had no value in the column while it was loaded whole would leave Silver when it is given a watermark, and no window brings them back. **None as after any:** such an image would hold its row against every change that the source stamps. **The version of Bronze alone where either has none:** no order, since three changes can then each be after another.
- **`sha2` of the key and the value, in SQL.** The key would be a literal of the plan, in the logs and on the UI of Spark.
- **The fingerprint of the key as a property of the table of Silver.** One place, which a reader of the table sees. In a table of several sources, the rebuild of the first after its reset would give the table the fingerprint of the new key, and the runs of the others would be taken with it over rows of the old one. **No fingerprint,** the key being of the deployment: a key that changes by mistake breaks every join across the change, and nothing says so.
- **A type written as Spark writes it, or an expression of a cast.** A language in the configuration, and a rule of the business one step away.
- **The partition of a key as a literal, from the values of a batch.** A pass over the rows before the `MERGE`, and a condition as long as its values are many. A candidate.
- **`_source_id` required in the partitioning of a table of several sources.** It would bound every write of Silver, and refuse the configurations that ADR-0010 §3 took.

## Consequences

- **What is superseded and amended** is in the header. ADR-0009 keeps its strategies, ADR-0008 its layers, and ADR-0010 its classification and its partitioning.
- **Limits, written:**
  - Silver holds what a row is now, and no history (SCD2 is E7).
  - A delete found by reconciliation is seen at the next one, and at the one after where its row was changed within `safety_margin` of the read of the keys: the image of that change is after the mark. A transaction of the source that is open for longer than the margin across the read of the keys may leave a row marked for a cycle, and back then with the values of before, until its next change.
  - A rebuild after a reset brings back the rows that a reconciliation marked, until the next one, and says so. Any other rebuild keeps them.
  - Two changes of a key with one order: one is taken, the same always, and counted.
  - An image with nothing in the watermark column is the oldest of its key. One read after an image that has an order, in a full load of before, is not applied, and is counted.
  - A key of `hmac` that changes is found, and not rotated: each source is reset and made again, and a table of several has the texts of two keys meanwhile.
  - Names, types and masks are of the top level. An object of JSON stays text, and a struct is taken as it is.
  - The quarantine of Silver holds the row of Bronze with no mask, for whoever may read Bronze.
  - With `targets.silver.columns: all`, a new column of personal data is in Silver with no mask until somebody declares it.
  - A rebuild reads all that Bronze has of its source. In a table of Bronze that several sources write, a range reads the commits of them all, and each of their Silvers makes a commit for what the others wrote.
  - An image read again, by a `lookback`, writes its row again.
  - A full load has to be the whole of its source: a part of it would mark the rest as deleted.
  - Keys of two sources of one table are two rows: `_source_id` is part of every key.
  - In a table that several sources write, a type that is no widening needs another table. One partitioned by a key alone has `MERGE`s that meet.
  - `_source_order`, `_bronze_version`, `_is_deleted` and `_deleted_at` are names that a source can no longer have, in Bronze either.
  - A batch of Bronze whose commit neither the log nor its record has at a version, one written by a run that died and finished after the log let it go (ADR-0005, as built P5.10), is ordered in a rebuild where its number puts it in its sequence. Beside a backfill it may then be put before an image committed before it, for images of one key with one value of the watermark column.
  - Silver is behind Bronze by its cursor (the metric is P11's).
- **The fields of an object of JSON that differ only in their case** (§20) are no longer P10's: Silver reads no object as a struct. They are a candidate, with the typing of an object.
- **Left out, each where the discovery has it:** the literal of a partition that is a key, a bound on the deletes of one snapshot, a policy that refuses two changes of one order, masks by type and the rotation of the key of `hmac`, and a change that is skipped where its values are those of the row (candidates, §20); the cost of a `MERGE` and its pruning (E3); `OPTIMIZE` beside a `MERGE`, the parallel runner and the metrics of a conflict (P11); a command of erasure (P12 has the procedure).
- **Streaming** (discovery §12.4) is closed off by nothing here: a stream of Bronze into Silver would be the same transformation and the same `MERGE`, run for each batch of the stream.
- **The items of §20** that this decides are closed by the parts that build them (discovery §17, P10).
