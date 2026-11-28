# ADR-0025 — A read is held to its table by the schema policy of its source, and a change is made in the commit of its rows

| | |
|---|---|
| **Status** | Accepted (P9.2, 2026-11-28) |
| **Supersedes in part** | [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md) §1, the row of a conflict that asks for a re-plan: tried once on the table as it is now, and then permanent. A conflict whose new table the policy of the source takes is retried within the budget of the run, and one whose table it refuses is permanent at once (§10). With it, the reaction of [ADR-0010](0010-concurrent-write-conflict-handling.md) §1 to `ProtocolChangedException`, "retry once", is the same. |
| **Amends** | [ADR-0008](0008-layer-responsibilities.md): Bronze renames nothing, but a source may give a column of its own another name in Bronze, by its configuration (§5). It is an alias of a name, and changes no value. |
| **Related** | [ADR-0005](0005-batch-wal-and-idempotent-writes.md), [ADR-0013](0013-application-security-baseline.md), [ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), [ADR-0023](0023-a-file-that-cannot-be-read.md), [ADR-0024](0024-the-dialect-and-the-encoding-of-a-source-of-csv.md) |

## Context

A source says what is done when it does not look as it did (`schema`, discovery §10, P3): `on_new_column` (`add`, `rescue`, `fail`), `on_missing_column` (`null`, `fail`), `on_type_change` (`widen`, `fail`) and `renames`. By default `add`, `null`, `fail` and no renames. P3 reads and validates the policy, and nothing applies it.

Up to P8 a write changes no schema. `BatchAppend` writes with `mergeSchema` off, so a column that the table does not have, another type, or a name that Delta refuses is refused by Delta as a permanent failure (4), with the batch left planned for every run to fail on again (§20, from P4.7). So are what a batch of files has that no file has alone: files of CSV whose headers differ, fields of JSON that differ only in their case, files of Parquet with one column of two types. Rows that lack a column of the table are taken, with nothing in it. A conflict that asks for a re-plan is tried once, and is then permanent (ADR-0022 §1), until the policy is there to be looked at again.

### What Delta 4.4.1 does (P9.1, `DeltaSchemaContractSpec`)

- **The changes of a type that it takes**, by `mergeSchema` on a table with `delta.enableTypeWidening`: a byte, a short or an int to any wider integer, to a double, or to a decimal with ten digits before its point, and a long to a decimal with twenty; a float to a double; a decimal to one with no fewer digits before its point, nor after it; each of them inside a struct, an array or a map. A date to a timestamp without a zone only where the table has the feature `timestampNtz` too, and otherwise a `DeltaTableFeatureException`, which is no `AnalysisException`. Every other change is an `AnalysisException` that writes nothing: a long to a double, an integer to a float, a date to a timestamp with a zone, one timestamp to the other, any narrowing, and any change of kind.
- **Without the feature, `mergeSchema` widens a byte or a short to an int all the same**, and records nothing of it.
- **Delta casts no row to its column.** A type narrower than its column is refused, with `mergeSchema` or without it, but for a byte or a short to an int.
- **Turning the feature on.** No option of a write does it for a table that is there. `ALTER TABLE … SET TBLPROPERTIES` does, in a commit of its own, of the protocol (readers 3, writers 7, `typeWidening` among the features of both) and of the metadata. Set where it is set already, it commits the metadata again. The Delta documentation adds that "only clients that support this table feature can read and write to the table once the table feature is set", and that the feature is fully supported from Delta 4.0 on ([Delta type widening](https://docs.delta.io/latest/delta-type-widening.html)).
- **Taking it off.** `ALTER TABLE … DROP FEATURE typeWidening` does it in one statement. It writes the files of the old types again, keeps the types, the values and the history, and leaves the protocol at readers 1 and writers 7 with `checkpointProtection`.
- **The commit of rows that change a table.** `mergeSchema` on rows that the table takes as they are commits no metadata. Columns that the rows add go at the end, in the order of the rows, in the commit of the rows. A column of the rows is the column of the table of its name, whatever its case. Rows with two columns whose names differ only in their case are refused. An append of no rows changes the schema all the same.
- **Under a write.** A change of the metadata by another writer fails it with `MetadataChangedException`, whatever the write itself changes. A change of the protocol alone fails no write. `ProtocolChangedException` comes only where both change the protocol, so for the engine only where it turns type widening on (§4). Written again on a column that another widened, rows of the old type are refused until they are cast.
- **Reads by version through a widening.** A read of a version has the types of that version. A batch read of the change data feed whose range starts before a widening fails (`DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA`), even one whose range ends before it, since the read takes the schema of the table as it is now. It reads from the widening on; before it with the schema of a version (`versionAsOf`, under the internal setting `changeDataFeed.allowTimeTravelOptionsForSchema`); or whole with no check (`changeDataFeed.unsafeBatchReadOnIncompatibleSchemaChanges`, internal). Databricks documents the limitation for its sharing of tables, with a read split at the version of the change ([Databricks type widening](https://docs.databricks.com/aws/en/tables/features/type-widening)). In Delta 4.4.1 the split alone does not read the part before the change. A stream of the table, or of its change data, reads through a widening from a checkpoint taken before it, unless it tracks its schema (`schemaTrackingLocation`): then it stops at the widening until it is let through (`allowSourceColumnTypeChange`).

## Decision

### 1. A read is compared with its table

The schema of a read is compared with the schema of its table: the one of the snapshot on which its write commits, at each attempt of the write. No schema of a source is remembered. Nothing new is kept, and the table is what another writer changes, so it is the one thing against which the policy can be looked at again (§10).

- The first batch of a table makes it, whatever the policy says.
- Names are compared case aside, as Spark and Delta compare them (§6).
- The columns of the engine are not compared: they are the engine's, and every row has them.
- *A limit, taken:* in a table that several sources write (fan-in), `on_missing_column: fail` holds each source to every column of the table, the columns that other sources added among them.

### 2. What each value does

| Setting | Value | What a read that is not as the table is meets |
|---|---|---|
| `on_new_column` | `add` | The column is added to the table, at its end, in the order of the read, in the commit of the rows (§11) |
| | `rescue` | The table takes no column of the source. The values of the columns it does not have go to `_rescued_data`, as an object of JSON whose fields are their names, each value as Spark writes it in JSON (a text, for CSV and JSON). A table of types that does not have `_rescued_data` is given it, as the column of the engine that it is |
| | `fail` | A permanent failure (§8) |
| `on_missing_column` | `null` | The rows are written without the column, and Delta has nothing in it |
| | `fail` | A permanent failure |
| `on_type_change` | `widen` | The column is widened to the type of the read, if the change is one of §3, with type widening turned on first (§4). Any other change is a permanent failure |
| | `fail` | A permanent failure, for any change |
| `renames` | | An alias at read, before the read is compared (§5) |

A column of a type narrower than that of its table, by the widenings of §3, is cast by the engine to the type of the table, whatever the policy says. It is no change: Delta would refuse it (P9.1), and every value is kept. Only a source that has types meets `on_type_change`: a table of a database, and Parquet. CSV and JSON are text in Bronze (ADR-0008), and Silver types them (P10).

### 3. The changes of a type that `widen` takes

The widenings that P9.1 shows Delta 4.4.1 to make with every value kept, and with no feature but type widening:

- a byte, a short or an int to any wider integer, and to a double;
- a byte, a short or an int to a decimal with ten digits or more before its point; a long, to one with twenty or more;
- a float to a double;
- a decimal to one with no fewer digits before its point, nor after it.

A change inside a struct, an array or a map is a change of the type of its column. `widen` takes it when the shape is the same (the same fields under the same names, of a struct) and each change inside it is one of the above. A field added or removed inside a struct is incompatible: evolution inside a nested column is not in P9.

Every other change is incompatible, under either value: a long to a double and an integer to a float, which lose digits; a date to a timestamp, with a zone or without, the second of which needs another feature of the protocol, for a source that did not ask for it; any narrowing; any change of kind. It fails as permanent, and names the column and both types. The way on is a rename of the column of the source to a new column of Bronze (§5): the old column has nothing from then on, under `on_missing_column: null`.

Delta's own refusal is still there, behind the decision: a write that Delta refuses for its schema or its features (`AnalysisException`, `DeltaTableFeatureException`) is a permanent failure. It is not left for 70.

### 4. Type widening is turned on by the first widening that needs it

Not when a table is made. A table that never widens keeps its protocol, and every reader of Delta reads it.

- The first write of a source with `widen` that widens a column of a table without the feature turns it on, by `ALTER TABLE … SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')`, before the commit of its rows. It does so only where the snapshot of the table does not have the property: set again, it would commit the metadata again, and fail every write in course on the table (P9.1).
- That commit is not the commit of the rows. A run that dies between the two leaves the feature on and the column as it was. A replay finds the feature on, and widens. The feature on with nothing widened changes no value, only the protocol.
- Every widening turns the feature on, those of a byte or a short to an int among them, which Delta would make without it. There is one way to widen, with one cost, recorded by Delta on the column (`delta.typeChanges`) as well as by the engine (§11).
- *What it costs.* From that commit on, a reader or a writer of the table must support the feature `typeWidening`, on the whole table and not only on the column. Of Delta, the versions from 4.0 on, where it is fully supported: an earlier one may know the feature and still refuse a change that it did not support (Delta 4.4.1's own `DELTA_UNSUPPORTED_TYPE_CHANGE_IN_PREVIEW` asks for 4.0 or higher). Of the other engines, those that support the feature, to be checked against each reader and not assumed. And a table that widened is read by version with the limits of P9.1 (Consequences).
- *Taking it off* is an operator's, by `ALTER TABLE … DROP FEATURE typeWidening`. The engine never does it. The table keeps its types and its history, and a writer is then to support `checkpointProtection`.

### 5. `renames` is an alias at read

`renames` maps a name of a column in the source to its name in Bronze. The read gives the column of the source under its name in Bronze, before the read is compared with its table. It touches no table: no column mapping, and no `RENAME COLUMN`.

- **Several names of the source may go to one column of Bronze**: a source that renamed a column twice, or two sources of one table. A row of a table, or a file, that has two of them at once fails its batch as permanent. It is not set apart (§9).
- **What it is for.** A column that the source renamed (`new_name: old_name` keeps writing to the column that Bronze has); a column of the source under a name of the engine's (§17, P5: the way on is `renames`); a name that a table of Delta cannot have, in a header of CSV or a field of JSON as in a table of a database, which the JDBC connector refuses before a plan today; and a change of a type that is incompatible (§3).
- **The key is free text, and the value a name of the grammar.** The key is a name as the source has it, bounded in its length and with no character of control. The value is a `SqlIdentifier`, and no column of the engine, as in P3. *Changed from P3,* whose comment has the map as "old to new" and its key as a `SqlIdentifier`: the key is the source's name, whatever it was before.
- **A name of the source is never read as an expression** (ADR-0013 §1). It reaches the SQL of a source only quoted, as every name does, and Spark only as the name of a column, never parsed: Spark reads `a.b` as a field of a struct, and the grave accent as a quote. The names that were the way in of P6's tests of injection (`a"b`, `it's`, ``t`ick``, `a.b`, `x--y`, `p/*q`, `'; DROP TABLE canary; --`, `ñandú`, `a|b`, `a\b`) are tested at the read, at the write, in the snapshot of the configuration and in the commit that records the change (§11), where a name is written as JSON.
- *Amends ADR-0008*, which has Bronze rename nothing. An alias changes a name and no value, and is the source's own word for it. The configuration of each run is kept by version (P4), so the name in the source of a column of Bronze is known for every batch.

### 6. Names that differ only in their case

Names that differ only in their case are one column: the fields of the records of a batch of JSON, and the headers of the files of a batch of CSV. Spark and Delta compare names so (P9.1). They take the spelling of the table. This is not a value of the policy: it is always so (§9). A record of JSON that has both spellings is set apart, as `duplicate_field`, as a field written twice is (P8.8b).

Where there is no table yet, the spelling is the one of the first file of the batch, in the order of its plan, that has the column, and in that file of its header or of its first record that has it: the producer's first spelling. The plan fixes the order of its files, so a replay gives the same.

Renames are matched first, by the name exactly as the source writes it, and the names are folded after.

### 7. Within a batch of files

A batch of files is read as one schema before it is compared with its table. That is the read's, and not the policy's:

- **CSV:** files are read by groups of the same header, and the groups are joined by name. A file without a column has nothing in it.
- **JSON:** the fields are folded by case (§6).
- **Parquet:** a column whose files have two types, one a widening of the other by §3, has the wider, and the files of the other are cast. Two types that are not so are incompatible: the batch fails as permanent.

The wider type is then held to the table as any read is (§2). It makes a table that is not there yet, and widens one of the narrower type only under `widen`. Under `fail`, a table of the narrower type refuses the batch, in 4; one of the wider type takes it, the files of the narrower cast, as any read of a narrower type is. *Made explicit with P9.3 (2026-11-28), with each case in `SchemaDecisionSpec`.*

### 8. A source that its policy stops

Under `fail`, and for a change that is incompatible, the batch stays planned and the run ends in 4. Its message names the column, the file where there is one, and the ways on: to change the policy, to declare a rename, and to take the file out of the landing zone, after which ADR-0018 gives the batch up and the next run plans without it. Changing the policy or the renames is enough to unblock a batch that is planned (§9). The source stops by its own choice, the criterion of ADR-0023. This closes the item of §20 on a planned batch that blocks its source, for data that is no file's.

`quarantine`, a value that would set apart the rows of a batch that its policy refuses, is a candidate extension, not part of P9.

### 9. The policy is read from the configuration of the run, not from the plan

ADR-0024 §3 has "what the plan has decides what the rows are; what the configuration has decides what is done with a failure". The reason is the quarantine. The records that a batch sets apart may be written before the process dies, and a replay that read otherwise would leave records set apart by one read and rows of Bronze from another, with counts that do not add up.

The policy and the renames decide neither which records are read nor which are set apart. They give a shape to the columns of the rows of Bronze, which a batch writes at once, in one commit, under its transaction (`txnAppId`, `txnVersion`). The quarantine and the counts do not depend on them. So the policy and the renames are those of the run that writes the batch, and that is what lets a change of them unblock a batch that is planned (§8). Changing them is no breaking change (`ConfigVersion.breakingChanges` does not look at `schema`).

For that to hold, nothing of the policy may move a record between Bronze and its quarantine. That is why a row with two names of one rename fails its batch, and is not set apart; why the folding of case is not a value of the policy; and why the read of CSV by groups of header is the read's (§7).

**The test:** a batch whose quarantine is written, and whose run dies before Bronze (a hook of the engine), is replayed under another policy (`add` to `rescue`, and a rename). The quarantine is the same, Bronze has the new policy, and what was read is what was written plus what was set apart.

### 10. A change of the table under a write

The policy is evaluated against the table at each attempt of the write (§1). After a `MetadataChangedException` that is the table as another writer left it, with the same read:

- **The policy takes it** (a column that the other added is null in these rows; a column that the other widened casts these rows to its type): the write is a conflict like those that ADR-0010 retries, within the budget of the run (ADR-0022 §5), counted in `write_conflicts`. A budget that runs out ends the run in 3, as `conflict`. Run again later, it may pass.
- **The policy refuses it:** a permanent failure, at once, in 4.

A `ProtocolChangedException` comes only to the engine's own commit that turns type widening on (§4), where another writer changed the protocol too. The next attempt looks at the table again, finds the feature on or turns it on, within the same budget.

*Supersedes in part ADR-0022 §1*, which makes such a conflict permanent after one retry. That was right while nothing could tell a table that the source takes from one that it does not. The policy can, and a permanent failure would stop a source of a fan-in each time that another source adds a column that this one takes.

### 11. The change is made, and recorded, in the commit of the rows

- **In the same commit.** The rows are adjusted to the table and what was decided: renamed, folded, cast, rescued, with the columns added that the policy adds. They are written with `mergeSchema` on only where the decision changes the table, and with it off otherwise. Never the `autoMerge` of the session: Delta would decide what the policy did not, a byte or a short widened to an int among them (P9.1).
- **A batch with no rows writes nothing, as since P5, so it changes no schema.** The one commit of no rows is that of a table of a database whose first row went between the probe of the run and its write (P6). Its columns are those of the source's table, which the source has, and the change that it commits is as true as with rows.
- **Recorded in the commit of Delta** (`CommitMetadata`): the columns added, widened (from each type to the other), rescued and missing. Names and types, and never a value. It is atomic with the rows, and exact even when the run dies before its state is committed. No migration of `control` is made. P11 shows it in its views of a commit and its run.
- **The run says it in its summary**, with the same names and types.

## Alternatives

- **A schema remembered for each source**, in the control plane. It is state to keep in step with the table, which other writers change. It cannot be looked at again when the table changes under a write, and a fan-in has several of them for one table.
- **Column mapping**, for renames and for names that Delta refuses. It changes the protocol of every table that uses it, and the renaming or removal of a column is a change that the change data feed and streams read through only with their schema tracked. An alias at read gives what is needed, with no change to the table.
- **Type widening on when a table is made.** Every table would pay for it in its protocol and its readers, and most never widen.
- **A byte or a short widened to an int without the feature**, as Delta does by itself. The protocol would be kept for the most frequent change of a table of PostgreSQL, `smallint` to `integer`. But it is a second way to widen, which Delta does not record on the column, and whose reads by version P9.1 did not pin. One way, with one cost, is kept. To be weighed again if a reader of Bronze without the feature has to be served.
- **The `autoMerge` of the session.** Delta would decide what the policy says.
- **The policy taken from the plan**, as the dialect of CSV is (ADR-0024 §3). Changing the policy would not unblock a planned batch, and §9 shows that the plan needs nothing of it.
- **`quarantine` as a value of the policy.** The policy would move records between Bronze and its quarantine, against §9. A candidate extension.
- **A conflict that asks for a re-plan left permanent after one retry** (ADR-0022 §1). It stops a source that its policy lets through, and asks somebody to look at what needs nothing.
- **The change recorded in a table of the control plane.** Not atomic with the rows: a run that dies between the commit and the control plane loses the record, or records a change that was never made.
- **A name that differs only in its case kept as a column of its own.** Spark and Delta take both for one, and a producer that changed the case of a field would stop its source for what is the same column.

## Consequences

- **The cost of `widen`, as P9.1 pins it.** A table that widened can be read by a reader of the feature `typeWidening` alone. A batch read of its change data feed whose range starts before the widening fails, even one that ends before it. ADR-0005 §5 and ADR-0010 §4 have Silver read Bronze by ranges of versions from the change data feed: how it reads through a widening is P10's to choose, among the ways that P9.1 pins, and is an item of §20. A stream of the change data with `Trigger.AvailableNow` reads through with no setting of Delta's own, and is the one preferred (2026-11-28); it is also the way that a stream of Bronze would take (CLAUDE.md §24). A stream that tracks its schema stops at each widening until somebody lets it through.
- `widen` is never the default. A source that leaves `on_type_change` out has `fail`.
- The decision is a function with no I/O, from the schema read, the schema of the table and the policy to an adjustment or a refusal, in `engine` (P9.3), tested by a table of cases.
- It closes, when built, the items of §20 on a planned batch that blocks its source for data that is no file's, on the fields of JSON that differ in their case, and on the headers of files with names that Delta refuses.
- D-123 changes with P9.5: a conflict that asks for a re-plan is permanent only where the policy refuses the table.
- §14 and §14.1 keep their codes: 3 for a conflict whose budget ran out, 4 for a schema change under `fail`. No new code, and no new name of `error_class`.
- A fan-in under `on_missing_column: fail` needs every source to have every column of the table.

## As built (P9.3, 2026-11-28)

- **The decision is `SchemaDecision.decide`**, in `engine.bronze`, over the types of Spark and with no session. It is given the parts of a read in the order of its plan, the schema of the table with the columns of the engine, which it does not compare, and the policy. It gives the columns of the rows (each with its name and its type in the table, and the names of the read that give it), the columns that are rescued, and the change: added, widened, rescued, missing, and `_rescued_data` given to the table. Or it gives every reason at once, in the order in which each is met, each with the column, where it is and the setting that refuses it.
- **A part says whether each of its rows has every column of it, or some.** A `Part.Whole` is a table, a file of Parquet, or files of CSV under one header, and two of its columns that are to be one refuse its batch: two names that differ only in their case, or two names of one rename. A `Part.Sparse` is records of JSON, where the read is to see that, a record at a time (§5, §6), with the fields in the order in which the records first have them (P9.9).
- **A name that is refused**, the engine's or one that a table of Delta cannot have, is said once, and is not compared as a column after it.
- **The shape of a nested type that `widen` takes:** the fields of a struct under the same names, in the same order; the elements of an array; the values of a map, whose keys keep their type. A key of a map widened is not taken: P9.1 did not pin it.
- **Not yet called by the write**, which takes it in P9.4. Until then it is in `project/unconnected.txt`, with its reason.

## As built (P9.4, 2026-11-28)

- **The rows are shaped at each attempt of a write** (`BatchAppend.appendShaped`), against the table as `DeltaTableTransactions.schemaOf` reads it just before the attempt. `mergeSchema` is on only where the shape changes the table (`SchemaChange.changesTable`). The rows of a quarantine are fixed (`BatchAppend.append`).
- **`BronzeWriter.write` takes the policy of the source**, of the configuration of the run. Its read is one whole part: the columns of the source, apart from the two of the engine that a read gives under their exact names. Each column is cast to its type in the table, the names of the read are coalesced where several are one column, and a column that the read lacks has nothing. A name is given to Spark quoted, and never read as an expression.
- **A refusal is a permanent failure** that names each reason and the ways on: the policy, a rename, and for files the file taken out of the landing zone. Until P9.9 gives a part for each file or group of files, the part is the read of the batch, and the message names the batch, not the file. A sparse part (`Part.Sparse`), which the read of JSON gives from P9.9, is in `project/unconnected.txt` until then.
- **The commit says the change** (`CommitMetadata.schema`: `added`, `widened`, `rescued`, `missing`, `rescued_data_added`), and the run logs it at INFO, by names and types.
- **A `DeltaTableFeatureException` from a write is a permanent failure**, and not a 70.
- **Until P9.6 and P9.7, a column rescued and a type widened are refused** as permanent failures that say that this version of the engine does not do so yet. Nothing is widened, a short to an int among them, and no value is left out, without a word.
- **A column added goes at the end of the table, after the columns of the engine**, where Delta adds it (P9.1).
- *Changed in behaviour:* under the default `add`, a new column of a source is added to its table, where up to P8 it failed the run (4).
- *Found for P9.5:* the snapshot that the shape is made against and the one that the transaction of the write reads may differ, when another writer commits between the two. A column that the other widens in that window makes Delta refuse the rows as an `AnalysisException`, which is permanent today, where it is a change of the table under the write. P9.5 is to take such a refusal, when the table moved since the shape was made, as a change of the table, and shape the rows again.
- **The test of §9** (`SchemaPolicySpec`): a batch whose quarantine was written, and whose run died before Bronze, is replayed with a rename that the first run did not have. Rescue, which §9 names, is P9.6's: a rename shows the same. With the writer made to ignore the renames of the run, the test fails.

## As built (P9.5, 2026-11-28)

- **The re-plan is the next attempt of the write.** After a `MetadataChangedException` or a `ProtocolChangedException`, `BatchAppend` shapes the rows again against the table as it is now. A table that the policy refuses ends the write at once, as permanent. One that it takes is written again, once, in the same call. A table that changes again is a conflict (`RunFailedException.conflict`), which `RunRetries` tries again from where the run is durable, within the budget, counting it in `write_conflicts` and not in `retries`. A budget of nothing, as in the tests by default, ends the run in 3 at once.
- **The window between the shape and the transaction.** Delta refusing rows as an `AnalysisException` is taken as a change of the table, and the rows are shaped again, when the schema of the table is no longer the one that they were shaped against. A refusal of a table that nobody changed is permanent, as before. A table whose schema keeps changing, under a refusal that is not of the change, is tried again within the budget and ends in 3, where it would have ended in 4: a case that the decision leaves to Delta alone.
- **A conflict that nothing in the write classified** (`Failures`): a `MetadataChangedException` or a `ProtocolChangedException` is a conflict, which the run tries again, and not a permanent failure as from P8.2.
- **The tests.** A second writer, through a gate that holds the write after its transaction started, adds a column, widens one, or makes a table that the policy refuses. A shape that has the other writer widen the table after it is made shows the window, and fails with the check taken out. `FailureClassesSpec` has another writer, a LogStore of its own, change the table before each commit of a write: in 3 with no budget, and the batch written with one.

## As built (P9.6, 2026-11-28)

- **`_rescued_data` is the policy's alone.** A read of text gives the column with nothing in it, so that its table has it from its first batch (ADR-0008). The writer writes there what the policy rescues and nothing that a read had in it. No read gives a value there: CSV and JSON give the column empty, and both connectors refuse a column of a source under that name, case aside. *Changed in behaviour:* up to P9.5 the writer wrote what a read gave there, as it came.
- **What is rescued is one object of JSON** (`to_json` of a struct), whose fields are the columns rescued under their names in Bronze, after the renames and the folding of case, in the order of the read. Each value is in the type of the read, and is written as the JSON of Spark writes it: a text of CSV or JSON as a text, a value of JSON that is an object or a list as the text that it was written as, a number as a number, exact for a decimal. Binary is base64, and `NaN` and the infinities are texts. A time is written to the microsecond and in UTC, a date as `yyyy-MM-dd`, whatever the session says: the options of the writer say it, and without them Spark writes a time to the millisecond and in the zone of the session. Each one is read by a strict reader of JSON in the tests (RFC 8259: no `NaN`, no name twice, nothing after the object).
- **A value with nothing in it is left out of the object, inside a struct too; a row with nothing in its columns rescued has nothing in `_rescued_data`**, and not `{}`. A value there says that something of the row did not fit the table. A null read and a field that a record did not have are not told apart, as in any column of the table.
- **A table of types is given `_rescued_data` by its first batch that rescues a value**, at its end, in the commit of the rows (`rescued_data_added`). A batch that rescues nothing does not write the column, and Delta has nothing in it. A table of text has it already, and under `rescue` its schema never changes.
- **A column that the configuration says holds personal data or is masked is never rescued** (`columns.<name>`, with `pii` or `silver.mask`, by its name in Bronze, case aside). Its values would be in `_rescued_data`, where a mask of Silver, which is of a column by its name, does not reach them. The batch is refused as permanent (4), naming the column and the declaration, and never a value. The ways on are to have the policy add it, or a rename that gives it a column of the table. A column that the configuration does not declare cannot be known to be personal, and is an item of discovery §20 for P10.
- **A column rescued that another writer adds to the table under the write is written to it.** The re-plan of P9.5 decides again against the table as it is now, and nothing is rescued.
- **The test of §9** (`SchemaPolicySpec`) is replayed now from `add` to `rescue`, and with a rename, as §9 has it.

## As built (P9.7, 2026-11-28)

- **Type widening is turned on by the write** (`BatchAppend`), for rows whose shape widens a column, where the table does not say it. One read of the snapshot gives the schema that the rows are shaped against and the property (`DeltaTableTransactions.shapeOf`, `TableShape`). The `ALTER TABLE … SET TBLPROPERTIES` is made inside the context of the run, so that the LogStore records the run in its entry and holds it to the epoch of the run: a run whose epoch another replaced turns nothing on. The run logs it at INFO, by names and types. A widening of a byte or a short to an int turns it on as any other.
- **After every check that may keep the rows from being written.** The run looks at its lease, counts the batch, writes its quarantine and holds it to the share of rejected records before it writes to Bronze (ADR-0005 §3), and the write turns the feature on only after the rows are shaped, which may refuse them. A batch over the share ends in 5 with the table as it was, and a batch that the policy refuses ends in 4 with nothing committed. What can still fail after the `ALTER` is the write itself: a conflict whose re-plan the policy refuses, or, for a source that is read as it is written (a table of a database), a failure of the read in its one pass. Either leaves the feature on with nothing widened, which changes no value (§4). Checking the read first would read the source twice.
- **The conflicts of the `ALTER`** (`ProtocolChangedException`, `MetadataChangedException`), with another writer that turns it on or changes the table at once, are those of the write (§10): the table is looked at again, and a table that has the feature on by then is not set again.
- **A table where the property is set to anything but `true` is not widened**: a permanent failure (4) that names each column widened, from and to, and the ways on: the property turned on, or a rename to a new column. The engine never sets it on. *Found by the tests:* taking the feature off (`DROP FEATURE typeWidening`) takes the property away, as P9.1 had pinned, and does not set it to `false`. The table is then as one that never widened, and the next widening of a source under `widen` turns the feature on again. An operator who takes it off, and wants it off, sets the property to `false`, which does not add the feature, or has the source say `fail`.
- **A widening keeps the nulls that the table takes inside its column**: the wider type of the read, with a null wherever the table or the read has one, in a field of a struct, an element of an array or a value of a map. A widening changes types, and the commit says no more than that.
- **The tests.** `BronzeWriterSpec`: the commit of the `ALTER`, with no batch and with the run in its entry, then the rows; a table that has the feature widens with no other commit, inside a struct too; the property set off; the feature taken off; and the epoch of a run that another replaced. `JdbcIngestionSpec`: `ALTER COLUMN TYPE` in PostgreSQL, a smallint to an integer, an integer to a bigint and a numeric(10,2) to a numeric(12,2), with the rows read before kept; and an integer to text, refused with nothing committed, and then written by a rename to a new column. `FailureClassesSpec`, with a kind of source of its own, since none of the framework has both types and records set apart: a batch over the share leaves its table as it was, and is written and widened once its owner lets it through; another writer that turns the feature on under the `ALTER` of a run, which looks again and turns nothing on itself; and a run that dies at the commit of its rows, after the `ALTER`, whose next run widens with no other. With the check of the snapshot taken out, the last two fail.

## As built (P9.8, 2026-11-28)

- **The old name of a rename is the column as its source writes it**: any text of up to 255 characters, with a tab, a line feed or a carriage return, which a table of Delta cannot have and a rename is the way out of, and no other character that is not written (a NUL, which the snapshot of a configuration cannot keep, an escape, a bidi control, a space of no width). The new name is a name of Bronze, and no column of the engine's. Matched as it is written: its case, and its form of Unicode.
- **A column is renamed once.** The new name of a rename is the old name of none, its own included. A connector gives some columns their names in Bronze as it reads them (below), and the decision renames again what it is given, which then renames nothing twice. A swap of two names is two renames to new names.
- **`columns.<name>` names a column of Bronze**: its keys are names of SQL, and so can never be a name of the source that needs a rename. A column that `columns` says holds personal data or is masked, and that a rename gives a new name, is declared under the new name too: its values go there, where a mask of a column by its old name would not reach them.
- **One rule of names, in one place** (`SchemaDecision.namesOf`): a name of the engine's, case aside; a name that a table of Delta cannot have; two columns of one row that are to be one; and a rename in another form of Unicode. The decision asks it at each write, and the JDBC connector before it plans a batch, after the renames of the source, so that a table whose names Bronze cannot keep leaves no batch planned. Each is said with its way out, a rename.
- **The two columns that a read gives a row, `_source_file` and `_rescued_data`, are known by their names** to the writer of Bronze. A column of the source under one of them, case aside, is read under its name in Bronze, by its rename, in both connectors (`ReadNames`), and refused without one; a rename that gives it the name of another column is refused too. The other four names of the engine's are added by the writer after the decision has renamed or refused them, and are read as they are. `_lakehouse_unparsed`, which the read of files keeps for a record that cannot be parsed, stays refused in a file, with no rename: Spark's reader of CSV takes that column for its own before a name is given.
- **Names are not normalized.** A rename that matches no column as it is written, where a column has its old name in another form of Unicode (NFC against NFD), refuses the batch: the column would otherwise be added under the name that it has, and what the rename was written for left undone without a word. The message says both names with their forms and lengths, which look alike.
- **A name ends no line of what the engine logs, records or prints.** Every name in a message of the engine is shown by `Text.printable`: a tab and the line breaks as `\t`, `\n` and `\r`, and every other character that is not written by its code. The control plane keeps every message so (`Runs.stored`: of a run, of a batch given up, of a file that failed), and the command prints a failure so. Not covered: what Spark, Delta or a library log of their own, and the whole of a failure that nothing classified (70), which is logged at ERROR with its stack, as they give it. A layout of the log that encoded line breaks was looked at, and left: it would make every line of Spark one, and the replacement that keeps a value of univocity out of the log (P8.11) works over the lines of a message.
- **The tests.** `SourceSpec` and `ConfigVersionSpec`: the names of the tests of injection of P6, a name in two forms, the characters that Delta refuses and the longest name, as old names, read back from the content of a version with its hash; what is refused. `SchemaDecisionSpec`: the rule of names, the rename in another form and its message, a name with a line feed in a message. `CommitMetadataSpec`: the names of injection in the commit, as JSON, and in its summary, on one line. `FileSourceConnectorSpec`: a column under each of the two names in CSV, JSON and Parquet, read under its rename, refused without one, and a rename that clashes. `JdbcIngestionSpec`: a table with columns under names of the engine's, refused before a plan and written once renamed. `SqlInjectionSpec`: a table whose columns are the names of injection, a line feed among them, renamed and written, each asked of the source quoted, with the table that one of them names still there. `SchemaPolicySpec`: a header in NFD and a rename in NFC, refused, then written. `RunCommandLogsSpec`: a process as it is deployed, given a field of JSON with a line feed in its name, starts no line of its log or of its output with what followed the feed, and keeps the message of its run on one line; with the escape taken out of the decision, it fails.

## As built (P9.9, 2026-11-28)

- **A read says what its rows were read from** (`ReadResult.parts`): each part with what it is, for the messages, and the columns of the source that it has, under their names in the rows (§7). The writer hands them to the decision. A connector that says none, as one of its own may, has its rows taken as one part, the read of the batch, as before. The JDBC connector says its table, so that a refusal names "the table public.orders".
- **JSON is read by its files** (P9.9a). Each file is a part whose records each have some of its columns (`Part.Sparse`). The columns are the names of the first level of the records, in the order in which the records first have them, by the place of a line in its file and of the name in its record; each once, case aside, under the first spelling of the plan (§6), its value that of whichever spelling a record has. With a table, the decision writes it to the column of the table, under the table's spelling, and adds none. *Changed in behaviour:* the columns of a new table of JSON are in the order in which the records first have them, where they were in the order of their names, as Spark's inference orders them.
- **A record with two names that differ only in their case is set apart**, as `duplicate_field`, with both names and no value, as a field written twice is (P8.8b): Spark and Delta take the two for one column, whose value would be one of them. Up to P9.8 such names failed the batch, whether in one record or in two files.
- **A record with two names that `schema.renames` makes one column fails its batch** (4), naming its file and the two names: one of the values would be left out, and setting the record apart would be the configuration's doing, which a replay may change (§9).
