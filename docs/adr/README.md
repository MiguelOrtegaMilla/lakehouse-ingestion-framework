# Architecture Decision Records

Each ADR records one decision: its context, the decision, the alternatives considered and the consequences. ADRs are immutable once accepted. A change of mind is a new ADR that supersedes the old one. A factual correction that leaves the decision unchanged is made in place, with a dated note that says what the text said before (for example ADR-0004 §1.2, corrected in P1.4d).

| ADR | Title | Status |
|---|---|---|
| [0001](0001-development-environment.md) | Development environment: WSL2 + Docker Engine + VS Code/Metals | Accepted |
| [0002](0002-technology-stack.md) | Technology stack and versions | Accepted · version rows superseded by ADR-0014 |
| [0003](0003-control-plane-in-postgresql.md) | Control plane in PostgreSQL | Accepted |
| [0004](0004-postgresql-coordinated-delta-logstore.md) | PostgreSQL-coordinated Delta LogStore for multi-writer tables — **highest-risk component** | Accepted · `file://` publish superseded by ADR-0015, handling of a failed publish by ADR-0017 · the epoch of a writer added by ADR-0019 · the base of a commit, by ADR-0026 |
| [0005](0005-batch-wal-and-idempotent-writes.md) | Batch write-ahead log and idempotent Delta writes | Accepted · a second way out of a planned batch added by ADR-0018 · what a zombie may commit, by ADR-0019 · the settings of the transaction of a `MERGE`, and a batch of Silver as one commit, by ADR-0028 · the read of a batch of Silver that staged its rows, by ADR-0029 · a planned batch held to the configuration of its plan, by ADR-0030 |
| [0006](0006-source-leases-with-epoch-fencing.md) | Source leases with expiry, heartbeat and epoch fencing | Accepted · the epoch is checked for the tables too, by ADR-0019 · the key of a backfill's lease, by ADR-0021 |
| [0007](0007-metadata-format.md) | Source metadata as YAML with startup validation | Accepted · what a run into Silver is refused for, by ADR-0028 · a planned batch held to the configuration of its plan, by ADR-0030 |
| [0008](0008-layer-responsibilities.md) | Layer responsibilities: Landing, Bronze, Silver (Gold out of scope) | Accepted · a rename of a column of a source as an alias at read, by ADR-0025 · the guard of the `MERGE` of Silver superseded by ADR-0028 |
| [0009](0009-delete-detection.md) | Detecting deletes in the source | Accepted · how the rows that are gone are marked superseded by ADR-0028 |
| [0010](0010-concurrent-write-conflict-handling.md) | Handling concurrent write conflicts on shared Delta tables | Accepted · its retry policy superseded by ADR-0022 · the retry of a conflict that asks for a re-plan, by ADR-0025 · the partition that a `MERGE` names superseded by ADR-0028 |
| [0011](0011-storage-profiles.md) | Lake storage profiles and canonical table identity | Accepted |
| [0012](0012-module-structure.md) | sbt multi-module structure and project identity | Accepted |
| [0013](0013-application-security-baseline.md) | Application security baseline: SQL identifiers, path confinement, least privilege, supply chain | Accepted |
| [0014](0014-stack-versions-pinned-at-p1.md) | Stack versions pinned at P1: Spark 4.1.4, Delta 4.4.1, Scala 2.13.17, sbt 1.13.1 | Accepted |
| [0015](0015-hard-link-publish-on-local-file-systems.md) | Commit files on `file://` are published with a hard link | Accepted |
| [0016](0016-delta-storage-provided-to-the-logstore-module.md) | The LogStore module takes `delta-storage` as `provided`, without Unity Catalog's client libraries | Accepted |
| [0017](0017-a-failed-publish-is-reported-not-swallowed.md) | A publish that fails is retried and reported, not swallowed | Accepted |
| [0018](0018-a-run-gives-up-a-batch-whose-source-changed.md) | A run gives up the batch that its source no longer has as planned | Accepted · its known limit and the tombstone that was to close it superseded by ADR-0019 · a range of Silver that staged its rows is finished, by ADR-0029 |
| [0019](0019-a-commit-names-the-epoch-of-its-lease.md) | A commit names the epoch of its lease, and the LogStore refuses one that is not in force | Accepted |
| [0020](0020-the-watermark-of-an-incremental-load.md) | The watermark of an incremental load: a window of the source's clock, fixed when the batch is planned | Accepted · what `load.watermark.start` bounds, by ADR-0021 |
| [0021](0021-operator-actions-and-backfills.md) | What an operator does to a source is a run, and a backfill is a sequence of its own | Accepted · the reset of the state of Silver, by ADR-0028 · the staging deleted before the transaction of an action on Silver, by ADR-0029 |
| [0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md) | A failure of a run is classified once, and a run that may pass resumes where it is durable | Accepted · built in P8.2 to P8.5 · a conflict that asks for a re-plan superseded by ADR-0025 |
| [0023](0023-a-file-that-cannot-be-read.md) | A file that cannot be read stops its source, or is skipped and recorded, as the source says | Accepted · a third kind of file that cannot be read added by ADR-0024, and two more by the bounds of P8.11 |
| [0024](0024-the-dialect-and-the-encoding-of-a-source-of-csv.md) | A source of CSV says its dialect and its encoding, a plan says how its files are read, and a file that is not in its encoding cannot be read | Accepted · a value of CSV bounded in P8.11 |
| [0025](0025-the-schema-policy-of-a-source.md) | A read is held to its table by the schema policy of its source, and a change is made in the commit of its rows | Accepted · built in P9.3 to P9.12 · the table that its §1 compares a read with, held by ADR-0026 · its §3 on a field within a struct superseded by ADR-0027 · the way through a widening of Bronze superseded by ADR-0028 |
| [0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md) | A commit names the version of the table that its rows were shaped against, and the LogStore refuses it where the metadata or the protocol changed after that version | Accepted · built in P9.10 and P9.12 · its point 1 corrected in place in P9.12j, before it reached `main`: the base is of the table of the write, and of its first commit |
| [0027](0027-a-field-within-a-struct-follows-the-policy-as-a-column-does.md) | A field within a struct, the elements of an array and the values of a map follow the schema policy of their source as a column does | Accepted · built in P9.11 |
| [0028](0028-the-silver-of-a-source.md) | The Silver of a source is a sequence of its own, which reads Bronze by its versions and keeps one row for each key | Accepted · built in P10.3 to P10.12 · a staged range that can no longer be read, and a column that a batch run again does not take, by ADR-0029 · a planned batch held to the configuration of its plan, by ADR-0030 |
| [0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md) | A batch of Silver keeps the rows that it makes of Bronze while it is written: in the staging of its source from a size, and on the disks of its run below it | Accepted · built in P10.12 |
| [0030](0030-a-batch-is-finished-under-the-configuration-it-was-planned-under.md) | A batch is finished under the configuration that it was planned under | Accepted · built in P10.12 |
| [0031](0031-a-compaction-beside-ingestion.md) | A compaction beside ingestion | Accepted · to be built in P11.8 · §2 and §3 amended by ADR-0033 |
| [0032](0032-a-commit-is-held-to-the-rows-that-its-run-counted.md) | A commit is held to the rows that its run counted, and the LogStore refuses one that counts others | Accepted · built in P11.3 |
| [0033](0033-how-a-compaction-takes-the-leases-of-its-writers.md) | How a compaction takes the leases of its writers, and no compaction after a write | Accepted · §4 built in P11.8 b, the rest to be built in P11.8 |

Superseded decisions:
- *ADR-0002, version rows* (Spark 4.1.3, Delta 4.4.0, Scala and sbt to be pinned): replaced by ADR-0014 in P1.
- *AD-06 "one writer per Delta table"* (discovery v1) was replaced by ADR-0004 before being recorded as an ADR.
- *ADR-0004 §3.4, the `file://` publish* (copy to a second temporary file, then rename): replaced by ADR-0015 in P2a.
- *ADR-0004 §3.2 and deviation 4, a failed publish is swallowed*: replaced by ADR-0017 in P2a.
- *ADR-0018, a tombstone in the table before a batch is marked abandoned* (planned for P5.10, never built): replaced by ADR-0019 in P5.10. A run that lost its lease is refused where it commits, so there is nothing for a tombstone to keep out.
- *ADR-0010 §2, a count of attempts* (5, with a backoff from 500 ms to 30 s): replaced by ADR-0022 in P8.1. The budget of a run is one of time, from the profile (P3), and is shared with the failures that pass.
- *ADR-0022 §1, a conflict that asks for a re-plan is tried once on the table as it is now, and is then permanent*: replaced by ADR-0025 in P9.2. The policy of the schema of the source is looked at against the table that another writer left: a table that it takes is a conflict retried within the budget of the run, which ends in 3 when the budget runs out, and one that it refuses is permanent at once. With it, ADR-0010 §1's "retry once" for `ProtocolChangedException`.
- *ADR-0025 §3, a field added or removed inside a struct is incompatible*: replaced by ADR-0027 in P9.11f. A field within a struct, the elements of an array and the values of a map follow the policy as a column does, the key of a map is widened as a leaf, and the engine gives every value the shape of its table by the names of its fields.
- *ADR-0009, `WHEN NOT MATCHED BY SOURCE` for the rows that a full load no longer has, and a reconciliation `MERGE` scoped by it to the partition of its source*: replaced by ADR-0028 in P10.2. P10.1 pinned that a `MERGE` with that clause reads every partition of its table and writes again every file with a row that it was not given, whatever its conditions say. The rows that are missing are read by the `MERGE` itself, from the partition of its source, and given to it as deletes.
- *ADR-0008, the guard `source.updated_at >= target.updated_at`*: replaced by ADR-0028 in P10.2. A change is applied where its order is after that of the row, strictly, and the order is that of the source, where it has one, and then the version of Bronze of its commit.
- *ADR-0010 §3, the engine puts the partition of the writers of a table in the condition of a `MERGE`, whatever column it is*: replaced by ADR-0028 in P10.2. It does so for `_source_id`, which it knows before it reads a row. A table of several sources partitioned by a key alone stays valid, and its `MERGE`s meet as conflicts that are retried.
- *ADR-0025, Consequences, a stream of the change data with `Trigger.AvailableNow` as the way preferred through a widening of Bronze*: replaced by ADR-0028 in P10.2. Silver reads ranges of versions, fixed when a batch is planned, and all that Bronze has of its source where a range cannot be read.

- *Discovery §17, as built P6.7a, a source that has committed nothing is compared with nothing: its first batch, planned under one configuration, is run again under another*: replaced by ADR-0030 in P10.12 a2. A batch that a run left planned is held to the configuration of the run that planned it, in both layers, its first one included. P6 could compare with the state alone; P10.12 reproduced a first batch of Bronze rolled forward under another origin, and a first batch of Silver whose quarantine and rows were of two configurations.

Amended decisions:
- *ADR-0005 §3, a planned batch is replayed until it is committed, or given up by an operator*: ADR-0018 (P5.8) adds that the run that holds the lease gives it up when its source no longer has what the plan names. No plan is changed, and the rest of the protocol stands.
- *ADR-0005 §4 and ADR-0006, what a zombie commits to a table is ignored by Delta*: ADR-0019 (P5.10) has it commit nothing. The epoch of the lease is named by every commit and checked by the LogStore where the version is taken (ADR-0004 §3.2, which gains that condition).
- *ADR-0006, the key of the lease of a backfill* (`backfill/<backfill_id>`): ADR-0021 (P7.1) has it be the name of the backfill's sequence, `<source_id>/<layer>/backfill/<backfill_id>`, as the regular key is the name of the regular sequence.
- *ADR-0020, points 6 and 7, the rows at or before `load.watermark.start` are not the source's to ingest*: ADR-0021 (P7.1) has them not the regular sequence's to read. `start` is where that sequence begins, and a backfill, a sequence of its own, reads the history before it.
- *ADR-0018, points 3 and 5, nothing of an abandoned batch is recorded, and the run that gives it up ends in 3*: ADR-0023 (P8.7a) has a batch given up under `skip` record its files that cannot be read as `FAILED`, in the same transaction, and its run end well. A batch whose source changed is given up as before.
- *ADR-0008 and ADR-0013 §2, a file that cannot be read, or outside the root, is recorded as `FAILED` and then the policy applies*: ADR-0023 (P8.7a) records it under `skip` alone. Under `fail` the run names it and fails, and a file outside the root is refused when it is listed, as before.
- *ADR-0023 §2, what a file that cannot be read is*: ADR-0024 (P8.9a) adds a third kind, a file whose bytes are not of the encoding of its source, found by a look at its bytes once Spark has read it. The policy, and what each of its values does, stand as they are.
- *ADR-0025 §1, a read is compared with the snapshot on which its write commits*: as built, the rows were shaped against a snapshot that another writer could change before the transaction of the write read it, and where the rows still fitted, Delta took them. ADR-0026 (P9.10b) has the commit name the version that its rows were shaped against, and the LogStore refuse it where the metadata or the protocol changed after that version. The policy, and what each of its values does, stand as they are.
- *ADR-0004 §3.1, §3.2 and §3.7, the entry of a commit, the claim of a version and the commit context*: ADR-0026 (P9.10b) has every entry record whether its commit may change the metadata or the protocol, read from its lines, and the base that it names; the claim of a version that names a base refused where an entry after the base is marked, has no mark or is not there; and a context name a base on the thread of a write.
- *ADR-0025 §2, §7 and §11, what is rescued, a batch read as one schema, and the record of a commit*: ADR-0027 (P9.11f) has a value rescued within a column kept by its path, the parts of a batch joined by the same rule within a struct, and a change within a column recorded by its path, under `within`, with what the record says of the first level as it was.
- *ADR-0008, Bronze renames nothing*: ADR-0025 (P9.2) lets a source give a column of its own another name in Bronze, by `schema.renames`: an alias of a name at read, which changes no value and no table.
- *ADR-0005 §6 and ADR-0010 §5, the settings of a session that name the transaction of a `MERGE`*: ADR-0028 (P10.2) has them set just before the `MERGE` and always taken off after it, whatever became of it. P10.1 pinned that they stay in the session, and that every write after them takes them.
- *ADR-0025 §11, a batch with no rows writes nothing*: ADR-0028 (P10.2) has a whole snapshot with no rows leave a commit in Bronze, of its transaction alone, which says to Silver that the table was emptied; and has every batch of Silver be one commit of its table, of its transaction alone where it changes nothing.
- *ADR-0007 and ADR-0021 §3, what a run is refused for, and the reset of a state*: ADR-0028 (P10.2) has a run into Silver refused for a change of the part of the configuration that Silver is made by, and `reset-state --layer silver` forget the cursor of Silver, after which the rows of the source are made again from Bronze.
- *ADR-0028 §2 and §9, a range that can no longer be read is given up, and a batch run again takes a column that Bronze took*: ADR-0029 (P10.12 a2) has a batch of Silver that staged its rows finished with them, whatever Bronze became: its range read or not, and with the columns that its rows had. A batch that keeps its rows on the disks of its run is as ADR-0028 has it.
- *ADR-0018, a run gives up a batch whose source changed*: for a range of Silver, ADR-0029 (P10.12 a2) gives up one that did not stage its rows, and finishes one that did.
- *ADR-0005 §3, step 4, a batch is read again as its plan says*: ADR-0029 (P10.12 a2) has a batch of Silver that a run before staged read from its staging, and nothing of Bronze.
- *ADR-0021 §1, point 4, an action changes what it changes in one transaction*: ADR-0029 (P10.12 a2) has `abandon-batch --layer silver` and `reset-state --layer silver` delete what the staging of the source holds before that transaction, under the lease.
- *ADR-0005 §3, step 2, ADR-0007 and ADR-0028 §13, what a run is compared with*: ADR-0030 (P10.12 a2) compares a batch that a run left planned with the configuration of the run that planned it, before anything of it is read or committed.
- *ADR-0031 §2, the last attempt of a compaction takes the leases of its writers as a run takes a lease, one at a time, and commits under the epoch of its own run*: ADR-0033 (P11.8) has it mark each lease that it waits for, which is then busy for every other run and for the commands of an operator, on every lease at once and in the order of their keys; wait for no longer than `compaction.lease_wait`; and commit only while the epoch of each lease that it holds is the one in force.
- *ADR-0031 §3, a table that asks to be compacted after a write is compacted all the same*: ADR-0033 (P11.8) has no run of the engine compact it, by the setting of its session, which Delta obeys whatever the table says (P11.8 a). The run says so, and the command `compact` is what compacts it.
- *ADR-0006, a lease is free, or held until it expires*: ADR-0033 (P11.8) adds that a compaction that waits for a lease marks it, and a marked lease is busy for every run but that one. No run waits for a lease, as before.
- *ADR-0019, a commit names the epoch of its lease*: ADR-0033 (P11.8) lets a context of commits hold a commit to more than one epoch, each under its key, for the last attempt of a compaction. The entry of a commit names one epoch, as before.
- *ADR-0010, Context, "under Delta's default `WriteSerializable` isolation"*: corrected in place in P10.2. Delta 4.4.1 checks a commit as serializable (P10.1). The decision is unchanged.

Schema evolution (P9) has ADR-0025, written once P9.1 had pinned what Delta 4.4.1 does with a change of a schema (`DeltaSchemaContractSpec`), ADR-0026, written once P9.10a had pinned what Delta gives the LogStore in each kind of commit (`DeltaLogStoreContractSpec`), and ADR-0027, written once P9.11e had pinned what Delta and Spark do with a field within a struct (`DeltaSchemaContractSpec`, `SparkNestedTypesContractSpec`). P9 closed on 2026-11-30, with what its review found built into ADR-0025 and ADR-0026 as built P9.12.

Silver (P10) has ADR-0028, written once P10.1 had pinned what Delta 4.4.1 does with a `MERGE` whose session names a transaction, with the change data of a table that is only appended to, and with an overwrite of part of a table (`DeltaMergeContractSpec`, `DeltaChangeDataContractSpec`, `DeltaReplaceWhereContractSpec`). Two of those facts changed the design before it was written: a `MERGE` with a clause for the rows that it was not given reads and writes again every partition of its table, and an overwrite of part of a table gives the table no other schema. ADR-0029 and ADR-0030 came with P10.12 a2, once P10.12 a2.1 had pinned what the staging of a batch is built on (`DeltaStagingContractSpec`, `PostgresLogStoreVacuumSpec`) and had counted the reads of Bronze of a batch (`SilverReadsOfBronzeSpec`); the value of `silver.staging.from_rows` was measured before it was written.

## Template

```markdown
# ADR-NNNN — Title

| | |
|---|---|
| **Status** | Proposed · Accepted · Superseded by ADR-XXXX |
| **Related** | … |

## Context
## Decision
## Alternatives
## Consequences
```
