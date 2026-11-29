# ADR-0026 — A commit names the version of the table that its rows were shaped against, and the LogStore refuses it where the metadata or the protocol changed after that version

| | |
|---|---|
| **Status** | Accepted (P9.10b, 2026-11-29) |
| **Amends** | [ADR-0025](0025-the-schema-policy-of-a-source.md) §1: a read is compared with "the snapshot on which its write commits", which was not so as built, where Delta takes the rows. It is so now, for the metadata and the protocol of the table. [ADR-0004](0004-postgresql-coordinated-delta-logstore.md) §3.1, §3.2 and §3.7: an entry records what its commit may change and the base that it names, the claim of a version has one more condition, and a commit context names a base on the thread of a write. And a fact of Delta that the LogStore now stands on, beside those of ADR-0004 §8. |
| **Related** | [ADR-0019](0019-a-commit-names-the-epoch-of-its-lease.md), [ADR-0010](0010-concurrent-write-conflict-handling.md), [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md), [ADR-0012](0012-module-structure.md), [ADR-0016](0016-delta-storage-provided-to-the-logstore-module.md), [ADR-0014](0014-stack-versions-pinned-at-p1.md) |

## Context

The rows of a batch are shaped by the schema policy of their source against a snapshot of their table, at each attempt of the write (ADR-0025 §1, §10). Three versions are in play:

- **S**, the version of the snapshot that the rows are shaped against (`DeltaTableTransactions.shapeOf`);
- **R**, the version that Delta's transaction reads when the write starts, R ≥ S;
- **N**, the version that the commit takes, N > R.

Delta refuses a commit when another commit between R and N changed the metadata (`MetadataChangedException`), and P9.5 takes that refusal as a change of the table under the write. P9.5 also took the case where Delta refuses rows that no longer fit the table, as an `AnalysisException` before the commit. Between S and R nothing looks, and where the rows still fit the table that another writer left, Delta takes them (`DeltaSchemaContractSpec`: "written again, rows of a column that another added are taken"). The review of P9.9 (H6) found what follows from that:

- under `on_missing_column: fail`, a batch without a column that another source added in that window is written, where the policy refuses it;
- under `null`, the commit does not say the column is `missing`;
- a column that this batch rescues, and that the other has just added, goes to `_rescued_data` although the table has it;
- if both add the same column, the record of the second says `added` for a column that it did not add, and with two types, one wider than the other, the second commit has `mergeSchema` on over a column that is there, which Delta may widen without the policy deciding it.

No value is lost. But ADR-0025 §1 and the record of the commit (§11, "exact") are not true there, and this is the case that the project is about: several writers on one table. The review proposed to accept it and write it down. That was not accepted.

What makes it tractable is the same thing as in ADR-0019: every commit of every table goes through `PostgresLogStore`, which takes the version in PostgreSQL before the commit exists. It is the one place that can see S and N together, and it is the same for every process and every node. An `IOException` of the LogStore's own, thrown from `write`, already leaves Delta without a commit and reaches the writer as it is (ADR-0019).

What the LogStore can know of a commit is the lines that Delta gives it to write. P9.10a pinned them for Delta 4.4.1 (`DeltaLogStoreContractSpec`, "What Delta gives the LogStore to write in a commit"):

- **Each action of a commit is one line**: a JSON object of one field, whose name is the name of the action and whose value is an object, written as `{"<name>":{` with nothing between the brace and the name. The file of the commit is those lines.
- **A commit that changes the metadata of the table has a `metaData` line, and one that changes its protocol has a `protocol` line.** Every kind of commit that the engine, an operator or a layer above Bronze makes was looked at, and none changes either without its line.
- **The other way round, it does not hold.** `SET TBLPROPERTIES` has a `metaData` line also where it changes nothing of the metadata: a property set to the value that it has, or a feature of the protocol named alone.
- **An append has no `metaData` line unless it changes the table.** A commit of rows that fit the table has `commitInfo`, `txn` and `add`; `OPTIMIZE`, `DELETE` and `MERGE` have `add`, `remove`, and `cdc` with the change data feed on; `VACUUM` has `commitInfo` alone.
- **With row tracking on, every append has a `domainMetadata` line too**, of the domain `delta.rowTracking`, and changes neither the metadata nor the protocol. A profile may turn row tracking on for every table that Delta makes (`spark.databricks.delta.properties.defaults.enableRowTracking`).

## Decision

**A write names the version of the table that its rows were shaped against, its base. The LogStore records, for every commit, whether it may change the metadata or the protocol of the table, and refuses the commit of a version where a commit after the base it names may have.**

1. **A commit may name its base.** The base is S, the version that the rows were shaped against, or −1 where there was no table. It is named through the commit context of the run, for the commits made on one thread, as long as that thread is in the write. It is named by thread and not by context: one context is used from several threads, and each write has its own shape.
2. **The LogStore marks every entry with what its commit may change** (`commit_entry.changes_metadata`). It reads it from the lines as it writes them to the temporary file, for every commit, whether it names a base or not. It reads the name of the action of each line from the start of the line, as the contract has it (`{"<name>":{`), with no parser of JSON: the module sees the API of the LogStore and nothing more (ADR-0012, ADR-0016).
   - **A change:** a `metaData` line, a `protocol` line.
   - **Known, and no change:** `commitInfo`, `add`, `remove`, `txn`, `cdc` and **`domainMetadata`**. The shape of a table, what the policy compares a read with, is its schema and its configuration, from its metadata, and the features of its protocol. A domain changes none of them: the high water mark of row tracking, the columns of clustering, a domain that an application writes. Counted as a change, every append to a table with row tracking would refuse every writer that shaped its rows before it, and the budget of a run would run out under any contention.
   - **A line that is not known is a change, always:** a line whose action is not one of these, and a line that does not start as the contract says. Under a later Delta that writes a new action, or writes a line in another way, the LogStore refuses commits that it need not refuse, and never lets through one that it should refuse (fail closed). The contract fails first, at the upgrade (ADR-0014).
3. **The claim of version N with base S is refused where any entry between them, S < version < N, is marked as a change, has no mark, or is not there.** No mark is an entry made before migration V6. An entry that is not there is one that maintenance removed, or a version from before the table was adopted. Each is a change that may have been, and is refused (fail closed). The check is made in the transaction that takes the version, beside the epoch (ADR-0019). Where N = S + 1 there is nothing between, and nothing is read.
4. **The refusal is an error of its own** (`TableChangedSinceBaseException`), an `IOException` that leaves Delta without a commit, and not the `FileAlreadyExistsException` that Delta answers by its own check and the next version. Delta's check is of the versions after R, where nothing changed, and it would be refused again at every version after. The temporary file is discarded, as for any claim that does not take its version.
5. **The engine takes the refusal as the re-plan of P9.5** (ADR-0025 §10): the rows are shaped again against the table as it is now. A table that the policy refuses is a permanent failure at once, in 4. One that it takes is a conflict, counted in `write_conflicts`, within the budget of the run (ADR-0022 §5), and 3 when the budget runs out.
6. **The engine's own `ALTER` of type widening names the same base** (ADR-0025 §4). An `ALTER` made on a shape that changed since, where another run turned type widening on or an operator set it off, is refused, and the shape is read again: the engine never sets on what an operator set off after the engine looked. After its own `ALTER`, the engine reads the shape of the table again: its commit of the rows would otherwise be refused by its own change.
7. **The answer of a claim does not change when it is asked again.** The entries below N are there once N − 1 is, and their mark and their base are written when they are inserted and never again: the role of the commit path may not update them. A writer whose reply was lost asks again and gets the same answer, and a version that is its own already is its own, as in ADR-0019.
8. **The entry records the base that its commit named** (`commit_entry.based_on`), none where it named none. The check does not need it. It is what lets the invariant be audited from outside the LogStore: no commit with a base has a marked entry between its base and its version.
9. **A commit that names no base is held to none.** Maintenance (`OPTIMIZE`, `VACUUM`, an operator's `DELETE`), the operator's `ALTER`, a writer outside a run, and the quarantine: its table is the engine's own and its rows have a schema that does not change. Their commits are marked all the same, and hold back the writers that name a base.
10. **P9.5's rule for an `AnalysisException` stays.** It is the side of the window where Delta refuses the rows before the commit is asked for.

## Alternatives

| Option | Verdict |
|---|---|
| Accept the window and write it down (the review's proposal) | No value is lost, but the policy `fail` is not held and the record of the commit is not exact, in the case of several sources of one table, which is the case of the project. Rejected. |
| Close it inside Delta's transaction: shape the rows against the snapshot that the transaction reads | The rows are written through the `DataFrame` API, which does not show its transaction. Writing through `OptimisticTransaction` would take the write of the files, the statistics and the idempotent transaction of a batch out of Delta's hands, on internals of Delta (R3). Rejected. |
| Check after the commit, and undo it where the table had changed | The commit is made and others may have read it. Rejected. |
| The LogStore reads the commits between S and N from storage, and looks for the lines there | A read of storage inside the transaction that takes a version, of files that may not be published yet. The entry knows the lines when they are written. Rejected. |
| Serialize the writers of a table from their shape to their commit, by a lock in the control plane | It takes away the concurrency of several sources on one table, which ADR-0004 was for, to protect a window that is short and rare. Rejected. |
| Answer the refusal as a version taken (`FileAlreadyExistsException`) | Delta checks the versions after R, finds nothing, and tries the next version, which is refused again: a loop that only Delta's limit of attempts ends. Rejected. |
| Count `domainMetadata` as a change (strict) | Every append to a table with row tracking would refuse the writers that shaped their rows before it: correct, and a conflict at every turn under contention. Rejected: it is a known line, and it does not change the shape (point 2). |
| Refuse row tracking in a profile | A setting that the engine does not need to refuse, once its line is known. Not needed. |
| Parse each line as JSON in the LogStore | A library of JSON in a module that sees the API of the LogStore alone. The start of the line is pinned by the contract, and anything else is a change. Rejected, unless a Delta that is upgraded to writes its lines in another way. |
| Mark only the commits that do change the metadata | The LogStore would have to know the metadata before each commit, which only the log has. What is marked in excess is `SET TBLPROPERTIES` of nothing, by an operator: a re-plan more. Rejected. |

## Consequences

- **ADR-0025 §1 is true as written**, for what the policy compares with: a commit that names its base is made on a table whose metadata and protocol are those of its base. The record of its change (§11) is exact against the version before it.
- **The cases of the context are closed**: `fail` refuses the batch, `null` says `missing`, a column that the other added is written as a column and not rescued, and of two writers that add one column the second is shaped again and records nothing that it did not do.
- **An append that fits the table refuses nobody**, with row tracking on or off. Only commits that change the metadata or the protocol, and the lines that are not known, do.
- **The LogStore refuses more than Delta does** where an operator's `SET TBLPROPERTIES` changes nothing, or adds a feature alone, which Delta lets through (`DeltaSchemaContractSpec`, "a change of the protocol alone fails no append"). It costs the write a re-plan, and nothing else.
- **The cost of a claim** is nothing more where no other writer committed since the shape. Under contention, one more read of the registry, by a range of its primary key, in the transaction that takes the version.
- **Migration V6** of `delta_coordination` adds the two columns. The stress job is looked at again with it.
- **V6 is applied with every writer stopped, and never node by node.** Every process that writes through this LogStore is stopped, on every node, V6 is applied, and they are started again at the new version. That matters most for E1, where the writers run on several nodes. Two versions at once do not work, either way round:
  - a LogStore of the new version refuses a schema at version 5, since it checks the version of its schema before anything else (ADR-0004, deviation 10): it cannot be started before the migration;
  - a LogStore of the version before that is still running when V6 is applied checked the version when it started, and goes on. Its entries would say nothing of what their commits may change, and every writer that names a base before one of them would be refused, at every commit that met contention. V6 refuses those entries instead: a constraint holds every entry taken from V6 on to say it (`changes_metadata_said`), and not the entries that were there. The old writer takes no version, and its commits fail, loud, where they would have gone on quietly.
- **The entries from before V6 say nothing**, and a write whose base is before one of them is refused, once, and shaped again: from then on its base is after them (`CoordinationSchemaUpgradeSpec`).
- **A pruning of entries, if one is built** (a nice-to-have of §18), keeps those above the oldest base that a write may name: below, a claim is refused for an entry that is not there.
- **The protection is this LogStore's, and of the writers that name a base**, as the epoch is. A writer without this LogStore is detected and taints the table (ADR-0004 §3.5); one with it and with no base is not held, and its changes still hold the others.
- **A new assumption on Delta**, beside those of ADR-0004 §8: the lines of a commit, and that a change of the metadata or the protocol has its line. `DeltaLogStoreContractSpec` pins both, and an upgrade that changes them fails there first (ADR-0014).
- **What this does not do.** It does not order the commits of several sources of a table, which the LogStore and Delta do as before (ADR-0010). It does not look at what a commit of data changes in the data. And it says nothing of what Silver names as its base: that is P10's.
