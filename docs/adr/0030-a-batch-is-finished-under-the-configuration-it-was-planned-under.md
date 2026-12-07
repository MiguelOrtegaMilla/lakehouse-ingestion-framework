# ADR-0030 — A batch is finished under the configuration that it was planned under

| | |
|---|---|
| **Status** | Accepted (P10.12 a2, 2026-12-06) |
| **Supersedes in part** | The rule of P6.7a, as built (discovery §17): "A source that has committed nothing is compared with nothing: its first batch, planned under one configuration, is run again under another." Every batch that a run left planned, the first of a source among them, is held to the configuration of the run that planned it, in both layers. The discovery says it in place of that line, with why (§17, *As built, P6.7a*). |
| **Amends** | [ADR-0007](0007-metadata-format.md): what a run is compared with. Its state is compared with the configuration of the run that last moved it, as before; a batch that a run left planned, with that of the run that planned it, before anything of it is read or committed. [ADR-0028](0028-the-silver-of-a-source.md) §13: the same, for a run into Silver. [ADR-0005](0005-batch-wal-and-idempotent-writes.md) §3, step 2: a planned batch is replayed or rolled forward under the configuration of its plan, and refused under another that makes other rows. Each keeps its original text and points here. |
| **Related** | [ADR-0018](0018-a-run-gives-up-a-batch-whose-source-changed.md), [ADR-0021](0021-operator-actions-and-backfills.md), [ADR-0029](0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md) |

## Context

Since P6.7a a run is compared with the configuration of the run that last moved the state of its sequence, and refused for a change that its layer cannot follow (ADR-0007, and ADR-0028 §13 for Silver). That holds a run to what its source has committed. A source that has committed nothing has nothing there to be held to, and P6.7a wrote it as a rule: its first batch, left planned by a run that died or was stopped, was finished by the next run under whatever configuration that run came with.

P6 could only compare with the state, and the first batch of a source has none. What that left was found in P10.12, and reproduced:

- **In Bronze, a first batch written and not committed was committed under another origin.** A source loaded by a watermark, whose first batch was written and whose run died before its commit, was rolled forward by a run under a configuration that reads another table: the state of the source was advanced under that configuration, with the rows and the watermark of the old origin, and no run after it was told. With the check of this ADR taken out of the engine, `BreakingChangeSpec` fails with the batch rolled forward (`RolledForward(… bronze#1 …)`).
- **In Silver, a first batch stopped for the rows that it set apart and run again with another type** had its quarantine written under one configuration and its rows made under another. Where its rows are kept (ADR-0029), or written already, they were of the one configuration and the state that their commit advances of the other, whose content then no longer showed the change: the batch after it was refused for ever, or not at all.
- **The half that did no harm:** a first batch not written, read again under another origin. The plan of a window of a table of a database names neither the table nor the database, so it was read from the new one, with the bounds of the old.

## Decision

1. **A batch that a run left planned is compared with the configuration of the run that planned it** (`ConfigSnapshots.ofRun`), before anything of it is read or committed: after the run asks for the table that the batch was planned for, and after recovery says whether its rows are there. The fields are those that each layer cannot follow (ADR-0007, ADR-0028 §13), and the comparison is the one that a run makes with its state. It applies to `run`, `backfill` and `reconcile-deletes`, in both layers. A batch that this run planned, at an attempt before this one, and a configuration with the same hash, are not compared.
2. **A run that is refused fails for good** (4), with nothing read or written and the batch as it was. It names the batch, the run that planned it, and each field with what it was and what it is, and the ways on:
   - the configuration of before, whose content the control plane keeps under its hash (`control.config_snapshot`);
   - where the batch is not written, giving it up and running the source again: `abandon-batch --source <id> --batch <n> --reason <text>`, with `--layer silver` or `--backfill <id>` where the batch is of that sequence, and then the command of the run. The batch after it is planned under the configuration of now.
   - **Where the batch is written, the one way on is the configuration of before.** No operator gives up a batch whose rows are written (ADR-0021 §2), so the message does not offer it. Under the configuration of its plan the batch is committed with nothing read, and the change is then one that what was ingested cannot follow, which is asked as such (ADR-0007, ADR-0028 §13).
3. **A change that makes no other rows lets the batch be finished**: the share of records that a batch may set apart, the policy of the schema, and from how many rows a batch of Silver stages them (ADR-0029 §3). But for one rename: `schema.renames` that gives the watermark column another name in Bronze makes other rows in Silver, whose order of a row is the value of that column. The rows that Bronze has under the name of before have nothing under the new one, and Silver would take each for older than every row that it has, and keep the image of before with no word of it (found by the review of P10.12, and reproduced: `SilverEquivalenceSpec`). It is a change that Silver cannot follow, for a batch that is planned as for the state (ADR-0028 §13), and Bronze follows it.
4. **One rule for both layers, and for the first batch as for any other.** The half of P6.7a that did no harm is now a refusal with its commands too, so that the rule does not depend on what the plan of each kind of connector names.

## Alternatives

- **Keep P6.7a, and refuse only a first batch that is written.** That closes what was reproduced in Bronze, but not the batch of Silver whose quarantine and rows are of two configurations, and it leaves two rules where one does.
- **Give up a first batch that is not written, as ADR-0018 gives up one whose source changed**, in place of refusing it. It needs no operator, but it gives up a batch that a configuration of before would finish as planned, for a change that the operator may not have meant. Left to the review of P10.12, as a note.
- **Compare with the state alone, and record the configuration of a plan in the plan.** The control plane already keeps the configuration of each run, and the run that planned a batch is in its record.

## Consequences

- **A source whose first batch is left planned is no longer run under another configuration that makes other rows.** The operator gives the batch up, or gives the configuration back.
- **Two commands where one would do:** `abandon-batch` and then the run. A command that does both, as two runs that are recorded, is pending (discovery §20).
- **The refusal that a run had before**, for a batch planned for another table than the configuration names now, comes first. It names the table of before, and, from P10.12 h, `abandon-batch` too, where the rows of the batch are not in the table that it was planned for, which the action asks.
- **The tests:** `BreakingChangeSpec` ("the first batch of a source, left planned, is not run again under another origin", and "a first batch that is written and not committed is not rolled forward under another origin"); `SilverPlannedBatchSpec`, each case for a batch that stages its rows and for one that keeps them on the disks of its run; `JdbcIngestionSpec`, the first window of a source that is not finished under another watermark column; and `ConfigSnapshotsSpec`, for the configuration of a run. With the check taken out of the engine, the two cases of `BreakingChangeSpec` fail as the engine was: the first batch ingested under the plan of the other origin, and the written one rolled forward.
