# A run is refused because the configuration of its source changed

A run compares the configuration that it is given with the one that the state of its source was last moved with, and refuses a change that what is ingested cannot follow. **Either the change was not meant, and the configuration goes back; or it was, and an operator resets the state of the source, saying why.**

## Symptom

`run` ends in **4**, with nothing planned, read or written. The message says what changed, and both ways on:

```text
error: The run 01a2a486-b240-… of sales.orders failed (permanent): the configuration of sales.orders changed in a way that what was ingested of it cannot follow: load.watermark.column of the source was updated_at and is modified_at: the watermark that is stored is a value of the old column. Nothing was planned, read or written, and a batch that a run left planned is as it was. The configuration that the state of the source was last advanced with is in control.config_snapshot, under the hash 0eb65cf65258…: give the source that one, and run it again. To go on under the new one, an operator resets the state of the source with reset-state and a reason, setting its watermark (--watermark), forgetting it (--forget-watermark) or keeping it (--keep-watermark); its configuration is then the one that later runs are compared with
```

For `run --layer silver` the end of the message is another, and so is the reset:

```text
… columns.customer_email.silver.mask of the source was hmac and is redact: the values already in Silver were written the other way. … To go on under the new one, an operator resets the state of the source in Silver with reset-state --layer silver and a reason, after giving up a batch that is planned (abandon-batch --layer silver): the next run makes the rows of the source again from all that Bronze has, under the new configuration, which later runs are compared with
```

A run that fails because the source itself changed, and not its configuration, is not this runbook: `the table public.orders … has no column updated_at (load.watermark.column). Its columns are …` is mended in the configuration first, and the run after it is then refused as above.

## Check first

- **Was the change meant?** The message names the field, its value before and its value now. If nobody meant it, give the source the file that it had (the hash is that of `validate`, and of the commit of the configuration that last ran) and run again: nothing else is needed, and nothing is reset.
- **Which layer refused?** `reset-state` for a run into Bronze, `reset-state --layer silver` for one into Silver. A reset of Bronze does not mend a refusal of Silver, and reads again what nobody asked for.
- **Is a batch planned?** A reset is refused (4) while one is: it is the next run's to finish, under the configuration that it was planned with, or `abandon-batch`'s to give up.

  ```sql
  SELECT txn_app_id, batch_seq, status FROM observability.batches
   WHERE source_id = 'sales.orders' AND status = 'PLANNED';
  ```
- **For Bronze, what is the watermark to be?** This is the decision of the reset, and the command does not take it for you:

  | The change | Option | Why |
  |---|---|---|
  | The same column under another name, the same table at another place | `--keep-watermark` | What is ingested is still what the source has up to there |
  | Another column, which does not mean what the old one did | `--watermark <moment>` or `--forget-watermark` | A watermark kept would be read as a value of the new column, and the rows at or before it skipped without a word |
  | Another table to read from, to be read whole | `--forget-watermark` | The next run plans as a first run does |

## Do

**Bronze.** For a column that the source renamed, say the rename in the configuration as well, so that Bronze keeps writing to the column that it has, and then reset:

```yaml
load:
  watermark:
    column: modified_at
schema: { on_new_column: add, on_missing_column: "null", on_type_change: fail, renames: { modified_at: updated_at } }
```

```bash
sbt "cli/run reset-state --profile conf/app/local.yaml --sources conf/sources --source sales.orders --keep-watermark --reason 'updated_at was renamed modified_at at the source on 2026-12-23: the same column under another name'"
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

```text
The state of sales.orders/bronze was reset by the run 01a2a486-e4a5-…, asked by <user>: updated_at was renamed modified_at at the source on 2026-12-23: the same column under another name. Its watermark was {"value":"2026-03-26T00:00:00Z","version":1} and is {"value":"2026-03-26T00:00:00Z","version":1}; the last batch committed is still 3, and the next one is 4. The configuration of this run is the one that later runs are compared with, and it lets through: load.watermark.column of the source was updated_at and is modified_at: the watermark that is stored is a value of the old column.
warning: the watermark was kept, and it was a value of updated_at: it is taken now as a value of modified_at. If modified_at does not mean what updated_at did, rows whose modified_at is at or before the watermark are skipped without a word. …
```

Read the warning: it is the risk of the option that was chosen, said once. Without `renames`, the run after the reset goes on as well, and Bronze has two columns from then on: `What its source changed of the table: added modified_at (TIMESTAMP); missing updated_at`.

**Silver.** There is no watermark to choose: the cursor is forgotten, and the next run makes the rows of the source again from all that Bronze has.

```bash
sbt "cli/run reset-state --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver --reason 'the email of a customer is no longer joined on: redact, as legal asked on 2026-12-23'"
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
sbt "cli/run reconcile-deletes --profile conf/app/local.yaml --sources conf/sources --source sales.orders"   # where the reset says so
```

```text
The state of sales.orders/silver was reset by the run 01a2a484-df0d-…, asked by <user>: … Silver had the changes of the source up to the version 7 of its table of Bronze, and its cursor is forgotten, with the fingerprint of the key that masked its rows: the next run into Silver makes the rows of the source again from all that Bronze has, masked with the key that it is given; the last batch committed is still 1, and the next one is 2. …
warning: the deletes of sales.orders are found by its keys, and what a reconciliation marked is in Silver alone: the next run into Silver brings those rows back as they are in Bronze, until a reconciliation marks them again. Run reconcile-deletes after it.
```

**Since E12 (2026-12-31) a reset says the state that it sets in the table of the source first, and then in the control plane** ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §9): one commit more in the table, with no rows, under its last batch. A reset that fails after that commit says so in its message (`The table at … says the state that the action sets for …, and the control plane does not have it`), every run of the source is refused until then, and **the reset asked again as it was ends it**: it finds what it said, and commits nothing more to the table.

`reset-state` ends in 0 for a reset made, 2 while a run holds the lease of the source (wait, and ask again), and 4 for a reset refused with nothing changed ([the guide](../operations/running-a-source.md#when-a-sources-configuration-changed-reset-state) has every code).

## Verify

- The next run of the layer ends in 0, and commits the next batch: the numbers of the batches go on.
- The reset is a run of its own in the audit trail, with who asked and why, and the state before and after:

  ```sql
  SELECT run_id, run_kind, status, requested_by, reason
    FROM observability.runs WHERE source_id = 'sales.orders' AND run_kind = 'reset';
  ```

  `control.state_change_log` has the state of the source before the reset and after it, by the run of the reset.
- For Silver, the batch after the reset is a rebuild (`plan_kind` of `observability.batches`), with as many rows as the source has keys in Bronze.

## Do not

- **Do not reset to get past a refusal that nobody has read.** The refusal is the engine saying that it would write rows that do not go with those it has. The reset records that somebody decided that they do.
- **Do not keep the watermark across a column that is another column.** Nothing fails: the rows at or before the watermark are never read.
- **Do not change `control.source_state` by hand.** A reset is a run under the lease of its source, and leaves who and why; an `UPDATE` leaves neither, and may be made under a run that is writing.
- **Do not use it to take over a table that another control plane wrote.** It is refused (4) where the last batch that the table has of the source is not one that this control plane committed, and where the table has a state that another control plane saved: a reset goes on from a table that has less than was written to it, and no more.
- **Do not use it for a run that died**, or for a source that is merely behind: [a run that died](recover-run.md) needs no reset.

## More

- [The guide](../operations/running-a-source.md#when-a-sources-configuration-changed-reset-state): the options, the two risks of a kept watermark and the exit codes. [The reference](../configuration/reference.md#the-version-of-a-configuration): which changes a layer cannot follow.
- [ADR-0021](../adr/0021-operator-actions-and-backfills.md), the actions of an operator as audited runs; [ADR-0028](../adr/0028-the-silver-of-a-source.md) §13, the reset of Silver.

## Run for real

On 2026-12-23, at `131da08c`, with `sales.orders`. Bronze: `updated_at` renamed `modified_at` in the table of the source; the run under the old configuration (4, the column is missing), the run under the new one (4, the refusal above), `reset-state --keep-watermark` (0, with its warning) and the run after it (0, the next batch), once with `schema.renames` and once without. Silver: the mask of a column changed from `hmac` to `redact`; the run (4), `reset-state --layer silver` (0, with its warning) and the run after it (0, a rebuild of 1,224 rows). The reset that is refused while a batch is planned was not run here.

Held by tests: `BreakingChangeSpec` and `SilverRebuildSpec` (the refusals), `ResetStateSpec` and `ResetStateCommandSpec` (the reset, its warnings and its codes), `SilverOperatorActionsSpec` (the reset of Silver), `ReconcileDeletesSpec` (the warning of the marks).
