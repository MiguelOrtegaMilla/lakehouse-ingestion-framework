# The LogStore refuses a table that its registry does not know, or knows otherwise

The LogStore commits only to a table that it registered: one that was created through it, or that an operator gave it. A table that was moved, copied in or restored is at a path that the registry does not know; a table that was deleted is still known at its path. **Find out what is at the path and who made it, stop its writers, and then `adopt` the table that is there, or `reset` the registry of the one that is gone.**

## Symptom

Every run that writes the table ends in **4**, and running again gives the same. There are three messages, and each names its operation, whole and with the table.

A table that is there, and that the registry does not know: **`adopt`**.

```text
error: The run 01a2a493-913c-… of sales.returns failed (permanent): the LogStore refused a table of the run, and running again does not mend it: file:/…/lake/bronze/returns/sales is not a coordinated table: it was not created through this LogStore and has not been adopted, or this is not the path it is registered under. Once what is at that path has been looked at, and its writers are stopped, a table that the engine made is given to the LogStore with: lakehouse-ingestion maintain-table adopt --table file:/…/lake/bronze/returns/sales --profile <file> --password <reference> --reason <text>. Nothing was committed to it
```

A table that the registry knows, and that is gone or was made again from nothing: **`reset`**. The first message is of a table that had been adopted, and the second of one that was made through the LogStore, whose commits the registry has.

```text
error: The run 01a2a491-edb1-… of sales.returns failed (permanent): the LogStore refused a table of the run, and running again does not mend it: file:/…/lake/bronze/sales/returns is being written from an earlier version than its registry knows: the table was adopted at version 1. If the table was deleted and created again, reset its registry first. If the table is gone, and is to be made again, its registry is reset with: lakehouse-ingestion maintain-table reset --table file:/…/lake/bronze/sales/returns --profile <file> --password <reference> --reason <text>. If it is there, with a log that was cut short, it is adopted again as it stands, once its log has been looked at, with readopt in place of reset. Nothing was committed to it
```

```text
error: The run 01a2ad3d-72e5-… of sales.returns failed (permanent): the LogStore refused a table of the run, and running again does not mend it: version 0 of file:/…/lake/bronze/sales/returns is committed and acknowledged, and its file is not in the log: it was deleted, or this is not the storage its writers use. If the table was dropped, reset its registry. If the table is gone, and is to be made again, its registry is reset with: lakehouse-ingestion maintain-table reset --table file:/…/lake/bronze/sales/returns --profile <file> --password <reference> --reason <text>. If it is there, with a log that was cut short, it is adopted again as it stands, once its log has been looked at, with readopt in place of reset. Nothing was committed to it
```

A table that `is tainted` is neither: [another runbook](untaint-table.md).

## Check first

- **Is it the path that the table is registered under?** The first message says so itself. A lake reached by another name, as through a link or another mount, gives the same refusal, and the answer is then the path of the profile, not an adoption.
- **What is at the path, and who made it?** Its first commit and its last say:

  ```bash
  ls ~/lakehouse-data/lake/bronze/returns/sales/_delta_log/
  grep '"commitInfo"' ~/lakehouse-data/lake/bronze/returns/sales/_delta_log/00000000000000000000.json | python3 -m json.tool
  ```

  A table of the engine has the run and the batch of each commit in `observability.table_versions`, under the path that it had.
- **Are its writers stopped, the one that made it among them?** An adoption takes the table at the version that its log is at. A writer without the LogStore that goes on [taints it](untaint-table.md) at its next commit.
- **Is it a table that the engine made?** An adoption gives a table to the engine, which writes it from then on, and a source writes its rows with the columns of the engine (`_run_id`, `_batch_seq`, `_source_id`, and the rest). So `adopt` looks at the columns of the table first, in its log, and refuses one that lacks them, with the columns that it lacks: `is not adopted: it lacks the columns _run_id, _batch_seq, _source_id, which the engine adds to every row of a table of a source`. Under `_quarantine/` it asks for the columns of a quarantine; a table under `_staging/` is given its columns by each batch, and is not looked at. A table that is refused is somebody else's: give the source a table of its own, and leave that one to whoever made it.
- **For a table that is gone: is it meant to be gone?** `reset` forgets the commits that the registry knew of it. If the directory was deleted by mistake, restore it first: with the table back as it was, there is nothing to reset.

## Do

As `ingest_maintenance`, whose password is in no profile. **A table that was moved** has both sides, and is the case that was run: the configuration of the source names the new path, [its state is reset](reset-state.md) with `--keep-watermark`, the table is adopted where it is, and the registry of the path that it left is reset.

```bash
sbt "cli/run maintain-table adopt --profile conf/app/local.yaml --password env:INGEST_MAINTENANCE_PASSWORD --table file:/…/lake/bronze/returns/sales --reason 'the table of sales.returns, moved here from bronze/sales/returns on 2026-12-23 with its writers stopped: its log is the one it had, at version 0'"
```

```text
file:/…/lake/bronze/returns/sales was adopted at version 0, with the id 9a7d915f-…. It is written through the LogStore from the next version on.
It is recorded in the maintenance log, as asked by <user>: the table of sales.returns, moved here from bronze/sales/returns on 2026-12-23 with its writers stopped: its log is the one it had, at version 0
```

```bash
sbt "cli/run maintain-table reset --profile conf/app/local.yaml --password env:INGEST_MAINTENANCE_PASSWORD --table file:/…/lake/bronze/sales/returns --reason 'the table was moved to bronze/returns/sales on 2026-12-23: nothing is at this path'"
```

```text
The registry of the table at file:/…/lake/bronze/sales/returns was reset: a table can be created at its path again.
It is recorded in the maintenance log, as asked by <user>: the table was moved to bronze/returns/sales on 2026-12-23: nothing is at this path
```

Then run the source again.

**Since E12 (2026-12-31) the state of the source answers for its table too** ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §7), and two things of this page changed with it:

- **A table that was moved is adopted before the state of its source is reset.** `reset-state` reads the table that the source is given, through the LogStore, and records the last batch of the source that it has: the runs after it are held to that. A table that the registry does not know cannot be read, so the order is the configuration, `maintain-table adopt`, `reset-state --keep-watermark`, the run, and `maintain-table reset` of the path that it left.
- **After a `reset` alone, of a table that was deleted to be made again, the next run is refused** (4): the control plane has batches as written to a table that is not there, and what the table lost is not read again without somebody saying so. The message names the command, `reset-state --source <id> --reason <text>` with the watermark that is wanted, after `abandon-batch` where a batch was left planned. The run after it makes the table again, with its next batch.

  ```text
  error: The run 01a2cb…  of sales.returns failed (permanent): the table at file:///…/lake/bronze/sales/returns is not there, and the control plane of this run has #1 as the last batch of the sequence that was written there. What the control plane wrote there is gone: the table was lost, replaced, or put back from a copy that is earlier than its last batch. … To go on from the table as it is, an operator resets the state of the source (reset-state --source sales.returns --reason <text>, with --keep-watermark, --watermark or --forget-watermark), …
  ```

Both end in 0 for an operation made and recorded, in 3 while the table is written or the coordination database does not answer, and in 4 for one that the log or the registry of the table does not bear out, with nothing changed. A table asked for twice is one of those: `is registered already. A registered table is adopted again. Nothing was changed`. So is one without the columns of the engine, or whose log does not say its columns in a way that the command reads: `is not adopted: its columns could not be looked at`.

## Verify

- The next run of the source ends in 0, and commits the version after the one that the table was adopted at: `committed the batch sales.returns/bronze#2: … into bronze/returns/sales at version 1`.
- Each operation is in the maintenance log, read as the owner of its schema (`ingest_migrator`), with who asked, why, and what it found: the version and the id of the table for an adoption, the entries that it forgot for a reset.

  ```sql
  SELECT operation, table_uri, requested_by, reason, detail
    FROM delta_coordination.maintenance_log ORDER BY made_at DESC LIMIT 2;
  ```

## Do not

- **Do not adopt a table to get a run through.** What is adopted is written by the engine from then on. A table that is somebody else's stays theirs, and the source is given another. Nor give such a table the columns that `adopt` asks for, to get it through: they are what tells a table that the engine made.
- **Do not adopt under a writer.** The version that is registered is the one that the log is at when the operation looks, and a commit that lands after it without the LogStore taints the table.
- **Do not reset the registry of a table that is there**, to make a refusal go away: the registry is what tells a commit that is the table's from one that is not.
- **Do not write a row of `delta_coordination.coordinated_table` by hand.** The operations look at the log of the table first, refuse what it does not bear out, and record who asked. An `INSERT` does none of the three.

## More

- [The guide](../operations/running-a-source.md#when-the-logstore-refuses-a-table-maintain-table): the four operations, their codes and their role.
- [ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md) §3: the registry of tables, what an adoption records, and why the writers are to be stopped.

## Run for real

On 2026-12-23, at `131da08c`, with `sales.returns`. A table of Bronze moved to another path, with the configuration of the source: the run (4, its configuration changed), `reset-state --keep-watermark` (0), the run (4, the first refusal above), `maintain-table adopt` (0), the run (0, the next version), `maintain-table reset` of the path that it left (0), and `adopt` asked again (4). And a table deleted under its registry: the run (4, the second refusal above), `maintain-table reset` (0), and the run (0, the table made again with its planned batch). A table made by hand, without the columns of the engine, was adopted then (0), and the run after it refused (4): since P12.8 the adoption itself refuses such a table (4), and names the columns that it lacks, which `MaintainTableCommandSpec` runs.

The two changes of E12 above were not run for real again: they are run by `MaintainTableCommandSpec` ("a table that is gone under its registry is reset by the command its run names") and `StateBeforeAPlanSpec`, and this page is gone over whole with the runbooks of E12.

Held by tests: `MaintainTableCommandSpec` (the operations, what they say and record), `TableMaintenanceSpec` (what each refuses), `PostgresRegistryMaintenanceSpec`. The text of the three refusals of a run quoted above, with the command that each names, is held by `FailuresSpec` and, from the run to the command that it names and the run after it, by `MaintainTableCommandSpec` (since P12.8: until then the refusals named no command, and the two that were run on 2026-12-23 ended at `Nothing was committed to it` right after what the LogStore says).
