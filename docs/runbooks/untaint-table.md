# The LogStore refuses a table that is tainted

Somebody committed to a table of the lake without the LogStore: a notebook, another job, a tool. The LogStore found a commit in the log of the table that it did not coordinate, and refuses every write to the table from then on. **Stop whoever wrote, read the commit, decide that the table is right as its log has it, and adopt it again with a reason.**

## Symptom

Every run that writes the table ends in **4**. The message names the version that nobody coordinated, and the command that mends it:

```text
error: The run 01a2a489-65d5-… of sales.orders failed (permanent): the LogStore refused a table of the run, and running again does not mend it: file:/…/lake/bronze/sales/orders is tainted and refuses writes until an operator verifies and re-adopts it: version 4: the commit has no coordination entry, so a writer without this LogStore made it (found by <host>:<process>:<application>). Once its log has been looked at and is right, it is adopted again with: lakehouse-ingestion maintain-table readopt --table file:/…/lake/bronze/sales/orders --profile <file> --password <reference> --reason <text>. Nothing was committed to it
```

Running again gives the same. Readers go on: a run into Silver still reads a table of Bronze that is tainted, the foreign commit with the rest.

## Check first

- **Who wrote, and are they stopped?** This is the mending. A table that is adopted again while the other writer goes on is tainted again at its next commit, and between two commits that do not know of each other one can replace the other: it is what the LogStore is there to prevent. Every writer of the lake has the LogStore, or does not write.
- **What did the commit do?** The version is in the message. Its commit says the operation, when, and with what:

  ```bash
  grep '"commitInfo"' ~/lakehouse-data/lake/bronze/sales/orders/_delta_log/00000000000000000004.json | python3 -m json.tool
  ```

  ```text
  "operation": "DELETE", "operationParameters": { "predicate": "[\"(status#3 = cancelled)\"]" },
  "engineInfo": "Apache-Spark/4.1.4 Delta-Lake/4.4.1", "operationMetrics": { "numDeletedRows": "76", … }
  ```

  And it is the version that no batch made: `observability.table_versions` has every version that the engine wrote, and not this one.

  ```sql
  SELECT version, made_by, source_id, batch_seq FROM observability.table_versions
   WHERE table_path = 'bronze/sales/orders' ORDER BY version;
  ```
- **Is the table right as it is now?** Adopting it again takes the log as it is, the foreign commit included: it does not undo it, and it does not judge it. If the commit is not wanted, whoever made it undoes it first, with the tool that made it, and the log is read again. `readopt` is the last thing done, once.
- **Are the runs of the table stopped?** `readopt` ends in 3 if the table is written while it is maintained. The sources that write a table are those that `validate` lists with it, and none of them is to be in `observability.runs_in_flight`.

## Do

As `ingest_maintenance`, whose password is in no profile:

```bash
sbt "cli/run maintain-table readopt --profile conf/app/local.yaml --password env:INGEST_MAINTENANCE_PASSWORD --table file:/…/lake/bronze/sales/orders --reason 'version 4 is the DELETE of cancelled orders that the sales team ran from a notebook on 2026-12-23: 76 rows, meant, and the log is whole'"
```

```text
file:/…/lake/bronze/sales/orders was adopted again at version 4; its taint was cleared: version 4: the commit has no coordination entry, so a writer without this LogStore made it (found by …); its registry and its log agreed. It is written from the next version on.
It is recorded in the maintenance log, as asked by <user>: version 4 is the DELETE of cancelled orders that the sales team ran from a notebook on 2026-12-23: 76 rows, meant, and the log is whole
```

Then run the sources of the table again, as always.

**If the commit deleted or changed rows of Bronze, Silver does not follow it.** A run into Silver reads what the commits of Bronze added, and a `DELETE` or an `UPDATE` made by another writer adds nothing: the run after it commits a batch of no rows, and Silver keeps the rows as they were. Where Silver is to have what Bronze has now, [reset the state of the source in Silver](reset-state.md) and run it: the rebuild reads Bronze whole. To delete the rows of a person, the command is [`erase`](../operations/running-a-source.md#deleting-the-rows-of-a-person-erase), which deletes from both.

## Verify

- The next run of the source ends in 0 and commits the next version of the table.
- The operation is recorded, with who asked and why, and what it found. The maintenance log is read as the owner of the schema (`ingest_migrator`): the role of maintenance writes a row, and reads none.

  ```sql
  SELECT operation, requested_by, reason, made_at, detail
    FROM delta_coordination.maintenance_log ORDER BY made_at DESC LIMIT 1;
  ```

  ```text
  readopt | <user> | version 4 is the DELETE of … | 2026-12-23 20:13:47+00 | {"version": 4, "cleared_taint": "version 4: the commit has no coordination entry, …", "version_before": -1, "removed_entries": []}
  ```
- `observability.table_versions` has the versions that the engine wrote, on both sides of the one that it did not.

## Do not

- **Do not adopt a table again without reading the commit.** The taint is the only notice there is that somebody else wrote. The reason that is recorded is what an audit has of the decision.
- **Do not delete the row of `delta_coordination.table_taint`, or the file of the commit.** The first leaves a registry that does not know of a version that the log has. The second takes a version away from a table whose readers may have read it.
- **Do not adopt it again and again under a writer that goes on.** Each time, the commits of one of the two can be lost.
- **Do not use `adopt` or `reset` here**: they are for [a table that the registry does not know, or that was dropped](../operations/running-a-source.md#when-the-logstore-refuses-a-table-maintain-table), and are refused for this one.

## More

- [The guide](../operations/running-a-source.md#when-the-logstore-refuses-a-table-maintain-table): the four operations, their codes and their role.
- [ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md) §3, how a commit that nobody coordinated is found, and why writes stop; [discovery §20](../architecture/00-architecture-discovery.md#20-verification-items-facts-to-confirm-in-code-with-the-phase-that-closes-them), a row taken away from Bronze by another writer and the ranges of Silver.

## Run for real

On 2026-12-23, at `131da08c`, with `sales.orders`: a `DELETE` of 76 rows made in its table of Bronze by a session of Spark and Delta without the LogStore; the run after it (4, the refusal above); `maintain-table readopt` (0); and the run after that (0, the next version). Then, with Silver made, a second `DELETE` of 95 rows: the run into Silver over the tainted table (0, a batch of no rows, and the rows still in Silver), and `readopt` again (0). A commit that is undone before the table is adopted again, and `readopt` under a writer (3), were not run here.

Held by tests: `UncoordinatedWriterSpec` and `PostgresLogStoreWriteSpec` (the taint), `FailureClassesSpec` (the run that ends in 4, and its message), `MaintainTableCommandSpec` (the operation, what it says and what it records).
