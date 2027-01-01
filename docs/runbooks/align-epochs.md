# The control plane was made anew, or restored from an earlier copy

The schema `control` was lost and made again with `migrate`, or restored from a copy that is earlier than the lake, while the lake and the coordination store were kept. Two things of before are still there, and the new control plane knows neither: **the epochs** that the coordination store has in force for each lease, and **the batches** that each table has. The first is mended with one command. The second is not mended by any command yet: a source whose table has batches that the control plane does not remember is given tables of its own, or the control plane is restored from a later copy.

## Symptom

**First, every command that takes a lease ends in 4**: `run`, `backfill`, `compact`, `vacuum`, `erase`, and the actions of an operator on a source. The message names the key, the two epochs and the command:

```text
error: The run 01a2a5b3-38e4-… of sales.orders failed (permanent): the coordination store has the epoch 15 in force for sales.orders/bronze, and this run holds its lease under 1, which no run of this control plane gave up to a later one: the store remembers the epochs of another control plane, as it does when this one was made anew over it. Every run of the source is refused until an operator raises the epoch of its lease to the one in force, with the maintenance role (ADR-0036): lakehouse-ingestion maintain-table align-epochs --key sales.orders/bronze --profile <file> --password <reference> --reason <text>, or with --all in place of --key for every key that the store has an epoch of. This attempt read and wrote nothing
```

Running again gives the same, with the lease one epoch further: each run that is refused took the lease at the next number.

**Then, once the epochs are aligned, a source whose table has batches ends in 4** with another message:

```text
error: The run 01a2a5b3-7d43-… of sales.orders failed (permanent): the table at file:/…/lake/bronze/sales/orders has the batches of sales.orders/bronze up to #13, and the control plane of this run has none of them: they were written under another control plane, or under this one before it was restored from a copy that is earlier than the table. The batch that this run was to plan would take a number that the table has: Delta writes no batch under such a number, and its rows would be taken for written, so that what the source has that the table does not would be read by no run. Nothing was planned, read or written. Run the source with the control plane that wrote the table, restored from a copy that is later than the last batch of the table; or give the source a table of its own (targets.bronze.table), which it is read into from its start. Where this control plane is the one that goes on with the table, and the other is stopped for good, an operator takes the table over with recover-state, for sales.orders and with a reason, and the run after it goes on from what the table has (ADR-0037 §9)
```

`recover-state` is the third way on since E12 ([the guide](../operations/running-a-source.md#a-control-plane-that-does-not-have-what-its-tables-have-recover-state)), after the epochs are aligned as below. This runbook was run on 2026-12-24, before that command was built: the message ended then in `No command makes the state of a sequence again from its table`, and the steps below are as they were run.

A control plane that was restored from an earlier copy may give only the second: its leases may be at the epochs in force, and its tables are ahead of it. It says `knows them up to #<n>` in place of `has none of them`.

In `observability.runs`, each of those runs is `FAILED` with the start of its message, and no batch is planned:

```sql
SELECT layer, status, lease_epoch, left(error_message, 60) AS error
  FROM observability.runs ORDER BY started_at;
```

```text
 bronze | FAILED |  1 | the coordination store has the epoch 15 in force for sales.o
 bronze | FAILED | 16 | the table at file:/…/lake/bronze/sales/orders has the batche
 silver | FAILED |  2 | the table at file:/…/lake/silver/sales/orders has the batche
```

## Check first

- **Is the control plane of before gone, or is nothing run against it?** This is the one thing that the command cannot check. Two control planes that give leases for the same keys over one coordination store shut each other's runs out with every lease that they give, and each plans the batches of the same tables by its own count. Before anything else: the database of before is dropped, or no profile of any host points at it.
- **Was the coordination store kept?** The two schemas, `control` and `delta_coordination`, are in one database in the example profile and may be in two. This runbook is for a `control` that was lost while `delta_coordination` was kept. If the coordination store was lost as well, its registry knows no table: that is [another runbook](adopt-table.md), and there are no epochs to align.
- **Is a process of before still running?** It need not be stopped for what follows to be safe: once the leases are aligned, the first run of each key takes an epoch after every one that a process of before holds, and the store takes no commit of it from then on. It is stopped all the same, since nothing that it does will be taken.
- **Which keys are behind?** Every key that the store has an epoch of, which is what `--all` deals with. To see them before anything is changed, as the owner of the schema:

  ```sql
  SELECT epoch_key, epoch, announced_at FROM delta_coordination.writer_epoch ORDER BY epoch_key;
  ```

## Do

**1. Align the epochs**, as `ingest_maintenance`, whose password is in no profile:

```bash
sbt "cli/run maintain-table align-epochs --profile conf/app/local.yaml --password env:INGEST_MAINTENANCE_PASSWORD --all --reason 'the control database was lost with its volume on 2026-12-24 and made again with migrate; no process of before is running'"
```

```text
sales.orders/bronze: its lease was at the epoch 1, and is at 15, the one that the coordination store has in force. The next run that takes it takes 16.
sales.orders/silver: its lease was at the epoch 0, and is at 1, the one that the coordination store has in force. The next run that takes it takes 2.
The 2 leases that were raised are recorded in the maintenance log, as asked by <user>: the control database was lost with its volume on 2026-12-24 and made again with migrate; no process of before is running
```

It ends in 0. A lease that a run holds is left as it is, and the command ends in 3 and says which: run it again once that run has ended. A lease is never lowered, so running it twice changes nothing the second time:

```text
sales.orders/bronze: its lease is at the epoch 15, and the coordination store has 15 in force. Nothing to raise.
sales.orders/silver: its lease is at the epoch 1, and the coordination store has 1 in force. Nothing to raise.
No lease was raised, and nothing was changed.
```

**2. Run each source.** One whose tables have no batch of before goes on. One whose table has them is refused with the second message of the Symptom, for each layer, and there are two ways out today:

- **Restore the control plane that wrote the tables**, from a copy that is later than the last batch of every table, and start this runbook again: its leases may still be behind the store, and are aligned the same way.
- **Give the source tables of its own.** In its file, `targets.bronze.table` and `targets.silver.table` name tables that the lake does not have, and the source is run again:

  ```yaml
  targets:
    bronze: { table: bronze/sales/orders_2 }
    silver: { table: silver/sales/orders_2, partition_by: [_source_id] }
  ```

  ```bash
  sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
  sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
  ```

  ```text
  The run 01a2a5b5-529b-… of sales.orders committed the batch sales.orders/bronze#13: 237 rows read, 237 written, 0 rejected, into bronze/sales/orders_2 at version 12.
  The invocation of sales.orders made 13 runs and committed 13 batches.
  The run 01a2a5b5-7b4a-… of sales.orders committed the batch sales.orders/silver#1: 2343 rows read, 2343 written, 0 rejected, into silver/sales/orders_2 at version 0.
  ```

  The source is read from its start: a table from its `start`, and a landing zone with the files that it still has. **What the source no longer has is in the tables of before alone**: rows that were deleted from a database, files that were taken out of the landing zone. Those tables stay where they are, readable, and nothing of the engine maintains them from here on, since no source names them: `compact`, `vacuum` and `erase` reach the tables of the configuration. Whoever reads the lake is pointed at the new tables, and the tables of before are removed once nothing is needed of them. Until then **a request to erase a person does not reach them** ([the runbook](gdpr-erasure.md)).

**3. Put away what is of the source, and not of its tables.** Two tables of the lake are of a source whatever tables it is given: its quarantine in each layer (`_quarantine/<layer>/<source>`), with the records that its runs set apart, and the staging of its Silver (`_staging/silver/<source>`), where a batch keeps its rows while it writes them. They have the batches of before as well, under the same numbers, and a table of its own gives the source no other. From P12.8 a run plans no batch under a number that one of them has, and ends in 4: before, its batch ended in 0 with its records counted as set apart and none of them written. The message of step 2 names each beside the table, and a source whose tables are its own by now is told of them alone:

```text
error: The run 01a2ae65-… of sales.orders failed (permanent): the quarantine at file:/…/lake/_quarantine/bronze/sales.orders has the batches of sales.orders/bronze up to #13, and the control plane of this run has none of them: they were written under another control plane, or under this one before it was restored from a copy that is earlier than them. It is the quarantine of the source, whatever table the source is given. … Nothing was planned, read or written. Run the source with the control plane that wrote the table, restored from a copy that is later than the last batch of the table; or look at what it has, which the control plane of before set apart (quarantine --source sales.orders --layer bronze), and delete its directory, or move it out of the lake, and reset its registry (lakehouse-ingestion maintain-table reset --table file:/…/lake/_quarantine/bronze/sales.orders --profile <file> --password <reference> --reason <text>): the next run makes it again
```

For each table that a message names:

- **A quarantine**: read what it has first, with [`quarantine`](../operations/running-a-source.md#what-a-source-had-set-apart-quarantine), which reads it as it is. Then delete its directory, or move it out of the lake. Moved, it is nobody's from then on, as the tables of before: `expire-quarantine` reaches the quarantine of the configuration, so its records are kept for as long as the directory is, and they are text of the source that a request to erase a person does not reach.
- **A staging** holds nothing that is kept: delete its directory.
- **Then reset the registry of the table**, with the maintenance role, and run the source: the run makes the table again.

  ```bash
  sbt "cli/run maintain-table reset --profile conf/app/local.yaml --password env:INGEST_MAINTENANCE_PASSWORD --table file:/…/lake/_quarantine/bronze/sales.orders --reason 'the quarantine of sales.orders of the control plane that was lost on 2026-12-24, looked at and deleted'"
  ```

  ```text
  The registry of the table at file:/…/lake/_quarantine/bronze/sales.orders was reset: a table can be created at its path again.
  ```

## Verify

- The leases are at the epochs in force, or one run beyond them:

  ```sql
  SELECT l.lease_key, l.epoch AS of_the_lease, w.epoch AS in_force
    FROM control.source_lease l JOIN delta_coordination.writer_epoch w ON w.epoch_key = l.lease_key
   ORDER BY 1;
  ```

  Where the two schemas are in two databases, the two tables are read one after the other.
- The operation is in the maintenance log, a row for each lease that was raised, with who asked, why, the epoch in force and the number that the lease was at. It is read as the owner of the schema (`ingest_migrator`):

  ```sql
  SELECT entry_id, operation, epoch_key, requested_by, reason, detail
    FROM delta_coordination.maintenance_log WHERE operation = 'align_epochs' ORDER BY entry_id;
  ```

  ```text
   1 | align_epochs | sales.orders/bronze | <user> | the control database was lost … | {"epoch": 15, "numbered_from": 1}
   2 | align_epochs | sales.orders/silver | <user> | the control database was lost … | {"epoch": 1, "numbered_from": 0}
  ```
- The next run of each source ends in 0 and commits a batch, or ends in 4 with the message of the batches, of its table or of its quarantine or its staging, and never with that of the epochs.

## Do not

- **Do not delete from `delta_coordination.writer_epoch`.** It is what the error of a run said until P12.6, and it lets a writer of before commit: one that was stopped inside a commit is in turn again once the new epochs come to its number. The role of maintenance may no longer do it, and no other role is to.
- **Do not wait for the runs to get through on their own.** They do, and safely: each refused run takes the next epoch, the one that comes to the number in force is refused as well, since an epoch is of the run that announced it, and the one after it goes on. But that is one failed run for each epoch, of every key, with no record of who decided it or why.
- **Do not change `control.source_lease` by hand.** The command raises a lease under the lock of its row, never lowers one, leaves one that is held, and writes its row of the log first.
- **Do not make rows of `control.ingestion_batch` by hand to get a source past the second message.** The numbers are the least of what was lost: the state of the source, its watermark and the files that it took, would still be that of a source that never ran, and what it reads next would be written twice or not at all.
- **Do not run both control planes**, the one of before and the new one, against one lake.

## More

- [The guide, "A control plane that was made anew"](../operations/running-a-source.md): the command and its options.
- [ADR-0036](../adr/0036-the-epochs-of-another-control-plane-are-taken-up.md): why no epoch is forgotten, and why an epoch is of the run that announced it. [ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md): what an epoch fences.
- [ADR-0005](../adr/0005-batch-wal-and-idempotent-writes.md), As built P12.6: why no batch is planned under a number that its table has.
- [Discovery §20](../architecture/00-architecture-discovery.md#20-verification-items-facts-to-confirm-in-code-with-the-phase-that-closes-them): making the state of a sequence again from its table, which would let a source go on in the tables that it had, is open.

## Run for real

On 2026-12-24, at commit `cc70e1a5`, as [the index says](README.md#how-each-was-run): `sales.orders` ingested into Bronze (13 batches) and Silver, the schemas `control` and `observability` dropped and made again with `migrate`, a run (4, the first message), `align-epochs --all` twice, a run into each layer (4, the second message), the two tables renamed in the file of the source, and a run into each layer (0).

- The first message, with the command that it names: `IngestionServiceSpec` "a run told of an epoch that no run of its control plane announced fails for good".
- What `align-epochs` prints of a lease that it raised, of one that needs nothing and of a second run, and the line of the maintenance log for one lease: `MaintainTableCommandSpec` "the runs that the store refuses for the epochs of another control plane go on once the command that their error names has raised their lease". The line for several leases ("The 2 leases that were raised are recorded…") is held by no test.
- The second message, with what the table has, what the control plane knows and the two ways out: `BatchesNotRememberedSpec` "a control plane that was made anew plans no batch for a table that has batches" and "a control plane that was restored from a copy earlier than the table plans no batch under a number that the table has, and says so for good".
- That a writer of before commits nothing once the leases are aligned, and that the runs of a control plane that nobody aligned never write beside one: `EpochAlignmentSpec`.
