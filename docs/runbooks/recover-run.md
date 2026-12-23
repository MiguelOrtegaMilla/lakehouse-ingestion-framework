# A run died halfway

A process of `run` ended without saying how its run ended: it was killed, its machine went down, or it ran out of memory. **The answer is to run the source again, and to wait if it says so.** Nothing is mended by hand: the next run of the source finishes what the dead one left.

## Symptom

- The process ended in a code that the application does not choose: **137** (`kill -9`, or the out-of-memory killer), **143** (`SIGTERM`), **1** (an error of the JVM itself), or it is gone with its machine. The last line of its log is not `the run … ended: …`.
- The next trigger of the source ends in **2**, for as long as the lease of the dead run lasts (`leases.ttl`, two minutes unless the profile says otherwise):

  ```text
  The run 01a2a479-7e50-… of sales.orders was skipped: the run 01a2a479-4cb7-… holds the lease of the source, until 2026-12-23T19:57:42.653372Z at the latest. Nothing was read or written.
  ```
- `observability.runs_in_flight` has the dead run for as long as its lease lasts, with the batch that it had planned and the process that it was (`instance_id`: host, process and start). After that the view no longer has it, and its row in `observability.runs` says `RUNNING` until the next run of its source.

## Check first

```sql
SELECT run_id, batch_seq, instance_id, lease_expires_at, since_last_moved
  FROM observability.runs_in_flight WHERE source_id = 'sales.orders';

SELECT batch_seq, status FROM observability.batches
 WHERE txn_app_id = 'sales.orders/bronze' ORDER BY batch_seq DESC LIMIT 3;
```

- **Is the process of `instance_id` gone?** If it is still there, frozen or slow, stop it. It is not needed for what follows to be safe: a run that outlived its lease is refused by the LogStore when it comes to commit, by the epoch of its lease ([ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md)). But a process that is left takes memory, and its lease is renewed for as long as it lives.
- **A batch that says `PLANNED`** is what the dead run left: the next run finishes it before it plans anything. None planned, and the run died between two batches: the next run plans the next.

## Do

Run the source again, as it is run always, once the time that the skipped run named has passed. An orchestrator that runs the source at every trigger does this by itself, and a `2` meanwhile is not a failure.

```bash
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

It takes the lease, marks the dead run `ABANDONED`, and finishes its batch. What it says tells how far the dead run had got:

| It ends in | And says | Which means | Then |
|---|---|---|---|
| **0** | `committed the batch sales.orders/bronze#5, which a run before it had written and not committed: nothing was read, into bronze/sales/orders at version 4` | The dead run had written its rows to the table and died before saying so. The batch is committed as it is in the table: rolled forward | Nothing |
| **0** | `committed the batch sales.orders/bronze#7: 192 rows read, 192 written, …`, and at the end `after a batch that a run before this invocation left` | The dead run had planned its batch and written nothing. The same plan was run again, whole | Nothing |
| **2** | `was skipped: … holds the lease of the source, until …` | The lease has not run out yet | Wait until the time it says |
| **3** | That the batch was given up because its files changed after they were planned | Files of the landing zone were replaced meanwhile. The batch is given up by the run itself ([ADR-0018](../adr/0018-a-run-gives-up-a-batch-whose-source-changed.md)) | Run again: it plans anew |
| **4** | The command that mends it, in the message | The plan cannot be finished as it is, or the configuration changed in a way that the table cannot follow | [`abandon-batch`](../operations/running-a-source.md#when-a-source-is-stuck-abandon-batch) where the message names it; [`reset-state`](../operations/running-a-source.md#when-a-sources-configuration-changed-reset-state) where it names that |

The same holds for `run --layer silver`, with the lease and the batches of `sales.orders/silver`.

## Verify

```sql
SELECT run_id, status, batch_seq, lease_epoch, rows_written
  FROM observability.runs WHERE source_id = 'sales.orders' ORDER BY started_at DESC LIMIT 4;
```

```text
    run_id     |     status     | batch_seq | lease_epoch | rows_written
---------------+----------------+-----------+-------------+--------------
 01a2a47e-8b25 | SUCCEEDED      |         5 |           6 |          168
 01a2a479-7e50 | SKIPPED_LOCKED |           |             |
 01a2a479-4cb7 | ABANDONED      |         5 |           5 |
 01a2a479-3bc5 | SUCCEEDED      |         4 |           4 |          154
```

The dead run is `ABANDONED`, the run that finished its batch is `SUCCEEDED` under the next epoch with the rows of the batch, the batch is `COMMITTED` in `observability.batches`, and `runs_in_flight` has nothing of the source. The table has each batch once: `observability.table_versions` has one version for it.

## Do not

- **Do not delete or change a row of the control plane** to free the lease sooner. The lease is what keeps two runs from writing one batch, and it runs out by itself.
- **Do not delete files of the table, or of its `_delta_log`**, to "undo" what the dead run wrote. What it wrote is either the batch, which the next run commits, or files that no commit names, which [`vacuum`](../operations/running-a-source.md#deleting-what-a-table-has-no-longer-vacuum) deletes.
- **Do not use `reset-state` or `reprocess` for this.** They read again what is already ingested. A run that died needs neither.
- **Do not shorten `leases.ttl` to recover faster** without reading what it must be longer than ([the reference](../configuration/reference.md)): a lease shorter than a renewal can take has live runs lose it.

## More

- [The guide](../operations/running-a-source.md#running-a-source): what a run records, and its exit codes. [Discovery §14.1](../architecture/00-architecture-discovery.md#141-exit-codes-the-contract-with-the-orchestrator): the codes that the application does not choose.
- [ADR-0005](../adr/0005-batch-wal-and-idempotent-writes.md), the protocol of a batch and its recovery; [ADR-0006](../adr/0006-source-leases-with-epoch-fencing.md), the lease.

## Run for real

On 2026-12-23, at `131da08c`, with `sales.orders`: a `run` killed with `kill -9` as its fifth batch was written and not yet committed (137; the next run skipped, 2; and after the lease ran out, the batch rolled forward, 0), and another killed as its seventh batch was planned, before it wrote (137; the plan run again, 0). The outcomes 3 and 4 of the table were not run here.

Held by tests: `KilledRunSpec` and `KilledSilverRunSpec` (a process killed at every point of a batch, and what the next run says), `RunCommandSpec` (the skipped run and its message), `RecoverySpec`.
