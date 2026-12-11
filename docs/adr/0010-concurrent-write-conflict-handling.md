# ADR-0010 — Handling concurrent write conflicts on shared Delta tables

| | |
|---|---|
| **Status** | Accepted (consequence of D3, 2026-09-25) |
| **Related** | [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0005](0005-batch-wal-and-idempotent-writes.md), [ADR-0008](0008-layer-responsibilities.md) |
| **Superseded in part** | [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md) (P8.1, 2026-11-26) replaces §2, the retry policy: a budget of time from the profile, in place of a count of attempts. §2 keeps its original text and points to it. [ADR-0025](0025-the-schema-policy-of-a-source.md) (P9.2, 2026-11-28) has a conflict that asks for a re-plan retried within that budget, where the policy of the schema takes the table as it is now, in place of the "retry once" of `ProtocolChangedException` in §1, which keeps its original text and points to it. [ADR-0028](0028-the-silver-of-a-source.md) (P10.2, 2026-12-01) has the engine put the partition of the writers of a table in the condition of a `MERGE` where it is `_source_id`, and no other (§7), in place of whatever column of §3, which keeps its original text and points to it; and amends §5, the settings of a session, which are set just before a `MERGE` and always taken off after it (§5). |
| **Amended by** | [ADR-0031](0031-a-compaction-beside-ingestion.md) (P11.2, 2026-12-08; built in P11.8, 2026-12-11): an `OPTIMIZE` is a writer of the tables of the engine, with the conflicts that P11.1 pinned: none with an append, and one with a `MERGE` that takes a file away, either way. A compaction of Silver that loses to a run is tried again by its own attempts, and then under the leases of its writers ([ADR-0033](0033-how-a-compaction-takes-the-leases-of-its-writers.md)); a run that loses to it is tried again as for any conflict. The text below is as it was accepted. |

## Context

With Type 2 concurrency, several processes commit to the same Delta table:
- fan-in sources;
- a backfill alongside the incremental run;
- `OPTIMIZE` alongside ingestion.

Conflicts happen at two levels, and they must not be confused:

| Level | What happens | Who handles it |
|---|---|---|
| **Physical**: two writers try to create the same version N | The LogStore's `INSERT` for `(table, N)` fails for the loser → `FileAlreadyExistsException` | **Delta internally**: `OptimisticTransaction` checks the winning commits for logical conflicts; if there are none, it retries at N+1 transparently. Counted as `commit_contention`. |
| **Logical**: a concurrent commit invalidates what our transaction read or deleted | Delta raises a `DeltaConcurrentModificationException` subclass | **The engine**, per the classification below. Counted as `write_conflicts`. |

Blind appends (Bronze) have no read set, so they **never** conflict logically with each other.¹ Fan-in to Bronze only produces physical contention, which Delta absorbs.

¹ *Corrected in P10.2 (2026-12-01).* This said "so under Delta's default `WriteSerializable` isolation they never conflict". Delta 4.4.1 checks a commit as serializable: an append by another fails a `MERGE` that read the partition it is written to, and one that names no partition (`DeltaMergeContractSpec`, P10.1). Two appends have nothing that either can invalidate, under one level or the other. The decision is unchanged.

## Decision

### 1. Classification of Delta conflict exceptions (`io.delta.exceptions.*`, verified in 4.4.0)

| Exception | Meaning | Class | Engine reaction |
|---|---|---|---|
| `ConcurrentAppendException` | Files were added to data our transaction read (`MERGE`/`UPDATE`/`DELETE`) | **Retry** | Re-run the whole operation on a fresh snapshot |
| `ConcurrentDeleteReadException` | Files we read were removed (e.g. by `OPTIMIZE` or another `MERGE`) | **Retry** | Same |
| `ConcurrentDeleteDeleteException` | We and another transaction removed the same files | **Retry** | Same |
| `ConcurrentWriteException` (generic) | Other write–write conflict | **Retry** | Same |
| `MetadataChangedException` | Concurrent metadata change: typically **schema evolution by another writer** | **Re-plan** | Reload the table schema, re-evaluate the source's schema policy (P9) against it. Compatible → retry; policy says `fail` → permanent. |
| `ProtocolChangedException` | Concurrent protocol / table-feature upgrade | **Re-plan** | Check that this client supports the new protocol → retry once; otherwise permanent. |

> **The re-plan, as built from P9 ([ADR-0025](0025-the-schema-policy-of-a-source.md) §10, P9.2, 2026-11-28):** the policy of the schema of the source is looked at against the table as another writer left it. A table that it takes is a conflict retried within the budget of the run (ADR-0022 §5), which ends in 3 when the budget runs out; one that it refuses is permanent at once. A `ProtocolChangedException` comes only to the engine's own commit that turns type widening on, and is retried the same way.
| `ConcurrentTransactionException` | Another transaction committed with **our `txnAppId`** concurrently | **Identity** — never blind-retried | This means two writers with the same identity: a zombie, or a coordination bug. Go to recovery: if the table's `txn` version is `≥ batch_seq`, roll forward (the other writer committed the same immutable plan); otherwise fail permanently and alert. |
| LogStore `IOException` (coordination unavailable) | PostgreSQL unreachable | **Transient** | Backoff retry of the step. **Never** fall back to an uncoordinated write. |
| LogStore integrity errors (`TAINTED`, unregistered table, content mismatch) | Uncoordinated writer or misconfiguration | **Permanent** | Fail (exit 4), alert, runbook |

### 2. Retry policy

- Bounded attempts (default 5), exponential backoff with **full jitter** (base 500 ms, cap 30 s), so that colliding writers do not retry in lockstep.
- A retry re-executes the **whole Delta operation**, re-reading the snapshot and recomputing the `MERGE` source. This is safe because every operation is idempotent: `txnAppId`/`txnVersion` for appends and `MERGE` (ADR-0005), and the plan is immutable.
- On exhaustion: transient failure (exit 3); the state is untouched (WAL batch stays `PLANNED`), so the next run replays it.

> **Superseded by [ADR-0022](0022-the-classification-of-failures-and-the-retries-of-a-run.md)** (P8.1, 2026-11-26): the budget of a run is one of time, from the profile (`retries.budget`, `first_backoff` and `max_backoff`), and not a count of attempts. It is shared with the failures that pass, and a retry resumes the run where it is durable: until its batch is committed, at step 2 of ADR-0005, which runs the whole Delta operation again on a fresh snapshot as this section has it.

### 3. Reducing `MERGE` conflicts in Silver fan-in tables

- A fan-in Silver table is **partitioned by the column that separates its writers** (typically `_source_id`, or a business partition the sources already own, such as region).
- The engine puts that partition **literally in the `MERGE` condition** (`t._source_id = 'crm_es' AND t.<key> = s.<key>`). Delta's conflict detection then sees disjoint read sets, so writers on different partitions do not conflict. Without the literal predicate, a `MERGE` is treated as reading the whole table, and any concurrent append conflicts.
  > **Pinned in P10.1, and superseded in part by [ADR-0028](0028-the-silver-of-a-source.md)** (P10.2, 2026-12-01). With the partition as a literal in its condition, a `MERGE` is failed by no write to another partition; without it, by any write to its table, an append too; and a condition that ties the partition of the table to that of the rows given names no partition (`DeltaMergeContractSpec`). The literal that the engine can write before it reads a row is `_source_id`: a table partitioned by it has sources that write at once without meeting. A table of several sources that is partitioned by a key alone has no literal, since the values of a key are known only from the rows, and its `MERGE`s meet as conflicts that are retried (ADR-0028 §7). Such a table stays valid, as the rule below has it.
- **Config validation rule (generic, not business logic):** for a table written by more than one source, the key must include the partition column. Overlapping key spaces across sources would be a business-level merge rule, which is out of scope for the framework.
  - *As built (P3.5, 2026-11-17):* `Configuration` in `core`. Such a table must be partitioned, and the same way by every source that writes it. `_source_id` is the engine's own column and counts as part of every key without being listed in one; any other partition column must be among the keys of each source. A table that one source writes is partitioned as that source likes.
- **Maintenance:** `OPTIMIZE` is scoped by partition (`WHERE`) and scheduled away from active partitions where possible. Its conflicts with `MERGE` are classified as *retry*.

### 4. Silver cursor = Bronze Delta version

With several writers, `batch_seq` order ≠ commit order. Silver therefore tracks `last_applied_bronze_version` and reads Bronze by version range (ADR-0005 §5). The version order is total because every commit of the table is serialised by the LogStore.

### 5. Session isolation

Delta's DML idempotence confs are session-scoped. Every concurrent task (the in-JVM parallel runner, P11) runs in its own `SparkSession` from `spark.newSession()`.

> **Amended by [ADR-0028](0028-the-silver-of-a-source.md)** (P10.2, 2026-12-01): pinned in P10.1, two sessions that merge at once record each its own transaction, and the one that counts is the session of the table of the `MERGE`. The settings stay in a session after a `MERGE`, where every write takes them: they are set just before the `MERGE` and always taken off after it (ADR-0028 §5).

## Consequences

- Correctness does not depend on avoiding conflicts, only on classifying them. Partitioning is a *performance* measure that reduces retries.
- Two separate, real metrics per run: `commit_contention` (physical) and `write_conflicts` (logical).
- `ConcurrentTransactionException` becomes an alarm for coordination bugs, a second line of defence behind leases.
