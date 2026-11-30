# ADR-0009 — Detecting deletes in the source

| | |
|---|---|
| **Status** | Accepted (2026-09-25) |
| **Superseded in part** | [ADR-0028](0028-the-silver-of-a-source.md) (P10.2, 2026-12-01): how the rows that are gone are marked. No `MERGE` has the clause `WHEN NOT MATCHED BY SOURCE`; the rows that are missing are read by the `MERGE` itself from the partition of its source (§8). The strategies of the table below stand. The decision keeps its original text and points to it. |

## Context

An incremental extraction by `updated_at` cannot see rows deleted in the source.

## Decision

| Load mode / source capability | Strategy |
|---|---|
| Full load | Implicit: rows absent from the snapshot are soft-deleted in Silver with `MERGE … WHEN NOT MATCHED BY SOURCE THEN UPDATE SET _is_deleted = true, _deleted_at = …` |
| The source has a soft-delete column (`deleted_at`, `is_deleted`) | Use it (`deleted_flag_column` in metadata); zero extra cost |
| Incremental, no soft-delete column | **Key reconciliation**: an explicit `reconcile-deletes` run reads only the primary-key column(s) from the source, anti-joins them with the current Silver keys and soft-deletes the missing ones. The orchestrator invokes it periodically. Deletes are detected one reconciliation cycle late. |
| Real CDC (Debezium / logical replication) | Future evolution |

- Deletes in Silver are **soft** (auditability).
- Physical deletion is reserved for GDPR erasure (discovery §11), followed by `VACUUM`.
- The reconciliation `MERGE` of a fan-in table is scoped to the source's partition (ADR-0010), so it never soft-deletes another source's rows.

> **Superseded in part by [ADR-0028](0028-the-silver-of-a-source.md)** (P10.2, 2026-12-01). P10.1 pinned what Delta 4.4.1 does with a `MERGE` that has a clause for the rows that it was not given (`DeltaMergeContractSpec`): with the partition of the source as the condition of the clause it marks the rows of that partition alone, but it reads every partition of the table and writes again every file that has a row that it was not given, those of the other sources too. It is scoped to nothing, fails under any write to the table, and fails the `MERGE` of another source. So no `MERGE` of the engine has that clause: for a full load and for a reconciliation alike, the rows of the partition of the source that are missing are read from the table by what the `MERGE` is given, in its transaction, and given to it as deletes (ADR-0028 §8). Three things more are in that ADR: a full load of a table that was emptied leaves a commit in Bronze, which says so; a reconciliation also brings back a row that is marked and whose key the source has; and a rebuild of Silver does not have what a reconciliation marked, until the next one. The column that marks a row is `deletes.column`, with `deletes.strategy: deleted_flag`, since P3.

## Alternatives

- **A periodic full reload for every table**: correct but too expensive for large tables. Kept as an option for small ones (`mode: full`).
- **Triggers in the source**: invasive, and usually not allowed.
- **CDC now**: needs Kafka/Connect infrastructure; out of scope.

## Consequences

Delete latency is bounded by the reconciliation frequency, and this is documented per source. Reconciliation reads only an indexed key column, which is cheap on the source.
