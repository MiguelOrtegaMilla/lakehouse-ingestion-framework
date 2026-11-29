# ADR-0027 — A field within a struct, the elements of an array and the values of a map follow the schema policy of their source as a column does

| | |
|---|---|
| **Status** | Accepted (P9.11f, 2026-11-29) |
| **Supersedes in part** | [ADR-0025](0025-the-schema-policy-of-a-source.md) §3, where a field added or removed inside a struct is incompatible and "evolution inside a nested column is not in P9". A field within a struct is held to the policy as a column is (§1, §2), and the key of a map is widened as a leaf is (§2). The section keeps its original text and points here. |
| **Amends** | [ADR-0025](0025-the-schema-policy-of-a-source.md) §2, `rescue`: a value rescued within a column is kept by its path (§5). §7: a batch of files is read as one schema by the same rule within a struct (§4). §11: the record of a commit says a change within a column by its path (§6). |
| **Related** | [ADR-0008](0008-layer-responsibilities.md), [ADR-0013](0013-application-security-baseline.md), [ADR-0014](0014-stack-versions-pinned-at-p1.md), [ADR-0026](0026-a-commit-names-the-version-its-rows-were-shaped-against.md) |

## Context

ADR-0025 holds each column of a read to its table, and stops at the column: a change inside a struct, an array or a map is a change of the type of its column, taken by `widen` only where the shape is the same. So a producer of Parquet that adds a field to a struct, the most common change of a nested schema, stops its source in 4, under every value of the policy. Within a batch it is the same: two files, one with `struct<a>` and one with `struct<a,b>`, which Spark's merge of schemas read together up to P9.9c, have been a column of two types since then, and fail their batch. The review of P9.6 to P9.9 found it, and proposed to write it down as a limit. That was not accepted.

Structs reach Bronze from Parquet and from a connector of its own. CSV and JSON are text in Bronze (ADR-0008), with an object of JSON kept as the text it was written as, and PostgreSQL gives arrays and no struct. The case that matters is the one of the lines of an order: an array of structs.

P9.11e pinned what Delta 4.4.1 and Spark 4.1 do, with no code of the engine (`DeltaSchemaContractSpec`, `SparkNestedTypesContractSpec`):

- **Delta adds a field within a struct by `mergeSchema`**, at the end of the struct, also in the elements of an array and in the values of a map, and refuses the rows without it (`DELTA_METADATA_MISMATCH`). A field added and one widened by the same rows are one change of the metadata.
- **Delta takes rows whose struct lacks a field of the table**, with nothing in it, with `mergeSchema` or without, in an array too. It takes the fields of a struct by their names, in any order and any case.
- **Delta widens the key of a map** under type widening, as it widens a value, with every key kept.
- **Delta refuses two fields of a struct whose names differ only in their case** (`DELTA_DUPLICATE_COLUMNS_FOUND.DATA`), and a name within a struct with one of ` ,;{}()\n\t=`, as it refuses the name of a column. `element`, `value`, `a.b` and `a[b]` are names that it takes.
- **Spark joins rows of two shapes by name** (`unionByName` with `allowMissingColumns`), with nothing in a field that one of them lacks, in a struct and in the elements of an array, by the names of the fields whatever their order or case. **Not in the values of a map**: rows of two shapes there are refused (`INCOMPATIBLE_COLUMN_TYPE`).
- **Spark casts a struct by the place of its fields, and not by their names.** A cast of `struct<a,b>` to `struct<b,a>` gives the value of `a` to `b` and the other way round, without a word, in the elements of an array too. A cast to a struct with a field more is refused.

## Decision

**A field within a struct follows the policy of its source as a column does. The decision goes down into the fields of a struct, the elements of an array and the values of a map, and the engine gives every value the shape of its table by the names of its fields.**

1. **A field is matched as a column is.** By its name, case aside, under the spelling of the table (ADR-0025 §6); the fields of a struct of the read and of the table are paired by name, wherever they are in the struct. `schema.renames` names columns, and not fields: a rename is of the first level (§7).
2. **Each value of the policy, for a field:**
   - `add`: a field that the table does not have is added to its struct, at its end, in the commit of the rows, with `mergeSchema` (ADR-0025 §11).
   - `null`: a field of the table that the read lacks has nothing in the rows. `fail`: the batch is refused, naming the column and the path of the field. As for a column (ADR-0025, as built P9.11), each part whose rows each have every column of it is held to every field of the table as its commit leaves it.
   - `widen`: by leaf, by the widenings of ADR-0025 §3, also beside a field added by the same rows. **The key of a map is a leaf for `widen`**: Delta widens it with every key kept, and a widening makes no two keys one. Under `fail` it is refused, as any widening is.
   - `rescue`: see §5.
   - **Refused always (4), under any value:** two fields of a struct whose names differ only in their case, which Delta refuses; a change of the key of a map that is not a widening, as a field added to or missing from a struct that is a key, since keys are told apart by equality and the change could make two keys one or one key two; a change of kind (a struct where the table has a number, an array where it has a struct), as ADR-0025 §3 has it.
3. **The engine gives every value the shape of its table, by name.** A struct is made again with the fields of the table, in its order, each from the field of its name in the read, or with nothing in it; an array element by element; a map value by value, its keys cast where they are widened. Never a cast from a struct of other fields, or of the same fields in another order: Spark casts by place (P9.11e). A struct, an array, an element or a value that is null stays null. A column whose type in the read is the table's is not made again. What Delta does with a struct that lacks a field is not relied on: the policy decides, and Delta is given rows of the shape of the table.
4. **Within a batch, the parts are joined by the same rule.** `struct<a>` and `struct<a,b>` are one column of `struct<a,b>`; a leaf of a type and of a widening of it, of the wider; two that are not, a column of two types that fails the batch, naming the path, both types and both parts (ADR-0025 §7). The union is the decision's, and the read of Parquet keeps no union of its own. Spark does not join the values of a map of two shapes (P9.11e), so each group of files is given the type of the batch, by the same making again as the write (§3), before the groups are joined.
5. **`rescue` keeps the leaves that the table does not have, by their path**, and none of those that it has: within a struct as an object of its fields, `{"s":{"b":"x"}}`; within an array as a list of the same length, each element by its place; within a map as an object by key. A row with no leaf rescued has nothing in `_rescued_data`, never `{"s":{}}`. A column that `columns` says holds personal data or is masked, with a leaf that the table does not have, is refused whole, as a column is (ADR-0025, as built P9.6): its values would be out of reach of a mask of Silver.
6. **The record of a commit says a change within a column by its path** (ADR-0025 §11). What it says of the first level is as it was, and a commit with no change within a column is written as before. A change within one is under `within`, which has the lists of the first level (`added`, `widened`, `rescued`, `missing`), each entry an object with the column (`name`), its `path` and what an entry of that list has (`type`, `from` and `to`). A path is a list of steps: the name of a field, `{element}` for the elements of an array, `{key}` and `{value}` for the keys and the values of a map. No field of a table can be named so, since Delta refuses braces in a name within a struct (P9.11e); `element` or `value` alone could be a field's name.
7. **Names and types within a struct are written printable** (`Text.printable`) in every message of the engine and in the record of a commit, as the names of columns are (ADR-0025, as built P9.8). A name within a struct that Delta refuses fails its batch in 4, and has no way on but the file written again: a rename is of the first level.

## Alternatives

| Option | Verdict |
|---|---|
| Write the limit down (the review's proposal) | A field added to a struct of Parquet would stop its source under every policy. Rejected by the user at the review. |
| Leave the fields to Delta, by `mergeSchema` | Delta adds a field and fills one that the rows lack, so `fail` would not hold and `missing` would not be said; and the rows of a batch of two shapes cannot be joined in the values of a map. Rejected. |
| Give the rows the type of the table by a cast | Spark casts a struct by place: a struct with its fields in another order is written with each value in the other's field, without a word. Rejected. |
| Rescue the whole value of the column | It keeps the fields that the table has twice, and saves nothing of finding whether there is anything to rescue. Rejected. |
| No rescue within arrays and maps | The lines of an order are the case of Parquet that this is for. Rejected. |
| Refuse every change of the key of a map | Delta widens a key with every key kept, and a widening makes no two keys one. Refusing it is a gap that `widen` does not need. Rejected (*a point of the user's*). |
| Renames of fields, by path | Not needed for the policy: a field is matched case aside, and a field of a name that Delta refuses is rare. A candidate, not built. |
| Changes within a column in the same lists as those of the first level | `rescued` and `missing` are lists of names: they would mix names and objects. Rejected for `within`, which leaves every list of one kind and the record of a commit with no nested change as it was. |

## Consequences

- **Changed in behaviour:** under `add`, a batch of Parquet with a field added within a struct, in an array or in a map is written, where it failed in 4; a batch of files of `struct<a>` and `struct<a,b>` is read, where it failed for a column of two types; under `widen`, the key of a map is widened.
- **What the rows cost:** a column whose type in the read is not the table's is made again, element by element within an array and value by value within a map, by Spark's functions of higher order. One whose type is the table's costs nothing more.
- **The record of a commit** has `within` where a change is within a column; a reader of the first level reads what it read.
- **Limits that stay:** a name within a struct that Delta refuses fails its batch with no rename; `renames` is of the first level.
- **The facts are pinned** by `DeltaSchemaContractSpec` and `SparkNestedTypesContractSpec`, and an upgrade that changes one fails there first (ADR-0014).
- **What it does not do.** It changes nothing of CSV or JSON, which are text in Bronze. It says nothing of how Silver reads a struct of Bronze, which is P10's.
