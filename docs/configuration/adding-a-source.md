# Adding a source

Adding a source is writing one file. Nothing is compiled and no job is written: the engine reads the file and does what it says. Code is needed only for a source of a kind that has no connector yet ([the last section](#a-source-of-a-new-kind)).

Every field, with what it takes and what it is when it is left out, is in the [reference](reference.md). This is the way through it.

> **Where the project is.** A source can be written and validated today. What runs it, the engine, is being built (discovery §17, from P4 on). Everything below about files and their validation is as it works now.

## 1. Write the file

A source is `conf/sources/<id>.yaml`, where `<id>` is its name: lower-case words joined by dots, as `shop.returns`. The file is named by the id, so a source is found where its name says.

Start from one of the two examples: [`sales.orders.yaml`](../../conf/sources/sales.orders.yaml), a table of a database with every section a source can have, or [`sales.returns.yaml`](../../conf/sources/sales.returns.yaml), CSV files with the least a source must say.

Files that are left in a directory:

<!-- valid: source -->
```yaml
id: shop.returns
connector:
  type: file
  path: shop/returns          # under the landing root of the profile
  format: csv
load: { mode: new_files }
targets:
  bronze: { table: bronze/shop/returns }   # under the lake of the profile
```

Files that a spreadsheet saves as "CSV" in Spain, separated by `;` and in `windows-1252` ([the dialect of a source of CSV](reference.md#the-file-connector)):

<!-- valid: source -->
```yaml
id: shop.prices
connector:
  type: file
  path: shop/prices
  format: csv
  csv: { delimiter: ";", encoding: windows-1252 }
load: { mode: new_files }
targets:
  bronze: { table: bronze/shop/prices }
```

A table of a database, loaded by what changed, and merged into Silver:

<!-- valid: source -->
```yaml
id: crm.customers
connector:
  type: jdbc
  connection:
    url: "jdbc:postgresql://crm-db.internal:5432/crm"
    user: ingest_ro
    password: { secretRef: "env:CRM_DB_PASSWORD" }
    tls: { mode: verify-full, root_certificate: /etc/ssl/certs/company-ca.pem }
  table: public.customers
load:
  mode: incremental
  watermark: { column: updated_at, safety_margin: 5m, start: "2026-01-01T00:00:00Z" }
keys: [customer_id]
targets:
  bronze: { table: bronze/crm/customers }
  silver: { table: silver/crm/customers }
```

Paths are relative: a table to the lake of the profile, a directory of files to its landing root. The same source file is used in every profile, on a laptop and in production.

## 2. Decide what a source has to decide

| Question | Field | What to know |
|---|---|---|
| How is it loaded? | `load.mode` | `full` takes everything every time. `incremental` takes what changed, by a column of a timestamp that only grows (`load.watermark.column`). `new_files` takes the files not taken yet. A table is loaded by one of the first two, files by the third |
| How long are its transactions? | `load.watermark.safety_margin` | An incremental load stops this far behind the present of the database, and a row whose transaction took longer than that to commit is never read. Longer than the longest transaction that writes the table, then: `validate` warns of a watermark that has no margin and no lookback. A lookback does not make up for it in Silver: In Silver the stamp of the source decides: a change stamped before another of its key that Silver has already is not applied, even where a lookback or a backfill brings it to Bronze. Where a transaction longer than the margin commits after a shorter one on the same row, Silver keeps the value of the shorter, which the source no longer has, until the next change of the key |
| In which zone is its watermark? | `load.watermark.column` | A `timestamptz` is a moment, and has no doubt. A `timestamp` without a zone is taken as UTC: stamped in a zone ahead of UTC its rows are read late, and in one behind they are never read after the first batch. A run warns of such a column; whose time it holds is for whoever adds the source to know |
| From when? | `load.watermark.start` | Where the first batch starts, as `2026-01-01T00:00:00Z`, with its zone. Without it, the first batch reads the whole table, in one statement, and `max_batch_range` does not cut it. After the first batch it moves nothing forward: it only keeps `lookback` from reading again what is at or before it, and history before it is a backfill |
| When is a file complete? | `connector.min_file_age` | A file is taken once it has gone unchanged this long, a minute by default, so that one that is still being copied is not ingested cut short. Each file source has a directory of its own: two that read one are refused. A file written again under the same name is ingested again, whole, into Bronze, and Silver keeps one of each row by `keys`. One that changes while its batch is ingested costs that run, which ends in 3, and is taken by the next run as a new file: if it happens often, the producer is slower than this, and it is to be raised |
| What if a file cannot be read? | `connector.on_unreadable_file` | By default the run fails and names the file: no file leaves a source without somebody choosing it. `skip` records it as `FAILED`, with why, and ingests the rest; it is taken again once it is written again or touched |
| Are its files compressed? | `connector.admit_codecs` | Nothing to say for gzip, bzip2 and deflate (by the ending of the name), nor for Parquet in snappy, gzip, zstd or `LZ4_RAW`. A file in another codec cannot be read: `lz4`, and for CSV and JSON `snappy` and `zstd`, are read only by a source that admits them, which says that whoever writes its files is trusted with the library that decompresses them |
| What tells one row from another? | `keys` | Silver merges by it, so a source with `targets.silver` needs it. Changing it later is a breaking change |
| What if rows are deleted in the source? | `deletes` | A full load sees what is gone. An incremental load does not: `key_reconciliation` compares the keys in a run of its own, and `deleted_flag` reads the column in which the source marks a deleted row |
| What if the source changes its schema? | `schema` | By default a new column is taken, a missing one is null, and a change of type fails the run |
| Which columns hold personal data? | `columns` | Tag them (`pii: email`), and say how Silver hides them (`silver: { mask: hmac }`, or `redact`). `hmac` hashes with a key that the profile points at (`masks.hmac_key`), the same for every source, so that a value has one token and still joins. A key is not redacted, and the watermark column has no mask |
| What type does a column have in Silver? | `columns.<name>.silver.type`, `.format` | By default the type that it has in Bronze, so a column of a file of CSV is text. Say `int`, `decimal(12,2)`, `date` and so on for another, and for a `date` or a `timestamp` that is not written as ISO 8601 writes it, how it is written (`format: dd/MM/yyyy`). Sources that merge into one table say one type for a column. Changing it later is a breaking change for Silver |
| Which columns does Silver take? | `targets.silver.columns` | `all` by default: a column that the source adds reaches Silver, with no mask until somebody declares one. `declared` takes the keys and the columns named under `columns`, and nothing that nobody looked at |
| How many bad rows are too many? | `quality.max_rejected_ratio` | Records that cannot be parsed go to the quarantine of the source, a table of the lake at `_quarantine/bronze/<id>`, as they were. Above this share of a batch, nothing of the batch is written to Bronze and the run ends in 5. By default no record may be rejected |
| How fresh must it be? | `freshness_sla` | How old its data may get before it is late |

## 3. Point at the secrets, never write them

A password is written as where it is:

```yaml
password: { secretRef: "env:CRM_DB_PASSWORD" }            # an environment variable
password: { secretRef: "file:/run/secrets/crm_password" } # a file, as a mounted Docker secret
```

The key of the mask `hmac` is the profile's, and is pointed at the same way: `masks: { hmac_key: { secretRef: "env:INGEST_HMAC_KEY" } }`. A configuration with a column under `hmac` is not valid without it.

A password written out is refused wherever a file could have one, a URL and a Spark setting included, and no error message repeats it. So a file of configuration can be read, reviewed and stored by anybody who may see the repository.

## 4. Validate

```bash
sbt "cli/run validate --profile conf/app/local.yaml --sources conf/sources"
```

It needs a profile: copy `conf/app/local.example.yaml` to `conf/app/local.yaml`, which git ignores, and put the directories of your machine in it.

A configuration that is valid, here the examples of the repository with the example profile:

```text
The configuration is valid: conf/app/local.example.yaml, and 2 sources.
The lake is file:///home/CHANGE_ME/lakehouse-data/lake.
  sales.orders   enabled  jdbc  incremental  bronze/sales/orders, silver/sales/orders  4131f9fb8e21
  sales.returns  enabled  file  new_files    bronze/sales/returns                      05793aa7991e
```

The last column is the start of the hash of the configuration that each source would run with.

One that is not. This source has a parameter in its URL, a password written out, and a field misspelt:

```text
conf/sources/crm.customers.yaml: connector.connection.url has parameters: a URL is jdbc:postgresql://host:port/database and nothing more. TLS and timeouts are fields of their own, and a password is a reference
conf/sources/crm.customers.yaml: connector.connection.password must be a reference to a secret, as { secretRef: "env:NAME" } or { secretRef: "file:/run/secrets/name" }, and never the secret itself
conf/sources/crm.customers.yaml: load.watermark is missing: an incremental load goes by a column that only grows
conf/sources/crm.customers.yaml: load.watermak is not a field that is known here: did you mean 'watermark'?
4 errors in 1 file. The configuration is not valid.
```

- **Every mistake is said at once**, each with its file and its field. There is no fixing one to find the next.
- **Nothing is connected to.** The command reads files. It says the same with every database down, and it says it in a moment.
- **The exit code is 0 or 4**: valid, or not. 64 is for a command line that is wrong.

Two things are worth knowing when an error is a surprise:

- **A field that the model does not have is an error**, not something that is ignored. A misspelt `watermark` must not become a full load that nobody asked for.
- **YAML is read strictly** ([the reference](reference.md#yaml-as-it-is-read-here)): `yes` is text and not a boolean, `null` without quotes is no value at all, a duration needs its unit (`30s`, not `30`), and a key may not be written twice.

## 5. Open a pull request

The tests of the build validate `conf/sources` with the example profile, so a source that is not valid does not reach `main`. A source is reviewed as what it is: a small file that says what is read, how, and where it goes.

## 6. Know what cannot be changed later without saying so

Some changes to a source cannot be followed by what is already ingested. The application finds them by comparing the configuration of the last run with the one of now ([the reference](reference.md#the-version-of-a-configuration) has the list):

- another key, while Silver is merged into;
- another watermark column;
- another table in Bronze or in Silver, or another partitioning of the same Silver table;
- for an incremental load, another table or another database to read from: the watermark that is stored is of the one read before, and going on from it would skip rows without a word.

Anything else can change freely: the owner, the lookback, the margin, the start, the schema policy, the password and how the database is reached.

## Several sources into one table

Several sources may go to one table: the customers of two countries, each from a database of its own.

- **Into Bronze**, they just do. Appends do not read, so they do not get in each other's way.
- **Into Silver**, the table is partitioned by the column that separates the sources, the same in all of them. `_source_id` is that column when the sources have none of their own: the engine adds it to every row. It is also what `compact` puts together a source at a time by: a table partitioned by another column is compacted whole, and its compaction may pause every source of it ([running a source](../operations/running-a-source.md#compacting-a-table-compact)).

```yaml
# conf/sources/crm_es.customers.yaml, and the same in crm_pt.customers.yaml
keys: [customer_id]
targets:
  bronze: { table: bronze/crm_es/customers }
  silver: { table: silver/crm/customers, partition_by: [_source_id] }
```

A partition column of the sources' own, as `region`, must be one of the keys of each: a row is found by its key within its partition.

## A source of a new kind

A source of a kind that the framework has no connector for needs one. On the side of configuration that is a `ConnectorKind`: the name it has in `connector.type`, the ways of loading it has, and how the fields of its section are read. It reads them with the same reader as the rest of the file, so its mistakes are said as any other, with their field and with the field that was probably meant.

```scala
object RestConnector extends ConnectorKind {
  override val name: String = "rest"
  override val loads: Set[Load.Mode] = Set(Load.Mode.Full)

  override def read(section: Read.Obj): Read.Result[ConnectorConfig] =
    (
      section.required("endpoint")(_.string),
      section.required("token")(_.secret)
    ).mapN(RestConfig.apply)
}
```

Its configuration says how it is written down to be stored and hashed, and which of its fields are where the rows come from, for the breaking changes (`ConnectorConfig.canonical`, `ConnectorConfig.origin`). The model of a source names no kind, and neither will the engine: the kinds are given to it where the application is put together. The connector itself, what reads the rows, is the engine's (discovery §12.2).

A read that keeps its rows apart from the source, as the reader of files keeps what it reads on the disks of the executors (`KeptRows.of`), says how what it kept is let go (`ReadResult.Kept.letGo`): the engine asks it once the attempt at a batch is over, whether the batch was written or not, and a read that fails after it kept something lets it go before it says so (`KeptRows.letGoAfterItsReadFailed`). A read that keeps nothing says so with a function that does nothing, `letGo = () => ()`.

*A change that is not compatible (P11.7):* `ReadResult.Kept` takes `letGo` with no default, and a connector written before it does not compile until it says how what it keeps is let go. A default that let go of nothing would leave a connector that keeps its rows to fill the local disks of a run that chains many batches, as the reader of files did, with nothing to say that it was forgotten; a connector that keeps nothing pays one line for it. The contract was changed while no connector but the framework's had it.
