# The demo of the example sources

[`scripts/demo.sh`](../scripts/demo.sh) takes the two example sources of [`conf/sources`](../conf/sources) from an empty lake to an erasure: a table of a database loaded incrementally into Bronze and into Silver, changed and loaded again, its deletes reconciled, two weeks of its history read again beside the regular load, its tables compacted and vacuumed, a file with records that cannot be parsed, and the rows of three keys erased. Each step is the command line of the application in a process of its own, as a scheduler would start it.

**It checks itself.** The script stops at the first command that does not end in the code that it is to end in, or does not say what it is to say, and at the end it compares the tables of the lake with the table of the source, row by row. It ends in 0 only if everything held.

What follows is its report as it ran on **2026-12-31** (UTC), on the development machine of the project, with the project built: **50 checks in 11 steps, in 699 s** (772 s on 2026-12-25 from a clean clone at `5470b111`, its first build among them, with 45 checks: the five since are those of the states that are saved, in step 8). The ids of the runs and the dates are of that run. Every pull request runs it, as a job of [its build](../.github/workflows/ci.yml), and a [workflow](../.github/workflows/demo.yml) runs it in `main` every week, and on demand: each keeps its report.

No process is killed here. Several processes on the same tables, with `kill -9` at random and a verifier at the end, are [the demo of several processes](testing/tests-and-ci.md#the-demo-of-several-processes).

## Run it

It needs bash (Linux, or WSL2 on Windows), Docker with compose, a JDK 17 and sbt ([the environment](setup/dev-environment.md)), and about 4 GB of free memory. The first run downloads what the build needs; after that it takes about ten minutes, two of them waiting for a file and a change to be a minute old.

```bash
scripts/demo.sh           # runs it whole: ends in 0 if everything held, and in 1 at the first thing that did not
scripts/demo.sh --clean   # removes its database and its directory
```

It makes everything that it uses, anew each time, and touches nothing else:

| What | Where | To change it |
|---|---|---|
| A PostgreSQL of its own: the control plane, the coordination store and the database `sales` | The compose project `lakehouse-demo`, on the port 5433 | `DEMO_PG_PORT` |
| Its configuration, its lake and its landing zone, what every command wrote (`out/`, the log of each among it) and its report (`report.txt`) | `target/demo/sales/` | `DEMO_DIR` |
| The seconds that a command is given before it is taken for hung | 600 | `DEMO_COMMAND_SECONDS` |

The directory is removed whole at each start, so it is to be the script's own: a `DEMO_DIR` that has files and was not made by the script is refused, and left as it is. The database is left up when it ends, to look at what it made ([below](#looking-at-it-afterwards)).

## What it does, step by step

Each block is the report of one step, as the script wrote it: the lines with `$` are the commands, with the paths from the root of the repository, and those with `✓` are what the script held the command to. Of what a command writes, the report has its standard output and, where it failed, the line in which it says why; its log is in `out/`.

### 1. The build, the services and the configuration

The script compiles the project once and has sbt write two launchers, `target/demo/bin/ingest` and `target/demo/bin/sales-orders`: the command line of the application as `sbt "cli/run …"` starts it, and the generator of the table of the source, which is test code. Each is a process of its own, so that the script has the exit code of every command, which sbt does not end in ([the codes, and what sbt does with them](operations/running-a-source.md#running-a-source)).

It then makes what it runs on, and nothing of it is shared with anything else: the passwords of the roles and the key of the masks (`scripts/dev-secrets.sh`, in `docker/secrets/`, which git ignores), a PostgreSQL of its own with the control plane, the coordination store and the database of the source, and a copy of the configuration of the repository with its lake, its landing zone and its port. In the copy of `sales.orders` it writes one thing more, the `start` of the watermark: 165 days before the day it runs, so that the demo is the same six batches of four weeks whenever it is run. [`migrate`](operations/running-a-source.md#local-services) makes the three schemas, and `validate` reads the configuration whole before anything is touched.

```text
$ sbt demoLaunchers   # compiles, and writes target/demo/bin/ingest and sales-orders
$ docker compose -p lakehouse-demo up   # PostgreSQL on port 5433: control plane, coordination and the database sales
$ target/demo/bin/ingest migrate --profile target/demo/sales/conf/app/demo.yaml --password env:INGEST_MIGRATOR_PASSWORD
  control: version 22, 22 migrations applied (jdbc:postgresql://localhost:5433/ingestion_control)
  delta_coordination: version 7, 7 migrations applied (jdbc:postgresql://localhost:5433/ingestion_control)
  observability: version 9, 9 migrations applied (jdbc:postgresql://localhost:5433/ingestion_control)
  ✓ the three schemas are migrated
$ target/demo/bin/ingest validate --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources
  The configuration is valid: target/demo/sales/conf/app/demo.yaml, and 2 sources.
  The lake is file:///…/target/demo/sales/lake.
    sales.orders   enabled  jdbc  incremental  bronze/sales/orders, silver/sales/orders  456e29584a1c
    sales.returns  enabled  file  new_files    bronze/sales/returns                      ebaf5bc7fe1a
  ✓ the configuration is valid, with its two sources
```

### 2. A file is left in the landing zone, with records that cannot be parsed

The second example source, [`sales.returns`](../conf/sources/sales.returns.yaml), takes the files that are left in a directory. A file is not planned until it has been still for a minute, so that one that is being written is not read by halves; the file is left now and read in step 5.

```text
  returns-1.csv: five records, one with a value too many and one with a value too few.
  A file is taken once it is a minute old: it is read further down.
```

### 3. A table of a database, loaded incrementally into Bronze: four weeks a batch

[`sales.orders`](../conf/sources/sales.orders.yaml) reads `public.orders` by its column `updated_at`. The generator makes the table as the applications of the source would, with inserts, updates and deletes spread over the 165 days. `run` then loads it: each batch is a window of the clock of the source, at most four weeks long, that is written down before anything is read ([ADR-0020](adr/0020-the-watermark-of-an-incremental-load.md)); one invocation runs one batch after another, a run each, up to the moment at which it started.

Run again at once, the source has a batch more, and it is empty: the window from where the last one ended. A window with no rows is still a batch, with its run and its state, and with a commit to the table: one that adds no file, and says how far the source was read. The state of a sequence is in the commit of its last batch ([ADR-0037](adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md)), so that a control plane that is lost can be made again from the tables.

```text
$ target/demo/bin/sales-orders --create --from 2026-07-19T00:00:00Z --url jdbc:postgresql://localhost:5433/sales
  public.orders was made, with 1083 rows changed in 24 rounds of a week, from 2026-07-19T00:00:00Z to 2026-12-31T23:17:55Z.
$ target/demo/bin/ingest run --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders
  The run 01a2ce67-4632-77f9-bfd6-ce6cdc7fe1ca of sales.orders committed the batch sales.orders/bronze#1: 95 rows read, 95 written, 0 rejected, into bronze/sales/orders at version 0.
  The run 01a2ce67-895f-7040-a1df-df2a5a5d936a of sales.orders committed the batch sales.orders/bronze#2: 153 rows read, 153 written, 0 rejected, into bronze/sales/orders at version 1.
  The run 01a2ce67-9f90-7cd9-a98c-cf75830817ce of sales.orders committed the batch sales.orders/bronze#3: 182 rows read, 182 written, 0 rejected, into bronze/sales/orders at version 2.
  The run 01a2ce67-b5c0-7660-bf73-d8fd1fa78ec6 of sales.orders committed the batch sales.orders/bronze#4: 201 rows read, 201 written, 0 rejected, into bronze/sales/orders at version 3.
  The run 01a2ce67-c85f-7512-a5fb-3137dccf2af6 of sales.orders committed the batch sales.orders/bronze#5: 216 rows read, 216 written, 0 rejected, into bronze/sales/orders at version 4.
  The run 01a2ce67-d909-7342-8f18-f5f97c928ba4 of sales.orders committed the batch sales.orders/bronze#6: 236 rows read, 236 written, 0 rejected, into bronze/sales/orders at version 5.
  The invocation of sales.orders made 6 runs and committed 6 batches.
  ✓ the invocation committed six batches, a run each
$ target/demo/bin/ingest run --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders
  The run 01a2ce68-032c-7787-8b29-3285abbc62e0 of sales.orders committed the batch sales.orders/bronze#7: 0 rows read, 0 written, 0 rejected, into bronze/sales/orders at version 6.
  ✓ run again at once, its batch is the time since then: no rows, and a commit that says how far it read
```

### 4. Silver: one row for each key, typed and masked

`run --layer silver` is the same protocol on a sequence of its own, with its own lease. Its state is the last version of the table of Bronze that Silver has: the first batch is made of all that Bronze has of the source, and each one after it of a range of versions, read as the change data of Delta. A batch keeps the last image of each key, types and names its columns, puts a token in the place of `customer_email` (`mask: hmac`, by a key that is in no file of the configuration), and merges by key under the number of the batch ([ADR-0028](adr/0028-the-silver-of-a-source.md)).

```text
$ target/demo/bin/ingest run --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --layer silver
  The run 01a2ce68-7cf7-7fac-b0b8-9cbb278e09ca of sales.orders committed the batch sales.orders/silver#1: 1083 rows read, 1083 written, 0 rejected, into silver/sales/orders at version 0.
  ✓ the first batch of Silver is made of all that Bronze has
```

### 5. The file, now a minute old: its batch fails for the data, and what was set apart is read

The file of step 2 has five records, and two of them cannot be parsed as rows of its header. They are set apart in the quarantine of the table, whole, and counted; and since two of five are more than the source allows (`quality.max_rejected_ratio`), the batch does not commit and the run ends in **5**, the code of data that is not right, which tells whoever schedules it that running it again will not help ([ADR-0022](adr/0022-the-classification-of-failures-and-the-retries-of-a-run.md)). The command says why in one line of its error output: the counts, and where the records are, and no value of them. `quarantine` reads what was set apart, a line of JSON for each record, to its standard output alone: the script keeps it in `out/` and does not show it, as no log shows a value of a source.

```text
$ target/demo/bin/ingest run --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.returns
  error: The run 01a2ce69-0322-7f3e-a9c6-a38e4e731059 of sales.returns failed (data): 2 of the 5 records of sales.returns/bronze#1 were set apart, as records that could not be parsed or that are not as their source writes them, which is more than the share that sales.returns allows, 0.0 (quality.max_rejected_ratio). The batch is not committed, and nothing of it was written to Bronze: it stays planned. The records are in quarantine, at file:///…/target/demo/sales/lake/_quarantine/bronze/sales.returns
  ✓ it ends in 5, the code of data that is not right, and says why: 2 of 5 records are more than the source allows
$ target/demo/bin/ingest quarantine --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.returns --records 20
  ✓ quarantine gives the two records, whole, a line of JSON each (kept in out/, and not shown)
```

### 6. The source changes: rows inserted, updated and deleted

The generator changes the table: rows inserted, updated and deleted, at moments of the last minute. The source reads up to a minute behind the clock of its database (`safety_margin`), so that a transaction that is still open is not left behind, and the script waits for that minute to pass by the clock of the database. The next batch of Bronze has only the rows that changed, and the next of Silver only the versions of Bronze that it had not read.

A load by `updated_at` never sees a row that was deleted. `reconcile-deletes` reads the keys that the table of the source has now and marks the rest in Silver, as a batch of its sequence; a row is marked, and never removed.

```text
$ target/demo/bin/sales-orders --changes --url jdbc:postgresql://localhost:5433/sales
  public.orders was changed at moments after 2026-12-31T23:21:41Z and up to 2026-12-31T23:22:41Z: 9 rows inserted, 6 updated and 2 deleted. A run reads them once the clock of the database is a minute past 2026-12-31T23:22:41Z.
  Waiting for the clock of the database to be a minute past 2026-12-31T23:22:41Z, the margin of the source.
$ target/demo/bin/ingest run --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders
  The run 01a2ce6a-b745-7506-8cd5-e62a5bb82402 of sales.orders committed the batch sales.orders/bronze#8: 14 rows read, 14 written, 0 rejected, into bronze/sales/orders at version 7.
  ✓ the next batch reads only what changed
$ target/demo/bin/ingest run --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --layer silver
  The run 01a2ce6b-2775-70f9-b507-67ef71be1e75 of sales.orders committed the batch sales.orders/silver#2: 14 rows read, 14 written, 0 rejected, into silver/sales/orders at version 1.
  ✓ Silver merges that range of versions of Bronze
$ target/demo/bin/ingest reconcile-deletes --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders
  The run 01a2ce6b-ac8c-708b-91fc-9d84278b6afe of sales.orders reconciled the deletes of the source by the batch sales.orders/silver#3: 1090 keys of the source read, 2 rows of Silver marked deleted or brought back, into silver/sales/orders at version 2.
  ✓ the keys that the source no longer has are marked deleted
```

### 7. Two weeks of history read again, beside the regular load: Silver writes nothing

A backfill reads a stretch of the history again, here the fifth and sixth weeks, as a sequence of its own with its own lease and its own state: it runs beside the regular load of the same source into the same table, and moves none of its state ([ADR-0021](adr/0021-operator-actions-and-backfills.md)). Bronze, which is only appended to, has those images twice. Silver is given them as a batch and writes none: each has the values of the row that Silver already has for its key, and a change that changes nothing is not written again (`rows_unchanged` in the views of step 11).

```text
$ target/demo/bin/ingest backfill --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --backfill weeks-5-and-6 --from 2026-08-16T00:00:00Z --to 2026-08-30T00:00:00Z --chunk 7d --reason 'two weeks read again, to show a backfill'
  The run 01a2ce6c-32f9-7b7a-acea-0d6e12f5f327 of sales.orders created the backfill weeks-5-and-6: it reads (2026-08-16T00:00:00Z, 2026-08-30T00:00:00Z] of updated_at, in chunks of 7d. The rows whose updated_at is 2026-08-16T00:00:00Z exactly are not read; those at 2026-08-30T00:00:00Z are.
  The run 01a2ce6c-32f9-7b7a-acea-0d6e12f5f327 of sales.orders committed the chunk 1 of the backfill weeks-5-and-6: 33 rows read, 33 written, 0 rejected, into bronze/sales/orders at version 8.
  The run 01a2ce6c-80a4-7de4-876a-fcc1e991c978 of sales.orders committed the chunk 2 of the backfill weeks-5-and-6: 40 rows read, 40 written, 0 rejected, into bronze/sales/orders at version 9.
  The backfill weeks-5-and-6 of sales.orders is complete: it has read (2026-08-16T00:00:00Z, 2026-08-30T00:00:00Z].
  The invocation of the backfill weeks-5-and-6 of sales.orders made 2 runs and committed 2 chunks.
  ✓ the backfill committed its two chunks, as a sequence of its own
  ✓ and is complete
$ target/demo/bin/ingest run --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --layer silver
  The run 01a2ce6c-acf8-7f11-b15e-9177c18cb556 of sales.orders committed the batch sales.orders/silver#4: 73 rows read, 0 written, 0 rejected, into silver/sales/orders at version 3.
  ✓ every image that was read again has the values of its row: 0 written
```

### 8. The tables compacted and vacuumed, beside the runs

`compact` writes the files of a table again as fewer, under a lease of the table and with none of its rows changed, beside the runs that write it ([ADR-0031](adr/0031-a-compaction-beside-ingestion.md)). Silver has one file for its one source, and says that there is nothing to put together.

`vacuum` deletes the files that a table has no longer, by the time that the table keeps them for. A week has not passed, so it deletes none and says so; it still writes a checkpoint of the log and collects the temporary files of the commits that the log no longer needs ([ADR-0034](adr/0034-the-vacuum-of-the-tables-of-the-engine.md)).

A checkpoint is when Delta lets the old commits of a log go, and the commit of the last batch of a sequence is what says its state. So before anything else the vacuum **saves in the table the state of each sequence that writes it**, in a commit that changes nothing else, where it lasts as long as the table: here that of the regular load into Bronze; that of the backfill was saved by the run that completed it. `save-state` does that alone ([the guide](operations/running-a-source.md#saving-the-state-of-a-sequence-in-its-table-save-state)): for every sequence of a source, where it finds the two of Bronze saved and saves that of Silver; and for those of the whole control plane that are due, which is what is started every day, and which finds none here and opens no table.

```text
$ target/demo/bin/ingest compact --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders
  The run 01a2ce6d-3a9a-7e0d-84d2-1daf2316a29e compacted the table bronze/sales/orders, at file:///…/target/demo/sales/lake/bronze/sales/orders: 9 files (53703 bytes) written again as 1 file (26175 bytes), at version 11.
$ target/demo/bin/ingest compact --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --layer silver
  The run 01a2ce6d-a3ed-7da3-b83f-b954883a14eb found nothing to put together in the partition of sales.orders in silver/sales/orders, at file:///…/target/demo/sales/lake/silver/sales/orders: nothing was committed.
$ target/demo/bin/ingest vacuum --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --layer bronze
  The run 01a2ce6e-0117-7a9b-a11e-ae5add75a593 found nothing to delete in bronze/sales/orders, at file:///…/target/demo/sales/lake/bronze/sales/orders: it has no file that it has not had for 7d, which is what it keeps one for; its commits are the versions 13 and 14. Its log has a checkpoint of version 14 and the commits from version 0 on, and 15 temporary files of its commits were collected. The state of sales.orders/bronze under its batch #8 was saved in the table, at its version 12, from the commit of that batch.
  ✓ the vacuum deletes no file that its table still keeps, and collects what its log no longer needs
  ✓ and, before anything else, it saves in the table the state of each sequence that writes it
$ target/demo/bin/ingest save-state --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders
  The run 01a2ce6e-b64c-7969-afef-ac2892933f08 looked at the table at file:///…/target/demo/sales/lake/bronze/sales/orders. The state of sales.orders/bronze under its batch #8 is saved in the table (commit).
  The run 01a2ce6e-f9f2-7672-91af-7f00b6a39de6 looked at the table at file:///…/target/demo/sales/lake/silver/sales/orders. The state of sales.orders/silver under its batch #4 was saved in the table, at its version 4, from the commit of that batch.
  The run 01a2ce6f-0e14-71e0-8fea-dfe709c28767 looked at the table at file:///…/target/demo/sales/lake/bronze/sales/orders. The state of sales.orders/bronze/backfill/weeks-5-and-6 under its batch #2 is saved in the table (commit).
  ✓ the state of every sequence of the source is saved in its table: that of Silver, now
$ target/demo/bin/ingest save-state --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --due
  No sequence of the control plane is due: none has a last batch that no run has looked at, and that was committed longer ago than half the time that its table keeps its log for, or to a table that no run has looked at yet. No table was opened.
  ✓ what is started every day finds nothing due, and opens no table
```

### 9. The lake against the source, row by row

This is the verdict on the data. `sales-orders --verify` reads the table of the source as it is now, and Silver and Bronze with a session of Spark of its own, and compares them row by row: Silver has exactly one row for each key; every key of the source is in Silver, not marked deleted, with the amount, the status and the moment that the source has; every key that Silver has and the source has no longer is marked deleted; no row of Silver has an email of the source in clear, and has a token where the source has an email; and Bronze has the image that the source has now of every row. It ends in 1, with the keys, if any of that does not hold ([`SalesOrdersSpec`](../modules/integration-tests/src/test/scala/lakehouse/ingestion/it/demo/SalesOrdersSpec.scala) holds what it refuses).

```text
$ target/demo/bin/sales-orders --verify --lake target/demo/sales/lake --url jdbc:postgresql://localhost:5433/sales
  public.orders has 1090 rows. Silver has 1090 rows and 2 more that are marked deleted; Bronze has 1097 images of 1092 keys.
  The lake holds to the source: one row of Silver for each key, with the values of the source and no email in clear, the keys that the source no longer has marked deleted, the image of every row in Bronze.
  ✓ Silver and Bronze hold to the table of the source
```

### 10. Three keys are erased: from the source first, then from Silver and Bronze by a command

A person asks to be erased. The order is that of [the runbook](runbooks/gdpr-erasure.md): the source first, by whoever owns it, since a row that the source still has comes back with the next run; then `erase`, with the keys in a file that only its owner reads. The script writes that file with the statement that deletes the rows from the source (`DELETE … RETURNING order_id`), so that the keys are in no command line, that of `psql` neither, and in no output, no log and no row of the control plane. `--dry-run` says what it would delete and deletes nothing. The erasure runs under every lease that writes the tables, deletes the rows from Silver and from every image that Bronze has, three keys and five images here, and says until when the files that the tables had still have them ([ADR-0035](adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)).

Asked again, there is nothing left to delete, and the comparison of step 9, made again with the keys, finds no row of them in either table and everything else as it was.

```text
  keys.csv: a first line that names the key, and three keys. A key is in no command line, output or log.
$ target/demo/bin/ingest erase --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --keys-file target/demo/sales/keys.csv --dry-run
  An erasure of 3 keys of sales.orders would delete now: 3 rows from silver/sales/orders, 5 rows from bronze/sales/orders. It holds no lease, and is no run: an erasure deletes what the tables have when it comes, and nothing while a batch of the source is planned or its Silver is behind its Bronze. Nothing was deleted.
  ✓ the dry run says what it would delete, and deletes nothing
$ target/demo/bin/ingest erase --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --keys-file target/demo/sales/keys.csv --reason 'demo request 1'
  The run 01a2ce6f-dd7a-7643-9fba-d1816314ec78 erased 3 keys of sales.orders: 3 rows from silver/sales/orders, in its version 5: they are in the files that the table had until a vacuum of it that comes 7d after this, and the least and greatest values of its key in its log until one that comes 30d after; 5 rows from bronze/sales/orders, in its version 15: they are in the files that the table had until a vacuum of it that comes 7d after this, and the least and greatest values of its key in its log until one that comes 30d after. The staging of the source was swept (0 files). The records that Bronze rejected of the source are text that was not read as a row, which no key tells: they are deleted once they are 7d old (quarantine.retention), by expire-quarantine --source sales.orders.
  ✓ the rows are deleted from both tables, and it says until when their files have them
$ target/demo/bin/ingest erase --profile target/demo/sales/conf/app/demo.yaml --sources target/demo/sales/conf/sources --source sales.orders --keys-file target/demo/sales/keys.csv --dry-run
  An erasure of 3 keys of sales.orders would delete now: 0 rows from silver/sales/orders, 0 rows from bronze/sales/orders. It holds no lease, and is no run: an erasure deletes what the tables have when it comes, and nothing while a batch of the source is planned or its Silver is behind its Bronze. Nothing was deleted.
  ✓ asked again, there is nothing left of them
$ target/demo/bin/sales-orders --verify --lake target/demo/sales/lake --erased target/demo/sales/keys.csv --url jdbc:postgresql://localhost:5433/sales
  public.orders has 1087 rows. Silver has 1087 rows and 2 more that are marked deleted; Bronze has 1094 images of 1089 keys. 3 keys were erased.
  The lake holds to the source: one row of Silver for each key, with the values of the source and no email in clear, the keys that the source no longer has marked deleted, the image of every row in Bronze, and no row of an erased key in either table.
  ✓ no table has a row of an erased key, and the rest still holds
```

### 11. What happened, read from the views

Nothing above was read from a log. Each run, each batch, each commit of a table and each deletion is a row of the control plane, which the engine can add to and cannot rewrite, and the views of the schema `observability` are how they are read, by a role that can read nothing else ([the views](operations/running-a-source.md#lineage-and-observability-the-views)). The script asks them four last things: no run of `sales.orders` ended otherwise than well, the one run that failed is that of the file, both layers are at their last batch with Silver having read all of Bronze, and no source is kept out by a compaction.

```text
  Every run of the table, by kind and sequence:
   run_kind  |                  sequence                  |  status   | runs | rows_read | rows_written 
  -----------+--------------------------------------------+-----------+------+-----------+--------------
   compact   | sales.orders/bronze                        | SUCCEEDED |    1 |           |             
   erase     | sales.orders/bronze                        | SUCCEEDED |    1 |           |             
   regular   | sales.orders/bronze                        | SUCCEEDED |    8 |      1097 |         1097
   save      | sales.orders/bronze                        | SUCCEEDED |    1 |           |             
   vacuum    | sales.orders/bronze                        | SUCCEEDED |    1 |           |             
   backfill  | sales.orders/bronze/backfill/weeks-5-and-6 | SUCCEEDED |    2 |        73 |           73
   save      | sales.orders/bronze/backfill/weeks-5-and-6 | SUCCEEDED |    1 |           |             
   compact   | sales.orders/silver                        | SUCCEEDED |    1 |           |             
   reconcile | sales.orders/silver                        | SUCCEEDED |    1 |      1090 |            2
   regular   | sales.orders/silver                        | SUCCEEDED |    3 |      1170 |         1097
   save      | sales.orders/silver                        | SUCCEEDED |    1 |           |             
  (11 rows)
  
  Each batch of Silver: what it was given, and what it did not write.
   batch_seq | rows_read | rows_written | rows_not_applied | rows_late | rows_unchanged 
  -----------+-----------+--------------+------------------+-----------+----------------
           1 |      1083 |         1083 |                0 |         0 |              0
           2 |        14 |           14 |                0 |         0 |              0
           4 |        73 |            0 |               73 |         0 |             73
  (3 rows)
  
  The erasure: who asked, how many rows, until when the files and the log have them, and never a key.
       table_path      |  status   |     reason     | keys | rows_deleted | files_kept_until | log_kept_until 
  ---------------------+-----------+----------------+------+--------------+------------------+----------------
   bronze/sales/orders | SUCCEEDED | demo request 1 |    3 |            5 | 2027-01-07       | 2027-01-31
   silver/sales/orders | SUCCEEDED | demo request 1 |    3 |            3 | 2027-01-07       | 2027-01-31
  (2 rows)
  
  ✓ no run of sales.orders ended otherwise than well
  ✓ the one run that failed is that of the file, for its data
  ✓ both layers are at their last batch, and Silver has read all of Bronze
  ✓ no source is kept out by a compaction
```

And its last lines:

```text
The demo held: 50 checks in 11 steps, in 699 s.
Its report is target/demo/sales/report.txt, and what each command wrote, its log among it, target/demo/sales/out/.
The database is left up, to look at:
  docker compose -p lakehouse-demo -f docker/docker-compose.yml exec postgres psql -U ingest_reader -d ingestion_control
scripts/demo.sh --clean removes it, and the directory.
```

## Looking at it afterwards

The database and the lake are still there. The views are read as `ingest_reader`, which can read nothing else:

```bash
docker compose -p lakehouse-demo -f docker/docker-compose.yml exec postgres psql -U ingest_reader -d ingestion_control
```

```sql
-- Each version of a table, with the batch and the run that made it.
SELECT table_path, version, made_by, source_id, layer, batch_seq, committed_by_run
  FROM observability.table_versions WHERE table_path = 'bronze/sales/orders' ORDER BY version;
-- How fresh each source is, by layer.
SELECT * FROM observability.freshness;
-- What an erasure deleted, and until when its table keeps it.
SELECT * FROM observability.deletions;
```

Any command of the report can be run again by hand, as it is written there, in a shell that has the passwords (`source scripts/dev-env.sh`, which exports them into the shell that it is sourced from and into no other). A second `run` of `sales.orders` commits one more empty batch; a second `erase` deletes nothing.

## What it does not show

- **A process that dies, and several at once.** No command is killed here and no two run at the same time. That is [the demo of several processes](testing/tests-and-ci.md#the-demo-of-several-processes), and, point by point, the workflow that kills each command with `kill -9` at every point of its protocol ([how it is tested](testing/tests-and-ci.md)).
- **The files of the erased rows deleted.** The tables keep their files for a week, and the vacuum of step 8 came before it. That the values are in no file once the vacuums have come is shown by a test that reads every file of the lake as bytes, [`ErasedBytesSpec`](../modules/integration-tests/src/test/scala/lakehouse/ingestion/it/erasure/ErasedBytesSpec.scala), and what an operator does in between is in [the runbook](runbooks/gdpr-erasure.md).
- **A source that changes its schema, a file that cannot be read, a lease that is lost.** Each has its tests, and its section in [the guide to running a source](operations/running-a-source.md).
- **Anything but a local disk and one machine**: see [the known limitations](architecture/known-limitations.md).
