# Running it: the services, a source, and what an operator does

How the framework is run on one machine: the PostgreSQL that it needs, the command that an orchestrator starts for each source, its exit codes, and the commands of an operator for a source that is stuck, whose configuration changed, whose files are to be read again, or whose history is to be loaded. [The demo](../demo.md) goes through most of it once, with a script that checks itself.

This guide goes command by command. For a command that failed, [the runbooks](../runbooks/README.md) go the other way: from the exit code and the message to what to do, in order.

## Local services

One PostgreSQL 17 container hosts the control plane, the commit coordination store and a demo source database ([ADR-0003](../adr/0003-control-plane-in-postgresql.md)). The image is pinned by digest, and the container runs as a non-root user with no capabilities. It listens on `127.0.0.1` only.

```bash
scripts/dev-secrets.sh                                    # once: a random password per role, and the key of the masks, in docker/secrets/ (git-ignored)
docker compose -f docker/docker-compose.yml up -d --wait  # start; waits until the bootstrap has finished
docker compose -f docker/docker-compose.yml down          # stop; data stays in the pgdata volume
docker compose -f docker/docker-compose.yml down -v       # stop and delete the data
```

The bootstrap script (`docker/postgres/init/`) runs only on an empty volume. After changing it, recreate the volume with `down -v`. A volume made before the script had a role lacks it, and its secret: run `scripts/dev-secrets.sh` again, which keeps the passwords that are there and makes the one that is missing, and recreate the volume.

| Database | Contents | Roles that can connect |
|---|---|---|
| `ingestion_control` | Schemas `control` (control plane), `delta_coordination` (commit coordination) and `observability` (the views of lineage and observability, from P11.5), all owned by `ingest_migrator` | `ingest_migrator` (DDL through migrations), `ingest_control`, `ingest_coordination`, `ingest_maintenance`, `ingest_reader` (reads the views, and nothing else) |
| `sales` | Demo source system for the JDBC connector. Its tables are in `public`, which `sales_owner` owns | `sales_owner` (the source system's own role: it creates and writes the tables, and the engine never connects as it), `sales_ro` (the JDBC connector: it reads what `sales_owner` creates, and nothing else) |

Least-privilege roles: [ADR-0013](../adr/0013-application-security-baseline.md) §3. `PostgresBootstrapSpec` tests the bootstrap against the same image and scripts.

The tables of the schemas, and the privileges on them, come from migrations: `engine` ships those of `control` and `observability`, and `delta-pg-logstore` those of `delta_coordination` (`src/main/resources/db/migration/` in each). The command `migrate` applies them, as the role that owns the schemas, `observability` last, as its views are over the two others. Its password is in no profile: the command is told where it is.

**A command reads its passwords from the environment of its shell**, by the references of its configuration, and never from a file of it. Once in each terminal, after `scripts/dev-secrets.sh` has made them:

```bash
source scripts/dev-env.sh   # INGEST_MIGRATOR_PASSWORD, INGEST_CONTROL_PASSWORD, … and INGEST_HMAC_KEY, into this shell
```

It exports the password of each role of the application and of the demo database, and the key of the masks of Silver, all of them or none, and says which, with no value. Not the password of the superuser, which no command uses, nor `PGPASSWORD`. Run as a command (`scripts/dev-env.sh`, or `bash scripts/dev-env.sh`), it would export into a shell that ends with it: it says so, ends in 64, and exports nothing. It is for bash: the commands of this guide are of bash, on Linux or WSL2, and PowerShell does not run them.

```bash
sbt "cli/run migrate --profile conf/app/local.yaml --password env:INGEST_MIGRATOR_PASSWORD"
```

```text
control: version 19, 19 migrations applied (jdbc:postgresql://localhost:5432/ingestion_control)
delta_coordination: version 6, 6 migrations applied (jdbc:postgresql://localhost:5432/ingestion_control)
observability: version 8, 8 migrations applied (jdbc:postgresql://localhost:5432/ingestion_control)
```

**A volume made before P11.5 has neither the schema `observability` nor the role `ingest_reader`**, which the bootstrap makes, and `migrate` refuses it (`the schema observability was not migrated`). Run `scripts/dev-secrets.sh` again, which makes the secret of the role, and either recreate the volume (`down -v`, then `up` and `migrate`), which deletes its data, or make both as the superuser, keeping the data:

```bash
docker compose -f docker/docker-compose.yml exec -T postgres psql -U postgres -d ingestion_control \
  -v pw="$(cat docker/secrets/ingest_reader_password)" <<'SQL'
CREATE ROLE ingest_reader LOGIN PASSWORD :'pw';
GRANT CONNECT ON DATABASE ingestion_control TO ingest_reader;
CREATE SCHEMA observability AUTHORIZATION ingest_migrator;
SQL
```

Then run `migrate`.

It can be run again at any time: a schema that is at its version is left as it is. The engine and the LogStore run no DDL. Each checks the version of its schema before it touches a table, and refuses to work on another.

**A migration of `delta_coordination` starts by keeping the version of the schema to itself.** Its first statement is

```sql
LOCK TABLE delta_coordination.schema_version IN ACCESS EXCLUSIVE MODE;
```

and it has no `COMMIT` or `ROLLBACK` of its own. Every claim of a version and every announcement of an epoch reads that table as it starts, and holds it until it ends, so a migration that starts so waits for those in flight, and those that come after it wait for it and are refused by the version that it leaves ([ADR-0036](../adr/0036-the-epochs-of-another-control-plane-are-taken-up.md), As built P12.8). `CoordinationMigrationFilesSpec` fails a migration after V7 that does not, and a file in that directory that is not a migration named for its version. It is a second line, for a process that was not stopped: the first is still to stop every run before `migrate`. With runs at work the migration stops each of their commits for as long as it lasts, and it waits itself for any session that holds that table, a dump or a transaction left open.

**A migration is never changed once it is in `main`**, not even in a comment: a change goes in a new migration. Flyway keeps a checksum of each migration that it applied, and `migrate` refuses, in 4, a database whose checksum of a version is not that of its file, naming the version (`MigrateCommandSpec`):

```text
error: the schema control was not migrated: Validate failed: Migrations have failed validation\n  Migration checksum mismatch for migration version <n>\n  -> Applied to database : <its checksum when it was applied>\n  -> Resolved locally    : <the checksum of the file>\n  Either revert the changes to the migration, or run repair to update the schema history.\n  …
```

CI holds every pull request to it (`scripts/check_migrations.py`): it fails where a migration of the base of the pull request was changed, renamed or deleted, or where a new one has a version that is not above the last of its directory in the base, which a database made anew would apply and one that has the base applied would refuse. **What it does not see is a migration that a branch brings and changes before it is merged**, which is allowed. So a database migrated from a branch is made again when the branch changes one of its migrations, and the lake with it, since the coordination database keeps the commits of every table of the lake:

```bash
docker compose -f docker/docker-compose.yml down -v       # deletes the data of the control plane
mv ~/lakehouse-data/lake ~/lakehouse-data/lake.old && mkdir ~/lakehouse-data/lake   # the lake of the profile
docker compose -f docker/docker-compose.yml up -d --wait
```

Then run `migrate`. Where the change was of comments alone, the data can be kept instead: as `ingest_migrator`, give the row of that version in `<schema>.flyway_schema_history` the checksum that the error says was resolved locally. That is what Flyway's `repair` does, which the command does not have; after any other change it would leave the database saying that it ran a migration that it never ran. **It is for a database of development alone, never for a real one:** a real database is migrated from `main`, whose migrations do not change, so a checksum that it refuses is a change to a migration that is to be undone, and not one to be copied into its history.

**The schemas are migrated with every run stopped.** Stop every process of the application, on every machine, apply `migrate`, and start them again at the version that the migration is for. Not one machine at a time: a process of the new version refuses the schema at the old one, and one of the old version checked the schema as it started.

`migrate` sees to it, where there is anything to apply ([ADR-0003](../adr/0003-control-plane-in-postgresql.md)):

- **While a run holds a lease it applies nothing, to any of the three schemas, and ends in 3.** It says each lease, the run that holds it, the process of the run (its host and its process) and until when:

  ```text
  error: nothing was migrated: the schemas are migrated with every run stopped, and a run that may be going on holds a lease: <source>/<layer> by the run <run> (<instance>) until <time>. Stop the runs, and run migrate again. The lease of a run that died runs out by itself at that time, by the clock of the database
  ```

  A run that died is told from one that goes on by its lease alone, which runs out by itself: two minutes after it was last renewed, unless the profile says otherwise (`leases.ttl`). Its row says `RUNNING` until the next run of its source, which is in the way of nothing.
- **From then until the last schema is migrated, no run takes a lease.** A run that asks for one meanwhile tries again within its budget, and ends in 3 if it runs out: `the schemas of the control plane are being migrated`.
- **A process that was started before the migration takes no lease after it.** Its next run ends in 4: `the control plane was migrated after this process started`.

**What it does not see is a process that stopped for longer than its lease**, as a machine that was suspended, and that nobody took the lease of: it is taken for one that died. If it wakes, it goes on with the run that it had, by the version that it found. And the application of before P12.0 does not know of the last two rules: stop its processes, and do not count on its leases alone. The end of a run of it into Silver is refused after V14 (`late_are_of_those_not_applied`, SQLState 23514), with its batch planned: the next run of the source commits it. With nothing to apply, `migrate` can be run beside anything.

What a process of a version before 6 does once version 6 is applied ([ADR-0026](../adr/0026-a-commit-names-the-version-its-rows-were-shaped-against.md)), and what it says:

- **Started before the migration, and still running.** The database refuses its next commit, and the run ends in **4**, its batch planned and nothing committed:

  ```text
  error: The run <run> of <source> failed (permanent): the LogStore could not have a commit of the run coordinated by its database: ERROR: new row for relation "commit_entry" violates check constraint "changes_metadata_said" (SQLState 23514)
  ```

  Its log has three warnings before it, one for each time that it asked for the version (`Could not take version <n> of <table> (attempt <k> of 3)`).
- **Started after the migration.** It does not start, and ends in **4**; nothing was run:

  ```text
  error: the coordination database cannot be used: the coordination schema is at version 6, and this LogStore was built for version 5: it is older than the database. Run the version of the application that the schema was migrated for.
  ```

  The migrations are applied: what is behind is the process, and not the schema.

Either way, running it again at its version changes nothing. Stop it, and start it at the version of the schema: its next run writes the batch that was left planned. The entries of the commits made before version 6 say nothing of what each changed. A write whose rows were shaped against a version before one of them is refused once, shaped again and written, and counted as a conflict (`write_conflicts`). A write shapes its rows against the table as it is when it starts, so where every writer was stopped for the migration, none is.

`ControlSchemaSpec` and `CoordinationSchemaSpec` test what the constraints of each schema guarantee whatever the code does, and what each role may and may not do; `MigrateCommandSpec`, the command against a database as the bootstrap leaves it.

### Lineage and observability: the views

The schema `observability` has views over the control plane, for whoever looks at a deployment, read as `ingest_reader`, which reads them and nothing else of the database (from P11.5; [discovery §13.5](../architecture/00-architecture-discovery.md#135-lineage-and-observability--schema-observability-views-p115-p118)). Nothing of the application reads them. A dashboard reads them as that role too.

```bash
PGPASSWORD="$INGEST_READER_PASSWORD" psql -h 127.0.0.1 -U ingest_reader -d ingestion_control
```

- **Which batch made a version of a table**, and with which run: `table_versions` (`rows`, or the change of the table that the batch made first), and `commits`, every commit of a table with the run that made it, where the coordination is in this database. A deployment whose coordination is in a database of its own has no `commits`: join `delta_coordination.commit_entry`, there, with `batches` by `run_id`.

  ```sql
  SELECT table_path, version, made_by, source_id, layer, batch_seq, committed_by_run
    FROM observability.table_versions
   WHERE table_path = 'bronze/sales/returns' ORDER BY version;
  ```
- **What a batch read and wrote**: `batches` (its plan, the versions of Bronze that a batch of Silver read, its outputs and table changes), and `files`, each file with the batch that took it, or that could not read it.
- **Why a batch of Silver read Bronze whole** (from P11.8): `batches`, `plan_kind` (`rebuild`, `range` or `reconcile`) and `rebuild_why`, the reason of a rebuild that had a batch to go on from (`files_gone`, `log_cleaned`, `type_changed`, …; [below](#a-source-into-silver-run---layer-silver)). A rebuild with none is the first of its source, or the first after a reset: where the batch before it was given up, that one says why, in `abandon_reason` and `abandon_detail`.

  ```sql
  SELECT batch_seq, status, plan_kind, rebuild_why, abandon_reason
    FROM observability.batches
   WHERE txn_app_id = 'sales.orders/silver' ORDER BY batch_seq DESC LIMIT 5;
  ```
- **How fresh each source is**: `freshness`, by source and layer, the last batch committed and how long ago, the last run and how it ended, and for Silver how many versions of Bronze it is behind (made by batches: a compaction is not counted).

  ```sql
  SELECT source_id, layer, last_batch, since_last_commit, last_run_status, bronze_versions_behind
    FROM observability.freshness ORDER BY since_last_commit DESC NULLS FIRST;
  ```
- **A run that holds its lease and moves nothing**: `runs_in_flight`, each run that holds the lease of its sequence, with the time since it last moved, the plan of its batch or its start. A run whose time grows while its lease is renewed is stuck: what is long enough is yours to say. A run that met an error of the JVM reading the footer of a file of Parquet is one (discovery §20); stopping its process lets its lease run out, and the next run finishes its batch. A process frozen inside the claim of a commit (a `SIGSTOP`, a machine that is suspended) keeps the epochs of that claim, those of the sources of a table that a compaction holds among them, for `logstore.claim_idle` at most, five minutes unless the profile says ([reference](../configuration/reference.md#the-profile)): past it the coordination database ends that claim alone, and the process, once it wakes, commits nothing if its lease was taken meanwhile (from P11.10).
- **Each run with what it counted**: `runs`, with how long it took. Of a run into Silver, what it was given and did not write is said apart from P12.0: `rows_not_applied`, and of it `rows_late` and `rows_unchanged` ([what a run records of its batch](#what-a-run-records-of-its-batch)). A run that was skipped says which run it was skipped for, and its kind (`skipped_for_run`, `skipped_for_kind`, from P11.8): the run of the source that held the lease, or a compaction. A pause is over in minutes, and this is what is left of it.

  ```sql
  SELECT started_at, layer, skipped_for_run, skipped_for_kind
    FROM observability.runs
   WHERE source_id = 'sales.orders' AND status = 'SKIPPED_LOCKED' ORDER BY started_at DESC;
  ```
- **What a compaction did** (from P11.8): `compactions`, each one with its table, whether of it whole and under the leases of its writers, and its commit: the version, the files and the bytes that it took away and added. `committed` is `yes`, `no` or `unknown`. A compaction that died or failed says no commit in its own row, and may have made one: the next compaction of its table looks for it in the log, and the view shows what it found, with who looked (`found_by_run`) and when. Until then it is `unknown`, and the table may be compacted. It stays `unknown` where the log of the table no longer kept the commit when it was looked for, past a checkpoint: the view says from which version it was looked for (`found_from_version`, from P11.10). `under_leases` says that its last attempt held the lease of every writer; `waited_for_leases`, that it asked for them and did not come to hold them all, because its wait ran out, it was asked to stop, it lost one of them meanwhile, or the announcement of the epoch of a writer was refused: it compacted nothing under them. `runs` has the same, for a compaction, in `compaction_committed` and `compaction_version`, and the versions that its commits lost to the runs beside it and took again, in `commit_contention` (from P12.2): how the two meet where neither fails the other.

  ```sql
  SELECT started_at, source_id, table_path, status, committed, version, files_removed, files_added
    FROM observability.compactions ORDER BY started_at DESC LIMIT 10;
  ```
- **Why a source skips its runs now** (from P11.8): `paused_sources`, each source whose runs into a layer a compaction keeps out, or an erasure (from P12.4; `paused_by_kind`, with `paused_by_run`, `paused_by_source` and `lease_key`, which says the backfill where it is one that is kept out; the columns named of a compaction are empty for an erasure): `waiting`, with its mark on the lease of the source and the run of the source that it waits for (`waits_for_run`), or `holding`, with the lease; since when (`paused_since`, the moment of its mark, through both) and until when unless it is renewed (`paused_until`); and which compaction, of which table, and for which source it was asked. Only while the mark or the lease is in force: one that a compaction which died left behind keeps nobody out once it has run out ([below](#compacting-a-table-compact)). One row for a pause (from P12.2): where a compaction died holding the lease and the next one waits for it, the row is that of the one that waits, with the one that died as `waits_for_run`, and `paused_since` is the first mark that kept the source out, and not that of the second.

  ```sql
  SELECT source_id, layer, phase, paused_for, compaction_run, compaction_table, waits_for_run
    FROM observability.paused_sources ORDER BY paused_since;
  ```
- **What a vacuum did** (from P12.3): `vacuums`, each one with its table, for how long the table kept a file and from which moment (`retention`, `horizon`, by the clock of the control plane), its two commits (`start_version`, `end_version`), what it was to delete (`files_to_delete`, `bytes_to_delete`) and what it deleted (`files_deleted`), and the run in flight that kept it from deleting (`kept_for_run`). `deleted` is `yes`, `no` or `unknown`. A vacuum that died or failed says no commit in its own row, and may have deleted: the next vacuum of its table looks for its commits in the log, and the view shows what it found, with who looked (`found_by_run`) and from which version (`found_from_version`). It is `unknown` until then, and stays so where the commit of its start is there and that of its end is not, or says that it failed: some of `files_to_delete` were deleted, and how many is not known. `runs` says of a vacuum its table, `vacuum_deleted` and `kept_for_run`, and `runs_in_flight` shows one that is running, with its table.

  ```sql
  SELECT started_at, source_id, table_path, status, deleted, files_to_delete, files_deleted, kept_for_run
    FROM observability.vacuums ORDER BY started_at DESC LIMIT 10;
  ```

- **What was deleted, and whether it is gone** (from P12.4): `deletions`, each table that an [erasure](#deleting-the-rows-of-a-person-erase) or an [expiry](#deleting-what-a-quarantine-has-kept-long-enough-expire-quarantine) looked at to delete from it: who asked and why, how many keys (`keys`, and never a key), what is known of what it deleted (`deleted`: `yes`, `no` or `unknown`, as of a vacuum, with `found_by_run` where the run died and the next one found its commits), how many rows and in which version. In a table whose deletion vectors hide rows, a run that died between its delete and its purge left the rows in no version of the table and in a file that the table has still, which no vacuum deletes: `deleted` says `purge pending`, and its `files_kept_until` is empty, until a run after it says that it wrote those files again (`finished_by_run`). `to_finish` is the command that ends a deletion that is not whole, one whose purge is pending or one of a run that ended halfway and that no run has looked for the commits of: the same erasure again, or the expiry. And until when the table keeps it: `files_kept_until`, the commit and the time that the table keeps a file for, with the first vacuum that succeeded after it (`files_vacuumed_by`, `files_vacuumed_at`); and `log_kept_until`, the commit, the time that the table keeps its log for and a day, with the first vacuum that left a log with no commit from before the deletion (`log_cleaned_by`, `log_cleaned_at`). A deletion with either of them empty is still in the storage. `vacuums` says what each vacuum left of the log (`log_checkpoint`, `log_first_commit`), `runs` says `erasure_keys`, `expire_table` and `rows_deleted`, and `runs_in_flight` shows an erasure by the lease of its source and an expiry by that of its quarantine.

  ```sql
  -- What an erasure deleted, table by table, and what is still to be vacuumed.
  SELECT table_path, deleted, rows_deleted, files_kept_until, files_vacuumed_at, log_kept_until, log_cleaned_at
    FROM observability.deletions WHERE run_kind = 'erase' AND reason LIKE '%2026-118%';
  -- The deletions whose files a vacuum could delete now, and none has.
  SELECT run_id, table_path, files_kept_until FROM observability.deletions
   WHERE deleted = 'yes' AND files_vacuumed_by IS NULL AND files_kept_until < now();
  -- The deletions that are not whole, and the command that ends each.
  SELECT run_id, table_path, deleted, to_finish FROM observability.deletions WHERE to_finish IS NOT NULL;
  ```
- **Where the state of each sequence is** (from E12): `saved_states`, one row for each sequence that has committed a batch to a table, that of a source in a layer and that of each backfill, with the batch that its state is under (`batch_seq`, `committed_at`) and its `state`. It is read from the control plane alone, as [`save-state --due`](#saving-the-state-of-a-sequence-in-its-table-save-state) reads what is due, and opens no table: of a sequence that no run has looked at since its last batch, it says what follows from the time of that batch.

  | `state` | What it means | What to do |
  |---|---|---|
  | `saved` | The table has the state under that batch saved in it, which lasts as long as the table does | Nothing |
  | `in its commit` | No run has looked since the batch: its commit says the state, and is younger than half the time that its table keeps its log for | Nothing |
  | `due` | The commit is older than that half (`due_at`), or no run has looked at its table yet and nothing says for how long it keeps its log (`keeps_log` is null) | `to_save` has the command: `save-state --due` saves it, whether or not the configuration has its source, and so does a vacuum of its table |
  | `past its log` | The commit is older than the table keeps its log for (`leaves_log_at`), and no run has looked: it is out of the log at the first checkpoint since | `to_save` has the command, which saves it or says that it is too late. **Alert on this state**: it is what a daily `save-state --due` prevents |
  | `control plane only` | A run looked, and the commit was out of the log: the state is in the control plane and nowhere else | Nothing: the next batch of the sequence says its state in its commit. A control plane that is lost meanwhile has lost it |
  | `lost` | A run looked, the commit was out of the log, and the control plane did not have that batch as the last (`looked_at_batch` is the one that the table has) | The next run of the sequence says what it finds, with the command for it |
  | `unreadable` | What the table has saved, or the commit, is not what this version of the engine reads | The log of the run that looked (`looked_by_run`) has what it found |
  | `no table` | `save-state --due` went to save it, and the table that the control plane has the batch in was not there: a source that was retired with its table, or pointed at another | Nothing: it is written once, and the sequence is looked at again with its next batch |

  `table_path` is the table that the batch wrote its rows to, where its commit is. `keeps_log` is for how long that table keeps its log, as the last run that looked at it found, and null where none has: its sequences are then due at once, with `due_at` the time of the batch and no `leaves_log_at`. `looked_at`, `looked_by_run`, `said_at_version` and `taken_from` say the last look at the sequence under that batch.

  ```sql
  -- The states that are to be saved, the most pressing first, and the command for each.
  SELECT sequence, state, batch_seq, leaves_log_at, to_save FROM observability.saved_states
   WHERE to_save IS NOT NULL ORDER BY leaves_log_at;
  -- The states that no table has: only in the control plane, or in no place.
  SELECT sequence, state, batch_seq, looked_at FROM observability.saved_states
   WHERE state IN ('control plane only', 'lost', 'unreadable');
  ```

`LineageViewsSpec`, `ObservabilityViewsSpec`, `CompactionViewsSpec`, `VacuumViewsSpec`, `DeletionViewsSpec`, `SavedStatesViewSpec`, `ObservabilityMigrationSpec` and `ReaderRoleSpec` test them.

## Running a source

`run` runs one source once: the new files of a file source, or what changed in a table of a database, into its table of Bronze. It is what an orchestrator starts, one process for each source, and its exit code is all it says to it.

```bash
mkdir -p ~/lakehouse-data/lake ~/lakehouse-data/landing/sales/returns   # once: the engine makes no root
source scripts/dev-env.sh                                               # once in each terminal
printf 'id,amount\n1,10\n2,20\n' > ~/lakehouse-data/landing/sales/returns/returns-1.csv
sleep 61                                                                # a file is taken once it is a minute old (connector.min_file_age)
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.returns"
```

```text
The run 019a… of sales.returns committed the batch sales.returns/bronze#1: 2 rows read, 2 written, 0 rejected, into bronze/sales/returns at version 0.
```

A batch that changes its table beyond its rows says so at the end of its line, by names and types alone, as the commit of its rows records it: what its source added, widened, rescued into `_rescued_data` and left missing, a field within a column by its path, and type widening, where its write turned it on for the table, which changes the protocol of the table (`schema` in the [configuration reference](../configuration/reference.md)):

```text
The run 019a… of sales.returns committed the batch sales.returns/bronze#2: 1 rows read, 1 written, 0 rejected, into bronze/sales/returns at version 2. What its source changed of the table: added note (STRING); widened amount (INT to BIGINT); type widening turned on for the table.
```

Run it again and it finds nothing new. A source with more than one batch takes (`max_files_per_batch`, or a window that `max_batch_range` cuts) is run again in the same process, a batch a run, up to what was there when the invocation started; `--max-batches <n>` stops it sooner. `SIGTERM` or `SIGINT` lets the batch in course finish and starts no other; a second signal ends the process at once. The whole configuration is validated first, and what can be refused is refused before anything is started: a source that is not there, roots that are not there, a database that does not answer, a Spark setting that the engine sets or that would have Delta forget the batches of a table.

| Code | Meaning |
|---|---|
| 0 | A batch committed, nothing new, or a source that is disabled. Under `connector.on_unreadable_file: skip`, also a file that cannot be read skipped and recorded, with a warning on the error output, and the rest ingested by the same invocation |
| 2 | Another run holds the lease of the source: nothing was done |
| 3 | A database did not answer, the run lost its lease, or its files changed under it: run it again later |
| 4 | Something that running again does not mend: the configuration, a database that refused, a run that failed for good, a file that cannot be read (named, under `fail`, the default) |
| 5 | More records were rejected than the source allows: nothing was committed, and they are in quarantine |
| 128 + n | The signal n came before the first run: nothing was run. A run stopped after one ends in the code of its last run |
| 64 | The command line is not one |
| 70 | A mistake of the application, which nothing classified: the run is recorded as failed with the class `internal`, and its lease is free. The log has the failure whole. Alert. Also a batch whose counts do not agree (below): its message has both numbers |
| 52 | Not the application's: Spark ended the process for want of memory (`SparkExitCode.OOM`), as it does when an `OutOfMemoryError` reaches a task, a read of CSV among them. The run is as a process that died leaves it: its lease expires, and the next run recovers its batch. Give the process more memory, or find the file that needs it |

A run that runs out of memory as it reads the footers of a file of Parquet does not end at all: Spark waits for the read without a bound, and the lease of the run is renewed all the while. Only a timeout from outside ends it, as a process that died ([discovery §20](../architecture/00-architecture-discovery.md#open-items-and-accepted-exceptions)).

**Under sbt the code is sbt's.** A command run as `sbt "cli/run …"` that ends in anything but 0 has sbt write two lines of its own to the standard output, `[error] nonzero exit code returned from runner: 4` and the same with the task, and sbt itself ends in 1, whatever the code: the code of the command is the one in that line. So it is until the application is a package that runs with no sbt (E1). The codes of this guide, and the contract of §14.1, are those of the command run without sbt, as a deployment runs it.

The whole contract is in [discovery §14.1](../architecture/00-architecture-discovery.md#141-exit-codes-the-contract-with-the-orchestrator). `RunCommandSpec` runs the command as an orchestrator does, a process of its own among them; `JdbcRunCommandSpec`, with a table of a database, cut for real by a proxy.

### What a run records of its batch

Each run is a row of `control.ingestion_run`, written as it ends ([discovery §15](../architecture/00-architecture-discovery.md#15-observability-summary)). Beside what it read, wrote and set apart, its bytes and its retries:

- **`rejected_by_type`**: the records that its batch set apart, by why, as its quarantine has them (`{"unparsed": 2, "trailing_text": 1}`). None where it set none apart, which `rows_rejected` says, and none for a run that finished a batch that a run before wrote, whose commits say how many and not why.
- **`rows_superseded`**, of a run into Silver alone: the images of Bronze that a later image of the same key took the place of in the batch.
- **`rows_not_applied`**, of a run into Silver alone: the changes that its `MERGE` was given and did not apply ([ADR-0032](../adr/0032-a-commit-is-held-to-the-rows-that-its-run-counted.md), As built P12.0). They are of two kinds, which the view `observability.runs` says apart:
  - **`rows_late`**, the changes that came late: Silver had a newer row of their key. A few are what a source with transactions out of order gives; many, or more than before, are worth a look at the source or at its watermark.
  - **`rows_unchanged`** (of the view alone, by subtraction), those whose row had their values already, as what a `lookback`, a backfill or a full load reads again. Many are to be expected there.

  Read is rejected + written + superseded + not applied, less the rows that the last snapshot of a full load does not have, which the batch marks.

  `rows_late` and `rows_unchanged` with nothing in them, beside a `rows_not_applied` that is there, say that how many came late is not known. The rows of Silver are right all the same, and the run says why at WARN: somebody changed the rows of the source in the table by hand while the batch was written, or the log of the table no longer has a commit that was made meanwhile; more were counted as late than the commit left out; or the run wrote a batch without having counted its changes first, which is a mistake of the application, to be reported. Nor is it known of a batch that a version before P12.0 wrote and a later one committed.
- **`nothing_planned`**, of a run that planned no batch: what its plan saw of the source. Of files, how many there are, how many a batch took before and how many are not complete yet; of a table by its watermark, how far a batch could read (`horizon`), the `watermark` or the `start`, the clock of the source and whether it is behind the watermark; into Silver, the version of Bronze that Silver has up to and the one that Bronze is at.

```bash
docker compose -f docker/docker-compose.yml exec postgres psql -U ingest_control -d ingestion_control -c \
  "SELECT finished_at, layer, status, rows_read, rows_written, rows_rejected, rejected_by_type, nothing_planned
     FROM control.ingestion_run WHERE source_id = 'sales.returns' ORDER BY started_at DESC LIMIT 5"
```

The counts of a run are those of the batch that it committed: a run that finds a batch written by a run that died, and commits it, records what the commits of the batch say ([ADR-0032](../adr/0032-a-commit-is-held-to-the-rows-that-its-run-counted.md) §5). The rows that a rebuild of a source into a table of Silver of several wrote are its own alone: the rows of other sources that its overwrite writes again, where they are in a file with one of its own, are not counted in `rows_written` (from P11.10), as Delta counts them apart (`numCopiedRows`).

**What a batch changed of its table** (from P11.4). A batch whose rows need its table changed first changes it in commits of their own, before the commit of its rows: change data turned on, for a source with `targets.silver`; type widening turned on, for rows that widen a column; the table written again whole under another partitioning, for a rebuild of a table of one source whose `partition_by` changed; the table told the columns that it keeps statistics of, or more of them, for a table that does not say them all (from P12.4, [below](#the-statistics-that-a-table-keeps)). Each of those commits says in its `userMetadata`, as the commit of the rows does, the run that made it and the batch that it was made for, and what it changed (`table_change`: `change_data`, `type_widening`, `statistics`, `partitioning`); it holds no transaction, which the commit of the rows alone does, so nothing takes it for the batch. The batch records them when it is committed, in the order of the log of its table (`ingestion_batch.table_changes`), those that a run made before it died among them: the run that finishes the batch finds them in the log, after the version that the table had when the batch was planned (`ingestion_batch.planned_at_version`). A table deleted and made again while a batch was planned starts its versions again, and the batch records none of them; the history of the table still says each. A batch that changed nothing of its table records nothing, and so does a batch committed before P11.4.

```bash
docker compose -f docker/docker-compose.yml exec postgres psql -U ingest_control -d ingestion_control -c \
  "SELECT txn_app_id, batch_seq, committed_by_run, table_changes
     FROM control.ingestion_batch WHERE source_id = 'sales.returns' AND table_changes IS NOT NULL"
```

The history of the table says the same of each commit (`DESCRIBE HISTORY`: a `SET TBLPROPERTIES`, or a `WRITE` with `Overwrite` and its `partitionBy`, and its `userMetadata`), and `delta_coordination.commit_entry` has the run that made it, under the version of the table (`run_id`). The commits that empty the staging of a source in Silver say the run that emptied it and the batch whose rows it held, with `"table_change":"staging_emptied"`: the overwrite with no rows, and the two commits of its `VACUUM`.

**A batch whose counts do not agree ends in 70.** Every commit of a batch is held to what its run counted of it: the rows that a read of files kept, those that a read of a database gave as the write read them, the changes of a batch of Silver, the records set apart. A commit that says other rows, or none, is refused before it is made, and the run ends in 70, with both numbers in its message; a read of Bronze into Silver with other rows than the log of Bronze said is stopped before anything is written. Nothing of the batch is in its table, and it stays planned: the next run reads it again and meets the same. It is a mistake of the application, to be reported; an operator who needs the source to move on gives the batch up (`abandon-batch`, below), which is recorded with who and why.

### A source into Silver: `run --layer silver`

`run --layer silver` makes the table of Silver of a source of what its table of Bronze has ([ADR-0028](../adr/0028-the-silver-of-a-source.md)): one row for each key, the last by the order of its source and then by the version of Bronze that brought it, with the names of Silver, the types that the source declares (`columns.<name>.silver.type`) and its masks. It is run for a source that has `targets.silver`, after its runs into Bronze. `run` with no layer is the run into Bronze that it was, and no command runs both.

```bash
# INGEST_HMAC_KEY, for a source with a column under hmac (masks.hmac_key): source scripts/dev-env.sh
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
```

```text
The run 019a… of sales.orders committed the batch sales.orders/silver#1: 3 rows read, 2 written, 0 rejected, into silver/sales/orders at version 0.
```

The rows read are those of Bronze, and the rows written one for each key.

- **A sequence of its own.** The runs of a source into Silver have their own lease, their own batches (`<source>/silver#n`) and their own state, beside those of Bronze: the two run at once, and a run into one is never skipped for a run into the other. The state is a cursor, the version of the table of Bronze up to which Silver has the changes of the source. A run with nothing new in Bronze ends well with no batch.
- **A run into Bronze turns change data on for the table of a source with `targets.silver`**, which is how Silver reads it by the versions of its commits: when it makes the table, or in a commit of its own before the rows of its next batch, where the table is there and says nothing of it. Its line then ends with `Change data was turned on for the table, which the Silver of its source reads it by.` A source with no Silver turns nothing on. Where an operator set it off, it stays off. Nor is it turned on for a table that has, or whose batch brings, a column named `_change_type`, `_commit_version` or `_commit_timestamp`, case aside: Silver then reads the table whole. A batch that would bring one to a table that has change data on ends its run in 4, naming the column: rename it with `schema.renames`, or rescue it with `on_new_column: rescue`.
- **The first batch makes the rows of the source, and each one after it merges what Bronze has since.** The first batch of a source reads all that Bronze has of it at a version, and puts its rows in place of those that the table of Silver had of that source, in one commit, which takes no row of another source of the table (a rebuild). A batch after it reads the versions of Bronze after its cursor, as change data, and merges their changes into the rows that the table has, in one commit: a change takes the place of the row of its key where it is after it, by the order of its source and then by the version of Bronze that brought it; a key that the table does not have is a row more; a change that is not after its row changes nothing, so that what comes late leaves what is newer as it is; and one that is after its row, with the values that the row has, is not written again (from P12.0).
- **What the line of a run counts.** `read` is the rows of Bronze that the batch read, and `written` the rows that its commit says it added or changed, which may be fewer: a change that came late is read, and writes nothing, and so is a row that a `lookback`, a backfill or a full load reads again with the values that Silver has. `71 rows read, 0 written` is a stretch read again in which nothing had changed. The run says at INFO how many were of each kind (`0 came late, … and 71 have its values already`), and the line before it, how many files of Silver were read to tell. Up to P12.0 a row read again was written again as it was, and counted as written. A batch with nothing of its source in its versions, as in a table of Bronze that another source writes too, is a commit all the same, with nothing written: the cursor moves by it.
- **A range that cannot be read is rebuilt.** Where change data was turned on after the cursor, a column of Bronze was widened within the range, the log of the table no longer keeps one of its commits (thirty days, unless the table says otherwise), a file that a commit of the range added is not on disk once a compaction took it away (`files_gone`, from P11.8: [a file of Bronze that is gone](#a-file-of-bronze-that-is-gone)), or the first version that the range reads is older than the table keeps the files of a version for (`delta.deletedFileRetentionDuration`, seven days unless the table says otherwise: Delta reads no older version but the last, whether a `VACUUM` took its files or not), the batch reads Bronze whole from its cursor, as the first did, and the run says why. A batch that was planned as a range, and that can no longer be read when it is run, is given up with nothing written, as a batch of files that changed is ([ADR-0018](../adr/0018-a-run-gives-up-a-batch-whose-source-changed.md)), and the next run rebuilds. A table of Bronze whose change data an operator set off, or that has a column named `_change_type`, `_commit_version` or `_commit_timestamp`, is read whole at every batch, and every run into Silver of its source warns of it, saying which.
- **What a row of Silver says of itself is of the last change that was applied to it**, and not of the last time that its source was read ([ADR-0028](../adr/0028-the-silver-of-a-source.md), As built P12.0). When a source was last read is asked of `observability.freshness`, and not of its rows:

  | Column | What it is |
  |---|---|
  | `_source_order` | The value of the watermark column in that change; nothing in a full load and in a source of files |
  | `_bronze_version` | The version of the table of Bronze that brought it. An image read again unchanged does not move it |
  | `_is_deleted`, `_deleted_at` | Whether the row is marked deleted, and the moment at which the engine marked it, which stays where the same mark is read again |
  | `_run_id`, `_batch_seq` | The run and the batch of Silver that applied it |

  A rebuild writes every row of its source, so after one all of them are of the rebuild, with the version of the last image of each key.
- **What a merge costs.** It reads and writes the rows of its source alone, and in a table that is partitioned by `_source_id` no write of another source is in its way. It writes again the files of the rows that its changes are of, those that it leaves as they were among them: a source with a `lookback` has the files of the rows that it reads again written again at every run, though none of its rows is ([discovery §20](../architecture/00-architecture-discovery.md#20-verification-items-facts-to-confirm-in-code-with-the-phase-that-closes-them), the first thing that E3 measures).
- **One batch for each invocation, up to the last version of Bronze.** A batch takes all that Bronze has after the cursor, so an invocation makes one. One that first finishes a batch that a run before it left, as one that ended in 5, then plans its own, up to what Bronze has by then, and says how many runs it made.
- **The key of the masks is read before anything else.** For a source with a column under `hmac`, the command reads the key where the profile says that it is (`masks.hmac_key`) before it opens a database or a session. A key that cannot be read, or one of fewer than 32 bytes, ends it in 4 by the name of its reference, with nothing opened and no run recorded. Neither the key nor its value is in a log, in a plan of Spark or in what the command says.
- **Keep the key.** The fingerprint of the key is kept with the cursor, and a run that would mask with another key is refused (4): the same value would have another text, and what joined would no longer join. Give the profile the key that it had, and run again.
- **The rows that Silver cannot take are set apart**, into the quarantine of Silver of the source: a row with a value that is no value of the type that its column declares (`failed_cast`), and one with nothing in a column of its key (`missing_key`). `quality.max_rejected_ratio` is the share of the rows of Bronze that a batch may set apart: with more, the batch is not committed and the run ends in 5, as a run into Bronze does. `quarantine --layer silver` shows them.
- **What a run into Silver is refused for (4)**, with nothing written:
  - a configuration that changed in a way that Silver cannot follow, as its keys, the type or the mask of a column, or its table (the [reference](../configuration/reference.md#the-version-of-a-configuration) has them all). The ways on are the configuration that the source had, which the refusal names by its hash, or `reset-state --layer silver` (from P10.10), after `abandon-batch --layer silver` where a batch is planned: the next run makes the rows of the source again from all that Bronze has, under the new configuration;
  - a table of Bronze that the configuration does not make into Silver: a key that the table does not have, a type that its column cannot be given, two columns that come to one name. The refusal says each;
  - a column of the table of Silver that its rows have under another type, which no widening gives, as a text that Bronze has as a number, or a field within a struct of another kind, named by its path. Where Silver takes the columns that are declared (`targets.silver.columns: declared`) and that one is not, it is left out. From P10.10, only in a table that other sources write as well, and so another partitioning: the refusal names them, and the way on is the type or the partitioning of before, or another table of Silver for those sources;
  - from P10.10, a table that no other source of the configuration names (disabled ones count) and that has rows of another source: its rebuild overwrites the whole table, and would take them away. Name the table again in the configuration of that source, disabled where it is not to run.
- **How far behind Bronze Silver may be and still read ranges** is what each table of Bronze keeps the files of a version for, as it says it (`delta.deletedFileRetentionDuration`, seven days unless the table says otherwise; P11.1): the engine asks each table for its own, and Delta reads no older version but the last. Seven days are kept as the default. An operator may raise it for one table, ``ALTER TABLE delta.`<table>` SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 30 days')``, no higher than its log keeps its commits (`delta.logRetentionDuration`, thirty days), past which a range is rebuilt anyway. It has two costs: more storage, as every file that a compaction or an overwrite took away stays on disk that long before a `VACUUM` may delete it; and rows deleted from the table, and the files of rows written again with a mask or a correction, stay on disk that long too, readable by whoever can read the lake, which is against the deletion of personal data (the right of erasure, P12).
- **A batch keeps the rows that it makes of Bronze while it is written** (from P10.12; [ADR-0029](../adr/0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md)). From `silver.staging.from_rows` rows of Bronze, a million unless the profile says otherwise, it stages them in a table of the lake, `_staging/silver/<source>`, and below it keeps them on the disks of its run; how many rows a batch reads, and which way it goes, are decided when it is planned. The staging is emptied, and its files deleted, once the rows are in Silver. A run that finishes a batch that a run before staged says so at INFO, and reads nothing of Bronze: `… is finished with the rows that the run … staged at …: nothing of Bronze is read`. The rows are then as that run made them, and a column that Bronze took since is taken by the next batch. A batch whose plan names a version of the table of Bronze that its log no longer makes, as once Delta cleans the log up after `delta.logRetentionDuration` (thirty days by default), is given up, staged or not, with nothing of it written, and the next plan reads the table whole: its write asks Bronze at that version for the keys and the partitioning.
- **A batch that a run left planned is finished under the configuration that it was planned under** (from P10.12; [ADR-0030](../adr/0030-a-batch-is-finished-under-the-configuration-it-was-planned-under.md)), the first batch of a source too, in Bronze as in Silver. A run that comes with a configuration that makes other rows is refused (4), with nothing read or written: it names the batch, the run that planned it, each field with what it was and what it is, and the ways on. One is the configuration of before, whose content the control plane keeps under the hash that the message gives (`control.config_snapshot`). The other, for a batch whose rows are not written, is to give it up and run the source again: `abandon-batch --source <id> --batch <n> --reason <text> --layer silver`, and then `run --source <id> --layer silver` (without `--layer silver` for a batch of Bronze). The batch after it is planned under the configuration of now. A batch whose rows are written is committed by the configuration of before, with nothing read; the change is then asked for as any other.
- **Deletes** (from P10.8; [ADR-0028](../adr/0028-the-silver-of-a-source.md) §8). A row that the column of `deletes.strategy: deleted_flag` marks is marked deleted in Silver (`_is_deleted`, with the moment that the batch marked it, `_deleted_at`), with the values of the image that marks it. For a full load, a key that the last snapshot of a batch does not have is a delete, with the values that the row had, as of the first snapshot that did not have it: the merge of a range reads the rows of the source in the table that are missing, and marks them, and a table emptied at its source, whose snapshot has no row, marks every row. Nothing is taken away: the next image of a key brings its row back. For an incremental load with no such column, the deletes are found by the keys of the source, in a run of its own: [`reconcile-deletes`](#deletes-found-by-the-keys-of-a-source-reconcile-deletes). The line counts the rows marked among those written (`0 rows read, 3 written` is a range that marked three), and the run says them at INFO. It warns where a snapshot marks more than half of the rows of the source that are there in Silver, which is what a table emptied by mistake looks like; the batch is written all the same.
- **Silver follows what Bronze took** (from P10.7): a column that Bronze takes after the table of Silver was made is added to it by the next run, in the commit of its rows, with nothing in the rows of before and in those of the other sources of the table; a column that the rows of a source do not have has nothing in them; a narrower type is cast to the one of the table; and a wider one widens it, with type widening turned on first, as in Bronze. From P10.10, the same of a field within a struct, the elements of an array or the values of a map, as Bronze holds one ([ADR-0027](../adr/0027-a-field-within-a-struct-follows-the-policy-as-a-column-does.md)): a field that Bronze adds is added at the end of its struct, by the merge of a range as by a rebuild, and the commit of the rows says it by its path, under `within`. Up to then, a struct that Bronze gave a field more refused the run into Silver (4).
- **A table that one source writes** (from P10.10; [ADR-0028](../adr/0028-the-silver-of-a-source.md) §9). Where no other source of the configuration names the table of Silver of a source, disabled ones among them, its rebuild overwrites the whole table: after `reset-state --layer silver`, a column whose type the configuration changed, which no widening gives, is written with its new type, and the commit says it under `retyped`; and a table whose `targets.silver.partition_by` changed is first written again whole with the new partitioning, in a commit of its own, and then by the rows of the rebuild; the line of the run says it (`The table was partitioned by (id) in place of (_source_id), in a commit of its own that wrote every row of it again.`). Where other sources name the table, the rebuild overwrites the rows of its source alone, and neither change is made.
  - **A rebuild that finds a row of another source in the table is refused** (4): the table is no longer the source's alone, and the refusal says to name it again in the configuration of the other source. Its transaction reads the table as it writes it, so the row is found inside the job that writes: Spark logs the refusal first as an `ERROR` of its `Executor` (`Exception in task …`), with the same text, once for each attempt of the task (`spark.task.maxFailures`, four on a cluster), and the run then says it. The text has the table, the source and the batch, and no value of a row. By then the rebuild may have read Bronze whole, and written files that no commit holds. A check of the same before the write, which would refuse the common case with no job, is pending (discovery §20).
  - **The commit that gives the table another partitioning says its run and its batch**, as those that turn type widening and change data on do, and the batch records it, by whichever run finishes it ([What a batch changed of its table](#what-a-run-records-of-its-batch)). Up to P11.4 such a commit said nothing of itself, and a run that died after it left no word of it in `control.*`.

`SilverRunCommandSpec` runs the two commands as an orchestrator and an operator do; `SilverRebuildSpec` and `SilverRangesSpec`, a run into Silver at each point where it may die, in its first batch and in a range; `FullLoadDeletesSpec`, the deletes of a full load, and a run that dies at each point of a range that marks.

### Deletes found by the keys of a source: `reconcile-deletes`

A load by a watermark does not see the rows that its source deletes. For a source that says `deletes: { strategy: key_reconciliation }` (an incremental load, with `targets.silver`), `reconcile-deletes` reads the keys that the source has, and nothing else, and holds the rows that its table of Silver has of the source to them ([ADR-0028](../adr/0028-the-silver-of-a-source.md) §8). Whoever schedules the source starts it as it starts `run`, at the pace that the deletes of the source need: a delete is seen by the next reconciliation.

```bash
# INGEST_HMAC_KEY, for a source with a column under hmac: source scripts/dev-env.sh
sbt "cli/run reconcile-deletes --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

```text
The run 019a… of sales.orders reconciled the deletes of the source by the batch sales.orders/silver#<n>: <k> keys of the source read, <m> rows of Silver marked deleted or brought back, into silver/sales/orders at version <v>.
```

- **What it marks, and what it brings back.** The command asks the source what time it is, `T`, and then reads the columns of its key, in one statement, in a session that writes nothing, as a load of the table reads it (`connector.table`, `connector.text_columns`). A row of the source in Silver that is there, whose key the source does not have, and whose order of the source is before `T` less the `safety_margin` of the load (or that has none) is marked deleted (`_is_deleted`, `_deleted_at`), and has that moment as its order from then on. A row that is marked, and whose key the source has, is there again, with the values that it had; the image that the source wrote when the key came back brings its values once it reaches Silver. A row changed within the margin of the read of the keys is left for the next reconciliation. Nothing is taken away, and no key is said in a log or on the line.
- **A batch of its own, on the sequence of the source in Silver.** The run is of the kind `reconcile`, under the lease of the runs of the source into Silver: a `run --layer silver` of the same source and a reconciliation are never at once, and the one that comes second ends in 2 with nothing done. Its batch (`<source>/silver#n`) leaves the cursor where it was, so the next run into Silver merges what Bronze has as it would have. The clock that the source said is kept with the batch (`ingestion_batch.source_clock`) and in the commit of the table (`source_clock`, in its `userMetadata`). The run says at INFO how many rows of the source the table has as there, how many it marks and how many it brings back, and warns where it marks more than half of them, as a table of the source emptied by mistake would have it; the batch is written all the same.
- **One invocation, one reconciliation.** A batch of the source that a run left planned is finished first, as a run into Silver would finish it, and the next run of the invocation reconciles: the invocation says that it made 2 runs. While that batch sets apart more rows than the source allows, the invocation ends in 5 with nothing reconciled, as `run --layer silver` would. A reconciliation that a run left written is committed, and is followed by one at the clock of now. There is no `--max-batches`.
- **A reconciliation that died.** Written, it is committed by the next run of the source into Silver, or by the next reconciliation. Planned and not written, the next reconciliation reads the keys again, at the clock of then; and a `run --layer silver` that finds it gives it up, since it reads Bronze and not the source: it ends well, with a warning on the error output, and its invocation goes on to what it is for.

  ```text
  warning: The run 019a… of sales.orders gave up the batch sales.orders/silver#4, with nothing of it written, and ended well: […]. The next run plans anew.
  ```

- **Nothing to reconcile.** Before the first batch of the source into Silver, and after a reset of its state there until the run that makes its rows again, Silver has no cursor of the source: the run ends well with no batch, and says so (`found nothing to reconcile: Silver has no cursor of the source`).
- **What it is refused for (4).** What `run --layer silver` is refused for before anything is opened: a source with no table of Silver, a key of `hmac` that cannot be read. And, as a run that fails for good with nothing planned: a source whose deletes are not found by its keys (`deletes.strategy` is not `key_reconciliation`); a source whose connector reads no keys (a source of files); a key of `hmac` that is not the one that masked the rows, by which every row would be one whose key the source does not have.
- **A rebuild keeps what was marked.** Where a range of Bronze cannot be read and Silver rebuilds the rows of the source from its cursor, a row that a reconciliation marked stays marked, unless an image of its key is after the mark. A rebuild with no cursor, as after a reset of the state of Silver (`reset-state --layer silver`), keeps none, and the rows come back until the next reconciliation: the reset warns of it, and so does the run of the rebuild, with how many rows it brings back. Reconcile after it.

**Its exit codes are those of `run`** ([above](#running-a-source)): 0 for a reconciliation and for nothing to reconcile, 2 beside a run of the source into Silver, 3 for a source that did not answer while its keys were read (the batch stays planned, and the next reconciliation reads them again), 4 for what is refused, 5 for a batch that a run left and that sets apart more than the source allows, and 128 + n for a signal before the first run.

`ReconcileDeletesSpec` runs a reconciliation on a real PostgreSQL, and one that dies at each point of its run; `ReconcileDeletesCommandSpec`, the command, in a process of its own, beside a run into Silver in another, and with its source cut by a proxy.

### Where a command logs

**Every command logs to its error output, the application at INFO and Spark, Delta, Parquet and Hadoop at WARN, and its standard output has what the command writes and nothing else**: the records of `quarantine --records` among them. The command line has a configuration of log4j2 of its own (`modules/cli/src/main/resources/log4j2.properties`), and a deployment may give another with `-Dlog4j2.configurationFile`. Without one, log4j2 logs errors alone, to the standard output, until Spark sets its own default the first time that it logs: what a command logs before then is lost, or written among what it prints.

**Each line of the log is a JSON object** (from P11.6; `modules/cli/src/main/resources/lakehouse-ingestion/log-layout.json`), on one line whatever its message or its stack holds:

```json
{"@timestamp":"2026-12-09T10:15:30.123Z","log":{"level":"INFO","logger":"lakehouse.ingestion.engine.IngestionService"},"process":{"thread":{"name":"main"}},"message":"the run 01a25063-de8b-7c1e-9a52-3f0c2d1b8e41 planned sales.orders/bronze#1","error":{"stack_trace":""},"batch_seq":"1","layer":"bronze","run_id":"01a25063-de8b-7c1e-9a52-3f0c2d1b8e41","source_id":"sales.orders"}
```

- `@timestamp` is in UTC; `error.stack_trace` is the stack of what the line was logged with, and empty where nothing was.
- `run_id`, `source_id`, `layer` and `batch_seq` say what the line is of, where it is of something: a line of a run has the first three, and its batch from the moment that the run plans it or finds it planned, to the end of the run. The lines of the command before its first run have its source alone. The tasks of the jobs of a run, and the threads of the heartbeat of its lease, log as the run. A line that Spark logs on a thread of its own, as its scheduler's warning that a task was lost, is of nothing (discovery §20): the engine's line of how the run ended names the run. The four are those of `observability.runs` ([the views](#lineage-and-observability-the-views)), so a line is joined with its run by `run_id`, and a reader of the log alone tells the runs, the sources and the layers apart.
- **The last line of a run says how it ended**, in three fields that no other line has, for a tool of logs to filter and alert on without reading the message (from P11.10; logger `lakehouse.ingestion.engine.RunEnded`, at INFO: the failure itself is logged where it was classified, as an error, with its stack):
  - `event.outcome`, the field of ECS: `success`; `failure`; or `unknown`, for a run that was skipped, which is no failure and no success, so that a source that is skipped every time does not look sound, and for a run that could not learn, within its budget, whether the transaction that ended it as succeeded was committed (it ends in 3, and the next run finds what happened);
  - `run_status`: the status of the row of the run, as the run learned it from the transaction that ended it, by the names of `observability.runs` (`SUCCEEDED`, `FAILED`, `SKIPPED_LOCKED`, or `ABANDONED` where the run that took its lease had ended it); none where the run did not learn it, as when its control plane did not answer;
  - `error_class`: the class of the failure that the run ended with (`transient`, `conflict`, `permanent`, `data`, `internal`), where it failed, as the row has it.

  A process that dies (`kill -9`, a fatal error of the JVM, a second signal) leaves none. Nor does a run whose opening fails with what nothing classified, which ends in 70 with no row to say it of, nor a compaction refused before its run is written. A run whose end finds its row ended already, by the run that took its lease or by a transaction whose answer it lost, says what the row says (from P11.10).

  ```json
  {"@timestamp":"2026-12-12T18:02:11.402Z","log":{"level":"INFO","logger":"lakehouse.ingestion.engine.RunEnded"},"process":{"thread":{"name":"main"}},"message":"the run 01a25063-de8b-7c1e-9a52-3f0c2d1b8e41 ended: failure; its row says FAILED; it failed (permanent)","error":{"stack_trace":""},"event":{"outcome":"failure"},"run_status":"FAILED","error_class":"permanent","layer":"bronze","run_id":"01a25063-de8b-7c1e-9a52-3f0c2d1b8e41","source_id":"sales.orders"}
  ```
- A run that does not get its lease, because another holds it, has its id in its lines and in what the command prints, and a row of its own, `SKIPPED_LOCKED`, that says which run it found the lease taken by (`skipped_for_run`): it read and wrote nothing.
- What the command prints to its error output for whoever runs it (a problem of its arguments or of its configuration, a warning, what it did not do) is not of its log: it is text, and starts with no brace.

To read it, with `jq`: `-R` and `fromjson?` take the lines of the log and leave out those of text.

```bash
sbt -error "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders" 2> run.log

# The log as lines of text.
jq -rR 'fromjson? | "\(.["@timestamp"]) \(.log.level) \(.log.logger | split(".") | last): \(.message)"' run.log
# The lines of one run, or of the runs into Silver.
jq -cR 'fromjson? | select(.run_id == "01a25063-de8b-7c1e-9a52-3f0c2d1b8e41")' run.log
jq -cR 'fromjson? | select(.layer == "silver")' run.log
# How each run ended, and the runs that failed.
jq -rR 'fromjson? | select(.event.outcome) | "\(.run_id) \(.source_id) \(.layer): \(.event.outcome) \(.run_status // "-") \(.error_class // "")"' run.log
jq -cR 'fromjson? | select(.event.outcome == "failure")' run.log
# What failed, with its stack.
jq -rR 'fromjson? | select(.error.stack_trace != "") | .message, .error.stack_trace' run.log
# What the command printed to its error output.
grep -v '^{' run.log
```

**A configuration of its own is to take out what univocity parsed.** When a value of CSV is longer than the bound, univocity, Spark's parser of CSV, fails with what it had parsed in its message, after `content parsed=`: up to 1003 characters of the source. Spark logs that failure at WARN and at ERROR with each task that fails, so the template of the application replaces those characters in the message and in the stack of every line, each written by a pattern that writes no stack of its own (`stackTraceEnabled: false`): one that writes them is followed by the stack, whole, after what it replaced. A deployment that gives another configuration takes the application's template, which is on the classpath of the command line, and keeps the bound of a string, which log4j2 cuts at 16384 characters by default, and a stack of Spark may be longer:

```properties
appender.console.layout.type = JsonTemplateLayout
appender.console.layout.eventTemplateUri = classpath:lakehouse-ingestion/log-layout.json
appender.console.layout.maxStringLength = 1048576
```

A template of its own copies the two patterns of the application's, and names the fields of the context that it writes (`"pattern"` of the resolver `mdc`): the template that log4j2 uses where it is given none (ECS) writes the message and the stack as they were logged, and every field of the context, those that Spark puts in it among them (`JsonLogLayoutContractSpec`). `RunCommandLogsSpec` runs a command with the configuration of the application, and finds none of what was parsed in its log; `CommandLogLayoutSpec` reads the configuration apart. Such a configuration keeps the levels of the application's too (`logger.*`: `org.apache.spark`, `org.sparkproject`, `io.delta`, `org.apache.parquet` and `org.apache.hadoop`).

**Spark, Delta, Parquet and Hadoop log at WARN, unless `INGEST_SPARK_LOG_LEVEL` gives them another level** (from P10.12): libraries of others, which may log paths of the lake at INFO. At INFO they say what a slow run does: its jobs, stages and tasks, the address of the UI of Spark, each snapshot and commit of Delta, what a `VACUUM` deletes, the time of each phase of a `MERGE`. None of it is needed to decide anything about a run, which says what it did itself; `INGEST_SPARK_LOG_LEVEL=info` gives the four that level for the command that it is set for. **With it, the log has values of the source**: Spark says the path of each file that it reads, and the path of a file of a table of Silver partitioned by a column of its source has a value of that column (`targets.silver.partition_by`). Below INFO, Parquet says each value that it writes (below).

### What a deployment is to keep closed

The engine closes what is its own to close, and [the threat model](../security/threat-model.md) says what that is and what it leaves. The rest is of the machine and of whoever deploys, and nothing of the engine checks it:

- **One user runs the commands, and the lake is that user's alone.** Bronze has every row as its source has it, before any mask, and so have the quarantines: who may read the directory of the lake reads them, and nothing there is encrypted. Who may write under a `_delta_log` can commit to a table without the LogStore, which the engine detects and does not prevent. Keep the root of the lake closed to every other user (`chmod 700`), and on a disk that is encrypted where the machine may be lost or copied.
- **Whoever may write to a landing zone chooses every byte that the engine reads.** Give each producer the directory of its source and no other. The engine holds what it reads to the landing zone, to a list of codecs and to bounds of size; it does not bound how many rows a producer sends, nor how much disk they take. A source says `connector.admit_codecs` only where its producer is trusted with the library that decompresses its files ([above](#a-file-that-cannot-be-read)).
- **A secret is a file that its user alone reads, or a variable of the environment of the process**, and never a word of a command line or of the configuration. Each role has its own, and that of `ingest_migrator` is given to `migrate` alone. Whoever reads the secret of `ingest_control` can write the audit trail as any operator: the engine records who ran a command as the process says it, and verifies nobody.
- **TLS to every database that is not on the machine**: `tls.mode: verify-full` with `tls.root_certificate`, for the control plane, the coordination and each source. The local profile has it off.
- **A source is read by a role with `SELECT` alone.** The read-only session of the engine is a guard against a mistake; the role is the barrier.
- **Lineage and observability are read as `ingest_reader`**, by a person or a dashboard, and never with a role of the engine.
- **Leave Spark listening where the engine has it.** A session of Spark starts two servers of its own, also in local mode, and asks nobody who connects. The engine has them on the loopback of the machine and serves no UI, unless the profile says otherwise ([the reference](../configuration/reference.md)). A profile that sets `spark.driver.host` or `spark.driver.bindAddress` to an address of a network opens them to that network; one that sets `spark.ui.enabled: true` serves the plans and the settings of every run on port 4040, on every address of the machine, to whoever connects. Where the UI is wanted, start the command with `SPARK_LOCAL_IP=127.0.0.1` in its environment, which is the one thing that holds it to the loopback, and reach it through a tunnel.
- **Leave `spark.io.encryption.enabled` on**, and name a `spark.local.dir` on a disk of the machine ([below](#what-a-run-keeps-on-the-local-disks-of-its-process)).
- **On a machine of several users, give the JVM a temporary directory of its own** (`-Djava.io.tmpdir=…`, a directory that its user alone may write to): libraries that Spark uses unpack native code there, and `spark.local.dir` does not move it.
- **Log at INFO.** Below it Parquet logs each value that it writes: a deployment that logs at DEBUG keeps its log as it keeps its data ([below](#what-a-run-logs-of-what-its-source-holds)).
- **Declare the columns that hold personal data**, with `pii` or a mask: the engine masks, keeps out of statistics and refuses as a partition only what is declared. Where a source may grow columns that nobody looked at, `targets.silver.columns: declared` keeps them out of Silver. A token of `hmac` is a pseudonym, and the key that makes it is as secret as the column.
- **A copy of the lake, a backup, the source and its landing zone are outside what `erase` reaches** ([below](#deleting-the-rows-of-a-person-erase)).

### What a run logs of what its source holds

**As the command line logs, no line of the log of a run has a value of a row**, nor of a record that was set apart: not a line of the application, which logs at INFO, nor of Spark, of Delta, of Parquet or of Hadoop, which log at WARN. At INFO they have one where a table of Silver is partitioned by a column of its source: its value, in the path of each file of the table that Spark reads, as a range of Silver reads its table (`SilverRunCommandLogsSpec`). Up to P10.12 they logged at INFO, which a table of Bronze, partitioned by no column of its source, left with no value. What a run prints says how many rows it read, wrote and rejected and the names of its files, and never what they hold. The names of the columns of a source are logged: Delta says the schema of a table with each snapshot of it.

- **Delta would log values, and the engine has it not.** Delta logs each snapshot of a table with the checksum of its version, and that checksum has the files of a small table, each with the least and the greatest value of each column, unless the session writes its checksums without them. Every session of a run does (`spark.databricks.delta.allFilesInCrc.enabled`, off, which a profile may not set; [the reference](../configuration/reference.md) has what the engine sets). What is given up for it is a check that Delta makes only in its verification mode, which is off by default: that of the files of a snapshot against those of its checksum.
- **A table that another writer of Delta committed to last is logged with those values** by whoever reads it, a run among them, until a run commits to it: the setting is of what a session writes, and not of what it reads.
- **Below INFO, Parquet logs each value that it writes.** With `org.apache.parquet.io` at DEBUG, or the root logger, its writer of records (`MessageColumnIO`, `RecordConsumerLoggingWrapper`) logs each value that goes into a file of a table of Bronze or of a quarantine: a number as it is, a text as the list of its bytes. That is Parquet's own, at DEBUG alone: the application has Parquet at WARN, and `INGEST_SPARK_LOG_LEVEL=debug` has it say each value. A deployment that logs at DEBUG keeps `org.apache.parquet.io` at INFO or above, or keeps its log as it keeps its data.
- **The statistics stay where the data is.** The least and the greatest value of each column of each file are in the commits of a table, under its `_delta_log`, where a read passes over files by them: who may read the log of a table may read the table.

### What a run keeps on the local disks of its process

**While a run works, the rows that it read are on a local disk of its process, as their source has them**: every read is kept apart from its source, on disk, and a pass of Silver shuffles the rows of Bronze before any mask is on them. They are files of Spark, which opens them as the process opens any file, and by default under the temporary directory of the JVM, where every user of the machine may list and read (`SparkLocalDiskContractSpec`).

- **A run keeps them in a directory of its own, which only its user may enter.** Each command that runs a source makes `lakehouse-ingestion-…` with the permissions `rwx------`, gives it to its session, and deletes it when the session has stopped (`LocalDirectoriesOfARunSpec`). Where it is made is the profile's to say, as Spark's own setting: `spark.local.dir` of `spark.settings`, one directory or several with commas between them. With none said it is under the temporary directory of the JVM.

  ```yaml
  spark:
    settings:
      spark.local.dir: /var/lib/lakehouse-ingestion/local
  ```

- **A run does not start where the environment names the directories.** Spark follows `SPARK_LOCAL_DIRS`, and `SPARK_EXECUTOR_DIRS`, in place of the setting, and says nothing: a run that finds one ends in 4, before it opens anything, and says to unset it and to name the directory in the profile. So does a run that finds `CONTAINER_ID`, which Spark takes for a container of YARN: it then follows `LOCAL_DIRS` before all of them, and does not start where there is none. Some tools set `CONTAINER_ID` in the containers that they start, for a use of their own: unset it for the command.
- **A process that is killed leaves its directory, and what is in it is read by nobody.** With `kill -9`, or a machine that stops, nothing deletes it: it stays closed to every other user, and the rows that the run had kept are there encrypted, under a key that was in the memory of the process and went with it (below). What is left is the space that it takes on the disk. No run deletes the directory of another, which may be working, and the engine sweeps none (decided 2026-12-23). Delete those that no process has, by hand or with whatever cleans the temporary files of the machine:

  ```bash
  # The directories that runs made, each with when it was last written to.
  ls -ld --time-style=long-iso /var/lib/lakehouse-ingestion/local/lakehouse-ingestion-*
  # Whether a process still has one of them open: nothing listed, and no run has it.
  lsof +D /var/lib/lakehouse-ingestion/local/lakehouse-ingestion-4821066129553370251
  ```

- **What Spark writes there is encrypted, unless the profile says not.** The engine gives every session `spark.io.encryption.enabled`, so that Spark writes those files under a key that its driver makes when it starts and keeps in memory alone: the same files, with no value in them (`SparkLocalDiskContractSpec`, `LocalDirectoriesOfARunSpec`). Whoever reads the disk, a copy of it, or a directory that a dead process left, reads no row. Whoever is the user of the process while it runs, or reads its memory, does. It costs a batch nothing that was told apart from the noise of the machine, and 3% of the time of the rows kept at a million rows (`SparkIoEncryptionMeasureSpec`). A profile turns it off, and then a directory that a killed process left has its rows in clear until it is deleted, closed to every other user:

  ```yaml
  spark:
    settings:
      spark.io.encryption.enabled: false
  ```

- **In a cluster, the disks are the workers'.** What is above is of the process of the command. The tasks of a cluster keep their rows where each worker is told to, by whoever starts it (E1).

### A file that cannot be read

A file cut short, one that the process may not open, a symbolic link out of the landing zone, a value of CSV longer than 1,048,576 characters, or a line of JSON as long (`line_too_long`, most often a file that is one document of JSON and not JSON Lines) stops its source by default: the run ends in 4 and names each file and why, and every run does the same until the file is mended. Write it again, whole (another size or time makes it another file, which the next run takes), or give the process the permission to read it. A source that says `connector.on_unreadable_file: skip` goes on without it: the file is recorded in the control plane as `FAILED`, with why, and `touch` has it read again once it is mended ([ADR-0023](../adr/0023-a-file-that-cannot-be-read.md)). The files a source skipped, and why:

```sql
SELECT path, size, modified_at, error, batch_seq
  FROM control.processed_file WHERE source_id = 'sales.returns' AND status = 'FAILED';
```

**A file in a codec that its source does not read is one of them** (from P12.5): a file of Parquet in `LZ4`, or a file of CSV or JSON whose name ends in `.lz4`, `.snappy`, `.zst` or `.zstd`. The run names it with `is in lz4, which its source does not read a file in`, and no byte of it was decompressed. A file says which codec it is in, and the library that decompresses `LZ4` has a known flaw in what it does with bytes that are not well formed, with no fixed version ([the register of dependencies](../security/dependency-triage.md), T-06). Have the producer write it in a codec that is read (for Parquet: snappy, gzip, zstd or `LZ4_RAW`; for text: `.gz`, `.bz2` or `.deflate`), or, where whoever writes the files of the source is trusted with that library, admit the codec for that source alone:

```yaml
connector: { type: file, path: sales/returns, format: parquet, admit_codecs: [lz4] }
```

**A lake that ingested such files before P12.5 stops at the next one**: the source fails, or skips the file, as its `on_unreadable_file` says, until its files come in another codec or the source admits theirs. Admitting a codec changes the version of the configuration of the source and nothing of its state.

### A file that is not of the encoding of its source

A file of CSV with a byte that is not of the encoding that its source says (`connector.csv.encoding`, UTF-8 unless it says another), or a file of JSON with one that is not UTF-8, is a file that cannot be read: read, it would have the character U+FFFD where its source had another ([ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md) §4). The run says where the first such byte is, by its offset and its line, and never the byte:

```text
'prices.csv' not_of_its_encoding: the byte at offset 18 of the file, in line 3, is not of UTF-8
```

Either the file is wrong, or what the source says of its files is:

- **The file is wrong**, one among others that are right: have it written again, in the encoding of the source. Written again, it is another file, which the next run takes.
- **The source is wrong**, and every file of it is in another encoding, as a spreadsheet's in `windows-1252` under a source that says nothing: correct `connector.csv.encoding`. Under `fail`, the batch then stays as it was planned, in the encoding of before, and is given up with `abandon-batch` (below), so that the next plan takes its files as the source says now. Under `skip`, the batch was given up already and its files recorded as `FAILED`: `touch` them, and the next run takes them as new files. A `reprocess` does not take them: it reads the files of a batch that was committed.
- **Under `ISO-8859-1`**, a byte of 0x80 to 0x9F is refused, and the message says to try `windows-1252`: those bytes are the euro and the quotes of a spreadsheet, and control characters in ISO-8859-1.

A file of JSON has no field for its encoding: it is to be written again, in UTF-8.

### What a source had set apart: `quarantine`

A record that cannot be made a row is kept in the quarantine of its source, and a run that sets apart more of them than its source allows ends in 5, with its batch planned. To see what they are:

```bash
sbt "cli/run quarantine --profile conf/app/local.yaml --sources conf/sources --source sales.returns"
```

```text
The quarantine of sales.returns has 14 records of what was asked, in 2 groups by run, file and type:

RUN                                   BATCH  STATUS     FILE                         TYPE      RECORDS  LATEST
0193a5f0-7c2e-7b1a-9f3e-2d4c6a8b0e1f  7      PLANNED    sales_returns/2026-03-02.csv  unparsed       12  2026-03-02T06:00:04Z
0193a0c9-11d4-7e02-8a55-90b1c3d2e4f6  6      COMMITTED  sales_returns/2026-03-01.csv  unparsed        2  2026-03-01T06:00:03Z

By type: unparsed 14.
```

A group is the records that one run set apart of one file for one reason, the group with the latest records first; `STATUS` is that of the batch of the run, and `PLANNED` is a batch that its threshold stopped. What is asked may be less: `--run <id>`, `--batch <n>` (with `--backfill <id>` for a chunk of a backfill), `--file <path>`, as the table shows it, and `--type` (`unparsed`, `trailing_text` or `duplicate_field`). A thousand groups are shown at most, with how many there are.

**The records of a batch that was given up are left out**, and the command says how many: the batch after it sets the same records apart again, under its own number.

**The command reads, and writes nothing.** It is no run, takes no lease, and leaves nothing in the control plane; it may be run while the source is, and on a source that is disabled.

**A quarantine keeps a record until an expiry of it deletes it**, once the record is older than its source says ([`expire-quarantine`](#deleting-what-a-quarantine-has-kept-long-enough-expire-quarantine)): the command shows what is there.

**`--records <n>` shows records as they were received, and they may hold personal data.** Up to n of them, from 1 to 1000, the latest first, each as a line of JSON on the standard output, which then has nothing else: the warning, and how many were written, are on the error output.

```bash
sbt -error "cli/run quarantine --profile conf/app/local.yaml --sources conf/sources --source sales.returns --batch 7 --records 20" > rejected.jsonl
jq -r .raw_record rejected.jsonl
```

`-error` has sbt say nothing of its own while the command ends in 0, so that the file has the records alone. **The file is one of records only if the command ended in 0.** With another code, sbt writes its two lines to the standard output, into the file, and ends in 1 itself; the code of the command is the one in that line ([under sbt](#running-a-source)).

- **Where the records go is yours to mind.** The command writes them to its standard output and nowhere else: not to its error output, and not to a log, of the application or of Spark. Under an orchestrator, the standard output of a task is a log: `--records` is for a terminal, or for a file that is kept as the quarantine is.
- **A line is safe to show.** Each character that a terminal acts on, or that ends a line, is written as its escape (`\u001b`): a control character, the separators of lines U+2028 and U+2029, and the characters that turn the direction of a text. `jq` gives the text back as it was.
- **A long record is cut** at its first 8192 characters (`truncated`), with how many it has (`raw_record_chars`): a record may be the rest of a file, after a quote that is not closed. The whole of it is in the table. A character is four bytes at most, so a record shown is 32 KiB at most, and the thousand that may be asked for bring 32 MiB to the process of the command.
- **The order is whole, but for one case.** The latest first, by when the run set them apart, which is one moment for the records of a batch; then by their run, their file, their type, the text shown and how many characters it has. A quarantine does not keep where in its file a record was, so two records of one run, file and type whose first 8192 characters are the same, with as many in all, come in either order.
- **The quarantine of Silver is another** (`--layer silver`): the rows of Bronze that a run into Silver could not take, at `_quarantine/silver/<source id>`. A record is the row of Bronze as a line of JSON, with what the engine said of it (`_run_id`, `_batch_seq`), and with the version of Bronze that brought it (`bronze_version`). Why it was set apart is `failed_cast`, with each column that failed and the type that it was to be given and no value, or `missing_key`, with the columns of the key that have nothing. It holds what Bronze holds, with no mask: who may read it is who may read Bronze.
- **It does not page.** The records are the first of their order, and less is asked for by a run, a batch, a file or a type. Whoever needs every record reads the table of Delta, at `_quarantine/bronze/<source id>` under the lake, leaving out the runs of the batches that were given up ([the reference](../configuration/reference.md#records-that-are-rejected) has the query).

| Code | Meaning |
|---|---|
| 0 | What was asked was shown, were it nothing: a source with no quarantine never had a record set apart |
| 3 | A database did not answer |
| 4 | The configuration is not valid, or the source has no such run or batch |

### When a source is stuck: `abandon-batch`

A batch is planned before anything is read, and every run replays its plan until it is committed. A plan that cannot be run, because the directory or the table it names is no longer the source's, stops the source. An operator gives it up:

```bash
sbt "cli/run abandon-batch --profile conf/app/local.yaml --sources conf/sources --source sales.returns --batch 3 --reason 'the landing directory was moved'"
```

It is a run of its own under the lease of the source, and records who asked (the user of the process) and why. It is also the way on for a run refused because its configuration is not the one that its planned batch was planned under, where the rows of that batch are not written ([ADR-0030](../adr/0030-a-batch-is-finished-under-the-configuration-it-was-planned-under.md)). It gives the batch up only when the table it was planned for is known not to have it: a batch whose rows are written is committed by the next run, where its commit is of this control plane ([below](#a-batch-that-its-table-has-from-another-control-plane)), and a table that cannot be read is asked again later (3). The next run plans anew from the state of the source. It mends a plan, not data: a file whose records cannot be read is planned again, and fails the same way ([ADR-0021](../adr/0021-operator-actions-and-backfills.md)).

For a batch of Silver (`--layer silver`), what the staging of the source holds is deleted first, and the batch is given up after ([ADR-0029](../adr/0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md) §7): the rows of a batch that is given up do not stay in the lake until a run of the source comes. An action that stops between the two leaves the batch planned with nothing staged. The next run into Silver is then refused (4) with `the rows that … staged at … cannot be used`, and says to give the batch up, again if it was given up before: ask `abandon-batch` again, and it gives it up. An action that fails after it deleted, by its lease lost or for any other reason, says what it deleted, and that the batch was not given up; or, where it cannot learn whether the transaction that gives it up was committed, that it deleted before it.

| Code | Meaning |
|---|---|
| 0 | The batch was given up |
| 2 | A run holds the lease of the source: nothing was changed |
| 3 | A database did not answer, the table could not be read, or the action lost its lease |
| 4 | Refused, with nothing changed: no batch is planned, another is, or its table has it |
| 64 | The command line is not one: `--reason` and `--batch` are required |
| 70 | A mistake of the application, which nothing classified: the log has it whole. Alert |

### A batch that its table has, from another control plane

Delta skips a write under a number that a table has, and a run that finds its batch written commits it in the control plane with nothing read: a batch that a run before it wrote and did not finish. Since E12 it does so only where the commit that has the batch is its own control plane's ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §8): the commit says its run, which the control plane must have, as the run that planned the batch or one of its sequence that took the lease after it; and, in the table of the rows, the state of the sequence with the identity of this control plane, as the plan of the batch gives it. Any other commit is the batch of another control plane under the same number: one made anew over the lake, or a copy of this one that was restored while the original went on. The run ends in 4, with the batch planned and nothing written after it was found:

```text
error: The run <run> of sales.returns failed (permanent): the table at file:/…/bronze/sales/returns has sales.returns/bronze#7 already, and it is of the run <other>, which this control plane does not have. The run does not take the batch for its own: nothing was committed for it in the control plane, nothing was written after it was found, and the batch stays planned. A table has the batch of another where two control planes write one lake, which is not supported: …
```

Two control planes over one lake are not supported, and this refusal is what keeps one from committing the rows of the other as its own. Stop the one that is not to go on. Where the batch is in the quarantine of the source alone, and what the quarantine has under that number is not to be this batch's, give the batch up (`abandon-batch`), and the next run plans it under another number. Where it is in the table of the rows, the way on is `recover-state`, by which an operator takes the table over for this control plane with a reason ([below](#a-control-plane-that-does-not-have-what-its-tables-have-recover-state)).

The same refusal meets a batch left planned whose commit the log of its table no longer keeps, unless a state saved in the table names it: nothing says whose that commit is.

**In Silver it is the same**, for the table of Silver of a source and for its quarantine of Silver. And for one table more: a large batch of Silver keeps its rows in a staging while it is written, and a run that finds its batch staged by another run finishes it with those rows, with nothing read of Bronze. It does so only where the commit that staged them is of a run of its sequence that its control plane has. For a staging there is nothing to take over: the refusal says `That table is where a batch keeps its rows while it is written`, and the way on is to give the batch up (`abandon-batch --layer silver`), which has what is staged deleted before the next batch is planned, and to run the source again.

### A table that is not as its control plane left it

Before it plans a batch, or finishes one that was left planned, a run asks the table of its sequence for the last batch that it has of it, and for the state that is saved there, and holds both to what its control plane has ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §7). A `reprocess`, a `reconcile-deletes` and a backfill that is not complete do the same. Where they do not agree, nothing is planned, read or written, and the run ends in 4 with the command that goes on:

| What the run finds | What it means | The way on, which the message has |
|---|---|---|
| The table is not there, has no batch of the source, or has an earlier one than the control plane wrote there | The table was lost, replaced, put back from a copy, or is another one after its target was changed | `reset-state` (with `--layer silver` for Silver), after `abandon-batch` where a batch was left planned. In Bronze what the table lost is not read again by it: choose the watermark, or give the source a table of its own. In Silver the run after it makes the rows again from all that Bronze has. A backfill is read again under another id |
| The table has a batch after those of the control plane | Another control plane wrote it, or this one was restored from a copy earlier than the table | `recover-state`, which takes the state of the sequence from the table ([below](#a-control-plane-that-does-not-have-what-its-tables-have-recover-state)); or the control plane that wrote the table, or tables of its own for the source |
| The table has a state saved under its last batch that is not the one of the control plane | A `reset-state` did not end | The same `reset-state` asked again as it was |
| That state is of another control plane, or of a run that this one does not have | The table was taken over | `recover-state`, as above |
| What is saved there cannot be read | It is of a batch that the table does not have, or of another version of the engine | `reset-state` for the first, which says the state again as the table is; the version that wrote it for the second |
| The table does not have the feature `domainMetadata`, or forgets its transactions | It was made by a version before this one, or by something else; or a property of it was set | A table that this version makes; or the property unset, which the message names |

```text
error: The run <run> of sales.orders failed (permanent): the table at file:///…/bronze/sales/orders has the batches of sales.orders/bronze up to #3, and the control plane of this run has #5 as the last batch of the sequence that was written there. What the control plane wrote there is gone: the table was lost, replaced, or put back from a copy that is earlier than its last batch. A run that went on would write the batches that follow to a table that does not have the ones before, under a state that says that it has. Nothing was planned, read or written, and a batch that a run left planned is as it was. To go on from the table as it is, an operator resets the state of the source (reset-state --source sales.orders --reason <text>, with --keep-watermark, --watermark or --forget-watermark), each with the --profile and the --sources of this command: the reset records what the table has, and later runs are held to that (ADR-0037 §7). What the table lost is not read again by it: a source is read from its start into a table of its own
```

In 1.0.0 a run made a table that was gone again, and went on in a table put back from a copy, with the state of after: the rows between were in no table, and no run said so.

**A `RESTORE` of a table of the engine is refused by the LogStore**, whoever asks for it (§11): it would take back the rows of the table and neither its batches nor its saved states. The refusal names what does it: a `reset-state` with the watermark set back, or `reprocess`; or `maintain-table reset` of the table and a `reset-state` of each of its sources.

### When a source's schema policy stops it

A batch whose rows its table does not take under the schema policy of its source (`schema`, [ADR-0025](../adr/0025-the-schema-policy-of-a-source.md)) is refused before anything of it is written. The run ends in 4, the batch stays planned, and every run after it is refused the same way until something changes. The error says each reason, with the column (or the field within one, by its path), the file or the table that has it, and the setting that refuses it, and then the ways on:

```text
error: The run <run> of sales.returns failed (permanent): the table at file:/…/bronze/sales/returns does not take the rows of sales.returns/bronze#4 under the schema policy of sales.returns, and nothing was written: the column note (STRING) of the file sales_returns/b.csv is not in the table, and the policy of the source takes no new column (schema.on_new_column: fail). The batch stays planned, and is written once the policy of the source takes it (schema), a rename gives a column another name (schema.renames), or, for a source of files, the file is taken out of its landing zone, which gives the batch up
```

There are three ways on, and nothing to give up by hand:

- **The policy takes it.** Change `schema` in the configuration of the source: `on_new_column: add` or `rescue`, `on_missing_column: "null"`, `on_type_change: widen` ([the reference](../configuration/reference.md)). The policy is the run's, and not the plan's: the next run writes the batch that waited, under the policy it reads then, and its line says what it changed of the table.
- **A rename.** A column that the source renamed, or one under a name that Bronze cannot have, is given its column of Bronze by `schema.renames`, from its name in the source to its name in Bronze. The next run writes the batch that waited.
- **The file out of the landing zone**, for a source of files. A file that is removed, or written again, makes the planned batch one whose files changed: the next run gives it up ([ADR-0018](../adr/0018-a-run-gives-up-a-batch-whose-source-changed.md)) and plans the files as they are, a file written again as a new one.

**The columns of the engine are not asked of the policy.** The file of a row, with its size and its time, and `_rescued_data` of a read of text are given by the read and are the engine's: a table that does not have them, as one that a table of a database filled before a source of files came to write it, gains them in the commit of the first rows that bring them, under `on_new_column: fail` too, and the line of that run says `_source_file, _source_file_size, _source_file_modified_at, _rescued_data added`.

**Very many columns at once.** The commit of a batch says what its rows change of the schema of their table and the state of its sequence in one line, and only so much of it is read back. A batch that adds, widens or lacks more columns than fit there, about 1,500 of short names or some hundreds of long ones, is written as any other: its commit says how many columns of each kind and that the list is trimmed (`"schema": {"trimmed": true, "counts": {"added": 1600, …}}`), with the state of its sequence whole, and the line of the run says the same counts, `(how many columns and fields within columns, and not which: the list of them is longer than a commit says whole, and its commit says the same)`. Which columns they are is the difference between the schema of the table at that version and at the one before. In Silver it is the same, for a range that brings very many columns at once and for a source of a shared table that lacks those of the others. What a wide table costs a merge is in [the limits](../architecture/known-limitations.md#silver).


**A widening that the table does not take.** Under `widen`, the first widening of a table turns type widening on, in a commit of its own (`delta.enableTypeWidening`), and from then on every reader and writer of the table must support the feature. Where an operator set the property to `false`, the table is not widened and the engine does not set it on again: the run ends in 4, saying that the table `has type widening set off (delta.enableTypeWidening is not true), as an operator sets it`. Either set it on again, in a Spark session with Delta while no run of the source is going on, and the next run widens the column:

```sql
ALTER TABLE delta.`/…/lake/bronze/sales/returns` SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
```

or give the column of the source a column of Bronze of its own with a rename. Taking the feature off a table (`ALTER TABLE … DROP FEATURE typeWidening`) rewrites the files of the columns that were widened and takes the property away: the table is then as one that never widened, and the next widening turns the feature on again, unless the property is set to `false` or the policy says `fail`.

### When the dialect or the encoding of a source of CSV was wrong

A source whose `connector.csv` was wrong has values under the wrong columns, records in the quarantine that were right, or a batch stopped by more of them than it allows (5). Correct the configuration; the next plan reads its files as it says. What was planned or ingested before is read as it was, and is mended so ([ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md) §3):

- **a batch that is planned** is read as it was planned, by every run, which says so with a warning that names both dialects: give it up (`abandon-batch`), and the next run plans the same files, read as the source says now. The run that warns of it commits it, unless it fails, and then it is a batch that was committed: the warning says what to do in both cases;
- **a batch that was committed** is read again with `reprocess`, which reads its files as the source says when it is asked for. Bronze keeps both copies, each with its run.

### When a source's configuration changed: `reset-state`

A run compares the configuration it is given with the one that the state of its source was last moved with, and refuses a change that what Bronze has cannot follow: another lake, another Bronze table, another watermark column, or another table to read from. When the change is meant, an operator resets the state of the source, and says what happens to its watermark:

```bash
sbt "cli/run reset-state --profile conf/app/local.yaml --sources conf/sources --source sales.orders --reason 'updated_at was renamed modified_at' --keep-watermark"
```

| Option | The watermark | For |
|---|---|---|
| `--watermark <moment>` | Set to the moment, written as `load.watermark.start` is. The next batch counts from it. Not before `start`: those rows are a backfill's | Reading part of the history again, or skipping it |
| `--forget-watermark` | None. The next run plans as a first run does, from `start` or the whole table | Reading everything again |
| `--keep-watermark` | As it was. Only what later runs are compared with is reset | A table that was moved, a column that was renamed, a source of files |

**A reset answers for the table of the source as it is** (since E12; [ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §7, §9). Under its lease it reads the last batch of the source that the table has, records it, and says the state that it sets in the table, in a commit with no rows, before it records it in the control plane: the runs after it are held to both. It is refused where that batch is not one that this control plane committed, or where the table has a state that another control plane saved, since a reset is not how a table is taken over. A reset that fails after the table has its state says so in place of `Nothing was changed`, every run of the source is refused until the control plane has it too, and the reset asked again as it was ends it with no commit more.

The configuration of the reset is the one that later runs are compared with, and the change it let through is said with it. The numbers of the batches go on, since a table skips a number it has had, and the files that were taken stay taken. A reset is a run of its own under the lease of the source, with who asked and why, and writes the state before and after to `control.state_change_log` ([ADR-0021](../adr/0021-operator-actions-and-backfills.md)).

`reset-state --layer silver` first deletes what the staging of the source holds of a batch that is no longer planned, so that a source that is reset and not run again keeps nothing there ([ADR-0029](../adr/0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md) §7). Where the staging has no table, as after a first write that was killed before its commit, it deletes only the files written longer ago than a lease, which a run that holds the lease now may be writing.

A watermark kept across a change has two risks, and the command warns of each one that applies:

- **Another Bronze table, or another lake.** The history of the source stays in the old table, and the new one receives only what is ingested from now on. Reading it into the new one is a reset to an earlier watermark, a backfill or a reprocess.
- **Another watermark column.** The watermark was a value of the old column, and is taken as a value of the new one. If the new column does not mean what the old one did, rows whose new column is at or before the watermark are skipped without a word. Keeping it is right for a column that was renamed at the source; for any other, use `--watermark` or `--forget-watermark`.

| Code | Meaning |
|---|---|
| 0 | The state was reset, with a warning on standard error for each risk of a kept watermark |
| 2 | A run holds the lease of the source: nothing was changed |
| 3 | A database did not answer, or the action lost its lease. The message says whether the table has the state of the reset already: ask again as it was |
| 4 | Refused, with nothing changed: a batch is planned (it is the next run's, or `abandon-batch`'s), the source has no state, or it keeps no watermark of the kind asked for, or the moment cannot be one; or the table has a batch that this control plane did not commit, a state that another saved, or no way to keep one |
| 64 | The command line is not one: `--reason` and exactly one of the three options are required |
| 70 | A mistake of the application, which nothing classified: the log has it whole. Alert |

### Reading files again: `reprocess`

A file that was taken is not read again by a run. When it has to be, because the parser was fixed, or the Bronze table was moved by a reset and is to have the history, an operator reprocesses the batch that took it:

```bash
sbt "cli/run reprocess --profile conf/app/local.yaml --sources conf/sources --source sales.returns --batch 3 --reason 'the parser of dates was fixed'"
```

It is a run of its own under the lease of the source, with who asked and why, that plans the next batch of the source with the files of batch 3, as they were then (names, sizes and times), and ingests it into the table that the configuration names now. The batch says which batch it reads again, and takes no file: the files stay taken by the batch that took them. Bronze keeps both copies, each with its run. From its plan on it is a batch like any other: one that a run left halfway is finished by the next run, and one whose file changed since, or is gone, is given up. It is for sources of files: a window of a table is read again by a backfill ([ADR-0021](../adr/0021-operator-actions-and-backfills.md)).

Its codes are those of `run`: 0 the batch was committed, 2 a run holds the lease, 3 a database did not answer, the lease was lost or a file changed since, 4 refused with nothing planned (a batch is planned, the batch named was not committed or read no files, or a configuration that Bronze cannot follow), 5 more records rejected than the source allows, 64 the command line is not one.

### A history, or a stretch read again: `backfill`

A source that is loaded by a watermark reads forward from `load.watermark.start`, a window after another. What is before `start`, or a stretch that has to be read again, is read by a backfill: a range of the same column, on a sequence of batches of its own, with a lease of its own. The regular runs of the source go on beside it, on the same table, and neither waits for the other nor moves its state ([ADR-0021](../adr/0021-operator-actions-and-backfills.md) §5).

```bash
sbt 'cli/run backfill --profile conf/app/local.yaml --sources conf/sources --source sales.orders --backfill march-again --from 2026-03-01T00:00:00Z --to 2026-03-15T00:00:00Z --chunk 7d --reason "two weeks of March read again, to show a backfill"'
```

```text
The run 01a2150c-67f0-… of sales.orders created the backfill march-again: it reads (2026-03-01T00:00:00Z, 2026-03-15T00:00:00Z] of updated_at, in chunks of 7d. The rows whose updated_at is 2026-03-01T00:00:00Z exactly are not read; those at 2026-03-15T00:00:00Z are.
warning: the regular sequence of sales.orders reads the rows whose updated_at is after 2026-01-01T00:00:00Z, its load.watermark.start: all of (2026-03-01T00:00:00Z, 2026-03-15T00:00:00Z] is read by both, and is in Bronze twice, each copy with its run, unless a reset of the state took the watermark of the source past it.
The run 01a2150c-67f0-… of sales.orders committed the chunk 1 of the backfill march-again: 43 rows read, 43 written, 0 rejected, into bronze/sales/orders at version 13.
The run 01a2150c-b98a-… of sales.orders committed the chunk 2 of the backfill march-again: 30 rows read, 30 written, 0 rejected, into bronze/sales/orders at version 14.
The backfill march-again of sales.orders is complete: it has read (2026-03-01T00:00:00Z, 2026-03-15T00:00:00Z].
The invocation of the backfill march-again of sales.orders made 2 runs and committed 2 chunks.
```

- **The range is `(from, to]`.** A row whose watermark is `from` exactly is not read, and one at `to` is. `to` is no later than the clock of the source less its `safety_margin`: a backfill does not read time in which a transaction may still commit rows. `load.watermark.start` does not bound it.
- **The id is the operator's**: lower-case letters, digits, `.`, `_` and `-`. The first invocation under an id creates the backfill, and each one after it, with the same arguments, resumes it where its last chunk ended; another range or another chunk under the same id is refused. So an orchestrator that runs the command again does not start another backfill, and one that is complete ends in 0 with nothing read.
- **It is read in chunks**, a run for each, as long as `--chunk` says or as `max_batch_range` of the source; a backfill with neither is refused. `--max-batches` and a signal stop it as they stop `run`, and the next invocation goes on.
- **What the regular runs read too is in Bronze twice**, each copy with its run, and is warned of, not refused: whether a copy is wanted is the operator's to say, and Silver keeps one row for each key. The next run into Silver writes, of what the backfill read, only what Silver did not have (from P12.0): a key that is not there, or values that are others and no older than its row.
- **A chunk that cannot be run is given up** with `abandon-batch --backfill <id> --batch <n>`, under the lease of the backfill: its next run reads the window of that chunk again.
- **A backfill is held to the configuration that it was created with**, as a source is to the one that it last ingested with. A reset of the state of the source does not change that: what is left of a backfill under another configuration is read as a backfill of its own, under another id.

Its codes are those of `run`, with 2 for the lease of the backfill, which no regular run ever holds: 0 chunks were committed, or the backfill is complete; 3 a database did not answer or the lease was lost; 4 refused, with nothing created or planned (a source that is not loaded by a watermark, no chunk, a `to` that has not settled, another range or chunk under the id, a configuration that the backfill cannot follow); 64 the command line is not one, an id out of its grammar or a `from` that is not before `to` among them.

### The statistics that a table keeps

A table of Delta writes in its log the least and greatest value of some of its columns for each of its files, and a query that filters by one of those columns skips the files whose values cannot match. Those two values are values of rows, as they are, and they stay in the log after the row is gone from the table. So the engine has each table of Bronze and of Silver say which columns it keeps them of (from P12.4; `delta.dataSkippingStatsColumns`): the columns of the engine, the keys and the watermark column of its sources, and the columns that a source names with [`columns.<name>.statistics: true`](../configuration/reference.md#a-source), and none that a source says is personal data or hides in Silver.

- **An existing lake changes with no command.** A table of before P12.4 says nothing, and keeps statistics of its first thirty-two columns. The next write of any of its sources tells it its columns, in a commit of its own before the rows (the log of the run says so, and the batch records it as `statistics`). The files written from then on have statistics of those columns alone; the files of before keep what they had until they are written again, which `compact` does.
- **A query that filters by a column with no statistics loses its file skipping.** It still reads the partitions that it asks for and no other, and it gives the same rows: it reads every file of them. Before upgrading, look at what the queries of the lake filter by, and name those columns under `columns.<name>.statistics`, where they are of no person: a date, an amount, a category. A column of a boolean, of bytes, of a list or of a map keeps none in Delta, whatever is said.
- **What a table says is only added to by a run, but for a column that comes to be of a person**: each source of a shared table adds its columns, and a column that an operator names by hand (`ALTER TABLE … SET TBLPROPERTIES`) stays. A column that the table says, and that its source comes to say `pii` of or to mask, is taken out of what the table says by the next batch of the source, in a commit of its own before the rows (from P12.8): a key that turns out to be a number of a person, or a column named by hand. The run says so at INFO. **The files that the table has keep the least and greatest values that they were written with**, in the log, until they are written again, which the commands [below](#a-column-that-was-said-to-be-of-a-person-late) do. Until then a column that was said late is in the log as it was. So the sources of a table are held to one another when the configuration is validated: none may ask for statistics of a column that another of them says is of a person or hides, by `statistics: true`, by its keys or by its watermark column, and `validate` says which field of which file does. The other exception is the rebuild of a table of Silver of one source that gives the table another schema or another partitioning: Delta refuses it while the table names a column that the rebuild takes away, gives a type that keeps no statistics, or partitions by, so the run takes that column out of what the table says first, in a commit of its own.
- **The watermark column is named as its table has it**, under the rename that takes it (`schema.renames`), as the keys and the columns of `columns` are. Until P12.8 it was named as the source has it, a name that no table has under a rename, and the table kept no statistics of it: the next write of the source adds it, in a commit of its own before the rows, with no command.
- **A column that a table takes later** (`on_new_column: add`) is named at the write after the one that brought it: Delta does not name a column that the table does not have yet.

#### A column that was said to be of a person late

The batch after the change takes the column out of what its table says, and writes its own files without the two values. The files of before are written again by these commands, once that batch has run in each layer (its run says so at INFO, and its batch records `statistics`):

1. **Bronze: `compact --source <id> --layer bronze`.** A compaction writes again, as one, the files of the source that it puts together, with what the table says by then: every file smaller than a gigabyte, where there are two or more, and there are once the batch after the change has written its own. Its line says how many files it took. A file of a gigabyte or more, and a file that is alone in what is compacted, are written again by no command: such a file is written again when the rows of a key in it are erased ([`erase`](#deleting-the-rows-of-a-person-erase)), and by nothing else.
2. **Silver: `reset-state --source <id> --layer silver --reason "<why>"`, and then `run --source <id> --layer silver`.** The run makes the rows of the source in Silver again from Bronze, every file of them, with what the table says by then ([`reset-state`](#when-a-sources-configuration-changed-reset-state)). A compaction of Silver is not enough: it leaves the partitions that have one file. In a table of several sources, each of them.
3. **`vacuum --source <id> --layer bronze`, and `--layer silver`, on their schedule.** The files of before are of no version of the table from then on, and their two values are in the commits of before: a vacuum deletes the files once the table has not had them for the time that it keeps a file, and the log lets those commits go after the time that the table keeps it for, as it does with what an erasure deleted ([`vacuum`](#deleting-what-a-table-has-no-longer-vacuum)).

No view says which files still keep the values of such a column: until the three are done, take it that the log has them. Which files of a table of Bronze no compaction wrote again is read from the directory of the table, by their time and their size: [the known limitations](../architecture/known-limitations.md#deletion) have the command.

### Compacting a table: `compact`

A table that is written often gathers small files: a batch writes one or more, and a run of a few rows writes a file of a few rows. `compact` puts the files of the table of a source together (from P11.8; [ADR-0031](../adr/0031-a-compaction-beside-ingestion.md), [ADR-0033](../adr/0033-how-a-compaction-takes-the-leases-of-its-writers.md)), beside the runs that write it, which go on. It changes no row: Delta writes the same rows again in fewer files, in a commit that says the run of the compaction. What deletes the files that it took away is `vacuum` ([below](#deleting-what-a-table-has-no-longer-vacuum)). When to run it is whoever schedules the sources': after a number of batches, or at night.

```bash
sbt "cli/run compact --profile conf/app/local.yaml --sources conf/sources --source sales.returns"
sbt "cli/run compact --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
sbt "cli/run compact --profile conf/app/local.yaml --sources conf/sources --source sales.returns --quarantine"
```

```text
The run 01a2… compacted the table bronze/sales/returns, at file:/…/lake/bronze/sales/returns: 3 files (… bytes) written again as 1 file (… bytes), at version 3.
```

- **What it compacts.** The table of the source in its layer, `--layer bronze` unless said: the partition of the source where the table is partitioned by `_source_id`, and else the table whole. With `--quarantine`, the quarantine of the source in that layer, whole, which every batch that sets a record apart appends a small file to. It compacts a source that is disabled too. A table with nothing to put together, or that is not there yet, ends well with no commit.
- **One compaction of a table at a time**, whichever of its sources asked: it runs under the lease of the compaction of the table, and a second is skipped, in 2. The runs of the sources hold other leases, and are not kept out by it.
- **Bronze and a quarantine are only appended to**, and no write of the engine fails their compaction: it pauses no source.
- **A table of Silver is merged into, and a `MERGE` and a compaction can fail each other.** The compaction is tried `compaction.attempts_without_lease` times with no lease (3), each made again at once where a run of a source takes a file away from it. If it loses every one, its last attempt takes the leases of the sources that write what it compacts: it marks each, and the runs of those sources are skipped, in 2, from the mark until it commits. So are `reconcile-deletes`, `reset-state --layer silver` and `abandon-batch --layer silver`. Each says that a compaction waits for the lease, or holds it, which run it is and of which table (the table from P12.2):

  ```text
  The run 01a2…7f of sales.orders was skipped: a compaction of silver/sales/orders, the run 01a2…3c, holds the lease of the source, until 2026-12-18T17:43:04.536324Z at the latest. Nothing was read or written.
  ```

  A run in flight is not touched, and the compaction takes its lease once it ends. It waits `compaction.lease_wait` for them at most (5 minutes), and has `compaction.lease_hold` to commit under them (15 minutes), or what `--lease-hold` gives that one compaction; past either it gives everything up and ends in 3, saying what it waited for or what mends it, with nothing compacted. One whose commit was made as its time ran out has compacted (from P12.2): it finds its commit in the log of the table, ends in 0, and warns for how long it held the leases and by how much that was past its time, which `--lease-hold` raises for a compaction that takes as long. `paused_sources` shows the pause while it lasts, and `runs` what was skipped for it afterwards.
- **What keeps that pause short is a table partitioned by its source**: its compaction is of one partition, and pauses one source for as long as that partition takes, and not every source of the table for as long as the table takes. A table of Silver of several sources, and a large one before any other, is better partitioned by `_source_id` ([reference](../configuration/reference.md#a-source), `targets.silver.partition_by`). A partition that does not fit under the bound is compacted once with a longer one, by `--lease-hold` for that compaction, and not by the profile, which would raise it for every table.
- **A signal** (`SIGTERM`, `SIGINT`) before it starts ends it in 128 + n, with no run. One that comes while its last attempt waits for the leases has it take its marks away and give the leases up, with nothing compacted, and end in 128 + n too; one that comes during its attempts with no lease lets them end, which pause no source, and it then marks none, and ends so. Its run is recorded as failed, of the class `transient`, with a message that says that it was asked to stop while it waited for the leases: **that is a stop that was asked for, and no failure to alert on**. A signal once it holds every lease lets it go on to its commit, as a batch in course is finished.
- **A compaction that loses a lease** ends in 3, with nothing compacted by that attempt, and says which lease, of its table or of a writer, and why, in what it prints and in its row (from P11.10): a lease that it held, which the run of the source took once it had run out, or a mark that ran out before it was renewed, which nobody holds for it. The run of the source goes on.
- **What there is to put together** (measured on the demo of the README, P11.10): each `MERGE` writes again the file of each partition of Silver that it changes, so a table of Silver whose batches change every partition stays near a file for each, and its compaction finds little; one that is only appended to gathers small files as Bronze does, and its compaction puts them together. `compactions` says what each compaction took away and added.
- **A compaction that dies** leaves its marks and its leases to run out, within the time to live of a lease, and says nothing of what it did. The next compaction of the table looks in its log for the commit of one that died, or failed, and records what it finds (`compactions`, above).
- **No run compacts a table after it writes to it**, whatever the table asks (`delta.autoOptimize.autoCompact`): Delta would compact it at almost every run, in the time of its batch. A run that writes such a table says so once for an invocation, on its error output, and names the command:

  ```text
  warning: the table at file:/…/lake/bronze/sales/returns asks to be compacted after each write to it (delta.autoOptimize.autoCompact), and the engine does not: no run compacts a table after it writes to it. Delta would compact the table at almost every run, in the time of its batch. What puts the files of a table together is the command compact, for a source that writes it and its layer (compact --source <id> --layer <layer>)
  ```

| Code | Meaning |
|---|---|
| 0 | The table was compacted, had nothing to put together, or is not there yet |
| 2 | Another compaction of the table holds its lease: nothing was done |
| 3 | A database did not answer, a conflict outlasted the attempts, the leases of the writers were not all taken within `compaction.lease_wait`, the compaction under them did not commit within its bound, or a lease was lost: nothing was compacted by that attempt. Run it again later, or as its message says |
| 4 | Something that running again does not mend; `--layer silver` for a source with no table of Silver |
| 64 | The command line is not one; also `--lease-hold` with `--layer bronze` or `--quarantine`, or outside 1s to 1d |
| 70 | A mistake of the application, which nothing classified. Alert |
| 128 + n | The signal n came before it started, or while it waited for the leases: nothing was compacted |

`CompactionSpec`, `CompactionUnderLeasesSpec`, `CompactionFoundSpec` and `CompactCommandSpec` test it; `CompactionFaultMatrixSpec` and `KilledCompactionSpec` kill it at each point.

### Deleting what a table has no longer: `vacuum`

A compaction writes the rows of a table again and leaves the files that it took away on disk, and so does each `MERGE` of Silver; a write that died leaves files that no commit names. `vacuum` deletes them (from P12.3; [ADR-0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md)): the files that the table of a source has not had for the time that it keeps them, those as old that no commit of it names, and the directories that they leave empty. It changes no row, and pauses no source. When to run it is whoever schedules the sources': after the compactions of a table, once a day or once a week.

```bash
sbt "cli/run vacuum --profile conf/app/local.yaml --sources conf/sources --source sales.returns"
sbt "cli/run vacuum --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
sbt "cli/run vacuum --profile conf/app/local.yaml --sources conf/sources --source sales.returns --quarantine"
sbt "cli/run vacuum --profile conf/app/local.yaml --sources conf/sources --source sales.returns --dry-run"
```

```text
The run 01a2… vacuumed bronze/sales/returns, at file:/…/lake/bronze/sales/returns: 3 files (… bytes) deleted, which the table had not had for 7d, which is what it keeps one for; its commits are the versions 4 and 5. Its log has a checkpoint of version 5 and the commits from version 0 on, and 6 temporary files of its commits were collected
```

- **Before anything else, it saves in the table the state of each sequence that writes it** (from E12; [below](#saving-the-state-of-a-sequence-in-its-table-save-state)): the commit of the last batch of a sequence says its state, and the checkpoint that the vacuum writes is when Delta lets the old commits go. It is one commit more, before the two of its `VACUUM`, where a state is to save, and it is made also when a run in flight keeps the vacuum from deleting. A vacuum that cannot save ends there, with nothing deleted and no checkpoint. **Vacuum each table within half the time that it keeps its log for**, or have `save-state --due` run every day.
- **One table for each invocation.** The table of the source in its layer, `--layer bronze` unless said, whole, whichever of its sources asks; with `--quarantine`, the quarantine of the source in that layer. It vacuums the table of a source that is disabled too. There is no option for every table: go through the sources. The staging of Silver is not vacuumed by it: the batch that fills it empties it.
- **By the time that the table keeps its files for, and by no other** (`delta.deletedFileRetentionDuration`, seven days unless the table says otherwise). No option of the command and no setting of the profile gives another, and Delta would not hear one. Whoever owns the table sets it ([above](#a-source-into-silver-run---layer-silver), with what a longer one costs). A table with nothing that old ends well, with its two commits all the same: a `VACUUM` of Delta makes one before it deletes and one after, always.
- **It looks at the log of its table too, once its `VACUUM` has ended** (from P12.4). A commit says the least and the greatest value of the columns of each file that it adds ([above](#the-statistics-that-a-table-keeps)), and stays in the log when the file is deleted; and the LogStore keeps a copy of each commit in a temporary file beside the log (`_delta_log/.tmp`). A `VACUUM` of Delta touches neither, so a vacuum of the engine does two things more, and says both in its message and in the row of its run (`vacuumed.log`):
  - **It writes a checkpoint of the table**, which is when Delta takes out of a log the commits that the table keeps no longer, and no other moment: by what the table says (`delta.logRetentionDuration`, thirty days unless the table says otherwise), which the engine sets for no table. Delta goes by whole days, and takes a commit out only up to a checkpoint that every commit before it is that old. A table that is to forget what it had sooner says so: ``ALTER TABLE delta.`<table>` SET TBLPROPERTIES ('delta.logRetentionDuration' = 'interval 7 days')``, which Delta refuses where it is less than the table keeps its files for (`delta.deletedFileRetentionDuration`). Seven days for both is what the guide recommends for a table with personal data. What it costs: no version of the table older than that is read, and Silver, where it is further behind Bronze than that, reads Bronze whole ([above](#a-source-into-silver-run---layer-silver)).
  - **It collects the temporary files that nothing needs**: that of a commit that is published, or that Delta took out of the log; and one that no commit is of, as a writer that died before it took its version leaves it, once it is older than the moment from which the table keeps its files, which is the moment that the vacuum looked for the runs in flight from. The file of a commit that is taken and not published stays, however old: it is the commit, and whoever reads the table next publishes it from that file.
  - No commit says either. A vacuum that dies there leaves the log as far as it got, and the next vacuum of the table looks at it again; one that did not delete all that it was to delete does not look at the log.
- **What Delta counts is files and directories, and it counts a directory that it cannot delete** (from P12.6; [ADR-0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md), As built P12.6). A directory that no file of the table is in, and whose files are not old enough to delete, is among what a `VACUUM` says that it is to delete (`files_to_delete`), and not among what it deleted (`files_deleted`): that of the change data of an [erasure](#deleting-the-rows-of-a-person-erase) in Bronze, `_change_data`, for the week after it, and that of a partition whose first file a run that died wrote. That is no failure. The vacuum looks at what is there, ends in 0, does its work on the log, and says so: *"1 directory that Delta counted among what it was to delete is still there: it holds files that the table has had for less than that"*. It says how many, and not which: `vacuum --dry-run` lists each, on its output. The files go with the first vacuum after the table has kept them long enough, and the directory with the one after that. A file that is old enough and still there is another matter: the vacuum ends in 3 and says how many there are.
- **One vacuum or one compaction of a table at a time**, whichever of its sources asked: both run under the lease of the compaction of the table, and the second is skipped, in 2, and says which of the two holds it. For a quarantine, an [expiry of its records](#deleting-what-a-quarantine-has-kept-long-enough-expire-quarantine) holds that lease too. The runs of the sources hold other leases: a vacuum keeps none of them out, and no command of an operator is skipped for it.

  ```text
  The run 01a2…7f of sales.returns was skipped: the run 01a2…3c, a compaction of the table, holds the lease of the compaction of bronze/sales/returns until 2026-12-22T10:43:04.536324Z, unless it is renewed. A vacuum and a compaction of a table run one at a time, and so do two vacuums of it, whichever of its sources asked for them. Nothing was deleted.
  ```
- **It deletes nothing while a write of the table may have a file older than the table keeps.** The file of a write that has not committed is named by no commit, and a `VACUUM` deletes it once it is that old: a run that takes longer than its table keeps a file for would commit a file that is gone. So a vacuum first asks the control plane for the runs in flight that write its table, in its layer: those of the sources that the configuration gives the table to, and any run with a batch planned for the table, whatever the configuration says of its source now. While one of them started before the moment from which the table keeps its files, and `vacuum.guard_margin` after it (five minutes, [reference](../configuration/reference.md#the-profile)), the vacuum deletes nothing, ends in 3 and names it. With seven days that is a run that has been in flight for a week.

  ```text
  error: the run 01a2…9d deleted nothing in bronze/sales/returns, at file:/…/lake/bronze/sales/returns: the run 01a2…4b of sales.returns (regular) writes the table, and started at 2026-12-22T09:12:44.103Z, which is not after the moment from which the table keeps its files, 2026-12-22T09:20:07.512Z (it keeps them for 1h), by more than vacuum.guard_margin, 5m. A file of its write that no commit names yet may be older than the table keeps one for, and a VACUUM would delete it. Its lease, of sales.returns/bronze, ran out, and no run has taken it over: it may have died. It is ended by a run of its sequence (run --source sales.returns), which takes the lease over, ends it and finishes its batch 12, or by giving that batch up (abandon-batch --source sales.returns --batch 12 --reason <text>). Where sales.returns is disabled (enabled: false), it is enabled first: a run of it does nothing while it is. A vacuum that is asked for once that run has ended deletes what there is to delete
  ```

  - **A run that holds its lease** is at work: run the vacuum again once it has ended.
  - **A run whose lease ran out counts too, for as long as it is running**: nothing took its lease, so if its process was only stopped it commits when it comes back. If it died, it keeps every vacuum of the table back until it is ended, and **the message says how**: run its source again, with the command that it gives (`run`, `run --layer silver`, or `backfill` with the id of its backfill), which takes the lease over and finishes its batch; or give its batch up, with the `abandon-batch` that it gives ([below](#when-a-source-is-stuck-abandon-batch)). For a source that the configuration no longer has, put it back first: its commands need it.
  - **And so does a run that another ended, while the coordination store has it in turn** (from P12.8): the run that takes a lease over ends the one before it and announces its own epoch after, and one that ends between the two (its configuration refused, the store down, a kill) leaves the first able to commit what it wrote, though no run is in flight. The vacuum reads who is in turn from the coordination store before it looks, deletes nothing while such a run started before the table keeps its files from, and says what puts it out of turn: its source run again, which announces a later epoch, or its batch given up, each with its command.
  - **A table that keeps its files for less than `vacuum.guard_margin` is vacuumed by no run**, in 4: a run that starts after the vacuum looked is safe from it by that time alone. Lower the margin with the retention, and no lower than the clocks of the control plane, of the machine that vacuums and of the storage may differ by.
  - A `VACUUM` that would start more than half the margin after the vacuum looked is not started, and the vacuum looks again within its budget. What that leaves is a process that is stopped inside Delta itself for longer than half the margin, on a table that keeps its files for little more than the margin ([open items](../architecture/00-architecture-discovery.md#open-items-and-accepted-exceptions)).
- **`--dry-run` says what a vacuum would delete now, and deletes nothing.** It is no run: it takes no lease, records nothing in the control plane and makes no commit, so it may be asked beside a compaction or a vacuum. Each path goes to the standard output, on a line of its own, and nowhere else: **a path of a partitioned table says the values of its partition columns, which are of its source**, and the log has how many there were and none of them. What it says of them goes to the error output: how many, and a warning where a run in flight would keep a vacuum from deleting them, or where the table keeps its files for less than the margin. Under sbt, run it with `-error` to have the paths alone in a file, as for `quarantine --records` ([above](#what-a-source-had-set-apart-quarantine)).
- **A signal** (`SIGTERM`, `SIGINT`) before it starts ends it in 128 + n, with no run. One that comes after lets it go on to its end: a `VACUUM` stopped halfway has deleted some of its files and says less of it. A second ends the process.
- **A vacuum that loses its lease** deletes nothing if it had not started its `VACUUM`: the commit that says what it is about to delete is refused, for its epoch. One that loses it between its two commits has its jobs stopped, and ends in 3.
- **A vacuum that dies** says nothing of what it did, and whatever it deleted was to be deleted. The next vacuum of the table looks in its log for the commits of one that died, or failed, records what it finds, and deletes what is left (`vacuums`, [above](#lineage-and-observability-the-views)).
- **What the storage does not let it delete** is said by two counts and nothing else: the vacuum ends in 3 and says how many files are still there. Look at whether the process that vacuums may delete in every directory of the table.
- **No message of a vacuum names a path under its table** (from P12.8): the name of a directory of a partitioned table has in it the values that the table is partitioned by, which are values of the source, and no message that is kept has one (the log from INFO up, the row of the run, what the command prints of a run). The message says how many, and gives the command that lists them, `vacuum --source <id> --layer <layer> --dry-run`, which prints each path on its output and keeps none. The log has them at DEBUG.
- **Silver, which reads Bronze by versions, loses nothing to it.** A vacuum of Bronze deletes no file of the table as it is, and what a compaction took away only once Delta refuses to read that version anyway; a batch of Silver that meets a file that is gone is given up, and the next reads Bronze whole ([below](#a-file-of-bronze-that-is-gone)). A reader of your own that has been reading one version of a table for longer than the table keeps a file for fails on a file that is gone.

| Code | Meaning |
|---|---|
| 0 | The table was vacuumed, had nothing to delete, or is not there yet. `--dry-run`: what it would delete was said |
| 2 | A compaction or another vacuum of the table holds its lease, or an expiry of the records of a quarantine: nothing was done |
| 3 | A database did not answer, the lease was lost, a run in flight that writes the table kept it from deleting, or the storage did not let it delete all. Run it again later, or as its message says |
| 4 | Something that running again does not mend: a table that keeps its files for less than `vacuum.guard_margin`; `--layer silver` for a source with no table of Silver |
| 64 | The command line is not one |
| 70 | A mistake of the application, which nothing classified. Alert |
| 128 + n | The signal n came before it started: nothing was deleted |

`VacuumSpec`, `VacuumGuardSpec`, `VacuumCommandSpec` and `VacuumViewsSpec` test it, `VacuumBesideRunsSpec` and `VacuumBesideAProcessSpec` beside the runs of its table, and `VacuumFaultMatrixSpec`, `KilledVacuumSpec` and `VacuumControlPlaneFaultSpec` kill it at each point and cut it off from its control plane; `DeltaVacuumContractSpec` pins what Delta does.

### Saving the state of a sequence in its table: `save-state`

The state of a sequence, how far its source was read, is in the commit of its last batch ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md)), and a table lets its commits go from its log once they are older than it keeps its log for (`delta.logRetentionDuration`, thirty days unless the table says otherwise), at the next checkpoint. A sequence that takes batches all the time always has a commit that says its state. One that stops, or that runs and finds nothing new, has its last commit grow old: **before that commit leaves the log, its state is saved in the table itself**, in a commit that changes nothing else of it, where it lasts as long as the table does. With the state in the table, a control plane that is lost can be made again from the tables ([`recover-state`](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md)).

What saves it, each by the same code:

- **A vacuum of the table**, before it does anything else, for every sequence that writes the table, and also when a run in flight keeps it from deleting; and **an erasure**, before the checkpoint that it writes of each table. If one cannot save, it ends there and writes no checkpoint.
- **`save-state`**, which does that and nothing else: it deletes nothing and writes no checkpoint.

```bash
sbt "cli/run save-state --profile conf/app/local.yaml --sources conf/sources --source sales.returns"
sbt "cli/run save-state --profile conf/app/local.yaml --sources conf/sources --due"
```

```text
The run 01a2… looked at the table at file:/…/lake/bronze/sales/returns. The state of sales.returns/bronze under its batch #7 was saved in the table, at its version 12, from the commit of that batch.
```

- **`--source <id>`, by hand: every sequence of one source**, its Bronze, its Silver and its backfills. Run it **before a source is stopped or disabled for longer than its tables keep their logs**. It saves the state of a source that is disabled.
- **`--due`, every day: every sequence of the control plane that is due**, of whichever source: one that no run has looked at since its last batch, and whose last batch was committed longer ago than **half** the time that its table keeps its log for, or to a table that no run has looked at yet. **Start it once a day from whatever starts the runs, beside the vacuum of each table.** The list is read from the control plane, with no table opened and no session of Spark: a day with nothing due ends in 0 at once.

  ```text
  No sequence of the control plane is due: none has a last batch that no run has looked at, and that was committed longer ago than half the time that its table keeps its log for, or to a table that no run has looked at yet. No table was opened.
  ```

- **A table that no run has looked at is due at once.** Nothing in the control plane says for how long such a table keeps its log, and the thirty days of Delta are no bound for a table that says seven: by half of thirty its commit is out of the log. So the first `--due` after a table has its first batch looks at it, saves the state of its sequence, and writes down what the table keeps its log for; from then on its sequences are due by half of that. The first `--due` of a lake that is there already looks at every table once.
- **`--due` saves each sequence in the table that its last batch was committed to, as the control plane has it**: the commit of that batch is what says the state, and it is there whatever the configuration says of the source now. **A source that the configuration no longer has is saved as any other**, and so is one that was pointed at another table and has written nothing there yet: its run is recorded with the configuration that its last batch was committed with, and the command says that the source is not in the configuration. **Where that table is no longer there**, of a source that was retired with its table, the run writes it down once and says it, with 0: the view has the sequence as `no table`, and it is not due again until its next batch.

  ```text
  There is no source sales.returns in conf/sources: what is due of it is saved in the table that its last batch was committed to, as the control plane has it.
  ```

- **A run of its own for each sequence, under the lease of the sequence** (`save`), so that the state that it saves is the last. **A sequence whose lease a run holds is skipped, and said, and the others are saved all the same**: the batch that the run commits says its state anew.
- **A state is saved from the commit of its batch, and from nowhere else.** Asked again, it finds the state saved and writes nothing. What it says where the commit is out of the log already:

  | What it says | What it means | What to do |
  |---|---|---|
  | `was NOT saved: … the state of the sequence is only in the control plane` | The control plane has that batch as the last of the sequence, and the table has no state of it. Nothing is lost while the control plane is there | Nothing: the sequence goes on, and its next batch says its state in its commit. The command ends in 0. Until then, the control plane is the only place that has it: this is what a daily `--due` and a vacuum within half the time that the table keeps its log for prevent |
  | `was NOT saved, and is lost` | The commit is out of the log and this control plane does not have that batch as the last of the sequence either: the table lost batches or was put back from a copy, or it is of another control plane | The run of the sequence says what it finds before it plans, with the command for it ([above](#a-table-that-is-not-as-its-control-plane-left-it)). The command ends in 4 |
  | `was NOT saved: … is no state that this version of the engine reads` | What the table has saved, or the commit of the batch, was written by another version | The log of the run has what it found. The command ends in 4 |

- **For how long a table keeps its log is what the last run that looked at it found**: `--due` opens no table to ask. **After the time that a table keeps its log for is made shorter (`delta.logRetentionDuration`), run `save-state --source` for each source that writes it**: it looks at the table, and writes down what it keeps its log for now. Until a run looks, `--due` goes by the time before, and may come late. A run of a source that finds nothing new is not late for that: it has its table at hand, and goes by what the table says then.
- **A run that finds nothing new saves the state of its own sequence** once the commit of its last batch is older than half the time that its table keeps its log for, and makes no commit in the other runs. (A table that no run has looked at is not due at once for it, as it is for `--due`: the run reads what its table says.) **If it cannot save, the run ends well all the same**, with a warning in its log: it found nothing new, which is what it was started for. The state is as due as it was, `--due` and the view go on listing it, and the next run, a vacuum of the table or `save-state` saves it. It is tried once, and within a third of the time to live of the lease (`leases.ttl`; 40 s under the two minutes that a profile has unless it says otherwise): past that, what reads the table for it is stopped and no commit is begun, so that the run has time left to say its end. The run that completes a backfill saves the state of the backfill the same way, and is complete whether or not it could.
- **A signal** between two sources of `--due` lets the source in course finish, and starts no other.

| Code | Meaning |
|---|---|
| 0 | Every state was saved, or was saved already, or none was due, or the commit of one is out of the log and the control plane has its state |
| 2 | A run holds the lease of a sequence, which was skipped; the others were saved, and none failed |
| 3 | A database did not answer, a lease was lost, or other writers took every version that a commit of it asked for. Run it again |
| 4 | A state that no place has, or that this version does not read; under `--due`, a sequence whose source is not in the configuration; or a configuration that is not valid |
| 64 | The command line is not one |
| 70 | A mistake of the application, which nothing classified. Alert |

The code is that of the sequence that ended worst. `SaveStateCommandSpec` tests the command, and `StatesSavedByAVacuumSpec` and `StatesSavedByAnErasureSpec` what is saved, from where, and what is said where it cannot be.

### A control plane that does not have what its tables have: `recover-state`

A control plane that was lost and made anew, or restored from a copy that is earlier than its tables, does not have the batches that the tables have, and every run is refused before it plans (4), with this command in its message. The state of each sequence is in its table ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §9), and `recover-state` takes it from there.

**After a control plane was lost, in this order**, with every run stopped:

```bash
lakehouse-ingestion migrate --profile <file> --password <reference>
lakehouse-ingestion maintain-table align-epochs --all --profile <file> --password <reference> --reason <text>
lakehouse-ingestion recover-state --all --dry-run --profile <file> --sources <dir>
lakehouse-ingestion recover-state --all --reason <text> --profile <file> --sources <dir>
```

`align-epochs` comes first: a run, or a recovery, whose lease is at an epoch below the one that the coordination store has is refused by the store, and the message of that refusal says the epoch and not this order. Then each source is run as before.

**The dry run is what to decide by.** It takes no lease, records no run and writes nothing, and says of each sequence of each source of the configuration, in Bronze, in Silver and of each backfill that the control plane or a table has:

- that it is **well**, where a run would go on as it is: nothing is done to it;
- what would be **recovered**, and from where: the commit of the last batch, or the state that the table has saved;
- that its state is **lost**, where the commit of its last batch is out of the log of its table and nothing saved it: the ways on are in the line;
- the **backfills that are not complete**, each with its range, its chunk, how far it read and the command that recovers it;
- for a source of files, how many files that the rows of its table name would be recorded as taken, and **which files of the landing zone would be read again**: those that left no row in the table.

It ends by saying that it is a picture of a moment, which a run of a sequence or an action on it may change, and with the count of each.

**`recover-state --source <id>`** does one sequence: that of the source in Bronze, with `--layer silver` that in Silver, and with `--backfill <id>` that of a backfill. It is a run of its own under the lease of the sequence, with `--reason`, and a sequence whose lease a run holds is skipped (2). **`--all`** does every one, each on its own: one that is lost, refused or held does not stop the others, and the code is that of the one that ended worst. Asked again, it does nothing where nothing is left to do.

**Where the state is lost** the command ends in 4 with nothing written, and an operator gives the state, with the option that the message names:

| | |
|---|---|
| Bronze | `--watermark <time>`: the source is read from there, and rows may be read twice. `--forget-watermark`: it is read from its `start`. `--keep-watermark`: only where the control plane has a state to keep |
| Silver | `--rebuild`: Bronze is whole, and the next run into Silver makes the rows of the source again from all that it has |
| A backfill | None: its range is read again as a backfill of its own, under another id |

A state is given only where nothing says one: with a state in the table, the option is refused.

**What it leaves**: the state of the sequence, said to the table as this control plane's and then written in the control plane; the next batch numbered after every number that a table of the sequence has; and, for a source of files, the files that the rows of its table name recorded as taken. The configuration that the command is given is the one that later runs are compared with. `observability.runs` has the run, of kind `recover`, and `control.state_recovery` what it did.

**What is not recovered**, each in [the limits](../architecture/known-limitations.md#coordination-and-recovery): the runs, the batches and the audit trail of before, which are gone with the control plane that had them, so that a `reprocess` of a batch of before is not possible; a file that left no row in its table, which is read again; and a backfill that was created and had committed no chunk.

**How long it takes** (measured on one machine, with a local disk; [ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md), As built): `--all` and its dry run take a second to a second and a half for each sequence, about two and a half minutes for a hundred, whether or not there is something to recover. One sequence of a source of files takes longer by the files that the rows of its table name: a second and a half with a thousand, and six to eleven seconds with a hundred thousand, which the recovery records in one transaction.

`RecoverStateSpec`, `SilverRecoverStateSpec` and `RecoverStateCommandSpec` test it, the last by dropping the schemas of the control plane and following the order above; `KilledStateCommandsSpec` kills the command between the table and the control plane, and asks it again.

### Deleting what a quarantine has kept long enough: `expire-quarantine`

A record in a quarantine is a record as it was received, and it may be of a person. Nothing reads it again: it is there for whoever looks into why it was rejected, and a week after there is seldom anyone. `expire-quarantine` deletes from the quarantine of a source the records that it rejected longer ago than the source keeps one (from P12.4; [ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) §7; [`quarantine.retention`](../configuration/reference.md#a-source), a week unless the source says another).

```bash
sbt "cli/run expire-quarantine --profile conf/app/local.yaml --sources conf/sources --source sales.returns"
sbt "cli/run expire-quarantine --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
```

```text
The run 01a2… deleted 14 records from _quarantine/bronze/sales.returns, at file:/…/lake/_quarantine/bronze/sales.returns, in its version 9: those that were rejected before 2026-12-15T10:41:07.218Z, which is 7d ago, for how long its source keeps one (quarantine.retention). They are in the files that the table had until a vacuum of it (vacuum --quarantine) that comes 7d after this, which is for how long the table keeps a file.
```

- **Nothing expires by itself.** It is a command that whoever schedules the source runs beside it, as `vacuum` is run, and a quarantine that no expiry is run for keeps every record. One quarantine for each invocation: that of the source in its layer, `--layer bronze` unless said. It goes on for a source that is disabled, and reads no source.
- **A record is as old as the run that set it apart said** (`quarantined_at`, one moment for the records of a batch), and it is deleted when that is before the moment that the control plane says it is, less what the source keeps one for. The run records that moment, and deletes by it however many times it is tried. A source that says ten years, the most that it may say, keeps every record.
- **The record is still in the files that the table had**, and whoever reads an earlier version of the table reads it, **until a vacuum of the quarantine**: run `vacuum --quarantine` after it, and the files are deleted once the table has not had them for the time that it keeps one (seven days unless the table says otherwise; [above](#deleting-what-a-table-has-no-longer-vacuum)). So a record is gone from the storage, at the latest, after what its source keeps one for, what its table keeps a file for, and the two intervals that the commands are scheduled at: sixteen days with both at a week and both commands every day. The log of a quarantine says no value of a record: it keeps statistics of the columns that a record is asked for by, and not of the record.
- **It is a run of its own kind** (`expire`), under the lease of the compaction of the quarantine: **an expiry, a vacuum and a compaction of a quarantine run one at a time**, and the second is skipped, in 2, and says which holds it. The runs of the source hold other leases, and it keeps none of them out. A run of the source that sets records apart while it deletes is no harm: where the two meet, the expiry is tried again within the budget of the profile.
- **Its commit says its run**, and that it is of an expiry, and names no batch. In a quarantine that somebody has given deletion vectors, which the engine gives none, a second commit writes again the files of the records that it deleted, without them: a vector only hides a row, and the file would keep it.
- **An expiry that dies** says nothing of what it did, and whatever it deleted was to be deleted. The next expiry of the quarantine looks in its log for the commits of one that died, or failed, records what it finds, and deletes what is left.
- **A vacuum of the table of the source is not kept back by it**: it writes no file of that table.
- **A signal** (`SIGTERM`, `SIGINT`) before it starts ends it in 128 + n, with no run. One that comes after lets it go on to its end. A second ends the process.
- **What it would delete** is what [`quarantine`](#what-a-source-had-set-apart-quarantine) shows with records that old: it has no dry run.

| Code | Meaning |
|---|---|
| 0 | The records that the quarantine had kept long enough were deleted, it had none, or it is not there yet |
| 2 | A vacuum, a compaction or another expiry of the quarantine holds its lease: nothing was done |
| 3 | A database did not answer, the lease was lost, or a run of the source kept writing the quarantine under it for longer than the budget of the profile. Run it again later |
| 4 | Something that running again does not mend: `--layer silver` for a source with no table of Silver, or a configuration that is not valid |
| 64 | The command line is not one |
| 70 | A mistake of the application, which nothing classified. Alert |
| 128 + n | The signal n came before it started: nothing was deleted |

`ExpirationSpec` and `ExpireQuarantineCommandSpec` test it, the first with an expiry that dies at each of its points and inside its commit, and `KilledExpirySpec` kills the command there; `DeltaErasureContractSpec` pins what Delta does with a `DELETE`.

### Deleting the rows of a person: `erase`

A person asks to be forgotten, and the rows of that person are in the tables of every source that has them. `erase` deletes them from the tables of one source, by the keys of its rows (from P12.4; [ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)): from Silver, from Bronze, and from what Silver set apart. **It is told a person by the key of the source** (`keys`), and by nothing else: whoever asks finds the keys first, in Silver or in the system that the source reads.

```bash
# keys.csv: a first line that names the columns of the key, and a key a line.
#   customer_id
#   C-10482
sbt "cli/run erase --profile conf/app/local.yaml --sources conf/sources --source crm.customers --keys-file keys.csv --dry-run"
sbt "cli/run erase --profile conf/app/local.yaml --sources conf/sources --source crm.customers --keys-file keys.csv --reason 'request 2026-118'"
```

```text
An erasure of 1 key of crm.customers would delete now: 1 row from silver/crm/customers, 4 rows from bronze/crm/customers. It holds no lease, and is no run: an erasure deletes what the tables have when it comes, and nothing while a batch of the source is planned or its Silver is behind its Bronze. Nothing was deleted.
```

- **The keys are in a file, and never on the command line**, which a list of processes shows. Text of UTF-8: its first line names the columns of the key of the source, in whatever order, and each line after it is a key, its values apart by commas, as the source has them. A value with a comma or a quote is between double quotes, with a quote in it written twice. What is wrong with the file is said by the number of a line, and never by what the line has. The file is whoever asks's to keep or to delete: nothing of the engine copies it.
- **No key and no value of a row is said**: not on either output, not in the log at any level, not in the control plane, and not in the commits. What is said is how many keys, and how many rows of each table. **`--reason` is a reference, and never data of the person**: the number of the ticket or of the request that asked for the erasure (`request 2026-118`), and not a name, an address, a key, or anything that says who the person is. It is kept with the run for as long as the control plane is, in its row and in the views, where no erasure reaches it.
- **`--dry-run`** says how many rows of the keys each table has now, deletes nothing, holds no lease and is no run. It needs no `--reason`. It is refused, with 4, for what an erasure is refused for before it asks for a lease: a configuration that changed, a key that is not one of its column, and (from P12.8) another key of the masks than the one that Silver was written with, under which it would count no row of Silver and say so as if the person had none. What an erasure asks under its leases, a batch that is planned and a Silver that is behind, it does not ask.
- **A key is told in each table as the table has it.** In Bronze, as the value that the source gave. In Silver, as the configuration types it, and under its mask where the key is masked (`hmac`): the command needs the key of the masks, as a run into Silver does (`source scripts/dev-env.sh`), and is refused where the key is not the one that Silver was written with. A key that is no value of its column in Bronze is refused by its line in the file, and nothing is deleted.
- **A key is written exactly as its column has it, or it is refused** (from P12.8), by its line and with nothing deleted. Spark reads a text as a type more freely than a key may be read: in a column of `decimal(12,2)` it takes `12.345` for 12.35, and in a column of dates `2026` for the first day of that year, each of which is the key of another row. So a number has no more digits than its column keeps (`12.5` and `12.350` are the same key as `12.50`), a date is `yyyy-MM-dd` and no more, and a moment has its hour and its minutes at the least, with the fraction of its seconds and its offset if it has them (`2026-03-05 10:20:30+02:00`). The rule is that of the type of the column in Bronze, and of the type that Silver gives a column that Bronze has as text.
- **It is a run of an operator** (`erase`), recorded with who asked and why, and it goes on for a source that is disabled. It holds **every lease that writes its tables**: that of its source and that of the compaction of each of its tables from its start, all or none (a compaction, a vacuum or an expiry of one of them holds it: 2, and nothing is taken); and, before it deletes, those of the other sequences that write them, which it waits for as a compaction waits for its writers ([`compaction.lease_wait`](../configuration/reference.md#the-profile)): the runs of its source into Silver, its backfills that are open or that a run is in flight for, and the sources that share a table with it. A run of one of them meanwhile is skipped, in 2, and says that an erasure holds its lease. **No backfill is started while an erasure holds the lease of its source or waits for it**, a new one or one that is there: its run is skipped, in 2, takes no lease, and is to be run again once the erasure has ended. One that does not come to hold them all in time deletes nothing: 3. An erasure that stops having deleted from some of its tables says how many rows it had deleted from each, which stay deleted.
- **It deletes nothing while a row of the keys may still be on its way.** A batch of the source that is planned and not committed may have read it, and the run that finishes it would write it after the erasure: 3, with the command that finishes the batch and the one that gives it up. A Silver that is behind its Bronze has not every row that it is to have: 3, with the run to make first (`run --layer silver`). Either message says that a source which is disabled (`enabled: false`) is enabled first: an erasure goes on for one, and `run` does nothing for it. And a configuration that changed so that what was ingested cannot follow it would tell the keys by another column, type or mask: 4.
- **What it deletes is in no version of the table from its commit on**, and still in the files that the table had, **until a vacuum of each table**, which deletes them once the table has not had them for the time that it keeps a file ([above](#deleting-what-a-table-has-no-longer-vacuum)). The log of a table keeps the least and greatest values of its keys in each file for as long as it keeps its commits, and the same vacuum takes those out. The command says both moments for each table, and warns of a table that keeps either past a month. **Run `vacuum` of each layer after it**, on its schedule: `observability.deletions` says until when each table keeps what was deleted, and the vacuum by which it was gone ([the views](#lineage-and-observability-the-views)).
- **Before the checkpoint that it writes of each table, it saves there the state of each sequence that writes it** (from E12; [above](#saving-the-state-of-a-sequence-in-its-table-save-state)), as a vacuum does before its own: the checkpoint is when Delta lets the old commits go, and the commit of the last batch of a sequence is what says its state. It says the states that it saved after what it deleted. An erasure that cannot save ends in 3 with its rows deleted and no checkpoint of that table: ask again with the same keys, and the next one, which finds no row of them, saves and writes it.
- **The records that Bronze rejected** are text that was not read as a row, which no key tells. They go by their age, with [`expire-quarantine`](#deleting-what-a-quarantine-has-kept-long-enough-expire-quarantine): the command says for how long the source keeps one.
- **In this order: the source, its landing zone, and then `erase`.** Neither the source nor the files that it leaves in the landing zone are the engine's to change. A source that still has the rows of the person brings them back with its next load. A file of the landing zone that has them is taken by the next run, where no batch has taken it, and read again by a `reprocess` of the batch that took it. So the person is erased at the source first; then the files of the landing zone that have the person are deleted, or written again without the person (a file written again is another file, which the next run takes: its other rows are in Bronze twice, and once in Silver); and then comes `erase`, which deletes what the tables have when it comes.
- **One source for each invocation.** A person whose rows several sources have is erased from each, with the keys that each has. Where sources share a table, the erasure deletes the rows of its own source alone: the same key under another source is another row.
- **An erasure that dies** has deleted from some of its tables, and whatever it deleted was to be deleted. Ask again with the same keys: the next erasure records what it finds of the one that died in the log of each table, and deletes what is left.
- **A signal** (`SIGTERM`, `SIGINT`) before it starts, or while it waits for the leases of the other sequences, ends it in 128 + n with nothing deleted. One that comes after lets it go on to its end. A second ends the process.

| Code | Meaning |
|---|---|
| 0 | The rows of the keys were deleted, the tables had none, or `--dry-run` said how many they have |
| 2 | Another run holds the lease of the source, or a compaction, a vacuum, an expiry or another erasure that of one of its tables: nothing was deleted |
| 3 | A batch of the source is planned, its Silver is behind its Bronze, the leases of the other sequences were not held in time, a database did not answer, or the lease was lost. Do what the message says, and ask again with the same keys |
| 4 | Something that running again does not mend: a file of keys that is not one, a key that is no value of its column or is not written exactly as one, a configuration that changed so that what was ingested cannot follow it, or another key of the masks |
| 64 | The command line is not one |
| 70 | A mistake of the application, which nothing classified. Alert |
| 128 + n | The signal n came before it started, or while it waited for its leases: nothing was deleted |

**A table of Silver that is partitioned by a column of a person** is a lake of before P12.4: the configuration refuses a column that `columns` says holds personal data or masks as one of `targets.silver.partition_by` ([the reference](../configuration/reference.md#a-source)), since the value of such a column is in the name of a directory of the table and in every commit that added or removed a file there, where no erasure deletes it and no mask hides what was written before it. **Until the table is written again no command takes the configuration of the source, `erase` among them**, so that comes first:

1. **Give `targets.silver.partition_by` columns that say nothing of a person**, as `[_source_id]`.
2. **Reset the source in Silver and run it there**: `reset-state --source <id> --layer silver --reason <text>` and `run --source <id> --layer silver`. The rebuild writes the whole table again under its new partitioning, in a commit of its own ([above](#a-source-into-silver-run---layer-silver)). A table that other sources write too is partitioned again by no rebuild: each of its sources is given another table (`targets.silver.table`), reset and run, and the directory of the old table, which no configuration names then, is deleted by whoever keeps the lake.
3. **Erase from then on.** `erase` does not wait for a vacuum: the rows of the person are deleted from what the table has, and the files of before are those of any table that was written again.
4. **Vacuum the table on its schedule, twice after the time that it keeps its files for, and once more for each column more that it was partitioned by** (`vacuum --source <id> --layer silver`). The first deletes the files of the old directories. Delta takes a directory only when it finds it with nothing in it, so the directory, with the value in its name, goes with the vacuum after that one. Where the table was partitioned by more than one column, that vacuum takes the directories of the last column, and those above them only where it came to them after theirs (`DeltaVacuumContractSpec`): it ends in 3, saying how many directories are still there, and the vacuum after it takes them. The log says the directory of each file of before for as long as the table keeps its commits, and a vacuum takes those out as it does after an erasure.

`ErasedBytesSpec` does all four, and looks for the value in the name of every file and directory of the lake.

`ErasureSpec`, `EraseCommandSpec`, `KeysFileSpec` and `DeletionViewsSpec` test it, `ErasureBesideAProcessSpec` beside the runs of its source in processes of their own, and `ErasureFaultMatrixSpec`, `KilledErasureSpec` and `ErasureControlPlaneFaultSpec` kill it at each point and cut it off from its control plane; `ErasedBytesSpec` searches every file of the lake for the key and the values of a person, before the erasure and after the vacuum and the cleaning of the log that follow it; `DeltaErasureContractSpec` pins what Delta does with a `MERGE` that deletes.

### A file of Bronze that is gone

A batch of Silver reads, of Bronze, the files that the commits of its range added. A compaction of Bronze takes them away, written again, and they stay on disk until a `VACUUM` deletes them, which a `VACUUM` by the retention of the table does only once that retention is past, and Delta refuses then to read the range at all: `vacuum` is such a one ([above](#deleting-what-a-table-has-no-longer-vacuum)). **A `VACUUM` with less retention than the table's** deletes them sooner: no session of the engine runs one, and Delta refuses one unless its session turns the check off (`spark.databricks.delta.retentionDurationCheck.enabled`, which a profile may not set). Do not run one on a table of the lake.

- **A file that the table no longer has**, taken away by a commit after the one that added it: its rows are in the table still, in the files that were written in its place. The next batch of Silver reads Bronze whole, and its plan says why, `files_gone`, with a warning that names the file and the version that took it away. A batch planned before is given up, with the file in what it says, and the next is the rebuild ([views](#lineage-and-observability-the-views), `rebuild_why`).
- **A file that the table has, as it is, and that is not on disk**: the table has lost it, and a rebuild would read the same table. The batch fails for good, in 4, and stays planned, at every run, with what to do in its message. Delta OSS has no `FSCK REPAIR TABLE`, and no statement of it takes a file out of a table:
  1. Restore the file at its path, from a copy, and run again.
  2. With no copy, the rows of that file are lost to the table. In a session of Spark that ignores the files that are missing (`spark.sql.files.ignoreMissingFiles=true`), an `OPTIMIZE` of the table takes it out where it puts it together with other files. Where it has nothing to put it together with, write the table over with what that session reads of it.
  3. The next run of the source into Silver gives the batch up (`files_gone`), and the one after it makes the rows of the source in Silver again of what Bronze has.
  4. What the source still has of the lost rows is read again with `reprocess` or a `backfill`.

  A file that the table lost is found only by a read that asks for its rows: a count, which the log answers, and a filter that its statistics leave it out of do not.

`BronzeRangesSpec` and `SilverRangesSpec` test both, and `DeltaVacuumContractSpec` what Delta does with a file that is not on disk.

### When the LogStore refuses a table: `maintain-table`

The LogStore refuses to commit to a table whose log it cannot vouch for: one that a writer without it committed to (tainted), one that was made without it, or one that was dropped and whose registry still knows it. A run that meets one fails for good (4), and names the command that mends it, with the table:

```text
error: the LogStore refused a table of the run, and running again does not mend it: file:/…/bronze/sales/returns is tainted and refuses writes until an operator verifies and re-adopts it: … Once its log has been looked at and is right, it is adopted again with: lakehouse-ingestion maintain-table readopt --table file:/…/bronze/sales/returns --profile <file> --password <reference> --reason <text>
```

Stop the writers of the table, look at its log, and once it is right:

```bash
sbt "cli/run maintain-table readopt --profile conf/app/local.yaml --password env:INGEST_MAINTENANCE_PASSWORD --table file:/…/bronze/sales/returns --reason 'the foreign commit was the backfill of the team, and is right'"
```

| Operation | For |
|---|---|
| `adopt` | A table of the engine that the registry does not know, as one that was moved or whose registry was lost: it is registered at the version its log is at, with the id of its first commit. A table without the columns that the engine adds to every row is refused (4), with the columns that it lacks: no run could write it |
| `readopt` | A tainted table, or one whose registry and log disagree, once its log has been looked at and is right |
| `reset` | A table that was dropped: its registry is removed, so that one can be created at its path again |
| `collect-temps` | Any table: removes the temporary files that nothing needs, and keeps, with a warning for each, those that something may. A role that cannot write the maintenance log removes nothing |

It runs as `ingest_maintenance`, whose password, as the migrator's, is in no profile, takes no lease and is no run. Each operation looks at the log of the table first and refuses what the log does not bear out, and is recorded in `delta_coordination.maintenance_log` with who asked (the user of the process), why, when, and what it found and changed; an operation that is refused leaves no row. The table must be in the lake of the profile.

| Code | Meaning |
|---|---|
| 0 | The operation was made, and recorded |
| 3 | The coordination database did not answer, or the table is being written while it is maintained: stop its writers, and ask again |
| 4 | Refused, with nothing changed: the log or the registry of the table is not in the state the operation is for, the table is not in the lake, or the database refused the role |
| 64 | The command line is not one: the operation first, and `--table` and `--reason` are required |
| 70 | A mistake of the application, which nothing classified: the log has it whole. Alert |

**A control plane that was made anew: `maintain-table align-epochs`.** The coordination store keeps the epoch in force of each lease, and the control plane numbers them. A control plane that is made again while the lake and the coordination database are kept numbers from 1, and every run is refused (4) with the command that mends it:

```text
error: the coordination store has the epoch 7 in force for sales.orders/bronze, and this run holds its lease under 1, which no run of this control plane gave up to a later one: the store remembers the epochs of another control plane, as it does when this one was made anew over it. Every run of the source is refused until an operator raises the epoch of its lease to the one in force, with the maintenance role (ADR-0036): lakehouse-ingestion maintain-table align-epochs --key sales.orders/bronze --profile <file> --password <reference> --reason <text>, or with --all in place of --key for every key that the store has an epoch of. This attempt read and wrote nothing
```

```bash
sbt "cli/run maintain-table align-epochs --profile conf/app/local.yaml --password env:INGEST_MAINTENANCE_PASSWORD --all --reason 'the control database was restored from nothing'"
```

It raises the epoch of each lease to the one that the store has in force, and never lowers one, so that the next run takes the epoch after every one that a writer of before may hold. Nothing is deleted from the store: **the `DELETE FROM delta_coordination.writer_epoch` that the error of a run gave until P12.6 is not to be run**, as it lets a writer of the control plane of before commit once the new epochs come to its own ([ADR-0036](../adr/0036-the-epochs-of-another-control-plane-are-taken-up.md)), and the role of maintenance may no longer run it.

A control plane that nobody aligns does not write beside a writer of before either: each run that is refused took the epoch after the one before, and the one that comes to the number in force is refused as well, since an epoch is of the run that announced it. That run says so, and that nothing is left to raise:

```text
error: the coordination store has the epoch 7 in force for sales.orders/bronze, as the epoch of another writer (the run 01a2…, which announced it), and this run holds its lease under the same number: […] The lease is at the epoch in force by now, so nothing is left to raise: the next run of the source takes the epoch after it. This attempt read and wrote nothing
```

The next run goes on. Counting up run by run is safe, and it is slow and leaves no record: `align-epochs` is one command, and the maintenance log keeps who asked for it and why.

- `--key` is one lease, as the error names it; `--all`, every key that the store has an epoch of, which is what a control plane that was made anew needs: the leases of the sources in each layer, of the backfills, and of the compaction of each table.
- It connects to the coordination database as `ingest_maintenance`, and to the control plane as the profile says, as a run does. Each lease that is raised has its row in `delta_coordination.maintenance_log`, written before the lease is raised.
- A lease that a run holds is left as it is, and the command ends in 3 once it has raised the others: run it again when that run has ended, or its lease has run out. A lease that is at the epoch in force is left as it is, so the command may be run as often as needed.
- **Before it is run, the control plane of before is gone**, or nothing runs against it: two control planes that give leases over one coordination store shut each other's runs out, and each plans the batches of the same tables by its own count. The steps are in the runbook, [`align-epochs`](../runbooks/align-epochs.md).
- **The epochs are not all that a control plane of before leaves.** Once they are aligned, a source whose table has batches that this control plane does not remember is refused (4) before any batch is planned: `the table at … has the batches of sales.orders/bronze up to #13, and the control plane of this run has none of them`. A batch planned under one of those numbers would be skipped by Delta and taken for written ([ADR-0005](../adr/0005-batch-wal-and-idempotent-writes.md), As built P12.6). The message says the two ways out that there are, and the runbook has them: the control plane that wrote the table, from a copy later than its last batch, or tables of its own for the source. The same is asked of the quarantine of the source in the layer and of the staging of its Silver (from P12.8), which are of the source whatever tables it is given: a run plans no batch while one of them has batches of before, and its message says to delete the directory, a quarantine once what it has was looked at, and to reset its registry, with the command.

### A table of a database: `sales.orders`

The example source [`sales.orders`](../../conf/sources/sales.orders.yaml) reads `public.orders` of the database `sales` by `updated_at`, four weeks of changes a batch. The table is the source system's, and the engine makes none: a demo makes it and changes it as the source's applications would, as `sales_owner`. It is test code (`it.demo.SalesOrders`, with the generator of the tests), and is in no artifact of the application.

```bash
sbt "integration-tests/Test/runMain lakehouse.ingestion.it.demo.SalesOrders --create"   # once: orders since 2026-01-01, up to two minutes ago
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

```text
The run 019a… of sales.orders committed the batch sales.orders/bronze#1: 80 rows read, 80 written, 0 rejected, into bronze/sales/orders at version 0.
…
The invocation of sales.orders made 12 runs and committed 12 batches.
```

The first invocation reads from `load.watermark.start` up to a minute before the clock of the database, its `safety_margin`: a run for each four weeks of the table (`load.max_batch_range`), each a batch. The numbers are those of a table made on 2026-11-21, and there is a batch more every four weeks. Then the demo changes some orders, and the next invocation reads what changed, and only that, once the margin has passed:

```bash
sbt "integration-tests/Test/runMain lakehouse.ingestion.it.demo.SalesOrders --changes"   # rows inserted, updated and deleted, at moments of the last minute
sleep 61
sbt "cli/run run --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
```

```text
The run 019a… of sales.orders committed the batch sales.orders/bronze#13: 14 rows read, 14 written, 0 rejected, into bronze/sales/orders at version 12.
```

The demo says that it inserted 9 orders, updated 6 and deleted 2, and the batch has 14 rows: the 9 that are new, one of them inserted and updated again before it was read, which is its second image alone; and the 5 that were there and changed. A deleted order is not seen by a load by a watermark: it stays in Bronze as it was last read, and Silver marks it deleted once `reconcile-deletes` has read the keys of the table (above), after a `run --layer silver`. The demo needs the role `sales_owner`, which a volume made before it was added lacks: see [Local services](#local-services).
