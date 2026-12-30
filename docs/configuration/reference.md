# Configuration reference

What a configuration is made of, field by field: what each field takes, what it is when it is left out, and the rules that are about more than one field. For how to add a source, step by step, see [Adding a source](adding-a-source.md).

A test reads this document (`ConfigurationReferenceSpec`): the fields of the tables below are those of the model, no more and no fewer, and the examples marked as valid are valid.

- [The files](#the-files)
- [The profile](#the-profile)
- [A connection to a database](#a-connection-to-a-database)
- [A source](#a-source)
- [How values are written](#how-values-are-written)
- [YAML, as it is read here](#yaml-as-it-is-read-here)
- [Rules about several sources](#rules-about-several-sources)
- [Validating](#validating)
- [The version of a configuration](#the-version-of-a-configuration)

## The files

| File | What it says | How many |
|---|---|---|
| `conf/app/<profile>.yaml` | Where the application runs and on what: the lake, the landing zone, the databases, how long it waits | One for each place it runs. `conf/app/local.example.yaml` is the example; `conf/app/local.yaml` is the profile of one machine, and git ignores it |
| `conf/sources/<id>.yaml` | What is ingested from one place, and into what | One for each source, named by its `id`. They are the same in every profile |

- **A source is the `.yaml` file of its name.** In the directory of the sources, a file that ends in `.yml` is an error and so is a directory: nothing that could be a source is passed over in silence. A `README.md`, or a file whose name starts with a dot, is not configuration.
- **A file is UTF-8, and 1 MiB at most.** A byte order mark and Windows line ends are read.
- **Nothing in a file is a secret.** A password is written as where it is, never as what it is ([references to secrets](#a-reference-to-a-secret)).

## The profile

<!-- valid: profile -->
```yaml
lake:
  uri: "file:///srv/lakehouse/lake"
  deployment: single-machine
landing:
  root: "file:///srv/lakehouse/landing"
databases:
  control:
    url: "jdbc:postgresql://localhost:5432/ingestion_control"
    user: ingest_control
    password: { secretRef: "env:INGEST_CONTROL_PASSWORD" }
    tls: { mode: disable }
  coordination:
    url: "jdbc:postgresql://localhost:5432/ingestion_control"
    user: ingest_coordination
    password: { secretRef: "env:INGEST_COORDINATION_PASSWORD" }
    tls: { mode: disable }
    timeouts: { connect: 5s, statement: 10s }
retries:
  budget: 2m
  first_backoff: 1s
  max_backoff: 30s
leases:
  ttl: 2m
spark:
  master: "local[2]"
  settings:
    spark.sql.shuffle.partitions: 4
masks:
  hmac_key: { secretRef: "env:INGEST_HMAC_KEY" }
silver:
  staging:
    from_rows: 1000000
```

<!-- fields: profile -->
| Field | Takes | Left out |
|---|---|---|
| `lake.uri` | The [root](#a-root) of the lake. Every table of every source is under it | required |
| `lake.deployment` | `single-machine`: every process is on one machine and sees its disk. `cluster`: processes on several machines | required |
| `lake.shared_filesystem` | `true` for a `file://` lake that every machine of a cluster mounts (NFS). Allowed, and warned of | `false` |
| `landing.root` | The [root](#a-root) that the paths of file sources are relative to | required |
| `databases.control` | The [connection](#a-connection-to-a-database) to the control plane: runs, batches, leases, state | required |
| `databases.coordination` | The [connection](#a-connection-to-a-database) to the database that the LogStore claims the versions of a table in | required |
| `retries.budget` | For how long a run tries again after a failure that may pass, counted from its first failure: a database that does not answer, a connection lost, a conflict that Delta asks to be retried. No attempt starts once it is spent, and the one in course may finish, so a run ends within the budget plus the length of one attempt from its first failure. A [duration](#a-duration), `1s` to `1d` | `2m` |
| `retries.first_backoff` | The ceiling of the wait before the first retry. The ceiling doubles at each retry, up to `max_backoff`, and each wait is drawn from nothing to its ceiling, so that runs that failed together do not come back together. `100ms` to `1h` | `1s` |
| `retries.max_backoff` | The highest ceiling of a wait between two attempts. `100ms` to `1h` | `30s` |
| `leases.ttl` | For how long a run holds the lease of its source without renewing it. A run renews it every third of this, so a run that dies leaves its source taken for this long before another may have it. A [duration](#a-duration), `10s` to `1d` | `2m` |
| `spark.master` | `local`, `local[N]`, `local[*]`, or `spark://host:port` for a Spark Standalone cluster | required |
| `spark.settings` | Spark settings to add, by their key. A value is text, a number or a boolean | none |
| `masks.hmac_key` | Where the key is that the mask `hmac` hashes with: a [reference to a secret](#a-reference-to-a-secret). One key for every source of the profile, so that a value has one token wherever it is, and two tables still join by it. The key is the secret as it is written, as bytes of UTF-8, and 32 of them at least, which is what RFC 2104 asks of a key of this hash. It is to be kept: with another key every value has another token | none, and no source has a column under `hmac` |
| `silver.staging.from_rows` | From how many rows of Bronze a batch of Silver stages the rows that it makes while it writes them: in a table of the lake of its own (`_staging/silver/<source_id>`), which a run that finishes the batch reads in place of Bronze. A batch of fewer rows keeps them on the disks of its run, and the run that finishes it makes them again. `0`: every batch stages them. The rows are those that the plan of the batch counted in the log of its table of Bronze, before it read any; a batch whose rows were not counted stages them. It changes what a batch costs, and nothing of what it writes. What the staging buys a batch is not being made again, and no copy of its rows on the disks of its run; it is not the faster way. It does not keep the rows of Bronze off those disks: the shuffle that orders the changes of every batch has each row of Bronze whole, not masked, on the local disks of the executors (`spark.local.dir`), whichever way the batch goes ([ADR-0029](../adr/0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md) §3). The threshold is in rows, and not in bytes: a batch of few, very wide rows keeps them on the disks of its run. **The default is from where the staging cost a batch under a fifth more, measured on one machine, with a local disk and `local[2]`**: a batch that kept its rows on the disks of its run took less at every size up to three million rows, and the staging cost it between 65 % and 184 % more below a million rows, 19 % more at a million and 17 % more at three million, where making a batch again takes 15 s or more. On object storage a commit and a deletion of files cost more, and an executor is lost more often: the value for a deployment is to be measured there | `1000000` |
| `compaction.attempts_without_lease` | How many times a compaction of a table of Silver (the command `compact`) that loses to a commit of what it compacts is tried again with no lease of the sources that write it, before it takes their leases for one attempt more, which pauses them (ADR-0031, ADR-0033). `0`: it takes them for its first attempt. A compaction of a table of Bronze, and one of a quarantine, take the lease of no source, whatever this says. The default was measured on one machine, with a local disk and two cores; on object storage a commit and a compaction take longer and meet more often, and the value for a deployment is measured there. A whole number, `0` to `100` | `3` |
| `compaction.lease_wait` | For how long a compaction waits for the leases of the sources that write what it compacts, counted from the first that it asks for. From then on the triggers of those sources into Silver are skipped, until the compaction commits or gives up. One that does not hold every lease by then gives up, with nothing compacted, and ends in 3. An [erasure](../operations/running-a-source.md#deleting-the-rows-of-a-person-erase) waits as long for the leases of the other sequences that write its tables (from P12.4), and deletes nothing where it does not hold them all by then. It is a judgment, and no measurement. A [duration](#a-duration), `1s` to `1d` | `5m` |
| `compaction.lease_hold` | For how long a compaction holds those leases: how long it has to commit, counted from the moment at which it holds them all. One that has not committed by then is stopped, commits nothing, gives the leases up and ends in 3; one whose commit was made as the bound came has compacted, ends in 0 and says by how much it overran. So the longest that a compaction pauses a source is `lease_wait` and then `lease_hold`, 20 minutes with the defaults. It bounds the attempt under the leases alone: an attempt with no lease, and a compaction of Bronze or of a quarantine, pause no source and have no bound. A table that does not fit in it is one to partition by its source (`targets.silver.partition_by`), whose compaction is of the partition of one source; where it is a partition that does not fit, the bound is raised for that compaction, by the command and not here (`compact --layer silver --lease-hold <duration>`). It is a judgment, and no measurement. A [duration](#a-duration), `1s` to `1d` | `15m` |
| `logstore.claim_idle` | For how long the claim of a version of a table may wait for its own process, between two of its statements, inside its transaction in the coordination database. The claim locks the epoch of each source that its commit is held to and inserts its entry, and only then commits: a process that is stopped there (a `SIGSTOP`, a machine that is suspended, a network cut with no reset) would keep every announcement of those epochs, and every other claim of that version, waiting for as long as its session lasted. Past this, the coordination database ends the session and rolls the claim back; the process that comes back finds its claim failed, makes it again and is refused if its epoch is no longer in force. It bounds the transaction of a claim alone, and no other session. What a claim legitimately waits for there is its own process, for milliseconds, or seconds where its JVM stops for its garbage collector: the commit is written to the storage before the claim, and published after it. **Provisional**: a judgment, and no measurement, to be set in E2, where the database is reached over a network. A [duration](#a-duration), `1s` to `1d` | `5m` |
| `vacuum.guard_margin` | How far after the moment from which a table keeps its files a run in flight may have started, and still keep a vacuum of the table from deleting anything (the command `vacuum`, [ADR-0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md) §4). A `VACUUM` deletes a file that no commit names once it is older than the table keeps a file for, so a vacuum deletes nothing, and ends in 3, while a run that writes its table has been in flight for that long. When a run started is by the clock of the control plane, and what a `VACUUM` deletes by the clock of the machine that vacuums and by the time that the storage gives each file: this is what the three are taken to differ by, with the time from the moment at which a vacuum looks for those runs to its `VACUUM`, which it holds to half of this. **A table that keeps its files for less than this (`delta.deletedFileRetentionDuration`) is vacuumed by no run**, in 4: lower it with the retention of such a table, and no lower than those clocks may differ by. It is a judgment, and no measurement. A [duration](#a-duration), `1s` to `1d` | `5m` |

Rules about several fields of a profile:

- **A lake on a local disk is for one machine.** `lake.uri` on `file://` with `deployment: cluster` is an error, unless `shared_filesystem` is `true`. And `shared_filesystem: true` is an error anywhere else, where it says nothing.
- **A cluster of Spark needs storage that its workers share.** `spark.master: spark://…` with a single-machine lake on a local disk is an error: every worker would write to its own disk.
- **The landing zone and the lake are apart.** Neither is the other, nor inside it: files that land are never read as tables.
- **The two databases have a role each.** `databases.control.user` and `databases.coordination.user` are two roles, each with the privileges of its own work.
- **The backoffs fit**: `first_backoff` ≤ `max_backoff` ≤ `budget`.
- **The retry budget is longer than the LogStore itself waits.** `retries.budget` must be longer than three times `databases.coordination.timeouts.connect`: 15 s with the defaults. A commit without the coordination database takes that long to fail, and a shorter budget would give up on outages that would have passed.
- **A lease outlasts a slow renewal.** `leases.ttl` must be at least three times `databases.control.timeouts.connect` plus `databases.control.timeouts.statement`: 45 s with the defaults. A lease is renewed every third of its time to live, and a renewal can take that long to be answered; a shorter lease would be lost to a renewal that was still waiting. A run that has seen no renewal for five sixths of the time to live stops working, before its lease expires.
- **Spark settings name no master, nothing that the engine sets, and no credential.** A key must start with `spark.`. `spark.master` is the field above. The engine gives every session of a run its own `spark.app.name`, `spark.sql.extensions`, `spark.sql.catalog.spark_catalog`, `spark.databricks.delta.history.metricsEnabled` (on: the rows that a run wrote are read from the commits of its batch), `spark.sql.session.timeZone` (UTC, which `run` sets the JVM to as well, before it connects to anything), `spark.sql.legacy.javaCharsets` (on: Spark reads `windows-1252` only so, [ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md) §2), `spark.sql.caseSensitive` (off, as by default: the policy of a schema matches names case aside, as Delta tells columns apart), `spark.databricks.delta.postCommitHook.throwOnError` (off, as by default: a hook that Delta runs after the commit of a write, a checkpoint or a compaction, fails no write whose batch is in its table), `spark.databricks.delta.allFilesInCrc.enabled` (off: Delta logs the checksum of a table with each snapshot of it, at INFO, and with this on the checksum has the files of the table, each with the least and the greatest value of each column. What is given up is a check that Delta makes only in its verification mode, off by default: that the files of a snapshot are those of its checksum), `spark.rdd.compress` (on: what a batch keeps of the rows of a read, apart from their source, is on the local disk of Spark, `spark.local.dir`, and compressed there), `spark.databricks.delta.vacuum.logging.enabled` (on, as by default: a `VACUUM` says in the log of its table what it is about to delete before it deletes it, and a run that lost its lease has that commit refused), `spark.sql.legacy.timeParserPolicy` (`CORRECTED`) and `spark.sql.timestampType` (`TIMESTAMP_LTZ`), both as Spark has them by default (a value of Silver is given its type by formats that are read so, and a timestamp of Silver is a moment: [ADR-0028](../adr/0028-the-silver-of-a-source.md) §10), `spark.databricks.delta.autoCompact.enabled` (off, from P11.8: no run compacts a table after it writes to it, whatever the table asks, since Delta would compact it at almost every run, in the time of its batch; the command `compact` does, [ADR-0033](../adr/0033-how-a-compaction-takes-the-leases-of-its-writers.md) §4), `spark.databricks.delta.retentionDurationCheck.enabled` (on, as by default, from P11.8: a `VACUUM` that keeps the files of a table for less than the table says would delete those of a write that has not committed, and those of a version that a batch of Silver reads, [ADR-0031](../adr/0031-a-compaction-beside-ingestion.md) §4), `spark.databricks.delta.vacuum.lite.enabled` (off, as by default, from P12.3: a `VACUUM` that is `LITE` reads what to delete from the log of its table alone, and leaves the files that no commit ever named, those of a write that died; the vacuum of the engine is whole, [ADR-0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md) §2), `spark.databricks.delta.vacuum.relativize.ignoreError` (off, as by default, from P12.8: a `VACUUM` fails at a file that the log of its table names by a path of another file system, which it cannot place under the table; with it on the `VACUUM` goes on, and a file that is under the table by another name is deleted as one that no commit names. No table that the engine writes names a file so), `spark.delta.logStore.*` and `spark.hadoop.lakehouse.logstore.*` (made from `databases.coordination` and `logstore`), and a profile that sets one of them is refused rather than overridden. Nor may a profile set `spark.databricks.delta.optimize.batchSize`, which no session of the engine says either (from P11.10): with it Delta commits a compaction as it goes, in several commits, and a compaction of the engine is one commit, which its run names, counts and holds to the epochs of its leases ([ADR-0033](../adr/0033-how-a-compaction-takes-the-leases-of-its-writers.md)). A `MERGE` of Silver has no option for the transaction of its batch nor for what its commit says of itself, so the engine sets `spark.databricks.delta.write.txnAppId`, `spark.databricks.delta.write.txnVersion` and `spark.databricks.delta.commitInfo.userMetadata` in the session for the time of each `MERGE` alone, and a session that has one already has every `MERGE` refused: a profile that sets one is refused too, and so is a run whose session has one from `spark-defaults.conf`, a system property of the JVM or `--conf`, as for every key here. The `MERGE` of a range whose batch keeps its rows on the disks of its run, and that is given nothing read of its table, as a range of a full load is, is run with `spark.databricks.delta.merge.materializeSource` at `none`, for its time alone and whatever a profile sets it to, and the session says what it said before once the `MERGE` returns: its rows are a copy that no read of them changes, which Delta would copy again ([ADR-0029](../adr/0029-a-batch-of-silver-keeps-its-rows-while-it-is-written.md) §1). Every other `MERGE` takes what the profile says, Delta's `auto` by default. **No read of a run passes over what it cannot read without a word** (from P12.8): the engine sets, in every session, the settings with which Spark or Delta would, each as it is by default, and a profile that says one is refused. `spark.sql.files.ignoreMissingFiles` and `spark.sql.files.ignoreCorruptFiles` (off: a file that a table has and that is gone from its disk, or that cannot be read, fails the read; with the first on, a rebuild of Silver over a table of Bronze that had lost a file was made of the files that were left), `spark.files.ignoreMissingFiles` and `spark.files.ignoreCorruptFiles` (off: the same, of the reads of Spark's core), `spark.sql.files.ignoreInvalidPartitionPaths` (off: a directory that is not named as a partition is not passed over), `spark.databricks.delta.stalenessLimit` (none: a table is read as it is, and not as the session last loaded it), `spark.databricks.delta.changeDataFeed.timestampOutOfRange.enabled` (off: the changes of a table asked for past what it has are an error, and not no rows), `spark.databricks.delta.changeDataFeed.unsafeBatchReadOnIncompatibleSchemaChanges.enabled` (off: Delta refuses to read the changes of a table across a change of its columns that may lose rows), `spark.sql.parquet.fieldId.read.ignoreMissing` and `spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing` (off: a column or a struct that a file of Parquet has is not read as nulls). One given from outside the profile is overridden by the engine's, as every key that the engine sets is. A key with `password`, `secret`, `token` or `access.key` in it is refused: object storage takes its credentials from the environment or from a Hadoop credential provider. Keys are compared with case aside.
- **A session of a local master listens on the loopback of its machine, and no session serves Spark's UI, unless the profile says otherwise** (from P12.5, decided 2026-12-23). Spark starts two servers in every session, one for its own messages and one for its blocks, in local mode as well, where nothing outside the process is ever to reach them; neither asks who connects unless Spark is told to (`spark.authenticate`), and by itself Spark has them listen on the address of the machine on its network, and its UI on every address (`SparkListeningContractSpec`). So the engine gives a session whose `master` is local `spark.driver.host: 127.0.0.1`, which Spark binds both to, and every session `spark.ui.enabled: false` (`ListeningOfARunSpec`). A profile that says `spark.driver.host` has its own; one that says `spark.driver.bindAddress` has the two servers listen there, under the loopback as their host; one that says `spark.ui.enabled: true` has Spark serve the plans of its queries and the settings of its session on port 4040, **on every address of the machine and to whoever connects**, whatever `spark.driver.host` and `spark.driver.bindAddress` say: `SPARK_LOCAL_IP` in the environment of the command is what holds it to one address. `spark.driver.bindAddress` at the loopback under a `spark.driver.host` that is not fails every job of the session. A session of a cluster is given no host: its executors are to reach its driver (E1).
- **`spark.local.dir` is where the directory of a run is made, and not the directory.** A run keeps the rows of every read on the local disks of its process while it works, and a pass of Silver shuffles them: files of Spark's block manager, with the values of the rows as their source has them, before any mask, which Spark opens as the process opens any file. Each command that runs a source makes a directory of its own for them, `lakehouse-ingestion-…`, that only the user of its process may list, read or write, gives it to its session as `spark.local.dir`, and deletes it when the session has stopped. It makes one under each directory that the profile names in `spark.local.dir` (several, with commas between them, as Spark reads it), or under the temporary directory of the JVM where the profile names none; a directory that is not there is made. A run does not start where one cannot be made, nor where the environment has `SPARK_LOCAL_DIRS` or `SPARK_EXECUTOR_DIRS`, which Spark would follow in place of the setting, with nothing said, or `CONTAINER_ID`, with which it follows `LOCAL_DIRS` as in a container of YARN: unset it, and name the directory here. A process that is killed leaves its directory, closed as it was made, with what the run had kept ([the guide](../operations/running-a-source.md#what-a-run-keeps-on-the-local-disks-of-its-process)). The disks of the workers of a cluster are whoever starts the workers' to keep (E1).
- **`spark.io.encryption.enabled` is on, unless the profile says `false`.** It is one of the three settings that the engine gives a session where its profile says nothing of them, and that a profile may say otherwise (from P12.5, decided 2026-12-23; the other two are below). With it Spark writes what it keeps on the local disks of the process, the rows kept of a read and those of a shuffle, under a key that its driver makes when it starts and holds in memory alone: the same files, with no value of a row in them, so that what a process leaves on a disk, as one that is killed leaves its whole directory, is read by nobody once the process is gone. Measured here, it costs a batch nothing that could be told from what two runs alike differ by: 3% of the time of the rows kept at a million rows, and no more at the start of a session (`SparkIoEncryptionMeasureSpec`; a number of one machine with a local disk, pending a cluster, E3). It closes nothing to whoever is the user of the process while it runs, or reads its memory; it says nothing of whether a file was changed; and in a cluster Spark sends the key to each executor in a message that is encrypted only where the cluster encrypts them (`spark.authenticate`, `spark.network.crypto.enabled`; E1).
- **New tables keep their transactions.** `spark.databricks.delta.properties.defaults.setTransactionRetentionDuration` is refused: it would give every table that Delta makes `delta.setTransactionRetentionDuration`, and Delta would forget the batches written to it, which a replay would then write again. A table that has the property is refused when a run asks it anything, and `run` refuses a session that has the setting from elsewhere (`spark-defaults.conf`, a system property).

What is valid and warned of:

- `lake.shared_filesystem: true`: renames and listings on such storage are not those of a local disk.
- A lake under `/tmp`: it is emptied when the machine restarts, and the coordination database would still have the commits of its tables.
- A database on another machine with `tls.mode: disable`.

## A connection to a database

The same fields for the two databases of a profile and for the database that a JDBC source reads.

<!-- fields: connection -->
| Field | Takes | Left out |
|---|---|---|
| `url` | `jdbc:postgresql://host:port/database`, and nothing after it. The port is 5432 if it is left out | required |
| `user` | The role to connect as: a [name](#a-name) | required |
| `password.secretRef` | A [reference to the secret](#a-reference-to-a-secret): `env:NAME` or `file:/absolute/path` | required |
| `tls.mode` | `disable`, for a database on the same machine, or `verify-full`: the server proves it is the host that was named | required |
| `tls.root_certificate` | The absolute path of the certificate of the authority that signed the server's. Required with `verify-full`, and an error with `disable` | — |
| `timeouts.connect` | How long a connection is waited for, which is how long a call takes to fail when the database is down. `250ms` to `5m` | `5s` |
| `timeouts.statement` | How long one statement may run. Of a source, which is read with a cursor, how long one fetch of it may take, and not the read whole: it tells a read that hangs. `1s` to `1h` | `10s` for a database of the profile, `30m` for that of a source |

- **A URL takes no parameters, no user and no password.** What a parameter would set is a field here, and in a URL it would win over the field without a word. Some parameters of the driver name a class for it to load (`socketFactory`, CVE-2022-21724).
- **There are two modes of TLS**, and none in between that encrypts and trusts anyone.

## A source

The example with every section is [`conf/sources/sales.orders.yaml`](../../conf/sources/sales.orders.yaml); the one with the least a source must say is [`conf/sources/sales.returns.yaml`](../../conf/sources/sales.returns.yaml).

<!-- fields: source -->
| Field | Takes | Left out |
|---|---|---|
| `id` | The name of the source: lower-case words joined by dots, as `sales.orders`, 100 characters at most. The file is `<id>.yaml` | required |
| `enabled` | `false` for a source that is kept and not run | `true` |
| `owner` | Who answers for the source: up to 100 characters of printable ASCII | none |
| `connector.type` | The kind of connector: `jdbc` or `file`. The other fields of `connector` are the kind's, below | required |
| `load.mode` | `full`: everything, every time. `incremental`: what changed, by a watermark. `new_files`: the files not taken yet | required |
| `load.watermark.column` | The column of a timestamp that only grows, as `updated_at`: a [name](#a-name). [The watermark](#the-watermark) says why a timestamp. Required for `incremental`, and an error for any other mode. It is no column that the source says is of a person (`columns.<name>.pii`), nor one with a mask: its value is the order of a row: Bronze keeps the column as its source has it, with its statistics, and Silver keeps the value as it is in a column of its own (`_source_order`), with its statistics too | — |
| `load.watermark.lookback` | How far before the last watermark a batch starts again, reading again what the batch before read, and no row at or before `start`. Bronze keeps each copy, and Silver writes only those whose values changed. A [duration](#a-duration) | `0s` |
| `load.watermark.safety_margin` | How far behind the present of the database a batch stops, for transactions that are still open. A [duration](#a-duration) | `0s` |
| `load.watermark.start` | Where the first batch of the source starts: a [moment](#a-moment). The rows at or before it are not the source's to ingest | the first batch reads the whole table |
| `load.max_batch_range` | The widest stretch of time that one batch takes, counted from the watermark. A [duration](#a-duration), `1s` at least. `incremental` alone | no limit |
| `keys` | The columns that tell one row from another: what Silver merges by. A list of [names](#a-name), each once | none |
| `deletes.strategy` | How rows that the source deleted are found, when the load does not find them: `key_reconciliation`, by the keys that the source has, which the command `reconcile-deletes` reads in a run of its own ([Running it](../operations/running-a-source.md#deletes-found-by-the-keys-of-a-source-reconcile-deletes)); or `deleted_flag`, by a column in which the source marks a row | deletes are those the load sees: a full load sees them all |
| `deletes.column` | The column in which the source marks a deleted row. Required for `deleted_flag`, and an error otherwise | — |
| `schema.on_new_column` | What is done with a column that the table does not have. `add`: it is added, at the end of the table, in the commit of the rows. `rescue`: the table does not take it, and its values go to `_rescued_data`, as an object of JSON whose fields are the columns rescued; a row with nothing in them has nothing there. A column that `columns` says holds personal data or is masked is never rescued: the run fails as permanent (4) until the policy adds it or a rename gives it a column of the table. `fail`: the run fails as permanent (4), and the batch waits for the policy or a rename | `add` |
| `schema.on_missing_column` | What is done with a column of the table that the read lacks. `"null"`, in quotes: the rows have nothing in it. `fail`: the run fails as permanent (4), for a file of CSV or of Parquet, or a table of a database, without a column of the table as the commit leaves it, whatever the other files of its batch have; a file with no record is held to no column (below); the records of a batch of JSON are held as one | `"null"` |
| `schema.on_type_change` | What is done with a column whose type is wider than the table's. `widen`: the column is widened, by the type widening of Delta, which the first widening of a table turns on, in a commit of its own (`delta.enableTypeWidening`). From then on a reader or a writer of the table must support the feature. A table where an operator set the property to `false` is not widened: the run fails as permanent (4). Taking the feature off (`DROP FEATURE typeWidening`) takes the property away too, and the next widening turns it on again, unless the property is set to `false` or the policy says `fail`. `fail`: the run fails as permanent (4). Under either, a narrower type is cast to the table's, and a change that is no widening fails | `fail` |
| `schema.renames` | Columns of the source under another name in Bronze: from the name in the source to the name in Bronze. A column that the source renamed keeps writing to its column of Bronze; one under a name of the engine's, or one that a table of Delta cannot have, is given one. A rename cannot be told from a column that went and another that came, unless somebody says so. The old name is the column as the source writes it, in its form of Unicode, quoted where YAML needs it: any text of up to 255 characters, with a tab, a line feed or a carriage return, and no other character that is not written (a NUL, an escape, a bidi control, a space of no width). It takes as well the column under that name in another case, where the file or the table has no column under the old name as it is written; and the fields of a batch of JSON that are that name in any case, which are one column. Renames whose old names differ only in their case, and that would give a column two new names, fail its batch (4). The new name is a name of Bronze, and is no old name of another rename, case aside: a column is renamed once, and a swap is two renames to new names. Several old names may give one new name | none |
| `columns.<name>.pii` | What kind of personal data the column holds: a word of the team's own, as `email` or `national_id`. `<name>` is the name of the column in Bronze, after `schema.renames`. Such a column, and one with a mask, is never rescued into `_rescued_data`, where a mask of a column does not reach it; and one that a rename gives a new name is declared under the new name too. `<name>` is matched case aside, as Delta tells columns apart: `columns.email` is said of a column `Email` | none |
| `columns.<name>.statistics` | Whether the tables of the source keep [statistics](../operations/running-a-source.md#the-statistics-that-a-table-keeps) of the column: its least and greatest value in each of their files, which lets a query that filters by the column skip the files that cannot have its rows, and which leaves those two values in the log of the table, as they are. `true` is said of a column that is of no person, as a date, an amount or a category, by whoever owns the source. It is refused of a column with `pii` or with a mask, in this source or in another that writes one of its tables: what a table keeps statistics of is of the table, for the rows of every source that writes it. The keys and the watermark column of a source keep them without saying so, unless the source says that they are of a person or hides them; where another source of one of its tables says so of that column and this one does not, the configuration is refused until this one says it too. It is nothing to a column of a type that Delta keeps no statistics of (a boolean, bytes, a list, a map), nor to one that its table is partitioned by | `false` |
| `columns.<name>.silver.mask` | How Silver hides the column. `hmac`: the HMAC-SHA256, as 64 hexadecimal digits, of the value as its [type](#a-type) writes it as text, with the key of the profile (`masks.hmac_key`); the column becomes text, and the same value gives the same token, so the column still joins. It is of a column that is a text, a whole number, a decimal, a boolean or a date in Silver, which are written one way; nothing in the column stays nothing. `redact`: nothing is left in the column, which keeps its type | not masked |
| `columns.<name>.silver.type` | The [type](#a-type) that Silver gives the column: `string`, `boolean`, `int`, `long`, `double`, `decimal(p,s)`, `date` or `timestamp` | the type that the column has in Bronze |
| `columns.<name>.silver.format` | How the text of the column is written, for the types `date` and `timestamp`: a [format](#a-format-of-a-date-or-of-a-time), as `dd/MM/yyyy` | as ISO 8601 writes a date or a moment |
| `quality.max_rejected_ratio` | The share of the records of a batch that may be [rejected](#records-that-are-rejected) before the batch is not committed. `0` to `1`; the share itself is allowed | `0` |
| `targets.bronze.table` | The Bronze table: a [path](#a-relative-path) relative to `lake.uri` | required |
| `targets.silver.table` | The Silver table. Without it, the source goes to Bronze alone | no Silver |
| `targets.silver.partition_by` | The columns the Silver table is partitioned by, in their order. A table that no other source names is given another partitioning by the rebuild after `reset-state --layer silver`. **`[_source_id]` is the one to choose for a table of several sources, and, before any other, for a large table** (from P11.8, [ADR-0033](../adr/0033-how-a-compaction-takes-the-leases-of-its-writers.md)): `compact` then puts together the partition of the source that asks, and where its last attempt takes the leases of the writers, it pauses that source alone, for as long as its partition takes, and not every source of the table for as long as the table takes ([running a source](../operations/running-a-source.md#compacting-a-table-compact)). The value of each is in the path of every file of the table that has its rows, in the lake (`region=es/part-…`), and in the log of the table: whoever lists the lake sees it, and so does a log of Spark at INFO, which says the path of each file that it reads ([running a source](../operations/running-a-source.md#what-a-run-logs-of-what-its-source-holds)). **A column that `columns` says holds personal data (`pii`) or masks (`silver.mask`) partitions no table** (from P12.4; [ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) §5): a mask does not hide the values that the directories had before it, and [`erase`](../operations/running-a-source.md#deleting-the-rows-of-a-person-erase) deletes rows, not the names of directories nor what the log says of them. The configuration is refused, and says how a table that is partitioned so already is written again ([running a source](../operations/running-a-source.md#deleting-the-rows-of-a-person-erase)) | not partitioned |
| `targets.silver.columns` | Which columns Silver takes. `all`: every column that Bronze has of the source, so that a column that the source adds reaches Silver, with no mask until somebody declares one. `declared`: the keys, and the columns that are named under `columns` | `all` |
| `freshness_sla` | How old the data of the source may get before it is late. A [duration](#a-duration), `1s` at least | none |
| `quarantine.retention` | For how long the quarantines of the source keep a record that it [rejected](#records-that-are-rejected) (from P12.4; [ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md) §7): [`expire-quarantine`](../operations/running-a-source.md#deleting-what-a-quarantine-has-kept-long-enough-expire-quarantine) deletes those that were rejected longer ago, when it is run. A record that was rejected is kept whole, as it came, with whatever it has of a person, and no command reads it by a key: it goes by its age, so there is no value for "for ever". Nothing is deleted by the setting alone. A [duration](#a-duration), `1s` at least | `7d` |

What each value of the schema policy does is in [ADR-0025](../adr/0025-the-schema-policy-of-a-source.md): a read is held to its table, and a change is made in the commit of its rows. What Silver does with a mask, a type, a format and `targets.silver.columns` is in [ADR-0028](../adr/0028-the-silver-of-a-source.md) (§10, §11), as it was built in P10 (discovery §17): `run --layer silver` applies them, and a change of any of them is one that Silver cannot follow (below).

**A change of behaviour from P8, by the default `add`.** Up to P8, a column of a source that its Bronze table did not have stopped the source: the run failed as permanent (4), and the batch waited. From P9.4 the column is added to the table, at its end, after the columns that the engine adds, in the commit of the rows that bring it, and the rows written before have nothing in it. A source that is to stop on a new column says `schema.on_new_column: fail`.

**A change of behaviour from P9.11, under `on_missing_column: fail`.** Under `fail` the engine gives no row nothing in a column that its file did not have. Each file of CSV or of Parquet, and a table of a database, is to have every column of the table as the commit of its batch leaves it: those of the table, those that its batch adds, and, for the batch that makes the table, those that it makes it with. Up to P9.10, a file without a column was written with nothing in it where another file of its batch had the column, and refused only where it came alone. Such a batch now fails as permanent (4), naming the column and each file without it, and stays planned. A record of JSON may lack a field that another record has, so the records of a batch of JSON are held as one: the batch is refused for a column that none of them has. A column that the source rescues (`on_new_column: rescue`) is not one of the table, and no file is held to it. Nor is a file that has no record, which is nothing to the table (below). Under `"null"` nothing changes.

**A change of behaviour from P9.11, for `schema.renames`.** A rename takes the column under its old name in another case too, as Spark and Delta compare names: `{ Email: mail }` takes `Email`, and also `email` or `EMAIL` in a file or a table that has no column `Email`. Up to P9.10 it took `Email` alone, and a file with `email` wrote to a column `email`, or added one under the default `add`. So from P9.11, in a table that already has a column under the other spelling of an old name, as `email`, that column has nothing in the rows written from then on, and the values are in the column of the new name. A table of a database with both `Email` and `email`, two columns of one row, keeps them apart: the rename takes the one written as its old name. A new name that is, case aside, the old name of another rename is refused when the configuration is read.

**A change of behaviour from P9.11, within a struct.** A field within a struct, the elements of an array and the values of a map follow the schema policy as a column does ([ADR-0027](../adr/0027-a-field-within-a-struct-follows-the-policy-as-a-column-does.md)), matched by name, case aside, under the spelling of the table. Under `add` a field that the table does not have is added at the end of its struct; under `"null"` one that the rows lack has nothing; under `fail` each file is held to every field of the table; under `widen` a leaf is widened, the key of a map among them; under `rescue` the leaves that the table does not have go to `_rescued_data` by their path, as `{"s":{"x":"p"}}`, an array as a list of the same length, a map by key. Two fields of a struct that differ only in their case, a field whose name Delta refuses, and a change of the key of a map that is no widening fail the batch (4); `schema.renames` names columns, and no field within one. Up to P9.10, a field added or missing within a struct failed its batch under every policy, and files of Parquet of `struct<a>` and `struct<a,b>` could not be read in one batch. The commit of the rows says a change within a column by its path, under `within`.

**A change of behaviour from 1.0.0: a row of a file says the size and the time of its file, and a table gains the columns of a read without its policy** ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §1, [ADR-0025](../adr/0025-the-schema-policy-of-a-source.md), As built E12). A row of a source of files has, beside `_source_file`, the size of its file in bytes (`_source_file_size`) and when it was last changed (`_source_file_modified_at`), as the plan of its batch has them: the three are what the engine tells a file from one written again under its name by. The two names are reserved as the others are, and a source with a column under one of them renames it. A source that is no file gives none of the three, and its rows have nothing in them in a table that it shares with a source of files. The columns that a read gives a row (the three of the file, and `_rescued_data` of a read of text) are the engine's: a table that does not have them gains them in the commit of the first rows that bring them, whatever `schema.on_new_column` says, and the line of the run says `<names> added`.

**A change of behaviour from P12.4: a table says which of its columns it keeps statistics of.** A table of Delta writes in its log, for each of its files, the least and greatest value of its columns: of its first thirty-two, unless it says which (`delta.dataSkippingStatsColumns`). Those values are values of rows, written as they are in a log that a `VACUUM` does not clean and that a mask of Silver does not reach. From P12.4 the engine has the tables of Bronze and of Silver of a source say which: the columns of the engine (but `_rescued_data`), the keys and the watermark column of the source, and the columns that the source says (`columns.<name>.statistics: true`), and none that the source says is of a person or hides (`pii`, `silver.mask`). A table that a batch makes is made saying them. **A table that is there is told at the next write to it**, in a commit of its own before the rows of the batch, which the batch records (`statistics`, beside `change_data` and `type_widening`); what the table said already stays, so a table that several sources write says the columns of them all, and what an operator added by hand is kept. So in a lake of before P12.4, each table changes what it keeps statistics of at its next write, with no command: the files written from then on say the least and greatest value of those columns alone, and the files of before say what they said until they are written again, as by `compact`. **A query that filters by a column that keeps no statistics skips no file by it**, and reads every file of the partitions that it reads: before the upgrade, name under `columns.<name>.statistics` the columns that the queries of the lake filter by and that are of no person. The source says so, and its hash changes; nothing that was ingested is broken by it, but where Silver takes the columns that are named (`targets.silver.columns: declared`): a column that is named for its statistics alone is a column more that Silver takes, and Silver refuses the configuration until it is written again (`reset-state --layer silver`; [the version of a configuration](#the-version-of-a-configuration)). Say there the statistics of columns that are named already, or write Silver again.

**A change of behaviour from P10.3: `hmac` needs its key.** A configuration with a column under `silver.mask: hmac` is valid only where its profile says where the key is (`masks.hmac_key`). Up to P10.2 the mask was a word that nothing applied, and such a configuration was valid with any profile. From P10.3 `validate` and every command that reads the configuration refuse it (4), with each such column: `columns.customer_email.silver.mask is hmac, and the profile says nothing of masks.hmac_key`. The example source `sales.orders` has such a column, so a profile copied from `conf/app/local.example.yaml` before P10.3 needs the section `masks` of the example. The profile is part of the version of a configuration, so the hash of every source of a profile that takes the section is another.

**A change of behaviour from P10.3: four more names are the engine's.** `_source_order`, `_bronze_version`, `_is_deleted` and `_deleted_at`, whatever their case, are columns that the engine adds to every row of Silver, and a column of Bronze goes to Silver under its name ([ADR-0028](../adr/0028-the-silver-of-a-source.md) §10). So from P10.3 a column of a source under one of them is refused in Bronze, as one under `_run_id` is, and for a source with no Silver too. A configuration that names such a column is not valid. A run whose file or table has one fails as permanent (4), before its batch is planned, and names the column: `the column "_is_deleted" of the source is under a name of the engine's (_is_deleted, case aside), and needs another in Bronze (schema.renames)`. The way out is the rename, whose old name may be one of the four: `schema.renames: { _is_deleted: is_deleted }`. A Bronze table that has such a column from before keeps it, as a column of its source: under the rename the values go to the column of the new name, which the table takes by `schema.on_new_column`, and the column of the old name is one that the rows no longer have, by `schema.on_missing_column`.

**A change of behaviour from P10.6: two more settings of Spark are the engine's.** `spark.sql.legacy.timeParserPolicy` and `spark.sql.timestampType` are given by the engine to every session of a run, at what Spark has them by default (`CORRECTED` and `TIMESTAMP_LTZ`). Up to P10.5 a profile could set either under `spark.settings`; from P10.6 one that does is refused when the configuration is validated, whatever the value, as for every setting that is the engine's: take it out of the profile. A profile that set neither runs as it did, and nothing of what Bronze does changes. A session that has either from outside the profile, by `spark-defaults.conf` or `--conf`, has the engine's in its place.

**A change of behaviour from P10.7: the table of Bronze of a source with a table of Silver keeps the data of its changes.** Silver reads Bronze by the versions of its commits ([ADR-0028](../adr/0028-the-silver-of-a-source.md) §2), so a run into Bronze of a source that has `targets.silver` turns change data on for its table (`delta.enableChangeDataFeed`): the batch that makes the table makes it with it, and for a table that is there and says nothing of it, the next batch turns it on in a commit of its own before that of its rows, and says so on its line. It changes the protocol of the table, which a reader of it has to know, and no file of it: an append to a table with change data writes what one to a table without it does. A source with no `targets.silver` turns nothing on, and its table is as it was; another source that is writing the same table when it is turned on writes its batch again, once. The engine never turns it off, and where an operator set it off (`'delta.enableChangeDataFeed' = 'false'`) it is not set on again. Change data takes three names of columns, `_change_type`, `_commit_version` and `_commit_timestamp`, with case aside, as a file exported from the change data of another table has them. It is not turned on for a table that has a column of one of them, nor for one whose batch brings it: the batch is written as it was before P10.7, and Silver reads the table whole. A batch that would bring a column of one of them to a table that keeps its change data, whatever its source, is refused (4), and nothing is written: Delta does not write it. Give the column another name in Bronze with `schema.renames`, or rescue it with `on_new_column: rescue`.

**A change of behaviour from P10.8: a full load of a table with no rows is a commit of its table of Bronze.** A batch of `load.mode: full` reads its table whole, and one that finds no row says so in the table of Bronze, where it is there: a commit of the transaction of the batch alone, with no file, so that the last snapshot of the source in Bronze is one of no rows. Silver marks as deleted the rows of the source that the last snapshot does not have ([ADR-0028](../adr/0028-the-silver-of-a-source.md) §8), and up to P10.8 a table that was emptied left nothing in Bronze to say it. The commit changes nothing of the table: a column that the source has and the table does not is added by the next batch with rows, and no setting of the table is turned on by it. The batch has the version of that commit as its output, as a batch of rows has. Where the table of Bronze is not there, nothing is written, as before: no table is made of no row. Any other batch with no rows, a window of an incremental load or files with no record, still leaves its table as it is.

**A change of behaviour from P9.12, for a file with no record.** A file of a batch that gives Bronze no row, as a header alone, a header and blank lines, records that are all set apart, or a file of Parquet of no row, is nothing to what its batch does to the table. Its columns are not added, rescued, refused or held to; a type of it is not joined with the others' nor widened, and turns nothing on; a name of it that Bronze cannot have refuses nothing; and a column takes the spelling of the first file with a record. A column of the table that only such a file has is missing from the rows, and the commit says so under `"null"`. Whether a file has a record is counted on what was read of it, before the files are joined. Up to P9.11 a file with no record was held to no column, and was read for its columns as any other: under `add` a header alone added its columns, with nothing in them, or did not, by the files that it came with, and under `fail` it stopped the source, naming the file with rows; a file of Parquet of no row widened a column under `widen`, and one of a type that no other joins failed the read. The records that a file sets apart still go to the quarantine, and the file is still taken.

### The watermark

An incremental load reads, at each batch, the rows whose watermark column is after the watermark of the source and no later than an upper bound, and then moves the watermark to that bound. The bound is what the clock of the database says when the batch is planned, less `safety_margin`, or sooner if `max_batch_range` cuts it. Both bounds are times of the database, and the clock of the machine that runs the engine bounds nothing.

- **A timestamp, and not a number that grows.** A row gets the time of its column, or the number of a sequence, when its transaction writes it, and is seen when the transaction commits: a row with an earlier time, or a lower number, can appear after a later one was read. A margin of time covers that for a transaction shorter than the margin. No margin can be said in the numbers of a key, so a key that grows is not taken as a watermark. `timestamptz` is the type to have; a `timestamp` without a zone is taken as UTC.
- **A `timestamp` without a zone has to be of UTC.** The bounds of a batch are moments of the clock of the database, and a time without a zone is compared with them as it is written. If the writers of the table stamp the column in another zone, as a session that is not in UTC does with `now()`, a row is read late where that zone is ahead of UTC, by the difference, and is never ingested where it is behind: its time is before the watermark already when it is written, and only the first batch, which has no lower bound, reads the table. The engine cannot tell whose time a column holds, so it warns of such a column each time a batch is planned.
- **`safety_margin` is what loses nothing; `lookback` reads again.** A row is lost when its transaction committed later than `safety_margin` and `lookback` together after the time it wrote. The margin has a batch wait for such transactions, and reads nothing twice. The lookback reads the last stretch again at every batch, and Bronze keeps every copy for Silver to tell apart; Silver writes no row again whose values are those that it has (from P12.0), but the files of those rows are written again at every run. So the margin is the one to set, longer than the longest transaction that writes the table, and `lookback` stays at `0s` unless a source says otherwise. The margin covers whatever comes between the time that a row is stamped with and the moment that the row can be read where the engine reads it: where that is a replica, how far the replica is behind as well. For Silver the lookback does not cover it: In Silver the stamp of the source decides: a change stamped before another of its key that Silver has already is not applied, even where a lookback or a backfill brings it to Bronze. Where a transaction longer than the margin commits after a shorter one on the same row, Silver keeps the value of the shorter, which the source no longer has, until the next change of the key ([ADR-0028](../adr/0028-the-silver-of-a-source.md) §4).
- **The first batch.** Without `start` it reads the whole table up to its bound, in one statement, however long the history of the table is. With it, it starts there. `max_batch_range` is counted from the watermark, and the first batch without `start` has none: it is not cut.
- **`start` starts a source, once.** It is where a source with no watermark starts. After the first batch it bounds one thing: `lookback` reads no row at or before it, since those are not the source's to ingest. Changed after the first batch, it moves no window forward and skips no row. The history before `start`, and any stretch of the column, is read by the command `backfill`, on a sequence of its own beside the runs of the source: a range `(from, to]` that `start` does not bound, in chunks of `max_batch_range` unless the command says another (`--chunk`). It does not move the watermark of the source ([ADR-0021](../adr/0021-operator-actions-and-backfills.md) §5).
- **The watermark never goes back.** A batch is planned only when its bound is after the watermark. If the clock of the database went back, or `safety_margin` was raised, the source waits until its bound passes the watermark again, and a run meanwhile ends well with nothing read. A run that finds the clock itself before the watermark warns of it, with both: what the database stamps until its clock is past the watermark again is never read, unless `lookback` reaches it.
- **A row with no time is in no batch.** A row whose watermark column is null, or `infinity`, is after no bound and before none: it is never ingested. A column that may be null is warned of when a batch is planned. `-infinity` is in the first batch of a source without `start`, and fails it.
- **The column is the source's to index.** Each batch asks the database for the rows of a stretch of the column, and for the first of them before that. Without an index on the column, each is a pass over the table.
- **A batch is read as it was planned.** A batch that a run left planned is finished under the `load` that it was planned under: with another mode, or another watermark column, the run fails and says so. The source is given back the load that it had, the batch is finished, and the load is changed then. The same goes for the table: a batch that was planned by a column is not read from a table that has lost the column since, or has it under another type.

The decision, with what was left out and what it costs, is [ADR-0020](../adr/0020-the-watermark-of-an-incremental-load.md).

`validate` warns of a watermark with `safety_margin` and `lookback` both at `0s`, which loses the rows of any transaction that is still open when its window is read, and of `max_batch_range` without `start`, which does not cut the first batch.

### Records that are rejected

A record that cannot be made a row is not lost, and does not stop the rest of its batch by itself. It is kept whole, as the text that it was, in the quarantine of its source: a table of the lake at `_quarantine/bronze/<id of the source>`, with the file that it came from, the batch, the run, and why (`error_type`, and `error_detail` where more is known): `unparsed`, a record that the parser of its format could not parse, as a line that is no record of JSON or a record of CSV with more values or fewer than its header; and, for JSON, `trailing_text`, a record with text after its object, with the column where the text starts, and `duplicate_field`, a record with a field twice at its first level, with the name of the field.

`quality.max_rejected_ratio` says how many are too many. It is a share of the records that a batch read, and it is allowed whole: with `0.01`, one record of a hundred is taken, and two are not. When a batch is beyond it, nothing of the batch is written to Bronze, the run ends in 5, and the rejected records are in quarantine to be looked at. The same data gives the same result, so the batch waits until the source allows more, or sends what it meant to. By default no record may be rejected.

A quarantine holds what its source holds, the personal data of the source among it. No source can name a table under `_quarantine`: a [relative path](#a-relative-path) has no segment that starts with `_`.

**Reading a quarantine.** The command `quarantine` counts the records that a source had set apart, by the run that set them apart, their file and why, and shows some of them as they were received ([running a source](../operations/running-a-source.md#what-a-source-had-set-apart-quarantine)). Whoever reads the table itself has one rule to follow. A batch writes its rejected records before its data, whatever becomes of it. A batch that is then given up, because a file of it changed before it could be finished, leaves its records in the table, and the batch after it sets the same records apart again under its own number. Nothing is deleted for it: the control plane says which batches were given up, and a record says the run that set it apart (`run_id`). The number of its batch does not say it alone: a backfill of the source numbers its chunks from 1 as well, in the same table. So a reader leaves out the records of the runs that this gives, as the command does (`QuarantineReader`):

```sql
SELECT run.run_id
  FROM control.ingestion_run run
  JOIN control.ingestion_batch batch
    ON batch.txn_app_id = run.txn_app_id AND batch.batch_seq = run.batch_seq
 WHERE run.source_id = '<id of the source>' AND run.layer = 'bronze'
   AND batch.status = 'ABANDONED';
```

The log of the table of a quarantine has nothing of the text of its records: Delta keeps the least and the greatest value of the columns of each file in the log of a table, and logs them, and a quarantine is made so that it keeps those of the columns that a read asks by alone (`delta.dataSkippingStatsColumns`).

### The `jdbc` connector

A table of a relational database. PostgreSQL, for now. It loads by `full` or by `incremental`.

<!-- fields: connector jdbc -->
| Field | Takes | Left out |
|---|---|---|
| `connector.connection` | The [connection](#a-connection-to-a-database) to the database | required |
| `connector.table` | The table: a [name](#a-name), or `schema.name` | required |
| `connector.text_columns` | Columns of the table that are read as text, whatever their type: a list of [names](#a-name), each as the source writes it | none |

- **A table is read in one statement, with a cursor.** The rows come a thousand at a time, and are written to Bronze as they come: the table is never held whole, and a full load is one snapshot of it. `timeouts.statement` bounds one fetch.
- **A full load that finds no row is a commit of Bronze all the same** (from P10.8): one of the transaction of its batch alone, to a table that is there, so that Bronze says that the table was emptied.
- **A full load needs no strategy of deletes** (from P10.8): each batch is the whole table, and Silver marks the rows of the source whose keys the last snapshot that it reads does not have, with the values that they had, as of the first snapshot that did not have them; a table that was emptied marks every row. A row that the source has and Silver sets apart is no delete. A delete is soft: the next snapshot that has the key brings the row back. A run warns where a snapshot marks more than half of the rows of the source that are there in Silver, as a table emptied by mistake does, and nothing keeps such a batch from being written. With `deleted_flag` as well, a row is a delete by its column or by the snapshot.
- **The role needs to read the table, and nothing else.** The table is asked for its columns before a batch is planned: one that is not there, or that the role may not read, fails the run with nothing planned.
- **A session of a read has its own settings**, whatever the database or the role has them at: `standard_conforming_strings` on, `idle_in_transaction_session_timeout` off, `default_transaction_read_only` on, and the statement timeout above. That a session is read-only is a guard against a write by mistake, and no barrier: what keeps the engine from writing to a source is a role that may only read.
- **Three kinds of column are refused, before a batch is planned**, each with its name. Two whose names differ only in their case: a table of Delta cannot have both. One whose name holds a space, a tab, a line break or any of `,;{}()=`, which a table of Delta cannot have at all. And one under the name of a column that the engine adds to a row, whatever its case (`_run_id`, `_batch_seq`, `_ingested_at`, `_source_file`, `_source_file_size`, `_source_file_modified_at`, `_source_id`, `_rescued_data`, and from P10.3 those of Silver: `_source_order`, `_bronze_version`, `_is_deleted`, `_deleted_at`): in Bronze it would be taken for the engine's own, or go to Silver under a name that is. A rename gives such a column another name in Bronze (`schema.renames`), as a view of the table does.
- **A database that is busy is not one that said no.** A server, or a role, with no connection left to give, and a statement that waited for a lock longer than the database lets it (`lock_timeout`), as while a table is being altered, end a run in 3 as a connection that failed does: nothing of the source is to be changed, and the next run may find it free.

Bronze keeps the types of the source, and changes no value without saying so. A type that Spark has no type for that holds its every value is kept as text, which is the value as the server writes it:

| In PostgreSQL | In Bronze |
|---|---|
| `smallint`, `integer`, `bigint`, `real`, `double precision`, `boolean` | The same |
| `numeric(p, s)` of 38 digits at most | `decimal(p, s)` |
| `numeric` with no bound, of more than 38 digits, or with a scale below zero | Text: every digit, and `NaN` |
| `text`, `varchar`, `char(n)` | Text; a `char(n)` with its padding |
| `date`, `timestamp`, `timestamptz` | A date, and a timestamp in UTC to the microsecond. A `timestamp` without a zone is taken as UTC |
| `time`, `timetz` | Text |
| `bytea` | Binary |
| `bit(1)` | Boolean |
| `bit(n)`, `varbit` | Text, of zeros and ones |
| `uuid`, `json`, `jsonb`, `xml`, `inet`, `interval`, `money`, an enum, the geometric types | Text, as the server writes it; `money` with the symbol of the server's locale |
| An array | An array of what its values are kept as. Text, if they are kept as text, or are dates or timestamps |

- **`infinity` fails a batch, unless its column is read as text.** PostgreSQL has `infinity` and `-infinity` for a date and for a timestamp, and Spark has not: it would write the last day of the year 9999 in its place. The source is asked of each row, in the statement that reads it, and a row that has one fails its batch for good, with the column named. `9999-12-31` itself is a date like any other. A column that holds `infinity`, as a `valid_to` often does, goes in `connector.text_columns`: Bronze then has the text `infinity`, and the dates as the source writes them.
- **A bounded `numeric` that holds `NaN` fails its batch as well**: a decimal has none. Its column goes in `connector.text_columns` too.
- **Ten days of 1582 are read as ten days later.** PostgreSQL counts by the Gregorian calendar from its first day, and its driver gives a date to Spark in a calendar that goes from 4 October 1582 to the 15th: a `date`, a `timestamp` or a `timestamptz` from the 5th to the 14th is in Bronze as the day ten days on, with nothing said. Every other day, of any year, is the day of the source. A column that holds such days goes in `connector.text_columns`, where they are kept as the source writes them.
- **`connector.text_columns` names columns that the table has**, each once, as the source writes them; a name that the table has not fails the run before a batch is planned. It cannot name `load.watermark.column`, which is read as the timestamp that it is. A column that is in Bronze already under another type is not changed by it: the table refuses rows of another type, and what a table does with a type that changed is its schema policy.

### The `file` connector

Files that are left in a directory of the landing zone. It loads by `new_files`. The directory is listed, and not the directories under it; a file whose name starts with `.` or `_` is never taken.

**CSV is read in the dialect and the encoding of its source** (`connector.csv`; [ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md)), with a header. A source that says nothing is read as RFC 4180 writes CSV, in UTF-8: values are separated by commas, a value is quoted if it has a comma, a quote or the end of a line in it, and a quote inside a quoted value is written twice (`"said ""hi"""`); a backslash is a character like any other. A source that writes otherwise says how, in four fields:

- **`delimiter`**, what separates the values of a record: `;`, as a spreadsheet writes CSV in Spain, a tab (`"\t"`, between double quotes: between single quotes it is a backslash and a `t`), `|`, or any other character;
- **`quote`**, what a value is quoted with;
- **`escape`**, what a quote inside a quoted value is written after. It is the quote by default, which is the quote written twice. Under `\`, `\"` is a quote and `\\` a backslash between quotes, and a backslash before any other character, or outside quotes, is itself. The escape is the source's to say, and not a guess: a file that writes its quotes twice, read under `\`, has values with every quote they were written with, or records set apart;
- **`encoding`**, what the bytes of every file of the source are in: `UTF-8`, `ISO-8859-1` or `windows-1252`, by those names, whatever their case (`latin1` and `cp1252` are refused, with the name to write). A spreadsheet in Western Europe writes "CSV" in `windows-1252`, and "CSV UTF-8" in UTF-8 with a mark of the order of bytes, which is taken off and never reaches a name. A file in `windows-1252` said to be `ISO-8859-1` has its euro, its quotes and its dashes as control characters: its encoding is `windows-1252`.

Each of the three is one character: not the end of a line, not NUL, and one that the encoding can write. The delimiter is neither the quote nor the escape; the quote may be the escape. Values over several lines are always read, between quotes. `connector.csv` is for a source of CSV alone. A dialect that changes is no change that Bronze cannot follow, since its columns of CSV are text; a source that says the default, or nothing, keeps the hash of its configuration.

**A batch is read as it was planned.** The plan of a batch says the format of its files and their dialect, and every run that reads it reads so, whatever the configuration says by then, with a warning when the two differ: a batch whose process died halfway is finished as it was begun. To have a batch that is planned read in a dialect that was corrected, give it up (`abandon-batch`): the next plan takes the same files, read as the source says. A reprocess (`reprocess`) reads the files of a batch that was committed as the source says when it is asked for.

**A file whose bytes are not of the encoding of its source cannot be read.** Spark reads a byte that is not of the encoding that it reads by as the character U+FFFD, and says nothing: the value would be in Bronze with another character than its source's, and nothing would tell it from a U+FFFD that the source wrote. So every file of a batch of CSV is decoded once more, each byte of it, in the encoding of its source, and every file of JSON as UTF-8; a file in gzip, as it is once decompressed. That is a second read of each file, at every batch: measured once on JSON Lines, about 2 to 3 percent of the read of the batch (P8.11k), and to be measured for CSV, with what would cost less, in E3. A file is not of its encoding when it has:

- a byte that the encoding does not have: one that is not UTF-8, or one of the five that windows-1252 does not define;
- under `ISO-8859-1`, a byte of 0x80 to 0x9F: a control character there, which a text does not have, and the euro or a quote of a file of `windows-1252`, which the message says to try. A file of ISO-8859-1 that does have such control characters is refused with it, and has no encoding of the list to be read by;
- under `ISO-8859-1` or `windows-1252`, the byte order mark of UTF-8 at its start: it is a file of UTF-8.

Such a file is one that cannot be read, and stops its source or is skipped as the source says (`connector.on_unreadable_file`, below), under the word `not_of_its_encoding`, with where the first such byte is, by its offset from 0 and its line, and never with the byte: `the byte at offset 18 of the file, in line 3, is not of UTF-8`. It is the file that is refused, and not a record: no record of it is in the quarantine, and it does not count against `quality.max_rejected_ratio`. What to do is in [running a source](../operations/running-a-source.md#a-file-that-is-not-of-the-encoding-of-its-source).

**What a read of CSV does not keep as it was written** ([ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md), as `SparkCsvDialectContractSpec` pins it):

- **Between quotes, the end of line of a file is read as LF.** The end of line of a file is the first that it has, that of its header. A file whose lines end in CRLF, as RFC 4180 and a spreadsheet write them, has LF in Bronze where a quoted value had CRLF; one whose lines end in CR has LF for each CR, and two for a CRLF. Every other end of line between quotes is kept: an LF alone inside a cell, which is what a spreadsheet writes, is an LF, and a CRLF in a file of LF, as PostgreSQL's `COPY` writes a text with one, is a CRLF. Spark has no option for it.
- **A file that mixes its ends of lines.** After a first CRLF, an LF ends no record: two records are read as one, and set apart for their value too many, but in a file of one column, where they are one value and nothing says so. After a first LF, a record that ends in CRLF keeps its CR at the end of its last value, and nothing says so. Nothing finds it: whether a CR before an LF ends a record or is a character of a quoted value is known only by where the quotes are. A look at the bytes alone would refuse files that are right: every CRLF in a file of LF, which a quoted value may have (PostgreSQL's `COPY` writes a text with CRLF so), and every LF in a file of CRLF, which a spreadsheet writes inside a cell; and a look that knew where the quotes are would be a second parser of CSV, to agree with Spark's in every dialect ([ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md)). Such a file is made of pieces that two writers wrote; a spreadsheet, `COPY` and pandas end every record the same way.
- **A file is read whole, by one task**: a file of many gigabytes is read by one core, and the files of a batch side by side.

**A value of CSV is 1,048,576 characters at most**, as are the names of a header, counted as units of UTF-16 (a character outside the first plane is two): a file with a longer one cannot be read, and stops its source or is skipped as the source says (`connector.on_unreadable_file`), as `a value of it, or a name of its header, is longer than 1048576 characters`, found at its first read alone and never with what the value held. Most often it is a quote that is not closed, which takes the rest of its file into one value: with no bound, Spark reads that as one row, and a file of some hundreds of megabytes ends its process for want of memory. The bound is the engine's, and not a field of a source; it costs about 2 MiB for each file that a task reads, whatever the number of columns (`SparkCsvValueBoundContractSpec`).

**JSON is one record to a line** (JSON Lines), a line ended by `\n` or `\r\n`; a blank line is passed over. A record is one object, with each field of its first level once and nothing after it but spaces, and each value is kept as it was written: a string as what it says, `null` as none, and a number, `true`, an object or a list as the text that it was written as (`10.50` is `10.50`). Everything else is set apart, with why:

- **text after the object** (`trailing_text`), as `{"id":"4"} trailing`, `{"id":"4"} {"id":"5"}` or a comment: Spark's own reader would take the object and drop the rest without a word;
- **a field twice at the first level** (`duplicate_field`), as `{"id":"1","id":"2"}`: Spark's own reader would keep one of the two values, or refuse the batch. A field twice inside an object of a record is kept, as the object's text;
- **a line that is no whole object** (`unparsed`): a number, a string, a broken object, and each line of a record written over several lines, as a pretty-printed one, since a source has no field to read it otherwise. *Changed with P8.8:* a line that is a list of objects, as `[{"id":"1"},{"id":"2"}]`, is set apart too. Spark's reader made a row of each object of it up to P8.8, rows that could not be told apart by their line, and none of an empty list.

They count against `quality.max_rejected_ratio` as any record set apart does. Fields that differ only in their case are one column, as below.

**A line of JSON is 1,048,576 characters at most**, counted as units of UTF-16, as a value of CSV is. Spark holds each line of a file of JSON whole, and a file that is one document of JSON written on one line, as a list exported minified, a line of some hundreds of megabytes, or a file in gzip that opens to one, would end its process for want of memory. So the lines of every file of a batch of JSON are looked at before Spark reads them, a buffer at a time, up to the first that is too long; and a file with one cannot be read, and stops its source or is skipped as the source says (`connector.on_unreadable_file`), under the word `line_too_long`, with the number of the line and never what it held: `its first line is longer than 1048576 characters (units of UTF-16), the longest that a line of JSON may be: it looks like one document of JSON, as a list written on one line, and not JSON Lines, one record to a line`. A line ends where Spark's reader ends it: at LF, at CRLF, and at CR alone. The look costs one more read of the bytes of each file, which was about 2% of the read of a batch of 256 MiB of JSON Lines, in clear or in gzip. Hadoop's reader of lines has a bound of its own (`mapreduce.input.linerecordreader.line.maxlength`), but it passes over a line that is that long, with a line of its log at INFO and nothing else, which would lose its records, so the engine does not set it.

**The columns of a batch are those of its files, by name, case aside, under the names that the source gave them** ([ADR-0025](../adr/0025-the-schema-policy-of-a-source.md) §6, §7). Spark and Delta tell the names of columns apart without their case, and no value is lost for its name. *Files of CSV with other headers* are read by groups, one for each header, each file with its own header checked, and joined by name: a column that a file does not have has nothing in its rows, which the schema policy then holds to the table. A file of no bytes, which has no header, is read with the first group. *The fields of JSON that differ only in their case*, as `id` in one record and `ID` in another, are one column, under the first spelling of the batch, or the table's where the table has the column, with the value of whichever spelling a record has; a record with both is set apart (`duplicate_field`), and inside an object nothing is told apart, since an object is kept as the JSON it was written as. *Files of Parquet of other schemas* are read by groups of one schema, and a column of two types has the wider where one is a widening of the other, within a struct, an array or a map as well; two that neither widens to the other fail the batch (4), whatever the policy says. *Changed with P9.9:* up to then, files of CSV with other headers, fields of JSON that differ only in their case and files of Parquet of two types each failed their batch. A header of CSV with a name twice, case aside, or with an empty name still fails its batch: Spark reads it under names of its own making, which no file then has. So does one with a name that no producer gave: a name with a NUL, which is how a file of UTF-16, which is not read, or a file with nothing but a byte order mark is read; and a name that starts with a byte order mark, which a file that has the mark twice keeps, since one is taken off. A column may be named `_metadata`.

**A file is read in the codecs of a list, and one in another cannot be read** ([ADR-0023](../adr/0023-a-file-that-cannot-be-read.md), as built in P12.5). A file says how it is decompressed, and neither its source nor the session does: a file of Parquet by the codec of each of its columns, in its footer, and a file of CSV or JSON by the ending of its name, in whatever case, as Spark finds a codec: by the endings of Hadoop's codecs, and by two that Spark adds, `.gzip` and `.zstd` (from P12.8, the engine asks Spark itself). So whoever leaves a file in a landing zone chooses which library of the classpath is given its bytes (`SparkFileCodecsContractSpec`). The engine looks at the codec first, by the name of a file of text and by the footer of a file of Parquet, which no codec is in, and gives no file in another codec to what decompresses it: such a file stops its source or is skipped as the source says (`connector.on_unreadable_file`), with `is in lz4, which its source does not read a file in` for why.

| A file of | Is read | And, if its source admits it |
|---|---|---|
| Parquet | not compressed, and in `SNAPPY`, `GZIP`, `ZSTD` and `LZ4_RAW` | in `LZ4` (`admit_codecs: [lz4]`) |
| CSV, JSON | not compressed, and under a name that ends in `.gz`, `.gzip`, `.bz2` or `.deflate` | under one that ends in `.lz4`, `.snappy`, `.zst` or `.zstd` (`admit_codecs: [lz4, snappy, zstd]`) |

What is read by default is decompressed by code with no known flaw that a file reaches: Hadoop's own gzip, bzip2 and deflate, in Java; Parquet's snappy, which asks of `snappy-java` the two calls that none of its advisories is in; `zstd-jni`; and aircompressor for `LZ4_RAW`. What is not: `LZ4` of Parquet and the ending `.lz4` are `lz4-java` 1.8.0, with a flaw in what it does with bytes that are not well formed that has no fixed version under its name ([the register of dependencies](../security/dependency-triage.md), T-06); the ending `.snappy` is Hadoop's codec, which a file of Parquet is not read by; and the endings `.zst` and `.zstd` are Hadoop's codec where its native library is, and where it is not, as in this build, a codec of Spark's own over `zstd-jni`. **`connector.admit_codecs` admits one for a source, on purpose**: it says that whoever writes the files of that source is trusted with the library that decompresses them, as the project's own generator is, or a producer inside the same boundary; a landing zone that others write to is not. It is a list of what is read and not of what is refused: a codec that a later Parquet or Hadoop brings is read by no source until it is added to the engine. `LZO` and `BROTLI` of Parquet name classes that the classpath does not have, and no source admits them.

**A file that cannot be read stops its source, or is skipped and recorded, as the source says** (`connector.on_unreadable_file`; [ADR-0023](../adr/0023-a-file-that-cannot-be-read.md)). A file cannot be read when Spark fails to read it alone, at each of three reads, as one cut short or that the process may not open; the second read is a second after the first and the third two seconds after that, within the budget of retries of the profile (`retries.budget`), so that a mount that is back within them is not taken for a file that cannot be read; or when the landing zone refuses it without opening it: a symbolic link out of the root, a link to nothing, a pipe or a device; or when its bytes are not of the encoding of its source (above); or, for a file of Parquet, when its footer cannot be read at any of three looks at it, since the footer says the codecs that the file is in and a file is given to Spark only once they are known (from P12.8). A batch whose read fails has each of its files read alone, to find them. A file that fails and then reads makes the run try again, as a failure that passes. A failure of the batch that no file has alone, as two files of Parquet with one column of two types, is not a file's.

- **`fail`, the default**: the run ends in 4 and names each file and why; the batch stays planned, and every run fails the same way until the file is written again, which the next run takes as a new file. A file that the landing zone refuses fails the listing, and nothing is planned.
- **`skip`**: the batch is given up, and each such file is recorded in the control plane as `FAILED`, with why (`processed_file`); the run ends well, and `run` plans again without them, in the same invocation, with a warning for each file skipped. A file that was skipped is taken again once it is written again, or touched: a file with another time is another file. A file outside the landing zone is planned, recorded, and never opened.

What is recorded of why is what Spark said of the file (the condition of its error and the type of its cause), or where its first byte that is not of its encoding is, never the text of an error nor a byte, which may hold what the file holds. A reprocess (`reprocess`) skips nothing: it reads files that an operator named, and one that cannot be read ends it in 4, whatever the source says. No file is passed over without a word, whatever the Spark settings of the profile say of such files (`spark.sql.files.ignoreCorruptFiles`).

A file is taken once, and is known by its name, its size and when it was last changed. **A file that is written again under the same name is another file, and is ingested again, whole, into Bronze**, as is one that is only touched: Bronze keeps what was received, and does not compare a file with another. The rows that the two have in common are then in Bronze twice, each with its batch, and it is Silver that keeps one of them, by `keys`. A producer that corrects a file writes a new one; one that appends to a file it already left makes its rows arrive twice.

**A file that changes while its batch is ingested costs one run, and does not stop its source.** `min_file_age` keeps a file out of a batch until it has gone unchanged for that long. That is a guess about its producer, and not a promise from it. If a file is written again, or removed, after its batch was planned and before it is read, nothing of the batch is written: the batch is given up, with the reason and the files that changed recorded with it in the control plane (`ingestion_batch`, `ABANDONED`), and the run ends in 3. The next run plans anew, and takes the file as it is by then, as a new file ([ADR-0018](../adr/0018-a-run-gives-up-a-batch-whose-source-changed.md)). A source whose runs often end so has a producer that is slower than its `min_file_age`: raise it.

A file with no record, empty or with a header alone, is recorded as taken and writes no row. It is nothing to its table either (below). The table of a source is made by its first batch that has rows.

<!-- fields: connector file -->
| Field | Takes | Left out |
|---|---|---|
| `connector.path` | The directory: a [path](#a-relative-path) relative to `landing.root` | required |
| `connector.format` | `csv`, `json` or `parquet` | required |
| `connector.pattern` | Which files of the directory, by their name: letters, digits, `_`, `-`, `.`, and the wildcards `*` and `?`. As `returns-*.csv` | every file |
| `connector.min_file_age` | How long a file goes unchanged before it is taken as complete: one that is still being written would be ingested cut short, and one that changes after its batch was planned costs a run. A [duration](#a-duration), `0s` to `1d`; `0s` is warned of | `1m` |
| `connector.max_files_per_batch` | The most files that one batch takes, `1` to `10000`. The rest are the next run's | `1000` |
| `connector.on_unreadable_file` | What a batch with a file that cannot be read comes to: `fail`, its run fails and names the file, or `skip`, the file is recorded as `FAILED` and the batch is made again without it. See below | `fail` |
| `connector.admit_codecs` | The codecs that a file of the source is read in besides those that every source of its format reads: a list of `lz4`, `snappy` and `zstd` for CSV and JSON, and of `lz4` for Parquet, which is read in the other two already. For a source whose files are written by someone trusted with what decompresses them. See below | none |
| `connector.csv.delimiter` | For CSV: what separates the values of a record, one character. See above | `,` |
| `connector.csv.quote` | For CSV: what a value is quoted with, one character | `"` |
| `connector.csv.escape` | For CSV: what a quote inside a quoted value is written after, one character; the quote, for a quote written twice | `"` |
| `connector.csv.encoding` | For CSV: `UTF-8`, `ISO-8859-1` or `windows-1252` | `UTF-8` |

Rules about several fields of a source:

- **A kind of connector loads in its own ways.** `jdbc` by `full` or `incremental`, `file` by `new_files`.
- **Silver needs keys**: with `targets.silver`, `keys` is not empty.
- **Each layer has a table of its own.** The Silver table is not the Bronze table, nor inside it, nor around it.
- **`key_reconciliation` is for incremental loads**, and `deletes` needs `targets.silver`: deletes are marked in Silver.
- **A mask, a type and a format need `targets.silver`** to be applied in, and a format needs a type that is `date` or `timestamp`.
- **A key is not under `redact`, and the watermark column has no mask.** A key with nothing in it tells no row from another, and a key under `hmac` is a key still. The value of the watermark column is the order of a row in Silver, which is kept as it is.
- **The column of `deleted_flag` is a `boolean`, a `date` or a `timestamp` in Silver**, where the source declares its type: a boolean marks a row by `true`, and the other two by having a value. A column that declares no type has that of Bronze, which a run sees.
- **Silver names every column in `snake_case`**, by its name alone: `OrderId`, `orderID` and `order-id` are `order_id`, `HTTPStatus` is `http_status`, and `_id` stays `_id`. The configuration names a column as Bronze has it, everywhere. Two columns that the file names and that come to one name in Silver are refused, each with the other, and so is one that comes to a name of the engine's, as `_isDeleted`: the way out is a rename in Bronze (`schema.renames`). The columns that no file names are seen by a run.
- **With `targets.silver.columns: declared`, a column that the table is partitioned by is a key, or is named under `columns`**: Silver would not take it otherwise. `_source_id` is always there.
- **The columns that the engine adds to every row are not the source's**: `_run_id`, `_batch_seq`, `_ingested_at`, `_source_file`, `_source_file_size`, `_source_file_modified_at`, `_source_id` and `_rescued_data`, and those that it adds to every row of Silver, `_source_order`, `_bronze_version`, `_is_deleted` and `_deleted_at`; case aside, since Spark tells column names apart without it. None of them is a key, a watermark, the column of `deleted_flag`, a column under `columns`, or the new name of a rename. `targets.silver.partition_by` may have `_source_id`, written so: it is what a table that several sources merge into is partitioned by. A source whose data has a column of one of those names renames it (`schema.renames`, whose old name may be one); otherwise its run fails, and names the column.

## How values are written

Each of these is an allow-list: what is not in it is refused, with the character that is in the way named by its code. An error does not repeat the text it refuses.

### A name

Of a column, a table, a schema or a role. A letter of ASCII or an underscore, then letters, digits and underscores, 63 bytes at most: `order_id`, `_source_id`, `Orders`.

- Case is kept. Names are always quoted when they are used, so `Orders` and `orders` are two names.
- A name that needs quotes to be one, with a space or a hyphen, is refused.
- A table is a name, or a schema and a name: `orders`, `public.orders`. No more than one dot.

### A type

What Silver gives a column: one of `string`, `boolean`, `int` (32 bits), `long` (64 bits), `double`, `decimal(p,s)`, `date` and `timestamp`, in lower case.

- `decimal(p,s)` says how many digits a value has, 1 to 38, and how many of them are after the point, no more than it has: `decimal(12,2)`.
- In a mapping that is written between braces a comma parts two fields, so a decimal goes between quotes there: `{ type: "decimal(12,2)" }`.
- A type is no type as Spark writes it, and no expression: what a value needs beyond a type and a format is a rule of whoever uses the data.

**A value is of a type where it is written as the type is** ([ADR-0028](../adr/0028-the-silver-of-a-source.md) §10). A value that is there and is no value of the type of its column sets its row apart, whole, into the quarantine of Silver of its source, with each such column and its type and with no value (`failed_cast`). Nothing in a column stays nothing, and fails no cast. From a column that is text in Bronze, with any spaces around the value left out:

| Type | A text is a value of it where it is |
|---|---|
| `string` | Any text, kept as it is, spaces and all |
| `int`, `long` | Digits, with a sign or none, in the range of the type: `12`, `-12`, `+5`. Not `12.0`, `1e3` nor `1,000` |
| `double` | Digits with a point or none, and an exponent or none: `1.5`, `-.5`, `1E-3`. The nearest double that there is, and never infinity nor what is no number: a number too large for a double is no value of it |
| `decimal(p,s)` | A number written as a double is, rounded half up to the `s` digits after its point, as a database does when it takes one: `12.345` is `12.35`. One with more digits before the point than the type has is no value of it |
| `boolean` | `true`, `t`, `yes`, `y` or `1`; `false`, `f`, `no`, `n` or `0`; in any case |
| `date` | `2026-03-05`, or what its format says |
| `timestamp` | `2026-03-05T10:20:30`, or with a space in place of the `T`; with a fraction of the seconds or none, to the microsecond; and with `Z` or an offset (`+02`, `+0200`, `+02:00`) or none, which is UTC. With no seconds, `2026-03-05T10:20`, and then with no offset. Or what its format says |

- The digits are those of ASCII, and a value is the whole of its text: `12,5`, `1.5d`, `2026`, `2026-03-05 and more` and an hour alone are values of no type, though a cast of Spark's takes some of them.
- From a column that has a type in Bronze, a value is given another type only where it is the same value still:
  - a whole number, as a whole number of another size, where it is in its range; as a `double`; and as a `decimal`, where it has no more digits than the type;
  - a number with a point, as a whole number where nothing is after its point (`12.0`, and not `12.7`), as a `double`, and as a `decimal` rounded to its scale;
  - a date as a `timestamp`, the first moment of its day in UTC; a timestamp as a `date`, the day that it is of in UTC; a timestamp with no zone as one of UTC;
  - and as `string`, what is written one way: a whole number, a decimal, a boolean and a date.
- No other pair has a value: no number is a boolean, a date or a moment, a double and a timestamp are written as text in more ways than one, and a struct, an array, a map and bytes are what they are. A source that declares such a type is refused when it is run into Silver, before a row is read (4), with both types; and so is a `format` for a column that is no text in Bronze.

### A format of a date or of a time

How the text of a `date` or of a `timestamp` is written, 64 characters at most: `dd/MM/yyyy`, `yyyyMMdd`, `yyyy-MM-dd HH:mm:ss`, `yyyy-MM-dd'T'HH:mm:ss.SSSXXX`, `MM/dd/yyyy hh:mm:ss a`.

| Letters | Read as |
|---|---|
| `yyyy`, `yy` | The year. One of two digits is of this century |
| `M`, `MM` | The month, as a number |
| `d`, `dd` | The day of the month |
| `H`, `HH` | The hour of the day, 0 to 23 |
| `h`, `hh`, with `a` | The hour up to 12, and `AM` or `PM` |
| `m`, `mm` | The minute |
| `s`, `ss` | The second |
| `S` to `SSSSSSSSS` | The fraction of a second, by its digits |
| `X` to `XXXXX`, `x` to `xxxxx` | The offset from UTC, as `java.time` reads each: `X` takes `Z` for none |

- The letters are those of `java.time`, which Spark reads a pattern with, and fewer of them: a format is of numbers. No name of a month, and no name of a zone, which are text of a language.
- Anything that is no letter of ASCII is read as it is written: `-`, `/`, `:`, `.`, a space. A letter that is read as it is written goes between single quotes, as `'T'`, and so do `[`, `]`, `{`, `}` and `#`. A quote is written twice.
- A format has a year, a month and a day, each once. An hour is written one way: `H`, or `h` with `a`.
- A text is read by its format and by nothing else: with a format, one written as ISO 8601 writes it is no value, unless that is what the format says. A field of one letter takes one digit or two, and one of two letters takes two; a fraction takes as many digits as it has letters, or fewer; and an offset is written as its letters say (`X` is `+02`, or `+0530` where it has minutes; `XX` is `+0200`; `XXX` is `+02:00`).
- A text with no offset is of UTC. A `date` whose format has an hour is the day of its moment in UTC: one written at `+02:00` an hour after midnight is of the day before.

### A relative path

Of a table under the lake, or of a directory under the landing root. Segments separated by `/`; a segment starts with a letter or a digit and goes on with letters, digits, `_`, `-`, `.` and `=`: `bronze/sales/orders`, `raw/dt=2026-11-17`.

- No `/` in front, no scheme, no `..`, no backslash, no `%`: a path never leads out of its root.
- No segment starts with `_` or `.`: those names are hidden to Spark and Delta, and `_delta_log` is the log of a table.
- One way to write it: no `/` at the end, no empty segment.

### A root

Of the lake, or of the landing zone. `file:///absolute/path` or `s3a://bucket/prefix`, with segments as those of a relative path.

- `s3://` and `s3n://` are refused: another scheme for the same bucket would be another key for the same table.
- No user, no password, no query.
- A lake that is reached through a symbolic link is one table under two names to whoever reads only text. The LogStore resolves the link when it makes the key that commits are coordinated under.

### A duration

A whole number and a unit: `500ms`, `30s`, `10m`, `2h`, `7d`.

- The unit is not optional: a bare `30` is refused, since nobody knows what it was meant in.
- Lower case alone, no sign, no fraction, no space, no zeros in front, and ten years at most.

### A moment

A date, a time of day and a zone, as ISO 8601 writes them: `2026-01-01T00:00:00Z`, or `2026-01-01T01:00:00+01:00` for the same moment.

- The zone is not optional: a moment without one would be read in the zone of whichever machine reads it. A date alone is refused for the same reason.
- Seconds always, and at most six digits after them: PostgreSQL keeps microseconds, and rounds the rest.
- From `1900-01-01T00:00:00Z` to `9999-12-31T23:59:59.999999Z`. It is stored in UTC: the two above have one hash.
- In quotes, or without: it is text either way.

### A reference to a secret

Where a secret is, never the secret: `env:NAME` for an environment variable of the process, `file:/absolute/path` for a file, such as a mounted Docker secret.

- A file is read without the line break at its end. A variable that is empty is not set.
- Text where a reference belongs is not read at all, and no error repeats it: it is most likely the secret.

## YAML, as it is read here

A file is one YAML 1.2 document, read by the JSON schema.

| Written | Is |
|---|---|
| `true`, `false` | a boolean |
| `yes`, `no`, `on`, `off`, `True` | text |
| `null`, or nothing after the colon | no value: the default of the field is taken |
| `~`, `Null` | text |
| `"null"` | the text `null`, which is a value of `schema.on_missing_column` |
| `3`, `0.01` | a number |
| `007`, `0x1F`, `2026-11-17`, `${HOME}` | text |
| `.inf`, `.nan`, `1.` | an error: a number that JSON does not have |
| `<<` | a key like any other, not a merge |

What is refused, each with its line and column:

- a document over 256 KiB, nesting beyond 32, more than 8 aliases, an alias without its anchor;
- any tag, `!!str` included;
- a key twice in one mapping, or a key that is not a plain value;
- no document, or more than one.

And a field that the model does not have is an error, with the field that was probably meant: a misspelt `watermark` does not become a full load that nobody asked for.

## Rules about several sources

They are applied to the sources that are valid by themselves.

- **An id belongs to one source**, and a source is in the file of its name.
- **A table has one layer.** What one source writes as its Bronze table, no other writes as its Silver table.
- **No table is inside another.**
- **Two file sources do not read one directory**, whatever their patterns, and disabled sources too: each would ingest its files. A directory inside another source's is allowed, since neither lists the other's.
- **A Silver table that several sources merge into** is partitioned, the same way by all of them, and each of its partition columns is one of the keys of each source or is `_source_id`. That column is the engine's own: it is part of every key without being written in one. A table that one source writes is partitioned as that source likes, and several sources may append to one Bronze table as it is.
- **A column of a Silver table that several sources merge into has one type.** A column is the same column by its name in Silver, and its type is what each source says of it: text under `hmac`, and otherwise its `silver.type`. Two sources that say two types are refused, each with the other: a table has one schema, and a type that is not that of the table needs another table. The format is each source's own, and two sources that write their dates in two ways give one column of dates. A column of which a source says neither a type nor `hmac` has the type of Bronze, which a run sees.
- **A column under `hmac` needs `masks.hmac_key` in the profile.** Every source, the disabled too: the key is the profile's, and is asked for when a run of such a source starts.

## Validating

```bash
sbt "cli/run validate --profile conf/app/local.yaml --sources conf/sources"
```

It reads the profile and every source and says everything that is wrong in them. It opens no connection and looks no name up, so it runs anywhere, in a moment, with every database down.

| Exit code | The configuration |
|---|---|
| 0 | is valid. Its warnings are on the error stream, and its sources on the output, each with the hash it would run with |
| 4 | is not valid. Every error is on a line of its own, as `file: field problem` |
| 64 | was not looked at: the command line is not one |

The whole table of exit codes is in the [discovery](../architecture/00-architecture-discovery.md), §14.1.

Validation has two stages, and each says everything it finds. The rules about several fields need every field to be right, and the rules about several sources need each source to be valid: a mistake of the second kind is said once those of the first are gone.

## The version of a configuration

Every run of a source records the hash of the configuration it ran with: the SHA-256 of the profile and the source, written one way.

- **What is hashed is what ran**, with every default. The order of the keys of a file, its comments, `120s` for `2m`, a default written out: none of them changes the hash.
- **The profile is in it.** The same source in another lake did not run with the same configuration.
- **The content is stored once for each hash**, and it is a configuration: read back, it gives the same profile and the same source. It holds where each secret is, and no secret.

A change to a source that what is already ingested cannot follow is a **breaking change**. It is found by comparing the configuration of the last run with the one of now:

| Changed | What would go wrong if the source simply ran on |
|---|---|
| `lake.uri` | Every table of the source is in another place, and its state says what was written to the old one |
| `targets.bronze.table`, `targets.silver.table` | The table is another, and what was written is in the old one |
| `targets.silver.partition_by`, for the same table | A table is partitioned one way, and it already is |
| `keys`, while Silver is merged into | The rows in Silver were merged by the old key. The same columns in another order are the same key |
| `load.mode`, while Silver is merged into | Whether a batch is the whole of its source says which rows Silver marks as deleted, and the rows in it were made the other way |
| `deletes`, while Silver is merged into | The rows in Silver were marked the other way, or not at all |
| `columns.<name>.silver.mask`, `.type` or `.format`, while Silver is merged into | The values in Silver were written the other way: under another mask or none, with another type, or read by another format |
| `targets.silver.columns`, and with `declared` which columns are named, while Silver is merged into | Silver takes other columns, and the rows in it were made with those of before |
| `load.watermark.column` | The watermark that is stored is a value of the old column, and so is the order of each row in Silver |
| `connector.table`, the database of `connector.connection.url`, or `connector.type`, for an incremental load | The watermark that is stored is of what was read before: going on from it would skip rows without a word |

- What only says how a database is reached is no breaking change: the role, the reference to the password, TLS, the timeouts.
- Nor is `load.watermark.start`: it starts a source that has no watermark, and after that bounds only what `lookback` reads again.
- A source that gives Silver up breaks nothing that was done, and one that goes from a watermark to full loads breaks nothing of Bronze. A full load reads from wherever it likes.
- **A run of a source with a breaking change is refused**, as a failure that running again does not mend (exit code 4), before anything is planned, read or written. It says each change, and the hash of the configuration that the source last ingested with, whose content is in `control.config_snapshot`: with that configuration the source runs on.
- **A run into Bronze is refused for what Bronze cannot follow**: `lake.uri`, `targets.bronze.table`, `load.watermark.column` and, for an incremental load, where the rows come from. `keys` and the table of Silver change nothing of what was ingested, and do not stop it.
- **A run into Silver is refused for what Silver cannot follow** ([ADR-0028](../adr/0028-the-silver-of-a-source.md) §13, P10.10): the rows that it has were made of Bronze by the part of the configuration that changed. That is every row of the table above from `targets.silver.table` to `load.watermark.column`, and also `lake.uri` and `targets.bronze.table`, since Silver reads Bronze by the versions of that table, and the name that `schema.renames` gives the watermark column in Bronze, since the value of that column is the order of a row in Silver and the rows that Bronze has under another name have nothing under the new one (from P10.12; [ADR-0030](../adr/0030-a-batch-is-finished-under-the-configuration-it-was-planned-under.md) §3). What one of the two configurations says nothing of counts: a column that had no mask and has one is a change. The way on is `reset-state --layer silver`, after `abandon-batch --layer silver` where a batch of Silver is planned, and Silver is made again from Bronze. Where no other source of the configuration names the table of Silver, disabled ones among them, the rebuild overwrites the whole table, with the types and the partitioning of now, and is refused where the table has rows of another source; where others name it, it overwrites the rows of its source, and another type of a column or another partitioning is refused, with another table of Silver for those sources as the way on.
- **What lets a breaking change through is `reset-state`**, an operator's command with a reason ([ADR-0021](../adr/0021-operator-actions-and-backfills.md) §3): the watermark of the source is set (`--watermark`), forgotten (`--forget-watermark`) or kept (`--keep-watermark`), and the configuration that the command is given is the one that later runs are compared with. The refusal of a run names the command. A watermark kept across another Bronze table or another watermark column is warned of, each with its risk: the history stays in the old table until a backfill or a reprocess reads it into the new one.
