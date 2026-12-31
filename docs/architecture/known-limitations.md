# Known limitations

What the framework does not do, what it is shown to do on one machine alone, and where what it does has a limit that is known. Each line says what the limit costs and what would close it.

This is a selection, the limits that change what somebody can rely on. The whole register, with every item that a phase found, decided or left open and the phase that closes it, is [§20 of the discovery](00-architecture-discovery.md#20-verification-items-facts-to-confirm-in-code-with-the-phase-that-closes-them); what the security of a deployment accepts is in [the threat model](../security/threat-model.md#what-is-accepted-in-one-place).

## Out of scope

| Not done | Why, and what there is in its place |
|---|---|
| **Gold**: joins between sources, aggregates, rules of a business | It is the logic of each use, and an ingestion framework that has it is no longer generic ([ADR-0008](../adr/0008-layer-responsibilities.md)). Silver ends at one row for each key of a source |
| **Streaming**, and change data capture | Batch alone. An incremental load reads by a column of the source, and does not see a delete: a full load marks the keys that its last snapshot lacks, and `reconcile-deletes` compares the keys as often as it is run ([ADR-0009](../adr/0009-delete-detection.md)). CDC from a replication slot is an extension (E8) |
| **The history of a key** | Silver has the state of each key now. Its versions over time (SCD2), and exact versions of a table for reproducible snapshots, are an extension (E7) |
| **A REST connector** | Files and JDBC are built. A new kind of source is a connector and no change to the engine, and this one is an extension (E6) |
| **A scheduler, a server, a UI** | A run is a process with an exit code, for whatever schedules it. What happened is read by SQL, from views |
| **A catalog** | Tables are addressed by path under the lake of the profile ([ADR-0011](../adr/0011-storage-profiles.md)) |
| **Lineage of a column, and metrics outside the control plane** | Lineage is of a row, a batch and a version of a table. The numbers of a run are rows and views of PostgreSQL: OpenLineage, Prometheus and OpenTelemetry are extensions |
| **Rules of data quality** | A batch checks that it can be read, that its schema is what its policy allows and how much of it was set apart, and nothing of what its values mean. Declarative rules in Silver are an extension (E9) |

## Shown on one machine alone

Everything is built and tested with several processes on one machine, Spark in local mode and a lake on a local disk. The design keeps nothing that correctness needs in one JVM, on one machine or by one clock of a client ([ADR-0011](../adr/0011-storage-profiles.md)), but these are not built, and nothing here claims them:

| Not built | What it needs | Phase |
|---|---|---|
| **Object storage** (`s3a://`) | The step of the LogStore that publishes a commit is written for a local file system, by a hard link ([ADR-0015](../adr/0015-hard-link-publish-on-local-file-systems.md)); the one for `s3a://` is to be written and held to the same stress runs. `file://` is a lake for one machine only | E1 |
| **A Spark cluster** | Each executor needs the secret of a source and a route to the coordination database, and its JVM set to UTC, which `run` does for its own process alone | E1 |
| **Two clusters, or a cloud** | The PostgreSQL of the coordination is what says which writer has a version of a table: it needs high availability with synchronous replication. A replica that is promoted without the last entries would let two writers take one version | E2 |
| **Performance at a size** | The volumes are of gigabytes. A cost was measured where a decision needed a number (the encryption of the local disk, the staging of Silver, a bounded read), and nothing is tuned: partitioned JDBC reads, the files that a `MERGE` writes again, Z-order | E3 |
| **A release** | The commands are run through `sbt`. There is no jar of the application nor an image | E4 |

## Limits of what is built

### Coordination and recovery

| Limit | What it costs | What would close it |
|---|---|---|
| **A control plane that is lost, with no copy later than its tables**, cannot go on in those tables | The run is refused before it plans, and says so: the source is given tables of its own, read from its start, and the old ones are left without maintenance ([the runbook](../runbooks/align-epochs.md)) | A command that makes the state of a sequence again from its table: designed, a phase of its own (E12) |
| **The schemas are migrated with every run stopped**, and `migrate` sees only the runs that hold a lease | An operator stops every process before `migrate`. A process that holds no lease at that moment and goes on after it is refused by the version of `control`. By that of the coordination it is refused only if its build reads that version with each epoch that it announces and each version that it claims, which the builds from the close of P12 do: V7 itself, and a process of a build before, are not guarded ([ADR-0036](../adr/0036-the-epochs-of-another-control-plane-are-taken-up.md), Consequences and As built P12.8) | None: it is the rule. A migration after V7 waits for the claims in flight and is waited for by those after it |
| **A lease runs out by the clock of PostgreSQL**, and a run counts its own by a clock that stops while its machine sleeps | A run may work for a while with a lease that it has lost. It commits nothing: every commit names its epoch, and one of a lease that was taken over is refused ([ADR-0006](../adr/0006-source-leases-with-epoch-fencing.md), [ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md)) | Nothing: the epoch, and not the time, is what makes it safe |
| **A run that died and that nothing takes over holds back the vacuums of its table** | `vacuum` ends in 3 and says how that run is ended: by a run of its source, or by giving its batch up ([ADR-0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md)) | An operator does what the message says |
| **A vacuum whose process is stopped inside Delta, before its `VACUUM` reads its clock**, for longer than half of `vacuum.guard_margin`, deletes by a later moment than the one that it looked for the runs in flight with | A run that started in that time before the horizon, and so has been in flight for nearly as long as the table keeps a file, is not counted: a file that it wrote and has not committed may be deleted, and its commit then names a file that is not there ([the guide](../operations/running-a-source.md#a-file-of-bronze-that-is-gone)). It takes a table that keeps its files for little more than the margin, and a pause of minutes at one point of one command ([ADR-0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md) §4) | Giving Delta the clock of the vacuum, which is code of the engine in a package of Spark; not built |
| **A batch left planned whose commit its table no longer keeps in its log, and that no saved state names, stops its source** | The run is refused (4) and names `recover-state`, which is not built yet: the way on until then is tables of their own for the source. It takes a batch whose rows were written and never committed in the control plane, left so for longer than the table keeps its log (thirty days, unless the table says otherwise), with no vacuum meanwhile ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §8) | `recover-state` (E12, its second part): no version is tagged before it |
| **A table ahead of its control plane, or with a state that another control plane saved, stops its source** | The run is refused before it plans (4) and names `recover-state`, which is not built yet. A `reset-state` does not take such a table either. Until then the ways on are the control plane that wrote the table, or tables of its own for the source ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §7, As built) | `recover-state` (E12, its second part): no version is tagged before it |
| **A table that was lost, replaced or put back from a copy stops its source until an operator resets its state** | The run is refused (4), with what the table has, what the control plane wrote to it, and the command. In 1.0.0 the run went on, and the rows between were in no table ([the guide](../operations/running-a-source.md#a-table-that-is-not-as-its-control-plane-left-it)) | Nothing: somebody decides what is read again |
| **A `RESTORE` of a table of the engine is refused** | The LogStore gives it no version: it would take back the rows of a table and neither its batches nor its saved states. A table that is to go back to a version is loaded again from its source | A command that restores a table with its state (E14) |
| **A backfill whose table was lost is never completed** | Its range is read again under another id, and the first one stays in the control plane as it was, not complete | Open |
| **A failure that starts inside Delta Kernel while a saved state is read or said is given no class** | The run, or the `reset-state`, ends in 70 and is not tried again within its budget; asked again, it goes on. No test makes Kernel fail so, and no class is guessed ([ADR-0022](../adr/0022-the-classification-of-failures-and-the-retries-of-a-run.md)) | Open: a fact of what Kernel throws, and a class for it |
| **Two control planes that write one lake at once are not supported**, and what each wrote before it was stopped stays | A run does not take the batch of another control plane for its own, in a table of Bronze or of Silver, in the quarantine of either, or in the staging of a batch of Silver: it ends in 4 with its batch planned. But the records that the other set apart under the same number may be in the quarantine already where the batch of this one sets none apart, and so never looks at it: they stay there as records of a batch that this control plane committed without them. And Silver reads a table of Bronze by its versions, whoever committed them: the rows that the other wrote to Bronze, which the run of this one into Bronze does not take, are read by its next run into Silver ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md) §8, As built E12) | One control plane for a lake. A look at the quarantine by every batch would cost each a read of a second table |
| **Giving a batch up and running its source again are two commands** | `abandon-batch --source <id> --batch <n> --reason "<why>"`, and then `run --source <id>`. On purpose: whoever gives a batch up looks at what it left before the source runs again | Not planned |
| **PostgreSQL is killed as a process in the tests, and never by a loss of power** | What PostgreSQL acknowledged and had not synced is not tried | A test on machines that can be cut off (E1 at the earliest) |

### Loading

| Limit | What it costs | What would close it |
|---|---|---|
| **A watermark that is a `timestamp` without a zone, written in another zone than UTC**, loses rows without a word | The column is taken as UTC. The connector warns of such a column at every plan, and [the reference](../configuration/reference.md) says what to look at ([ADR-0020](../adr/0020-the-watermark-of-an-incremental-load.md)) | A column with a zone in the source |
| **A row whose watermark is `infinity`, or null, is in no window** | It is never ingested. A column that may be null is warned of at every plan | A value that a column of the time of a change has no reason to hold |
| **A change committed later than the margin of its source, with a moment before it**, is read only if the source has a `lookback` | The margin and the lookback are each source's to set, against how long its transactions stay open ([ADR-0020](../adr/0020-the-watermark-of-an-incremental-load.md)) | CDC (E8) |
| **The commit of a batch that changes very many columns of its table says how many, and not which** | The commit says what its rows change of the schema and the state of its sequence in one line, of which 64 KiB are read back. A change that does not fit, about 1,500 columns of short names added, widened or missing at once, or some hundreds of long ones, is said by its counts, with the state whole, and the batch is written; so is each batch of a source of a shared table of Silver that lacks very many columns of the others. Which columns they were is read from the schema of the table at that version and at the one before. Only a state that would not be read back is refused: a watermark of more than 64 KiB, or nested deeper than eight levels ([ADR-0037](../adr/0037-the-state-of-a-sequence-is-kept-in-its-table.md), As built E12) | — |
| **Fields of an object of JSON that differ only in their case** lose a value when the object is read as a struct | One of the two values, without a word | The typing of an object of JSON, a candidate for later |
| **Parquet compressed with `LZ4`, and files ending in `.lz4`, `.snappy`, `.zst` and `.zstd`**, are refused as files that cannot be read | The source admits a codec on purpose (`connector.admit_codecs`), with the risk that the guide says ([ADR-0023](../adr/0023-a-file-that-cannot-be-read.md)) | The upgrade of Spark and Delta, a phase of its own |

### Silver

| Limit | What it costs | What would close it |
|---|---|---|
| **Personal data is known by what the configuration declares** | A column that nobody declared `pii` reaches Bronze and Silver with no mask ([ADR-0028](../adr/0028-the-silver-of-a-source.md)) | A classification that is not the engine's to make |
| **Masks, types and names are of the columns of the first level** | A struct keeps its fields as Bronze has them | — |
| **A `MERGE` writes again the file of a row that it was given and does not change** | Late data and the images that a lookback reads again cost the files of their keys, though no row changes and none is counted | Deletion vectors, measured before and after (E3) |
| **A range merged into a table of very many columns takes minutes** | A `MERGE` compares every column of a change with that of its row, and Delta copies that condition into each column that it writes: the plan of the statement grows with the square of the columns. The command `run --layer silver` over a range of three rows, a process of its own with a heap of 1 GB, on one machine: 28 seconds with 100 columns, 58 with 1,200 and 198 with 3,000, some 25 of each the start of the JVM and of Spark; with 6,000 it had not ended after eight minutes. The time is of the statement and not of the rows: a small batch pays it whole. The first batch of a source, a rebuild, compares nothing (33 seconds with 1,200 columns, 49 with 3,000). Until E12 such a table could not be merged at all (the discovery, §20) | A hash of each row kept with it, as an option of a source, measured first (E11, the first task after E12) |
| **A small batch of Silver takes about two and a half seconds**, whichever way it keeps its rows | A floor for each batch, measured on one machine | E3 |
| **What Silver set apart is not processed again** | A row that did not cast stays in the quarantine of Silver, for the time that its source keeps one: no command takes it into Silver once its cause is mended. Today: a value mended at the source comes into Silver with the batch that brings it, and a type or a format mended in the configuration is a change that Silver is made again for (`reset-state --source <id> --layer silver --reason "<why>"`, and then `run --source <id> --layer silver`), which reads every row of Bronze again, those that were set apart among them | With the rules of validity (E9), which change what a row is set apart for |

### Deletion

| Limit | What it costs | What would close it |
|---|---|---|
| **A row that `erase` deleted is in the files of its table until the vacuums after** | For as long as the table keeps a file, and its log an entry: the view `deletions` says until when, and what to run ([ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)) | Nothing: it is how Delta deletes |
| **A column that is said to be of a person late has its least and greatest values in the log of its tables, for the files of before** | The batch after the change keeps no statistics of it, and the files of before keep theirs until they are written again: `compact --source <id> --layer bronze` for Bronze, `reset-state --source <id> --layer silver --reason "<why>"` and `run --source <id> --layer silver` for Silver, and then `vacuum` of each layer ([the guide](../operations/running-a-source.md#a-column-that-was-said-to-be-of-a-person-late)). A file of Bronze of a gigabyte or more, or alone in what is compacted, is written again by no command but an erasure of a row of it. [Below](#whether-a-table-of-bronze-has-a-file-that-no-command-writes-again), how to tell whether a table has one | Accepted for 1.0.0 (*decided 2026-12-26*). A command that writes the statistics of the files of a table again, with no row moved, would close it. Delta has a method for it (`StatisticsCollection.recompute`), which was not tried here; not built (§20, E13) |
| **`erase` reaches the lake, and not the source nor its landing zone** | Whoever owns them erases them first, or the next run brings the rows back ([the runbook](../runbooks/gdpr-erasure.md)) | — |
| **A process that is killed leaves its directory on the local disk** | Disk, and not data: what Spark wrote there is encrypted under a key that the process had in memory alone | A procedure of the operator, in [the guide](../operations/running-a-source.md) |

#### Whether a table of Bronze has a file that no command writes again

It is read from the directory of the table, on a lake of a local disk, by the time and the size of its files, and from its log. Run by hand on 2026-12-26 on the table of a test (that of `CompactionSpec` "a compaction of Bronze writes again the files that keep the statistics of a column that came to be of a person": two batches, the batch after the column was said to be of a person, and then `compact`), from the directory of the table. No test holds these commands.

The files that were written before the column left what the table says, by the moment at which the batch after the change ran:

```text
$ find . -name '*.parquet' -not -path '*/_delta_log/*' -not -path '*/_change_data/*' ! -newermt '2026-12-26T12:29:16Z'
./part-00000-89ff024c-9b28-4688-8f95-496bdb521720-c000.snappy.parquet
./part-00000-79d91d11-ae24-4d75-81e7-4d7963850825-c000.snappy.parquet
```

They are the files of the two batches of before. It gave the same two before the compaction and after it: a compaction deletes no file, and after it they are of the table no more, and wait for a vacuum. What tells one from the other at once is the log, which names each file that the table has no longer:

```text
$ grep -h -o '"remove":{"path":"[^"]*"' _delta_log/*.json
"remove":{"path":"part-00000-89ff024c-9b28-4688-8f95-496bdb521720-c000.snappy.parquet"
"remove":{"path":"part-00000-6c38c799-5f0b-4afb-bef5-9ad415372f5a-c000.snappy.parquet"
"remove":{"path":"part-00000-79d91d11-ae24-4d75-81e7-4d7963850825-c000.snappy.parquet"
```

Both files of before are there, with that of the batch after: the compaction took the three, and this table has no file that keeps the two values. **A file that the first command lists and the second does not is of the table as it was written, and keeps them.** A path of the log is as the table has it, from its directory, the partition of a source in it where the table has one. The log names a file so for as long as it keeps the commit that took it away; once a `vacuum` has run past the time that the table keeps a file for, what the first command lists is of the table.

With the size, the first command lists the files that no compaction takes, of which this table has none:

```text
$ find . -name '*.parquet' -not -path '*/_delta_log/*' -not -path '*/_change_data/*' ! -newermt '2026-12-26T12:29:16Z' -size +1073741823c
$
```

### Security and operation

| Limit | What it costs | What would close it |
|---|---|---|
| **The operator is not authenticated** | Who asked for an action is what the command was told, and whoever can run a command can run any ([ADR-0021](../adr/0021-operator-actions-and-backfills.md)) | The access control of the machine and of the database, which are the deployment's |
| **Spark's UI is off, and one advisory of a dependency is accepted only while it is** | A profile that says `spark.ui.enabled: true` shows the plans and the settings of a run to whoever reaches its port, and brings into reach the library that a filter of that UI reads a token with (`jjwt`, GHSA-j78m-9g88-c867, which no version fixes yet: T-09 of [the register](../security/dependency-triage.md)) | The deployment that turns it on looks at that advisory again first, and keeps the port to itself ([the threat model](../security/threat-model.md)) |
| **The settings of Hadoop that a profile gives a session are not reviewed** | The engine sets, in every session, the settings of Spark SQL, of Spark's core and of Delta with which a read passes over what it cannot read, or a vacuum deletes a file of its table, and refuses them in a profile ([the reference](../configuration/reference.md) has each). They were looked for among the settings of Spark and of Delta. Those that a profile says under `spark.hadoop.`, which Spark hands to Hadoop's file systems and to the readers of Parquet, were not: but for those of the LogStore and the credentials, which are refused, a profile may say any, and none is known to change what a run reads or deletes, nor known not to | A reading of the settings of Hadoop and of Parquet as that of Spark's and Delta's was (not planned: a profile is the deployment's, and it says none of them unless it means to) |
| **The error output of a command has lines of text among the lines of JSON of its log** | Whatever reads the log tells the two apart, as [the guide](../operations/running-a-source.md#where-a-command-logs) does with `jq` | — |
