# Threat model

What can go wrong with the data, the secrets and the tables that the engine handles, who could make it go wrong, what stops them, and what does not. It is written of what is built ([ADR-0013](../adr/0013-application-security-baseline.md) §5), and it says so where something is not: a control here names the code that is it and a test that fails without it, and what is accepted names when it was decided and where it is recorded.

| | |
|---|---|
| As of | **2026-12-23**, the close of P12.5 |
| Deployment that it models | One machine: the commands of the engine as batch processes in Spark local mode, the lake and the landing zone on its file system, PostgreSQL beside them |
| What it does not model | A cluster and object storage (E1): [what is left to them](#what-a-cluster-changes) |
| Reviewed | With [the register of dependencies](dependency-triage.md), next on **2027-03-23**, and whenever one of [these](#what-would-change-this-model) happens |
| Depth | A brief model for a project of one author: no formal method, no penetration test (discovery §11, *Enterprise*) |

Each threat has one of four ends:

- **Closed**: a control of the engine, and a test that fails if the control is taken away.
- **Reduced**: a control that narrows it, and what is left said beside it.
- **Accepted** (decided, with its date): nothing of the engine stops it; why that is tolerable here, and what an operator does about it.
- **Not the engine's**: of the machine, the database or the organisation around it. [The guide](../operations/running-a-source.md#what-a-deployment-is-to-keep-closed) has what a deployment is to keep closed for the rest to hold.

## What is protected

| Asset | Where it is | Why it matters |
|---|---|---|
| The rows of a source, as it has them | Bronze; the quarantines; the staging of a batch of Silver; the local disks of a process while it runs; the landing zone, which is the producer's | Personal data before any mask. Bronze is faithful to its source by design: who reads Bronze reads everything |
| The rows of Silver | Silver | Personal data where a column was not declared, or under a mask that is a pseudonym |
| The secrets | The environment of the process, or files that it reads: the passwords of the roles of PostgreSQL and of each source, and the key of the masks | A password of `ingest_control` is the audit trail; the key of the masks turns every token back into a guess that can be checked |
| The control plane | Schema `control` of PostgreSQL | The audit trail, the state of every source, and the leases: what tells that a row was read once |
| The coordination of commits | Schema `delta_coordination` | What makes two writers of one table of the lake safe ([ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md)) |
| The configuration | YAML files, versioned by whoever deploys | It says what is read, where it is written, and which columns are masked |
| The logs of a run | The error output of each command | They are read by more people than the data is |
| That ingestion goes on | — | A source that stops is noticed late |

## Who is trusted with what

| Who | Trusted with | Not trusted with |
|---|---|---|
| **The operator**, who runs the commands | Everything: the configuration, the secrets, the lake | — . The operator is not authenticated ([below](#the-control-plane-and-the-coordination)) |
| **The user of the process** on the machine, and its administrator | The same: they read the memory of the process, its environment and its files | — |
| **Whoever writes files to a landing zone** | The *content* of the rows of their source | The name, the size, the format, the codec and the bytes of a file; where a link of theirs points; when they change a file. **Not trusted since P5**: the register of dependencies assumed otherwise until this review |
| **A source database** and its owner | The rows that it serves | The names of its columns and its values being harmless as text; its staying up |
| **Another user of the same machine** | Nothing | Reading what the process keeps, or changing it |
| **Another writer of Delta** on the same lake, which is not the engine | Nothing | Committing through the LogStore |
| **Whoever reads lineage and observability** (`ingest_reader`) | The views of `observability` | The tables under them, and every value of a row |
| **The libraries on the classpath** | Running in the process | Having no flaw: [the register](dependency-triage.md) |
| **Whoever reads the disk**, a copy of it, or a backup | Nothing | — |

```mermaid
flowchart LR
  producer["Whoever writes files<br/>(not trusted)"] -->|files| landing[("Landing zone")]
  source[("Source database<br/>read-only role")]
  subgraph machine["The machine: one user runs the commands"]
    direction LR
    cli["A command of the engine<br/>(Spark local mode)"]
    disks[("Local disks of the process<br/>0700, encrypted")]
    ports["Spark's own ports<br/>loopback alone, no UI"]
    lake[("Lake: Bronze, Silver,<br/>quarantines, _delta_log")]
    cli --- disks
    cli --- ports
    cli -->|commits through the LogStore| lake
  end
  landing -->|"path, codec, size, encoding checked"| cli
  source -->|"TLS, quoted names, no value in SQL"| cli
  cli -->|"TLS; roles of least privilege"| pg[("PostgreSQL:<br/>control, delta_coordination,<br/>observability")]
  operator["Operator<br/>(trusted, not authenticated)"] -->|"configuration, secrets by reference"| cli
  reader["ingest_reader"] -->|views alone| pg
  other["Another user of the machine<br/>(not trusted)"] -.->|"file permissions"| machine
```

Every arrow that crosses the box, or enters the command, is a boundary below.

## Threats and what answers them

The letters are those of STRIDE: **S**poofing, **T**ampering, **R**epudiation, **I**nformation disclosure, **D**enial of service, **E**levation of privilege.

### A file of a landing zone

Whoever can write to a landing zone chooses every byte that the engine reads from it.

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| A path, or a symbolic link, that leads out of the landing zone, to a file that the process may read | I | Paths are relative and of an allow-list; the directory and **every listed file** are resolved and held under the root; a link out of it is a file that cannot be read, recorded and never opened (ADR-0013 §2, [ADR-0023](../adr/0023-a-file-that-cannot-be-read.md)) | `RelativePathSpec`, `LandingSpec`, `FileSourceConnectorSpec` | Closed |
| A file that says to be in a codec whose library has a flaw in what it does with bytes that are not well formed (`lz4-java` 1.8.0) | T, E | A file is given to what decompresses it only in a codec of a list; Parquet `LZ4` and the endings `.lz4`, `.snappy`, `.zst` and `.zstd` are files that cannot be read, unless the source admits the codec on purpose (D-243); the codec of a file of text is asked of what Spark's readers find it with, so that no file is decompressed that the look took for one with no codec (D-259), and a file of Parquet whose footer could not be read is given to nothing until it can (D-260) | `CodecsOfASourceSpec`, `FileCodecsSpec`, `SparkFileCodecsContractSpec` | Closed by default. **Accepted where a source says `connector.admit_codecs`**: that says that the producer is trusted with the library |
| A file of the admitted codecs that reaches an advisory of its library | T, E | Each admitted codec is decompressed by code with no advisory that a file reaches: which library a page goes to, and the two calls that Parquet makes of `snappy-java`, are pinned | `SparkFileCodecsContractSpec`; [the register](dependency-triage.md), T-06 and T-07 | Closed for what is known today; the register is reviewed |
| A value, a header or a line so long that the process dies for memory | D | A value of CSV, a name of its header and a line of JSON are 1,048,576 characters at most, looked at before Spark holds them; such a file cannot be read ([ADR-0024](../adr/0024-the-dialect-and-the-encoding-of-a-source-of-csv.md), ADR-0023) | `FileSourceConnectorSpec`, `UnreadableFilesSpec` | Closed |
| JSON nested without end, or a number of thousands of digits | D | Jackson's own bounds stand: 1,000 levels, a number of 1,000 characters; such a record is set apart | `SparkJsonLinesContractSpec`, `JsonLinesSpec`; the register, T-03 | Closed |
| A page of Parquet, or a block of a compressed file, that declares a size it does not have | D | Nothing bounds what the library reserves by the declared length. The process ends in 52 (`OutOfMemoryError`), the batch stays planned, and every run fails the same way until the file is taken away | — | **Accepted** (P8.11m, 2026-11-28; confirmed 2026-12-23) |
| A small compressed file that opens to a great many rows, or simply very many files | D | Rows are read as a stream and kept on disk, never in memory. Nothing bounds the rows of a batch of files: it takes the time and the local disk that it takes | — | **Accepted**: availability, by whoever may write to the landing zone |
| Records that are not of the format, or not of the schema | T | Set apart in a quarantine, counted, and the batch refused over a threshold; the schema policy of the source decides what a new column or another type comes to ([ADR-0025](../adr/0025-the-schema-policy-of-a-source.md)) | `QuarantineSpec`, `SchemaPolicySpec` | Closed |
| Bytes that are not of the encoding of the source, read as other characters with nothing said | T | Such a file cannot be read (ADR-0024) | `FileSourceConnectorSpec` | Closed |
| A file changed after it was planned, or between two looks at it | T | A batch whose files changed is given up and planned again ([ADR-0018](../adr/0018-a-run-gives-up-a-batch-whose-source-changed.md)). **What is left:** every check of a file and its read are two opens; a file put in the place of another between them, with the same size and time, is read as it then is (ADR-0023 §7) | `ChangedAfterShapeSpec`, `FileSourceConnectorSpec` | Reduced |
| The name of a column, or a value, written so as to forge a line of the log or to be obeyed by a terminal | T, R | The log of a command is JSON, a line an object; no line at INFO has a value of a row; a refusal names a character by its code point | `RunCommandLogsSpec`, `SilverRunCommandLogsSpec` | Closed at the level that the application logs at. Below INFO Parquet logs each value: [the guide](../operations/running-a-source.md#what-a-run-logs-of-what-its-source-holds) |
| A value that would be SQL | T, E | No value of a file reaches a statement: rows are data of Spark, and the control plane is written with bound parameters alone | `SqlInjectionSpec` | Closed |

### A source database

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| A name of the configuration, or of a column of the source, that is SQL | T, E | Names of the configuration are of an allow-list and always quoted; names that a source gives its columns are quoted wherever they are written; no statement is assembled from a value (ADR-0013 §1) | `SqlIdentifierSpec`, `SqlInjectionSpec` | Closed |
| The engine writes to a source | T | The role of a source has `SELECT` alone, which is the barrier; and its sessions are read-only, which is a guard against a mistake and not a barrier (a session can undo it) | `SqlInjectionSpec` | Closed where the role is as the guide says: the role is the deployment's |
| The password of a source in a log, or given to Spark | I | Spark is given where the password is, never the password; the engine's own provider opens the connections of a read, and a read whose options carry one is refused | `SourcePasswordSpec`, `JdbcConnectionProviderContractSpec` | Closed |
| Somebody between the engine and a database | S, I, T | TLS with `verify-full` and a root certificate, for sources, the control plane and the LogStore; the mode is always said to the driver, whose own default goes on without TLS | `TlsOnlyPostgresSpec` | Closed where the profile says so. **Off in the local profile**, where every connection stays on the machine |
| A source that serves rows without end, or holds a read open | D | The window of an incremental read is bounded (`max_batch_range`); retries have a budget of time | — | Reduced: a full load is as long as its table |

### The configuration and the secrets

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| A document of YAML that exhausts the process, or constructs an object | D, E | `SafeYaml`: no tag, no merge, bounds on size, nesting and aliases, no key twice; built from the events of the parser, with nothing constructed (ADR-0013 §5) | `SafeYamlSpec` | Closed |
| A secret written in the configuration, or on a command line | I | A secret is a reference (`env:`, `file:`) and never a value; a Spark setting whose key looks like a credential is refused; a password written out on a command line is refused and not repeated; the snapshot of a configuration that a run records has references alone | `SecretRefSpec`, `ConfigSnapshotsSpec`, `MaskKeySpec` | Closed |
| The key of an erasure on a command line, in an output or in a log | I | `erase` takes its keys from a file, and says none of them anywhere ([ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md)) | `EraseCommandSpec` | Closed |
| A secret read from the environment of the process, by its user or by the administrator of the machine | I | Nothing: a variable of the environment is read by whoever may read the process. A file of a secret is as closed as its permissions | — | **Accepted**: both are trusted here. A secrets manager is *Enterprise* (ADR-0013 §6) |
| The files of the local secrets, which `scripts/dev-secrets.sh` writes | I | They are in a directory closed to other users, never committed (`.gitignore`), and random | — | Reduced: development alone |

### The control plane and the coordination

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| A defect of the engine, or whoever takes its connection, erases or rewrites the audit trail | T, R | `ingest_control` has no `DELETE` on any table of `control`, its `UPDATE` is by column, and a run that ended is changed by nothing; DDL is `ingest_migrator`'s, used by `migrate` alone (ADR-0013 §3) | `ControlSchemaSpec` | Closed |
| The path that commits erases or rewrites an entry of a commit | T | `ingest_coordination` adds entries and marks them complete, and nothing else: no `DELETE`, no DDL, nothing in `control`. Pruning is another role's | `CoordinationSchemaSpec` | Closed |
| Whoever reads lineage reads the tables, or a value of a row | I | `ingest_reader` has the views of `observability` alone, which hold counts, names and times and no value | `ReaderRoleSpec`, `ObservabilityViewsSpec` | Closed |
| **Who ran an action of an operator is not known for sure** | S, R | Every action is a run, with its instance, its configuration and its reason; the user is recorded as the process says it, and is not verified ([ADR-0021](../adr/0021-operator-actions-and-backfills.md)). What holds an operator to account is who can read the secret of `ingest_control` | — | **Accepted** (ADR-0021). A role of the database for each operator is *Enterprise* |
| Inside the container of PostgreSQL, the local socket takes anybody (`trust`) | S, E | Only a process already inside the container reaches that socket; every connection over TCP, from the machine included, needs a password | `PostgresBootstrapSpec` | **Accepted** (P1.2): development alone |

### The lake

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| A run that lost its lease, or a process thought dead, goes on writing | T | Every commit carries the epoch of its lease, and the LogStore refuses one of an older epoch before it gives it a version ([ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md)) | `LeaseFencingSpec`, `WriterEpochRaceSpec`, `LeaseLossSpec` | Closed |
| A commit that is not what the control plane was told: other counts, another base | T | The LogStore holds a commit to the counts and the base that its run declared ([ADR-0032](../adr/0032-a-commit-is-held-to-the-rows-that-its-run-counted.md), [ADR-0026](../adr/0026-a-commit-names-the-version-its-rows-were-shaped-against.md)) | `CommitCountsSpec`, `PostgresLogStoreWriteSpec` | Closed |
| **Another writer of Delta commits to a table without the LogStore** | T | Detected, not prevented: a gap or a foreign file under the name of a commit taints the table, and every writer of the engine stops (ADR-0004 §3.5); a session with another LogStore is refused at start | `UncoordinatedWriterSpec`, `StartupGuardSpec` | **Reduced.** Prevention is permissions on `_delta_log` for the identity of the engine alone: the deployment's here, storage ACLs on a cloud (*Enterprise*) |
| Whoever reads the files of the lake reads Bronze | I | Nothing of the engine: the permissions of the file system are the access control, and nothing is encrypted at rest | — | **Not the engine's.** Encryption of the disk is *Recommended* (discovery §11); of each file, *Future* |
| A value of a person in a place that no mask and no erasure reaches: the statistics of a file in the log, the name of a directory | I | A table keeps statistics only of the columns of a list, never of one that is personal or masked, and one that is said so afterwards is taken out of the list by the next batch; such a column partitions no table of Silver and is no watermark column, refused at validation (ADR-0035) | `SourceSpec`, `ErasedBytesSpec`, `TableChangesSpec` | Closed for declared columns, from the batch after they are declared: the files of before keep their statistics until they are written again |

### Personal data

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| A declared column is read in Silver as it is | I | `hmac` (HMAC-SHA256 with a key of 32 bytes at least, by reference) or `redact`, applied before a row is written ([ADR-0028](../adr/0028-the-silver-of-a-source.md)) | `MaskKeySpec`, `SilverSchemaSpec` | Closed |
| **A token is taken for anonymous** | I | It is not: `hmac` is a pseudonym. The same value gives the same token, which is what lets two tables join; whoever has the key, or may ask the engine, checks a guess, and a value of few possibilities (a postal code, a date of birth) is found by trying them all. Under the GDPR it is still personal data | — | **Accepted**: said here and in the reference. A key is one for the profile and is not rotated by the engine |
| **Personal data in a column that nobody declared** | I | Nothing can tell that it is personal. With `targets.silver.columns: declared` Silver has only the columns that the source names; with `all`, the default, a new column reaches Silver with no mask. `_rescued_data` never reaches Silver | — | **Accepted** (discovery §20, open since P9.6): a classifier is *Enterprise* |
| What Bronze rejected holds a whole record, as text | I | A quarantine is a table of the lake, as closed as Bronze; it keeps a record for `quarantine.retention` (7 days by default) and `expire-quarantine` deletes it; `quarantine` prints records on the standard output alone | `ExpireQuarantineCommandSpec`, `QuarantineCommandSpec` | Reduced |
| A person asks to be erased, and stays | I | `erase`, by the keys of a source: Silver, Bronze, what Silver set apart, the staging; then the vacuum of each table, which the erasure dates and the views show as pending (ADR-0035) | `ErasureSpec`, `ErasedBytesSpec`, `ErasureFaultMatrixSpec`, `KilledErasureSpec` | Closed inside the lake |
| …and what is outside the lake | I | Neither a mask nor the engine reaches the source, its landing zone, a copy or a backup of the lake. The order is the source, the landing zone, then `erase` | — | **Not the engine's** (ADR-0035) |

### The process and its machine

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| Another user of the machine reads the rows that a run keeps on its local disks, before any mask | I | Each command keeps them in a directory of its own, `rwx------`, deleted when its session stops; it does not start where the environment would have Spark keep them elsewhere (D-242) | `LocalDirectoriesOfARunSpec`, `LocalDirectoriesSpec`, `SparkLocalDiskContractSpec` | Closed |
| Whoever reads the disk, or what a killed process left, reads them | I | Spark writes them encrypted, under a key that its driver holds in memory alone, unless the profile turns it off (D-244). It is confidentiality and not integrity: the directory is what keeps another user from changing a file | `LocalDirectoriesOfARunSpec`, `SparkLocalDiskContractSpec` | Closed by default |
| A process that is killed leaves its directory | D | Nothing deletes it: it is closed, its bytes are read by nobody, and it takes space | — | **Accepted** (2026-12-23): an operator's procedure, in the guide |
| The memory of the process, a dump of its heap, its swap | I | Nothing: rows and secrets are there in clear while a run works | — | **Not the engine's** |
| Whoever reaches the machine over its network speaks to Spark's driver: it listens on two ports, for its own messages and its blocks, in local mode as well, and asks nobody who they are unless `spark.authenticate` is set. By itself Spark has them on the address of the machine on its network | S, T, I, E | The engine gives a session of a local master the loopback as the host of its driver, which Spark binds both to, unless the profile says otherwise (D-245) | `SparkListeningContractSpec`, `ListeningOfARunSpec` | Closed by default (found by this review, and decided 2026-12-23). A profile that says a host or an address of a network opens them to it |
| Spark's UI shows the plans of the queries of a run and the settings of its session to whoever connects, on every address of the machine, wherever the session is told to listen | I | No session serves it, unless the profile says `spark.ui.enabled: true` (D-245) | `SparkListeningContractSpec`, `ListeningOfARunSpec` | Closed by default. On, it is held to the loopback only by `SPARK_LOCAL_IP` in the environment of the command: [the guide](../operations/running-a-source.md#what-a-deployment-is-to-keep-closed). **And on, it brings an advisory that is accepted only while it is off**: the filter of that UI that reads a token (`org.apache.spark.ui.JWSFilter`, by `spark.ui.filters`) reads it with `jjwt`, which decompresses what a token carries with no bound (GHSA-j78m-9g88-c867; [the register](dependency-triage.md), T-09). A deployment that turns the UI on looks at it again first |
| A library that unpacks native code into the temporary directory of the machine, which every user may write to (`lz4-java`, which Spark compresses its own blocks with: the register, T-06) | T, E | Nothing of the engine: `spark.local.dir` does not move it. A JVM started with `-Djava.io.tmpdir` at a directory of its user alone has it unpacked there | — | **Accepted** on a machine of one user; the guide says the setting for one of several |
| Netty, in the JVM of Spark, verifies no host name in TLS (`-Dio.netty.handler.ssl.defaultEndpointVerificationAlgorithm=NONE`, Spark's own default) | S | No client of TLS of the engine is Netty's: the driver of PostgreSQL verifies as the profile says | `TlsOnlyPostgresSpec` | **Accepted** (P1.3). To be looked at again with any client of Netty over TLS: object storage with an asynchronous client, a connector of REST |

### What the project is built from

| Threat | | What answers it | Shown by | End |
|---|---|---|---|---|
| A dependency with a known flaw | T, E | CI submits the graph of the build and GitHub alerts on it; a pull request that brings in one of severity high or above fails; what is there already is triaged, each with whether anything reaches it, in [the register](dependency-triage.md) | `ci.yml`: *Dependency submission*, *Dependency review* | Reduced: 92 advisories on the classpath on 2026-12-23, and 90 from 2026-12-26, nearly all in what Spark brings and nothing of the engine calls |
| An image or an action that changes under its tag | T | Every image is pinned by digest and every action by commit; the token of a workflow reads alone unless a job widens it | `scripts/check-pins.sh`, in CI | Closed |
| A library that is not what its repository says | T | The checksum that the same repository serves, and nothing more: Maven Central, and Google's mirror of it when Central refuses a download | — | **Accepted** (ADR-0013 §4). Signed artifacts are *Enterprise* |
| A migration of `main` that is edited after it ran somewhere | T | Refused in CI | `scripts/check_migrations.py` | Closed |

## What is accepted, in one place

| What | Decided | Where it is recorded |
|---|---|---|
| The operator is not authenticated | ADR-0021 | ADR-0021 |
| An uncoordinated writer of Delta is detected and not prevented | ADR-0004 | ADR-0004 §3.5 |
| Personal data in a column that nobody declared is not masked | Open since P9.6 | Discovery §20 |
| `hmac` is a pseudonym, and its key is not rotated | P10 | [The reference](../configuration/reference.md) |
| Nothing is encrypted at rest in the lake, and the file system is its access control | Phase 0 | Discovery §11 |
| Secrets are in the environment of the process | [ADR-0007](../adr/0007-metadata-format.md) | ADR-0007 |
| A file may end a process by the size that it declares, or fill the local disk | 2026-11-28, 2026-12-23 | ADR-0023, as built in P8.11 |
| Two opens of a file between a check and its read | 2026-12-23 | ADR-0023 §7 |
| A source that admits a codec trusts its producer with the library | 2026-12-23 | D-243, discovery §20 |
| A killed process leaves its directory, encrypted | 2026-12-23 | Discovery §20 |
| Native code unpacked into the temporary directory of the machine | 2026-11-14, 2026-12-23 | The register, T-06 |
| `trust` on the socket inside the container of PostgreSQL | P1.2 | Discovery §20 |
| Netty verifies no host name | P1.3 | Discovery §20 |
| Libraries are verified by the checksum of their repository | 2026-11-18 | ADR-0013 §4 |

## What a cluster changes

Not modelled, and not built: E1. What is known to change, each in discovery §20:

- **The disks are the workers'.** The directory of a run and its permissions are of the process of the command; where an executor keeps its blocks is whoever starts the worker's to say.
- **The key of the encryption of those blocks travels.** Spark sends it to each executor in a message, encrypted only where the cluster is told to (`spark.authenticate`, `spark.network.crypto.enabled`).
- **Every executor needs the secrets**: that of each source that it reads, and that of the coordination where Delta lists a log from a task.
- **Spark's ports are of a network**, and its messages are to be authenticated and encrypted.
- **Object storage** has credentials, a truststore, and ACLs that can keep `_delta_log` to the engine alone, which a file system of one user cannot.

## What would change this model

Any of these is a reason to read it again before the date above:

- a process of the engine that listens, or that runs on a cluster;
- a lake on object storage;
- a connector of another kind, above all one that speaks HTTP, or a client of TLS that is Netty's;
- a format or a codec read from a landing zone that is not in the list of today;
- an upgrade of Spark, Delta, Hadoop or Parquet: which library is given the bytes of a file is theirs to change (`SparkFileCodecsContractSpec` fails if they do);
- a landing zone written by somebody less trusted than its source;
- a trigger of [the register of dependencies](dependency-triage.md#review-triggers).
