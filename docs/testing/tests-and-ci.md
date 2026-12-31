# Building, testing and continuous integration

Every command of the build, each suite with what it shows, what CI runs on every change, and the stress runs of the LogStore with their results. The [README](../../README.md) has the short version.

## Build

Prerequisites: JDK 17 and any recent `sbt` launcher. The launcher reads the build's sbt version from `project/build.properties`. Environment setup: [docs/setup/dev-environment.md](../setup/dev-environment.md).

```bash
sdk env                 # switch to the JDK pinned in .sdkmanrc (SDKMAN)
sbt compile             # compile all modules
sbt checkBoundaries     # verify the module dependency rules
sbt checkUnconnected    # no code of production that only the tests reach (compiles the tests)
sbt scalafmtCheckAll scalafmtSbtCheck   # formatting gate
sbt scalafmtAll scalafmtSbt             # reformat
sbt core/test cli/test                  # the configuration and the command line (no Docker, no Spark)
sbt delta-pg-logstore/test              # the LogStore module's unit tests (no Docker)
sbt integration-tests/test              # integration tests (needs Docker)
sbt "integration-tests/testOnly *DeltaSmokeSpec"   # Spark + Delta smoke test only (no Docker)
sbt "integration-tests/testOnly *DeltaLogStoreContractSpec"   # what Delta asks of a LogStore (no Docker)
sbt "integration-tests/testOnly *DeltaSetTransactionContractSpec"   # what Delta records of an idempotent write, and how it is read back (no Docker)
sbt "integration-tests/testOnly *DeltaDataSkippingContractSpec"   # what Delta keeps of the values of each file, and which files a read leaves out by it
MEASURE_CASES=A-10k-10,B-1M-10 sbt "integration-tests/Stress/testOnly lakehouse.ingestion.it.delta.DeltaBoundedReadMeasureSpec"   # what the count of the changes that came late costs beside the MERGE of its batch, in the cases named, or in `all`: a minute or two for each. A measure and not a test: with no case named it runs none, in `sbt stress` either
sbt "integration-tests/testOnly *DeltaDomainMetadataContractSpec"   # what Delta does with a domain of metadata that a commit of its own says beside the commits of the rows of a table: the feature and the protocol, a checkpoint and a log cleaned up, a MERGE or an append in flight, and a RESTORE or a clone, which have the rows of a version and not its domains nor its transactions (no Docker)
sbt "integration-tests/testOnly *DeltaKernelDomainContractSpec"   # that Kernel says such a domain through the LogStore of the engine, with its run and under its epoch, on a table that delta-spark writes; a version lost told from an epoch refused; a batch of no rows as one commit; a table made with the feature; and a RESTORE through that LogStore (needs Docker)
MEASURE_CASES=commit,domains,files sbt "integration-tests/Stress/testOnly lakehouse.ingestion.it.ingestion.StateInTheTableMeasureSpec"   # what it costs to keep the state of a sequence in its table: a commit of its own beside a small batch of the engine, by Kernel, by a transaction of delta-spark and in a table apart; a table with a thousand domains; and the size and the time of the file of each row. Some eight minutes in all; read once, and run by no schedule (needs Docker)
MEASURE_FILES=100,10000,100000 sbt "integration-tests/Stress/testOnly lakehouse.ingestion.it.silver.SilverBatchMeasureSpec"   # what a small batch of Silver takes from end to end, a range of ten rows merged into a table whose log has that many files, by the batches of one process and with the cache of Delta emptied before each: seven minutes for the three sizes at `MEASURE_TIMES=8`. Run on two commits of the engine in turn, it says what a change costs a batch. A measure and not a test: with no size named it runs none, in `sbt stress` either
MEASURE_FILES=100,10000,100000 sbt "integration-tests/Stress/testOnly lakehouse.ingestion.it.silver.SavedStateReadMeasureSpec"   # what it costs a small batch that its run reads the saved state of its sequence before it plans: the engine as it is beside one that reads none, in turn, in Bronze and in Silver (`MEASURE_LAYERS`)
sbt "integration-tests/testOnly *SparkFileCodecsContractSpec"   # which library is given the bytes of a file: the codec that a file of Parquet says in its footer and a file of text by the ending of its name, and what Parquet asks of snappy-java (no Docker)
sbt "integration-tests/testOnly *SparkLocalDiskContractSpec"   # what a job of Spark leaves on the local disks of its process, as it is and encrypted, with which permissions, and that the environment names those disks over a session (no Docker)
sbt "integration-tests/testOnly *SparkListeningContractSpec"   # where a local session of Spark listens, read from the kernel: by itself, with a host, with an address to bind to alone, and without its UI; in a process without `SPARK_LOCAL_IP` (no Docker)
sbt "integration-tests/testOnly *ListeningOfARunSpec"   # the command `run` held in the middle of a batch: its process listens on the loopback alone and serves no UI, unless its profile says otherwise (needs Docker)
sbt "integration-tests/testOnly *CodecsOfASourceSpec"   # the codecs that a file of a source is read in, and a file in another as one that cannot be read, unless its source admits the codec (no Docker)
sbt "integration-tests/testOnly *LocalDirectoriesOfARunSpec"   # the command `run` held in the middle of a batch: its rows in a directory of its user alone, encrypted unless the profile says not, and gone when it ends (needs Docker)
MEASURE_CASES=1k,1M sbt "integration-tests/Stress/testOnly lakehouse.ingestion.it.spark.SparkIoEncryptionMeasureSpec"   # what `spark.io.encryption.enabled` costs a batch in what Spark keeps and shuffles on its local disks, off, on and off again, in the cases named (`1k`, `1M`, `5M`) or in `all`: two minutes, and ten for `5M`; alone on the machine (no Docker)
sbt "integration-tests/testOnly *JdbcConnectionProviderContractSpec"   # how Spark opens the connection of a read: its own provider logs the password at DEBUG, and the engine's is given where the password is (needs Docker)
sbt "integration-tests/testOnly *DeltaTableTransactionsSpec"   # which batches a real table has, and at which version (needs Docker)
sbt "integration-tests/testOnly *FileSourceConnectorSpec"   # the file connector on real files: CSV, JSON and Parquet as they are read, what is set apart, what is refused, and files that change under a plan (no Docker)
sbt "integration-tests/testOnly *BronzeWriterSpec"   # the writer of Bronze: once, with the engine's columns, and what it refuses (needs Docker)
sbt "integration-tests/testOnly *QuarantineWriterSpec"   # the quarantine of a source: a rejected record kept as it was, once (needs Docker)
sbt "integration-tests/testOnly *IngestionServiceSpec"   # a run from end to end: files to Bronze once, rejected records in quarantine and their threshold, a batch given up when its files change, a batch with no rows; a run that dies at each fault point and the next that finishes its batch; a run that lost its lease, refused by the LogStore (needs Docker)
sbt "integration-tests/testOnly *BreakingChangeSpec"   # a source whose configuration changed in a way that what was ingested cannot follow: refused before its planned batch is looked for, and run on with the configuration that it had (needs Docker)
sbt "integration-tests/testOnly *LeaseLossSpec"   # a run that loses its lease, with the control plane cut for real: its jobs stopped, no step after it, and how it ends (needs Docker)
sbt "integration-tests/testOnly *RunCommandSpec"   # the command run as an orchestrator starts it, each outcome with its exit code (needs Docker)
sbt "integration-tests/testOnly *SparkJdbcContractSpec"   # what Spark's JDBC source does with PostgreSQL, read from the server's log: the statements of a read, a bound under each time zone, each type as it arrives, a cursor and its timeout (needs Docker)
sbt "integration-tests/testOnly *JdbcSourceConnectorSpec"   # the JDBC connector against a real server: the plan of a table and of a window, each type as Bronze keeps it, infinity, the columns read as text, the settings of a session, TLS, and each failure with its class (needs Docker)
sbt "integration-tests/testOnly *JdbcIngestionSpec"   # a table through a run: snapshots, windows, their margin against the clock of the source, a run that dies at each fault point, a source cut by a proxy, and what a table must not have (needs Docker)
sbt "integration-tests/testOnly *JdbcRunCommandSpec"   # the command with a table of a database: the example source as the README runs it, a chain of windows in a process of its own, the source cut by a proxy (3), and a password, a table or a value that is refused (4): about three minutes (needs Docker)
sbt "integration-tests/testOnly *GeneratedFilesSpec"   # files made from a seed (a column more or less, broken records, empty and repeated files) through a run, compared with what the generator says is in them (needs Docker)
sbt "integration-tests/testOnly *GeneratedTableSpec"   # a table of PostgreSQL changed from a seed (inserts, updates, deletes, ties, transactions left open) and read after each round, by a watermark and whole, compared with what the generator says each batch is to have: about a minute (needs Docker)
sbt "integration-tests/testOnly *SqlInjectionSpec"   # what reaches a source as SQL: values that would be SQL read as data, names in mixed case, keywords and names that a source gives its columns, each quoted; a column that Delta cannot name refused before a plan (needs Docker)
sbt "integration-tests/testOnly *SourcePasswordSpec"   # run in a process of its own at DEBUG, with the password of a source and with a wrong one: neither in any log, file or row that it leaves (needs Docker)
sbt "integration-tests/testOnly *FanInSpec"   # two sources, in two processes at once, into one table of Bronze: about a minute and a half (needs Docker)
sbt "integration-tests/testOnly *SilverFaultMatrixSpec"   # the matrix of faults of a run into Silver, in one JVM: each kind of batch at each fault point, a rebuild that widens its table of two sources among them, with a run that dies there, one whose lease is taken over, and one that dies inside a commit: about 21 minutes (needs Docker)
sbt "integration-tests/testOnly *SilverStagedFaultMatrixSpec"   # the same matrix where every batch stages its rows: the cells where the staging changes what the run after a fault does, and those of the steps that it adds, abandon-batch dead in its sweep among them: about 13 minutes (needs Docker)
sbt "integration-tests/testOnly *GeneratedSilverCommandSpec"   # a table of a database changed by the generator, read by its watermark and altered, taken to Silver by `run` and `run --layer silver` in processes, and a stretch backfilled, with what Silver did not write again told from what came late, against what the generator says, in a deployment of each way that a batch keeps its rows: about 15 minutes (needs Docker)
sbt "integration-tests/testOnly *GeneratedSilverFullLoadCommandSpec"   # the same for a table loaded whole, with the keys that its last snapshot no longer has marked deleted: about 5 minutes (needs Docker)
sbt "integration-tests/testOnly *SilverConflictSpec"   # a write into Silver under which the run of another source commits, at a hook of the LogStore: Delta's own conflict, tried again by the run: about two and a half minutes (needs Docker)
sbt "integration-tests/testOnly *SilverFanInSpec"   # two sources, in two processes at once, into one table of Silver, partitioned by the source and by a key alone: about seven minutes (needs Docker)
LAKEHOUSE_IT_KILL_EVERY_POINT=1 sbt "integration-tests/testOnly *KilledSilverRunSpec"   # run --layer silver and reconcile-deletes killed with -9 at every point, and the command after them: about 40 minutes on the runner of the CI, six of them those of the staging, which `-- -n lakehouse.ingestion.it.silver.StagedCells` runs alone (34.6 and 5.9 minutes in its two jobs on `131da08c`: the rebuild that changes the partitioning has 16 cells since P12.4); and five cells in five minutes without the variable (needs Docker)
sbt "integration-tests/testOnly *CompactionFaultMatrixSpec"   # compact dead at each of its points and inside its commit, its leases taken away, and failed after its commit, in one JVM, of Bronze, of Silver and under the leases of the writers of a table of Silver: about 5 minutes (needs Docker)
LAKEHOUSE_IT_KILL_EVERY_POINT=1 sbt "integration-tests/testOnly *KilledCompactionSpec"   # compact killed with -9 at each of its points and inside its commit, and what the next compaction says of it: about 11 minutes (needs Docker)
LAKEHOUSE_IT_KILL_EVERY_POINT=1 sbt "integration-tests/testOnly *KilledVacuumSpec"   # vacuum killed with -9 at each of its points and inside each of its two commits, and what the next vacuum says of it (needs Docker)
LAKEHOUSE_IT_KILL_EVERY_POINT=1 sbt "integration-tests/testOnly *KilledErasureSpec *KilledExpirySpec"   # erase killed with -9 at each of its points and inside its commit to each of its three tables, expire-quarantine at each of its points and inside its commit, and what the next of each says and deletes (needs Docker)
sbt "integration-tests/testOnly *ErasureFaultMatrixSpec *ErasureControlPlaneFaultSpec"   # an erasure that dies at each point and inside each of its commits, and one cut off from its control plane (needs Docker)
sbt "integration-tests/testOnly *ErasureToldAgainSpec *ExpirationControlPlaneFaultSpec"   # an erasure whose leases were taken with the answer lost and one of them aligned meanwhile, and an expiry cut off from its control plane or past its lease: about 3 minutes (needs Docker)
sbt "integration-tests/testOnly *ErasedBytesSpec"   # the key and the values of a person searched for in every file of the lake, before and after the erasure, the vacuum and the cleaning of the log; and in the name of every directory of a table that was partitioned by a column of a person, until it is written again and vacuumed twice (needs Docker)
sbt "integration-tests/testOnly *CompactionUnderLeasesSpec"   # the last attempt of a compaction of Silver under the leases of its writers: the marks, the bounds, a signal, and a lease lost (needs Docker)
sbt "integration-tests/testOnly *CompactionControlPlaneFaultSpec"   # a compaction cut off from its control plane at each thing that it cannot tell it, and one that dies under the leases of its writers cut off from it, which gives up nothing (needs Docker)
sbt "integration-tests/testOnly *FrozenClaimSpec"   # a run stopped for real (SIGSTOP) inside the claim of its commit, whose transaction the server ends past logstore.claim_idle (needs Docker)
sbt "integration-tests/testOnly *SilverSharedRebuildSpec"   # the rebuild of a source in a table of Silver of several, held to its own rows, and one with no change (needs Docker)
sbt "integration-tests/testOnly *SilverWithDeletionVectorsSpec"   # a table of Silver with deletion vectors, written, reconciled, rebuilt and compacted as one without (needs Docker)
sbt "integration-tests/testOnly *SilverSameRowSpec"   # a change whose values are those of its row, of each type, given to a MERGE of Silver and not written (needs Docker)
sbt "integration-tests/testOnly *SilverLateChangesSpec"   # the changes that came late counted before the MERGE, held to a MERGE with the guard alone, and when they are not known (needs Docker)
sbt "integration-tests/testOnly *MigrateBesideRunsSpec"   # migrate beside runs: refused while one holds a lease, and no lease taken until it ends (needs Docker)
sbt "integration-tests/testOnly *WriterEpochRaceSpec"   # a commit under an epoch against the announcement of the next, in both orders, held in PostgreSQL (needs Docker)
sbt "integration-tests/testOnly *PostgresLogStoreDeltaSpec"   # Delta on the PostgreSQL-coordinated LogStore (needs Docker)
sbt "integration-tests/testOnly *PostgresLogStoreEndToEndSpec"   # the operations of an ingestion on it: idempotent append, MERGE, OPTIMIZE, VACUUM, checkpoints (needs Docker)
sbt "delta-pg-logstore/testOnly * -- -z F14"   # the tests of one fault scenario of ADR-0004, here F14
```

Tests that run Spark fork their own JVM with the Java 17 module options Spark needs (`project/SparkTestJvm.scala`), 1 GB of heap and UTC. The unit suites of the engine run one after another in a JVM of their own as well, and not as threads of sbt's: slf4j and log4j are of a whole JVM, made ready by whichever thread asks first, and suites that ran at once could leave slf4j keeping the context of every line where log4j does not read it, or have log4j configured again under a suite that listened to it (`RunEndedSpec`). `SparkJvmOptionsSpec` fails if a Spark upgrade changes those options and the build has not followed. Delta keeps every table that a JVM opened for an hour after its last use, some 2.5 MB each, and a suite has tables of its own for each test: a suite of runs (`IngestionSuite`) has Delta forget them after each test, without which the matrix of Silver ended with some four hundred kept and its heap all but full. The LogStore module's tests also run in a JVM of their own, because they use Hadoop's local file system.

## Continuous integration

GitHub Actions ([`ci.yml`](../../.github/workflows/ci.yml)) runs on every push to `main` and every pull request:

| Job | What it checks |
|---|---|
| Pinned images and actions | `scripts/check-pins.sh`: compose and Testcontainers images pinned by tag and digest, actions by commit SHA |
| Format, boundaries and what production reaches | `scripts/check_decisions.py`; `scripts/check_links.py`, which fails where a link of a document names a file that git does not track, or a heading that its document does not have, and follows no link over the network; on a pull request, `scripts/check_migrations.py`, which fails where a migration of the base was changed, even in a comment, renamed or deleted, or where a new one has a version that is not above the last of its directory in the base, since a database that has the base applied would refuse either (the guide says what it does not see); the tests of the scripts; the formatting, the dependency rules between modules, and `checkUnconnected`, which compiles every module with its tests |
| Unit tests | The tests of `core`, `delta-pg-logstore`, `engine` and `cli`, which need no service |
| Integration tests (1 of 14 to 14 of 14) | The tests of `integration-tests`, PostgreSQL through Testcontainers, in fourteen parts side by side: thirteen of them each a list of suites by their whole names, the heaviest shared between them so that no part comes near the time that a job has, the staging of Silver and its matrix of faults in one of its own, a table of a database taken to Silver by command in another, the vacuum in another, with a source of twelve hundred columns taken to Silver by processes that start cold, and the demo of several processes at its least in the ninth; and the eighth every other suite, so that a suite added to the module runs without being listed, and is then to be listed in a part with room for it. A part is shared by the longest time that each of its suites has taken on a runner: the same suites take from a quarter to two fifths longer on some runners than on others, and by those times no part takes more than 19 of the 30 minutes of its job, nor its step past the budget of 20 minutes that the job warns of. Stress runs are not part of it |
| Format, boundaries, compile and test | The check that `main` requires: it runs whatever the jobs above ended in, and fails unless each of them succeeded. A required check that is skipped counts as passed, so a gate that ran only when they succeeded would let a pull request with a test in red through |
| Dependency submission | Sends the resolved sbt dependency graph to GitHub, which raises Dependabot alerts on known vulnerabilities |
| Dependency review | Pull requests only: fails if the change introduces a dependency with a known vulnerability of high severity or above |

The commands killed with `-9` at every point have a workflow of their own ([`kill-every-point.yml`](../../.github/workflows/kill-every-point.yml)), on demand and every Tuesday, in six jobs side by side: `run`, the commands that write Silver, the staging of Silver, `compact` (from P11.8), `vacuum` (from P12.3), and `erase` with `expire-quarantine` (from P12.4). `ci.yml` runs a few cells of each on every build, and reports the others as ignored; the workflow is run by hand before a change to how a run is recovered, or to what is said of a compaction, a vacuum, an erasure or an expiry that ended halfway, is merged. The run of each week is of `main`, the branch that GitHub schedules: it runs every cell of what is merged, whether or not anybody remembers to (from P11.10).

The stress runs have a workflow of their own ([`stress.yml`](../../.github/workflows/stress.yml)), on demand and every Monday, and not on pull requests: they take more than an hour and are evidence under load, not a gate. It runs `scripts/stress-logstore.sh` with the natural race at eight writers and 500 commits each, shows what each run's verifier found in the job summary, and keeps every report as an artifact. A change to the LogStore is run through it by hand, on its branch, before it is merged.

The demo of several processes of the engine has a workflow of its own ([`demo-engine.yml`](../../.github/workflows/demo-engine.yml)), on demand and every Thursday, and not on pull requests: it is evidence of what the processes make of each other as they run, and not a gate. It runs `scripts/demo-engine.sh`, puts the report of the run in the job summary, and keeps the report, a line for each process and for each run, what each process wrote and the commits of both tables as an artifact. A run that is incorrect fails the job; one that is inconclusive leaves it green, with a warning. `ci.yml` runs the demo at its least on every build, in the ninth part.

The demo of the example sources has a workflow of its own as well ([`demo.yml`](../../.github/workflows/demo.yml)), on demand and every Wednesday, and not on pull requests: it runs `scripts/demo.sh`, which fails at the first command that does not end in its code or does not say what it is to say, and where the lake does not hold to the table of the source. It is what keeps the demo that the README sends a reader to from rotting as the commands, their messages and the views change. Its report is the summary of the job, kept with what each command wrote for 30 days.

Each job of tests ends with the time of each of its suites (`scripts/suite_times.py`, from the JUnit reports of sbt), as a table in the summary of the job and as a notice on it, which the API of the checks gives with no token: the lists of the parts are made again from them when the parts drift apart. A part of the integration tests has a budget, 20 minutes of suites (`--budget`), and its job a warning when its suites took more: a part that takes the 30 minutes of its job is cut, and ends as cancelled, as a build that a push replaces does, so that a part that grows is said before it gets there. It is a warning and no failure, since the runner that a job gets decides a part of its time. The last time the parts were shared again (P11.10), the frozen claim and the shared rebuild of Silver went from the seventh part to the first, and the compaction cut off from its control plane joined the fifth: the first, the fifth and the seventh then took some 970, 930 and 1,100 seconds of their steps. In P12.0 the eighth went past its budget, with 1,227 to 1,310 seconds in three builds, and the two longest of the suites that the phase had added to it went to the fourth: the eighth then took 1,118 and the fourth 1,040. Every suite that no part lists falls in the eighth, so it is the one to watch ([discovery §20](../architecture/00-architecture-discovery.md#open-items-and-accepted-exceptions)). In the build of `main` that closed P12.0 the fourth took 1,262 seconds of step and the eighth 1,214, and the third 1,181: the suites came to some 8,800 seconds at their longest, too many for nine parts to take with what each costs besides. P12.1 made a tenth, of nine suites from the first, the third, the fourth, the fifth, the seventh and the eighth, some 880 seconds by the times of three builds: by those times no part has more than some 950 seconds of suites, nor some 1,110 of step on a slow runner. In its first build no step took more than 1,119 seconds, that of the second, on a runner where its suites took a fifth longer than they had at their longest; the suites that P12 adds are to be listed in the parts with most room by the last times of the runners.

Every job that runs sbt is set up by one local action ([`setup-build`](../../.github/actions/setup-build/action.yml)): the JDK, sbt, and the cache of what sbt downloads. The cache is found by the hash of the build definition, or failing that by the newest there is, so a change to the build downloads what it changed and not everything again. The job of the checks saves it, as it resolves and compiles the whole build and is the one that fetches scalafmt; the others read it, so what another job needs is something the build itself has: the plugin that resolves the dependency graph is one of the build's plugins for that reason.

What is left to download is asked of Maven Central, and of Google's mirror of it when Central answers 429 (Too Many Requests): the runners share their addresses, and Central limits how much one address may ask for. sbt is given the two in that order ([`.github/sbt/repositories`](../../.github/sbt/repositories)), which covers a library whose description Central refused. One whose description came and whose jar was then refused is not asked of the mirror: sbt downloads a jar from where its description came. So a command that fails on a 429 is run again by `scripts/retry-on-429.sh` with the mirror first, and only such a command: any other failure is the build's own. Outside CI, sbt downloads from where it always does.

The workflow token is read-only; only the submission job may write, to the dependency graph. Dependabot proposes updates for the pinned actions. The security baseline behind these checks is [ADR-0013](../adr/0013-application-security-baseline.md) §4–5.

```bash
scripts/check-pins.sh
python3 -I scripts/check_decisions.py && python3 -I scripts/check_links.py
sbt scalafmtCheckAll scalafmtSbtCheck checkBoundaries checkUnconnected Test/compile test   # needs Docker
```

## The demo of the example sources

One process at a time, and none killed: the two example sources from an empty lake to an erasure, each step the command line in a process of its own, held to its exit code and to what it says, and at the end the tables of the lake compared with the table of the source row by row. [What it does, with the report of a run](../demo.md).

```bash
scripts/demo.sh           # about ten minutes after the first build, ~4 GB of free memory, Docker; a PostgreSQL of its own (port 5433) and target/demo/sales/
scripts/demo.sh --clean   # removes both
sbt "integration-tests/testOnly *SalesOrdersSpec"   # what its comparison of the lake with the source refuses: no service, seconds
sbt demoLaunchers         # target/demo/bin/ingest and sales-orders: the command line and the generator as processes of their own, with the exit code of each
```

## The demo of several processes

Two sources of files, one of CSV and one of JSON, write one table of Bronze and one of Silver between them, and a third process compacts both tables and the quarantines of Bronze: each the command line in processes of its own, as a scheduler starts them, again and again while deliveries keep coming, with nothing that makes one meet another at any moment (discovery §17, P11.9). The load is many deliveries of new records and, between them, small ones that change records of an earlier delivery; the profile has the defaults of the compaction. The demo runs until it has shown the runs of both sources at one time on each table and a compaction of each that committed while a writer of it ran, or until its time is up, and is then held to its verifier (`MultiInstanceVerifier`: the log of each table against the registry and the control plane, what each compaction said, the rows on each side of its commit, and what each process logged against its runs, the line that ends the log of each run against its row among it), the ledger of each source, and what the generator says each table is to have. A writer, to what it shows, is a run that wrote to its table: one with a commit of data in the log of the table, once the processes have ended, and while it runs one that ended well with a batch. A run that found nothing new, that failed before it wrote, or that was abandoned is none (from P11.10).

Its verdict is the third line of its report, under its title: **correct**; **incorrect**, where anything is wrong, whatever it showed; or **inconclusive**, where nothing is wrong but it did not show all in its time. A compaction under the leases of its writers, and a run skipped for one, are said and not asked: they come of how the processes meet. Beside each thing, the report names the test that shows it at a moment that the test chooses (`FanInSpec`, `SilverFanInSpec`, `CompactionSpec`, `CompactionUnderLeasesSpec`): the demo shows what is real, and the tests the edge cases.

While it runs, a process of any of the three is killed with -9 now and then, and started again at once, as a scheduler retries a job that died (`KillPlan`): one in five of each role, 3 to 60 s after it was started. Which, and when, is of the seed alone: the same seed leaves the same deliveries and kills the same processes as long after their start, so that a run that found something wrong after a kill can be run again with its kills. Where in the engine a kill falls is of the speed of the machine, and the report says it of each: when, the last line that the engine logged, and what the control plane has of its last run. A process that was killed holds its leases until their time to live is past, which the drain waits for. Killing a process at each point of the engine, at a moment that the test chooses, is the workflow *Kill at every point*.

```bash
scripts/demo-engine.sh   # runs `sbt demoEngine` and lists the reports written: up to half an hour and more, ~4 GB of free memory, Docker
DEMO_MINUTES=60 DEMO_SEED=7 scripts/demo-engine.sh   # an hour at most, and the deliveries and the kills of a seed; what the processes do at one time is not of it
sbt "integration-tests/testOnly *MultiInstanceDemoSpec"   # the demo at its least, as CI runs it: a delivery of each source and a round of each process, a few minutes. It holds that each table was written by runs of both sources and of more than one process, that a compaction of each table was run, and that the three processes were alive at one time
```

Each run keeps its `report.md`, `invocations.tsv`, `runs.tsv`, `kills.tsv`, what each process wrote (`processes/`) and the commits of both tables (`tables/`) in `target/demo/<run>/`.

## Stress runs

Several writer JVMs commit to one Delta table at the same time. A verifier then checks the result against what each writer saw succeed ([ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md) §7). These runs take minutes, so `sbt test` leaves them out:

```bash
scripts/stress-logstore.sh   # runs `sbt stress` and lists the reports written: about 80 minutes, ~4 GB of free memory, Docker for the runs on PostgresLogStore
STRESS_NATURAL_RUNS=0 scripts/stress-logstore.sh   # without the ten natural runs of the GREEN spike: about 25 minutes
sbt "integration-tests/Stress/testOnly *SpikeGreenSpec"   # only the runs on PostgresLogStore (needs Docker)
sbt "integration-tests/Stress/testOnly *SpikeGreenKillSpec"   # only the writers killed inside a commit: about 9 minutes (needs Docker)
sbt "integration-tests/Stress/testOnly *SpikeGreenOutageSpec"   # only PostgreSQL killed in the middle of a run: about 6 minutes (needs Docker)
sbt "integration-tests/Stress/testOnly *SpikeGreenEpochSpec"   # only the writers that commit under an epoch and are taken over as they commit (needs Docker); STRESS_TAKEOVERS says how many times each
STRESS_WRITERS=8 STRESS_COMMITS=500 STRESS_NATURAL_RUNS=1 scripts/stress-logstore.sh   # the natural race at the size of the stress job in CI: about 9 GB of memory
scripts/stress-summary.sh   # one row for each report in target/stress: acknowledged, lost, and what the verifier found
```

Each run keeps its table, writer journals, logs and probes in `target/stress/<run>/`, next to its `report.md`.

### Results: Delta's default LogStore and `PostgresLogStore`

Three writer JVMs append to one table on `file://`, each in batches that carry a transaction identifier. RED is Delta's default configuration ([write-up](../spikes/logstore-red.md)). GREEN is the same harness and the same verifier on `PostgresLogStore` ([write-up](../spikes/logstore-green.md)). The runs are of 2026-11-13, 2026-11-16 and 2026-11-17, on one development machine, but for the one that says it was in CI; those under epochs are of 2026-11-19, on the same machine.

| | RED: Delta's default LogStore | GREEN: `PostgresLogStore` |
|---|---|---|
| **Widened window**: every writer is held at the point where a version is claimed | Lost a commit that its writer saw succeed in **7 runs of 7**, one of them in CI | **0 lost** of 60 commits in 2 runs, one on each side of the `INSERT`. Held before it, the writers found their version taken at the `INSERT` 52 times, and went on at the next one |
| **Natural race**: 3 writers × 200 commits, no fault injection | Lost commits in **2 runs of 7**, neither of them the one in CI | **0 lost** of 6,000 commits in 10 runs. Two writers were committing one version at the same time 376 times |
| **Natural race in CI**: 8 writers × 500 commits, on a runner of GitHub Actions | Not run at that size | **0 lost** of 4,000 commits in 1 run |
| **Every run on `PostgresLogStore`**, of the four suites, here and in CI | | **0 lost** of 10,954 commits in 33 runs: 6,477 in 21 runs on the development machine, 4,477 in the 12 runs of the stress job in CI |
| **A writer killed** with `kill -9` inside a commit, and started again | Not run | **0 lost, 0 written twice**, of 222 batches in 4 runs: a kill before the `INSERT`, one after it, one after the publish, and six at random moments |
| **PostgreSQL killed** in the middle of a run, and started again 30 s later | Does not apply | **0 lost, 0 written twice**, of 150 batches in 2 runs. Every attempt made meanwhile failed, 15 in each run, and was repeated |
| **Writers under epochs, taken over as they commit** ([ADR-0019](../adr/0019-a-commit-names-the-epoch-of-its-lease.md)): each process commits under an epoch, and a process under the next takes its writer over while it is still committing, and is not told | Does not apply | **0 lost, 0 written twice, and no commit of an epoch after a later one was announced**, of 510 batches in 2 runs. In one, each of 4 announcements was made while a commit of the earlier epoch was held with its version taken: every one waited for it, and was then told of that batch. In the other, 6 takeovers as they came, and the LogStore refused the next commit of all 6 processes that were taken over. With the lock taken out of the claim, the first run reports a commit after a later epoch at each of its 4 takeovers |
| **Readers** | The one that checks `.crc` sidecars fails on the replaced commit. The one that does not reads the table, without the commit | Both read every table |

The rows do not say equally much, and the write-ups keep them apart:

- **The widened window is the decisive evidence.** The race is made to happen on every commit, and the default LogStore fails in it every time.
- **The natural race is weak evidence.** The one RED run of the same day as GREEN lost nothing either: a clean natural run can be luck.
- **The kills at chosen points are the ones that count.** The six at random moments all fell outside a commit.
- **Two machines, local file systems, appends.** Three writers on a development machine, and eight in the stress job in CI, once. Object storage is not in these runs.

On the default LogStore Delta notices nothing: the lost commit's file is replaced, not removed, so the log has no gap. On `file://`, Hadoop's `.crc` sidecar usually goes stale, and every reader that checks it then fails. A reader that checks no sidecars, as on object storage, reads the table without error and without the commit. The fix is [ADR-0004](../adr/0004-postgresql-coordinated-delta-logstore.md): a version is claimed with an `INSERT` in PostgreSQL, and its commit is published as a hard link, which never replaces a file.
