# Dependency vulnerability triage

The register of known vulnerabilities in this project's dependencies that are **accepted** rather than fixed, as [ADR-0013 §4](../adr/0013-application-security-baseline.md) requires. Each entry has a reason and a review date.

**Baseline: 2026-11-14.**

| | |
|---|---|
| Commit | `b5c1b0d` |
| Stack | Spark 4.1.4 · Delta 4.4.1 · Hadoop 3.4.2 · log4j 2.24.3 |
| Open Dependabot alerts, at the baseline | **91**: 3 critical, 41 high, 45 moderate, 2 low |
| Advisories on the graph on 2026-12-23 | **92**: 3 critical, 42 high, 45 moderate, 2 low, by the public GitHub Advisory Database matched against the graph of `98c63cb2` by this review, and not read from the alerts of the repository ([the review](#review-of-2026-12-23-p125)) |
| Advisories on the graph on 2026-12-26 | **94**: 3 critical, 44 high, 45 moderate, 2 low, by the same count against the graph of `5470b111` ([the count](#count-of-2026-12-26-p128)). The two more came into the database on the evening of 2026-12-23, after the count of that day |
| Advisories on the graph from `4aea0043` (2026-12-26) | **90**: 3 critical, 41 high, 44 moderate, 2 low, by the same count: the four of `snappy-java` left the graph with the version that the build raises the library to (T-07) |
| Accepted | **90**, in 8 groups (T-01 to T-06, T-08 and T-09) |
| Fixed | **Four by a version**, those of `snappy-java` (T-07, decided 2026-12-26), the one library that the build raises above what Spark brings (see [Why no version overrides](#why-no-version-overrides)). **One closed by a control of the engine**: what a file of a landing zone reached of `lz4-java` (T-06) |
| Reviewed | **2026-12-23**, whole, at `98c63cb2` (P12.5), beside [the threat model](threat-model.md). Before it: 2026-11-28, at `5bb8663` (end of P8). Counted again on 2026-12-26 at `5470b111` (P12.8), and the two advisories that the count found triaged that day |
| Next review | **2027-03-23**, or earlier on a [trigger](#review-triggers) |

## Count of 2026-12-26 (P12.8)

The count alone, made again at the close of P12 as that of 2026-12-23 was made: the graph that CI submits (`scripts/dependency-snapshot.sh`, 229 versions of packages at `5470b111`), matched by package and range of versions against the public GitHub Advisory Database. It is no review of the register: every entry stands as the review of 2026-12-23 left it, but T-07, and T-09 is new. The two advisories that it found were triaged that day.

- **94**, the number that GitHub gives of the alerts of the repository on that day: 3 critical, 44 high, 45 moderate, 2 low. No package and no version of the graph changed since 2026-12-23. The two more are advisories that the database reviewed on the evening of that day (21:34 and 21:47 UTC), after the count.
- **GHSA-pm27-vjq7-f5fv**, `snappy-java` up to 1.1.10.8 (high; fixed in 1.1.10.9): `Snappy.compress(ByteBuffer, ByteBuffer)` writes past the end of a destination that is smaller than what it compresses needs. It belongs to T-07.
  - *The call is reached, and its fault is not, as read.* It is the call by which Parquet 1.16.0 compresses every page of every table that the engine writes, snappy being the codec of Parquet unless said. Parquet's compressor makes its destination as large as `Snappy.maxCompressedLength` of what it is to compress before it calls (`NonBlockedCompressor.compress`: the length, the capacity of its buffer against it, a buffer allocated anew, and then the call), which is the size that the library itself gives for a destination that is large enough. What is compressed is a page that the engine wrote, and no bytes of a file of somebody else.
  - *Read from the bytecode of `parquet-hadoop` 1.16.0*, of that compressor and of the other that Parquet has (`DirectCodecFactory.BaseCompressor.compress`, which allocates its destination by the same length before it calls). On the day of the count `SparkFileCodecsContractSpec` held what Parquet's decompressor asks of the library, and not its compressors: it holds both since.
  - *Decided (2026-12-26): fixed by a version.* The build raises `snappy-java` to 1.1.10.12, and the four advisories of the library leave the graph ([T-07](#t-07-snappy-java-fixed-in-the-build-by-111012-and-as-an-installation-of-spark-414-has-it)). The test holds what the two compressors of Parquet ask of the library, for where an installation of Spark has 1.1.10.8.
- **GHSA-j78m-9g88-c867**, `jjwt-impl` up to 0.13.0 (high; no version fixes it yet): a compressed JWE given to `DefaultJwtParser` is decompressed with no bound, to the memory of the process. The package is new to this register.
  - *Not reachable as the engine runs.* Spark 4.1.4 brings `jjwt` 0.12.6 for one class, `org.apache.spark.ui.JWSFilter`, the only one of `spark-core` that names the library (read from the jar): a filter that a deployment puts before the UI of Spark by `spark.ui.filters`. The engine serves no UI (D-245) and names no filter, and nothing of the engine parses a token.
  - *What would expose it:* a profile that turns the UI on with that filter, to whoever reaches the port of the UI, which [the threat model](threat-model.md) has as closed unless a profile says otherwise.
  - *Decided (2026-12-26): accepted, as [T-09](#t-09-jjwt-impl-0126-accept-while-the-ui-of-spark-is-off), for as long as the UI is off.*

## Review of 2026-12-23 (P12.5)

The whole register, entry by entry, with the triggers that the review of 2026-11-28 left for it: what a file that somebody else wrote reaches of Jackson (T-03) and of the codecs (T-06, T-07). It was made beside [the threat model](threat-model.md), and what it found was measured first, by tests with no code of the engine in them (`SparkJsonLinesContractSpec`, `SparkFileCodecsContractSpec`, `SparkLocalDiskContractSpec`).

- **The count.** The public GitHub Advisory Database, matched by package and range of versions against the graph that CI submits, gives **92** on 2026-12-23: one more than the 91 alerts that GitHub reported at the baseline and on 2026-11-28. The one more is GHSA-cggx-vw4r-j93f, of `bcprov-jdk18on` below 1.85 (high; T-02). It is a count of this review, said so: the alerts of the repository were not read, and may differ by what GitHub withdraws or groups.
- **The exposure model was wrong in one condition, since P5**: its inputs are not all trusted. Whoever writes files to a landing zone chooses their bytes. [It is written again](#exposure-model).
- **One advisory was reachable, and the register did not say so.** A file says which codec it is in, a file of Parquet in its footer and a file of text by the ending of its name, and `LZ4` of Parquet and the ending `.lz4` are decompressed by `lz4-java` 1.8.0: GHSA-vqf4-7m7x-wgfc, out-of-bounds memory operations on bytes that are not well formed (T-06). **Closed in the engine** (decided 2026-12-23): a file is given to what decompresses it only in a codec of a list, and one in another cannot be read, unless its source admits the codec (`connector.admit_codecs`; [ADR-0023](../adr/0023-a-file-that-cannot-be-read.md), as built in P12.5).
- **T-03 and T-07 are reachable as libraries, and none of their advisories is reached by a file**: each entry says why, and which test holds it.
- **T-08 was looked at again** after the layout of the log changed on 2026-12-12 (three more fields of the context, all strings): still not reachable.
- **T-01, T-02, T-04 and T-05 stand as written**, with one condition of theirs found to be the deployment's alone, and closed in the engine: where Spark's own ports listen ([the exposure model](#exposure-model)).
- **Three libraries are newly given work, and none has an advisory** on this date: `aircompressor` 2.0.3 (Parquet `LZ4_RAW`) and `zstd-jni` 1.5.7-6 (Parquet `ZSTD`), which a file of a landing zone reaches, and `commons-crypto` 1.1.0, by which Spark encrypts what it writes to the local disks of a process, on by default from P12.5.
- **The upgrade path was measured again**, against Spark 4.3.0 and Delta 4.5.0: [below](#upgrade-path).

## Review of 2026-11-28 (end of P8)

At commit `5bb8663` GitHub reports the same **91 alerts** on `main` (3 critical, 41 high, 45 moderate, 2 low), all of them of the packages of T-01 to T-08. Nothing was upgraded for them, and no entry of the register changed.

**Each alert by what brings its package in.** The classpaths were resolved by sbt at that commit: `cli/Runtime/dependencyClasspath` for the project's own, `cli/Compile/fullClasspath` for what the command line runs on, and `integration-tests/Test/dependencyClasspath` for the tests. The snapshot that CI submits has every configuration of every module, the tests among them.

| Group | What it is | Jars | Alerts |
|---|---|---|---|
| The project's own dependencies | What the build declares outside `provided` and test scope, and what that pulls in: `scala-library`, circe and cats, `snakeyaml-engine`, the PostgreSQL driver, HikariCP, `slf4j-api`, `checker-qual`, and Flyway with its modules for PostgreSQL and CockroachDB | 13 | **None** |
| What comes with Spark, Delta and Hadoop | What is `provided`: Spark, Delta, the client of Hadoop, and what they pull in, Netty, Jackson, log4j, Guava, ZooKeeper, `lz4-java`, `snappy-java` and Bouncy Castle among them | 193 | **All 91** (T-01 to T-08) |
| The tests and the build alone | Testcontainers and its module for Toxiproxy, docker-java, JNA, Gson and ScalaTest | 27 | **None** |

**What is deployed, here.** The application has no package of its own yet: a jar for `spark-submit` comes when something needs one (P11, E1). The command line runs as `sbt "cli/run …"`, on `cli/Compile/fullClasspath`: the 13 jars of the project and the 193 that are `provided`, which sbt supplies as a Spark installation would. So the packages with alerts are not in what the project ships, and they are in the process that runs it, as they would be under `spark-submit` from the jars of the installation. What bounds them is the [exposure model](#exposure-model).

**Triggers that came since the baseline, not assessed in this review.** The file connector reads Parquet since P5 (T-03, T-07), and it reads what any producer leaves in the landing zone, which the project did not generate: the condition of the exposure model that its inputs are trusted no longer holds for files. P8 bounds what a file can make a process hold (a value of CSV and a line of JSON, at 1,048,576 characters) and refuses a file that is not of its encoding, which is no assessment of the advisories of Jackson (T-03, the parser of each line of JSON) or of `snappy-java` (T-07, Parquet) against files from outside. Their entries stand as they were written until that assessment, which these triggers bring forward from 2027-02-14. *Decided on 2026-11-28:* it is made with P12, beside the threat model (`docs/security/`), whose inputs it is about: what a producer may put in a file of the landing zone, and which advisories of those two packages such a file can reach. *Made on 2026-12-23: [above](#review-of-2026-12-23-p125).*

## How alerts are produced

- CI submits the resolved sbt graph as one manifest (`scripts/dependency-snapshot.sh`), and Dependabot matches it against the GitHub Advisory Database.
- There is one alert per advisory and package. When two versions of one package are in the graph (as `snappy-java` 1.1.10.4 and 1.1.10.8 were until 2026-12-26), they share an alert.
- Withdrawn advisories raise no alert.
- **Gate.** The pull-request gate (dependency review) fails only on vulnerabilities a pull request **introduces**. This register covers the ones already present.

## Where the vulnerable packages come from

The project's own runtime classpath is everything outside `provided` and test scope. It holds `scala-library` and, since P2a.5, what the LogStore needs to reach its database: the PostgreSQL JDBC driver, HikariCP, `slf4j-api` and `checker-qual`. **No package on it has an open alert**: none of them had a published advisory when it was added (2026-11-14).

- At the baseline it also held `delta-storage`, the Unity Catalog client libraries that `delta-storage` pulls in, and through them log4j, slf4j-api and jsr305. log4j (T-08) was then the one group both on that classpath and with alerts.
- [ADR-0016](../adr/0016-delta-storage-provided-to-the-logstore-module.md) made `delta-storage` `provided` in the LogStore module and excluded the Unity Catalog libraries there. `sbt checkBoundaries` keeps them out.
- The alerts did not go away with them: the same packages are still in the graph through Spark and Delta.

The counts of the table are those of 2026-12-23, and those of T-07 and T-09 of 2026-12-26. Everything with alerts belongs to the **Spark and Delta runtime**, declared `provided`:

- the Spark installation supplies those jars at run time;
- the project only compiles and tests against them.

| Group | Packages | Version | Alerts (C/H/M/L) | Enters through | On the project's runtime classpath |
|---|---|---|---|---|---|
| T-01 | Netty (12 modules) | 4.2.7.Final | 46 (1/23/21/1) | `spark-core`, `spark-network-common` (`netty-all`) | No (`provided`) |
| T-02 | `bcprov-jdk18on` | 1.80 | 6 (2/3/1/0) | `netty-all` ← `spark-core` | No (`provided`) |
| T-03 | `jackson-core`, `jackson-databind` | 2.21.2 | 19 (0/8/11/0) | `spark-core`, `spark-sql`, `delta-spark` | No (`provided`) |
| T-04 | `guava` | 32.0.0-jre | 1 (0/1/0/0) | `curator-client` ← `spark-core` | No (`provided`) |
| T-05 | `zookeeper` | 3.9.4 | 2 (0/2/0/0) | `spark-core` | No (`provided`) |
| T-06 | `lz4-java` | 1.8.0 | 8 (0/3/4/1) | `spark-core` | No (`provided`) |
| T-07 | `snappy-java` | 1.1.10.12, raised by the build from 1.1.10.8 / 1.1.10.4 | 0 (4 until 2026-12-26: 0/3/1/0) | `spark-core`, Parquet; `hadoop-client-api` | No (`provided`) |
| T-08 | `log4j-api`, `log4j-core`, `log4j-layout-template-json` | 2.24.3 | 7 (0/0/7/0) | Spark; `delta-spark` → `delta-storage` → Unity Catalog client | No (`provided`) since P2a.2; yes at the baseline |
| T-09 | `jjwt-impl` | 0.12.6 | 1 (0/1/0/0) | `spark-core` | No (`provided`) |

## Exposure model

These conditions hold for every entry. If one of them changes, it is a review trigger. They were written again on 2026-12-23, with [the threat model](threat-model.md), which has the whole of it:

- The framework runs as **batch processes on one machine**, in Spark local mode. A cluster (E1) is not built, and is a trigger.
- **It runs no network service of its own.** Spark's own ports are the only listeners: two of the driver's, in local mode as well, with no authentication unless Spark is told to ask for it.
  - *Found on 2026-12-23, and closed with it:* the entries of T-01 say that those ports are not reachable from outside the machine, and nothing of the engine held them there: by itself Spark has them listen on the address of the machine on its network, and its UI on every address (`SparkListeningContractSpec`). From P12.5 the engine gives a session of a local master the loopback as the host of its driver, and no session serves the UI, unless the profile says otherwise (`ListeningOfARunSpec`; D-245). A profile that opens them to a network is a trigger.
- **What the engine reads is not all trusted:**
  - **A file of a landing zone is not.** Whoever writes it chooses its name, its codec and its bytes. What such a file reaches is bounded by controls of the engine, each with a test: the landing zone, a list of codecs, the length of a value and of a line, the encoding ([the threat model](threat-model.md#a-file-of-a-landing-zone)). The entries of T-03, T-06 and T-07 say what is left of each library behind them.
  - A source database is trusted with its rows, and with nothing that reaches a library of this register: the driver of PostgreSQL is the project's own dependency, with no advisory.
  - The tables of the lake, and the blocks that Spark keeps on the local disks of a process, are written by the engine and read back by it. The blocks are in a directory of the process's user alone, and encrypted, from P12.5.
- Spark's RPC TLS (`spark.ssl.rpc.enabled`) and Standalone high availability (`spark.deploy.recoveryMode=ZOOKEEPER`) are **off**.

## Why no version overrides

`dependencyOverrides` can raise a transitive version in the build. For these packages that would be the wrong fix:

- **It would not change what runs.** Under `spark-submit`, the jars of the Spark installation come first on the classpath. An override changes only the classpath the tests use, so the tests would pass against versions that never run in practice. `Dependencies.log4jAlignment` exists to prevent exactly that drift for log4j.
- **Spark is tested only against the versions it ships.** Netty's modules must all share one version, and a library that Spark's network layer or its JSON and Parquet readers rely on would be swapped under them in tests only.
- **The real fix is upstream:** a Spark or Delta release that ships patched versions. That is a stack decision (ADR-0014), not an alert fix.

**One exception: `snappy-java` (decided 2026-12-26).** The build raises it to 1.1.10.12 in every classpath (`Dependencies.snappyRaised`), where Spark 4.1.4 brings 1.1.10.8. What makes it one:

- **It is one jar, with no module to keep in step with it**, at a later patch of the same line. 1.1.10.9 is the fix of the four advisories and no more; 1.1.10.10 mends what that fix left in the streams; and 1.1.10.12 is the version that the master of Spark names (read on 2026-12-26; its branches of 4.1 and 4.2 name 1.1.10.8).
- **It does change what runs here.** The application has no package of its own: every command runs on the classpath that sbt resolves, the demo and the tests too, and that is the classpath with the version raised.
- **What it does not change** is an installation of Spark 4.1.4, whose own `snappy-java` 1.1.10.8 comes first under `spark-submit`. There T-07 stands as it was accepted, with what each advisory needs to be reached held by a test.
- **What holds it.** `checkBoundaries` fails on a classpath with another version of the library. `SparkFileCodecsContractSpec` reads and writes Parquet in snappy on it, and a file of text in `.snappy` where a source admits it (`CodecsOfASourceSpec`).
- **When it goes.** With the Spark that brings 1.1.10.9 or later: the version is then Spark's again, as every other is.

## Register

### T-01 Netty 4.2.7.Final: accept

- **Use in Spark.** Spark's RPC, block transfer and shuffle run Spark's own binary protocol over Netty's transport, codec and handler modules. The Spark UI is served by Jetty, not Netty.
- **Modules Spark does not use.** `netty-all` also puts these on the classpath, though Spark does not use them: the HTTP, HTTP/2, HTTP/3, QUIC, DNS, SPDY, proxy and compression codecs (`codec-http*`, `codec-classes-quic`, `codec-dns`, `resolver-dns`, `handler-proxy`, `codec-compression`). Together they account for 38 of the 46 alerts.
- **`netty-handler` (1 critical, 3 high, 1 medium).** All five concern TLS and SNI handling (`SniHandler`, the `ClientHello` reassembly, trust-manager wrapping) or `IpSubnetFilter`. Spark's RPC TLS is off, and SNI and subnet filtering are not used.
- **epoll/kqueue transport (1 high, 2 medium).** These are denial-of-service and descriptor-leak bugs on the socket. Spark's ports are not reachable from outside the machine or the Docker network, **as the engine has them from P12.5**: on the loopback for a session of a local master, unless a profile says otherwise ([the exposure model](#exposure-model)).
- **Fixed in:** Netty 4.2.17.Final, for all of them. Spark 4.3.0 ships 4.2.13.Final, which fixes some.
- **GitHub dismissal reason:** *Vulnerable code is not actually used.*

<details><summary>Advisories (46)</summary>

- `netty-handler`: GHSA-c4c3-7fpv-j4q5 (critical), GHSA-3qp7-7mw8-wx86, GHSA-c653-97m9-rcg9, GHSA-x4gw-5cx5-pgmh, GHSA-fccg-mwvh-qqg4
- `netty-codec-http`: GHSA-57rv-r2g8-2cj3, GHSA-6jqx-86gh-f27w, GHSA-f6hv-jmp6-3vwv, GHSA-jppx-w49h-x2qq, GHSA-mvh2-crg5-v77c, GHSA-pwqr-wmgm-9rr8, GHSA-38f8-5428-x5cv, GHSA-4mp9-239f-g9hg, GHSA-6cqp-g7gg-8hr5, GHSA-84h7-rjj3-6jx4, GHSA-8c42-7qj2-3j46, GHSA-gcjf-9mgh-3p7g, GHSA-hvcg-qmg6-jm4c, GHSA-m4cv-j2px-7723, GHSA-q4f6-jm68-57ww, GHSA-v8h7-rr48-vmmv, GHSA-xxqh-mfjm-7mv9
- `netty-codec-http2`: GHSA-93wv-jw9v-4972, GHSA-f6hv-jmp6-3vwv, GHSA-w9fj-cfpg-grvv, GHSA-563q-j3cm-6jxm, GHSA-5x3r-wrvg-rp6q, GHSA-c2gf-v879-257j, GHSA-c69g-56f8-xwqj
- `netty-codec-http3`: GHSA-2c5c-chwr-9hqw, GHSA-4grm-h2qv-h6w6, GHSA-c2rx-5r8w-8xr2, GHSA-hpcc-26xq-25fv
- `netty-codec-classes-quic`: GHSA-cmm3-54f8-px4j, GHSA-cq4q-cv5g-r8q5
- `netty-codec-compression`: GHSA-558v-64gr-wgg4, GHSA-mj4r-2hfc-f8p6
- `netty-codec-dns`: GHSA-cm33-6792-r9fm, GHSA-mfg7-5gfp-c4w3
- `netty-resolver-dns`: GHSA-5pvg-856g-cp85, GHSA-676x-f7gg-47vc, GHSA-xmv7-r254-6q78
- `netty-transport-classes-epoll`: GHSA-rwm7-x88c-3g2p
- `netty-transport-native-epoll`, `netty-transport-native-kqueue`: GHSA-w573-9ffj-6ff9
- `netty-handler-proxy`: GHSA-45q3-82m4-75jr (low)

</details>

### T-02 Bouncy Castle `bcprov-jdk18on` 1.80: accept

- **How it enters.** `netty-all` brings it in for optional TLS features (certificate and PEM handling).
- **Exposure.** Neither Spark's RPC with TLS off nor this project calls it. The advisories cover GOST CTR keystream reuse, a name-constraints bypass, a timing channel, an LDAP injection, ASN.1 parsing depth and, counted on 2026-12-23, a verification of RSA PKCS#1 signatures that skips bytes of the hash.
- **Fixed in:** 1.85. It is no longer in the graph with Spark 4.3.0.
- **GitHub dismissal reason:** *Vulnerable code is not actually used.*
- **Advisories:** GHSA-574f-3g2m-x479 (critical), GHSA-9pwp-9qqc-pr26 (critical), GHSA-p93r-85wp-75v3, GHSA-qp49-qgx5-5m26, GHSA-cggx-vw4r-j93f, GHSA-c3fc-8qff-9hwx.

### T-03 Jackson 2.21.2: accept; a file reaches the parser, and none of its advisories

- **What reaches it.** Spark's JSON data source parses each line of a file with `jackson-core`, and so does the engine's own look at the lines of a file of JSON; Delta reads its transaction log with Jackson. A file of JSON that somebody else wrote **does** reach the `jackson-core` parser, since P5.
- **`jackson-core` (3 high), each against such a file** (reviewed 2026-12-23):
  - GHSA-r7wm-3cxj-wff9, the parser that is fed its bytes in pieces: neither Spark nor the engine makes one. Text is read by the parser of characters and bytes by the parser of a stream.
  - GHSA-7hhh-6rmp-j9qf, the parser of a `DataInput`, whose report of a token that is none has no bound: never made either. In the parsers that are made, what a failure says of such a token is cut.
  - GHSA-p6pp-m3f8-5c89, a pattern that backtracks in `NumberInput.looksLikeValidNumber`: called by `jackson-databind` when it makes a number of a text, which no read of a file does. Spark makes the values of a row itself, from the tokens of the parser.
  - `SparkJsonLinesContractSpec` holds which parser is made, and that Jackson's own bounds stand in it: 1,000 levels of nesting, a number of 1,000 characters, a string of 20,000,000. `JsonLinesSpec` holds that a line beyond one is no record. A line is 1,048,576 characters at most before any parser sees it ([ADR-0023](../adr/0023-a-file-that-cannot-be-read.md), as built in P8.11).
- **`jackson-databind` (5 high, 11 medium).** These need features that no read of a file uses: polymorphic typing and `PolymorphicTypeValidator`, `@JsonView`, `@JsonIgnore`, `InetSocketAddress`, `Path` and `XMLGregorianCalendar` deserialisation. What databind reads here is what the engine and Delta wrote: the log of a table.
- **Why accept.** No advisory of the group is reached by what somebody else writes, and the fix cannot be applied without moving Spark (see [Why no version overrides](#why-no-version-overrides)). Up to 2026-12-23 this entry was accepted for its inputs being trusted, which they were not.
- **Fixed in:** 2.21.7. Spark 4.3.0 still ships 2.21.2.
- **What changes it.** A reader of JSON that makes another parser (one fed in pieces, as a reader that streams), a use of databind on what a file holds, or a bound of Jackson raised by a setting: `SparkJsonLinesContractSpec` fails for the first and the third.
- **GitHub dismissal reason:** *Vulnerable code is not actually used.* (Up to 2026-12-23: *Risk is tolerable to this project.*)

<details><summary>Advisories (19)</summary>

- `jackson-core`: GHSA-7hhh-6rmp-j9qf, GHSA-p6pp-m3f8-5c89, GHSA-r7wm-3cxj-wff9
- `jackson-databind`: GHSA-cxp5-3px4-pw24, GHSA-j3rv-43j4-c7qm, GHSA-q4xh-88c3-wmh7, GHSA-rmj7-2vxq-3g9f, GHSA-wv8q-qhhj-9h54, GHSA-3pjw-73gf-8qr5, GHSA-5gvw-p9qm-jgwh, GHSA-5hh8-q8hv-fr38, GHSA-5jmj-h7xm-6q6v, GHSA-9fxm-vc8v-hj55, GHSA-gx83-3vf8-gh7j, GHSA-hgj6-7826-r7m5, GHSA-mhm7-754m-9p8w, GHSA-rcqc-6cw3-h962, GHSA-vvgp-rfg2-7rr6, GHSA-wjgm-6hv5-3cvf

</details>

### T-04 Guava 32.0.0-jre: accept

- **How it enters.** Through Apache Curator, which Spark uses only for ZooKeeper-based Standalone high availability.
- **Exposure.** The advisory needs Java deserialisation of attacker-supplied Guava collections. Nothing in this project or in the Spark paths it uses does that.
- **Fixed in:** 33.7.2. Spark 4.3.0 still resolves 32.0.0-jre.
- **GitHub dismissal reason:** *Vulnerable code is not actually used.*
- **Advisory:** GHSA-xxph-c9ww-hj94.

### T-05 ZooKeeper 3.9.4: accept

- **Use in Spark.** Only for Standalone master high availability, which is off. E1 runs a single master.
- **Fixed in:** 3.9.5. Spark 4.3.0 ships it.
- **GitHub dismissal reason:** *Vulnerable code is not actually used.*
- **Advisories:** GHSA-7xrh-hqfc-g7qr, GHSA-crhr-qqj8-rpxc.

### T-06 `lz4-java` 1.8.0: accept, with what a file reached of it closed in the engine

- **Use in Spark.** Spark's default codec for shuffle, broadcast and spill blocks (`spark.io.compression.codec=lz4`), and for what a batch keeps on the local disks of its process. The decoder bugs (out-of-bounds reads, unvalidated lengths, recursion) need crafted compressed input, and Spark decompresses there only blocks that the same process wrote: in a directory that no other user may write to, and encrypted, from P12.5 (D-242, D-244).
- **A file of a landing zone reached it, and no longer does by default** (found and decided 2026-12-23). A file says its own codec. A file of Parquet whose columns say `LZ4`, and a file of CSV or JSON whose name ends in `.lz4`, in whatever case, are decompressed by Hadoop's codec over `lz4-java`, the native one here (`SparkFileCodecsContractSpec`): GHSA-vqf4-7m7x-wgfc, and the allocations by a length that the bytes declare. The engine now gives a file to its decompressor only in a codec of a list, in which these are not, and such a file cannot be read (`FileCodecs`; `CodecsOfASourceSpec`; D-243). `LZ4_RAW` of Parquet is another library, aircompressor, with no advisory, and is read.
- **What is left.** A source that says `connector.admit_codecs: [lz4]` gives its files to this library again: it says that whoever writes them is trusted with it. And the look at the codec and the read are two opens of a file (ADR-0023 §7).
- **Native-library extraction (GHSA-mcr4-qmvw-px4g).** The library extracts itself into the temporary directory of the JVM, which every user may write to, and `spark.local.dir` does not move it: it matters on a machine of several users, where the JVM is to be given a temporary directory of its own ([the guide](../operations/running-a-source.md#what-a-deployment-is-to-keep-closed)). The development machine has one user.
- **Fixed in:** no release of `org.lz4:lz4-java`, which is no longer maintained, but for GHSA-vqf4-7m7x-wgfc alone (1.8.1). The others are fixed only in the `at.yawk.lz4` fork, which Spark 4.3.0 uses at 1.11.0: six advisories are still open against it there, and the one that a file reached is not among them. With that upgrade `LZ4` could be read by default again, once the contract tests of the codecs pass on it (discovery §20).
- **GitHub dismissal reason:** *Risk is tolerable to this project.*
- **Advisories:** GHSA-cmp6-m4wj-q63q, GHSA-mcr4-qmvw-px4g, GHSA-vqf4-7m7x-wgfc, GHSA-4v53-57pg-c464, GHSA-6cx8-rjf8-pr8g, GHSA-gm45-99xc-r7wv, GHSA-xx22-p4ch-683r, GHSA-343h-94h5-c4wr (low).

### T-07 `snappy-java`: fixed in the build by 1.1.10.12, and as an installation of Spark 4.1.4 has it

- **Fixed by a version (decided 2026-12-26).** The build raises the library to 1.1.10.12, past its four advisories, which left the graph: [the one exception](#why-no-version-overrides) to what this register does with what Spark brings. The rest of this entry is what stands where the library is still 1.1.10.8, in the `jars/` of an installation of Spark 4.1.4 under `spark-submit`: accepted there, as it was here until that day.
- **Use.** Snappy is the default Parquet codec, so the project's Delta tables are snappy-compressed Parquet, and **a file of Parquet of a landing zone is a source since P5**: bytes that somebody else wrote reach the library. Up to 2026-12-23 this entry said that the file sources were CSV and JSON.
- **What Parquet asks of it** (reviewed 2026-12-23): two calls, a buffer decompressed into a buffer and the length that the bytes declare (`Snappy.uncompress(ByteBuffer, ByteBuffer)`, `Snappy.uncompressedLength(ByteBuffer)`), read from the class of Parquet's own decompressor by `SparkFileCodecsContractSpec`, which fails if a later Parquet calls another.
  - GHSA-gwq9-9ffj-mvrv, a heap overflow in the methods that decompress into arrays of a type (`uncompress*Array`): not called.
  - GHSA-xqrx-qh46-34m7, unchecked ranges in `Snappy.arrayCopy` and `SnappyOutputStream.rawWrite`: not called by a read.
  - GHSA-q233-g92q-qxp6, memory reserved by the length that the bytes declare: **reached**. A page that declares more than it has makes Parquet reserve a buffer of that size, and the process ends in 52 for want of memory; the batch stays planned, and every run fails so until the file is taken away. Accepted on 2026-11-28 with every such failure of a read (ADR-0023, as built in P8.11m), and confirmed here: it is a run that stops, by whoever may write to the landing zone, and no more.
- **A file of text whose name ends in `.snappy`** is Hadoop's codec, over the same library by other calls. It is not in the list of the codecs that a file is read in, and cannot be read unless its source admits it (D-243).
- **Where 1.1.10.4 comes from.** `hadoop-client-api`, which `delta-pg-logstore` declares `provided`.
- **What a write asks of it** (read 2026-12-26): two calls, the length that a destination is to have and a buffer compressed into a buffer (`Snappy.maxCompressedLength(int)`, `Snappy.compress(ByteBuffer, ByteBuffer)`), by each of the two compressors that Parquet has, read from their classes by `SparkFileCodecsContractSpec`.
  - GHSA-pm27-vjq7-f5fv, a write past the end of a destination that is too small, in that `compress`: called, and **not reached, as read**. Each compressor gives its destination the length that the library says before it compresses (`NonBlockedCompressor.compress`, `DirectCodecFactory.BaseCompressor.compress`); the test holds which calls are made, and not that order. What is compressed is a page that the engine wrote.
- **Fixed in:** 1.1.10.9. Spark 4.3.0 still ships 1.1.10.8; the master of Spark names 1.1.10.12.
- **What changes it.** A Parquet that asks more of the library, which the tests above tell; a source that admits `snappy` for files of text; a Spark that brings 1.1.10.9 or later, with which the override goes.
- **In GitHub.** The alerts close by themselves once the graph of `main` has the version raised.
- **Advisories:** GHSA-gwq9-9ffj-mvrv, GHSA-q233-g92q-qxp6, GHSA-xqrx-qh46-34m7, GHSA-pm27-vjq7-f5fv.

### T-08 log4j 2.24.3: accept

- **How it enters.** Through Spark, and through the Unity Catalog client libraries that `delta-storage` pulls in, which ask for log4j 2.25.3.
  - Until P2a.2 the LogStore module declared `delta-storage` at compile scope, which made this the only group on the project's own runtime classpath. ADR-0016 changed the scope to `provided` and excluded those libraries from the module.
  - `Dependencies.log4jAlignment` pins every log4j module to Spark's 2.24.3 on the classpaths that still have it, because that is the version that runs under `spark-submit`.
- **Exposure.** The advisories concern components this project does not configure: `XmlLayout`, `Log4j1XmlLayout`, `Rfc5424Layout`, `SocketAppender` TLS hostname verification, and the encoding of non-finite floats in `JsonTemplateLayout` and `MapMessage`. The log4j configurations in the repository are a console appender each: the command line's, with `JsonTemplateLayout` since P11.6, and the tests' (`log4j2-test.properties`), with a `PatternLayout`.
- **What changes it.** P11 adds JSON logs. If they use `JsonTemplateLayout` or `MapMessage`, GHSA-w35j-pv5h-q9q9 and GHSA-qv9r-c865-cp47 become reachable, because metrics such as rates can be `NaN` or infinite. That is a review trigger.
  - *Reviewed at P11.6 (2026-12-09): still not reachable.* The command line logs with `JsonTemplateLayout` and a template of its own (`lakehouse-ingestion/log-layout.json`), whose every field is a string: the message and the stack are written by patterns, which format any message to text, a `MapMessage` among them; the other fields are a timestamp by a pattern, the level, the logger and the thread by their names, and fields of the MDC, which are strings. No value of a line is written as a number of JSON, which is what both advisories are of. `CommandLogLayoutSpec` logs a parameterized message, an object message and a `StringMapMessage` with `NaN` and infinities, and each line is JSON with every value text. A template that writes a field with the resolver `message` unstringified, or a number of its own, triggers the review again.
  - *Reviewed on 2026-12-23: still not reachable.* The template changed on 2026-12-12, by three more fields of the context of a line, which are strings as the others are.
- **Fixed in:** 2.25.4, except `log4j-api`, which needs 2.25.5. Spark 4.3.0 ships 2.25.4.
- **GitHub dismissal reason:** *Vulnerable code is not actually used.*
- **Advisories:** GHSA-qv9r-c865-cp47 (`log4j-api`), GHSA-3pxv-7cmr-fjr4, GHSA-445c-vh5m-36rj, GHSA-6hg6-v5c8-fphq, GHSA-h383-gmxw-35v2, GHSA-vc5p-v9hr-52mj (`log4j-core`), GHSA-w35j-pv5h-q9q9 (`log4j-layout-template-json`).

### T-09 `jjwt-impl` 0.12.6: accept, while the UI of Spark is off

- **How it enters.** Spark 4.1.4 brings `jjwt` 0.12.6 for one class of `spark-core`, `org.apache.spark.ui.JWSFilter`, the only one that names the library (read from the jar): a filter that a deployment puts before the UI of Spark by `spark.ui.filters`, and that reads a signed token of each request.
- **The advisory.** GHSA-j78m-9g88-c867 (high): a compressed JWE given to `DefaultJwtParser` is decompressed with no bound, to the memory of the process. Up to 0.13.0, and no version fixes it yet.
- **Exposure: none, as the engine runs.** No session of the engine serves the UI (D-245, `ListeningOfARunSpec`), the engine names no filter, and nothing of the engine reads a token.
- **The condition (decided 2026-12-26): accepted for as long as the UI is off.** A profile that says `spark.ui.enabled: true` takes it out of what was accepted, and with that filter gives whoever reaches the port of the UI a token to send. A deployment that turns the UI on triages it again first. [The threat model](threat-model.md) and [the known limitations](../architecture/known-limitations.md#security-and-operation) say so where they say what turning the UI on does. Whether the call that the filter makes reaches the flaw was not read.
- **Fixed in:** no version, on 2026-12-26.
- **GitHub dismissal reason:** *Vulnerable code is not actually used.*
- **Advisories:** GHSA-j78m-9g88-c867.

## Upgrade path

The fix for most of this register is a newer Spark.

- **Candidate, on 2026-12-23.** Spark 4.3.0 with Delta 4.5.0 built for it (`delta-spark_4.3_2.13`). It brings Scala 2.13.18, Hadoop 3.5.0, log4j 2.25.4 and Parquet 1.17.0.
- **Measured effect.** Resolving that graph against the advisory database of 2026-12-23 leaves **56 advisories (1 critical, 22 high, 32 moderate, 1 low)**, where the graph of today has 92:
  - T-02 and T-05 disappear;
  - T-08 drops from 7 to 1;
  - T-01 drops from 46 to 26;
  - T-06 becomes the fork `at.yawk.lz4:lz4-java` 1.11.0, with 6, none of them the one that a file of a landing zone reached.
- **Not changed by it:** T-03 (19), T-04 (1) and T-07 (3; out of the graph since 2026-12-26, by the build).
- **What the measurement is.** A resolution of the graph, and no more: nothing was compiled or tested against those versions.
- *At the baseline (2026-11-14)* the candidate was Spark 4.2.1 with Delta 4.4.1 built for it, measured at the same 56.

Moving the stack is a decision for ADR-0014, not for this register.

**Decision (2026-11-14, kept on 2026-12-23): stay on Spark 4.1.4** (ADR-0014 unchanged). The upgrade is a phase of its own, after the portfolio:

- **When to reconsider:** at each review of this register.
- **What to repeat then:** the measurement above, against the advisory database of that date and the latest Spark and Delta releases.
- **What else to weigh against the advisories it would remove:** a move changes Scala, Hadoop, Parquet and log4j at once. The contract tests of Spark and Delta are what says what changed under the engine: which library a file is given to (`SparkFileCodecsContractSpec`), what a commit asks of the LogStore, what Delta records of a write. They, the smoke tests and the LogStore's stress run would be run again first.

## Review triggers

Review the register on **2027-03-23** at the latest. Review it earlier when:

- the Spark, Delta, Hadoop or Parquet version changes;
- a contract test of what a file reaches fails: `SparkFileCodecsContractSpec`, `SparkJsonLinesContractSpec`;
- the engine reads a format or a codec from a landing zone that it does not read today, or a deployment admits one (`connector.admit_codecs`) for files of somebody it does not trust (T-06, T-07);
- the template of the log writes a value that is not a string (T-08);
- a profile turns the UI of Spark on (T-09);
- Spark's RPC TLS, Standalone high availability, a cluster, or any network exposure beyond the loopback of the machine is turned on (T-01, T-02, T-04, T-05);
- [the threat model](threat-model.md#what-would-change-this-model) is read again for one of its own;
- a new alert appears. The pull-request gate blocks new ones that a change introduces. A new advisory against an existing package appears as an alert and is triaged here.

*To look at in the review of 2027-03-23* (decided 2026-12-25): a file of CSV or JSON whose name ends in `.zst` or `.zstd` is read by a codec of Spark's own over `zstd-jni` (`org.apache.spark.io.ZStdCompressionCodec`, reached through `HadoopCodecStreams`; `SparkFileCodecsContractSpec`), the library that reads `ZSTD` of Parquet by default, and it is read only under `connector.admit_codecs: [zstd]`. Read that class and its advisories then, and those of `zstd-jni` at its version: if it is clean, zstd of text goes to the codecs that every source of CSV and JSON reads.

*Triggers that were met, and when they were answered:* structured logging in P11 (T-08, 2026-12-09); files that the project did not generate, and Parquet as a source format, from P5 (T-03, T-06, T-07, 2026-12-23).

## Procedure

1. **New alert.** If the package is on the project's own runtime classpath and a patched version exists that matches what runs under `spark-submit`, fix it. Otherwise add it to an existing group or a new one, with a reason. A package that Spark brings is raised in the build only as `snappy-java` was, for what [Why no version overrides](#why-no-version-overrides) says of it.
2. **In GitHub.** Dismiss the alert with the reason given for its group, and the comment `Triaged: docs/security/dependency-triage.md T-0x, review 2027-03-23`.
3. **At review.** Update the baseline, the counts and the next review date. An entry whose package left the graph is removed, and its alerts close by themselves.
