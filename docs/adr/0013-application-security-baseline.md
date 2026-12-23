# ADR-0013 — Application security baseline

| | |
|---|---|
| **Status** | Accepted (Phase 0 closure, 2026-11-10) |
| **Related** | [ADR-0003](0003-control-plane-in-postgresql.md), [ADR-0004](0004-postgresql-coordinated-delta-logstore.md), [ADR-0007](0007-metadata-format.md), [ADR-0011](0011-storage-profiles.md) |
| **Amended by** | [ADR-0023](0023-a-file-that-cannot-be-read.md) (P8.7a, 2026-11-27): a file outside the root is refused when it is listed under `fail`, as P5 built it, and is planned and recorded as `FAILED` without being opened under `skip`. §2 keeps its original text. |

## Context

Discovery §11 covers **data governance**: secrets, PII, masking and GDPR. It does not cover the **application's own attack surface**: the places where input crosses a trust boundary into code that acts on it.

| Input | What the code does with it | Threat |
|---|---|---|
| Source metadata (YAML) | Identifiers become SQL; paths become filesystem access | SQL injection; path traversal; parser abuse |
| Landing directory | Written by producers; listed and read by the engine | A symlink or crafted name reaching files outside the landing root |
| Coordination and control databases | Every commit to every table goes through the coordination store | An over-privileged role turns a bug or a leaked credential into corruption of every table |
| Dependencies and container images | Run with the engine's privileges | Known vulnerabilities; unpinned images changing under us |

**Configuration is treated as untrusted input to the engine**, although it is reviewed in git, for three reasons:
- defence in depth;
- the metadata may later come from tables or a UI (ADR-0007, future evolution);
- a typo must never become a destructive statement.

## Decision

Levels follow the project convention: *Required*, *Recommended*, *Enterprise*, *Future*.

### 1. SQL — validated identifiers, no concatenated SQL (Required)

**Identifiers.** Every identifier that comes from configuration is parsed into a `SqlIdentifier` value type in `core` during startup validation. That covers `connector.table`, `watermark.column`, `keys`, `columns` and `partition_by`.
- The grammar is an **allow-list**: `[A-Za-z_][A-Za-z0-9_]*`, at most 63 bytes (PostgreSQL `NAMEDATALEN − 1`), at most `schema.table` qualification. Anything else is a validation error that names the file and the field.
- Names that need quoting (spaces, hyphens) are rejected in the MVP. Identifiers are always quoted when used, so a wider grammar would also be safe. Relaxing the grammar later is a validation change, not a security change.

**No SQL assembled from config or data values:**
- **Our own JDBC** (control plane, LogStore): `PreparedStatement` with bind parameters only. SQL text is a compile-time constant, and schema names are fixed by the migrations.
- **Spark JDBC reads:**
  - The table goes to the `dbtable` option as the identifier quoted by the dialect (`JdbcDialects.get(url).quoteIdentifier`). The `query` option is never fed assembled text.
  - Watermark bounds and key filters are DataFrame predicates (`col(c) > lit(v)`). Spark pushes them down and renders the literals through the dialect.
  - Spark writes the final SQL; our code concatenates nothing. Pushdown is also the performance requirement (§18 of the brief), so the safe path and the fast path are the same path.

**Tests:**
- **Unit (P3)**, malicious corpus, all rejected:
  - `orders; DROP TABLE orders` and `orders--`;
  - `orders" OR "1"="1` and `public.orders.extra`;
  - empty, whitespace-only, 64-byte and NUL-containing names;
  - Unicode look-alikes (Cyrillic `о` in `оrders`).
- **Integration (P6)**, against real PostgreSQL:
  - a text watermark or key value `'; DROP TABLE canary; --` is read back as data, and `canary` still exists;
  - a mixed-case table name is quoted correctly.

### 2. Paths confined to allowed roots (Required)

Each lake profile declares a `landing.root` next to `lake.uri` (ADR-0011). Source paths and target table paths are **relative** to their root.

- **Static validation (P3):** reject absolute paths, URI schemes, `..` or empty segments, backslashes, percent-encoded sequences and NUL.
- **Runtime check (P5):**
  - The engine canonicalises with the same rules as ADR-0011, which resolve symlinks on `file://`. The result must lie under the canonical root.
  - The check runs on the source directory **and on every listed file**, because a symlink inside the landing directory can point anywhere.
  - A file outside the root is handled like an unreadable file (ADR-0008): a `FAILED` record with reason `path_outside_root`, then the source's file-error policy. It is never skipped silently.
- **Targets** obey the same rule. `bronze/../../x` would write outside the lake. On `s3a://`, containment means the same bucket and key prefix.
- **Tests:**
  - `../`, `a/../../b`, `/etc/passwd`, `file:///etc`, `s3a://other-bucket/x`, `%2e%2e/` and `..\`;
  - a symlinked file and a symlinked directory inside the landing directory that point outside the root;
  - a target escaping the lake root.

*As built (P3.2, 2026-11-17):* `SqlIdentifier`, `QualifiedName` and `RelativePath` in `core`.
- **The static validation of paths is an allow-list too**, where the text above lists what to reject. A path is segments separated by `/`; a segment starts with a letter or a digit of ASCII and goes on with letters, digits, `_`, `-`, `.` and `=`. Everything in the list above falls outside it, and so does what the list did not think of: a glob, a `~`, a look-alike of `..` in Unicode.
- **Names that Spark and Delta treat as hidden are refused**, those that start with `_` or `.`. A target that ended in `_delta_log` would be the log of another table.
- **A path is written one way**: no `/` at the end, no empty segment, no `.`. Two texts never name one place.
- **A refusal names the character by its code point and does not repeat the text**, for names and for paths: what was written may be something a terminal obeys, or a letter that is not the one it looks like.

### 3. Least privilege in PostgreSQL (Required)

Discovery v2 §11 rated separate roles as *Recommended*. **They are now Required**, with one addition: the data path cannot delete coordination rows.

| Role | Privileges | Used by |
|---|---|---|
| `ingest_migrator` | Owns schemas `control` and `delta_coordination`; DDL | Flyway only. Never at runtime. |
| `ingest_control` | DML on `control`; read access to commit entries for the lineage views (`v_table_commits`) | Engine |
| `ingest_coordination` | `SELECT` and `INSERT` on `coordinated_table`, `commit_entry` and `table_taint`. `UPDATE` only of `complete` and `completed_at` on `commit_entry`. `SELECT` on `schema_version`. **No `DELETE`, no other `UPDATE`, no DDL, no access to `control`.** ¹ | `PostgresLogStore` |
| `ingest_maintenance` | `SELECT` and `DELETE` on `commit_entry`, `table_taint` and `coordinated_table`. `INSERT` on `coordinated_table`, and `UPDATE` of its `registered_version`, `delta_table_id`, `registered_at` and `generation`. `SELECT` on `schema_version`. Nothing else. ¹ ² ³ | Adopting a table and adopting it again, registry reset (F9), entry pruning, in maintenance mode and runbooks |
| `<source>_ro` | `SELECT` on the source tables | JDBC connector |
| `ingest_reader` ⁴ | `USAGE` on schema `observability`, and `SELECT` on its views alone. Nothing in `control` or `delta_coordination` | Whoever reads lineage and observability: an operator, a dashboard. Never the application |

¹ *Updated in P2a.3 (2026-11-14) to the privileges the migration grants, which are narrower than first written. The rows said "`SELECT`, `INSERT`, `UPDATE` on `commit_entry` and `coordinated_table`" and "`DELETE` on the coordination tables". The commit path can now only add rows and mark an entry complete: it cannot rewrite an entry, change a registration or clear a taint. The decision is unchanged.*

² *Updated in P2a.11 (2026-11-16) to the privileges of migration V2. The row said "`SELECT` and `DELETE` on `commit_entry`, `table_taint` and `coordinated_table`" and nothing more. Adopting a table registers it, and adopting it again moves its version, so the operator's role may now insert a registration and update those three columns of it. It still cannot make or change an entry, taint a table, or rename one in the registry. The decision is unchanged.*

³ *Updated on 2026-11-16 to the privileges of migration V3. The row did not name `generation`. Adopting a table again gives its registration a new generation, which holds a writer to the registration it read (ADR-0004 §3.5); the value is the database's, and the role can only ask for the next one. The commit path gets nothing: it can neither change a generation nor lock a registration. The decision is unchanged.*

⁴ *Added in P11.5 (2026-12-09).* The views of lineage and observability are in a schema of their own, owned by `ingest_migrator`, which reads the tables of the other two with the privileges of their owner (discovery §13.5). The engine has no access to the entries of the commits, which the row of `ingest_control` foresaw for views of lineage (`v_table_commits`): those views are `observability.commits`, and `ingest_reader` reads them.

- **Why a separate maintenance role:** a bug on the commit path cannot erase a commit entry, because the role it runs as is not allowed to.
- **Where it lives:**
  - the compose init script creates the roles (P1);
  - the migrations hold the grants (coordination in P2a, control in P4);
  - passwords are secret references (ADR-0007).
- ADR-0004 deviation 10 ("no DDL from the data path") is now **enforced by the database**, not only by the code.
- **Tests:**
  - P2a: as `ingest_coordination`, `CREATE TABLE`, `DELETE FROM commit_entry` and any read of `control` fail with SQLState `42501` (`CoordinationSchemaSpec`, with the rest of what each role is denied).
  - P4: `ingest_control` cannot write `delta_coordination`.

*As built (P4.2, 2026-11-18):* the grants of `ingest_control` are in the migration V1 of `control`, and `ControlSchemaSpec` tests each as that role.

- It adds rows, and moves a run and a batch to their end. Its `UPDATE` is granted by column: who ran, with which configuration and under which epoch, and the plan of a batch, are written once.
- It has no `DELETE` on any table of the schema, so a defect in the engine cannot erase the audit trail. How long the trail is kept is the maintenance role's, later.
- No other runtime role has anything in `control`, and `ingest_control` has nothing in `delta_coordination`.
- `ingest_migrator` is used by the command `migrate` and by nothing else. Its password is given to the command by reference, and one that is written out on the command line is refused and not repeated.

### 4. Dependency vulnerability scanning in CI (Required)

- **Alerts.** CI submits the resolved sbt dependency graph to GitHub, which turns on Dependabot alerts. GitHub does not parse sbt builds by itself; the submission API is how sbt projects get a dependency graph.
  - The graph is resolved by the Scala Center's `sbt-github-dependency-submission` plugin (`scripts/dependency-snapshot.sh`), and submitted as **one manifest for the whole build**.
  - *Why not the `scalacenter/sbt-dependency-submission` action as is* (amended in P1.5, after the first pull request): the action submits one manifest per sbt project, all pointing at `build.sbt`. A library used by several projects (174 of 218 here) is then listed under that file with different scopes: runtime where it ships, development in the test-only project. GitHub does not keep those entries apart, and which scope it records changes between two submissions of the same graph. Dependency review reported every such library as removed and added, so the first pull request, a documentation change, failed on vulnerabilities already on `main`.
  - The merge (`scripts/merge_dependency_manifests.py`, with unit tests) keeps one entry per package: runtime if any project uses it at runtime, development otherwise. The check itself is unchanged.
  - Trade-off: the plugin version is pinned in the script, where Dependabot does not update it; it is bumped by hand.
  - *The plugin is one of the build's own* (2026-11-18): it was added to the build by the job that uses it, and so was never in the cache of CI, which the job that runs the tests saves. It was downloaded on every run, and Maven Central answered one of them 429 four times in a row. It is now in `project/plugins.sbt`, pinned there, and still bumped by hand. The graph it resolves is the same.
  - *Where CI downloads from* (2026-11-18): Maven Central, and Google's mirror of Maven Central when Central answers 429 (`.github/sbt/repositories`). The mirror is a second party that is trusted for the bytes of a library, and only for a download that Central refused: it is asked first only by a command that is being run again after a 429. Neither is verified beyond the checksum that the same repository serves, which was already so with Central alone. Outside CI nothing changes.
- **Gate.** `actions/dependency-review-action` fails a pull request that **introduces** a dependency with a known vulnerability of severity *high* or above.
- **Why gate on introduced vulnerabilities rather than all of them:**
  - The Spark and Hadoop transitive tree carries known CVEs, mostly in `provided` scope, that this project cannot fix.
  - A gate on all of them would be permanently red, and a permanently red check gets ignored.
  - Existing alerts are triaged instead. Accepted ones are documented with a reason and a review date in the [dependency triage register](../security/dependency-triage.md).
- **Prerequisite.** The repository must be on GitHub and **public**: dependency review is not available on private repositories of a personal account. The repository (`MiguelOrtegaMilla/lakehouse-ingestion-framework`) exists and becomes public when P1's CI is in place.
- **Workflow.** The gate acts on pull requests, so changes reach `main` through PRs.

| Alternative | Verdict |
|---|---|
| OWASP Dependency-Check | Needs an NVD API key and a slow database download; many false positives on Spark's tree. Rejected. |
| Snyk | External SaaS account. Rejected. |
| Trivy | Strong for container images; sbt support needs a lockfile plugin. Future, if the project builds its own images. |

### 5. Recommended hardening

| Item | Decision | Phase |
|---|---|---|
| **Pinned images** | Every `image:` in compose and every Testcontainers image is pinned by tag **and digest**. A CI check fails on an unpinned image. | P1 (E1 for MinIO and Spark) |
| **Non-root containers** | Containers run as a non-root user (`user:`) where the image supports it. Exceptions are documented. | P1, E1 |
| **Pinned GitHub Actions** *(added at closure)* | Third-party actions pinned by commit SHA. `GITHUB_TOKEN` defaults to `permissions: contents: read`; each job widens it only where needed. | P1 |
| **TLS** | Configurable per connection in the profiles. PostgreSQL uses `sslmode=verify-full` with a root certificate, applied to the JDBC connector, the control plane and the LogStore. MinIO uses `fs.s3a.connection.ssl.enabled` and a truststore. Off in the local profile, where all traffic stays on the WSL host. One integration test runs against a TLS-only PostgreSQL. | P3 (config), P4 (test), E1 (MinIO) |
| **Safe YAML loading** | circe-yaml builds a node tree and converts it to JSON: no tag-driven object construction, which is the class of the SnakeYAML CVE-2022-1471. On top of that: limits on alias expansion (billion laughs), nesting depth and document size; duplicate keys rejected; YAML 1.2 semantics preferred, so `yes`/`no`/`on`/`off` are not booleans. | P3 |
| **Threat model** | `docs/security/threat-model.md`: assets, trust boundaries, a STRIDE-lite table mapped to these controls, and what is out of scope. Written from what is actually built. | P12 |

*Safe YAML loading, as built (P3.1, 2026-11-17):* `SafeYaml` in `core`, on snakeyaml-engine alone. circe-yaml, which the row above names, is not used.
- **What was measured of circe-yaml** (`circe-yaml-v12` 0.16.1, YAML 1.2). It builds a tree of nodes and walks it by recursion:
  - it has no limit on nesting, and a hundred thousand `[` end in a `StackOverflowError`, as does a collection that contains itself through an alias (`a: &a [*a]`);
  - it turns a tag that it does not know into an object named after the tag, and it gives the plain scalar `${HOME}` such a tag: `password: ${DB_PASSWORD}` becomes `{"ENV_VARIABLE": "${DB_PASSWORD}"}`, without a word;
  - it throws on a duplicate key, out of a method that returns its other failures.
- **The JSON is built from the events of the parser**, which yields them one at a time, with no recursion, and constructs nothing. There is no tree and no loader, so there is nothing for a tag to construct and no stack for a document to exhaust. Plain scalars are read with the engine's own resolver for the JSON schema of YAML 1.2: `yes`, `no`, `True`, `~`, `007` and `${HOME}` are strings, and `<<` is no merge.
- **What is refused**, each with its line and column: a document over 256 KiB; nesting beyond 32; more than 8 aliases, of any kind; an alias with no anchor before it, or inside the collection that its anchor names; every tag; a key twice in one mapping; a key that is not a scalar; a number that JSON does not have (`.inf`); a file that does not hold exactly one document.
- **Nothing was lost by it.** Over a corpus of 69 documents the two gave the same JSON for every document that both accept. They differed in the two failures above, in `${HOME}`, in tags, which circe-yaml accepts, and in the wording of refusals.

*As built (P4.3, 2026-11-18):* TLS to PostgreSQL, for the control plane, the migrations and the LogStore.

- **The mode is always said to the driver** (`PostgresJdbc`, `LogStoreSettings`): `disable` or `verify-full` with its root. The driver's own default, `prefer`, tries TLS and goes on without it, which is neither mode of a profile.
- **A certificate that is not trusted is a permanent failure**, though the driver reports it as a connection that failed: one that another authority signed, or that is for another host, is as wrong the next time.
- **`TlsOnlyPostgresSpec`** runs the command `migrate`, the connection of the engine and the LogStore against a PostgreSQL that lets nobody in over TCP without TLS. Each reaches it with `verify-full`, and each is refused with TLS off. TLS for the JDBC connector comes with it (P6).

### 6. Enterprise / future

- Storage ACLs so that only the service identity can write `_delta_log/` (already in ADR-0004).
- A secrets manager (Vault, KMS) and mTLS.
- SAST beyond compiler linting.
- Signed artifacts.
- Image scanning (Trivy) once the project builds its own images.

## Placement in the phase plan

| Control | Level | Phases |
|---|---|---|
| SQL identifiers, no concatenated SQL | Required | P3 (grammar + malicious corpus) · P6 (connector + injection integration test) · P2a/P4 (bind parameters only) |
| Path confinement | Required | P3 (static) · P5 (runtime, symlink tests) |
| Least-privilege roles | Required | P1 (roles) · P2a (coordination grants + denial tests) · P4 (control grants + denial tests) |
| Dependency scanning | Required | P1 |
| Pinned images and actions, non-root | Recommended | P1 (E1) |
| TLS | Recommended | P3 · P4 · E1 |
| Safe YAML loading | Recommended | P3 |
| Threat model | Recommended | P12 |

No new phase: each control lands in the phase that builds the component it protects.

## Consequences

- **Every Required control has a test that fails if the control is removed.** Security is demonstrated, not declared, the same standard as the rest of the non-functional requirements.
- The strict identifier grammar rejects some legitimate source names that need quoting. This is a documented limitation.
- The dependency gate ties CI to GitHub, which ADR-0002 already does.
- Five PostgreSQL roles instead of one. Each is a few lines of setup, and the denial tests document them.

## As built (P6.9, 2026-11-21)

- **No value reaches a statement of a source.** The test above of "a text watermark or key value" has no such value to give: since [ADR-0020](0020-the-watermark-of-an-incremental-load.md) a watermark is a timestamp, and the connector pushes no filter by a key. Values that would be SQL are tested as what a row holds, read whole and by a window (`SqlInjectionSpec`).
- **What comes from outside to a statement is names**: those of the configuration, which the grammar lets through and which are always quoted (mixed case and keywords of SQL are tested), and those that a source gives its own columns, which can be anything (a quote, a backtick, the marks of a comment) and are quoted wherever the engine or Spark writes them.
- **`canary` is not what tells.** The test connects as `sales_owner`, which could drop it; but the driver sends one statement at a time, so a value written into one would fail it as a syntax error, and `' OR '1'='1` drops nothing. What tells is that the run ends well, every value is in Bronze as it is, and the server's log of every statement of the role has none of them.
- **A session of a source writes nothing** (`default_transaction_read_only` on). It is a guard against a write by mistake, and not a barrier: a session may set its transactions to write again. The barrier is §3, the role that the engine connects as.
- **Spark is given where the password of a source is, and never the password** (P6.9b). Spark 4.1's own provider of a connection logs at `DEBUG` every property of a connection, the password among them. A provider of the engine's (`SecretRefConnectionProvider`) opens the connections of a read, with the password read from its reference as it connects, and refuses a read whose options carry one (`JdbcConnectionProviderContractSpec`, `SourcePasswordSpec`). On a cluster each executor is then to have the secret (discovery §20, E1).

## As built (P12.5, 2026-12-23)

- **The threat model is written** ([`docs/security/threat-model.md`](../security/threat-model.md); §5): what is protected, who is trusted with what, and for each boundary its threats, the control that answers each, the test that fails without it, and how it ends: closed, reduced, accepted with its date, or not the engine's. It is of one machine in local mode; what a cluster changes is listed and not modelled (E1). It is reviewed with the register of dependencies, next on 2027-03-23.
- **Whoever writes files to a landing zone is not trusted**, which the register of dependencies had assumed. The facts were measured first, by tests with no code of the engine, and three controls came of them, and a fourth of the model itself (below):
  - what a run keeps on the local disks of its process, the rows of a read before any mask, is in a directory that the run makes, of its user alone, and deleted with its session; a run does not start where the environment would have Spark keep it elsewhere (D-242);
  - a file is given to what decompresses it only in a codec of a list, since a file says its own codec and one of the libraries has a flaw that such a file reaches ([ADR-0023](0023-a-file-that-cannot-be-read.md), as built in P12.5; D-243);
  - Spark encrypts what it writes to those disks, under a key of its driver's memory, unless the profile says not: its cost was measured first, at nothing told apart from what two runs alike differ by (D-244).
- **The register of dependencies was reviewed whole** (§4), with its exposure model written again: 92 advisories on the graph by the public database, each group against a file that somebody else wrote.
- **What a deployment is to keep closed**, which nothing of the engine checks, is a section of [the guide](../operations/running-a-source.md#what-a-deployment-is-to-keep-closed).
- **What the model found, and what was built for it** (decided 2026-12-23): the driver of Spark listens on two ports of the machine, in local mode as well, with no authentication unless Spark is told to ask for it, and by itself on the address of the machine on its network; its UI, on every address. The engine gives a session of a local master the loopback as the host of its driver, and every session no UI, unless the profile says otherwise (D-245; `SparkListeningContractSpec`, `ListeningOfARunSpec`).
