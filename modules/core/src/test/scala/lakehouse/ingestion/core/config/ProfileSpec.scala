package lakehouse.ingestion.core.config

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.Profile._
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The profile: its fields, its defaults, the rules about more than one field (ADR-0011 §2), and
 * that everything wrong in a file is said at once (ADR-0007).
 */
final class ProfileSpec extends AnyFunSuite with Matchers with EitherValues {

  private val File = "conf/app/test.yaml"

  /** The directory of the repository: the tests run from it, or from somewhere inside it. */
  private val repository: Path =
    Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(dir => Files.isDirectory(dir.resolve("conf/app")))
      .getOrElse(fail("conf/app was not found above the working directory"))

  private val Valid =
    """lake:
      |  uri: "file:///data/lake"
      |  deployment: single-machine
      |landing:
      |  root: "file:///data/landing"
      |databases:
      |  control:
      |    url: "jdbc:postgresql://localhost:5432/ingestion_control"
      |    user: ingest_control
      |    password: { secretRef: "env:INGEST_CONTROL_PASSWORD" }
      |    tls: { mode: disable }
      |  coordination:
      |    url: "jdbc:postgresql://localhost:5432/ingestion_control"
      |    user: ingest_coordination
      |    password: { secretRef: "file:/run/secrets/ingest_coordination_password" }
      |    tls: { mode: disable }
      |spark:
      |  master: "local[2]"
      |""".stripMargin

  /** The valid profile with one line of it written another way. */
  private def changed(line: String, to: String): String = {
    Valid should include(line)
    Valid.replace(line, to)
  }

  private def errorsOf(text: String): Seq[String] =
    Profile.load(File, text).left.value.toChain.toVector.map(_.message)

  private def warningsOf(text: String): Seq[String] =
    Profile.load(File, text).value.warnings.map(_.message)

  test("the example of a local profile is valid, with nothing to warn of") {
    val file = repository.resolve("conf/app/local.example.yaml")
    val loaded =
      Profile.load("conf/app/local.example.yaml", new String(Files.readAllBytes(file), UTF_8))

    loaded.left.map(_.toChain.toVector.map(_.message)) shouldBe a[Right[_, _]]
    val profile = loaded.value.value
    loaded.value.warnings shouldBe empty
    profile.lake.uri.value shouldBe "file:///home/CHANGE_ME/lakehouse-data/lake"
    profile.lake.deployment shouldBe Deployment.SingleMachine
    profile.databases.control.user.value shouldBe "ingest_control"
    profile.databases.coordination.password shouldBe SecretRef.Env("INGEST_COORDINATION_PASSWORD")
    profile.databases.coordination.timeouts shouldBe Timeouts(5.seconds, 10.seconds)
    profile.retries shouldBe Retries(2.minutes, 1.second, 30.seconds)
    profile.spark.master shouldBe Master.Local("local[2]")
    // Settings are passed on as text, whatever YAML read them as.
    profile.spark.settings.toMap shouldBe
      Map("spark.sql.shuffle.partitions" -> "4", "spark.ui.enabled" -> "false")
    // Where the key of hmac is, which the example source masks a column with.
    profile.masks shouldBe Profile.Masks(Some(SecretRef.Env("INGEST_HMAC_KEY")))
  }

  test("what a profile leaves out has the defaults, which are the LogStore's own") {
    val profile = Profile.load(File, Valid).value.value

    profile.lake.sharedFilesystem shouldBe false
    profile.databases.control.timeouts shouldBe Timeouts(
      connect = 5.seconds,
      statement = 10.seconds
    )
    profile.retries shouldBe Retries(
      budget = 2.minutes,
      firstBackoff = 1.second,
      maxBackoff = 30.seconds
    )
    profile.spark.settings shouldBe empty
    profile.databases.control.tls shouldBe Tls.Disabled
    // ADR-0006: two minutes, renewed every forty seconds.
    profile.leases shouldBe Profile.Leases(ttl = 2.minutes)
  }

  test("everything wrong in a file is said at once, each with its field") {
    val text =
      """lake:
        |  uri: "s3://lake/"
        |  deployement: cluster
        |landing:
        |  root: "/data/landing"
        |databases:
        |  control:
        |    url: "jdbc:postgresql://localhost:5432/control?sslmode=disable"
        |    user: "ingest control"
        |    password: hunter2
        |    tls: { mode: require }
        |  coordination:
        |    url: "jdbc:postgresql://localhost:5432/control"
        |    user: ingest_coordination
        |    password: { secretRef: "hunter2" }
        |    tls: { mode: verify-full }
        |    timeouts: { connect: 5, statement: 2h }
        |retries: { budget: 0s }
        |spark:
        |  master: yarn
        |  settings:
        |    spark.hadoop.fs.s3a.secret.key: abc
        |    shuffle.partitions: 4
        |pool: 4
        |""".stripMargin

    errorsOf(text) shouldBe Seq(
      s"$File: lake.uri must be written with s3a://: another scheme for the same bucket would be another key for the same table",
      s"$File: lake.deployment is missing",
      s"$File: lake.deployement is not a field that is known here: did you mean 'deployment'?",
      s"$File: landing.root must be file:///absolute/path or s3a://bucket/prefix",
      s"$File: databases.control.url has parameters: a URL is jdbc:postgresql://host:port/database and nothing more. TLS and timeouts are fields of their own, and a password is a reference",
      s"$File: databases.control.user has U+0020 SPACE at position 7: a name is letters of ASCII, digits and underscores",
      s"""$File: databases.control.password must be a reference to a secret, as { secretRef: "env:NAME" } or { secretRef: "file:/run/secrets/name" }, and never the secret itself""",
      s"$File: databases.control.tls.mode must be one of disable, verify-full",
      s"$File: databases.coordination.password.secretRef is not a reference: write env:NAME or file:/absolute/path, never the secret",
      s"$File: databases.coordination.tls.root_certificate is missing: verify-full needs the certificate of the authority that signed the server's",
      s"$File: databases.coordination.timeouts.connect has no unit: write it as 500ms, 30s, 10m, 2h or 7d",
      s"$File: databases.coordination.timeouts.statement is 2h, and the longest it may be is 1h",
      s"$File: retries.budget is 0s, and the shortest it may be is 1s",
      s"$File: spark.master must be local, local[N], local[*] or spark://host:port",
      s"$File: spark.settings.spark.hadoop.fs.s3a.secret.key is a credential, and no credential is written in a profile: object storage takes its own from the environment or from a Hadoop credential provider (ADR-0011)",
      s"$File: spark.settings.shuffle.partitions is not a Spark setting: its key must start with spark.",
      s"$File: pool is not a field that is known here"
    )
    // A password that was written where a reference belongs is in no error.
    errorsOf(text).foreach(_ should not include "hunter2")
  }

  test("a file that is not YAML, or not a mapping, is one error of the file") {
    errorsOf("lake: [unclosed") should have size 1
    errorsOf("lake: [unclosed").head should startWith(s"$File: while parsing a flow sequence")
    errorsOf("- a\n- b\n") shouldBe Seq(s"$File: must be a mapping of fields, and is a list")
    errorsOf("") shouldBe Seq(s"$File: the file has no document")
    errorsOf("lake: 1\nlake: 2\n") shouldBe
      Seq(s"$File: the key 'lake' appears twice in one mapping (line 2, column 1)")
  }

  test("a lake on a local disk is for one machine, unless every machine mounts it") {
    val cluster = changed("deployment: single-machine", "deployment: cluster")
    errorsOf(cluster) shouldBe Seq(
      s"$File: lake.uri is on a local disk, and lake.deployment is cluster: processes on other " +
        "machines would each write to a disk of their own. Use shared storage, or set " +
        "lake.shared_filesystem to true if every machine mounts this path"
    )

    val mounted =
      cluster.replace("deployment: cluster", "deployment: cluster\n  shared_filesystem: true")
    warningsOf(mounted) shouldBe Seq(
      s"$File: lake.shared_filesystem is true: the lake is a path that every machine mounts. " +
        "Renames and listings on such storage are not those of a local disk, and need a " +
        "verification of their own"
    )

    val pointless =
      changed("deployment: single-machine", "deployment: single-machine\n  shared_filesystem: true")
    errorsOf(pointless) shouldBe Seq(
      s"$File: lake.shared_filesystem is true, and it only says something of a file:// lake in a cluster deployment"
    )
  }

  test("a lake under /tmp is warned of: the registry would outlive it") {
    warningsOf(Valid.replace("file:///data/lake", "file:///tmp/lakehouse/lake")) shouldBe Seq(
      s"$File: lake.uri is under /tmp, which is emptied when the machine restarts. The " +
        "coordination database would still have the commits of the lake's tables, and the " +
        "LogStore would find them missing and refuse to write"
    )
    // Only the lake: a landing zone that is emptied loses files that were yet to be read.
    warningsOf(Valid.replace("file:///data/landing", "file:///tmp/landing")) shouldBe empty
    warningsOf(Valid.replace("file:///data/lake", "file:///data/tmp/lake")) shouldBe empty
  }

  test("a cluster of Spark with a single-machine lake on a local disk is refused") {
    errorsOf(changed("master: \"local[2]\"", "master: \"spark://master:7077\"")) shouldBe Seq(
      s"$File: spark.master is a cluster, and lake.deployment is single-machine with a lake on " +
        "a local disk: every worker would write data files to its own disk"
    )
    // A local master in a cluster deployment is how tests run: allowed.
    val objectStorage = Valid
      .replace("file:///data/lake", "s3a://lake/")
      .replace("deployment: single-machine", "deployment: cluster")
    Profile.load(File, objectStorage).isRight shouldBe true
    Profile
      .load(File, objectStorage.replace("local[2]", "spark://master:7077"))
      .isRight shouldBe true
  }

  test("the landing zone and the lake are apart") {
    val apart =
      s"$File: landing.root is the lake, or inside it, or around it: the two must be apart"

    errorsOf(changed("root: \"file:///data/landing\"", "root: \"file:///data/lake\"")) shouldBe Seq(
      apart
    )
    errorsOf(
      changed("root: \"file:///data/landing\"", "root: \"file:///data/lake/landing\"")
    ) shouldBe Seq(apart)
    errorsOf(changed("root: \"file:///data/landing\"", "root: \"file:///data\"")) shouldBe Seq(
      apart
    )
    Profile
      .load(File, changed("root: \"file:///data/landing\"", "root: \"file:///data/lake2\""))
      .isRight shouldBe true
  }

  test("the two databases have a role each") {
    errorsOf(changed("user: ingest_coordination", "user: ingest_control")) shouldBe Seq(
      s"$File: databases.coordination.user is the role of databases.control as well: each has " +
        "the privileges of its own work and no more"
    )
  }

  test("the retry budget must be longer than the LogStore itself waits for its database") {
    // Three attempts of five seconds: a batch without the database fails after that (P2b.5).
    errorsOf(Valid + "retries: { budget: 15s, max_backoff: 10s }\n") shouldBe Seq(
      s"$File: retries.budget is 15s, and must be longer than 15s: the LogStore itself waits " +
        "that long for the coordination database before a commit fails " +
        "(databases.coordination.timeouts.connect, 5s, 3 times), and a shorter budget gives up " +
        "on outages that would have passed"
    )
    Profile.load(File, Valid + "retries: { budget: 16s, max_backoff: 10s }\n").isRight shouldBe true

    // It follows the timeout of the profile, not a number of its own.
    val patient = changed(
      "password: { secretRef: \"file:/run/secrets/ingest_coordination_password\" }",
      "password: { secretRef: \"file:/run/secrets/ingest_coordination_password\" }\n    timeouts: { connect: 1m }"
    )
    errorsOf(patient).head should include("retries.budget is 2m, and must be longer than 3m")
    Profile.load(File, patient + "retries: { budget: 5m }\n").isRight shouldBe true
  }

  test("a lease outlasts a renewal that takes as long as it may") {
    // Renewed every third of it; a renewal waits 5s for a connection and 10s for its answer.
    Profile.load(File, Valid + "leases: { ttl: 45s }\n").value.value.leases.ttl shouldBe 45.seconds
    errorsOf(Valid + "leases: { ttl: 44s }\n") shouldBe Seq(
      s"$File: leases.ttl is 44s, and must be at least 45s: a lease is renewed every third of " +
        "it, and a renewal can take 15s (databases.control.timeouts: connect, 5s, and statement, " +
        "10s). A shorter lease would be lost to a renewal that was still waiting for its answer"
    )

    // It follows the timeouts of the control plane, and of no other database.
    val quick = changed(
      "password: { secretRef: \"env:INGEST_CONTROL_PASSWORD\" }",
      "password: { secretRef: \"env:INGEST_CONTROL_PASSWORD\" }\n    timeouts: { connect: 1s, statement: 3s }"
    )
    Profile.load(File, quick + "leases: { ttl: 12s }\n").isRight shouldBe true
    errorsOf(quick + "leases: { ttl: 11s }\n").head should include(
      "leases.ttl is 11s, and must be at least 12s"
    )

    val patient = changed(
      "password: { secretRef: \"env:INGEST_CONTROL_PASSWORD\" }",
      "password: { secretRef: \"env:INGEST_CONTROL_PASSWORD\" }\n    timeouts: { statement: 1m }"
    )
    // The default is refused as well, when the timeouts are made longer than it can bear.
    errorsOf(patient).head should include("leases.ttl is 2m, and must be at least 195s")
    Profile.load(File, patient + "leases: { ttl: 5m }\n").isRight shouldBe true
  }

  test("a lease is ten seconds to a day, and nothing else is said of leases") {
    errorsOf(Valid + "leases: { ttl: 9s }\n") shouldBe
      Seq(s"$File: leases.ttl is 9s, and the shortest it may be is 10s")
    errorsOf(Valid + "leases: { ttl: 2d }\n") shouldBe
      Seq(s"$File: leases.ttl is 2d, and the longest it may be is 1d")
    errorsOf(Valid + "leases: { ttl: 120 }\n").head should startWith(s"$File: leases.ttl ")
    errorsOf(Valid + "leases: { ttl: 2m, heartbeat: 40s }\n") shouldBe
      Seq(s"$File: leases.heartbeat is not a field that is known here")
    // A section with nothing in it has the default.
    Profile.load(File, Valid + "leases: {}\n").value.value.leases shouldBe Profile.Leases.Default
  }

  test("the backoffs fit in each other and in the budget") {
    errorsOf(Valid + "retries: { first_backoff: 1m }\n") shouldBe
      Seq(s"$File: retries.first_backoff is 1m, longer than retries.max_backoff, 30s")
    errorsOf(Valid + "retries: { budget: 20s }\n") shouldBe
      Seq(s"$File: retries.max_backoff is 30s, longer than retries.budget, 20s")
  }

  test("TLS is off or verify-full, and off to another machine is warned of") {
    val verified = changed(
      "user: ingest_control\n    password: { secretRef: \"env:INGEST_CONTROL_PASSWORD\" }\n    tls: { mode: disable }",
      "user: ingest_control\n    password: { secretRef: \"env:INGEST_CONTROL_PASSWORD\" }\n    tls: { mode: verify-full, root_certificate: /etc/ssl/certs/lake-ca.pem }"
    )
    Profile.load(File, verified).value.value.databases.control.tls shouldBe
      Tls.VerifyFull("/etc/ssl/certs/lake-ca.pem")

    errorsOf(verified.replace("mode: verify-full", "mode: disable")) shouldBe Seq(
      s"$File: databases.control.tls.root_certificate is set, and mode is disable: nothing would be verified with it"
    )
    errorsOf(verified.replace("/etc/ssl/certs/lake-ca.pem", "certs/lake-ca.pem")) shouldBe
      Seq(s"$File: databases.control.tls.root_certificate must be an absolute path")

    val remote = Valid.replace(
      "localhost:5432/ingestion_control\"\n    user: ingest_coordination",
      "db.internal:5432/ingestion_control\"\n    user: ingest_coordination"
    )
    warningsOf(remote) shouldBe Seq(
      s"$File: databases.coordination.tls.mode is disable, and the database is on another " +
        "machine: its traffic, the password included, is not encrypted"
    )
  }

  test("a profile sets no LogStore, no master and no credential through the settings of Spark") {
    def settings(key: String): Seq[String] = errorsOf(Valid + s"  settings:\n    $key: x\n")

    settings("spark.delta.logStore.file.impl") shouldBe Seq(
      s"$File: spark.settings.spark.delta.logStore.file.impl is set by the engine: which " +
        "LogStore commits to a table is not a setting of a profile (ADR-0004)"
    )
    settings("spark.master") shouldBe
      Seq(s"$File: spark.settings.spark.master is set by the field master of this profile")
    Seq(
      "spark.hadoop.fs.s3a.access.key",
      "spark.hadoop.fs.s3a.secret.key",
      "spark.hadoop.fs.s3a.session.token",
      "spark.ssl.keyStorePassword",
      "spark.authenticate.secret"
    ).foreach(key => withClue(key)(settings(key).head should include("is a credential")))
    // The provider of credentials is a class to load them with, not one of them.
    Profile
      .load(
        File,
        Valid + "  settings:\n    spark.hadoop.fs.s3a.aws.credentials.provider: x.Provider\n"
      )
      .isRight shouldBe true
  }

  test("a profile sets none of the Spark settings that a MERGE of Silver sets for itself") {
    def settings(key: String): Seq[String] = errorsOf(Valid + s"  settings:\n    $key: x\n")

    // The transaction of its batch, internal to Delta.
    Seq(
      "spark.databricks.delta.write.txnAppId",
      "spark.databricks.delta.write.txnVersion",
      "spark.databricks.delta.write.TxnAppId"
    ).foreach { key =>
      withClue(key)(
        settings(key) shouldBe Seq(
          s"$File: spark.settings.$key is set by the engine, for the time of each MERGE of " +
            "Silver alone, which has no option for the transaction of its batch: a session that " +
            "has it already has every MERGE refused"
        )
      )
    }
    // And what its commits say of themselves, which Delta makes public, to label commits with.
    settings("spark.databricks.delta.commitInfo.userMetadata") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.commitInfo.userMetadata is set by the " +
        "engine, for the time of each MERGE of Silver alone, which has no option for what its " +
        "commit says of itself, the run and the batch that made it: a session that has it " +
        "already has every MERGE refused"
    )
  }

  test("a profile sets none of the Spark settings that the engine sets, whatever their case") {
    def settings(key: String): Seq[String] = errorsOf(Valid + s"  settings:\n    $key: x\n")

    Seq(
      "spark.sql.extensions",
      "spark.sql.catalog.spark_catalog",
      "spark.SQL.Extensions"
    ).foreach { key =>
      withClue(key)(
        settings(key) shouldBe Seq(
          s"$File: spark.settings.$key is set by the engine: every session of a run has the " +
            "extension and the catalog of Delta"
        )
      )
    }
    settings("spark.app.name") shouldBe Seq(
      s"$File: spark.settings.spark.app.name is set by the engine: a session is named after " +
        "the source that it runs"
    )
    settings("spark.databricks.delta.history.metricsEnabled") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.history.metricsEnabled is set by the " +
        "engine: the rows that a run wrote are read from the commits of its batch, which " +
        "Delta counts them in only while this is on"
    )
    settings("spark.databricks.delta.allFilesInCrc.enabled") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.allFilesInCrc.enabled is set by the " +
        "engine: Delta logs the checksum of a table with each snapshot of it, and with this " +
        "on the checksum has the files of the table, each with values of its rows"
    )
    settings("spark.rdd.compress") shouldBe Seq(
      s"$File: spark.settings.spark.rdd.compress is set by the engine: what a batch keeps of " +
        "the rows of a read, apart from their source, is kept on the local disk of Spark, and " +
        "compressed in every session of a run"
    )
    settings("spark.databricks.delta.vacuum.lite.enabled") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.vacuum.lite.enabled is set by the " +
        "engine: a vacuum deletes the files that no commit of its table names too, those of a " +
        "write that died before its commit, and one that reads what to delete from the log " +
        "alone leaves them for good (ADR-0034)"
    )
    settings("spark.databricks.delta.vacuum.relativize.ignoreError") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.vacuum.relativize.ignoreError " +
        "is set by the engine: a vacuum deletes no file that the log of its table names, " +
        "and with this on a file that the log names by a path of another file system, which " +
        "the VACUUM cannot place under its table, is taken for one that the table has not, " +
        "where the VACUUM otherwise fails"
    )
    settings("spark.databricks.delta.vacuum.logging.enabled") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.vacuum.logging.enabled is set by the " +
        "engine: a VACUUM says in the log of its table what it is about to delete before it " +
        "deletes it, which is what keeps a run that lost its lease from deleting the files of " +
        "the run after it (ADR-0019)"
    )
    // Off in every session of the engine, as by default; and under another case, as every key.
    Seq("spark.sql.caseSensitive", "spark.sql.CaseSensitive").foreach { key =>
      withClue(key)(
        settings(key) shouldBe Seq(
          s"$File: spark.settings.$key is set by the engine: every session of a run tells " +
            "names apart case aside, as Delta tells the columns of a table apart and as the " +
            "policy of a schema matches them (ADR-0025)"
        )
      )
    }
    // Off in every session of the engine, as by default.
    settings("spark.databricks.delta.postCommitHook.throwOnError") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.postCommitHook.throwOnError is set by the " +
        "engine: a hook that Delta runs after the commit of a write, a checkpoint or a " +
        "compaction among them, fails no write whose commit is written, as its batch is in its " +
        "table"
    )
    // Off in every session of the engine, whatever a table says of it.
    settings("spark.databricks.delta.autoCompact.enabled") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.autoCompact.enabled is set by the engine: " +
        "no run compacts a table after it writes to it, whatever the table says, as Delta " +
        "would compact it at almost every run, in the time of its batch. The command compact " +
        "puts the files of a table together (ADR-0031)"
    )
    // Said by no session of the engine: a compaction is one commit (P11.10 c).
    settings("spark.databricks.delta.optimize.batchSize") shouldBe Seq(
      s"$File: spark.settings.spark.databricks.delta.optimize.batchSize is not a profile's to " +
        "set: with it Delta commits a compaction as it goes, in several commits, and a " +
        "compaction of the engine is one commit, which its run names, counts and holds to the " +
        "epochs of its leases (ADR-0033)"
    )
    // On in every session of the engine, as by default; and under another case, as every key.
    Seq(
      "spark.databricks.delta.retentionDurationCheck.enabled",
      "spark.databricks.delta.RetentionDurationCheck.enabled"
    ).foreach { key =>
      withClue(key)(
        settings(key) shouldBe Seq(
          s"$File: spark.settings.$key is set by the engine: a VACUUM that keeps the files of " +
            "a table for less than the table says deletes those of a write that has not " +
            "committed, and those of a version that a batch of Silver reads (ADR-0031)"
        )
      )
    }
    settings("spark.sql.session.timeZone") shouldBe Seq(
      s"$File: spark.settings.spark.sql.session.timeZone is set by the engine: every session " +
        "of a run is in UTC, as its JVM is, so that a time means the same to the engine, to " +
        "Spark and to a source"
    )
    // How a text is read as a date or a moment, which a value of Silver is typed by: as Spark
    // has both by default, in every session of the engine.
    Seq("spark.sql.legacy.timeParserPolicy", "spark.sql.legacy.TimeParserPolicy").foreach { key =>
      withClue(key)(
        settings(key) shouldBe Seq(
          s"$File: spark.settings.$key is set by the engine: every session of a run reads a " +
            "text as a date or a moment as Spark 3 and later do (CORRECTED), which is how the " +
            "formats that a source declares for Silver are read (ADR-0028)"
        )
      )
    }
    settings("spark.sql.timestampType") shouldBe Seq(
      s"$File: spark.settings.spark.sql.timestampType is set by the engine: in every session " +
        "of a run a timestamp is a moment (TIMESTAMP_LTZ), which is what a timestamp of Silver " +
        "is (ADR-0028)"
    )
    settings("spark.delta.logstore.class") shouldBe Seq(
      s"$File: spark.settings.spark.delta.logstore.class is set by the engine: which " +
        "LogStore commits to a table is not a setting of a profile (ADR-0004)"
    )
    // Before it is taken for a credential: it is a reference, and the engine's to write.
    Seq(
      "spark.hadoop.lakehouse.logstore.jdbc.url",
      "spark.hadoop.lakehouse.logstore.jdbc.passwordRef",
      "spark.hadoop.lakehouse.logstore.timeout.claimIdleMs",
      "spark.hadoop.lakehouse.logstore.fault.afterInsert.delayMs"
    ).foreach { key =>
      withClue(key)(
        settings(key) shouldBe Seq(
          s"$File: spark.settings.$key is set by the engine, from databases.coordination and " +
            "logstore: how the LogStore reaches its database, and how long a claim may wait, " +
            "are said there, and its fault hooks are for tests alone (ADR-0004)"
        )
      )
    }
    settings("spark.Master") shouldBe
      Seq(s"$File: spark.settings.spark.Master is set by the field master of this profile")
  }

  test("a profile sets none of the Spark settings that would have a read pass over what it reads") {
    def settings(key: String): Seq[String] = errorsOf(Valid + s"  settings:\n    $key: x\n")

    // Each is off in every session of the engine, as Spark and Delta have it by default.
    val passedOver = Seq(
      "spark.sql.files.ignoreMissingFiles" ->
        "with this on, a file that is gone from its disk is passed over, and its rows with it",
      "spark.sql.files.ignoreCorruptFiles" ->
        "with this on, a file that cannot be read is passed over, or read up to where it breaks",
      "spark.files.ignoreMissingFiles" ->
        "with this on, a read of Spark's core passes over a file that is gone",
      "spark.files.ignoreCorruptFiles" ->
        "with this on, a read of Spark's core passes over a file that cannot be read",
      "spark.sql.files.ignoreInvalidPartitionPaths" ->
        "with this on, a directory that is not named as a partition is passed over, and its files with it",
      "spark.databricks.delta.stalenessLimit" ->
        "with this, a table is read as the session last saw it, without what was committed since",
      "spark.databricks.delta.changeDataFeed.timestampOutOfRange.enabled" ->
        "with this on, the changes of a table that are asked for past its last version are no rows, and no error",
      "spark.databricks.delta.changeDataFeed.unsafeBatchReadOnIncompatibleSchemaChanges.enabled" ->
        "with this on, the changes of a table are read across a change of its columns that Delta refuses, and rows may be lost",
      "spark.sql.parquet.fieldId.read.ignoreMissing" ->
        "with this on, a column that a file of Parquet has no field id for is read as nulls",
      "spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing" ->
        "with this on, a struct is read as null where a file has none of its fields that are read, though it has a value"
    )
    passedOver.foreach { case (key, how) =>
      withClue(key)(
        settings(key) shouldBe Seq(
          s"$File: spark.settings.$key is set by the engine: no read of a run passes over " +
            s"what it cannot read without a word, and $how"
        )
      )
    }
    // Under another case, as every key.
    settings("spark.sql.files.IgnoreMissingFiles") should have size 1
    Profile.EngineSpark.NothingPassedOver.map(_.key) shouldBe passedOver.map(_._1)
  }

  test("a profile does not give new tables a retention of their transactions") {
    Seq(
      "spark.databricks.delta.properties.defaults.setTransactionRetentionDuration",
      "spark.databricks.delta.properties.defaults.settransactionretentionduration"
    ).foreach { key =>
      withClue(key)(
        errorsOf(Valid + s"  settings:\n    $key: \"interval 30 days\"\n") shouldBe Seq(
          s"$File: spark.settings.$key would give every table that Delta makes the property " +
            "delta.setTransactionRetentionDuration. Delta would then forget the batches " +
            "written to a table before that time, and a replay would write such a batch " +
            "again: no table of the engine may have it"
        )
      )
    }
    // Other defaults of the properties of a table are a profile's to give.
    Profile
      .load(
        File,
        Valid + "  settings:\n    spark.databricks.delta.properties.defaults.logRetentionDuration: \"interval 60 days\"\n"
      )
      .isRight shouldBe true
  }

  test("the key of hmac is where a secret is, and a profile that says nothing has none") {
    def masked(masks: String): String = Valid + s"masks: $masks\n"

    Profile.load(File, Valid).value.value.masks shouldBe Profile.Masks(hmacKey = None)
    Profile.load(File, masked("{}")).value.value.masks shouldBe Profile.Masks(hmacKey = None)
    Profile
      .load(File, masked("""{ hmac_key: { secretRef: "env:INGEST_HMAC_KEY" } }"""))
      .value
      .value
      .masks shouldBe Profile.Masks(Some(SecretRef.Env("INGEST_HMAC_KEY")))
    Profile
      .load(File, masked("""{ hmac_key: { secretRef: "file:/run/secrets/hmac_key" } }"""))
      .value
      .value
      .masks shouldBe Profile.Masks(Some(SecretRef.File("/run/secrets/hmac_key")))

    // The key itself, written where the reference goes, is refused, and nothing repeats it.
    val written = errorsOf(masked("{ hmac_key: 5ad1c0ffee5ad1c0ffee5ad1c0ffee00 }"))
    written shouldBe Seq(
      s"$File: masks.hmac_key must be a reference to a secret, as { secretRef: \"env:NAME\" } " +
        "or { secretRef: \"file:/run/secrets/name\" }, and never the secret itself"
    )
    written.foreach(_ should not include "5ad1c0ffee")
    errorsOf(masked("""{ hmac: { secretRef: "env:K" } }""")).head should
      startWith(s"$File: masks.hmac is not a field that is known here")
  }

  test("from how many rows a batch of Silver stages them is a number, a million unless said") {
    def staged(silver: String): String = Valid + s"silver: $silver\n"
    def fromRows(text: String): Long =
      Profile.load(File, text).value.value.silver.stagingFromRows

    fromRows(Valid) shouldBe 1000000L
    fromRows(staged("{}")) shouldBe 1000000L
    fromRows(staged("{ staging: {} }")) shouldBe 1000000L
    // Every batch stages its rows.
    fromRows(staged("{ staging: { from_rows: 0 } }")) shouldBe 0L
    fromRows(staged("{ staging: { from_rows: 250000 } }")) shouldBe 250000L

    Seq("-1", "1.5", "many", "3000000000").foreach { value =>
      withClue(s"$value: ") {
        errorsOf(staged(s"{ staging: { from_rows: $value } }")).head should
          startWith(s"$File: silver.staging.from_rows ")
      }
    }
    errorsOf(staged("{ staging: { rows: 5 } }")).head should
      startWith(s"$File: silver.staging.rows is not a field that is known here")
  }

  test(
    "how a compaction waits for its writers is three settings, each with what it is unless said"
  ) {
    def compacting(compaction: String): String = Valid + s"compaction: $compaction\n"
    def of(text: String): Profile.Compaction = Profile.load(File, text).value.value.compaction

    // ADR-0031 §2: three attempts with no lease, measured on one machine. ADR-0033 §2: five
    // minutes of wait and fifteen under the leases, which are judgments.
    val default =
      Profile.Compaction(attemptsWithoutLease = 3, leaseWait = 5.minutes, leaseHold = 15.minutes)
    Profile.Compaction.Default shouldBe default
    of(Valid) shouldBe default
    of(compacting("{}")) shouldBe default
    of(compacting("{ lease_hold: 1h }")) shouldBe default.copy(leaseHold = 1.hour)
    of(compacting("{ lease_wait: 30s }")) shouldBe default.copy(leaseWait = 30.seconds)
    // With no attempt of its own, a compaction takes the leases of its writers for its first.
    of(compacting("{ attempts_without_lease: 0 }")) shouldBe default.copy(attemptsWithoutLease = 0)
    of(compacting("{ attempts_without_lease: 10, lease_wait: 1m, lease_hold: 2h }")) shouldBe
      Profile.Compaction(10, 1.minute, 2.hours)

    Seq("-1", "1.5", "many", "101").foreach { value =>
      withClue(s"$value attempts: ") {
        errorsOf(compacting(s"{ attempts_without_lease: $value }")).head should startWith(
          s"$File: compaction.attempts_without_lease must be a whole number from 0 to 100"
        )
      }
    }
    Seq("lease_wait", "lease_hold").foreach { field =>
      withClue(s"$field: ") {
        errorsOf(compacting(s"{ $field: 500ms }")).head shouldBe
          s"$File: compaction.$field is 500ms, and the shortest it may be is 1s"
        errorsOf(compacting(s"{ $field: 2d }")).head shouldBe
          s"$File: compaction.$field is 2d, and the longest it may be is 1d"
        errorsOf(compacting(s"{ $field: 300 }")).head shouldBe
          s"$File: compaction.$field has no unit: write it as 500ms, 30s, 10m, 2h or 7d"
      }
    }
    errorsOf(compacting("{ attempts: 5 }")).head should
      startWith(s"$File: compaction.attempts is not a field that is known here")
  }

  test("the margin of the guard of a vacuum is five minutes unless said") {
    def vacuum(section: String): String = Valid + s"vacuum: $section\n"
    def of(text: String): Profile.Vacuum = Profile.load(File, text).value.value.vacuum

    // A judgment, and no measurement: what the clocks of a deployment are taken to differ by.
    Profile.Vacuum.Default shouldBe Profile.Vacuum(guardMargin = 5.minutes)
    of(Valid) shouldBe Profile.Vacuum.Default
    of(vacuum("{}")) shouldBe Profile.Vacuum.Default
    of(vacuum("{ guard_margin: 30s }")) shouldBe Profile.Vacuum(30.seconds)
    of(vacuum("{ guard_margin: 1s }")) shouldBe Profile.Vacuum(1.second)
    of(vacuum("{ guard_margin: 1d }")) shouldBe Profile.Vacuum(1.day)

    errorsOf(vacuum("{ guard_margin: 500ms }")).head shouldBe
      s"$File: vacuum.guard_margin is 500ms, and the shortest it may be is 1s"
    errorsOf(vacuum("{ guard_margin: 2d }")).head shouldBe
      s"$File: vacuum.guard_margin is 2d, and the longest it may be is 1d"
    errorsOf(vacuum("{ guard_margin: 300 }")).head shouldBe
      s"$File: vacuum.guard_margin has no unit: write it as 500ms, 30s, 10m, 2h or 7d"
    errorsOf(vacuum("{ retention: 30s }")).head should
      startWith(s"$File: vacuum.retention is not a field that is known here")
  }

  test("how long a claim of the LogStore may wait for its process is five minutes unless said") {
    def logStore(section: String): String = Valid + s"logstore: $section\n"
    def of(text: String): Profile.LogStore = Profile.load(File, text).value.value.logStore

    // Provisional, a judgment that E2 is to set where the database is reached over a network.
    Profile.LogStore.Default shouldBe Profile.LogStore(claimIdle = 5.minutes)
    of(Valid) shouldBe Profile.LogStore.Default
    of(logStore("{}")) shouldBe Profile.LogStore.Default
    of(logStore("{ claim_idle: 30s }")) shouldBe Profile.LogStore(30.seconds)
    of(logStore("{ claim_idle: 1s }")) shouldBe Profile.LogStore(1.second)
    of(logStore("{ claim_idle: 1d }")) shouldBe Profile.LogStore(1.day)

    errorsOf(logStore("{ claim_idle: 500ms }")).head shouldBe
      s"$File: logstore.claim_idle is 500ms, and the shortest it may be is 1s"
    errorsOf(logStore("{ claim_idle: 2d }")).head shouldBe
      s"$File: logstore.claim_idle is 2d, and the longest it may be is 1d"
    errorsOf(logStore("{ claim_idle: 300 }")).head shouldBe
      s"$File: logstore.claim_idle has no unit: write it as 500ms, 30s, 10m, 2h or 7d"
    errorsOf(logStore("{ idle: 30s }")).head should
      startWith(s"$File: logstore.idle is not a field that is known here")
  }

  test("a profile whose databases cannot be reached is validated all the same, and at once") {
    // Nothing is connected to and no name is looked up: `.invalid` never resolves (RFC 6761).
    val unreachable = Valid.replace("localhost:5432", "db.unreachable.invalid:5432")
    Profile.load(File, unreachable).isRight shouldBe true

    val started = System.nanoTime()
    (1 to 20).foreach(_ => Profile.load(File, unreachable).isRight shouldBe true)
    val each = (System.nanoTime() - started).nanos / 20

    each should be < 100.millis
  }
}
