package lakehouse.ingestion.core.config

import scala.collection.immutable.SortedMap
import scala.concurrent.duration._

import cats.data.{Chain, NonEmptyChain}
import cats.syntax.all._
import io.circe.Json
import lakehouse.ingestion.core.config.Read.{Node, Obj, Problem, Result}

/**
 * Where an application runs: its lake, its landing zone, its databases, how long it waits and
 * how long it goes on trying (`conf/app/<profile>.yaml`; ADR-0007, ADR-0011). The sources say
 * what is ingested, and are the same in every profile; the profile says where and on what.
 *
 * A profile is validated from its text alone. No connection is opened and no name is looked up:
 * a database that is down costs seconds for each attempt (5 s by default, P2b.5), and whether a
 * database answers is not a property of a file.
 */
final case class Profile(
    lake: Profile.Lake,
    landing: Profile.Landing,
    databases: Profile.Databases,
    retries: Profile.Retries,
    leases: Profile.Leases,
    spark: Profile.Spark,
    masks: Profile.Masks,
    silver: Profile.Silver,
    compaction: Profile.Compaction,
    logStore: Profile.LogStore,
    vacuum: Profile.Vacuum
)

object Profile {

  sealed abstract class Deployment(val name: String)

  object Deployment {

    /** Every process of the application is on one machine, and sees its disk. */
    case object SingleMachine extends Deployment("single-machine")

    /** Processes on several machines: drivers, executors, or both. */
    case object Cluster extends Deployment("cluster")
  }

  /**
   * @param sharedFilesystem for a `file://` lake in a cluster: the path is storage that every
   *   node mounts (NFS). Allowed, and said at startup: its renames and listings are not the
   *   local ones, and need a verification of their own (ADR-0011 §2)
   */
  final case class Lake(uri: RootUri, deployment: Deployment, sharedFilesystem: Boolean)

  /** The root that the paths of file sources are relative to (ADR-0013 §2). */
  final case class Landing(root: RootUri)

  /**
   * @param control the control plane: runs, batches, leases, state (ADR-0003)
   * @param coordination what the LogStore claims the versions of a table in (ADR-0004)
   */
  final case class Databases(control: DatabaseConnection, coordination: DatabaseConnection)

  /**
   * For how long the engine goes on with a step that fails with an error that passes, and how
   * far apart its attempts are. The policy itself is the engine's (P8); the numbers are here
   * because one rule about them can be checked before anything runs (`rules`).
   *
   * A budget of time, not a number of attempts: an attempt against a database that is down
   * takes the connect timeout to fail, so a count says little of how long an outage is ridden.
   */
  final case class Retries(
      budget: FiniteDuration,
      firstBackoff: FiniteDuration,
      maxBackoff: FiniteDuration
  )

  object Retries {
    val Default: Retries =
      Retries(budget = 2.minutes, firstBackoff = 1.second, maxBackoff = 30.seconds)
  }

  /** @param settings Spark settings that the profile adds, by key */
  final case class Spark(master: Master, settings: SortedMap[String, String])

  sealed trait Master {
    def value: String
  }

  object Master {

    /** `local`, `local[4]`, `local[*]`: Spark inside the process. */
    final case class Local(value: String) extends Master

    /** `spark://host:port`: a Spark Standalone cluster. */
    final case class Standalone(value: String) extends Master

    private val LocalForm = """local(\[(\*|[1-9][0-9]{0,3})\])?""".r
    private val Node = """[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?:[0-9]{1,5}"""
    private val StandaloneForm = s"""spark://$Node(,$Node)*""".r

    def parse(text: String): Either[String, Master] =
      if (LocalForm.matches(text)) Right(Local(text))
      else if (StandaloneForm.matches(text)) Right(Standalone(text))
      else Left("must be local, local[N], local[*] or spark://host:port")
  }

  /**
   * For how long a run holds the lease of its source without renewing it (ADR-0006). A run
   * renews its lease every third of it. One that dies renews nothing, and its source is taken
   * that long before another run may have it: the time to live is how long a crash is waited
   * out, and a short one is no better than a long one. It must outlast a renewal that takes as
   * long as it may (`rules`).
   */
  /**
   * What the masks of Silver need that is of the place, and not of a source (ADR-0028 §11).
   *
   * @param hmacKey where the key of `hmac` is: one for every source of the profile, so that a
   *   value has one token wherever it is, and two tables still join by it. It is asked for when
   *   a run starts, if a source that it runs has such a mask, and is in no file
   */
  final case class Masks(hmacKey: Option[SecretRef])

  object Masks {

    /** No source of the profile is masked by a key, unless the profile says where one is. */
    val Default: Masks = Masks(hmacKey = None)
  }

  /**
   * What a batch of Silver does by its size, which is of the place and not of a source.
   *
   * A batch keeps the rows that it makes of Bronze while it writes them: in the staging of its
   * source, a table of the lake, which a run that finishes the batch reads in place of Bronze;
   * or in a copy on the disks of its run, which is made again by the run that finishes it. The
   * staging costs a batch a few commits and a deletion of files, some seconds whatever its
   * size: many times what a small batch takes, and a small part of a large one, which is the
   * one that is worth not making again.
   *
   * @param stagingFromRows how many rows of Bronze a batch reads, as its plan says, from which
   *   it stages its rows: a batch of fewer keeps them on the disks of its run. With 0, every
   *   batch stages them. A batch whose rows were not counted stages them, whatever this says
   */
  final case class Silver(stagingFromRows: Long)

  object Silver {

    /**
     * A million rows: from where the staging costs a batch under a fifth more than keeping its
     * rows on the disks of its run, and making the batch again takes fifteen seconds or more.
     *
     * What the staging buys a batch is not being made again: the run that finishes it reads none
     * of its rows of Bronze, and its rows are on no disk of an executor. It is not the faster
     * way. Measured on one machine, with a local disk and two cores, a batch that kept its rows
     * on the disks of its run took less at every size, up to three million rows: the staging
     * cost it between 65 % and 184 % more below a million rows, 19 % more at a million and 17 %
     * more at three million, where the two were within what one run differs from the next.
     *
     * On object storage a commit and a deletion of files cost more, and an executor is lost
     * more often: the value for a deployment is measured there.
     */
    val Default: Silver = Silver(stagingFromRows = 1000000L)
  }

  /**
   * How a compaction is coordinated with the runs that write what it compacts, which is of the
   * place and not of a source (ADR-0031 §2, ADR-0033 §2). All of it is of a compaction of a table
   * of Silver: one of Bronze, or of a quarantine, takes the lease of no writer.
   *
   * @param attemptsWithoutLease how many times a compaction that loses to a commit of what it
   *   compacts is tried with no lease of its writers, before it takes their leases for one
   *   attempt more. With 0 it takes them for its first
   * @param leaseWait for how long it waits for those leases, from the first that it asks for,
   *   before it gives up
   * @param leaseHold for how long it holds them: how long it has to commit from the moment it
   *   holds them all, before it is stopped. The longest that it pauses a source is the two,
   *   one after the other
   */
  final case class Compaction(
      attemptsWithoutLease: Int,
      leaseWait: FiniteDuration,
      leaseHold: FiniteDuration
  )

  object Compaction {

    /**
     * Three attempts with no lease: of the compactions that were measured beside a writer that
     * did not stop, none lost more than one, and none of the five that had three attempts took
     * a lease (ADR-0031 §2). Measured on one machine, with a local disk and two cores: on
     * object storage a commit and a compaction take longer and meet more often, and the value
     * for a deployment is measured there.
     *
     * Five minutes of wait and fifteen under the leases are judgments, and no measurement
     * (ADR-0033 §2): long enough for a run in flight to end and for a partition to be written
     * again, and short enough that a source is not kept from Silver for longer than whoever
     * schedules it would notice.
     */
    val Default: Compaction =
      Compaction(attemptsWithoutLease = 3, leaseWait = 5.minutes, leaseHold = 15.minutes)

    /** No more attempts than this: each of them writes again what it compacts. */
    val MaxAttemptsWithoutLease = 100

    /**
     * The shortest and the longest that a compaction waits for the leases of its writers, and
     * holds them: of the profile, and of what a command says for one compaction.
     */
    val ShortestBound: FiniteDuration = 1.second
    val LongestBound: FiniteDuration = 1.day
  }

  /**
   * How a vacuum is kept from the file of a write that has not committed yet (ADR-0034), which is
   * of the place and not of a source.
   *
   * A `VACUUM` deletes a file that no commit of its table names once it is older than the table
   * keeps a file that it has no longer, by the time that the storage says the file was written
   * and the clock of the process that vacuums. A write that takes longer than that has its file
   * deleted before its commit, which then names a file that is not there. So a vacuum deletes
   * nothing while a run that writes its table is in flight and started before the moment that
   * the table keeps its files from, the horizon, by the clock of the control plane; and the
   * three clocks are not one.
   *
   * @param guardMargin how far after the horizon a run in flight may have started and still
   *   keep a vacuum from deleting anything: what the clocks of the control plane, of the process
   *   that vacuums and of the storage may differ by, with the time that a vacuum takes from the
   *   moment it looks for those runs to the moment its `VACUUM` reads its clock, which it holds
   *   to half of this. A table that keeps its files for less than this is vacuumed by no run: a
   *   run that started after the vacuum looked would not be safe from it
   */
  final case class Vacuum(guardMargin: FiniteDuration)

  object Vacuum {

    /**
     * Five minutes are a judgment, and no measurement: far above what clocks that are kept in
     * step differ by, and above what a vacuum takes to start, and far below the week that a
     * table keeps its files for unless it says otherwise, beside which it changes nothing. A
     * deployment whose clocks are not kept in step says more.
     */
    val Default: Vacuum = Vacuum(guardMargin = 5.minutes)

    /** The shortest and the longest that a profile may say. */
    val ShortestGuardMargin: FiniteDuration = 1.second
    val LongestGuardMargin: FiniteDuration = 1.day
  }

  /**
   * How the LogStore commits, besides how it reaches its database (`databases.coordination`, a
   * connection of the one shape that every connection has).
   *
   * @param claimIdle for how long the claim of a version may wait for its process inside its
   *   transaction, before the coordination database ends its session and rolls it back
   */
  final case class LogStore(claimIdle: FiniteDuration)

  object LogStore {

    /**
     * Provisional: five minutes is a judgment, and no measurement, to be set in E2, where the
     * coordination database is reached over a network and from more than one machine. What a
     * claim waits for between two of its statements is its own process: for milliseconds, or
     * for seconds where its JVM stops for its garbage collector. Nothing is written to the
     * storage inside it. Five minutes is far above that, and bounds how long a process that is
     * frozen in a claim keeps out the sources whose epochs it holds. The LogStore's own default
     * (`CoordinationSettings`), which a test holds the two to each other.
     */
    val Default: LogStore = LogStore(claimIdle = 5.minutes)

    /** The shortest and the longest that a profile may say. */
    val ShortestClaimIdle: FiniteDuration = 1.second
    val LongestClaimIdle: FiniteDuration = 1.day
  }

  final case class Leases(ttl: FiniteDuration)

  object Leases {

    /** ADR-0006: two minutes, with a renewal every forty seconds. */
    val Default: Leases = Leases(ttl = 2.minutes)

    /** A lease is renewed every third of its time to live. */
    val RenewalsInATtl = 3
  }

  /**
   * How many times the LogStore tries the `INSERT` that takes a version before a commit fails
   * (`RetryPolicy.Default` in the LogStore's module, which `core` may not depend on; a test
   * holds the two to each other).
   */
  val LogStoreAttempts = 3

  /**
   * Reads a profile from the text of its file.
   *
   * @param file the name of the file, for the errors
   * @return the profile with its warnings, or everything that is wrong in the file
   */
  def load(file: String, text: String): Either[NonEmptyChain[ConfigError], Loaded[Profile]] = {
    def located(problem: Problem): ConfigError =
      ConfigError(file, Option(problem.field).filter(_ != "the file"), problem.problem)

    SafeYaml.parse(text) match {
      case Left(refusal) => Left(NonEmptyChain.one(ConfigError(file, None, refusal.message)))
      case Right(json) =>
        read(json).toEither.leftMap(_.map(located)).flatMap { profile =>
          val (errors, warnings) = rules(profile)
          NonEmptyChain
            .fromChain(errors.map(located))
            .toLeft(Loaded(profile, warnings.map(located).toVector))
        }
    }
  }

  // -------------------------------------------------------------------------------------------
  // The file, field by field
  // -------------------------------------------------------------------------------------------

  private[config] def read(json: Json): Result[Profile] = Read.document(json) { top =>
    (
      top.required("lake")(_.obj(lake)),
      top.required("landing")(
        _.obj(landing => landing.required("root")(_.text(RootUri.parse)).map(Landing))
      ),
      top.required("databases")(_.obj { databases =>
        (
          databases.required("control")(_.obj(DatabaseConnection.read(Timeouts.Default))),
          databases.required("coordination")(_.obj(DatabaseConnection.read(Timeouts.Default)))
        ).mapN(Databases)
      }),
      top.orElse("retries", Retries.Default)(_.obj(retries)),
      top.orElse("leases", Leases.Default)(
        _.obj(_.orElse("ttl", Leases.Default.ttl)(_.duration(10.seconds, 1.day)).map(Leases.apply))
      ),
      top.required("spark")(_.obj(spark)),
      top.orElse("masks", Masks.Default)(_.obj(_.optional("hmac_key")(_.secret).map(Masks.apply))),
      top.orElse("silver", Silver.Default)(
        _.obj(
          _.orElse("staging", Silver.Default)(
            _.obj(
              _.orElse("from_rows", Silver.Default.stagingFromRows)(
                _.integer(0, Int.MaxValue).map(_.toLong)
              ).map(Silver.apply)
            )
          )
        )
      ),
      top.orElse("compaction", Compaction.Default)(_.obj { compaction =>
        (
          compaction.orElse("attempts_without_lease", Compaction.Default.attemptsWithoutLease)(
            _.integer(0, Compaction.MaxAttemptsWithoutLease)
          ),
          compaction.orElse("lease_wait", Compaction.Default.leaseWait)(
            _.duration(Compaction.ShortestBound, Compaction.LongestBound)
          ),
          compaction.orElse("lease_hold", Compaction.Default.leaseHold)(
            _.duration(Compaction.ShortestBound, Compaction.LongestBound)
          )
        ).mapN(Compaction.apply)
      }),
      top.orElse("logstore", LogStore.Default)(
        _.obj(
          _.orElse("claim_idle", LogStore.Default.claimIdle)(
            _.duration(LogStore.ShortestClaimIdle, LogStore.LongestClaimIdle)
          ).map(LogStore.apply)
        )
      ),
      top.orElse("vacuum", Vacuum.Default)(
        _.obj(
          _.orElse("guard_margin", Vacuum.Default.guardMargin)(
            _.duration(Vacuum.ShortestGuardMargin, Vacuum.LongestGuardMargin)
          ).map(Vacuum.apply)
        )
      )
    ).mapN(Profile.apply)
  }

  private def lake(fields: Obj): Result[Lake] =
    (
      fields.required("uri")(_.text(RootUri.parse)),
      fields.required("deployment")(
        _.oneOf(
          Deployment.SingleMachine.name -> Deployment.SingleMachine,
          Deployment.Cluster.name -> Deployment.Cluster
        )
      ),
      fields.orElse("shared_filesystem", false)(_.boolean)
    ).mapN(Lake)

  private def retries(fields: Obj): Result[Retries] =
    (
      fields.orElse("budget", Retries.Default.budget)(_.duration(1.second, 1.day)),
      fields.orElse("first_backoff", Retries.Default.firstBackoff)(_.duration(100.millis, 1.hour)),
      fields.orElse("max_backoff", Retries.Default.maxBackoff)(_.duration(100.millis, 1.hour))
    ).mapN(Retries.apply)

  private def spark(fields: Obj): Result[Spark] =
    (
      fields.required("master")(_.text(Master.parse)),
      fields.orElse("settings", Vector.empty[(String, String)])(_.entries(sparkSetting))
    ).mapN((master, settings) => Spark(master, SortedMap.from(settings)))

  private def sparkSetting(key: String, value: Node): Result[(String, String)] = {
    val lower = key.toLowerCase(java.util.Locale.ROOT)
    if (!key.startsWith("spark."))
      value.fail("is not a Spark setting: its key must start with spark.")
    else if (lower == "spark.master") value.fail("is set by the field master of this profile")
    else
      refusedSparkSetting(key) match {
        case Some(reason) => value.fail(reason)
        case None => credentialOrValue(key, lower, value)
      }
  }

  private def credentialOrValue(key: String, lower: String, value: Node): Result[(String, String)] =
    if (CredentialWords.exists(lower.contains))
      value.fail(
        "is a credential, and no credential is written in a profile: object storage takes its " +
          "own from the environment or from a Hadoop credential provider (ADR-0011)"
      )
    else value.scalarText.map(key -> _)

  private val CredentialWords = Seq("password", "secret", "token", "access.key")

  /**
   * The Spark settings that the engine gives the session of every run, whatever its profile
   * says (the command `run`). A profile may set none of them: its value would be overridden
   * without a word, or would be the engine's undoing. A test of the command holds every key
   * that it sets to these.
   */
  object EngineSpark {

    /** What a session is called: after the source that it runs. */
    val AppName = "spark.app.name"

    /** Delta's extension to Spark SQL, which every session of the engine has. */
    val Extensions = "spark.sql.extensions"

    /** Delta's catalog in place of Spark's own. */
    val Catalog = "spark.sql.catalog.spark_catalog"

    /** Which LogStore commits to a table, by scheme or for every scheme (ADR-0004). */
    val LogStorePrefix = "spark.delta.logStore."

    /**
     * The settings of the LogStore, made from `databases.coordination` (ADR-0004 §3.9), its
     * fault hooks among them, which are for tests alone. Under `spark.hadoop.`, which Spark
     * copies into the Hadoop configuration that Delta hands a LogStore.
     */
    val LogStoreSettingsPrefix = "spark.hadoop.lakehouse.logstore."

    /**
     * Whether Delta writes in a commit what its write did, the rows that it wrote among it
     * (`DeltaSQLConf.DELTA_HISTORY_METRICS_ENABLED`). It is on in every session of the engine:
     * what a run says that it wrote is read from the commits of its batch, and for a source
     * that is read as it is written there is no other count (discovery §15).
     */
    val CommitMetrics = "spark.databricks.delta.history.metricsEnabled"

    /**
     * The time zone of a session, which is UTC in every session of the engine, as the JVM of a
     * run is (discovery §17, P6). Spark writes a bound of a batch into the statement of a
     * source as a time with no zone, in the zone of the JVM or of the session, and the source
     * reads it in the zone of its connection, which the driver sets to the JVM's: written in
     * one zone and read in another, a bound is off by their difference.
     */
    val SessionTimeZone = "spark.sql.session.timeZone"

    /**
     * Whether a reader with a charset takes any charset of the JDK, and not only the seven of
     * Spark's own list, which windows-1252 is not on. It is on in every session of the engine,
     * so that a source of CSV in windows-1252 is read (ADR-0024 §2). The setting is internal to
     * Spark (`isPublic = false`): it is set here and nowhere else, and
     * `SparkCsvDialectContractSpec` pins what it does. It is of the session, and lets
     * `encode()` and `decode()` take any charset of the JDK too, for any SQL of a run.
     */
    val JavaCharsets = "spark.sql.legacy.javaCharsets"

    /**
     * Whether Delta writes the files of a small table into the checksum of each of its versions
     * (`.crc`), each file with the least and the greatest value of each of its columns. It is
     * off in every session of the engine. Delta logs each snapshot that it makes with its
     * checksum, at INFO, which is the level that Spark logs at unless it is told otherwise: with
     * the files in it, values of the rows of a table, of the columns of its source, are in the
     * log of every process that reads or writes the table (discovery §20).
     *
     * '''What is given up.''' In Delta 4.4 the files of a checksum are read by one thing: the
     * check of the files of a snapshot against them, after a commit and when a checkpoint is
     * written, which Delta makes only in its verification mode
     * (`spark.databricks.delta.allFilesInCrc.verificationMode.enabled`, off by default, and on
     * by itself for a session that is not in UTC, which no session of the engine is). With the
     * files out of the checksum there is nothing to check a snapshot against, in that mode or
     * out of it. The rest of a checksum is written as before: how many files a table has and
     * their size, its metadata, its protocol and its transactions. A read loses nothing: the
     * files of a snapshot are made from the log whatever the checksum has, and the statistics
     * that a read passes over files by are in the commits.
     *
     * The setting is internal to Delta: it is set here and nowhere else, and
     * `DeltaSnapshotLogContractSpec` pins what it does. It is of what a session writes, and not
     * of what it reads: a table whose last checksum was written with its files is logged so
     * until its next commit by a session of the engine.
     */
    val FilesInChecksum = "spark.databricks.delta.allFilesInCrc.enabled"

    /**
     * Whether Spark compresses what it keeps of the rows of a read, apart from their source, on
     * the local disk of the process that keeps them. It is on in every session of the engine:
     * what a batch keeps so is kept on disk alone (`Dataset.localCheckpoint`, with
     * `StorageLevel.DISK_ONLY`), as the rows are written, one after another, and unpacked they
     * take several times the space of their files. It is a setting of the context of Spark, read
     * when a session starts: it is set here and nowhere else.
     */
    val RddCompress = "spark.rdd.compress"

    /**
     * Whether a `VACUUM` of Delta says in the log of its table what it is about to delete, in a
     * commit, before it deletes it, and that it has, after. It is on in every session of the
     * engine, as Delta has it by default: the commit goes through the LogStore under the epoch
     * of the run, so that a run that lost its lease has it refused, and deletes nothing
     * (`PostgresLogStoreVacuumSpec`). With it off, a `VACUUM` would write nothing that the
     * LogStore sees, and delete the files that the run after it had not committed yet.
     */
    val VacuumLogged = "spark.databricks.delta.vacuum.logging.enabled"

    /**
     * Whether a `VACUUM` that does not say which it is reads what to delete from the log of its
     * table alone, as a `VACUUM LITE` does, and lists no file of it
     * (`DeltaSQLConf.DELTA_VACUUM_LITE_ENABLED`). It is off in every session of the engine, as
     * it is by default: a vacuum of the engine deletes the files that no commit names too, which
     * a write that died before its commit left, and one that goes by the log leaves them where
     * they are for good, with nothing to say that it did (`DeltaVacuumContractSpec`).
     */
    val VacuumLite = "spark.databricks.delta.vacuum.lite.enabled"

    /**
     * Whether a `VACUUM` goes on past a file that the log of its table names by a whole path
     * that it cannot make one from the table, as that of another file system
     * (`DeltaSQLConf.DELTA_VACUUM_RELATIVIZE_IGNORE_ERROR`). It is off in every session of the
     * engine, as it is by default, and the `VACUUM` fails: on, the file is kept by a path that
     * is none of what the `VACUUM` lists under the table, so one that is under it by another
     * name is deleted as a file that no commit names. No table that the engine writes names a
     * file so; one that was written by something else and adopted might. Read in Delta's code,
     * and held by no test of a table that has one (`DeltaVacuumContractSpec` holds that the
     * setting is Delta's, and off).
     */
    val VacuumPathsPlaced = "spark.databricks.delta.vacuum.relativize.ignoreError"

    /**
     * Whether a session tells the names of columns apart by their case. It is off in every
     * session of the engine, as it is by default, and as Delta tells the columns of a table
     * apart: the policy of a schema matches names case aside (ADR-0025 §5, §6), and the rows of
     * a batch of JSON have each field under one spelling where its parts have several, which a
     * session that tells them apart would not resolve. On, a run would fail as it gives its rows
     * the shape of their table, as nothing classified.
     */
    val CaseSensitive = "spark.sql.caseSensitive"

    /**
     * Whether a hook that Delta runs after the commit of a write fails the write
     * (`DeltaSQLConf.DELTA_POST_COMMIT_HOOK_THROW_ON_ERROR`): a checkpoint, a checksum, a
     * compaction that a table or a session turns on. It is off in every session of the engine,
     * as it is by default (`DeltaAppendContractSpec`): a write whose commit is written has its
     * batch in its table, and the run that wrote it is not to end failed for what Delta does
     * to the table after it. Delta logs a hook that fails.
     */
    val PostCommitHookThrows = "spark.databricks.delta.postCommitHook.throwOnError"

    /**
     * Whether Delta compacts a partition after a write to it
     * (`DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED`), which a table may ask for as well
     * (`delta.autoOptimize.autoCompact`). It is off in every session of the engine (ADR-0031
     * §3), and a session that says is obeyed whatever its table says
     * (`DeltaOptimizeContractSpec`): no run of the engine compacts a table after it writes to
     * it, one that asks for it among them. Delta remembers what it compacted for the life of a
     * process, and a run is a process, so it would compact at almost every run, in the time of
     * its batch and under no lease of the table. What puts the files of a table together is the
     * command `compact`; a run that writes to a table that asks for it says so.
     */
    val AutoCompact = "spark.databricks.delta.autoCompact.enabled"

    /**
     * Whether Delta refuses a `VACUUM` that is told to keep the files of a table for less than
     * the table says (`delta.deletedFileRetentionDuration`). It is on in every session of the
     * engine, as it is by default (ADR-0031 §4): with it off, a `VACUUM` deletes the files of a
     * write that has not committed, and those of a version that a batch of Silver reads
     * (`DeltaVacuumContractSpec`). The `VACUUM` of a staging deletes with no retention because
     * its table says so, which the check allows.
     */
    val RetentionCheck = "spark.databricks.delta.retentionDurationCheck.enabled"

    /**
     * How much an `OPTIMIZE` puts together before it commits, and goes on
     * (`DeltaSQLConf.DELTA_OPTIMIZE_BATCH_SIZE`): said, Delta commits a compaction as it goes, in
     * several commits. No session of the engine says it, and a profile may not: a compaction of
     * the engine is one commit, which its run names, whose files and bytes it says, and which is
     * held to the epoch of every lease that the run holds (ADR-0033 §3, and its alternatives).
     * Of several, what a run said that it did would be that of the last of them.
     */
    val OptimizeBatchSize = "spark.databricks.delta.optimize.batchSize"

    /**
     * How a session reads a text as a date or a moment by a format: as Spark 3 and later do
     * (`CORRECTED`) in every session of the engine, which is what it is by default. A value of
     * Silver is given its type by a format that is read so, and what each format reads is
     * pinned (`SparkSilverTypesContractSpec`, ADR-0028 §10): under `LEGACY` a format reads
     * other texts, and the same value would be another, or none.
     */
    val TimeParserPolicy = "spark.sql.legacy.timeParserPolicy"

    /**
     * What a timestamp is where nothing says which: a moment (`TIMESTAMP_LTZ`) in every session
     * of the engine, which is what it is by default. A timestamp of Silver is a moment, and a
     * text is read as one (ADR-0028 §10): with `TIMESTAMP_NTZ` it would be read as a time on a
     * clock, of no zone.
     */
    val TimestampType = "spark.sql.timestampType"

    /**
     * The settings of a session that name the transaction of a `MERGE` of Silver, which are
     * internal to Delta, and the one that says what its commits say of themselves, which is
     * public: a `MERGE` has no option for any of them (`DeltaMergeContractSpec`). The engine sets
     * them for the time of each `MERGE` alone, and takes them off after it (`BatchWrite`): a
     * session that has one already has every `MERGE` refused.
     */
    val MergeTransactionApp = "spark.databricks.delta.write.txnAppId"
    val MergeTransactionVersion = "spark.databricks.delta.write.txnVersion"
    val CommitUserMetadata = "spark.databricks.delta.commitInfo.userMetadata"

    /**
     * A setting of a session with which a read gives less than what it was asked for, and does
     * not fail: what it is called, what every session of the engine has it at, and what it does.
     */
    final case class Kept(key: String, value: String, how: String)

    /**
     * The settings with which Spark or Delta pass over what a read cannot read, or read less than
     * a table has, and say nothing. Each is as Spark and Delta have it by default
     * (`SparkUnreadableFileContractSpec`), in every session of the engine, which sets them, and a
     * profile that says one is refused: a table of Bronze that lost a file fails the batch of
     * Silver that reads it, which names the file and stays planned, and with
     * `spark.sql.files.ignoreMissingFiles` a rebuild of Silver was made of the files that were
     * left, with no word (found by the review of P12.8; `SilverRunCommandSpec`). The file
     * connector says the first two of each of its reads as well (P5.14): the reads that Delta
     * makes of a table, in a `MERGE` or an `OPTIMIZE`, take no option, and go by the session.
     */
    val NothingPassedOver: Seq[Kept] = Seq(
      // A file that a table or a batch has, and that is gone from its disk.
      Kept(
        "spark.sql.files.ignoreMissingFiles",
        "false",
        "with this on, a file that is gone from its disk is passed over, and its rows " +
          "with it"
      ),
      // A file that cannot be read, or what is left of it past where it breaks.
      Kept(
        "spark.sql.files.ignoreCorruptFiles",
        "false",
        "with this on, a file that cannot be read is passed over, or read up to where " +
          "it breaks"
      ),
      // The same two, of the reads of Spark's core (`HadoopRDD`), which nothing of the engine
      // makes: they are refused with the others, so that none is to be told from another.
      Kept(
        "spark.files.ignoreMissingFiles",
        "false",
        "with this on, a read of Spark's core passes over a file that is gone"
      ),
      Kept(
        "spark.files.ignoreCorruptFiles",
        "false",
        "with this on, a read of Spark's core passes over a file that cannot be read"
      ),
      // A directory under what is read that is not named as a partition is, with its files.
      Kept(
        "spark.sql.files.ignoreInvalidPartitionPaths",
        "false",
        "with this on, a directory that is not named as a partition is passed over, " +
          "and its files with it"
      ),
      // A table read as the session last loaded it, without what was committed since: a time,
      // none by default.
      Kept(
        "spark.databricks.delta.stalenessLimit",
        "0",
        "with this, a table is read as the session last saw it, without what was " +
          "committed since"
      ),
      // The changes of a table asked for past what it has: no rows, in place of an error.
      Kept(
        "spark.databricks.delta.changeDataFeed.timestampOutOfRange.enabled",
        "false",
        "with this on, the changes of a table that are asked for past its last " +
          "version are no rows, and no error"
      ),
      // The changes of a table read across a change of its columns under column mapping, which
      // Delta refuses "due to potential data loss".
      Kept(
        "spark.databricks.delta.changeDataFeed.unsafeBatchReadOnIncompatibleSchemaChanges.enabled",
        "false",
        "with this on, the changes of a table are read across a change of its columns " +
          "that Delta refuses, and rows may be lost"
      ),
      // A column read by its field id from a file of Parquet that has none: nulls, "silently".
      Kept(
        "spark.sql.parquet.fieldId.read.ignoreMissing",
        "false",
        "with this on, a column that a file of Parquet has no field id for is read as " +
          "nulls"
      ),
      // A struct read as null where a file has none of its fields that are read.
      Kept(
        "spark.sql.legacy.parquet.returnNullStructIfAllFieldsMissing",
        "false",
        "with this on, a struct is read as null where a file has none of its fields " +
          "that are read, though it has a value"
      )
    )
  }

  /**
   * What gives every table that Delta makes `delta.setTransactionRetentionDuration`
   * (`DeltaConfigs`: `spark.databricks.delta.properties.defaults.` and the key of the property
   * without `delta.`). Delta then forgets the transaction of a batch that is older than that,
   * and a replay of the batch writes it again: no table of the engine may have the property
   * (P5.4, P5.5).
   */
  val TransactionRetentionDefault =
    "spark.databricks.delta.properties.defaults.setTransactionRetentionDuration"

  /**
   * Why a Spark setting is not a profile's to set, if it is not: one that the engine sets, or
   * one that would break what the engine stands on. Keys are compared with case aside: one
   * under another case is no setting of Spark's, and is a mistake, or a way round this rule.
   *
   * `spark.master` is not here: it is a field of the profile, said in its own way.
   */
  def refusedSparkSetting(key: String): Option[String] = {
    val lower = key.toLowerCase(java.util.Locale.ROOT)
    def is(engine: String): Boolean = lower == engine.toLowerCase(java.util.Locale.ROOT)
    def under(prefix: String): Boolean =
      lower.startsWith(prefix.toLowerCase(java.util.Locale.ROOT))

    if (under(EngineSpark.LogStorePrefix))
      Some(
        "is set by the engine: which LogStore commits to a table is not a setting of a profile (ADR-0004)"
      )
    else if (under(EngineSpark.LogStoreSettingsPrefix))
      Some(
        "is set by the engine, from databases.coordination and logstore: how the LogStore " +
          "reaches its database, and how long a claim may wait, are said there, and its fault " +
          "hooks are for tests alone (ADR-0004)"
      )
    else if (is(EngineSpark.Extensions) || is(EngineSpark.Catalog))
      Some(
        "is set by the engine: every session of a run has the extension and the catalog of Delta"
      )
    else if (is(EngineSpark.AppName))
      Some("is set by the engine: a session is named after the source that it runs")
    else if (is(EngineSpark.SessionTimeZone))
      Some(
        "is set by the engine: every session of a run is in UTC, as its JVM is, so that a " +
          "time means the same to the engine, to Spark and to a source"
      )
    else if (is(EngineSpark.CommitMetrics))
      Some(
        "is set by the engine: the rows that a run wrote are read from the commits of its " +
          "batch, which Delta counts them in only while this is on"
      )
    else if (is(EngineSpark.JavaCharsets))
      Some(
        "is set by the engine: every session of a run reads the encodings that a source of " +
          "CSV may say, windows-1252 among them, only while this is on (ADR-0024)"
      )
    else if (is(EngineSpark.CaseSensitive))
      Some(
        "is set by the engine: every session of a run tells names apart case aside, as Delta " +
          "tells the columns of a table apart and as the policy of a schema matches them " +
          "(ADR-0025)"
      )
    else if (is(EngineSpark.PostCommitHookThrows))
      Some(
        "is set by the engine: a hook that Delta runs after the commit of a write, a checkpoint " +
          "or a compaction among them, fails no write whose commit is written, as its batch is " +
          "in its table"
      )
    else if (is(EngineSpark.AutoCompact))
      Some(
        "is set by the engine: no run compacts a table after it writes to it, whatever the " +
          "table says, as Delta would compact it at almost every run, in the time of its " +
          "batch. The command compact puts the files of a table together (ADR-0031)"
      )
    else if (is(EngineSpark.RetentionCheck))
      Some(
        "is set by the engine: a VACUUM that keeps the files of a table for less than the " +
          "table says deletes those of a write that has not committed, and those of a version " +
          "that a batch of Silver reads (ADR-0031)"
      )
    else if (is(EngineSpark.OptimizeBatchSize))
      Some(
        "is not a profile's to set: with it Delta commits a compaction as it goes, in several " +
          "commits, and a compaction of the engine is one commit, which its run names, counts " +
          "and holds to the epochs of its leases (ADR-0033)"
      )
    else if (is(EngineSpark.TimeParserPolicy))
      Some(
        "is set by the engine: every session of a run reads a text as a date or a moment as " +
          "Spark 3 and later do (CORRECTED), which is how the formats that a source declares " +
          "for Silver are read (ADR-0028)"
      )
    else if (is(EngineSpark.TimestampType))
      Some(
        "is set by the engine: in every session of a run a timestamp is a moment " +
          "(TIMESTAMP_LTZ), which is what a timestamp of Silver is (ADR-0028)"
      )
    else if (is(EngineSpark.FilesInChecksum))
      Some(
        "is set by the engine: Delta logs the checksum of a table with each snapshot of it, " +
          "and with this on the checksum has the files of the table, each with values of its rows"
      )
    else if (is(EngineSpark.RddCompress))
      Some(
        "is set by the engine: what a batch keeps of the rows of a read, apart from their " +
          "source, is kept on the local disk of Spark, and compressed in every session of a run"
      )
    else if (is(EngineSpark.VacuumLite))
      Some(
        "is set by the engine: a vacuum deletes the files that no commit of its table names " +
          "too, those of a write that died before its commit, and one that reads what to " +
          "delete from the log alone leaves them for good (ADR-0034)"
      )
    else if (is(EngineSpark.VacuumPathsPlaced))
      Some(
        "is set by the engine: a vacuum deletes no file that the log of its table names, " +
          "and with this on a file that the log names by a path of another file system, " +
          "which the VACUUM cannot place under its table, is taken for one that the table " +
          "has not, where the VACUUM otherwise fails"
      )
    else if (is(EngineSpark.VacuumLogged))
      Some(
        "is set by the engine: a VACUUM says in the log of its table what it is about to " +
          "delete before it deletes it, which is what keeps a run that lost its lease from " +
          "deleting the files of the run after it (ADR-0019)"
      )
    else if (is(EngineSpark.MergeTransactionApp) || is(EngineSpark.MergeTransactionVersion))
      Some(
        "is set by the engine, for the time of each MERGE of Silver alone, which has no option " +
          "for the transaction of its batch: a session that has it already has every MERGE refused"
      )
    else if (is(EngineSpark.CommitUserMetadata))
      Some(
        "is set by the engine, for the time of each MERGE of Silver alone, which has no option " +
          "for what its commit says of itself, the run and the batch that made it: a session " +
          "that has it already has every MERGE refused"
      )
    else if (EngineSpark.NothingPassedOver.exists(kept => is(kept.key)))
      EngineSpark.NothingPassedOver.find(kept => is(kept.key)).map { kept =>
        "is set by the engine: no read of a run passes over what it cannot read without a " +
          s"word, and ${kept.how}"
      }
    else if (is(TransactionRetentionDefault))
      Some(
        "would give every table that Delta makes the property delta.setTransactionRetentionDuration. " +
          "Delta would then forget the batches written to a table before that time, and a replay " +
          "would write such a batch again: no table of the engine may have it"
      )
    else None
  }

  // -------------------------------------------------------------------------------------------
  // What is about more than one field
  // -------------------------------------------------------------------------------------------

  /** The errors and the warnings of a profile whose every field is valid by itself. */
  private[config] def rules(profile: Profile): (Chain[Problem], Chain[Problem]) = {
    val Profile(lake, landing, databases, retries, leases, spark, _, _, _, _, _) = profile
    val local = lake.uri.isLocal
    val cluster = lake.deployment == Deployment.Cluster
    val clusterMaster = spark.master match {
      case _: Master.Standalone => true
      case _: Master.Local => false
    }
    val logStoreWait = databases.coordination.timeouts.connect * LogStoreAttempts.toLong
    // The longest a renewal of a lease can take: a connection is waited for, and then an answer.
    val renewal = databases.control.timeouts.connect + databases.control.timeouts.statement
    val shortestTtl = renewal * Leases.RenewalsInATtl.toLong

    val errors = Chain.fromSeq(
      Seq(
        // ADR-0011 §2
        Option.when(local && cluster && !lake.sharedFilesystem)(
          Problem(
            "lake.uri",
            "is on a local disk, and lake.deployment is cluster: processes on other machines " +
              "would each write to a disk of their own. Use shared storage, or set " +
              "lake.shared_filesystem to true if every machine mounts this path"
          )
        ),
        Option.when(local && !cluster && clusterMaster)(
          Problem(
            "spark.master",
            "is a cluster, and lake.deployment is single-machine with a lake on a local disk: " +
              "every worker would write data files to its own disk"
          )
        ),
        Option.when(lake.sharedFilesystem && !(local && cluster))(
          Problem(
            "lake.shared_filesystem",
            "is true, and it only says something of a file:// lake in a cluster deployment"
          )
        ),
        // ADR-0013 §2: files that land must never be read as tables, nor tables as files.
        Option.when(lake.uri.contains(landing.root) || landing.root.contains(lake.uri))(
          Problem("landing.root", "is the lake, or inside it, or around it: the two must be apart")
        ),
        // ADR-0013 §3
        Option.when(databases.control.user == databases.coordination.user)(
          Problem(
            "databases.coordination.user",
            "is the role of databases.control as well: each has the privileges of its own work and no more"
          )
        ),
        Option.when(retries.firstBackoff > retries.maxBackoff)(
          Problem(
            "retries.first_backoff",
            s"is ${Durations.render(retries.firstBackoff)}, longer than retries.max_backoff, " +
              Durations.render(retries.maxBackoff)
          )
        ),
        Option.when(retries.maxBackoff > retries.budget)(
          Problem(
            "retries.max_backoff",
            s"is ${Durations.render(retries.maxBackoff)}, longer than retries.budget, " +
              Durations.render(retries.budget)
          )
        ),
        // P2b.5: the LogStore waits this long by itself before a commit fails.
        Option.when(retries.budget <= logStoreWait)(
          Problem(
            "retries.budget",
            s"is ${Durations.render(retries.budget)}, and must be longer than " +
              s"${Durations.render(logStoreWait)}: the LogStore itself waits that long for the " +
              "coordination database before a commit fails " +
              s"(databases.coordination.timeouts.connect, ${Durations.render(databases.coordination.timeouts.connect)}, " +
              s"$LogStoreAttempts times), and a shorter budget gives up on outages that would have passed"
          )
        ),
        // ADR-0006: a lease is renewed every third of its time to live.
        Option.when(leases.ttl < shortestTtl)(
          Problem(
            "leases.ttl",
            s"is ${Durations.render(leases.ttl)}, and must be at least ${Durations.render(shortestTtl)}: " +
              s"a lease is renewed every third of it, and a renewal can take " +
              s"${Durations.render(renewal)} (databases.control.timeouts: connect, " +
              s"${Durations.render(databases.control.timeouts.connect)}, and statement, " +
              s"${Durations.render(databases.control.timeouts.statement)}). A shorter lease would be " +
              "lost to a renewal that was still waiting for its answer"
          )
        )
      ).flatten
    )

    val warnings = Chain.fromSeq(
      Seq(
        // The registry outlives such a lake: its tables would be gone, and their commits not.
        Option.when(local && lake.uri.segments.headOption.contains("tmp"))(
          Problem(
            "lake.uri",
            "is under /tmp, which is emptied when the machine restarts. The coordination " +
              "database would still have the commits of the lake's tables, and the LogStore " +
              "would find them missing and refuse to write"
          )
        ),
        Option.when(lake.sharedFilesystem && local && cluster)(
          Problem(
            "lake.shared_filesystem",
            "is true: the lake is a path that every machine mounts. Renames and listings on " +
              "such storage are not those of a local disk, and need a verification of their own"
          )
        )
      ).flatten ++
        DatabaseConnection.warnings("databases.control", databases.control) ++
        DatabaseConnection.warnings("databases.coordination", databases.coordination)
    )

    (errors, warnings)
  }
}
