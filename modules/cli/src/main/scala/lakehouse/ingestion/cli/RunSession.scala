package lakehouse.ingestion.cli

import java.time.{ZoneId, ZoneOffset}
import java.util.TimeZone

import scala.collection.immutable.SortedMap
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

import lakehouse.ingestion.core.config.{Profile, SourceId}
import lakehouse.ingestion.engine.control.LogStoreSettings
import lakehouse.ingestion.logstore.{FaultHooks, FaultPoint, PostgresLogStore, StartupGuard}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog

/**
 * The Spark session of a run: what its profile gives it, and what the engine gives every
 * session, which a profile may not set (`Profile.EngineSpark`).
 *
 *  - the master of the profile, and the session named after its source;
 *  - Delta's extension and catalog;
 *  - the metrics of a commit recorded by Delta, which is where the engine reads the rows that
 *    a batch wrote;
 *  - UTC as the time zone of the session, which is that of the JVM as well (`jvmToUtc`);
 *  - any charset of the JDK for a reader of CSV, so that windows-1252 is read (ADR-0024 §2);
 *  - the checksums of Delta written without the files of their table, so that no snapshot of a
 *    table is logged with values of its rows (`Profile.EngineSpark.FilesInChecksum`);
 *  - what a batch keeps of the rows of a read, on the local disk of Spark, compressed
 *    (`Profile.EngineSpark.RddCompress`);
 *  - what a `VACUUM` is about to delete said in the log of its table first, where the LogStore
 *    holds it to the epoch of its run (`Profile.EngineSpark.VacuumLogged`), and no `VACUUM`
 *    that reads what to delete from the log alone, and leaves the files that no commit names
 *    (`VacuumLite`; ADR-0034), nor that goes on past a file of its table that it cannot place
 *    (`VacuumPathsPlaced`);
 *  - no compaction by Delta after a write, whatever the table says, and no `VACUUM` that keeps
 *    the files of a table for less than the table says (`Profile.EngineSpark.AutoCompact`,
 *    `RetentionCheck`; ADR-0031 §3, §4);
 *  - no read that passes over a file that is gone or that cannot be read, nor that gives less
 *    than its table has, without a word (`Profile.EngineSpark.NothingPassedOver`);
 *  - `PostgresLogStore` for the scheme of the lake, so that every commit to a table of the lake
 *    is coordinated (ADR-0004);
 *  - the settings of the LogStore, made from `databases.coordination`, under `spark.hadoop.`:
 *    Spark copies them into the Hadoop configuration that Delta hands a LogStore, on the driver
 *    and in the tasks.
 *
 * And what the engine gives a session unless its profile says otherwise (`defaults`): what Spark
 * writes to the local disks of the process, encrypted; no UI; and, where Spark runs inside the
 * process, its own servers on the loopback of the machine.
 */
object RunSession {

  /** The time zone that everything of a run is in (discovery §4, §17). */
  val Zone = "UTC"

  /**
   * Sets the time zone of the JVM to UTC, before anything of a run is opened: a connection to
   * a database takes the zone of the JVM when it is made, and Spark writes and reads a time
   * with no zone in it (pinned by `SparkJdbcContractSpec`). A process that is started in
   * another zone, as a machine has it, is then in the one zone that a run is correct in.
   *
   * It is for the JVM of the command. Where the tasks of Spark run in a JVM of their own, on
   * another machine, that JVM is whoever starts it's to set (E1).
   *
   * @param set what sets the zone of the JVM: `TimeZone.setDefault`, outside tests
   * @return why the JVM is not in UTC, if it could not be set so
   */
  def jvmToUtc(set: TimeZone => Unit = TimeZone.setDefault): Either[String, Unit] = {
    val refused =
      try {
        set(TimeZone.getTimeZone(Zone))
        None
      } catch { case NonFatal(failure) => Some(failure) }
    val now = ZoneId.systemDefault()
    Either.cond(
      now.getRules == ZoneOffset.UTC.getRules,
      (),
      s"the time zone of the JVM is ${now.getId}, and could not be set to $Zone" +
        refused.fold("")(failure => s" (${failure.getMessage})") +
        ". A time with no zone would mean one thing to the engine and another to a source, " +
        s"and rows would be read twice, or not at all. Start the JVM with -Duser.timezone=$Zone"
    )
  }

  /** What a session is called: the application, and the source that it runs. */
  def appName(source: SourceId): String = s"lakehouse-ingestion ${source.value}"

  /** Whether Spark encrypts what it writes to the local disks of its process. */
  val IoEncryption = "spark.io.encryption.enabled"

  /** Whether a session serves Spark's UI. */
  val UiEnabled = "spark.ui.enabled"

  /** The host that the driver of a session says it is at, and binds its servers to. */
  val DriverHost = "spark.driver.host"

  /** The address of the machine that only its own processes reach. */
  val Loopback = "127.0.0.1"

  /**
   * What the engine gives every session where its profile says nothing of it, and a profile may
   * say otherwise: these are no settings that the engine stands on, as those of `engine` are.
   *
   * '''What Spark writes to the local disks of the process is encrypted''' (decided 2026-12-23):
   * the rows that a batch keeps apart from its source, and those that a pass shuffles, are
   * there as their source has them, before any mask. With it on, Spark writes them under a key
   * that its driver makes when it starts and keeps in memory alone, so that what a process
   * leaves on a disk, as one that was killed leaves its whole directory (`LocalDirectories`),
   * is read by nobody once the process is gone. It costs a batch nothing that was told from
   * what two runs alike differ by, and 3% of the rows kept at a million rows
   * (`SparkIoEncryptionMeasureSpec`). A profile turns it off by saying it `false`.
   *
   * It is of the process of the command. In a cluster the key goes to each executor in a
   * message of Spark, which is encrypted only where the cluster is told to encrypt them (E1).
   *
   * And no session serves the UI of Spark (decided 2026-12-23): it shows the plans of the
   * queries of a run and the settings of its session to whoever connects, asks nobody who they
   * are, and listens on every address of the machine, whatever host the session says and
   * wherever it binds (`SparkListeningContractSpec`). A profile turns it on by saying it `true`.
   */
  val Defaults: SortedMap[String, String] = SortedMap(IoEncryption -> "true", UiEnabled -> "false")

  /**
   * What the engine gives the session of a profile of `master` where the profile says nothing of
   * it: `Defaults`, and, where Spark runs inside the process of the command, the loopback as
   * the host of its driver (decided 2026-12-23).
   *
   * A session of Spark starts a server for its own messages and one for its blocks, in local
   * mode as well, where nothing outside the process is ever to reach them, and neither asks who
   * connects unless Spark is told to. By itself Spark has them listen on the address of the
   * machine on its network. It binds them to the host that the session says, where nothing says
   * another address to bind to, so the host is all that is said here: the address to bind to,
   * said alone, leaves the session telling its tasks of a host where nothing listens, and its
   * jobs fail (`SparkListeningContractSpec`). A profile that says a host has its own, and one
   * that says only where to bind has that, under the loopback as host, which a local session
   * reaches whatever it is bound to.
   *
   * A session of a cluster is given no host: its executors are to reach its driver, at an
   * address that is the deployment's to say (E1).
   */
  def defaults(master: Profile.Master): SortedMap[String, String] = master match {
    case _: Profile.Master.Local => Defaults + (DriverHost -> Loopback)
    case _: Profile.Master.Standalone => Defaults
  }

  /**
   * Every setting of the session of a run of `source`: the engine's, over the profile's, over
   * what the engine gives where the profile says nothing (`defaults`).
   */
  def settings(
      profile: Profile,
      source: SourceId,
      waits: LogStoreWaits = NoWaits
  ): SortedMap[String, String] =
    defaults(profile.spark.master) ++ profile.spark.settings ++ engine(profile, source, waits)

  /**
   * The settings that the engine gives the session, whatever the profile says.
   *
   * @param waits how long a writer of the LogStore waits at each of its points, in the commits
   *   of one table: none, but in a launcher of the tests that holds a process inside a commit to
   *   kill it there (P7.10). They are the engine's to give, and only code gives them: a profile,
   *   a system property of the JVM, `spark-defaults.conf` or `--conf` that gives one is refused
   *   (`foreign`)
   */
  def engine(
      profile: Profile,
      source: SourceId,
      waits: LogStoreWaits = NoWaits
  ): SortedMap[String, String] = {
    val scheme = profile.lake.uri.scheme.name
    SortedMap(
      "spark.master" -> profile.spark.master.value,
      Profile.EngineSpark.AppName -> appName(source),
      Profile.EngineSpark.Extensions -> "io.delta.sql.DeltaSparkSessionExtension",
      Profile.EngineSpark.Catalog -> "org.apache.spark.sql.delta.catalog.DeltaCatalog",
      Profile.EngineSpark.CommitMetrics -> "true",
      Profile.EngineSpark.SessionTimeZone -> Zone,
      Profile.EngineSpark.JavaCharsets -> "true",
      Profile.EngineSpark.CaseSensitive -> "false",
      Profile.EngineSpark.PostCommitHookThrows -> "false",
      Profile.EngineSpark.TimeParserPolicy -> "CORRECTED",
      Profile.EngineSpark.TimestampType -> "TIMESTAMP_LTZ",
      Profile.EngineSpark.FilesInChecksum -> "false",
      Profile.EngineSpark.RddCompress -> "true",
      Profile.EngineSpark.VacuumLogged -> "true",
      Profile.EngineSpark.VacuumLite -> "false",
      Profile.EngineSpark.VacuumPathsPlaced -> "false",
      Profile.EngineSpark.AutoCompact -> "false",
      Profile.EngineSpark.RetentionCheck -> "true",
      StartupGuard.logStoreKey(scheme) -> classOf[PostgresLogStore].getName
    ) ++ Profile.EngineSpark.NothingPassedOver.map(kept =>
      kept.key -> kept.value
    ) ++ LogStoreSettings
      .hadoop(profile.databases.coordination, profile.logStore.claimIdle)
      .map { case (key, value) => s"spark.hadoop.$key" -> value } ++ waits.toSeq.flatMap { in =>
      Seq(s"spark.hadoop.${FaultHooks.TableKey}" -> in.table) ++
        Option.when(in.after > 0)(s"spark.hadoop.${FaultHooks.AfterKey}" -> in.after.toString) ++
        in.at.toSeq.map { case (point, wait) =>
          s"spark.hadoop.${FaultHooks.delayKey(point)}" -> wait.toMillis.toString
        }
    }
  }

  /**
   * The waits of the writers of the LogStore inside the commits of one table: a run commits to
   * more tables than the one that a test kills it in, and those commits wait for nothing.
   *
   * @param table where the table is, however it is spelled
   * @param at how long a writer waits at each of the points that it waits at
   * @param after how many times a writer passes each of those points, in the commits of the
   *   table, before one waits there: none, unless the command commits to its table more than
   *   once and is held inside a commit that is not its first, as a vacuum inside its second
   */
  final case class WaitsIn(table: String, at: Map[FaultPoint, FiniteDuration], after: Int = 0)

  /** The waits of the writers of the LogStore of a session, if they wait at all. */
  type LogStoreWaits = Option[WaitsIn]

  /** No wait at any point: what every process but a launcher of the tests has. */
  val NoWaits: LogStoreWaits = None

  /**
   * The settings that a session has and that neither its profile nor the engine gave it, and
   * that a profile would be refused for: from `spark-defaults.conf`, from a system property of
   * the JVM, or from `spark-submit --conf`. Each with why it is refused.
   *
   * The engine's own keys are overridden by what the engine gives a session; what is under a
   * prefix of the engine's, or what would make Delta forget the transactions of a table, is
   * not, and would be used.
   *
   * @param engine the settings that the engine gave the session
   */
  def foreign(
      effective: Map[String, String],
      engine: Map[String, String]
  ): Seq[(String, String)] =
    effective.toSeq.sortBy(_._1).flatMap { case (key, value) =>
      Profile
        .refusedSparkSetting(key)
        .filterNot(_ => engine.get(key).contains(value))
        .map(key -> _)
    }

  /** Opens the session of a run. A JVM has one: there must be none open. */
  def open(settings: Map[String, String]): SparkSession = {
    require(
      SparkSession.getActiveSession.isEmpty && SparkSession.getDefaultSession.isEmpty,
      "a Spark session is open in this JVM already: a run opens its own"
    )
    settings
      .foldLeft(SparkSession.builder()) { case (builder, (key, value)) =>
        builder.config(key, value)
      }
      .getOrCreate()
  }

  /**
   * Stops the session, and leaves the JVM as the run found it: no session, and no table cached
   * with the LogStore of this one. A process ends after it; a test that runs the command in its
   * own JVM runs the next command after it.
   */
  def close(spark: SparkSession): Unit =
    try spark.stop()
    finally {
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      DeltaLog.clearCache()
    }
}
