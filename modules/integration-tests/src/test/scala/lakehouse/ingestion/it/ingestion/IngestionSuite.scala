package lakehouse.ingestion.it.ingestion

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Path, Paths}
import java.time.{Clock, Instant, ZoneOffset}

import scala.concurrent.duration._
import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.{
  ConnectorConfig,
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  Source,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.connector.{ConnectorRegistry, SourceConnector}
import lakehouse.ingestion.engine.control._
import lakehouse.ingestion.engine.delta.DeltaTableTransactions
import lakehouse.ingestion.engine.files.{FileSourceConnector, Landing}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService}
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CoordinationSchema, CoordinationStores, LocalSparkSuite}
import lakehouse.ingestion.logstore.TableMaintenance
import lakehouse.ingestion.logstore.coordination.{MaintenanceRequest, PostgresRegistryMaintenance}
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.SparkSession
import org.scalatest.matchers.should.Matchers
import org.scalatest.{Args, Status, Suite}

/**
 * What the tests of a run of a source stand on: a lake and a landing zone of the suite's own,
 * a real Delta on the coordinated LogStore, and a real control plane, with one PostgreSQL for
 * both schemas, as a deployment has it. And what a test asks of them afterwards: what a run
 * left in the lake, and what the control plane says of it.
 *
 * The clock of a service is the test's own, and so is the time of each file: whether a file is
 * complete does not depend on how long a test takes.
 *
 * '''What Delta keeps of the tables of a test is let go once it is over.''' Delta keeps each table
 * that the JVM opened (`DeltaLog`) in a cache of the JVM, for an hour after it was last used and
 * up to ten thousand of them, each with its last snapshot and the plans that its state was built
 * by: some two and a half megabytes a table, measured. A run of the engine is a process for a
 * source, with its few tables; a suite of tests is one JVM of a gigabyte for all of its tests,
 * each with sources and tables of its own, and the matrix of Silver ended with four hundred of
 * them and the heap all but full, where any allocation could fail. The tables stay as they are in
 * the lake: what Delta forgets is read again from its log the next time it is asked for.
 */
trait IngestionSuite extends ControlPlaneSuite with LocalSparkSuite with LedgerFacts {
  this: Suite with Matchers =>

  // After whatever a test does around it, the ledger that a suite of Silver asks included.
  abstract override protected def runTest(testName: String, args: Args): Status =
    try super.runTest(testName, args)
    finally DeltaLog.clearCache()

  // The commits of every table go through the LogStore, on the database that `migrate` made.
  protected lazy val coordination =
    CoordinationStores.settings(pg.jdbcUrl(CoordinationSchema.Database), pg)

  override protected def sparkConf: Map[String, String] =
    CoordinationStores.sparkSettings(coordination)

  protected lazy val lakeRoot =
    RootUri.parse(Files.createDirectories(workDir.resolve("lake")).toUri.toString).value
  protected lazy val landingDirectory = Files.createDirectories(workDir.resolve("landing"))
  protected lazy val landingRoot = RootUri.parse(landingDirectory.toUri.toString).value
  protected lazy val locator = new PathTableLocator(lakeRoot)
  protected lazy val delta = new DeltaTableTransactions(spark)

  /** The leases of the runs of a suite: long enough that none is lost unless a test has it so. */
  protected def timing: LeaseTiming = LeaseTiming(2.minutes)

  // A sweep of a staging keeps what was written within the lease of the action that sweeps it.
  override protected def ledgerLeaseTtl: FiniteDuration = timing.ttl
  protected val Now = Instant.parse("2026-11-19T12:00:00Z")
  protected val anHourAgo = Now.minusSeconds(3600)

  // ---------------------------------------------------------------------------------------------
  // A source, its files, and a run of it
  // ---------------------------------------------------------------------------------------------

  /**
   * A source of files of its own, with its directory made in the landing zone.
   *
   * @param rejected the share of the records of a batch that it lets be rejected; none, unless
   *   it says so
   * @param schema the section `schema` of the file, within its braces; the defaults, unless said
   * @param columns the section `columns` of the file, within its braces; none, unless said
   */
  protected def fileSource(
      format: String = "csv",
      options: String = "",
      rejected: Option[String] = None,
      id: String = newSourceId().value,
      table: Option[String] = None,
      schema: Option[String] = None,
      columns: Option[String] = None
  ): Source = {
    val directory = id.replace('.', '_')
    Files.createDirectories(landingDirectory.resolve(directory))
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: file, path: $directory, format: $format$options }
           |load: { mode: new_files }
           |targets: { bronze: { table: ${table.getOrElse(s"bronze/${id.replace('.', '/')}")} } }
           |${rejected.fold("")(share => s"quality: { max_rejected_ratio: $share }")}
           |${schema.fold("")(section => s"schema: { $section }")}
           |${columns.fold("")(section => s"columns: { $section }")}
           |""".stripMargin
      )
      .value
      .value
  }

  protected def directoryOf(of: Source): Path =
    landingDirectory.resolve(of.id.value.replace('.', '_'))

  /** A file of the source, last changed an hour ago unless said: complete, for a plan made now. */
  protected def drop(of: Source, name: String, text: String, at: Instant = anHourAgo): Path = {
    val path = directoryOf(of).resolve(name)
    Files.write(path, text.getBytes(UTF_8))
    Files.setLastModifiedTime(path, FileTime.from(at))
    path
  }

  /**
   * The service, as an application puts it together.
   *
   * @param at what "now" is for it
   * @param afterRead what happens once the connector has read the files, before it looks at
   *   them again
   * @param on how it reaches the control plane: as the suite does, unless a test has a way of
   *   its own, to break
   * @param tries for how long its runs try again: as the suite says, unless a test says otherwise
   * @param beforeAlone what happens before each read of a file alone, given its name and which
   *   read it is (ADR-0023)
   */
  protected def service(
      hooks: FaultHooks = FaultHooks.Off,
      at: Instant = Now,
      afterRead: () => Unit = () => (),
      on: ControlDatabase = database,
      tries: Profile.Retries = retries,
      beforeAlone: (String, Int) => Unit = (_, _) => ()
  ): IngestionService =
    new IngestionService(
      on,
      ConnectorRegistry(
        new FileSourceConnector(new Landing(landingRoot), afterRead, beforeAlone)
      ),
      spark,
      lakeRoot,
      timing,
      tries,
      Clock.fixed(at, ZoneOffset.UTC),
      hooks
    )

  /** The service, as `service` puts it together, with a connector of a test's own. */
  protected def serviceWith(
      connector: SourceConnector[_ <: ConnectorConfig],
      hooks: FaultHooks = FaultHooks.Off,
      tries: Profile.Retries = retries
  ): IngestionService =
    new IngestionService(
      database,
      ConnectorRegistry(connector),
      spark,
      lakeRoot,
      timing,
      tries,
      Clock.fixed(Now, ZoneOffset.UTC),
      hooks
    )

  /**
   * One run of a source, by a service that has nothing done to it unless one is given.
   *
   * @param horizon that of the chain of runs that it is in, after its first
   */
  protected def launch(
      of: Source,
      by: IngestionService = service(),
      horizon: Option[Json] = None
  ): Outcome =
    by.run(of, versionOf(of), horizon)

  /**
   * What an operator does about the runs of a key that the LogStore refuses for the epochs of
   * another control plane (ADR-0036): the lease of the key raised to the epoch in force, as
   * the role of maintenance.
   */
  protected def epochsAligned(key: LeaseKey): Seq[EpochAlignment.Fate] =
    Using.resource(
      new PostgresRegistryMaintenance(
        CoordinationStores.settings(
          pg.jdbcUrl(CoordinationSchema.Database),
          pg,
          role = CoordinationSchema.MaintenanceRole
        )
      )
    ) { store =>
      val asked = MaintenanceRequest("an operator", "the control plane was made anew")
      EpochAlignment.align(database, store, asked, Some(key))(_ => ()).map(_.fate)
    }

  /**
   * What an operator does about a table that was made for a batch whose rows never reached it,
   * and that its batch now comes to with other columns (ADR-0037 §4): its directory deleted, and
   * its registry reset as the role of maintenance, which the run that it refuses says how to.
   */
  protected def takenAway(table: TableLocation): Unit = {
    val path = new HadoopPath(table.uri)
    LocalSparkSuite.deleteRecursively(Paths.get(URI.create(table.uri)))
    DeltaLog.clearCache()
    Using.resource(
      new PostgresRegistryMaintenance(
        CoordinationStores.settings(
          pg.jdbcUrl(CoordinationSchema.Database),
          pg,
          role = CoordinationSchema.MaintenanceRole
        )
      )
    ) { registry =>
      new TableMaintenance(registry).reset(
        path,
        path.getFileSystem(spark.sparkContext.hadoopConfiguration),
        MaintenanceRequest("an operator", "an empty table, made for a batch that was not written")
      )
    }
  }

  protected def ingested(outcome: Outcome): Outcome.Ingested = outcome match {
    case done: Outcome.Ingested => done
    case other => fail(s"no batch was committed: $other")
  }

  /** Hooks that do one thing, at one point of a run. */
  protected def hookAt(at: FaultPoint)(action: PlannedBatch => Unit): FaultHooks =
    (point, batch) => if (point == at) action(batch)

  // ---------------------------------------------------------------------------------------------
  // What a run left: in the lake, and in the control plane
  // ---------------------------------------------------------------------------------------------

  protected def bronze(of: Source): TableLocation = locator.locate(of.targets.bronze.table)

  protected def quarantineTable(of: Source): RelativePath = Quarantine.table(of.id, Layer.Bronze)
  protected def quarantine(of: Source): TableLocation = locator.locate(quarantineTable(of))

  protected def isThere(table: TableLocation): Boolean =
    Files.exists(Paths.get(URI.create(table.uri)))
  protected def tableIsThere(of: Source): Boolean = isThere(bronze(of))

  /** The records in the quarantine of a source: the batch, the file and the text of each. */
  protected def quarantinedOf(of: Source): Seq[(Long, String, String)] =
    spark.read
      .format("delta")
      .load(quarantine(of).uri)
      .select("batch_seq", "source_file", "raw_record")
      .collect()
      .map(row => (row.getLong(0), row.getString(1).split('/').last, row.getString(2)))
      .sorted
      .toSeq

  protected def tableVersion(of: Source): Long =
    DeltaLog.forTable(spark, bronze(of).uri).update().version

  /**
   * The version of the commit that has the rows of a batch of a source in its table of Bronze:
   * a batch makes other commits to its table before that one (ADR-0037), and a test names the
   * commit that it means, and no number.
   */
  protected def rowsAt(of: Source, seq: Long): Long =
    delta.committedAt(bronze(of), batchId(of, seq)).value

  /** The output of a batch in the table of its source, which is the commit of its rows. */
  protected def inBronze(of: Source, seq: Long): BatchOutput =
    BatchOutput(of.targets.bronze.table, rowsAt(of, seq))

  /**
   * Whether nothing was written to the table of a source: it is not there, or it was made for
   * a batch whose rows are not in it, and has no batch and no file of data (ADR-0037 §4).
   */
  protected def nothingWrittenTo(of: Source): Boolean =
    !tableIsThere(of) || delta.emptyOf(bronze(of)).nonEmpty

  /** The rows of Bronze, each by its id, the batch that wrote it and the file it came from. */
  protected def rowsOf(of: Source): Seq[(String, Long, String)] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id", "_batch_seq", "_source_file")
      .collect()
      .map(row => (row.getString(0), row.getLong(1), row.getString(2).split('/').last))
      .sorted
      .toSeq

  protected def runOf(id: RunId): RunRecord = database.run(Runs.find(_, id)).value
  protected def batchOf(id: BatchId): BatchRecord = database.run(Batches.find(_, id)).value
  protected def stateOf(of: Source): Option[SourceState] =
    database.run(SourceStates.find(_, of.id, Layer.Bronze))
  protected def holderOf(of: Source): Option[RunId] =
    database.run(Leases.find(_, LeaseKey.of(of.id, Layer.Bronze))).flatMap(_.holder).map(_.run)

  protected def batchId(of: Source, seq: Long): BatchId =
    BatchId(TxnAppId.of(of.id, Layer.Bronze), BatchSeq.of(seq).value)

  /** The batches of a source, each with how it stands. */
  protected def batchesOf(of: Source): Seq[(Long, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT batch_seq::text, status FROM control.ingestion_batch WHERE source_id = ? ORDER BY 1",
      of.id.value
    ).map(row => (row(0).toLong, row(1)))
  }

  /** The files that batches of a source took: the name, the size, and the batch. */
  protected def takenOf(of: Source): Seq[(String, Long, Long)] = asSuperuser { c =>
    query(
      c,
      "SELECT path, size::text, batch_seq::text FROM control.processed_file " +
        "WHERE source_id = ? AND status = 'TAKEN' ORDER BY path, batch_seq",
      of.id.value
    ).map(row => (row(0).split('/').last, row(1).toLong, row(2).toLong))
  }

  /**
   * The files that batches of a source could not read (ADR-0023): the name, the batch that was
   * given up for it, and why.
   */
  protected def failedOf(of: Source): Seq[(String, Long, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT path, batch_seq::text, error FROM control.processed_file " +
        "WHERE source_id = ? AND status = 'FAILED' ORDER BY path, batch_seq",
      of.id.value
    ).map(row => (row(0).split('/').last, row(1).toLong, row(2)))
  }

  /** The lease of a source runs out in the database, whatever its holder believes of it. */
  protected def expire(of: Source): Unit = asSuperuser { c =>
    update(
      c,
      "UPDATE control.source_lease SET expires_at = now() - interval '1 second' WHERE lease_key = ?",
      LeaseKey.of(of.id, Layer.Bronze).value
    ) shouldBe 1: Unit
  }

  /**
   * The connectors that the ledger asks what the plan of a batch commits: the watermark and the
   * files. A suite whose sources are of another kind gives its own.
   */
  protected def connectors: ConnectorRegistry =
    ConnectorRegistry(new FileSourceConnector(new Landing(landingRoot)))

  // The ledger reads with the session and the lake of the suite.
  override protected def ledgerSession: SparkSession = spark
  override protected def ledgerLake: RootUri = lakeRoot

  protected val NothingCounted = RunCounts(
    rowsRead = Some(0),
    rowsWritten = Some(0),
    rowsRejected = Some(0),
    bytesRead = Some(0)
  )
}
