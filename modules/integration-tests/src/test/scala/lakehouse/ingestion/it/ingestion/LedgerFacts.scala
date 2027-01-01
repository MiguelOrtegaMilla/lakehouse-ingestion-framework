package lakehouse.ingestion.it.ingestion

import java.net.URI
import java.nio.file.{Files, Paths}

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

import io.circe.Json
import lakehouse.ingestion.core.config.{
  EngineColumns,
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  Source,
  TableLocation
}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.state.StoredWatermark
import lakehouse.ingestion.core.watermark.WatermarkPlan
import lakehouse.ingestion.engine.connector.{ConnectorRegistry, Progress}
import lakehouse.ingestion.engine.control._
import lakehouse.ingestion.engine.delta.{
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceStates
}
import lakehouse.ingestion.engine.silver.{SilverPlan, SilverSchema}
import lakehouse.ingestion.it.control.ControlPlaneSuite
import lakehouse.ingestion.it.ingestion.IngestionLedger.{Facts, Reads, TakenFile, Violation}
import lakehouse.ingestion.it.stress.{LogModel, LogReader}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.{Column, SparkSession}
import org.scalatest.Suite
import org.scalatest.matchers.should.Matchers

/**
 * What the ledger of a source reads (P7.2, `IngestionLedger`): the control plane, the tables of
 * the source and `processed_file`, for each of its sequences, once no run of it is in flight.
 * A source with a table of Silver has a sequence more, that of its runs into Silver (P10.11),
 * with that table and the quarantine of Silver as its tables.
 *
 * It reads the tables with a session of Spark that the suite gives it, on the coordinated
 * LogStore, so that a read publishes a commit that a writer took and did not publish, as the next
 * reader of a deployment would. `IngestionSuite` gives it its own; the suites of the commands,
 * whose commands open and close a session of their own in the JVM of the test, give it one that
 * is open while it reads (`it.cli.CommandLedger`).
 */
trait LedgerFacts {
  this: ControlPlaneSuite with Suite with Matchers =>

  /** The session that the tables are read with, open while the ledger reads. */
  protected def ledgerSession: SparkSession

  /** The lake that the tables of the sources are in. */
  protected def ledgerLake: RootUri

  /**
   * The connectors that the ledger asks what the plan of a batch commits: the watermark and the
   * files.
   */
  protected def connectors: ConnectorRegistry

  private def ledgerLocator: PathTableLocator = new PathTableLocator(ledgerLake)

  // ---------------------------------------------------------------------------------------------
  // The ledger of a source (P7.2)
  // ---------------------------------------------------------------------------------------------

  /**
   * Every way in which the control plane, the tables and the files taken of a source disagree,
   * in each of its sequences: its regular one, that of each backfill that a run acted on, and
   * that of its runs into Silver.
   */
  protected def ledgerViolations(of: Source, earlier: Source*): Seq[Violation] =
    ledgersOf(of, earlier: _*).flatMap { case (app, facts) =>
      val where = app.backfill
        .map(id => s"in the backfill $id, ")
        .orElse(Option.when(facts.layer == Layer.Silver)("in Silver, "))
      val found = IngestionLedger.check(facts)
      where.fold(found) { said =>
        found.map(violation => violation.copy(message = s"$said${violation.message}"))
      }
    }

  /**
   * Asks the ledger of a source, once no run of it is in flight.
   *
   * @param earlier the configurations that the source had before, that a batch may have been
   *   planned under: a plan is read by its connector as it was written, and a connector refuses
   *   one of another configuration (a window of another watermark column)
   */
  protected def assertLedger(of: Source, earlier: Source*): Unit = {
    val violations = ledgerViolations(of, earlier: _*)
    withClue(violations.mkString(s"the ledger of ${of.id}:\n  ", "\n  ", "\n")) {
      violations shouldBe empty
    }: Unit
  }

  /** Asks the ledger of the sequence of a source into Silver alone, once no run of it is in flight. */
  protected def assertSilverLedger(of: Source): Unit = {
    val violations = IngestionLedger.check(silverLedgerOf(of))
    withClue(violations.mkString(s"the ledger of ${of.id} in Silver:\n  ", "\n  ", "\n")) {
      violations shouldBe empty
    }: Unit
  }

  /**
   * The facts of each sequence of a source: its regular one, always, that of each backfill
   * that a run acted on, and that of its runs into Silver, for a source with a table of Silver.
   * The tables of Bronze are the same for those that write it, and each has what is of its
   * sequence: the commits under its `txnAppId`, and the rows that its runs wrote. A row whose
   * run is of no sequence is the regular one's, which has no such run.
   */
  protected def ledgersOf(of: Source, earlier: Source*): Seq[(TxnAppId, Facts)] =
    bronzeLedgersOf(of, earlier) ++
      of.targets.silver.map(_ => TxnAppId.of(of.id, Layer.Silver) -> silverLedgerOf(of))

  /** The runs of a source in a layer, each with its sequence. */
  private def runsOf(of: Source, layer: Layer): Seq[(TxnAppId, RunId)] =
    asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text, txn_app_id FROM control.ingestion_run " +
          "WHERE source_id = ? AND layer = ?",
        of.id.value,
        layer.name
      )
    }.map(row => TxnAppId.parse(row(1)).value -> RunId.parse(row(0)).value)

  private def bronzeLedgersOf(of: Source, earlier: Seq[Source]): Seq[(TxnAppId, Facts)] = {
    val regular = TxnAppId.of(of.id, Layer.Bronze)
    val bySequence = runsOf(of, Layer.Bronze).groupMap(_._1)(_._2)
    val sequences = regular +: bySequence.keys.filter(_ != regular).toSeq.sortBy(_.value)
    sequences.map { app =>
      val its = bySequence.getOrElse(app, Nil)
      val others = bySequence.view.filterKeys(_ != app).values.flatten.map(_.toString).toSeq
      val itsRows: String => Column =
        if (app != regular) run => col(run).isin(its.map(_.toString): _*)
        else if (others.isEmpty) _ => lit(true)
        else run => !col(run).isin(others: _*)
      app -> ledgerOf(of, earlier, app, its, itsRows)
    }
  }

  /**
   * What the control plane, the tables and `processed_file` say of one sequence of a source.
   *
   * Delta is asked before the log is read as files: a read publishes a commit that a writer took
   * and did not publish (ADR-0004 §3.3), and what is looked at is the table that the next reader
   * gets.
   *
   * @param runIds the runs that acted on the sequence
   * @param itsRows which rows of a table are of the sequence, by the column of their run
   */
  private def ledgerOf(
      of: Source,
      earlier: Seq[Source],
      app: TxnAppId,
      runIds: Seq[RunId],
      itsRows: String => Column
  ): Facts = {
    val bound = (of +: earlier).map(connectors.bind)
    val configured = ledgerLocator.locate(of.targets.bronze.table)

    /** What the commit of a plan records, by the first configuration that reads it. */
    def progressOf(plan: Json): Progress =
      bound.iterator
        .map(source => Try(source.progress(plan)))
        .find(_.isSuccess)
        .getOrElse(Try(bound.head.progress(plan)))
        .get

    val batches = recordsOf(app).map { record =>
      val progress = progressOf(record.plan)
      IngestionLedger.Batch(
        seq = record.id.seq.value,
        status = record.status,
        target = record.target.getOrElse(configured.uri),
        committedBy = record.committedBy,
        outputs = record.outputs.toSeq.flatten.map { output =>
          IngestionLedger.Output(ledgerLocator.locate(output.table).uri, output.version)
        },
        watermark = progress.watermark,
        files = progress.files.toSeq.flatMap { plan =>
          plan.files.map { file =>
            TakenFile(
              s"${plan.directory.value}/${file.name.value}",
              file.size,
              file.modifiedAt.toEpochMilli
            )
          }
        }.toSet,
        reprocessOf = record.reprocessOf.map(_.value),
        window = WatermarkPlan
          .fromJson(record.plan)
          .toOption
          .map(window => IngestionLedger.Window(window.lower, window.upper))
      )
    }

    val runs = runIds.map(ledgerRun)

    // A reset is of the state of the source, which is that of its regular sequence.
    val resets = app.backfill.fold(resetsOf(of, Layer.Bronze))(_ => Nil)

    // The files that batches took, and those that batches could not read (ADR-0023).
    def files(status: String) = asSuperuser { c =>
      query(
        c,
        "SELECT path, size::text, (extract(epoch FROM modified_at) * 1000)::bigint::text, " +
          "batch_seq::text FROM control.processed_file " +
          "WHERE source_id = ? AND txn_app_id = ? AND status = ? AND batch_seq IS NOT NULL",
        of.id.value,
        app.value,
        status
      )
    }.map(row => TakenFile(row(0), row(1).toLong, row(2).toLong) -> row(3).toLong).toSet
    val taken = files("TAKEN")
    val failed = files("FAILED")
    // Those that a recovery recorded as taken, which name its run and no batch (ADR-0037 §9).
    val recovered = asSuperuser { c =>
      query(
        c,
        "SELECT path, size::text, (extract(epoch FROM modified_at) * 1000)::bigint::text, " +
          "recovered_by_run::text FROM control.processed_file " +
          "WHERE source_id = ? AND txn_app_id = ? AND batch_seq IS NULL",
        of.id.value,
        app.value
      )
    }.map(row => TakenFile(row(0), row(1).toLong, row(2).toLong) -> RunId.parse(row(3)).value).toSet

    val data = (batches.map(_.target) :+ configured.uri).distinct.map { uri =>
      ledgerTable(
        uri,
        app,
        EngineColumns.RunId,
        EngineColumns.BatchSeq,
        // A table of several sources has the rows of each: these are the source's.
        itsRows(EngineColumns.RunId) && col(EngineColumns.SourceId) === of.id.value
      )
    }
    val apart =
      ledgerTable(
        ledgerLocator.locate(Quarantine.table(of.id, Layer.Bronze)).uri,
        app,
        Quarantine.RunId,
        Quarantine.BatchSeq,
        itsRows(Quarantine.RunId)
      )

    // The state of the sequence: that of the source, or the progress of the backfill.
    val (state, backfill) = app.backfill match {
      case None => (stateOf(of, Layer.Bronze), None)
      case Some(id) =>
        database.run(Backfills.find(_, of.id, Layer.Bronze, id)) match {
          case None => (None, None)
          case Some(record) =>
            val progress = record.progress.map { at =>
              IngestionLedger.State(Some(at.watermark), at.lastCommitted.value, at.updatedBy)
            }
            (
              progress,
              Some(
                IngestionLedger.Backfill(
                  record.from,
                  record.to,
                  record.completedAt.nonEmpty,
                  Some(record.chunk)
                )
              )
            )
        }
    }

    // Whose the states are that the commits of the sequence say (ADR-0037 §10).
    val controlPlane = database.run(ControlSchema.identity)
    Facts(
      batches,
      runs,
      state,
      taken,
      data,
      apart,
      resets,
      backfill,
      failed,
      controlPlane = Some(controlPlane),
      recoveries = recoveriesOf(app),
      recovered = recovered,
      // The numbers that the recoveries of the other sequences of the source took over.
      othersFloor = asSuperuser { c =>
        query(
          c,
          "SELECT COALESCE(max(r.batch_floor), 0)::text FROM control.state_recovery r " +
            "JOIN control.ingestion_run i ON i.run_id = r.run_id " +
            "WHERE i.source_id = ? AND i.layer = ? AND r.txn_app_id <> ?",
          of.id.value,
          Layer.Bronze.name,
          app.value
        )
      }.head.head.toLong
    )
  }

  /**
   * What the control plane and the tables say of the sequence of a source into Silver: its
   * batches by their plans, which say what each reads of Bronze and where it leaves the cursor;
   * its table of Silver, with the rows of the source in it, a table of several sources among
   * them; and the quarantine of Silver of the source.
   *
   * The keys of the source are named as Silver names them, by the schema that the configuration
   * makes of the table of Bronze as it is. They are asked of a table that has their columns: one
   * that a configuration of before made by another key, and that no rebuild has made again, is
   * not held to the key of now.
   */
  private def silverLedgerOf(of: Source): Facts = {
    val app = TxnAppId.of(of.id, Layer.Silver)
    val configured = ledgerLocator.locate(of.targets.silver.value.table)

    val batches = recordsOf(app).map { record =>
      val plan =
        SilverPlan.of(record.plan).fold(why => fail(s"the plan of ${record.id} $why"), identity)
      IngestionLedger.Batch(
        seq = record.id.seq.value,
        status = record.status,
        target = record.target.getOrElse(configured.uri),
        committedBy = record.committedBy,
        outputs = record.outputs.toSeq.flatten.map { output =>
          IngestionLedger.Output(ledgerLocator.locate(output.table).uri, output.version)
        },
        watermark = Some(plan.cursor.json),
        reads = Some(plan match {
          case rebuild: SilverPlan.Rebuild => Reads(Reads.Rebuild, rebuild.from, rebuild.to)
          case range: SilverPlan.Range => Reads(Reads.Range, Some(range.from), range.to)
          case reconcile: SilverPlan.Reconcile => Reads.reconcile(reconcile.to)
        }),
        // A reconciliation makes no row of Bronze: it reads the keys of its source.
        staged = plan match {
          case _: SilverPlan.Reconcile => None
          case _ => SilverPlan.keepsOf(record.plan).toOption.map(_ == SilverPlan.Keeps.Staged)
        }
      )
    }

    val keys = {
      val bronze = Paths.get(URI.create(ledgerLocator.locate(of.targets.bronze.table).uri))
      Option
        .when(Files.isDirectory(bronze.resolve("_delta_log")))(
          ledgerSession.read.format("delta").load(bronze.toUri.toString).schema
        )
        .flatMap(SilverSchema.of(of, _).toOption)
        .map(_.keyNames)
    }
    val ofTheSource = col(EngineColumns.SourceId) === of.id.value
    val data = (batches.map(_.target) :+ configured.uri).distinct.map { uri =>
      ledgerTable(uri, app, EngineColumns.RunId, EngineColumns.BatchSeq, ofTheSource, keys)
    }
    val apart = ledgerTable(
      ledgerLocator.locate(Quarantine.table(of.id, Layer.Silver)).uri,
      app,
      Quarantine.RunId,
      Quarantine.BatchSeq,
      lit(true)
    )

    Facts(
      batches,
      runsOf(of, Layer.Silver).map { case (_, id) => ledgerRun(id) },
      stateOf(of, Layer.Silver),
      taken = Set.empty,
      data,
      apart,
      resetsOf(of, Layer.Silver),
      layer = Layer.Silver,
      staging = Some(stagingOf(of, app)),
      // Whose the states are that the commits of the sequence say (ADR-0037 §10).
      controlPlane = Some(database.run(ControlSchema.identity)),
      recoveries = recoveriesOf(app)
    )
  }

  /**
   * For how long after it was last written a sweep of a staging with no table keeps a file: the
   * time to live of the leases of the runs whose sources the ledger is asked of, as a profile
   * has it by default, unless the suite says otherwise.
   */
  protected def ledgerLeaseTtl: FiniteDuration = Profile.Leases.Default.ttl

  /**
   * What the staging of the sequence of a source into Silver holds: its commits and the rows of
   * its last version, as Delta reads them; the files under its directory, whatever its log says;
   * and whether the run that acted last on the sequence was an operator's that swept it.
   */
  private def stagingOf(of: Source, app: TxnAppId): IngestionLedger.Staging = {
    val uri = ledgerLocator.locate(Staging.table(of.id, Layer.Silver)).uri
    val directory = Paths.get(URI.create(uri))
    val files =
      if (!Files.isDirectory(directory)) Nil
      else
        Using.resource(Files.list(directory)) {
          _.iterator.asScala
            .filterNot { path =>
              val name = path.getFileName.toString
              name.startsWith("_") || name.startsWith(".")
            }
            .map(Files.getLastModifiedTime(_).toInstant)
            .toSeq
        }
    val log = Option
      .when(Files.isDirectory(directory.resolve("_delta_log")))(
        LogReader.logView(ledgerSession, directory)
      )
      .filter(_.versions.nonEmpty)
    val runs = runsOf(of, Layer.Silver)
      .map { case (_, id) => database.run(Runs.find(_, id)).value }
      .filterNot(_.status == RunStatus.SkippedLocked)
    val last = runs.sortBy(run => (run.startedAt, run.start.id.toString)).lastOption
    IngestionLedger.Staging(
      uri,
      ledgerLeaseTtl,
      log.toSeq.flatMap(_.commits).map { commit =>
        IngestionLedger
          .Commit(commit.version, commit.txns.filter(_.appId == app.value).map(_.version))
      },
      log.flatMap(_.versions.minOption),
      log.fold(0L)(_ => ledgerSession.read.format("delta").load(uri).count()),
      files,
      last
        .filter { run =>
          Set[RunKind](RunKind.Abandon, RunKind.Reset).contains(run.start.kind) &&
          run.status == RunStatus.Succeeded
        }
        .map(_.startedAt)
    )
  }

  /** The batches of a sequence, in the order of their numbers. */
  private def recordsOf(app: TxnAppId): Seq[BatchRecord] =
    asSuperuser { c =>
      query(
        c,
        "SELECT batch_seq::text FROM control.ingestion_batch WHERE txn_app_id = ? ORDER BY 1",
        app.value
      )
    }.map(row =>
      database.run(Batches.find(_, BatchId(app, BatchSeq.of(row.head.toLong).value))).value
    )

  private def ledgerRun(id: RunId): IngestionLedger.Run = {
    val run = database.run(Runs.find(_, id)).value
    IngestionLedger.Run(
      run.start.id,
      run.batch.map(_.value),
      run.status,
      run.counts.rowsWritten,
      run.start.kind
    )
  }

  /** What the recoveries of a sequence did, in the order they were made. */
  private def recoveriesOf(app: TxnAppId): Seq[IngestionLedger.Recovery] =
    asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text, taken_from, table_transaction::text, state::text, " +
          "batch_floor::text, abandoned_batch::text, answered_batch::text, " +
          "files_recorded::text FROM control.state_recovery WHERE txn_app_id = ? " +
          "ORDER BY recovery_id",
        app.value
      )
    }.map { row =>
      def number(at: Int): Option[Long] = Option(row(at)).map(_.toLong)
      val watermark = Option(row(3)).flatMap(StoredJson.parse(_).toOption).flatMap { state =>
        state.hcursor.downField("watermark").focus.filterNot(_.isNull)
      }
      IngestionLedger.Recovery(
        RunId.parse(row(0)).value,
        Option(row(1)),
        number(2),
        watermark,
        number(4).value,
        number(5),
        number(6),
        number(7).value,
        // How far a backfill read, and the cursor of a sequence of Silver, as each says it.
        reached = watermark.flatMap(StoredWatermark.fromJson(_).toOption).map(_.value),
        cursor = watermark.flatMap(_.hcursor.get[Long]("bronze_version").toOption)
      )
    }

  /** The state of a sequence that a table has saved under its name, whatever batch it names. */
  private def savedIn(location: TableLocation, app: TxnAppId): Option[IngestionLedger.Saved] = {
    val states =
      new KernelSequenceStates(ledgerSession, new DeltaTableTransactions(ledgerSession))
    (states.read(location, app) match {
      case SequenceStates.Read.Saved(said) => Some(said)
      case SequenceStates.Read.InItsCommit(_, before) => before
      case SequenceStates.Read.Unreadable(_, saved) => saved
      case _ => None
    }).map(saved =>
      IngestionLedger.Saved(saved.batch.map(_.value), saved.state, saved.run, saved.from.name)
    )
  }

  /** The resets of the state of a source in a layer, in the order they were made. */
  private def resetsOf(of: Source, layer: Layer): Seq[IngestionLedger.Reset] =
    asSuperuser { c =>
      query(
        c,
        "SELECT run_id::text, before::text, after::text FROM control.state_change_log " +
          "WHERE source_id = ? AND layer = ? ORDER BY change_id",
        of.id.value,
        layer.name
      )
    }.map { row =>
      def state(text: String): IngestionLedger.State = {
        val document = StoredJson.parse(text).value.hcursor
        IngestionLedger.State(
          document.downField("watermark").focus.filterNot(_.isNull),
          document.get[Long]("last_committed_batch_seq").value,
          RunId.parse(document.get[String]("updated_by_run").value).value
        )
      }
      IngestionLedger.Reset(RunId.parse(row(0)).value, state(row(1)), state(row(2)))
    }

  private def stateOf(of: Source, layer: Layer): Option[IngestionLedger.State] =
    database
      .run(SourceStates.find(_, of.id, layer))
      .map(state =>
        IngestionLedger.State(state.watermark, state.lastCommitted.value, state.updatedBy)
      )

  /**
   * @param keys the columns of the key of the source in the table, for a table of Silver, whose
   *   rows of the source are to be one for each key
   */
  private def ledgerTable(
      uri: String,
      app: TxnAppId,
      run: String,
      batch: String,
      itsRows: Column,
      keys: Option[Seq[String]] = None
  ): IngestionLedger.Table = {
    val directory = Paths.get(URI.create(uri))
    if (!Files.isDirectory(directory.resolve("_delta_log"))) IngestionLedger.Table(uri)
    else {
      val location = ledgerLocator.locate(
        RelativePath.stored(uri.stripPrefix(s"${ledgerLake.value}/")).fold(e => fail(e), identity)
      )
      val lastTxn = new DeltaTableTransactions(ledgerSession).lastVersion(location, app)
      val log = LogReader.logView(ledgerSession, directory)
      withClue(s"the log of $uri: ")(log.unreadable shouldBe empty)
      // A first commit that the LogStore refused leaves the directory of a log with no version
      // in it, which Delta asked just now: there is no table, as there is none for Delta.
      if (log.versions.isEmpty) IngestionLedger.Table(uri)
      else tableOf(uri, app, run, batch, itsRows, lastTxn, log, keys, savedIn(location, app))
    }
  }

  /** What the ledger reads of a table that has a version at least. */
  private def tableOf(
      uri: String,
      app: TxnAppId,
      run: String,
      batch: String,
      itsRows: Column,
      lastTxn: Option[Long],
      log: LogModel.LogView,
      keys: Option[Seq[String]],
      saved: Option[IngestionLedger.Saved]
  ): IngestionLedger.Table = {
    val its = ledgerSession.read.format("delta").load(uri).filter(itsRows)
    val twice = keys.filter(_.forall(its.columns.contains)).fold(0L) { names =>
      its.groupBy(names.map(name => col(s"`$name`")): _*).count().where(col("count") > 1).count()
    }
    val rows = its
      .groupBy(col(run), col(batch))
      .count()
      .collect()
      .map(row => IngestionLedger.Rows(row.getString(0), row.getLong(1), row.getLong(2)))
      .toSeq
    IngestionLedger.Table(
      uri,
      log.commits.map(commit =>
        IngestionLedger.Commit(
          commit.version,
          commit.txns.filter(_.appId == app.value).map(_.version),
          commit.said.flatMap(CommitMetadata.stateOf),
          commit.said.flatMap(CommitMetadata.runOf)
        )
      ),
      log.versions.minOption,
      lastTxn,
      rows,
      twice,
      saved
    )
  }
}
