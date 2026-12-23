package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.delta.{CommitMetadata, TableShape}
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.it.ingestion.JdbcIngestionSuite
import lakehouse.ingestion.it.ingestion.RecoveryOracle.{
  recoveryAt,
  recoveryInside,
  LogTable,
  Recovery
}
import lakehouse.ingestion.it.silver.SilverFaultMatrixSpec.{
  finishAt,
  BeforeItsRows,
  Finish,
  Kind,
  Row
}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import lakehouse.ingestion.logstore.TableIdentity
import lakehouse.ingestion.logstore.coordination.{PostgresCoordinationStore, TableUri}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{CommitInfo, SetTransaction}
import org.apache.spark.sql.functions.col
import org.scalatest.Tag
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The commands that write Silver, `run --layer silver` and `reconcile-deletes`, killed with -9
 * at a fault point of the engine or of the LogStore, in a process of their own, and the command
 * after them in another (discovery §17, P10.11). The matrix of faults of Silver
 * (`SilverFaultMatrixSpec`) has a run die in the JVM of the test; here the process dies, with
 * its connections, its session of Spark and its LogStore, as a deployment loses one. It is to
 * Silver what `KilledRunSpec` is to Bronze, and expects what the matrix expects, by the same
 * oracle.
 *
 * '''A cell''' is a source of the deployment made ready by runs of this JVM, under the
 * configuration of the deployment: its batch of Bronze, and its first batch of Silver where the
 * one that is killed is its second. The command is then held at the point by the launcher of the
 * tests (`HeldMain`), which says so once it is there; the test finds the control plane as a run
 * in the middle of its batch leaves it, kills the process, makes its lease run out in the
 * database, and starts the command after it. That one ends in 0, ends the run that died as
 * `ABANDONED`, and finishes its batch as the oracle says, which it says too; Silver has each row
 * of the source once, and the ledger holds in both layers.
 *
 * '''The kinds''' are those of the matrix. A reconciliation that is killed is followed by
 * `reconcile-deletes`, which finishes it and then reconciles anew, at the clock of then, or by
 * `run --layer silver`, which commits it where it is written and gives it up where it is not.
 *
 * '''Inside a commit''', the process is held by the LogStore's own wait at the point, and before
 * it is killed the test sees from outside what the commit has left: its entry in the
 * coordination database, complete or not, and its file in the log of the table. In the commit
 * of a `MERGE` to Silver; in that to the quarantine of Silver; and in each of the four commits
 * of the rebuild that gives a table another partitioning, of which the first three are none of
 * the batch (ADR-0028 §9, ADR-0035). The wait is of the commits of the table that the cell
 * names, and the process says which table it waits in: a run commits to other tables too, and
 * before that one where its batch stages its rows, and a cell is not to know which of them come
 * first.
 *
 * '''The staging''' (P10.12), in a deployment whose batches stage their rows: a command killed
 * inside the commit that stages them, not durable or seen, after which the next run makes them
 * again of Bronze or finishes the batch with them; one that finds them staged by a run before
 * it, killed inside the commit that empties the staging; and `abandon-batch` killed inside its
 * sweep, which leaves a batch that no run finishes, and that the action, asked again, gives up.
 * Their tag (`StagedCellsTag`) has the workflow run them in a job of their own.
 *
 * '''Which cells.''' A cell takes two processes: every build runs five (`InEveryBuild`,
 * `InEveryBuildInside`, and one of the staging), a range that is written and not committed, a
 * reconciliation that is not written, a `MERGE` whose commit is durable and not published, in a
 * deployment of each way, and a range whose rows are staged by a commit that is seen. Every cell is run with
 * `LAKEHOUSE_IT_KILL_EVERY_POINT=1`, by the workflow *Kill at every point*, and the others are
 * reported as ignored without it.
 */
final class KilledSilverRunSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite
    with RepartitionedTables {

  import KilledSilverRunSpec._

  // The lake that the suite reads and writes is the one of the processes.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  // Each cell ends with the ledger of its source, in both layers.
  override protected def asksTheLedgerItself: Boolean = true

  // The runs of this JVM that make a cell ready are of the configuration of the deployment, as
  // the commands are: a run of another would be one whose configuration changed.
  private def loaded(profile: Path): Profile =
    Profile.load("profile.yaml", new String(Files.readAllBytes(profile), UTF_8)).value.value

  // How the batches of a cell keep their rows is what the profile of its commands says: on the
  // disks of their run, as a profile that says nothing has batches of a few rows, or staged,
  // every one. A process is killed inside a commit in a deployment of each.
  private lazy val stagingProfile: Path =
    files.profileFile(silver = Some("{ staging: { from_rows: 0 } }"))
  private lazy val ofEachWay: Map[Boolean, Profile] =
    Map(false -> loaded(files.validProfile), true -> loaded(stagingProfile))
  private var everyBatchStaged = false

  private def profileOfTheCell: Path = if (everyBatchStaged) stagingProfile else files.validProfile
  private def deployed: Profile = ofEachWay(everyBatchStaged)

  /** A cell in a deployment whose batches keep their rows one way. */
  private def keeping(staged: Boolean)(body: => Unit): Unit = {
    everyBatchStaged = staged
    try body
    finally everyBatchStaged = false
  }

  override protected def versionOf(source: Source): ConfigVersion =
    ConfigVersion.of(deployed, source)
  override protected def stagesFrom: Profile.Silver = deployed.silver

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "another partitioning").value

  // ---------------------------------------------------------------------------------------------
  // A cell: a source of the deployment, made ready for the command that is killed
  // ---------------------------------------------------------------------------------------------

  /**
   * A source made ready, with the command whose run is killed still to come.
   *
   * @param seq the number of the batch of Silver that the run plans
   * @param killed the command line whose run is killed
   * @param after that of the invocation after it
   * @param rows what Silver has of the source once that invocation has ended, by how the batch
   *   was finished
   * @param sequence the batches of the sequence then, each with how it stands
   * @param apart how many rows of the source its quarantine of Silver has
   * @param others what else holds then
   * @param again what the command after it says of the batch where it runs it again: that it
   *   committed it, unless the command says it otherwise
   * @param notApplied how many of its changes its MERGE did not apply, and how many of those
   *   came late, where the batch is a range: what the invocation that finishes it records,
   *   whether it merged them or found them merged, by the commit of the one that died (P12.0)
   */
  final private class Cell(
      val source: Source,
      val seq: Long,
      val killed: Seq[String],
      val after: Seq[String],
      val rows: Finish => Seq[Row],
      val sequence: Finish => Seq[(Long, String)],
      val value: String,
      val apart: Long,
      val others: () => Unit = () => (),
      again: Option[String] = None,
      val notApplied: Option[(Long, Long)] = None
  ) {
    val batch: BatchId = BatchId(app(source), BatchSeq.of(seq).value)

    val saidAgain: String = again.getOrElse(s"committed the batch $batch: ")
  }

  /** The command line of a run of a source of the deployment into Silver. */
  private def intoSilver(of: Source): Seq[String] =
    files.arguments(of, profileOfTheCell) ++ Seq("--layer", "silver")

  /** That of a reconciliation of its deletes. */
  private def reconciling(of: Source): Seq[String] =
    "reconcile-deletes" +: files.arguments(of, profileOfTheCell).tail

  /** A source of CSV files with a table of Silver, written among those of the deployment. */
  private def deployedSource(
      id: SourceId = newSourceId(),
      table: Option[String] = None,
      partitionBy: String = "[_source_id]"
  ): Source = {
    Files.createDirectories(files.directoryOf(id))
    val path = id.value.replace('.', '/')
    val text =
      s"""id: $id
         |connector: { type: file, path: ${files.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |columns: { amount: { silver: { type: int } } }
         |quality: { max_rejected_ratio: 0.5 }
         |targets:
         |  bronze: { table: bronze/$path }
         |  silver: { table: ${table.getOrElse(s"silver/$path")}, partition_by: $partitionBy }
         |""".stripMargin
    Files.write(files.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  /** A file of the source, and a run of this JVM that takes it into Bronze. */
  private def intoBronze(of: Source, name: String, text: String): Unit = {
    files.drop(of, name, text)
    ingested(launch(of, service(at = Instant.now()))): Unit
  }

  private val tables = new AtomicInteger(0)

  private def all(status: String, upTo: Long): Seq[(Long, String)] = (1L to upTo).map(_ -> status)

  /**
   * A source of the kind, made ready.
   *
   * @param clean whether the batch that is killed sets no row apart, so that its first commit is
   *   to its table of Silver, and not to its quarantine
   */
  private def cellOf(kind: Kind, clean: Boolean = false): Cell = kind match {
    case Kind.Whole =>
      val of = deployedSource()
      intoBronze(of, "a.csv", "id,amount\n1,10\n2,20\n3,many\n")
      new Cell(
        of,
        seq = 1,
        intoSilver(of),
        intoSilver(of),
        _ => Seq(("1", "10", false), ("2", "20", false)),
        _ => all("COMMITTED", 1),
        "amount",
        apart = 1
      )

    case Kind.Shared =>
      val theirs = deployedSource()
      val of = deployedSource(table = Some(theirs.targets.silver.value.table.value))
      intoBronze(theirs, "t.csv", "id,amount\n7,70\n")
      ingested(toSilver(theirs, others = Seq(of.id)))
      intoBronze(of, "a.csv", "id,amount\n1,10\n2,20\n3,many\n")
      new Cell(
        of,
        seq = 1,
        intoSilver(of),
        intoSilver(of),
        _ => Seq(("1", "10", false), ("2", "20", false)),
        _ => all("COMMITTED", 1),
        "amount",
        apart = 1,
        // The rows of the other source are as they were.
        others = () => (rowsOf(theirs, "amount") shouldBe Seq(("7", "70", false))): Unit
      )

    case Kind.Range =>
      val of = deployedSource()
      intoBronze(of, "a.csv", "id,amount\n1,10\n2,20\n")
      ingested(toSilver(of))
      // One change of its row, one that is its row already, one that is new; and one set apart.
      intoBronze(of, "b.csv", s"id,amount\n1,11\n2,20\n3,30\n${if (clean) "" else "4,many\n"}")
      new Cell(
        of,
        seq = 2,
        intoSilver(of),
        intoSilver(of),
        _ => Seq(("1", "11", false), ("2", "20", false), ("3", "30", false)),
        _ => all("COMMITTED", 2),
        "amount",
        apart = if (clean) 0 else 1,
        notApplied = Some((1L, 0L))
      )

    case Kind.Reconciled | Kind.ReconciledBeforeARun =>
      val id = newSourceId()
      val name = s"killed_${tables.incrementAndGet()}"
      asOwner { c =>
        execute(
          c,
          s"CREATE TABLE $name (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
        )
        Seq(1 -> "a", 2 -> "b", 3 -> "c").foreach { case (row, value) =>
          execute(c, s"INSERT INTO $name VALUES ($row, '$value', now() - interval '1 hour')")
        }
      }
      val of = files.tableSource(
        id,
        s"public.$name",
        files.connection("sales_ro", pg.password("sales_ro"), url = pg.jdbcUrl("sales")),
        load = "{ mode: incremental, watermark: { column: updated_at, safety_margin: 60s } }",
        silver = Seq("id"),
        more = "deletes: { strategy: key_reconciliation }"
      )
      ingested(launch(of, reading()))
      ingested(toSilver(of))
      asOwner(execute(_, s"DELETE FROM $name WHERE id = 2"))
      def has(marked: Boolean) = Seq(("1", "a", false), ("2", "b", marked), ("3", "c", false))
      if (kind == Kind.Reconciled)
        new Cell(
          of,
          seq = 2,
          reconciling(of),
          reconciling(of),
          _ => has(marked = true),
          // A reconciliation that the invocation runs again is its own, at the clock of then,
          // and ends it; one that it commits as it was written is followed by one more.
          {
            case Finish.RolledForward => all("COMMITTED", 3)
            case Finish.Replayed | Finish.LeftToItsKind => all("COMMITTED", 2)
          },
          "name",
          apart = 0,
          again = Some(
            s"reconciled the deletes of the source by the batch ${app(of)}#2: 2 keys of the " +
              "source read, 1 row of Silver marked deleted or brought back"
          )
        )
      else
        new Cell(
          of,
          seq = 2,
          reconciling(of),
          intoSilver(of),
          finish => has(marked = finish != Finish.LeftToItsKind),
          {
            case Finish.LeftToItsKind => Seq(1L -> "COMMITTED", 2L -> "ABANDONED")
            case Finish.Replayed | Finish.RolledForward => all("COMMITTED", 2)
          },
          "name",
          apart = 0
        )
  }

  /**
   * A table of one source, made by a batch, and then given another partitioning by the
   * configuration of the deployment, with the state of the source in Silver reset: the next run
   * makes the rows again in four commits, as in the matrix (`SilverFaultMatrixSpec`). One has
   * the table say no statistics of the column that it is to be partitioned by, one writes every
   * row of the table again with the partitioning of now, one has the table say the statistics
   * of the column that it was partitioned by, and then comes that of its rows.
   */
  private def repartitioning(): Cell = {
    val was = deployedSource()
    intoBronze(was, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(was))
    val of = deployedSource(id = was.id, partitionBy = "[id]")
    actions.resetSilver(of, versionOf(of), asked) shouldBe a[OperatorActions.Outcome.Done]
    new Cell(
      of,
      seq = 2,
      intoSilver(of),
      intoSilver(of),
      _ => Seq(("1", "10", false), ("2", "20", false)),
      _ => all("COMMITTED", 2),
      "amount",
      apart = 0,
      others = () => (partitioningOf(of) shouldBe Seq("id")): Unit
    )
  }

  // ---------------------------------------------------------------------------------------------
  // What a cell asks
  // ---------------------------------------------------------------------------------------------

  /** The rows of Silver of a source: its key, a value of it, and whether the row is marked. */
  private def rowsOf(of: Source, value: String): Seq[Row] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(col(EngineColumns.SourceId) === of.id.value)
      .select(col("id").cast("string"), col(value).cast("string"), col(EngineColumns.IsDeleted))
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), row.getBoolean(2)))
      .sorted

  private def quarantined(of: Source): Long =
    if (!isThere(silverQuarantine(of))) 0L
    else spark.read.format("delta").load(silverQuarantine(of).uri).count()

  /**
   * Kills a process that is in the middle of the batch of the cell, as a deployment loses one,
   * and starts the command after it: that invocation ends in 0, ends the run that died as
   * `ABANDONED`, and finishes the batch as `finish` says, which it says too.
   *
   * @param planner the run that planned the batch, where a run before the process did; none,
   *   where the process did
   */
  private def killedAndRunAgain(
      cell: Cell,
      process: CommandProcess,
      finish: Finish,
      planner: Option[RunId] = None
  ): Unit = {
    // As a run in the middle of its batch leaves it: running, its lease held, its batch planned.
    val dead = holderOfSilver(cell.source).value
    runOf(dead).status shouldBe RunStatus.Running
    batchOf(cell.batch).status shouldBe BatchStatus.Planned
    batchOf(cell.batch).plannedBy shouldBe planner.getOrElse(dead)

    process.signal("KILL")
    process.await(30.seconds).exit shouldBe KilledBySignal
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(cell.source.id, Layer.Silver).value
      ) shouldBe 1: Unit
    }

    val again = CommandProcess.start(cell.after, files.newLog(), Heap).await(3.minutes)
    withClue(again.log)(again.exit shouldBe Main.Exit.Ok)

    // The batch is finished by the next invocation as the table of Silver says, and it says so.
    val record = batchOf(cell.batch)
    record.plannedBy shouldBe planner.getOrElse(dead)
    runOf(dead).status shouldBe RunStatus.Abandoned
    finish match {
      case Finish.Replayed =>
        record.committedBy.value should not be dead
        again.log should include(cell.saidAgain)
      case Finish.RolledForward =>
        record.committedBy.value should not be dead
        again.log should include(
          s"committed the batch ${cell.batch}, which a run before it had written and not committed"
        )
      case Finish.LeftToItsKind =>
        record.abandoned.value.by.value should not be dead
        again.log should include(
          s"gave up the batch ${cell.batch}, with nothing of it written, and ended well"
        )
    }
    cell.notApplied.foreach { case (all, late) =>
      val counts = runOf(record.committedBy.value).counts
      (counts.rowsNotApplied, counts.rowsLate) shouldBe ((Some(all), Some(late)))
    }
    statuses(cell.source) shouldBe cell.sequence(finish)
    holderOfSilver(cell.source) shouldBe None

    rowsOf(cell.source, cell.value) shouldBe cell.rows(finish)
    quarantined(cell.source) shouldBe cell.apart
    cell.others()
    assertLedger(cell.source)
  }

  /** The command of a cell, held at a point of the engine by the launcher of the tests. */
  private def killedAt(kind: Kind, point: FaultPoint): Unit = {
    val cell = cellOf(kind)
    val held = CommandProcess.start(
      Seq("--hold", point.name, "--") ++ cell.killed,
      files.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    held.awaitPrinted(HeldMain.heldAt(point), HoldWithin)
    killedAndRunAgain(cell, held, finishAt(kind, recoveryAt(point)))
  }

  // ---------------------------------------------------------------------------------------------
  // Inside a commit: held there by the LogStore's own wait at the point
  // ---------------------------------------------------------------------------------------------

  private lazy val coordinationStore = new PostgresCoordinationStore(coordination)
  private lazy val localFs = FileSystem.getLocal(new Configuration())

  override def afterAll(): Unit =
    try coordinationStore.close()
    finally super.afterAll()

  /**
   * What the commit of a version of a table has left, seen from outside the process: whether the
   * coordination database has its entry, and whether it is complete; and whether its file is in
   * the log of the table.
   */
  private def leftOf(uri: String, version: Long): (Option[Boolean], Boolean) = {
    val entry = coordinationStore.entry(keyOf(uri), version)
    val file = Paths.get(URI.create(uri)).resolve("_delta_log").resolve(f"$version%020d.json")
    (entry.map(_.complete), Files.exists(file))
  }

  /** The key that a table is coordinated under, which the LogStore names it by. */
  private def keyOf(uri: String): TableUri = TableIdentity.of(new HadoopPath(uri), localFs)

  /**
   * The command of a cell, whose first commit to `table` is that of `version`, held inside it at
   * `point` by a wait of the LogStore that the launcher of the tests gives it for the commits of
   * that table alone, and killed there once the process has said that it waits in a commit of
   * the table and the commit has left what a writer there leaves. What the run commits to
   * another table before it, as to its staging, waits for nothing.
   *
   * @param after how many commits the run makes to `table` before the one that it is held in,
   *   which wait for nothing either: `version` is then that of the commit after them
   */
  private def killedInside(
      cell: Cell,
      table: TableLocation,
      version: Long,
      point: LogPoint,
      finish: Finish,
      planner: Option[RunId] = None,
      after: Int = 0
  ): Unit = {
    val process = CommandProcess.start(
      Seq("--wait-in", point.key, "--of", table.uri, "--after", after.toString, "--") ++
        cell.killed,
      files.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(HeldMain.waitingIn(point, keyOf(table.uri)), HoldWithin)
    // The batch that the process is in keeps its rows the way of its deployment.
    val planned = statuses(cell.source).last._1
    withClue(s"the batch $planned of ${cell.source.id}: ")(
      SilverPlan.keepsOf(batch(cell.source, planned).plan) shouldBe
        Right(if (everyBatchStaged) SilverPlan.Keeps.Staged else SilverPlan.Keeps.Local)
    )
    withClue(s"the commit of version $version of ${table.uri} at ${point.key}: ")(
      leftOf(table.uri, version) shouldBe leftAt(point)
    )
    killedAndRunAgain(cell, process, finish, planner)
  }

  private val everyPoint = sys.env.get(EveryPoint).contains("1")

  /** A cell of every build, or one of the workflow that runs them all. */
  private def cell(name: String, inEveryBuild: Boolean, tags: Tag*)(body: => Unit): Unit =
    if (everyPoint || inEveryBuild) test(name, tags: _*)(body)
    else ignore(s"$name (with $EveryPoint=1)", tags: _*)(body)

  for ((kind, points) <- Killed; point <- points) {
    val finish = finishAt(kind, recoveryAt(point))
    cell(
      s"${kind.name}: its command killed with -9 at $point ${finish.left}",
      InEveryBuild.contains(kind -> point)
    )(killedAt(kind, point))
  }

  // Inside a commit, in a deployment of each way: a batch that stages its rows commits them to
  // its staging before anything else, and one that keeps them on the disks of its run commits
  // to no table before the one of its cell.
  for ((kept, staged) <- Ways; point <- LogPoint.All) {
    val finish = finishAt(Kind.Range, recoveryInside(LogTable.Bronze, point))
    cell(
      s"${Kind.Range.name}, $kept: its command killed with -9 at $point of its commit to " +
        s"Silver ${finish.left}",
      InEveryBuildInside.contains(point)
    )(keeping(staged) {
      // No row set apart: the first commit of the run to its table of Silver is the merge.
      val ranged = cellOf(Kind.Range, clean = true)
      val table = silver(ranged.source)
      killedInside(ranged, table, versionAt(table) + 1, point, finish)
    })
  }

  for ((kept, staged) <- Ways)
    cell(
      s"${Kind.Range.name}, $kept: its command killed with -9 at ${LogPoint.AfterInsert} of " +
        s"its commit to its quarantine ${Finish.Replayed.left}",
      inEveryBuild = false
    )(keeping(staged) {
      // A row set apart: the run makes the quarantine of Silver, by the first commit to it.
      val ranged = cellOf(Kind.Range)
      recoveryInside(LogTable.Quarantine, LogPoint.AfterInsert) shouldBe Recovery.Replay
      killedInside(
        ranged,
        silverQuarantine(ranged.source),
        0L,
        LogPoint.AfterInsert,
        Finish.Replayed
      )
    })

  /** The run that each commit of a table says, from a version on, in their order. */
  private def runsFrom(table: TableLocation, version: Long): Seq[RunId] =
    DeltaLog.forTable(spark, table.uri).getChanges(version).toSeq.map { case (at, ofTheCommit) =>
      ofTheCommit
        .collectFirst { case info: CommitInfo => info.userMetadata }
        .flatten
        .flatMap(CommitMetadata.runOf)
        .getOrElse(fail(s"the commit of version $at of ${table.uri} names no run"))
    }

  /**
   * The command of a rebuild that gives its table another partitioning, killed inside one of
   * its four commits, and the command after it: the table ends partitioned as the configuration
   * says, saying the statistics of the column that it was partitioned by and not of the one
   * that it is, with each of the four commits once. Those before the one that the process was
   * killed in are of its run, and so is that one where it was durable; the others are of the
   * run after it.
   *
   * @param commit which of the four, from 1: the commit of the rows is the fourth
   */
  private def killedInsideARepartitioning(commit: Int, point: LogPoint, finish: Finish): Unit = {
    val rebuilt = repartitioning()
    val table = silver(rebuilt.source)
    val first = versionAt(table)

    killedInside(rebuilt, table, first + commit, point, finish, after = commit - 1)

    val record = batchOf(rebuilt.batch)
    val (dead, next) = (record.plannedBy, record.committedBy.value)
    val ofTheDead = if (point == LogPoint.BeforeInsert) commit - 1 else commit
    (versionAt(table) shouldBe first + 4): Unit
    operationsFrom(rebuilt.source, first + 1) shouldBe
      Seq("SET TBLPROPERTIES", "WRITE", "SET TBLPROPERTIES", "WRITE")
    runsFrom(table, first + 1) shouldBe Seq.fill(ofTheDead)(dead) ++ Seq.fill(4 - ofTheDead)(next)
    record.tableChanges shouldBe Some(repartitioningChanges(rebuilt.source, first))
    partitioningOf(rebuilt.source) shouldBe Seq("id")
    statisticsOf(rebuilt.source) should contain(TableShape.statisticsName(EngineColumns.SourceId))
    (statisticsOf(rebuilt.source) should not contain TableShape.statisticsName("id")): Unit
  }

  // The three commits before that of the rows are none of the batch: killed in one of them,
  // durable or not, the run leaves a batch that its table does not have, and the next run makes
  // what is left of them and then the batch, on the table as the commit left it.
  for (
    (kept, staged) <- Ways;
    commit <- BeforeItsRows;
    point <- Seq(LogPoint.BeforeInsert, LogPoint.AfterInsert)
  )
    cell(
      s"a rebuild that gives its table another partitioning, $kept: its command killed with " +
        s"-9 at $point of ${commit.name} ${Finish.Replayed.left}",
      inEveryBuild = false
    )(keeping(staged)(killedInsideARepartitioning(commit.version, point, Finish.Replayed)))

  // The commit of its rows comes after the table has its partitioning and says its statistics:
  // it is as that of any rebuild of the table of one source.
  for ((kept, staged) <- Ways; point <- Seq(LogPoint.BeforeInsert, LogPoint.AfterInsert)) {
    val finish = finishAt(Kind.Whole, recoveryInside(LogTable.Bronze, point))
    cell(
      s"a rebuild that gives its table another partitioning, $kept: its command killed with " +
        s"-9 at $point of the commit of its rows ${finish.left}",
      inEveryBuild = false
    )(keeping(staged)(killedInsideARepartitioning(4, point, finish)))
  }

  // ---------------------------------------------------------------------------------------------
  // The staging (P10.12), in a deployment whose batches stage their rows: a job of its own in the
  // workflow, by their tag
  // ---------------------------------------------------------------------------------------------

  private def staging(of: Source): TableLocation =
    locator.locate(Staging.table(of.id, Layer.Silver))

  /** The last version of the staging of a source; -1, where it has no table. */
  private def stagingVersion(of: Source): Long =
    if (!isThere(staging(of))) -1L else versionAt(staging(of))

  /**
   * The runs that staged the rows of batch `seq` of a source, by the commits of its staging that
   * carry the number of the batch, and what each says of the run that made it.
   */
  private def stagedBy(of: Source, seq: Long): Seq[RunId] =
    DeltaLog
      .forTable(spark, staging(of).uri)
      .getChanges(0L)
      .toSeq
      .map(_._2)
      .filter(_.exists {
        case txn: SetTransaction => txn.appId == app(of).value && txn.version == seq
        case _ => false
      })
      .map { ofTheCommit =>
        ofTheCommit
          .collectFirst { case info: CommitInfo => info.userMetadata }
          .flatten
          .flatMap(CommitMetadata.runOf)
          .getOrElse(fail(s"a commit of the staging of ${of.id} names no run"))
      }

  /** The staging of a source holds no row, and no file of one, whatever its log says. */
  private def emptyAndDeleted(of: Source): Unit = {
    spark.read.format("delta").load(staging(of).uri).count() shouldBe 0L
    Using.resource(Files.list(Paths.get(URI.create(staging(of).uri)))) {
      _.iterator.asScala.map(_.getFileName.toString).filterNot(_.startsWith("_")).toSeq
    } shouldBe empty: Unit
  }

  /** A cell of the staging. */
  private def stagedCell(name: String, inEveryBuild: Boolean = false)(body: => Unit): Unit =
    cell(name, inEveryBuild, StagedCells)(keeping(staged = true)(body))

  // Killed inside the commit that stages the rows: where it was not durable, the next run makes
  // them again of Bronze, and its VACUUM deletes the files that the killed one left with no
  // commit; where it was seen, the next run finishes the batch with them, and reads nothing of
  // Bronze. Its table of Silver has no batch either way: it is run again.
  for (
    kind <- Seq(Kind.Whole, Kind.Range);
    point <- Seq(LogPoint.BeforeInsert, LogPoint.AfterPublish)
  )
    stagedCell(
      s"${kind.name}, its rows staged: its command killed with -9 at $point of the commit that " +
        s"stages them ${Finish.Replayed.left}",
      inEveryBuild = kind == Kind.Range && point == LogPoint.AfterPublish
    ) {
      val cell = cellOf(kind)
      val table = staging(cell.source)
      killedInside(cell, table, stagingVersion(cell.source) + 1, point, Finish.Replayed)
      val record = batchOf(cell.batch)
      stagedBy(cell.source, cell.seq) shouldBe Seq(
        if (point == LogPoint.BeforeInsert) record.committedBy.value else record.plannedBy
      )
      emptyAndDeleted(cell.source)
    }

  // A command that finds the rows of a batch staged by a run before it, killed inside its first
  // commit to the staging, the one that empties it once the rows are in Silver: the next run
  // commits the batch, and empties the staging as the commit left it.
  stagedCell(
    s"${Kind.Range.name}, its rows staged by a run before: its command killed with -9 at " +
      s"${LogPoint.AfterPublish} of the commit that empties its staging " +
      Finish.RolledForward.left
  ) {
    val cell = cellOf(Kind.Range)
    dies(cell.source, FaultPoint.AfterRead)
    val planner = batchOf(cell.batch).plannedBy
    val table = staging(cell.source)
    killedInside(
      cell,
      table,
      stagingVersion(cell.source) + 1,
      LogPoint.AfterPublish,
      Finish.RolledForward,
      Some(planner)
    )
    stagedBy(cell.source, cell.seq) shouldBe Seq(planner)
    emptyAndDeleted(cell.source)
  }

  // abandon-batch killed inside the commit that empties the staging, durable and not seen: no
  // run finishes the batch, and says the way on; asked again, the action gives it up.
  stagedCell(
    s"${Kind.Range.name}, its rows staged: abandon-batch killed with -9 at " +
      s"${LogPoint.AfterInsert} of the commit that empties the staging, and asked again"
  ) {
    val cell = cellOf(Kind.Range)
    dies(cell.source, FaultPoint.AfterRead)
    val table = staging(cell.source)
    val version = stagingVersion(cell.source) + 1
    val abandon = ("abandon-batch" +: files.arguments(cell.source, profileOfTheCell).tail) ++
      Seq("--batch", cell.seq.toString, "--reason", "its staging", "--layer", "silver")
    val process = CommandProcess.start(
      Seq("--wait-in", LogPoint.AfterInsert.key, "--of", table.uri, "--") ++ abandon,
      files.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(HeldMain.waitingIn(LogPoint.AfterInsert, keyOf(table.uri)), HoldWithin)
    val dead = holderOfSilver(cell.source).value
    runOf(dead).start.kind shouldBe RunKind.Abandon
    withClue(s"the commit of version $version of ${table.uri}: ")(
      leftOf(table.uri, version) shouldBe leftAt(LogPoint.AfterInsert)
    )
    process.signal("KILL")
    process.await(30.seconds).exit shouldBe KilledBySignal
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(cell.source.id, Layer.Silver).value
      ) shouldBe 1: Unit
    }

    val refused = CommandProcess.start(cell.after, files.newLog(), Heap).await(3.minutes)
    withClue(refused.log)(refused.exit shouldBe Main.Exit.Permanent)
    refused.log should include(
      s"the rows that ${cell.batch} staged at ${table.uri} cannot be used"
    )
    runOf(dead).status shouldBe RunStatus.Abandoned
    batchOf(cell.batch).status shouldBe BatchStatus.Planned

    val again = CommandProcess.start(abandon, files.newLog(), Heap).await(3.minutes)
    withClue(again.log)(again.exit shouldBe Main.Exit.Ok)
    again.log should include(s"The batch ${cell.batch} was given up by the run")
    val next = CommandProcess.start(cell.after, files.newLog(), Heap).await(3.minutes)
    withClue(next.log)(next.exit shouldBe Main.Exit.Ok)
    statuses(cell.source) shouldBe
      Seq(1L -> "COMMITTED", 2L -> "ABANDONED", 3L -> "COMMITTED")
    rowsOf(cell.source, cell.value) shouldBe cell.rows(Finish.Replayed)
    emptyAndDeleted(cell.source)
    assertLedger(cell.source)
  }
}

object KilledSilverRunSpec {

  /** The tag of the cells of the staging, which a job of the workflow runs apart. */
  val StagedCellsTag = "lakehouse.ingestion.it.silver.StagedCells"

  private object StagedCells extends Tag(StagedCellsTag)

  /**
   * The cells at a point of the engine: every point of a rebuild of the table of one source, of
   * a range and of a reconciliation that the next reconciliation finishes; and a point before
   * the rows are written and one after it, of a rebuild in a table of two sources and of a
   * reconciliation that a run into Silver comes after.
   */
  private val Killed: Seq[(Kind, Seq[FaultPoint])] = Seq(
    Kind.Whole -> Kind.Whole.points,
    Kind.Range -> Kind.Range.points,
    Kind.Reconciled -> Kind.Reconciled.points,
    Kind.Shared -> Seq(FaultPoint.AfterCounts, FaultPoint.AfterSilverCommit),
    Kind.ReconciledBeforeARun -> Seq(FaultPoint.AfterCounts, FaultPoint.AfterSilverCommit)
  )

  /**
   * The cells of every build: a range that is merged and not committed, which the next run rolls
   * forward, and a reconciliation that has read its keys and written nothing, which the next
   * reconciliation makes again.
   */
  private val InEveryBuild: Set[(Kind, FaultPoint)] = Set(
    Kind.Range -> FaultPoint.AfterSilverCommit,
    Kind.Reconciled -> FaultPoint.AfterCounts
  )

  /** The cell of every build inside a commit: a merge that is durable, and not published. */
  private val InEveryBuildInside: Set[LogPoint] = Set(LogPoint.AfterInsert)

  /** What a commit at a point leaves, as `leftOf` sees it: its entry, complete or not; its file. */
  private def leftAt(point: LogPoint): (Option[Boolean], Boolean) = point match {
    case LogPoint.BeforeInsert => (None, false)
    case LogPoint.AfterInsert => (Some(false), false)
    case LogPoint.AfterPublish => (Some(false), true)
  }

  /** The variable of the environment that runs every cell. */
  private val EveryPoint = "LAKEHOUSE_IT_KILL_EVERY_POINT"

  /**
   * How the batches of a deployment keep their rows, as a cell says it, and whether its profile
   * has every batch stage them.
   */
  private val Ways: Seq[(String, Boolean)] =
    Seq("its rows on the disks of its run" -> false, "its rows staged" -> true)

  /** A heap for each of the processes, which run one at a time, beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long a process is given to reach its point: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes

  /** What a JVM that SIGKILL ended exits with: 128 + 9. */
  private val KilledBySignal = 137
}
