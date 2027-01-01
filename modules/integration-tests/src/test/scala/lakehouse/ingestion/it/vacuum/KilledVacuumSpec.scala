package lakehouse.ingestion.it.vacuum

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{ConfigVersion, Profile, RootUri, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.VacuumPoint
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import lakehouse.ingestion.it.vacuum.VacuumFaultMatrixSpec.{leftAt, leftInside, ofCommit, Left}
import lakehouse.ingestion.logstore.TableIdentity
import lakehouse.ingestion.logstore.coordination.{PostgresCoordinationStore, TableUri}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `vacuum`, killed with -9 at a fault point of its own or of the LogStore, in a
 * process of its own, and what comes after it (ADR-0034; discovery §17, P12.3 e). The matrix of
 * faults (`VacuumFaultMatrixSpec`) has a vacuum die in the JVM of the test; here the process
 * dies, with its connections, its session of Spark and its LogStore, as a deployment loses one,
 * and every vacuum after it is a process of its own.
 *
 * '''A vacuum that is killed gives up nothing''': the lease of its table stays held until it
 * runs out, and is made to run out in the database, as in the other suites of a killed command.
 * Then the source goes on, by a run of this JVM, which is another process than the one that was
 * killed; and `vacuum` is run again, in a process of its own, which says what the commits of
 * the one that was killed say, found in the log of the table, or that it made none, and deletes
 * what is left. Each row is in the table once, read from the files that the table names,
 * nothing is held, and the ledger of the source holds.
 *
 * '''Inside a commit''', the process is held by the LogStore's own wait at the point, and
 * before it is killed the test sees from outside what the commit has left: its entry in the
 * coordination database, complete or not, and its file in the log of the table. A vacuum
 * commits twice, and deletes between the two: inside the second, the files that the table had
 * no longer are gone from the disk, and the log has nothing of it but that it started.
 *
 * '''Which cells.''' A cell takes two processes: every build runs one (`InEveryBuild`), a
 * vacuum killed with its files deleted and the commit of its end not made, which is the state
 * that a vacuum alone leaves. Every cell is run with `LAKEHOUSE_IT_KILL_EVERY_POINT=1`, by the
 * workflow *Kill at every point*, and the others are reported as ignored without it.
 */
final class KilledVacuumSpec extends AnyFunSuite with Matchers with VacuumSuite {

  import KilledVacuumSpec._

  // A cell is two processes, each the start of a JVM and of Spark.
  override protected def cellTimeLimit: FiniteDuration = 6.minutes

  private val muchLater = laterStill.plusSeconds(60)

  // The lake that the suite reads and writes is the one of the processes.
  private lazy val deployment = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri =
    RootUri.parse(deployment.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = deployment.landing

  // Each cell ends with the ledger of its source.
  override protected def asksTheLedgerItself: Boolean = true

  // A deployment whose margin is below what the tables of the cells keep their files for.
  private lazy val profileFile: Path =
    deployment.profileFile(vacuum = Some(s"{ guard_margin: ${GuardMargin.toSeconds}s }"))
  private lazy val ofTheDeployment: Profile =
    Profile.load("profile.yaml", new String(Files.readAllBytes(profileFile), UTF_8)).value.value

  // The runs of this JVM that make a cell ready are of the configuration of its deployment, as
  // its commands are.
  override protected def versionOf(source: Source): ConfigVersion =
    ConfigVersion.of(ofTheDeployment, source)

  /**
   * A table of Bronze of the deployment with three files that it has no longer, old enough.
   *
   * @param saved whether the table has the state of its sequence saved already (ADR-0037 §2),
   *   so that the vacuum makes the two commits of its `VACUUM` and no other
   */
  final private class Cell(saved: Boolean = false) {

    val source: Source = deployment.fileSource(newSourceId())
    toBronze(source, "f1.csv", "id,amount\n1,10\n")
    toBronze(source, "f2.csv", "id,amount\n2,20\n", later)
    toBronze(source, "f3.csv", "id,amount\n3,30\n", laterStill)

    val table: TableLocation = bronze(source)
    keeps(table, KeepsFor)
    compacted(compact(source, Layer.Bronze)).compaction.value.commit.value.filesRemoved shouldBe 3
    if (saved) stateSaved(source)
    oldEnough(table, Gone)

    /** The version that the table has when the vacuum looks at it. */
    val before: Long = versionAt(table)

    /** The command line of the vacuum of the cell. */
    val vacuum: Seq[String] = "vacuum" +: deployment.arguments(source, profileFile).tail

    /** The source takes a batch more: a row more in the table, and a file more. */
    def goesOn(): Unit = toBronze(source, "f4.csv", "id,amount\n4,40\n", muchLater): Unit

    def keys: Seq[String] = rowsOf(source).map(_._1)
  }

  /** A command of the deployment, in a process of its own, which ends well. */
  private def ok(command: Seq[String]): CommandProcess.Ended = {
    val ended = CommandProcess.start(command, deployment.newLog(), Heap).await(3.minutes)
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    ended
  }

  /** The last vacuum of a table that ended well. */
  private def lastVacuumOf(table: TableLocation): RunId = asSuperuser { c =>
    val id = query(
      c,
      "SELECT run_id::text FROM control.ingestion_run WHERE vacuum_lease_key = ? " +
        "AND status = 'SUCCEEDED' ORDER BY started_at DESC LIMIT 1",
      leaseOf(table).value
    ).head.head
    RunId.of(java.util.UUID.fromString(id)).value
  }

  /**
   * Kills a process that is in the middle of the vacuum of a cell, as a deployment loses one.
   * What it held runs out; its source goes on; and `vacuum`, run again, ends in 0, says what
   * the one that was killed left, as `left` has it, and deletes what there is to delete.
   */
  private def killedAndVacuumedAgain(cell: Cell, process: CommandProcess, left: Left): Unit = {
    // As a vacuum in course leaves it: its run running, and the lease of its table held.
    val dead = holderOf(cell.table).value
    runOf(dead).status shouldBe RunStatus.Running
    // What it has deleted by now: nothing, or every file that the table has no longer.
    dataFilesIn(cell.table) should have size (if (left.deleted) 1L else Gone + 1L)

    process.signal("KILL")
    process.await(30.seconds).exit shouldBe KilledBySignal
    // It gave up nothing: what it held runs out.
    runsOut(leaseOf(cell.table))

    // The source goes on, with a batch of a key that it did not have: its rows are read from
    // the files that the table names, whatever the vacuum deleted.
    cell.goesOn()
    cell.keys shouldBe Seq("1", "2", "3", "4")

    val again = ok(cell.vacuum)

    val next = lastVacuumOf(cell.table)
    next should not be dead
    again.log should include(
      if (left.deleted) s"The run $next found nothing to delete in " else s"The run $next vacuumed "
    )
    // The run that was killed is ended as abandoned, and its row says nothing of what it did:
    // what the next found of it in the log of the table is in a row of its own, which is what
    // the views read. The line of the log that says it is held where the log of a vacuum is
    // read (`VacuumSpec`): these processes log as the tests do, and not at INFO.
    val record = runOf(dead)
    (record.status, record.vacuum) shouldBe ((RunStatus.Abandoned, None))
    left match {
      case Left.NotLooked =>
        record.vacuumFrom shouldBe None
        vacuumFoundOf(dead) shouldBe None
      case looked =>
        record.vacuumFrom shouldBe Some(cell.before)
        vacuumFoundOf(dead) shouldBe Some(next -> looked.found(Gone))
    }
    // The next deleted what the one that was killed left: every file that the table had no
    // longer, or none; never the file of the batch that came after, which the table has.
    val did = runOf(next).vacuum.value
    val toDelete = if (left.deleted) 0L else Gone
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((toDelete, toDelete))
    vacuumsIn(cell.table).map(_._2) shouldBe left.commits ++ Seq("VACUUM START", "VACUUM END")

    // Each row once, in the two files that the table has, and nothing held.
    dataFilesIn(cell.table) should have size 2
    cell.keys shouldBe Seq("1", "2", "3", "4")
    holderOf(cell.table) shouldBe None
    assertLedger(cell.source)
  }

  /** The vacuum of a cell, held at a point of its own by the launcher of the tests. */
  private def killedAt(point: VacuumPoint): Unit = {
    val cell = new Cell
    val held = CommandProcess.start(
      Seq("--hold-vacuum", point.name, "--") ++ cell.vacuum,
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    held.awaitPrinted(HeldMain.heldAt(point), HoldWithin)
    killedAndVacuumedAgain(cell, held, leftAt(point))
  }

  // ---------------------------------------------------------------------------------------------
  // Inside one of its commits: held there by the LogStore's own wait at the point
  // ---------------------------------------------------------------------------------------------

  private lazy val coordinationStore = new PostgresCoordinationStore(coordination)
  private lazy val localFs = FileSystem.getLocal(new Configuration())

  override def afterAll(): Unit =
    try coordinationStore.close()
    finally super.afterAll()

  /** The key that a table is coordinated under, which the LogStore names it by. */
  private def keyOf(uri: String): TableUri = TableIdentity.of(new HadoopPath(uri), localFs)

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

  /**
   * The vacuum of a cell held inside one of its commits, at `point`, by a wait of the LogStore
   * that the launcher of the tests gives it for the commits of its table alone, the first of
   * them or the one after it, and killed there once the process has said that it waits and the
   * commit has left what a writer there leaves.
   *
   * The table of the cell has the state of its sequence saved: the wait is counted by the
   * LogStore that delta-spark has of the table, which the commits of its `VACUUM` go through,
   * and the commit that saves a state goes through the one that Delta Kernel has, which counts
   * its own. A vacuum that dies with a state to save has its cell at `AfterItsStates`.
   *
   * @param commit the first, of its start, or the second, of its end
   */
  private def killedInside(commit: Int, point: LogPoint): Unit = {
    val cell = new Cell(saved = true)
    val process = CommandProcess.start(
      Seq(
        "--wait-in",
        point.key,
        "--of",
        cell.table.uri,
        "--after",
        (commit - 1).toString,
        "--"
      ) ++ cell.vacuum,
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(HeldMain.waitingIn(point, keyOf(cell.table.uri)), HoldWithin)
    withClue(s"the commit of the ${ofCommit(commit)} of the vacuum at ${point.key}: ") {
      leftOf(cell.table.uri, cell.before + commit) shouldBe leftBy(point)
    }
    // The commit of its start is whole by the time that it waits inside that of its end.
    if (commit == 2)
      leftOf(cell.table.uri, cell.before + 1) shouldBe ((Some(true), true))
    killedAndVacuumedAgain(cell, process, leftInside(commit, point))
  }

  private val everyPoint = sys.env.get(EveryPoint).contains("1")

  private def cell(name: String, inEveryBuild: Boolean)(body: => Unit): Unit =
    if (everyPoint || inEveryBuild) test(name)(body)
    else ignore(s"$name (with $EveryPoint=1)")(body)

  VacuumPoint.All.foreach { point =>
    cell(s"vacuum killed with -9 at $point ${leftAt(point).said}", inEveryBuild = false)(
      killedAt(point)
    )
  }

  for (commit <- Seq(1, 2); point <- LogPoint.All)
    cell(
      s"vacuum killed with -9 at $point of the commit of its ${ofCommit(commit)} " +
        leftInside(commit, point).said,
      InEveryBuild.contains(commit -> point)
    )(killedInside(commit, point))
}

object KilledVacuumSpec {

  /**
   * The cell of every build: killed inside the commit of its end, before it takes its version,
   * with every file that it was to delete gone and nothing in the log but its start.
   */
  private val InEveryBuild: Set[(Int, LogPoint)] = Set(2 -> LogPoint.BeforeInsert)

  /** What a commit at a point leaves, as `leftOf` sees it: its entry, complete or not; its file. */
  private def leftBy(point: LogPoint): (Option[Boolean], Boolean) = point match {
    case LogPoint.BeforeInsert => (None, false)
    case LogPoint.AfterInsert => (Some(false), false)
    case LogPoint.AfterPublish => (Some(false), true)
  }

  /**
   * For how long the tables of the cells keep a file, and the margin of the guard of their
   * deployment, below it: half the margin is what a process that has just started is given
   * from its look for the runs in flight to its `VACUUM`, and it looks again if it takes more.
   */
  private val KeepsFor = 6.seconds
  private val GuardMargin = 4.seconds

  /** The files that the table of a cell has no longer, and that a vacuum is to delete. */
  private val Gone = 3L

  /** The variable of the environment that runs every cell. */
  private val EveryPoint = "LAKEHOUSE_IT_KILL_EVERY_POINT"

  /** A heap for each of the processes, which run one at a time, beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long a process is given to reach its point: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes

  /** What a JVM that SIGKILL ended exits with: 128 + 9. */
  private val KilledBySignal = 137
}
