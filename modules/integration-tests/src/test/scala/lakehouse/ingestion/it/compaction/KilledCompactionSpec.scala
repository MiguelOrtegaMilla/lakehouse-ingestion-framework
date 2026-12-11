package lakehouse.ingestion.it.compaction

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{ConfigVersion, Profile, RootUri, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.CompactionPoint
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.it.compaction.CompactionFaultMatrixSpec.{leftAt, leftInside, Kind, Left}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import lakehouse.ingestion.logstore.TableIdentity
import lakehouse.ingestion.logstore.coordination.{PostgresCoordinationStore, TableUri}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `compact`, killed with -9 at a fault point of its own or of the LogStore, in a
 * process of its own, and what comes after it (discovery §17, P11.8 f). The matrix of faults
 * (`CompactionFaultMatrixSpec`) has a compaction die in the JVM of the test; here the process
 * dies, with its connections, its session of Spark and its LogStore, as a deployment loses one,
 * and every command after it is a process of its own.
 *
 * '''A compaction that is killed gives up nothing''': the lease of its table, and, under them,
 * the leases of the sources that write what it compacts, stay held until they run out, which the
 * matrix in one JVM does not have. They are made to run out in the database, as in the other
 * suites of a killed command. Then the source goes on, by a run of this JVM, which is another
 * process than the one that was killed: into Bronze and, for a table of Silver, into Silver,
 * where it takes the lease that the compaction left over, and ends its run as abandoned. And
 * `compact` is run again, in a process of its own, which says what the one that was killed had
 * committed, found in the log of the table, or that it had committed nothing, and puts together
 * what there is. Each row is in the table once, nothing is held nor waited for, and the ledger
 * of the source holds.
 *
 * '''Inside its commit''', the process is held by the LogStore's own wait at the point, and
 * before it is killed the test sees from outside what the commit has left: its entry in the
 * coordination database, complete or not, and its file in the log of the table.
 *
 * '''Which cells.''' A cell takes two processes: every build runs two
 * (`InEveryBuild`, `InEveryBuildInside`), a compaction killed once it has committed under the
 * leases of its writers, and one of Bronze killed with its commit durable and not published.
 * Every cell is run with `LAKEHOUSE_IT_KILL_EVERY_POINT=1`, by the workflow *Kill at every
 * point*, and the others are reported as ignored without it.
 */
final class KilledCompactionSpec extends AnyFunSuite with Matchers with CompactionSuite {

  import KilledCompactionSpec._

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

  private def loaded(profile: Path): Profile =
    Profile.load("profile.yaml", new String(Files.readAllBytes(profile), UTF_8)).value.value

  // A compaction of Silver takes the leases of its writers once it has lost the attempts that
  // its profile gives it with none: at once, in a deployment that gives it none.
  private lazy val atOnce: Path =
    deployment.profileFile(compaction = Some("{ attempts_without_lease: 0 }"))
  private lazy val ofEachWay: Map[Boolean, Profile] =
    Map(false -> loaded(deployment.validProfile), true -> loaded(atOnce))
  private var leasesAtOnce = false

  private def profileOf(kind: Kind): Path =
    if (kind.how.underLeases) atOnce else deployment.validProfile

  // The runs of this JVM that make a cell ready are of the configuration of its deployment, as
  // its commands are.
  override protected def versionOf(source: Source): ConfigVersion =
    ConfigVersion.of(ofEachWay(leasesAtOnce), source)

  // ---------------------------------------------------------------------------------------------
  // A cell: a source of the deployment, with a table that has files to put together
  // ---------------------------------------------------------------------------------------------

  /** A source of CSV files with a table of Silver, written among those of the deployment. */
  private def intoBothLayers(): Source = {
    val id = newSourceId()
    Files.createDirectories(deployment.directoryOf(id))
    val path = id.value.replace('.', '/')
    val text =
      s"""id: $id
         |connector: { type: file, path: ${deployment.directoryOf(id).getFileName}, format: csv }
         |load: { mode: new_files }
         |keys: [id]
         |targets:
         |  bronze: { table: bronze/$path }
         |  silver: { table: silver/$path, partition_by: [_source_id] }
         |""".stripMargin
    Files.write(deployment.sources.resolve(s"$id.yaml"), text.getBytes(UTF_8))
    Source.load(s"$id.yaml", text).value.value
  }

  final private class Cell(val kind: Kind) {
    leasesAtOnce = kind.how.underLeases

    val source: Source = kind.layer match {
      case Layer.Bronze =>
        val orders = deployment.fileSource(newSourceId())
        toBronze(orders, "f1.csv", "id,amount\n1,10\n")
        toBronze(orders, "f2.csv", "id,amount\n2,20\n", later)
        toBronze(orders, "f3.csv", "id,amount\n3,30\n", laterStill)
        orders
      case Layer.Silver =>
        val ours = intoBothLayers()
        toBronze(ours, "a1.csv", "id,amount\n1,10\n2,20\n")
        ingested(toSilver(ours))
        toBronze(ours, "a2.csv", "id,amount\n3,30\n", later)
        ingested(toSilver(ours))
        ours
    }

    val table: TableLocation = kind.layer match {
      case Layer.Bronze => bronze(source)
      case Layer.Silver => silver(source)
    }

    /** The files that there are to put together, and the version that the table has them at. */
    val files: Int = filesOf(table)
    val before: Long = versionAt(table)

    private val ofTheSource = deployment.arguments(source, profileOf(kind)).tail

    /** The command line of the compaction of the cell. */
    val compact: Seq[String] = ("compact" +: ofTheSource) ++ (kind.layer match {
      case Layer.Bronze => Nil
      case Layer.Silver => Seq("--layer", "silver")
    })

    /** The source takes a batch more, of a key that it did not have: a file more in the table. */
    def goesOn(): Unit = kind.layer match {
      case Layer.Bronze => toBronze(source, "f4.csv", "id,amount\n4,40\n", muchLater): Unit
      case Layer.Silver =>
        toBronze(source, "a3.csv", "id,amount\n4,40\n", laterStill)
        ingested(toSilver(source)): Unit
    }

    def keys: Seq[String] = kind.layer match {
      case Layer.Bronze => rowsOf(source).map(_._1)
      case Layer.Silver => amountsOf(source).map(_._1)
    }

    /** The commit of a compaction of the kind that put together every file that there was. */
    def all: (Compaction, (Long, Long, Long)) = kind.how -> ((before + 1, files.toLong, 1L))
  }

  private def silverLease(of: Source): Leases.Lease =
    database.run(Leases.find(_, LeaseKey.of(of.id, Layer.Silver))).value

  /** A command of the deployment, in a process of its own, which ends well. */
  private def ok(command: Seq[String]): CommandProcess.Ended = {
    val ended = CommandProcess.start(command, deployment.newLog(), Heap).await(3.minutes)
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    ended
  }

  /** The last compaction of a table that ended well. */
  private def lastCompactionOf(table: TableLocation): RunId = asSuperuser { c =>
    val id = query(
      c,
      "SELECT run_id::text FROM control.ingestion_run WHERE compaction_lease_key = ? " +
        "AND status = 'SUCCEEDED' ORDER BY started_at DESC LIMIT 1",
      leaseOf(table).value
    ).head.head
    RunId.of(java.util.UUID.fromString(id)).value
  }

  /**
   * Kills a process that is in the middle of the compaction of a cell, as a deployment loses
   * one. What it held runs out; its source goes on; and `compact`, run again, ends in 0, says
   * what the one that was killed left, as `left` has it, and puts together what there is.
   *
   * @param withItsWriters whether the compaction held the lease of its source too when it was
   *   killed, which the run of the source that comes after then takes over
   */
  private def killedAndCompactedAgain(
      cell: Cell,
      process: CommandProcess,
      left: Left,
      withItsWriters: Boolean
  ): Unit = {
    // As a compaction in course leaves it: its run running, and the lease of its table held.
    val dead = holderOf(cell.table).value
    runOf(dead).status shouldBe RunStatus.Running
    withClue("the lease of its source: ") {
      (cell.kind.layer == Layer.Silver && holderOfSilver(cell.source).contains(dead)) shouldBe
        withItsWriters
    }

    process.signal("KILL")
    process.await(30.seconds).exit shouldBe KilledBySignal
    // It gave up nothing: what it held runs out.
    runsOut(leaseOf(cell.table))
    if (withItsWriters) runsOut(LeaseKey.of(cell.source.id, Layer.Silver))

    // The source goes on, with a batch of a key that it did not have: a file more in its table.
    cell.goesOn()
    if (withItsWriters) {
      // The run of the source took the lease that the compaction left over, and ended it as
      // abandoned: it looks for nothing, which is of the next compaction of the table.
      runOf(dead).status shouldBe RunStatus.Abandoned
      saidOf(dead) shouldBe None
    }

    val again = ok(cell.compact)

    val next = lastCompactionOf(cell.table)
    next should not be dead
    again.log should include(s"The run $next compacted ")
    // The run that was killed is ended as abandoned, and its row says nothing of what it did.
    val record = runOf(dead)
    record.status shouldBe RunStatus.Abandoned
    record.compaction shouldBe None
    left match {
      case Left.NotLooked =>
        record.compactionFrom shouldBe None
        saidOf(dead) shouldBe None
      case Left.Nothing =>
        record.compactionFrom shouldBe Some(cell.before)
        saidOf(dead).value shouldBe SaidOfTheDead(next.toString, None)
      case Left.Committed =>
        record.compactionFrom shouldBe Some(cell.before)
        saidOf(dead).value shouldBe SaidOfTheDead(next.toString, Some(cell.all))
    }
    // The next put together what there was: what the one that was killed left, one file or
    // every file that there was, and the file of the batch that came after it.
    val did = runOf(next).compaction.value
    val commit = did.commit.value
    did shouldBe cell.kind.how.copy(commit = Some(commit))
    (commit.filesRemoved, commit.filesAdded) shouldBe
      ((if (left == Left.Committed) 2L else cell.files + 1L, 1L))

    // Each row once, in one file, and nothing held nor waited for.
    filesOf(cell.table) shouldBe 1
    cell.keys shouldBe Seq("1", "2", "3", "4")
    holderOf(cell.table) shouldBe None
    if (cell.kind.layer == Layer.Silver) {
      val lease = silverLease(cell.source)
      (lease.holder, lease.awaited) shouldBe ((None, None))
    }
    assertLedger(cell.source)
  }

  /** The compaction of a cell, held at a point of its own by the launcher of the tests. */
  private def killedAt(kind: Kind, point: CompactionPoint): Unit = {
    val cell = new Cell(kind)
    val held = CommandProcess.start(
      Seq("--hold", point.name, "--") ++ cell.compact,
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    held.awaitPrinted(HeldMain.heldAt(point), HoldWithin)
    killedAndCompactedAgain(
      cell,
      held,
      leftAt(point),
      withItsWriters = kind.how.underLeases && point != CompactionPoint.WithItsLease
    )
  }

  // ---------------------------------------------------------------------------------------------
  // Inside its commit: held there by the LogStore's own wait at the point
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
   * The compaction of a cell held inside its commit, at `point`, by a wait of the LogStore that
   * the launcher of the tests gives it for the commits of its table alone, and killed there once
   * the process has said that it waits and the commit has left what a writer there leaves.
   */
  private def killedInside(kind: Kind, point: LogPoint): Unit = {
    val cell = new Cell(kind)
    val process = CommandProcess.start(
      Seq("--wait-in", point.key, "--of", cell.table.uri, "--") ++ cell.compact,
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(HeldMain.waitingIn(point, keyOf(cell.table.uri)), HoldWithin)
    withClue(s"the commit of the compaction at ${point.key}: ") {
      leftOf(cell.table.uri, cell.before + 1) shouldBe leftBy(point)
    }
    killedAndCompactedAgain(cell, process, leftInside(point), withItsWriters = kind.how.underLeases)
  }

  private val everyPoint = sys.env.get(EveryPoint).contains("1")

  private def cell(name: String, inEveryBuild: Boolean)(body: => Unit): Unit =
    if (everyPoint || inEveryBuild) test(name)(body)
    else ignore(s"$name (with $EveryPoint=1)")(body)

  for (kind <- Kind.All; point <- kind.points)
    cell(
      s"${kind.name}: compact killed with -9 at $point ${leftAt(point).said}",
      InEveryBuild.contains(kind -> point)
    )(killedAt(kind, point))

  // A partition of Silver with no lease of a writer commits as a table of Bronze does.
  for (kind <- Seq(Kind.Bronze, Kind.UnderLeases); point <- LogPoint.All)
    cell(
      s"${kind.name}: compact killed with -9 at $point of its commit ${leftInside(point).said}",
      InEveryBuildInside.contains(kind -> point)
    )(killedInside(kind, point))
}

object KilledCompactionSpec {

  /**
   * The cell of every build at a point of the compaction: killed once it has committed, with
   * the lease of its table and that of its source in its hands.
   */
  private val InEveryBuild: Set[(Kind, CompactionPoint)] = Set(
    Kind.UnderLeases -> CompactionPoint.AfterItsCommit
  )

  /** The cell of every build inside a commit: one of Bronze that is durable, not published. */
  private val InEveryBuildInside: Set[(Kind, LogPoint)] = Set(
    Kind.Bronze -> LogPoint.AfterInsert
  )

  /** What a commit at a point leaves, as `leftOf` sees it: its entry, complete or not; its file. */
  private def leftBy(point: LogPoint): (Option[Boolean], Boolean) = point match {
    case LogPoint.BeforeInsert => (None, false)
    case LogPoint.AfterInsert => (Some(false), false)
    case LogPoint.AfterPublish => (Some(false), true)
  }

  /** The variable of the environment that runs every cell. */
  private val EveryPoint = "LAKEHOUSE_IT_KILL_EVERY_POINT"

  /** A heap for each of the processes, which run one at a time, beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long a process is given to reach its point: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes

  /** What a JVM that SIGKILL ended exits with: 128 + 9. */
  private val KilledBySignal = 137
}
