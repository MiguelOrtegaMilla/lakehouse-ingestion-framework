package lakehouse.ingestion.it.erasure

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{ConfigVersion, Profile, RootUri, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.ErasurePoint
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, TableIdentity}
import lakehouse.ingestion.logstore.coordination.{PostgresCoordinationStore, TableUri}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `erase`, killed with -9 at a fault point of its own or of the LogStore, in a
 * process of its own, and what comes after it (ADR-0035; discovery §17, P12.4 g). The matrix of
 * faults (`ErasureFaultMatrixSpec`) has an erasure die in the JVM of the test; here the process
 * dies, with its connections, its session of Spark and its LogStore, as a deployment loses one,
 * and the erasure that is asked for again is a process of its own.
 *
 * '''An erasure that is killed gives up nothing''': the lease of its source, those of its
 * tables and those of the sequences that write them stay held until they run out, and are made
 * to run out in the database, as in the other suites of a killed command. Then, in one of two
 * orders, the source goes on, by runs of this JVM, which is another process than the one that
 * was killed, and `erase` is run again with the same file of keys, in a process of its own: it
 * says what the commits of the one that was killed say, found in the log of each table that it
 * had looked at, and deletes what is left. No table has a row of the key, each has every other
 * row once, and nothing is held. The ledgers of the source are asked before the erasure, which
 * takes away rows that a batch counted, and not after it.
 *
 * '''Inside a commit''', the process is held by the LogStore's own wait at the point, and
 * before it is killed the test sees from outside what the commit has left: its entry in the
 * coordination database, complete or not, and its file in the log of the table. An erasure
 * commits once in each of its tables, one after another: inside its commit to one, the rows of
 * the key are gone from those before it.
 *
 * '''Which cells.''' A cell takes two processes: every build runs one (`InEveryBuild`), an
 * erasure killed with Silver deleted from and its commit to Bronze durable and not published,
 * which is the state that an erasure alone leaves. Every cell is run with
 * `LAKEHOUSE_IT_KILL_EVERY_POINT=1`, by the workflow *Kill at every point*, and the others are
 * reported as ignored without it.
 */
final class KilledErasureSpec extends AnyFunSuite with Matchers with ErasureSuite {

  import ErasureFaultMatrixSpec.{leftAt, leftInside}
  import ErasureSuite._
  import KilledErasureSpec._

  // A cell is two processes, each the start of a JVM and of Spark, and the runs of its source.
  override protected def cellTimeLimit: FiniteDuration = 8.minutes

  // The lake that the suite reads and writes is the one of the processes.
  private lazy val deployment = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri =
    RootUri.parse(deployment.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = deployment.landing

  private lazy val ofTheDeployment: Profile = Profile
    .load("profile.yaml", new String(Files.readAllBytes(deployment.validProfile), UTF_8))
    .value
    .value

  // The runs of this JVM that make a cell ready, and those that come after the process that
  // was killed, are of the configuration of its deployment, as its commands are.
  override protected def versionOf(source: Source): ConfigVersion =
    ConfigVersion.of(ofTheDeployment, source)

  /** The keys of an erasure of Anna, in a file, as the command is given them. */
  private lazy val keysOfAnna: Path =
    Files.write(Files.createTempFile(workDir, "keys-", ".csv"), s"id\n$Anna\n".getBytes(UTF_8))

  /** The command line of an erasure of Anna from a source of the deployment. */
  private def erasing(ours: Source): Seq[String] =
    ("erase" +: deployment.arguments(ours).tail) ++
      Seq("--keys-file", keysOfAnna.toString, "--reason", "the request 2026-118")

  /** The last erasure of a source that ended well. */
  private def lastErasureOf(ours: Source): RunId = asSuperuser { c =>
    val id = query(
      c,
      "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? " +
        "AND run_kind = 'erase' AND status = 'SUCCEEDED' ORDER BY started_at DESC LIMIT 1",
      ours.id.value
    ).head.head
    RunId.of(java.util.UUID.fromString(id)).value
  }

  /** `erase`, in a process of its own, which ends well: its run, and what it deleted. */
  private def erasedByAProcess(ours: Source): (RunId, Seq[Long]) = {
    val ended = CommandProcess.start(erasing(ours), deployment.newLog(), Heap).await(3.minutes)
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok)
    val run = lastErasureOf(ours)
    run -> saidIn(ours, run).map(_.value.deleted.delete.fold(0L)(_.rows))
  }

  /**
   * Kills a process that is in the middle of the erasure of a source, as a deployment loses
   * one. What it held runs out; and `erase`, run again in a process of its own, ends in 0, says
   * what the one that was killed left, as `left` has it, and deletes the rest.
   */
  private def killedAndErasedAgain(
      ours: Source,
      process: CommandProcess,
      left: Left,
      sourceFirst: Boolean
  ): Unit = {
    process.signal("KILL")
    process.await(30.seconds).exit shouldBe KilledBySignal
    // It gave up nothing: its run is running, and what it held runs out.
    val dead = deadErasureOf(ours)
    recovers(ours, dead, left, sourceFirst, again = erasedByAProcess)
  }

  /** The erasure of a source, held at a point of its own by the launcher of the tests. */
  private def killedAt(point: ErasurePoint): Unit = {
    val ours = withThreePeople(deployment.mergedSource(newSourceId()))
    val held = CommandProcess.start(
      Seq("--hold-erasure", point.name, "--") ++ erasing(ours),
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    held.awaitPrinted(HeldMain.heldAt(point), HoldWithin)
    killedAndErasedAgain(ours, held, leftAt(point), sourceFirst = true)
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
   * The erasure of a source held inside its commit to one of its tables, at `point`, by a wait
   * of the LogStore that the launcher of the tests gives it for the commits of that table
   * alone, and killed there once the process has said that it waits and the commit has left
   * what a writer there leaves.
   *
   * @param table which of its tables, the first being 0
   */
  private def killedInside(table: Int, point: LogPoint): Unit = {
    val ours = withThreePeople(deployment.mergedSource(newSourceId()))
    val uri = tablesOf(ours)(table).uri
    val before = versionAt(tablesOf(ours)(table))
    val process = CommandProcess.start(
      Seq("--wait-in", point.key, "--of", uri, "--") ++ erasing(ours),
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(HeldMain.waitingIn(point, keyOf(uri)), HoldWithin)
    withClue(s"the commit of the erasure to ${Tables(table)} at ${point.key}: ") {
      leftOf(uri, before + 1) shouldBe leftBy(point)
    }
    killedAndErasedAgain(ours, process, leftInside(table, point), sourceFirst = false)
  }

  private val everyPoint = sys.env.get(EveryPoint).contains("1")

  private def cell(name: String, inEveryBuild: Boolean)(body: => Unit): Unit =
    if (everyPoint || inEveryBuild) test(name)(body)
    else ignore(s"$name (with $EveryPoint=1)")(body)

  ErasurePoint.All.foreach { point =>
    cell(s"erase killed with -9 at $point ${leftAt(point).said}", inEveryBuild = false)(
      killedAt(point)
    )
  }

  for ((name, table) <- Tables.zipWithIndex; point <- LogPoint.All)
    cell(
      s"erase killed with -9 at $point of its commit to $name ${leftInside(table, point).said}",
      InEveryBuild.contains(table -> point)
    )(killedInside(table, point))
}

object KilledErasureSpec {

  /**
   * The cell of every build: killed inside its commit to Bronze, once the LogStore has its
   * entry and before its file is in the log: Silver deleted from, Bronze deleted from by a
   * commit that the next reader of the table publishes, and what Silver set apart as it was.
   */
  private val InEveryBuild: Set[(Int, LogPoint)] = Set(1 -> LogPoint.AfterInsert)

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

  /** What a process that `kill -9` ended is seen to have ended in. */
  private val KilledBySignal = 137
}
