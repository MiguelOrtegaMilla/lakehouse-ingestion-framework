package lakehouse.ingestion.it.expiry

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.time.Instant

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{ConfigVersion, Profile, RootUri, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.ExpiryPoint
import lakehouse.ingestion.engine.control.Deletions
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import lakehouse.ingestion.it.support.ControlPlaneSchema.query
import lakehouse.ingestion.it.vacuum.VacuumSuite
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, TableIdentity}
import lakehouse.ingestion.logstore.coordination.{PostgresCoordinationStore, TableUri}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The command `expire-quarantine`, killed with -9 at a fault point of its own or of the
 * LogStore, in a process of its own, and what comes after it (ADR-0035; discovery §17,
 * P12.4 g). `ExpirationSpec` has an expiry die in the JVM of the test; here the process dies,
 * as a deployment loses one, and the expiry after it is a process of its own.
 *
 * '''An expiry that is killed gives up nothing''': the lease of its table stays held until it
 * runs out, and is made to run out in the database. Then the source goes on, by a run of this
 * JVM, and sets a record more apart; and `expire-quarantine` is run again, in a process of its
 * own, which says what the commit of the one that was killed says, found in the log of the
 * table, or that it made none, and deletes what is left: the records that the quarantine had
 * kept for longer than its source says are gone, once, and the rest are there.
 *
 * '''Which cells.''' A cell takes two processes: every build runs one (`InEveryBuild`), an
 * expiry killed with its commit durable and not published. Every cell is run with
 * `LAKEHOUSE_IT_KILL_EVERY_POINT=1`, by the workflow *Kill at every point*, and the others are
 * reported as ignored without it.
 */
final class KilledExpirySpec extends AnyFunSuite with Matchers with LoneElement with VacuumSuite {

  import KilledExpirySpec._

  // A cell is two processes, each the start of a JVM and of Spark.
  override protected def cellTimeLimit: FiniteDuration = 6.minutes

  // The lake that the suite reads and writes is the one of the processes.
  private lazy val deployment = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri =
    RootUri.parse(deployment.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = deployment.landing

  // Each cell ends with the ledger of its source.
  override protected def asksTheLedgerItself: Boolean = true

  private lazy val ofTheDeployment: Profile = Profile
    .load("profile.yaml", new String(Files.readAllBytes(deployment.validProfile), UTF_8))
    .value
    .value

  // The runs of this JVM that make a cell ready are of the configuration of its deployment, as
  // its commands are.
  override protected def versionOf(source: Source): ConfigVersion =
    ConfigVersion.of(ofTheDeployment, source)

  /** A record that a source rejects, in a file with a row that it takes. */
  private def withARejected(n: Int): String = s"id,name\n$n,a\n9$n,b,one value too many\n"

  /** A moment ago, by the clock of the machine: when a batch that is written now reads. */
  private def justNow: Instant = Instant.now().minusSeconds(3600)

  /**
   * A source of the deployment whose quarantine has a record of each of three batches: two that
   * were rejected in November 2026, which is longer ago than it keeps them for, and one that
   * was rejected just now.
   */
  final private class Cell {

    val source: Source = deployment.fileSource(newSourceId(), rejected = Some("0.9"))
    toBronze(source, "f1.csv", withARejected(1))
    toBronze(source, "f2.csv", withARejected(2), later)
    toBronze(source, "f3.csv", withARejected(3), justNow)

    val table: TableLocation = quarantine(source)
    quarantinedOf(source).map(_._2) shouldBe Seq("f1.csv", "f2.csv", "f3.csv")

    /** The version that the table has when the expiry looks at it. */
    val before: Long = versionAt(table)

    /** The command line of the expiry of the cell. */
    val expiry: Seq[String] = "expire-quarantine" +: deployment.arguments(source).tail

    /** The source takes a batch more, and sets a record more apart, which is of now. */
    def goesOn(): Unit =
      toBronze(source, "f4.csv", withARejected(4), justNow.plusSeconds(60)): Unit
  }

  private def deletionsOf(run: RunId): Seq[Deletions.Record] = database.run(Deletions.of(_, run))

  /** The last expiry of the quarantine of a source that ended well. */
  private def lastExpiryOf(of: Source): RunId = asSuperuser { c =>
    val id = query(
      c,
      "SELECT run_id::text FROM control.ingestion_run WHERE source_id = ? " +
        "AND run_kind = 'expire' AND status = 'SUCCEEDED' ORDER BY started_at DESC LIMIT 1",
      of.id.value
    ).head.head
    RunId.of(java.util.UUID.fromString(id)).value
  }

  /**
   * Kills a process that is in the middle of the expiry of a cell, as a deployment loses one.
   * What it held runs out; its source goes on; and `expire-quarantine`, run again, ends in 0,
   * says what the one that was killed left, and deletes what there is to delete.
   *
   * @param looked whether it had said that it looks at its table
   * @param committed whether its delete is in the log of the table
   */
  private def killedAndExpiredAgain(
      cell: Cell,
      process: CommandProcess,
      looked: Boolean,
      committed: Boolean
  ): Unit = {
    // As an expiry in course leaves it: its run running, and the lease of its table held.
    val dead = holderOf(cell.table).value
    runOf(dead).status shouldBe RunStatus.Running

    process.signal("KILL")
    process.await(30.seconds).exit shouldBe KilledBySignal
    // It gave up nothing: what it held runs out.
    runsOut(leaseOf(cell.table))
    deletionsOf(dead).map(_.result) shouldBe (if (looked) Seq(None) else Nil)

    cell.goesOn()

    val again = CommandProcess.start(cell.expiry, deployment.newLog(), Heap).await(3.minutes)
    withClue(again.log)(again.exit shouldBe Main.Exit.Ok)
    val next = lastExpiryOf(cell.source)
    next should not be dead

    // The run that was killed is ended as abandoned, and what its commit says is said of it by
    // the run that read it in the log of the table; of one that had not looked, nothing.
    runOf(dead).status shouldBe RunStatus.Abandoned
    if (looked) {
      val found = deletionsOf(dead).loneElement.result.value
      (found.foundBy, found.deleted.delete.map(d => d.version -> d.rows)) shouldBe
        ((Some(next), Option.when(committed)((cell.before + 1, 2L))))
    } else deletionsOf(dead) shouldBe Nil
    // What it left to delete, the next deletes: the two records, once.
    deletionsOf(next).loneElement.result.value.deleted.delete.map(_.rows) shouldBe
      Option.when(!committed)(2L)
    quarantinedOf(cell.source).map(_._2) shouldBe Seq("f3.csv", "f4.csv")
    holderOf(cell.table) shouldBe None
    assertLedger(cell.source)
  }

  /** The expiry of a cell, held at a point of its own by the launcher of the tests. */
  private def killedAt(point: ExpiryPoint): Unit = {
    val cell = new Cell
    val held = CommandProcess.start(
      Seq("--hold-expiry", point.name, "--") ++ cell.expiry,
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    held.awaitPrinted(HeldMain.heldAt(point), HoldWithin)
    killedAndExpiredAgain(
      cell,
      held,
      looked = point != ExpiryPoint.WithItsLease,
      committed = point == ExpiryPoint.AfterItsDelete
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

  /** What the commit of a version of a table has left, seen from outside the process. */
  private def leftOf(uri: String, version: Long): (Option[Boolean], Boolean) = {
    val entry = coordinationStore.entry(keyOf(uri), version)
    val file = Paths.get(URI.create(uri)).resolve("_delta_log").resolve(f"$version%020d.json")
    (entry.map(_.complete), Files.exists(file))
  }

  /** The expiry of a cell held inside its commit, at `point`, and killed there. */
  private def killedInside(point: LogPoint): Unit = {
    val cell = new Cell
    val process = CommandProcess.start(
      Seq("--wait-in", point.key, "--of", cell.table.uri, "--") ++ cell.expiry,
      deployment.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(HeldMain.waitingIn(point, keyOf(cell.table.uri)), HoldWithin)
    withClue(s"the commit of the expiry at ${point.key}: ") {
      leftOf(cell.table.uri, cell.before + 1) shouldBe leftBy(point)
    }
    killedAndExpiredAgain(cell, process, looked = true, committed = point != LogPoint.BeforeInsert)
  }

  private val everyPoint = sys.env.get(EveryPoint).contains("1")

  private def cell(name: String, inEveryBuild: Boolean)(body: => Unit): Unit =
    if (everyPoint || inEveryBuild) test(name)(body)
    else ignore(s"$name (with $EveryPoint=1)")(body)

  ExpiryPoint.All.foreach { point =>
    val said = point match {
      case ExpiryPoint.WithItsLease => "is not looked for, and the next deletes"
      case ExpiryPoint.BeforeItsDelete => "is said by the next with no commit, which deletes"
      case ExpiryPoint.AfterItsDelete => "is said by the next with what its commit says"
    }
    cell(s"expire-quarantine killed with -9 at $point $said", inEveryBuild = false)(killedAt(point))
  }

  LogPoint.All.foreach { point =>
    val said =
      if (point == LogPoint.BeforeInsert) "no commit, which deletes" else "what its commit says"
    cell(
      s"expire-quarantine killed with -9 at $point of its commit is said by the next with $said",
      InEveryBuild.contains(point)
    )(killedInside(point))
  }
}

object KilledExpirySpec {

  /** The cell of every build: killed once the LogStore has its commit, and before its file. */
  private val InEveryBuild: Set[LogPoint] = Set(LogPoint.AfterInsert)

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
