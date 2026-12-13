package lakehouse.ingestion.it.ingestion

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, SQLException}

import scala.annotation.tailrec
import scala.concurrent.duration._
import scala.util.{Try, Using}

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{EngineColumns, RootUri, Source}
import lakehouse.ingestion.core.control.{BatchStatus, Layer, LeaseKey, RunStatus}
import lakehouse.ingestion.it.support.{
  CommandProcess,
  CoordinationSchema,
  DeploymentFiles,
  HeldMain
}
import lakehouse.ingestion.logstore.TableIdentity
import lakehouse.ingestion.logstore.coordination.{PostgresCoordinationStore, TableUri}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A run whose process is frozen for real (`SIGSTOP`) in the middle of the claim of its commit:
 * once the claim has locked the epoch of its source and inserted its entry, and before it
 * commits them. The session of the claim is then idle in its transaction, and holds both: every
 * announcement of the epoch waits for it, and so does every claim of the version. What lets
 * them go is the bound of the claim, `logstore.claim_idle`, past which the
 * coordination database ends the session and rolls the claim back. The next run of the source
 * then takes its lease, announces its epoch, and finishes the batch that the frozen one left;
 * and the frozen one, woken, finds its connection gone, makes its claim again, is refused for
 * its epoch, commits nothing and ends in 3.
 *
 * '''How the process is stopped in the claim.''' The launcher of the tests holds the run once
 * its write has shaped its rows (`HeldMain --hold-after-shape`). The test then takes the version
 * that the claim is to take, in a transaction that it leaves open, and lets the run go: the
 * claim locks its epoch, and its INSERT waits for the test. The test stops the process there,
 * and rolls its transaction back: the INSERT goes in, on the server, with its process stopped.
 * Nothing is simulated: the process, its session and the locks are real.
 */
final class FrozenClaimSpec extends AnyFunSuite with Matchers with IngestionSuite {

  import FrozenClaimSpec._

  // The lake that the suite reads is the one that the processes write.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  private lazy val coordinationStore = new PostgresCoordinationStore(coordination)
  private lazy val localFs = FileSystem.getLocal(new Configuration())

  override def afterAll(): Unit =
    try coordinationStore.close()
    finally super.afterAll()

  /** The profile of the deployment, with a bound of the claim that a test can wait for. */
  private lazy val profileFile: Path =
    files.profileFile(logStore = Some(s"{ claim_idle: ${ClaimIdle.toSeconds}s }"))

  /** The key that a table is coordinated under, which the LogStore names it by. */
  private def keyOf(uri: String): TableUri = TableIdentity.of(new HadoopPath(uri), localFs)

  /** The rows of the source in its table of Bronze, by their id, with their batch. */
  private def rowsIn(of: Source): Seq[(String, Long)] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select(col("id").cast("string"), col(EngineColumns.BatchSeq))
      .collect()
      .map(row => (row.getString(0), row.getLong(1)))
      .toSeq
      .sorted

  private def coordinationDatabase(): Connection =
    pg.connectAsSuperuser(CoordinationSchema.Database)

  private def one[T](c: Connection, sql: String, values: Any*)(
      read: java.sql.ResultSet => T
  ): Option[T] =
    Using.resource(c.prepareStatement(sql)) { statement =>
      values.zipWithIndex.foreach { case (value, index) => statement.setObject(index + 1, value) }
      Using.resource(statement.executeQuery())(rows => Option.when(rows.next())(read(rows)))
    }

  /** Asks `look` every 100 ms until it gives something, and fails the test past `within`. */
  private def awaitSome[T](what: String, within: FiniteDuration)(look: => Option[T]): T = {
    val deadline = within.fromNow
    @tailrec
    def poll(): T = look match {
      case Some(found) => found
      case None =>
        if (deadline.isOverdue()) fail(s"$what, not within $within")
        Thread.sleep(100)
        poll()
    }
    poll()
  }

  /** Whether the kernel has the process stopped: the state of `/proc/<pid>/stat`. */
  private def stopped(pid: Long): Boolean = {
    val stat = Files.readString(Paths.get(s"/proc/$pid/stat"))
    stat.substring(stat.lastIndexOf(')') + 2).headOption.contains('T')
  }

  test(
    "a run frozen inside the claim of its commit (SIGSTOP) holds the epoch of its source and " +
      "its version for claim_idle at most: the next run finishes its batch, and the frozen one, " +
      "woken, commits nothing and ends in 3"
  ) {
    val of = files.fileSource(newSourceId())
    files.drop(of, "a.csv", "id,amount\n1,2\n"): Unit
    // A first batch makes the table: the frozen claim takes the version after its commit.
    val first = CommandProcess.start(files.arguments(of, profileFile), files.newLog(), Heap).await()
    withClue(first.log)(first.exit shouldBe Main.Exit.Ok)
    files.drop(of, "b.csv", "id,amount\n4,5\n"): Unit

    val table = keyOf(bronze(of).uri)
    val version = coordinationStore.latestEntry(table).value.version + 1
    val generation = coordinationStore.registration(table).value.generation
    val epochKey = LeaseKey.of(of.id, Layer.Bronze).value
    val batch = batchId(of, 2)

    val frozen = CommandProcess.start(
      Seq("--hold-after-shape", "--") ++ files.arguments(of, profileFile),
      files.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    try {
      frozen.awaitPrinted(HeldMain.heldAfterShape, HoldWithin)
      val dead = holderOf(of).value

      // -------------------------------------------------------------------------------------
      // The process is stopped with its claim between its INSERT and its commit
      // -------------------------------------------------------------------------------------
      val claimant = Using.resource(coordinationDatabase()) { test =>
        test.setAutoCommit(false)
        Using.resource(
          test.prepareStatement(
            "INSERT INTO delta_coordination.commit_entry " +
              "(table_uri, version, temp_path, writer_instance, generation, changes_metadata) " +
              "VALUES (?, ?, '.tmp/held-by-the-test', 'the test', ?, false)"
          )
        ) { statement =>
          statement.setString(1, table.value)
          statement.setLong(2, version)
          statement.setLong(3, generation)
          statement.executeUpdate() shouldBe 1
        }
        val testPid = one(test, "SELECT pg_backend_pid()")(_.getInt(1)).value

        frozen.letGo()
        // The INSERT of the claim waits for the version that the test holds.
        val claimant = awaitSome("the claim waiting for the version", HoldWithin) {
          Using.resource(coordinationDatabase()) { look =>
            one(
              look,
              "SELECT pid FROM pg_stat_activity WHERE ? = ANY(pg_blocking_pids(pid))",
              testPid
            )(
              _.getInt(1)
            )
          }
        }
        frozen.signal("STOP")
        awaitSome("the process stopped", 10.seconds)(Option.when(stopped(frozen.pid))(()))
        // The INSERT goes in, on the server, with its process stopped.
        test.rollback()
        claimant
      }
      val idleSince = System.nanoTime()

      Using.resource(coordinationDatabase()) { look =>
        // As a process frozen in its claim leaves it: its session idle in its transaction, with
        // its INSERT, and the epoch of its source locked.
        awaitSome("the session of the claim idle in its transaction", 10.seconds) {
          one(
            look,
            "SELECT state, backend_xid IS NOT NULL FROM pg_stat_activity WHERE pid = ?",
            claimant
          )(row => (row.getString(1), row.getBoolean(2))).filter(_._1 == "idle in transaction")
        }._2 shouldBe true
        look.setAutoCommit(false)
        val locked = intercept[SQLException] {
          one(
            look,
            "SELECT epoch FROM delta_coordination.writer_epoch WHERE epoch_key = ? FOR UPDATE NOWAIT",
            epochKey
          )(_.getLong(1))
        }
        locked.getSQLState shouldBe LockNotAvailable
        look.rollback()

        // -------------------------------------------------------------------------------------
        // The others: what waits for the epoch goes on once the bound has passed
        // -------------------------------------------------------------------------------------
        Using.resource(look.createStatement())(
          _.execute(s"SET statement_timeout = '${Patience.toSeconds}s'")
        )
        // The lock that an announcement of the epoch takes, waited for as one waits.
        one(
          look,
          "SELECT epoch FROM delta_coordination.writer_epoch WHERE epoch_key = ? FOR UPDATE",
          epochKey
        )(_.getLong(1)) shouldBe defined
        val waited = (System.nanoTime() - idleSince).nanos
        look.rollback()
        withClue(s"waited $waited for the epoch: ") {
          waited should be >= (ClaimIdle - ClockMargin)
          waited should be < Patience
        }
        // Ended by the server, for that.
        one(look, "SELECT 1 FROM pg_stat_activity WHERE pid = ?", claimant)(_ => ()) shouldBe None
      }
      pg.serverLog() should include(
        s"[$claimant] FATAL:  terminating connection due to idle-in-transaction timeout"
      )
      // Nothing of the claim is left.
      coordinationStore.entry(table, version) shouldBe None

      // The next run takes the lease of the frozen one, which would run out by itself, and
      // finishes its batch.
      expire(of)
      val again =
        CommandProcess.start(files.arguments(of, profileFile), files.newLog(), Heap).await()
      withClue(again.log)(again.exit shouldBe Main.Exit.Ok)
      val committed = batchOf(batch)
      committed.status shouldBe BatchStatus.Committed
      committed.plannedBy shouldBe dead
      val next = committed.committedBy.value
      next should not be dead
      runOf(dead).status shouldBe RunStatus.Abandoned
      again.log should include(s"committed the batch $batch: ")
      // At the version that the frozen claim had inserted.
      coordinationStore.entry(table, version).value.runId shouldBe Some(next.uuid)

      // -------------------------------------------------------------------------------------
      // The frozen one, woken: its claim made again and refused, nothing committed, 3
      // -------------------------------------------------------------------------------------
      frozen.signal("CONT")
      val woken = frozen.await(1.minute)
      withClue(woken.log)(woken.exit shouldBe Main.Exit.Transient)
      // Its claim found its session ended, and was made again with its epoch asked again.
      frozen.printed should include(
        "FATAL: terminating connection due to idle-in-transaction timeout"
      )
      frozen.printed should include("The writer has lost its turn")
      Using.resource(coordinationDatabase()) { look =>
        one(
          look,
          "SELECT count(*) FROM delta_coordination.commit_entry WHERE run_id = ?",
          dead.uuid
        )(_.getLong(1)) shouldBe Some(0L)
      }
      runOf(dead).status shouldBe RunStatus.Abandoned
      holderOf(of) shouldBe None

      rowsIn(of) shouldBe Seq("1" -> 1L, "4" -> 2L)
      assertLedger(of)
    } finally
      // A test that failed with the process stopped leaves no process behind.
      if (frozen.isAlive) {
        Try(frozen.signal("CONT")): Unit
        frozen.kill()
      }
  }
}

object FrozenClaimSpec {

  /** The bound of the claim in the profile of the test: long enough to see it held. */
  private val ClaimIdle = 5.seconds

  /**
   * What the bound may seem shorter by, measured here: the clock of the server is not the
   * test's, and the clock of this machine steps.
   */
  private val ClockMargin = 2.seconds

  /** How long the test waits for the epoch: far longer than the bound. */
  private val Patience = 60.seconds

  /** A heap for each process, two of them at once, beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long a process is given to reach its point: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes

  /** `lock_not_available`: a row that `NOWAIT` found locked. */
  private val LockNotAvailable = "55P03"
}
