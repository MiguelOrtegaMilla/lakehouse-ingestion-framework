package lakehouse.ingestion.it.cli

import java.time.Instant

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.engine.{RecoverPoint, ResetPoint}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles, HeldMain}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The two commands that say the state of a sequence to its table and then to the control plane,
 * `reset-state` and `recover-state`, killed with -9 between the two (discovery §17, E12;
 * ADR-0037 §9): the process is held at a point of the action by the launcher of the tests
 * (`HeldMain`), before the table is told or with the table told and the control plane not, and
 * killed there. It gave up nothing: its run is running, and the lease that it held runs out, in
 * the database, as in the other suites of a killed command.
 *
 * Then the command is asked again as it was, in this JVM, which is another process than the one
 * that was killed: it ends in 0, and the source goes on. Each row that the source gave is in
 * its tables once, and the ledger of the source is clean: what the control plane has of the
 * sequence, what its table says and the files that it has as taken say one thing.
 *
 *  - `reset-state`, of Bronze, which forgets the watermark of a source that reads by it, and
 *    of Silver. Killed with the table told, every run of the sequence is refused, with the
 *    command to ask again, until it is asked. (A reset that keeps the state says to the table
 *    the state that the control plane has: killed there, it leaves nothing to ask again.)
 *  - `recover-state`, of Bronze, of Silver and of a backfill, in a control plane made anew.
 *
 * '''Which cells.''' Every build runs one (`InEveryBuild`), a recovery of Bronze killed with
 * its table told and nothing in the control plane. Every cell is run with
 * `LAKEHOUSE_IT_KILL_EVERY_POINT=1`, by the workflow *Kill at every point*, and the others are
 * reported as ignored without it.
 */
final class KilledStateCommandsSpec extends AnyFunSuite with Matchers with RecoverStateCommands {

  import KilledStateCommandsSpec._

  /** The command line of a command of the deployment. */
  private def line(files: DeploymentFiles, command: String, more: Seq[String]): Seq[String] =
    Seq(command, "--profile", files.validProfile.toString, "--sources", files.sources.toString) ++
      more

  /** A command held at a point of its action, by the launcher of the tests, and killed there. */
  private def killed(files: DeploymentFiles, hold: Seq[String], said: String)(
      command: Seq[String]
  ): Unit = {
    val process = CommandProcess.start(
      (hold :+ "--") ++ command,
      files.newLog(),
      Heap,
      main = HeldMain.getClass.getName.stripSuffix("$")
    )
    process.awaitPrinted(said, HoldWithin)
    process.signal("KILL")
    process.await(30.seconds).exit shouldBe KilledBySignal
    // It gave up nothing: what it held runs out.
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE expires_at IS NOT NULL"
      )
    } should be >= 1: Unit
  }

  /** A source of files with a table of Silver of its own, run once into each layer. */
  private def withTwoLayers(files: DeploymentFiles): Source = {
    val returns = files.mergedSource(newSourceId())
    files.drop(returns, "a.csv", "id,name,amount\n1,ann,10\n2,bob,20\n")
    ok(run(files, returns))
    ok(run(files, returns, "--layer", "silver"))
    returns
  }

  /** The source goes on: what landed after is read, once, and Silver is as the source is now. */
  private def goesOn(files: DeploymentFiles, returns: Source): Unit = {
    files.drop(returns, "b.csv", "id,name,amount\n2,bob,21\n3,cy,30\n")
    ok(run(files, returns))
    ok(run(files, returns, "--layer", "silver"))
    named(files, tableOf(returns), returns) shouldBe
      Seq(("1", "ann"), ("2", "bob"), ("2", "bob"), ("3", "cy"))
    read(files, tableOf(returns, "silver")) {
      _.selectExpr("id", "amount").collect().toSeq.map(row => (row.getString(0), row.getInt(1)))
    }.sorted shouldBe Seq(("1", 10), ("2", 21), ("3", 30))
    // A run more of each reads nothing.
    ok(run(files, returns))
    ok(run(files, returns, "--layer", "silver"))
    named(files, tableOf(returns), returns).size shouldBe 4
    assertLedger(returns)
  }

  // ---------------------------------------------------------------------------------------------
  // reset-state
  // ---------------------------------------------------------------------------------------------

  /** A table of the database of the sources with two rows, and the source that reads it. */
  private def withChanges(files: DeploymentFiles): (Source, String, Seq[(Int, Instant)]) = {
    val id = newSourceId()
    val sales = s"changes_${id.value.takeRight(8)}"
    val early = Seq(10 -> day(11), 11 -> day(12))
    inSales(
      s"CREATE TABLE $sales (id int PRIMARY KEY, updated_at timestamptz NOT NULL)",
      early
        .map { case (id, at) => s"($id, '$at')" }
        .mkString(s"INSERT INTO $sales VALUES ", ", ", "")
    )
    val changes = files.tableSource(
      id,
      s"public.$sales",
      files.connection("sales_ro", pg.password("sales_ro"), url = pg.jdbcUrl("sales")),
      load = "{ mode: incremental, watermark: { column: updated_at, safety_margin: 2s, " +
        s"""start: "${day(10)}" } }"""
    )
    (changes, sales, early)
  }

  /**
   * Of Bronze, the watermark of a source that reads by it is forgotten: the state that the
   * reset says is another than the one of before, and the next run reads the source again.
   */
  private def bronzeResetKilledAt(point: ResetPoint): Unit = {
    val files = deployed()
    val (changes, _, early) = withChanges(files)
    ok(run(files, changes))
    stamped(files, tableOf(changes), changes) shouldBe early
    val reset =
      Seq("--source", changes.id.value, "--forget-watermark", "--reason", "asked by the test")

    killed(files, Seq("--hold-reset", point.name), HeldMain.heldAt(point))(
      line(files, "reset-state", reset)
    )

    if (point == ResetPoint.AfterItsState) {
      // The table says the state of the reset, and the control plane the one of before: no
      // run of the sequence until the action is asked again, and the run says how.
      val refused = run(files, changes)
      withClue(refused.err + refused.out)(refused.exit shouldBe Main.Exit.Permanent)
      refused.err should include(s"reset-state --source ${changes.id.value} --reason <text>")
      stamped(files, tableOf(changes), changes) shouldBe early
    }
    ok(ran(files, "reset-state", reset: _*))
    // What the reset asked for: the source is read again from its start, once.
    ok(run(files, changes))
    ok(run(files, changes))
    stamped(files, tableOf(changes), changes) shouldBe (early ++ early).sortBy(row => row)
    assertLedger(changes)
  }

  /** Of Silver, a reset has one meaning, and the next run makes the table again. */
  private def silverResetKilledAt(point: ResetPoint): Unit = {
    val files = deployed()
    val returns = withTwoLayers(files)
    val layer = Seq("--layer", "silver")
    val reset = Seq("--source", returns.id.value) ++ layer ++ Seq("--reason", "asked by the test")

    killed(files, Seq("--hold-reset", point.name), HeldMain.heldAt(point))(
      line(files, "reset-state", reset)
    )

    if (point == ResetPoint.AfterItsState) {
      val refused = run(files, returns, layer: _*)
      withClue(refused.err + refused.out)(refused.exit shouldBe Main.Exit.Permanent)
      refused.err should include(s"reset-state --source ${returns.id.value} --layer silver")
    }
    ok(ran(files, "reset-state", reset: _*))
    goesOn(files, returns)
  }

  // ---------------------------------------------------------------------------------------------
  // recover-state
  // ---------------------------------------------------------------------------------------------

  private def recoveryKilledAt(point: RecoverPoint, silver: Boolean): Unit = {
    val files = deployed()
    val returns = withTwoLayers(files)
    val bronze = Seq("--source", returns.id.value)
    val ofSilver = bronze ++ Seq("--layer", "silver")
    planeLost()
    withClue(alignEpochs(files).err)(alignEpochs(files).exit shouldBe Main.Exit.Ok)
    // The sequence of Silver is recovered once that of its Bronze is.
    if (silver) ok(recover(files, bronze ++ Reason: _*))
    val recovery = (if (silver) ofSilver else bronze) ++ Reason

    killed(files, Seq("--hold-recovery", point.name), HeldMain.heldAt(point))(
      line(files, "recover-state", recovery)
    )

    ok(recover(files, recovery: _*))
    if (!silver) ok(recover(files, ofSilver ++ Reason: _*))
    // Asked once more, there is nothing to recover, and no run more.
    val runs = recoveries()
    ok(recover(files, Seq("--all") ++ Reason: _*)).lines.last should startWith(
      "Of 2 sequences: 2 with nothing to recover; 0 recovered"
    )
    recoveries() shouldBe runs
    goesOn(files, returns)
  }

  private def backfillRecoveryKilledAt(point: RecoverPoint): Unit = {
    val files = deployed()
    val changesId = newSourceId()
    val sales = s"changes_${changesId.value.takeRight(8)}"
    val history = Seq(1 -> day(2), 2 -> day(3), 3 -> day(4), 4 -> day(5))
    val early = Seq(10 -> day(11), 11 -> day(12))
    inSales(
      s"CREATE TABLE $sales (id int PRIMARY KEY, updated_at timestamptz NOT NULL)",
      (history ++ early)
        .map { case (id, at) => s"($id, '$at')" }
        .mkString(s"INSERT INTO $sales VALUES ", ", ", "")
    )
    val changes = files.tableSource(
      changesId,
      s"public.$sales",
      files.connection("sales_ro", pg.password("sales_ro"), url = pg.jdbcUrl("sales")),
      load = "{ mode: incremental, watermark: { column: updated_at, safety_margin: 2s, " +
        s"""start: "${day(10)}" } }"""
    )
    val backfill = Seq(
      "--source",
      changes.id.value,
      "--backfill",
      "history",
      "--from",
      day(1).toString,
      "--to",
      day(5).toString
    )
    ok(run(files, changes))
    ok(
      ran(
        files,
        "backfill",
        backfill ++ Seq("--chunk", "1d", "--max-batches", "2", "--reason", "the history"): _*
      )
    ).lines.last should include("the backfill has more to read")
    stamped(files, tableOf(changes), changes) shouldBe (history.take(2) ++ early)
    planeLost()
    withClue(alignEpochs(files).err)(alignEpochs(files).exit shouldBe Main.Exit.Ok)
    ok(recover(files, Seq("--source", changes.id.value) ++ Reason: _*))
    val recovery = Seq("--source", changes.id.value, "--backfill", "history") ++ Reason

    killed(files, Seq("--hold-recovery", point.name), HeldMain.heldAt(point))(
      line(files, "recover-state", recovery)
    )

    ok(recover(files, recovery: _*))
    // The two chunks that were left, and no more: it goes on from where it had read to.
    ok(ran(files, "backfill", backfill ++ Seq("--reason", "the history"): _*)).lines.last shouldBe
      s"The invocation of the backfill history of ${changes.id.value} made 2 runs and " +
      "committed 2 chunks."
    ok(run(files, changes))
    stamped(files, tableOf(changes), changes) shouldBe (history ++ early)
    assertLedger(changes)
  }

  // ---------------------------------------------------------------------------------------------

  private val everyPoint = sys.env.get(EveryPoint).contains("1")

  private def cell(name: String, inEveryBuild: Boolean = false)(body: => Unit): Unit =
    if (everyPoint || inEveryBuild) test(name)(body)
    else ignore(s"$name (with $EveryPoint=1)")(body)

  private def left(told: Boolean): String =
    if (told) "leaves its table told and the control plane not, and asked again it ends there"
    else "leaves nothing, and asked again it is done"

  for (point <- ResetPoint.All; silver <- Seq(false, true)) {
    val of = if (silver) "Silver" else "Bronze"
    cell(
      s"reset-state of $of killed with -9 at $point " + left(point == ResetPoint.AfterItsState)
    )(if (silver) silverResetKilledAt(point) else bronzeResetKilledAt(point))
  }

  for (point <- RecoverPoint.All; silver <- Seq(false, true)) {
    val of = if (silver) "Silver" else "Bronze"
    cell(
      s"recover-state of $of killed with -9 at $point " +
        left(point == RecoverPoint.AfterItsState),
      inEveryBuild = !silver && point == InEveryBuild
    )(recoveryKilledAt(point, silver))
  }

  RecoverPoint.All.foreach { point =>
    cell(
      s"recover-state of a backfill killed with -9 at $point " +
        left(point == RecoverPoint.AfterItsState)
    )(backfillRecoveryKilledAt(point))
  }
}

object KilledStateCommandsSpec {

  /**
   * The cell of every build: a recovery of Bronze killed once its table says the state, by a
   * run that the control plane has as running and with nothing else of the sequence.
   */
  private val InEveryBuild: RecoverPoint = RecoverPoint.AfterItsState

  /** The variable of the environment that runs every cell. */
  private val EveryPoint = "LAKEHOUSE_IT_KILL_EVERY_POINT"

  /** A heap for the process, which runs beside the JVM of the tests. */
  private val Heap = "768m"

  /** How long a process is given to reach its point: the start of a JVM, and of Spark. */
  private val HoldWithin = 3.minutes

  /** What a process that `kill -9` ended is seen to have ended in. */
  private val KilledBySignal = 137
}
