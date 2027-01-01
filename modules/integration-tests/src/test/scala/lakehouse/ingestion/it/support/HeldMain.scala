package lakehouse.ingestion.it.support

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration._

import lakehouse.ingestion.cli.{Main, RunSession, Stop}
import lakehouse.ingestion.core.control.{PlannedBatch, RunStart}
import lakehouse.ingestion.engine.{
  CompactionPoint,
  ErasurePoint,
  ExpiryPoint,
  FaultHooks,
  FaultPoint,
  RecoverPoint,
  ResetPoint,
  VacuumPoint
}
import lakehouse.ingestion.logstore.coordination.TableUri
import lakehouse.ingestion.logstore.{FaultPoint => LogStorePoint}

/**
 * The application, held at a fault point to be killed there (discovery §17, P7.10): what a test
 * then does to it, `kill -9`, it does to a process in the middle of a run. Or held after the shape
 * of a write, for another writer to change the table under it, and let go (P9.10).
 *
 *  - `HeldMain --hold <point> -- <command line>`, at a point of the engine: the first time a run
 *    of the command reaches it, the process says so on its standard output (`heldAt`), and
 *    waits there for ever. A point of a batch, or one of a compaction (`CompactionPoint`) or of
 *    a vacuum (`VacuumPoint`), which have no batch: the process then says the run. So have an
 *    erasure (`--hold-erasure`, at an `ErasurePoint`), the expiry of a quarantine
 *    (`--hold-expiry`, at an `ExpiryPoint`), a reset of a state (`--hold-reset`, at a
 *    `ResetPoint`) and a recovery of one (`--hold-recovery`, at a `RecoverPoint`).
 *  - `HeldMain --wait-in <point> --of <table> [--after <commits>] -- <command line>`, at a
 *    point of the LogStore, inside a commit of the table at that path: a writer waits there for
 *    `WaitInside`, and the LogStore says so the first time (`waitingIn`). The commits of the
 *    command to every other table wait for nothing, whichever come first: a batch of Silver
 *    that stages its rows commits them to its staging before anything else, and one that does
 *    not, does not. With `--after`, neither do that many commits of the table itself, the
 *    first that the command makes: a vacuum commits twice, and deletes between the two.
 *  - `HeldMain --hold-after-shape -- <command line>`, in the window of ADR-0026: the first time
 *    that a write of the command has shaped its rows, before its transaction starts, the process
 *    says so (`heldAfterShape`), and waits there until its standard input is closed
 *    (`CommandProcess.letGo`). The write then goes on, as a run that was slow there does.
 *
 * Everything else is `Main`'s, signals included: the hooks and the waits alone are this
 * launcher's, and no argument of `Main` gives them.
 */
object HeldMain {

  /** The points of the engine that a run is held at: those of a run into Bronze, and into Silver. */
  private val EnginePoints: Seq[FaultPoint] = (FaultPoint.All ++ FaultPoint.OfSilver).distinct

  /** What the process says, and then the batch, once it is held: a test waits for it. */
  def heldAt(point: FaultPoint): String = s"held at $point of"

  /** What the process says, and then the run, once a compaction is held at a point of its own. */
  def heldAt(point: CompactionPoint): String = s"held at $point of the compaction"

  /** What the process says, and then the run, once a reset of a state is held at a point. */
  def heldAt(point: ResetPoint): String = s"held at $point of the reset"

  /** What the process says, and then the run, once a recovery of a state is held at a point. */
  def heldAt(point: RecoverPoint): String = s"held at $point of the recovery"

  /** What the process says, and then the run, once a vacuum is held at a point of its own. */
  def heldAt(point: VacuumPoint): String = s"held at $point of the vacuum"

  /** What the process says, and then the run, once an erasure is held at a point of its own. */
  def heldAt(point: ErasurePoint): String = s"held at $point of the erasure"

  /** What the process says, and then the run, once an expiry is held at a point of its own. */
  def heldAt(point: ExpiryPoint): String = s"held at $point of the expiry"

  /** How long a writer waits at its point of the LogStore: far longer than a test takes. */
  val WaitInside: FiniteDuration = 10.minutes

  /** What the process says, and then the batch, once a write of it is held after its shape. */
  val heldAfterShape: String = "held after the shape of"

  /**
   * What the LogStore says the first time that a writer waits at the point, which is in a commit
   * of the table.
   *
   * @param table the key that the table is coordinated under
   */
  def waitingIn(point: LogStorePoint, table: TableUri): String =
    s"A writer waits ${WaitInside.toMillis} ms at ${point.key} of a commit of $table,"

  def main(args: Array[String]): Unit = args.toList match {
    case "--wait-in" :: name :: "--of" :: table :: "--after" :: commits :: "--" :: command =>
      waitingInside(name, table, commits.toInt, command)
    case "--wait-in" :: name :: "--of" :: table :: "--" :: command =>
      waitingInside(name, table, 0, command)
    case "--hold" :: name :: "--" :: command =>
      val hooks = EnginePoints
        .find(_.name == name)
        .map(holding)
        .orElse(CompactionPoint.All.find(_.name == name).map(holdingACompaction))
        .getOrElse(
          throw new IllegalArgumentException(
            s"no fault point is named $name: ${EnginePoints.mkString(", ")} are, and of a " +
              s"compaction ${CompactionPoint.All.mkString(", ")}"
          )
        )
      sys.exit(
        Main.run(
          command,
          System.out,
          System.err,
          sys.env.get,
          Stop.onSignals(System.err, Main.onASignal(command)),
          hooks = hooks
        )
      )
    case "--hold-vacuum" :: name :: "--" :: command =>
      val point = VacuumPoint.All
        .find(_.name == name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"no point of a vacuum is named $name: ${VacuumPoint.All.mkString(", ")} are"
          )
        )
      sys.exit(
        Main.run(
          command,
          System.out,
          System.err,
          sys.env.get,
          Stop.onSignals(System.err, Main.onASignal(command)),
          hooks = holdingAVacuum(point)
        )
      )
    case "--hold-erasure" :: name :: "--" :: command =>
      val point = ErasurePoint.All
        .find(_.name == name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"no point of an erasure is named $name: ${ErasurePoint.All.mkString(", ")} are"
          )
        )
      sys.exit(
        Main.run(
          command,
          System.out,
          System.err,
          sys.env.get,
          Stop.onSignals(System.err, Main.onASignal(command)),
          hooks = holdingAnErasure(point)
        )
      )
    case "--hold-reset" :: name :: "--" :: command =>
      val point = ResetPoint.All
        .find(_.name == name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"no point of a reset is named $name: ${ResetPoint.All.mkString(", ")} are"
          )
        )
      sys.exit(
        Main.run(
          command,
          System.out,
          System.err,
          sys.env.get,
          Stop.onSignals(System.err, Main.onASignal(command)),
          hooks = holdingAReset(point)
        )
      )
    case "--hold-recovery" :: name :: "--" :: command =>
      val point = RecoverPoint.All
        .find(_.name == name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"no point of a recovery is named $name: ${RecoverPoint.All.mkString(", ")} are"
          )
        )
      sys.exit(
        Main.run(
          command,
          System.out,
          System.err,
          sys.env.get,
          Stop.onSignals(System.err, Main.onASignal(command)),
          hooks = holdingARecovery(point)
        )
      )
    case "--hold-expiry" :: name :: "--" :: command =>
      val point = ExpiryPoint.All
        .find(_.name == name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"no point of an expiry is named $name: ${ExpiryPoint.All.mkString(", ")} are"
          )
        )
      sys.exit(
        Main.run(
          command,
          System.out,
          System.err,
          sys.env.get,
          Stop.onSignals(System.err, Main.onASignal(command)),
          hooks = holdingAnExpiry(point)
        )
      )
    case "--hold-after-shape" :: "--" :: command =>
      sys.exit(
        Main.run(
          command,
          System.out,
          System.err,
          sys.env.get,
          Stop.onSignals(System.err, Main.onASignal(command)),
          hooks = heldOnceShaped
        )
      )
    case _ =>
      throw new IllegalArgumentException(
        "usage: HeldMain --hold <point> -- <command line>, " +
          "--hold-vacuum <point> -- <command line>, " +
          "--hold-erasure <point> -- <command line>, " +
          "--hold-expiry <point> -- <command line>, " +
          "--wait-in <point> --of <table> [--after <commits>] -- <command line>, " +
          "or --hold-after-shape -- <command line>"
      )
  }

  /** The command with a wait of the LogStore inside the commits of a table, after the first. */
  private def waitingInside(
      name: String,
      table: String,
      after: Int,
      command: List[String]
  ): Unit = {
    val point = LogStorePoint.All
      .find(_.key == name)
      .getOrElse(
        throw new IllegalArgumentException(
          s"no point of the LogStore is named $name: ${LogStorePoint.All.map(_.key).mkString(", ")} are"
        )
      )
    sys.exit(
      Main.run(
        command,
        System.out,
        System.err,
        sys.env.get,
        Stop.onSignals(System.err, Main.onASignal(command)),
        waits = Some(RunSession.WaitsIn(table, Map(point -> WaitInside), after))
      )
    )
  }

  /** Hooks that hold the run the first time it reaches `point`, and do nothing else. */
  private def holding(point: FaultPoint): FaultHooks = {
    val held = new AtomicBoolean(false)
    (reached, batch) =>
      if (reached == point && held.compareAndSet(false, true)) {
        System.out.println(s"${heldAt(point)} ${batch.id}")
        System.out.flush()
        // Counted down by nobody: the run stays here until the process is killed.
        new CountDownLatch(1).await()
      }
  }

  /** Hooks that hold a compaction the first time it reaches `point`, and do nothing else. */
  private def holdingACompaction(point: CompactionPoint): FaultHooks = new FaultHooks {
    private val held = new AtomicBoolean(false)

    override def at(reached: FaultPoint, batch: PlannedBatch): Unit = ()

    override def compacting(reached: CompactionPoint, run: RunStart): Unit =
      if (reached == point && held.compareAndSet(false, true)) {
        System.out.println(s"${heldAt(point)} ${run.id}")
        System.out.flush()
        // Counted down by nobody: the compaction stays here until the process is killed.
        new CountDownLatch(1).await()
      }
  }

  /** Hooks that hold a vacuum the first time it reaches `point`, and do nothing else. */
  private def holdingAVacuum(point: VacuumPoint): FaultHooks = new FaultHooks {
    private val held = new AtomicBoolean(false)

    override def at(reached: FaultPoint, batch: PlannedBatch): Unit = ()

    override def vacuuming(reached: VacuumPoint, run: RunStart): Unit =
      if (reached == point && held.compareAndSet(false, true)) {
        System.out.println(s"${heldAt(point)} ${run.id}")
        System.out.flush()
        // Counted down by nobody: the vacuum stays here until the process is killed.
        new CountDownLatch(1).await()
      }
  }

  /** Hooks that hold an erasure the first time it reaches `point`, and do nothing else. */
  private def holdingAnErasure(point: ErasurePoint): FaultHooks = new FaultHooks {
    private val held = new AtomicBoolean(false)

    override def at(reached: FaultPoint, batch: PlannedBatch): Unit = ()

    override def erasing(reached: ErasurePoint, run: RunStart): Unit =
      if (reached == point && held.compareAndSet(false, true)) {
        System.out.println(s"${heldAt(point)} ${run.id}")
        System.out.flush()
        // Counted down by nobody: the erasure stays here until the process is killed.
        new CountDownLatch(1).await()
      }
  }

  /** Hooks that hold a reset of a state the first time it reaches `point`, and nothing else. */
  private def holdingAReset(point: ResetPoint): FaultHooks = new FaultHooks {
    private val held = new AtomicBoolean(false)

    override def at(reached: FaultPoint, batch: PlannedBatch): Unit = ()

    override def resetting(reached: ResetPoint, run: RunStart): Unit =
      if (reached == point && held.compareAndSet(false, true)) {
        System.out.println(s"${heldAt(point)} ${run.id}")
        System.out.flush()
        // Counted down by nobody: the reset stays here until the process is killed.
        new CountDownLatch(1).await()
      }
  }

  /** Hooks that hold a recovery of a state the first time it reaches `point`. */
  private def holdingARecovery(point: RecoverPoint): FaultHooks = new FaultHooks {
    private val held = new AtomicBoolean(false)

    override def at(reached: FaultPoint, batch: PlannedBatch): Unit = ()

    override def recovering(reached: RecoverPoint, run: RunStart): Unit =
      if (reached == point && held.compareAndSet(false, true)) {
        System.out.println(s"${heldAt(point)} ${run.id}")
        System.out.flush()
        // Counted down by nobody: the recovery stays here until the process is killed.
        new CountDownLatch(1).await()
      }
  }

  /** Hooks that hold an expiry the first time it reaches `point`, and do nothing else. */
  private def holdingAnExpiry(point: ExpiryPoint): FaultHooks = new FaultHooks {
    private val held = new AtomicBoolean(false)

    override def at(reached: FaultPoint, batch: PlannedBatch): Unit = ()

    override def expiring(reached: ExpiryPoint, run: RunStart): Unit =
      if (reached == point && held.compareAndSet(false, true)) {
        System.out.println(s"${heldAt(point)} ${run.id}")
        System.out.flush()
        // Counted down by nobody: the expiry stays here until the process is killed.
        new CountDownLatch(1).await()
      }
  }

  /**
   * Hooks that hold the first write that shapes its rows, until the standard input of the
   * process is closed, and do nothing else: a write that shapes its rows again is not held.
   */
  private def heldOnceShaped: FaultHooks = new FaultHooks {
    private val held = new AtomicBoolean(false)

    override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()

    override def afterShape(batch: PlannedBatch): Unit =
      if (held.compareAndSet(false, true)) {
        System.out.println(s"$heldAfterShape ${batch.id}")
        System.out.flush()
        // Nothing is written to it: what lets the write go is the end of the input.
        while (System.in.read() != -1) ()
      }
  }
}
