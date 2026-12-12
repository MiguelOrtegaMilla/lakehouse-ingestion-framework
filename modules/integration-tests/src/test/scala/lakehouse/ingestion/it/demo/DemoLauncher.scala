package lakehouse.ingestion.it.demo

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.annotation.tailrec
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{Profile, Source, SourceId}
import lakehouse.ingestion.core.control.Layer
import lakehouse.ingestion.it.demo.MultiInstanceVerifier.{Ending, Invocation}
import lakehouse.ingestion.it.support.CommandProcess
import lakehouse.ingestion.it.support.FileGenerator.Delivery

/**
 * Starts the processes of the demo of several processes (discovery §17, P11.9) and writes down
 * what each did, with nothing to make one meet another at any moment: each role is a chain of
 * invocations, one after another, each the command line in a process of its own as it is
 * deployed, as a scheduler starts them; and the roles run at one time.
 *
 *  - '''A source''' runs into Bronze, then into Silver, and again: `run`, then
 *    `run --layer silver`.
 *  - '''The compactor''' compacts the table of Bronze, then that of Silver, and again, for as
 *    long as the sources run; and, where it is asked to, the quarantine of Bronze of a source
 *    after each, of one source and then of the other.
 *  - '''The feeder''' leaves the deliveries of the sources: the first of each before the roles
 *    start, and the others while they run, one of each source at a time, until it has no more
 *    or is asked to stop.
 *
 * '''The journal''' has each invocation: its role and its command line, its process, when it was
 * started and seen to end, how it ended, and its error output, which has its log.
 *
 * '''Where it is given a plan of kills''' (`KillPlan`), the process of an invocation of a role
 * that the plan kills is killed with -9 as long after its start as the plan says, if it has not
 * ended by then, and started again at once, as a scheduler retries a job that died: the same
 * step, as its next try. What its log said last when it was killed is written down with it
 * (`kills`).
 *
 * '''To stop''', the feeder stops, and each role once its invocation in flight has ended. Then
 * each source is '''drained''': a run into Bronze and then one into Silver, until both end in 0,
 * so that Silver has every delivery. A source whose last round, into Bronze and then into Silver,
 * ended in 0 twice and began after its last delivery is drained already. A process that was
 * killed holds its leases, and the marks of a compaction, until their time to live is past: a
 * round that ends in 2 is made again after a pause, until they are (`untilWell`). After a
 * compaction that was killed, its table is compacted once more, which finds what it committed
 * (ADR-0033 §6).
 *
 * @param directory where the journal keeps what each process wrote, each in files of its own
 * @param heap the heap of each process
 * @param within how long an invocation may take before it is killed, and the demo is said to
 *   have gone wrong
 */
final class DemoLauncher(
    deployment: DemoDeployment,
    directory: Path,
    heap: String,
    within: FiniteDuration
) {

  import DemoLauncher._

  private val journal = new ConcurrentLinkedQueue[Invocation]
  private val problems = new ConcurrentLinkedQueue[String]
  private val counter = new AtomicInteger
  private val left = new ConcurrentLinkedQueue[(SourceId, Delivery, Instant)]
  private val killed = new ConcurrentLinkedQueue[Kill]

  /** Every process that the plan of the kills was to kill, by when it was started. */
  def kills: Seq[Kill] = killed.asScala.toSeq.sortBy(_.launched)

  /** Every invocation that the demo made, by when it was started. */
  def invocations: Seq[Invocation] = journal.asScala.toSeq.sortBy(_.launched)

  /**
   * What went wrong in the launcher itself, and not in what it started: a process that did not
   * end in time, a role or the feeder that failed, a source that could not be drained.
   */
  def launcherProblems: Seq[String] = problems.asScala.toSeq

  /** The deliveries left for a source, in the order left: what the generator says is in them. */
  def deliveries(of: Source): Seq[Delivery] =
    left.asScala.toSeq.collect { case (id, delivery, _) if id == of.id => delivery }

  private def lastLeft(of: Source): Option[Instant] =
    left.asScala.toSeq.collect { case (id, _, at) if id == of.id => at }.maxOption

  private def problem(what: String): Unit = problems.add(what): Unit

  // -----------------------------------------------------------------------------------------------
  // An invocation
  // -----------------------------------------------------------------------------------------------

  /**
   * Starts a command, waits for it to end, and writes it down: how it ended.
   *
   * @param kill which process it is to the plan of the kills, and how long after its start the
   *   plan kills it, for one that it kills: it is then killed with -9, if it has not ended, and
   *   what its log said last is written down with it
   */
  def invoke(
      role: String,
      arguments: Seq[String],
      kill: Option[(KillPlan.Process, FiniteDuration)] = None
  ): Ending = {
    val n = counter.incrementAndGet()
    val name = f"$n%03d-${role.replaceAll("[^A-Za-z0-9]+", "-")}"
    val err = directory.resolve(s"$name.err")
    val launched = Instant.now()
    val process = CommandProcess.start(
      arguments,
      directory.resolve(s"$name.out"),
      heap,
      errors = Some(err),
      // As it is deployed: the classpath of the tests has their own configuration of the log.
      classpath = CommandProcess.Deployed
    )
    def awaited(): Ending = process.endedWithin(within) match {
      case Some(code) => Ending.Exited(code)
      case None =>
        process.kill()
        process.endedWithin(1.minute): Unit
        problem(s"the process of $name ($role) did not end within $within, and was killed")
        Ending.Killed
    }
    val ending = kill.fold(awaited()) { case (planned, after) =>
      def written(at: Option[Instant], endedFirst: Option[Int], doing: Option[String]): Unit =
        killed.add(
          Kill(planned, after, role, name, process.pid, launched, at, endedFirst, doing)
        ): Unit
      process.endedWithin(after) match {
        case Some(code) =>
          written(None, Some(code), None)
          Ending.Exited(code)
        case None =>
          val doing = lastLogged(err)
          process.kill()
          val at = Instant.now()
          process.endedWithin(1.minute) match {
            case Some(CommandProcess.KilledCode) =>
              written(Some(at), None, doing)
              Ending.Killed
            // It ended by itself as it was being killed.
            case Some(code) =>
              written(None, Some(code), None)
              Ending.Exited(code)
            case None =>
              problem(s"the process of $name ($role) did not end within a minute of its kill")
              written(Some(at), None, doing)
              Ending.Killed
          }
      }
    }
    val ended = Instant.now()
    val errors = Try(Files.readAllLines(err, UTF_8).asScala.toSeq).getOrElse(Nil)
    journal.add(Invocation(role, arguments, process.pid, launched, ended, ending, errors)): Unit
    ending
  }

  /**
   * What the last line of the log in a file of the error output of a process said: the last that
   * the engine logged, which says where in it the process was, rather than one of Spark's own;
   * where the engine logged none, that it had not, and the last line of any; none, where there
   * is no line.
   */
  private def lastLogged(err: Path): Option[String] = {
    val lines = Try(new String(Files.readAllBytes(err), UTF_8)).toOption.toSeq
      .flatMap(_.linesIterator.toVector.reverse)
      // A line that is being written is no line of the log yet.
      .flatMap(line => Try(CommandProcess.logLine(line)).toOption.flatten)
    lines
      .find(_.logger.startsWith(EngineLogger))
      .map(saidOf)
      .orElse(lines.headOption.map(line => s"nothing of the engine yet; ${saidOf(line)}"))
  }

  // -----------------------------------------------------------------------------------------------
  // The roles
  // -----------------------------------------------------------------------------------------------

  /**
   * A chain of invocations, one after another, a round of its steps at a time, until it is asked
   * to stop, which it does between two invocations, or has made `rounds` rounds. A step whose
   * process the plan of the kills killed is made again at once, as its next try.
   *
   * @param planned what the plan of the kills names the role
   * @param after what is done with when a round began and how each of its steps ended, at its
   *   last try
   */
  final private class Role(
      name: String,
      planned: String,
      steps: Seq[(String, Seq[String])],
      rounds: Option[Int],
      kills: Option[KillPlan],
      after: (Instant, Seq[Ending]) => Unit
  ) {
    private val asked = new AtomicBoolean(false)

    private def tries(role: String, arguments: Seq[String], round: Int, step: Int): Ending = {
      @tailrec
      def from(attempt: Int): Ending = {
        val process = KillPlan.Process(planned, round, step, attempt)
        val kill = kills.flatMap(_.after(process)).map(process -> _)
        val ending = invoke(role, arguments, kill)
        if (kill.nonEmpty && ending == Ending.Killed && !asked.get) from(attempt + 1) else ending
      }
      from(1)
    }

    private val thread = new Thread(
      () =>
        try {
          var made = 0
          while (!asked.get && rounds.forall(made < _)) {
            val began = Instant.now()
            val round = made + 1
            val ended = steps.iterator.zipWithIndex
              .takeWhile(_ => !asked.get)
              .map { case ((role, arguments), step) => tries(role, arguments, round, step + 1) }
              .toVector
            after(began, ended)
            made += 1
          }
        } catch {
          case NonFatal(failure) =>
            problem(s"the role $name failed: ${MultiInstanceFacts.why(failure)}")
        },
      s"demo-$name"
    )
    thread.setDaemon(true)

    def start(): Unit = thread.start()
    def stop(): Unit = asked.set(true)
    def join(): Unit = thread.join()
  }

  /** Whether the demo was asked to stop: the feeder leaves nothing more, and waits no more. */
  private val stopping = new CountDownLatch(1)
  private val sourceRoles = new ConcurrentLinkedQueue[Role]
  private val compactors = new ConcurrentLinkedQueue[Role]

  /**
   * When the last round of each source began, where it ran into Bronze and then into Silver and
   * each run ended in 0: everything left before it is in Silver.
   */
  private val drainedSince = new java.util.concurrent.ConcurrentHashMap[SourceId, Instant]

  private def sourceRole(of: Source, rounds: Option[Int], kills: Option[KillPlan]): Role = {
    val steps =
      Seq(Layer.Bronze, Layer.Silver).map(layer => roleOf(of, layer) -> deployment.run(of, layer))
    new Role(
      of.id.value,
      KillPlan.roleOf(deployment.formatOf(of).name),
      steps,
      rounds,
      kills,
      after = (began, ended) =>
        if (ended.size == steps.size && ended.forall(_ == Ending.Exited(Main.Exit.Ok)))
          drainedSince.put(of.id, began): Unit
        else drainedSince.remove(of.id): Unit
    )
  }

  /**
   * The steps of a round of the compactor, which compacts for as long as it is not asked to stop:
   * the table of Bronze, then that of Silver.
   *
   * @param quarantines whether it compacts the quarantine of Bronze of each source as well, after
   *   the two tables, of one source and then of the other
   */
  private def compactorSteps(quarantines: Boolean): Seq[(String, Seq[String])] = {
    val tables = Seq(
      compactionOf(Layer.Bronze) -> deployment.compact(deployment.shop, Layer.Bronze),
      compactionOf(Layer.Silver) -> deployment.compact(deployment.web, Layer.Silver)
    )
    if (!quarantines) tables
    else
      deployment.sources.flatMap { of =>
        tables :+
          (quarantineCompactionOf(of, Layer.Bronze) ->
            deployment.compact(of, Layer.Bronze, quarantine = true))
      }
  }

  /** The command line of each compaction that the compactor makes, by its role. */
  private val compactions = new java.util.concurrent.ConcurrentHashMap[String, Seq[String]]

  // -----------------------------------------------------------------------------------------------
  // The feeder
  // -----------------------------------------------------------------------------------------------

  /** Leaves a delivery for a source now, and writes it down. */
  private def leave(of: Source, delivery: Delivery): Unit = {
    deployment.leave(of, delivery)
    left.add((of.id, delivery, Instant.now())): Unit
  }

  /**
   * Starts the demo: the first delivery of each source is left, and then the roles start, with
   * the feeder leaving the others meanwhile, `every` apart.
   *
   * @param deliveries the deliveries of each source, from the first: the `n`th of a source is
   *   left with the `n`th of the other, as far as each has one. Each is made as it is left,
   *   where they are lazy
   * @param rounds how many rounds each source makes before it stops by itself; until it is
   *   asked to stop, if none. The compactor compacts until the sources have stopped
   * @param quarantines whether the compactor compacts the quarantines of Bronze as well
   * @param kills which processes of the roles are killed, and when; none, if none is
   */
  def start(
      deliveries: Map[SourceId, Seq[Delivery]],
      every: FiniteDuration,
      rounds: Option[Int],
      quarantines: Boolean = false,
      kills: Option[KillPlan] = None
  ): Unit = {
    val ofEach = deployment.sources.map(of => of -> deliveries.getOrElse(of.id, Nil))
    ofEach.foreach { case (of, all) => all.headOption.foreach(leave(of, _)) }
    if (ofEach.exists(_._2.lengthCompare(1) > 0)) {
      val feeder = new Thread(
        () =>
          try
            Iterator
              .from(1)
              .takeWhile(n => ofEach.exists(_._2.lengthCompare(n) > 0))
              .takeWhile(_ => !stopping.await(every.toMillis, TimeUnit.MILLISECONDS))
              .foreach(n => ofEach.foreach { case (of, all) => all.lift(n).foreach(leave(of, _)) })
          catch {
            case NonFatal(failure) =>
              problem(s"the feeder failed: ${MultiInstanceFacts.why(failure)}")
          },
        "demo-feeder"
      )
      feeder.setDaemon(true)
      feeder.start()
      feeders.add(feeder): Unit
    }
    deployment.sources.map(sourceRole(_, rounds, kills)).foreach { role =>
      sourceRoles.add(role)
      role.start()
    }
    val steps = compactorSteps(quarantines)
    steps.foreach { case (role, arguments) => compactions.put(role, arguments) }
    val compacting =
      new Role("compactor", KillPlan.Compactor, steps, None, kills, after = (_, _) => ())
    compactors.add(compacting)
    compacting.start()
  }

  private val feeders = new ConcurrentLinkedQueue[Thread]

  /**
   * Waits for each source to have made its rounds, and then for the compactor to end the
   * compaction in flight, once it is asked to stop.
   */
  def awaitRoles(): Unit = {
    sourceRoles.asScala.foreach(_.join())
    compactors.asScala.foreach { role =>
      role.stop()
      role.join()
    }
  }

  /**
   * Stops the feeder, and each role once its invocation in flight has ended; then drains each
   * source, at one time, and compacts once more each table whose compaction was killed.
   */
  def stopAndDrain(): Unit = {
    stopping.countDown()
    feeders.asScala.foreach(_.join())
    sourceRoles.asScala.foreach(_.stop())
    awaitRoles()
    val draining = deployment.sources.map { of =>
      val thread = new Thread(() => drain(of), s"demo-drain-${of.id}")
      thread.start()
      thread
    }
    draining.foreach(_.join())
    invocations
      .filter(_.ending == Ending.Killed)
      .map(_.role)
      .distinct
      .flatMap(role => Option(compactions.get(role)).map(role -> _))
      .foreach { case (role, arguments) =>
        val well = untilWell(() =>
          Some(invoke(s"last $role", arguments)).filter(_ != Ending.Exited(Main.Exit.Ok))
        )
        if (!well) problem(s"the last $role did not end in 0, $UntilWellSaid")
      }
  }

  /**
   * Makes an attempt until it ends well, which it says with no ending: again after a pause where
   * it ends in 2, its lease being another run's, for `LeasesFree` at most, since a process that
   * was killed holds its leases and its marks until their time to live is past; and again at
   * once where it ends otherwise, `DrainTries` times in all at most. Whether it ended well.
   */
  private def untilWell(attempt: () => Option[Ending]): Boolean = {
    val deadline = LeasesFree.fromNow
    @tailrec
    def from(failed: Int): Boolean = attempt() match {
      case None => true
      case Some(Ending.Exited(Main.Exit.SkippedLocked)) if deadline.hasTimeLeft() =>
        Thread.sleep(LeasePause.toMillis)
        from(failed)
      case Some(_) => if (failed + 1 < DrainTries) from(failed + 1) else false
    }
    from(0)
  }

  private def drain(of: Source): Unit =
    try {
      val drained =
        Option(drainedSince.get(of.id)).exists(began => lastLeft(of).forall(_.isBefore(began)))
      if (!drained) {
        def round(): Option[Ending] =
          Seq(Layer.Bronze, Layer.Silver).iterator
            .map(layer => invoke(s"drain of ${roleOf(of, layer)}", deployment.run(of, layer)))
            .find(_ != Ending.Exited(Main.Exit.Ok))
        if (!untilWell(() => round()))
          problem(
            s"${of.id} was not drained: its runs into Bronze and then into Silver did not both " +
              s"end in 0, $UntilWellSaid"
          )
      }
    } catch {
      case NonFatal(failure) =>
        problem(s"the drain of ${of.id} failed: ${MultiInstanceFacts.why(failure)}")
    }
}

object DemoLauncher {

  /** What a role is called in the journal: the runs of a source into a layer, a compaction. */
  def roleOf(of: Source, layer: Layer): String = s"${of.id} into ${layer.name}"
  def compactionOf(layer: Layer): String = s"compaction of ${layer.name}"
  def quarantineCompactionOf(of: Source, layer: Layer): String =
    s"compaction of the quarantine of ${of.id} in ${layer.name}"

  /**
   * How many rounds of a run into Bronze and one into Silver a source is drained in, at most, or
   * tries a last compaction is made in, where none ends in 2.
   */
  val DrainTries = 3

  /**
   * How long the leases and the marks that a process held when it was killed may take to run
   * out: twice their time to live, which the profile of the demo leaves at its default, and a
   * minute. A drain or a last compaction that ends in 2 is made again for that long.
   */
  val LeasesFree: FiniteDuration = Profile.Leases.Default.ttl * 2 + 1.minute

  /** The pause before a drain or a last compaction that ended in 2 is made again. */
  val LeasePause: FiniteDuration = 10.seconds

  private val UntilWellSaid =
    s"in $DrainTries tries that ended otherwise than in 2, or in ${LeasesFree.toMinutes} minutes"

  /**
   * A process that the plan of the kills was to kill (`KillPlan`), and what came of it.
   *
   * @param after how long after its start the plan was to kill it
   * @param role its role, as the journal has it
   * @param name its files in the directory of the journal, `NNN-role`
   * @param launched when it was started, by the clock of this machine
   * @param killed when it was killed, by the same clock; none, for one that ended first
   * @param endedFirst the code that it ended in before it was killed, for one that did
   * @param doing what the last line of its log said when it was killed; none, where it had
   *   logged nothing yet
   */
  final case class Kill(
      planned: KillPlan.Process,
      after: FiniteDuration,
      role: String,
      name: String,
      pid: Long,
      launched: Instant,
      killed: Option[Instant],
      endedFirst: Option[Int],
      doing: Option[String]
  )

  /** What the loggers of the engine are named from. */
  private val EngineLogger = "lakehouse."

  /** The most of the message of a line of the log that is said of a process that was killed. */
  private val MaxSaid = 200

  /** A line of the log, as a person reads what a process was doing: where, what, and of what. */
  def saidOf(line: CommandProcess.LogLine): String = {
    val message =
      if (line.message.length > MaxSaid) line.message.take(MaxSaid) + "…" else line.message
    val of = Seq(
      line.context.get("run_id").map(run => s"run $run"),
      line.context.get("layer"),
      line.context.get("batch_seq").map(batch => s"batch $batch")
    ).flatten
    s"${line.logger.split('.').last}: \"$message\"" +
      (if (of.isEmpty) "" else of.mkString(" (", ", ", ")"))
  }

  /**
   * How much memory the demo took, as Linux says it (the resident memory of each process): the
   * most that the processes of the demo, the JVM of the tests and its parent had at one time,
   * and of it the processes of the demo, and how many they were then; the most processes of the
   * demo at one time; and the least memory that the machine had available.
   */
  final case class Memory(
      mostMb: Long,
      processesMb: Long,
      processes: Int,
      mostProcesses: Int,
      leastAvailableMb: Long
  ) {
    override def toString: String =
      s"at most $mostMb MB, the JVM of the tests and its parent with $processes processes of " +
        s"the demo, which had $processesMb MB of it; $mostProcesses processes of the demo at " +
        s"most at one time; the machine had $leastAvailableMb MB available at the least"
  }

  /**
   * Samples the memory of this JVM, of the processes that it started, of its parent and of the
   * machine, every second, until it is stopped; on a machine with no `/proc`, nothing.
   */
  final class MemorySampler {
    private val peak = new AtomicReference[Option[Memory]](None)
    private val running = new AtomicBoolean(true)
    private val thread = new Thread(
      () =>
        while (running.get) {
          sample()
          Thread.sleep(1000)
        },
      "demo-memory"
    )
    thread.setDaemon(true)

    def start(): MemorySampler = { thread.start(); this }

    /** Stops sampling, and says the most that was taken. */
    def stop(): Option[Memory] = {
      running.set(false)
      thread.join()
      peak.get
    }

    private def kbOf(file: String, field: String): Option[Long] =
      Try(
        Files
          .readAllLines(java.nio.file.Paths.get(file), UTF_8)
          .asScala
          .collectFirst {
            case line if line.startsWith(s"$field:") => line.split("\\s+")(1).toLong
          }
      ).toOption.flatten

    private def rssMb(pid: Long): Long = kbOf(s"/proc/$pid/status", "VmRSS").getOrElse(0L) / 1024

    private def sample(): Unit = {
      val self = ProcessHandle.current()
      val demo = self.descendants().iterator().asScala.toVector.filter(_.isAlive)
      val processesMb = demo.map(handle => rssMb(handle.pid())).sum
      val ownMb = rssMb(self.pid()) + self.parent().map[Long](h => rssMb(h.pid())).orElse(0L)
      kbOf("/proc/meminfo", "MemAvailable").map(_ / 1024).foreach { availableMb =>
        val now = Memory(ownMb + processesMb, processesMb, demo.size, demo.size, availableMb)
        peak.updateAndGet {
          case None => Some(now)
          case Some(before) =>
            val most = if (now.mostMb > before.mostMb) now else before
            Some(
              most.copy(
                mostProcesses = before.mostProcesses.max(demo.size),
                leastAvailableMb = before.leastAvailableMb.min(availableMb)
              )
            )
        }: Unit
      }
    }
  }
}
