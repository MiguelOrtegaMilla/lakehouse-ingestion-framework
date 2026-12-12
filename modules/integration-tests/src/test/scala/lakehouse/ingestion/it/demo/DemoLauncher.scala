package lakehouse.ingestion.it.demo

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{Source, SourceId}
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
 * '''To stop''', the feeder stops, and each role once its invocation in flight has ended. Then
 * each source is '''drained''': a run into Bronze and then one into Silver, until both end in 0,
 * so that Silver has every delivery. A source whose last round, into Bronze and then into Silver,
 * ended in 0 twice and began after its last delivery is drained already. After a process that
 * was killed, each table is compacted once more, which finds what a compaction that died
 * committed (ADR-0033 §6).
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

  /** Starts a command, waits for it to end, and writes it down: how it ended. */
  def invoke(role: String, arguments: Seq[String]): Ending = {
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
    val ending = process.endedWithin(within) match {
      case Some(code) => Ending.Exited(code)
      case None =>
        process.signal("KILL")
        process.endedWithin(1.minute): Unit
        problem(s"the process of $name ($role) did not end within $within, and was killed")
        Ending.Killed
    }
    val ended = Instant.now()
    val errors = Try(Files.readAllLines(err, UTF_8).asScala.toSeq).getOrElse(Nil)
    journal.add(Invocation(role, arguments, process.pid, launched, ended, ending, errors)): Unit
    ending
  }

  // -----------------------------------------------------------------------------------------------
  // The roles
  // -----------------------------------------------------------------------------------------------

  /**
   * A chain of invocations, one after another, a round of its steps at a time, until it is asked
   * to stop, which it does between two invocations, or has made `rounds` rounds.
   *
   * @param after what is done with when a round began and how each of its steps ended
   */
  final private class Role(
      name: String,
      steps: Seq[(String, Seq[String])],
      rounds: Option[Int],
      after: (Instant, Seq[Ending]) => Unit
  ) {
    private val asked = new AtomicBoolean(false)
    private val thread = new Thread(
      () =>
        try {
          var made = 0
          while (!asked.get && rounds.forall(made < _)) {
            val began = Instant.now()
            val ended = steps.iterator
              .takeWhile(_ => !asked.get)
              .map { case (role, arguments) => invoke(role, arguments) }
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

  private def sourceRole(of: Source, rounds: Option[Int]): Role = {
    val steps =
      Seq(Layer.Bronze, Layer.Silver).map(layer => roleOf(of, layer) -> deployment.run(of, layer))
    new Role(
      of.id.value,
      steps,
      rounds,
      after = (began, ended) =>
        if (ended.size == steps.size && ended.forall(_ == Ending.Exited(Main.Exit.Ok)))
          drainedSince.put(of.id, began): Unit
        else drainedSince.remove(of.id): Unit
    )
  }

  /**
   * The compactor: for as long as it is not asked to stop.
   *
   * @param quarantines whether it compacts the quarantine of Bronze of each source as well
   */
  private def compactor(quarantines: Boolean): Role = {
    val tables = Seq(
      compactionOf(Layer.Bronze) -> deployment.compact(deployment.shop, Layer.Bronze),
      compactionOf(Layer.Silver) -> deployment.compact(deployment.web, Layer.Silver)
    )
    val steps =
      if (!quarantines) tables
      else
        deployment.sources.flatMap { of =>
          tables :+
            (quarantineCompactionOf(of, Layer.Bronze) ->
              deployment.compact(of, Layer.Bronze, quarantine = true))
        }
    new Role("compactor", steps, rounds = None, after = (_, _) => ())
  }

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
   */
  def start(
      deliveries: Map[SourceId, Seq[Delivery]],
      every: FiniteDuration,
      rounds: Option[Int],
      quarantines: Boolean = false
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
    deployment.sources.map(sourceRole(_, rounds)).foreach { role =>
      sourceRoles.add(role)
      role.start()
    }
    val compacting = compactor(quarantines)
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
   * source, at one time, and compacts each table after a process that was killed.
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
    if (invocations.exists(_.ending == Ending.Killed))
      Seq(
        compactionOf(Layer.Bronze) -> deployment.compact(deployment.shop, Layer.Bronze),
        compactionOf(Layer.Silver) -> deployment.compact(deployment.web, Layer.Silver)
      ).foreach { case (role, arguments) => invoke(s"last $role", arguments): Unit }
  }

  private def drain(of: Source): Unit =
    try {
      val drained =
        Option(drainedSince.get(of.id)).exists(began => lastLeft(of).forall(_.isBefore(began)))
      if (!drained) {
        def round(): Boolean =
          Seq(Layer.Bronze, Layer.Silver).forall { layer =>
            invoke(s"drain of ${roleOf(of, layer)}", deployment.run(of, layer)) ==
              Ending.Exited(Main.Exit.Ok)
          }
        if (!Iterator.fill(DrainTries)(()).exists(_ => round()))
          problem(
            s"${of.id} was not drained: in none of $DrainTries rounds did its runs into Bronze " +
              "and then into Silver both end in 0"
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

  /** How many rounds of a run into Bronze and one into Silver a source is drained in, at most. */
  val DrainTries = 3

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
