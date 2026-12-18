package lakehouse.ingestion.it.support

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.duration._

import org.apache.spark.TaskContext
import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, SparkPlugin}

/**
 * A point of wait in the tasks of Spark, for a test to hold a job at, as `HeldMain` holds a
 * process at a point of the engine: a plugin of the session (`HeldTasks.Setting`), whose side of
 * the executor is asked as each task starts, on the thread of the task.
 *
 * While a test holds the tasks of a tag (`hold`), every task of a job that has it waits there
 * until the test lets it go: the job is running, with nothing of it read or written, for as long
 * as the test says, whatever the job has to do. It is how a test has a job last longer than a
 * time, without a table that takes that long to write.
 *
 * A task that waits there is not woken by its job being stopped, which interrupts no thread
 * (`RunJobs`): whoever started the job is told at once that it was, and the task goes on once it
 * is let go, finds that it was killed, and ends.
 *
 * A session without a hold in course asks nothing of a task but a field.
 */
final class HeldTasks extends SparkPlugin {

  // A plugin may have no side of the driver.
  override def driverPlugin(): DriverPlugin = null

  override def executorPlugin(): ExecutorPlugin = new ExecutorPlugin {
    override def onTaskStart(): Unit = HeldTasks.atTaskStart()
  }
}

object HeldTasks {

  /** What a session is given to have the point: the plugin, by its name. */
  val Setting: (String, String) = "spark.plugins" -> classOf[HeldTasks].getName

  /** The property of a job that has its tags, as Spark hands it to its tasks. */
  private val JobTags = "spark.job.tags"

  /** How long a task waits at most: far longer than a test takes, and not for ever. */
  private val AtMost = 10.minutes

  /**
   * The tasks of the jobs of a tag, held.
   *
   * @param tag what the tags of a job are to have for its tasks to wait: a tag, or part of one
   * @param tasks how many of them wait at the most: the first that start. Every one, unless a
   *   test leaves the others their way, and with them a thread of the session for the jobs of
   *   whatever else it runs meanwhile: a task that waits has one for as long as it waits
   */
  final class Hold private[HeldTasks] (val tag: String, tasks: Int) {
    private[HeldTasks] val toHold = new AtomicInteger(tasks)
    private[HeldTasks] val reached = new CountDownLatch(1)
    private[HeldTasks] val released = new CountDownLatch(1)

    /** Waits until a task waits at the point: whether one did, within the time. */
    def awaitHeld(within: FiniteDuration): Boolean =
      reached.await(within.toMillis, TimeUnit.MILLISECONDS)

    /** Whether a task has waited at the point. */
    def held: Boolean = reached.getCount == 0

    /** Lets every task that waits go on, and holds no other from here on. */
    def letGo(): Unit = {
      holding = holding.filterNot(_ eq this)
      released.countDown()
    }
  }

  @volatile private var holding = Option.empty[Hold]

  /**
   * Holds every task of a job whose tags have `tag`, or the first `tasks` of them that start,
   * from now until the hold is let go. One hold at a time: a JVM of tests has one session.
   */
  def hold(tag: String, tasks: Int = Int.MaxValue): Hold = {
    require(holding.isEmpty, s"the tasks of ${holding.map(_.tag)} are held already")
    val hold = new Hold(tag, tasks)
    holding = Some(hold)
    hold
  }

  private def atTaskStart(): Unit = holding.foreach { hold =>
    val tags = Option(TaskContext.get()).flatMap(task => Option(task.getLocalProperty(JobTags)))
    if (tags.exists(_.contains(hold.tag)) && hold.toHold.getAndDecrement() > 0) {
      hold.reached.countDown()
      hold.released.await(AtMost.toMillis, TimeUnit.MILLISECONDS): Unit
    }
  }
}
