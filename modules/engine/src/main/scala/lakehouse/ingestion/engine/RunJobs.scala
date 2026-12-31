package lakehouse.ingestion.engine

import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}

import scala.concurrent.duration.{DurationInt, FiniteDuration}

import lakehouse.ingestion.core.control.RunId
import org.apache.spark.sql.SparkSession

/**
 * The jobs of Spark that one run starts, marked as its own, so that they can be stopped the
 * moment the run loses its lease (ADR-0006) and no other job of the process is.
 *
 * '''A tag, and not a job group.''' A thread has one job group, which whatever runs on it may
 * set again, and any number of tags. The tag is the run's id, so stopping the jobs of a run
 * stops no job of another run of the same process.
 *
 * '''What is stopped is what is running.''' A job that the run starts afterwards is not: a run
 * asks for its lease before each step that starts one (`LeasedRun.verify`).
 *
 * '''No thread is interrupted.''' Spark stops a task between two of its records, which is soon
 * enough, and a task that is interrupted in the middle of what it does may leave more than
 * itself broken: a log line, or a file that others read. A query of Spark SQL would have its
 * tasks interrupted (`spark.sql.execution.interruptOnCancel` is on unless a session says
 * otherwise), so the thread of the run says that its jobs are not to be, which Spark SQL then
 * leaves as it is.
 *
 * '''A part of a run has a tag more''' (`part`), for the jobs of a step that is stopped by
 * itself with the run going on: those of a compaction that ran out of the time that it has
 * (ADR-0033 §2). Spark hears a request to stop the jobs of a tag some time after it is made, and
 * stops what has the tag then: by the tag of the run, a job that the run started after the step
 * would be stopped with it.
 *
 * What is assumed of Spark here is pinned by a test of its own, against the version that the
 * build has (`SparkJobCancellationContractSpec`).
 */
final class RunJobs(spark: SparkSession, run: RunId) {
  import RunJobs._

  private val context = spark.sparkContext

  /** What every job of the run is marked with. */
  val tag: String = s"$TagPrefix$run"

  /**
   * Runs `body` with every job that it starts marked as the run's. The mark is the thread's:
   * `body` is the run, on the thread that the run works on. Spark hands it on to the threads
   * that work for that one.
   */
  def during[T](body: => T): T = {
    val interrupting = context.getLocalProperty(InterruptOnCancel)
    context.addJobTag(tag)
    context.setInterruptOnCancel(false)
    try body
    finally {
      context.removeJobTag(tag)
      context.setLocalProperty(InterruptOnCancel, interrupting)
    }
  }

  /**
   * Stops the jobs of the run that are running, from any thread. It waits for nothing: it is
   * asked on the thread that found the lease lost, which has nothing else to wait for.
   *
   * @param reason what the job that is stopped fails with, for whoever reads its error
   */
  def stop(reason: String): Unit = context.cancelJobsWithTag(tag, reason)

  /**
   * Runs `body`, inside `during`, with every job that it starts marked as of the part `name`
   * of the run too: they are stopped with the run, and by themselves (`stopPart`).
   */
  def part[T](name: String)(body: => T): T = {
    context.addJobTag(tagOf(name))
    try body
    finally context.removeJobTag(tagOf(name))
  }

  /**
   * Stops the jobs of the part `name` of the run that are running, from any thread, and no
   * other job of the run: one that the run starts once the part has ended is not stopped,
   * whenever Spark hears this.
   *
   * @param reason what the job that is stopped fails with, for whoever reads its error
   */
  def stopPart(name: String, reason: String): Unit =
    context.cancelJobsWithTag(tagOf(name), reason)

  /**
   * Runs `body` as the part `name` of the run, with a time that it has: once `within` is past
   * the jobs of the part that are running are stopped, and stopped again until `body` has
   * ended, since what a part does may start a job after another. `body` is not: what it does
   * that is no job of Spark goes on, and it is told whether its time is past (`Time.past`),
   * to begin nothing more.
   *
   * @param reason what a job that is stopped fails with, for whoever reads its error
   * @return what `body` gave; what it threw is thrown, a job of its own that was stopped too
   */
  def partWithin[T](name: String, within: FiniteDuration, reason: String)(body: Time => T): T = {
    @volatile var stopped = false
    val timer = Executors.newSingleThreadScheduledExecutor(Timer)
    timer.scheduleWithFixedDelay(
      () => {
        stopped = true
        stopPart(name, reason)
      },
      within.toMillis,
      StopAgain.toMillis,
      TimeUnit.MILLISECONDS
    ): Unit
    try part(name)(body(new Time { override def past: Boolean = stopped }))
    finally {
      timer.shutdown()
      // What the part started after its jobs were last stopped.
      if (stopped) stopPart(name, reason)
    }
  }

  private def tagOf(part: String): String = s"$tag-$part"
}

object RunJobs {

  /** Before the id of a run, in the tag of its jobs. */
  val TagPrefix = "run-"

  /** The property of a thread that says whether the tasks of its jobs are interrupted. */
  private val InterruptOnCancel = "spark.job.interruptOnCancel"

  /** Whether the time that a part of a run has is past (`RunJobs.partWithin`). */
  trait Time {
    def past: Boolean
  }

  /** How often the jobs of a part whose time is past are stopped again, until it has ended. */
  private val StopAgain = 200.millis

  private val Timer: ThreadFactory = work => {
    val thread = new Thread(work, "run-part-time")
    thread.setDaemon(true)
    thread
  }
}
