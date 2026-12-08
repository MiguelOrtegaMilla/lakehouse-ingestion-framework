package lakehouse.ingestion.it.support

import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.engine.RunJobs
import org.apache.spark.scheduler.{
  JobSucceeded,
  SparkListener,
  SparkListenerJobEnd,
  SparkListenerJobStart,
  SparkListenerTaskEnd
}
import org.apache.spark.sql.SparkSession

/**
 * Records that take their time, for the tests that stop a job of Spark that is slow for real,
 * and that then ask what its tasks did. The tasks of a local session run in the JVM of the
 * test, so they count here; each test counts under a pace of its own.
 */
object Pace {

  private val begun = new ConcurrentHashMap[String, AtomicLong]
  private val finished = new ConcurrentHashMap[String, AtomicLong]
  private val broken = new ConcurrentHashMap[String, AtomicLong]

  private def count(in: ConcurrentHashMap[String, AtomicLong], pace: String): AtomicLong =
    in.computeIfAbsent(pace, _ => new AtomicLong)

  /** A pace that no other test counts under. */
  def fresh(): String = s"pace-${UUID.randomUUID()}"

  /** The records of a pace that a task started on. */
  def started(pace: String): Long = count(begun, pace).get()

  /** The records of a pace that a task got through. */
  def done(pace: String): Long = count(finished, pace).get()

  /** The records of a pace that a task was interrupted in the middle of. */
  def interrupted(pace: String): Long = count(broken, pace).get()

  /** How many records the tasks of a pace got through in the second that follows. */
  def doneInTheNextSecond(pace: String): Long = {
    val before = done(pace)
    Thread.sleep(1000)
    done(pace) - before
  }

  /** A record that takes `millis`, and says under `pace` how it went. */
  def paced(pace: String, millis: Long): Int => Int = { record =>
    count(begun, pace).incrementAndGet()
    try Thread.sleep(millis)
    catch {
      case e: InterruptedException =>
        count(broken, pace).incrementAndGet()
        throw e
    }
    count(finished, pace).incrementAndGet()
    record
  }
}

/**
 * The jobs of a session, as Spark says them to a listener: each with its tags, and how it
 * ended. A listener hears of a job some time after it happened, and in the order in which
 * things happened: `settle` waits until what happened so far has been heard.
 */
final class HeardJobs(spark: SparkSession) {
  import HeardJobs._

  private val starts = new ConcurrentLinkedQueue[Started]
  private val ends = new ConcurrentHashMap[Int, Boolean]

  spark.sparkContext.addSparkListener(new SparkListener {
    override def onJobStart(job: SparkListenerJobStart): Unit = {
      val tags = Option(job.properties).flatMap(p => Option(p.getProperty(JobTags)))
      starts.add(Started(job.jobId, tags.fold(Set.empty[String])(_.split(',').toSet))): Unit
    }
    override def onJobEnd(job: SparkListenerJobEnd): Unit =
      ends.put(job.jobId, job.jobResult == JobSucceeded): Unit
  })

  /** The jobs that started, in the order they did. The jobs of `settle` are not among them. */
  def started: Seq[Started] =
    starts.asScala.toSeq.filterNot(_.tags.exists(_.startsWith(OwnTag)))

  /** The jobs that started with this tag, in the order they did. */
  def tagged(tag: String): Seq[Started] = started.filter(_.tags.contains(tag))

  /** Whether a job ended well; none, if it has not been heard to end. */
  def succeeded(job: Int): Option[Boolean] = Option(ends.get(job)).map(_.booleanValue)

  /**
   * Waits until every job that ended before this was asked has been heard of. A job of its own
   * is run and heard to end: what happened before it was said before it.
   */
  def settle(): Unit = {
    val tag = s"$OwnTag${UUID.randomUUID()}"
    spark.sparkContext.addJobTag(tag)
    try spark.sparkContext.parallelize(Seq(1), 1).count(): Unit
    finally spark.sparkContext.removeJobTag(tag)

    val deadline = System.nanoTime() + SettleNanos
    def heard: Boolean = starts.asScala.exists(job => job.tags(tag) && ends.containsKey(job.id))
    while (!heard) {
      if (System.nanoTime() > deadline)
        throw new IllegalStateException("the listener did not hear of a job that ended")
      Thread.sleep(10)
    }
  }
}

object HeardJobs {

  /** @param tags the tags of the thread that started the job */
  final case class Started(id: Int, tags: Set[String])

  /** The property of a job that has its tags, as Spark writes them: one text, with commas. */
  val JobTags = "spark.job.tags"

  private val OwnTag = "heard-"
  private val SettleNanos = 30L * 1000 * 1000 * 1000
}

/**
 * What a hook does as another process would, on the thread of the run that the hook is in: a run
 * that takes the lease of that run, above all.
 *
 * Spark marks a job with every tag of the thread that starts it, and the thread of a run has the
 * run's (`RunJobs`). A run started in a hook of another has its own tag on the thread and the
 * other's: every job of it would be marked as the other's too, and stopped with them where the
 * other finds its lease lost, which it does by its heartbeat, on a thread of its own, at any time.
 * No process of the engine runs one run within another, so the tags of runs are taken off the
 * thread for what is done here, and put back after. The jobs that it starts are heard, and those
 * that have the tag of a run all the same are said (`marked`), for the test to ask once the run
 * that the hook is in is over: a hook that failed would be a failure of that run.
 */
final class AnotherProcess(spark: SparkSession) {
  import AnotherProcess._

  private val found = new ConcurrentLinkedQueue[Int]

  /** `body`, with no tag of a run on the thread. */
  def apply[T](body: => T): T = {
    val context = spark.sparkContext
    val ofRuns = context.getJobTags().filter(_.startsWith(RunJobs.TagPrefix))
    val own = s"$OwnTag${UUID.randomUUID()}"
    @volatile var heard = false
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = {
        val tags = Option(job.properties)
          .flatMap(p => Option(p.getProperty(HeardJobs.JobTags)))
          .fold(Set.empty[String])(_.split(',').toSet)
        if (tags(own)) heard = true
        else if (tags.exists(ofRuns)) found.add(job.jobId): Unit
      }
    }
    context.addSparkListener(listener)
    ofRuns.foreach(context.removeJobTag)
    try {
      val result = body
      // A job of its own, heard to start: every job that started before it has been heard.
      context.addJobTag(own)
      try context.parallelize(Seq(1), 1).count(): Unit
      finally context.removeJobTag(own)
      val deadline = System.nanoTime() + SettleNanos
      while (!heard) {
        if (System.nanoTime() > deadline)
          throw new IllegalStateException("the listener did not hear of a job that started")
        Thread.sleep(10)
      }
      result
    } finally {
      ofRuns.foreach(context.addJobTag)
      context.removeSparkListener(listener)
    }
  }

  /** The jobs started by what was done here that had the tag of a run all the same. */
  def marked: Seq[Int] = found.asScala.toSeq
}

object AnotherProcess {
  private val OwnTag = "another-process-"
  private val SettleNanos = 30L * 1000 * 1000 * 1000
}

/**
 * How many tasks Spark ran while something was done, for the tests that hold a piece of work to
 * a number of them. A listener hears of a task some time after it ended, and in the order in
 * which things happened: a job of its own is run afterwards and heard to end, before the tasks
 * are counted.
 */
object TasksRun {

  private val OwnTag = "tasks-run-"
  private val SettleNanos = 30L * 1000 * 1000 * 1000

  /** The tasks that ended while `work` was done, in any session of the context of `spark`. */
  def during(spark: SparkSession)(work: => Unit): Long = {
    val context = spark.sparkContext
    val tag = s"$OwnTag${UUID.randomUUID()}"
    val ended = new AtomicLong
    val own = new AtomicLong(-1L)
    @volatile var heard = false
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = {
        val tags = Option(job.properties).flatMap(p => Option(p.getProperty(HeardJobs.JobTags)))
        if (tags.exists(_.split(',').contains(tag))) own.set(job.jobId.toLong)
      }
      override def onTaskEnd(task: SparkListenerTaskEnd): Unit = { ended.incrementAndGet(): Unit }
      override def onJobEnd(job: SparkListenerJobEnd): Unit =
        if (job.jobId.toLong == own.get()) heard = true
    }
    context.addSparkListener(listener)
    try {
      work
      context.addJobTag(tag)
      try context.parallelize(Seq(1), 1).count(): Unit
      finally context.removeJobTag(tag)
      val deadline = System.nanoTime() + SettleNanos
      while (!heard) {
        if (System.nanoTime() > deadline)
          throw new IllegalStateException("the listener did not hear of a job that ended")
        Thread.sleep(10)
      }
      // But for the one task of the job that was run to hear the others.
      ended.get() - 1
    } finally context.removeSparkListener(listener)
  }
}

/**
 * The jobs that Spark ran while something was done, and the names of what their stages read,
 * for the tests that ask what Delta made of a write: a copy that it keeps of rows has the name
 * that it gave it (`RDD.setName`). They are heard as `TasksRun` hears tasks.
 */
object JobsRun {

  /** @param named the names of the RDDs that their stages are made of, of those that have one */
  final case class Heard(jobs: Int, named: Set[String])

  private val OwnTag = "jobs-run-"
  private val SettleNanos = 30L * 1000 * 1000 * 1000

  /** The jobs that started while `work` was done, in any session of the context of `spark`. */
  def during(spark: SparkSession)(work: => Unit): Heard = {
    val context = spark.sparkContext
    val tag = s"$OwnTag${UUID.randomUUID()}"
    val jobs = new AtomicLong
    val named = ConcurrentHashMap.newKeySet[String]()
    val own = new AtomicLong(-1L)
    @volatile var heard = false
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = {
        val tags = Option(job.properties).flatMap(p => Option(p.getProperty(HeardJobs.JobTags)))
        if (tags.exists(_.split(',').contains(tag))) own.set(job.jobId.toLong)
        else {
          jobs.incrementAndGet()
          job.stageInfos.foreach(_.rddInfos.foreach(rdd => Option(rdd.name).foreach(named.add)))
        }
      }
      override def onJobEnd(job: SparkListenerJobEnd): Unit =
        if (job.jobId.toLong == own.get()) heard = true
    }
    context.addSparkListener(listener)
    try {
      work
      context.addJobTag(tag)
      try context.parallelize(Seq(1), 1).count(): Unit
      finally context.removeJobTag(tag)
      val deadline = System.nanoTime() + SettleNanos
      while (!heard) {
        if (System.nanoTime() > deadline)
          throw new IllegalStateException("the listener did not hear of a job that ended")
        Thread.sleep(10)
      }
      Heard(jobs.get().toInt, named.asScala.toSet)
    } finally context.removeSparkListener(listener)
  }
}
