package lakehouse.ingestion.it.spark

import scala.jdk.CollectionConverters._
import scala.util.Try

import lakehouse.ingestion.it.support.{CapturedLogs, LocalSparkSuite}
import org.apache.logging.log4j.Level
import org.apache.spark.SparkContext
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.slf4j.MDC

/**
 * What Spark 4.1 puts in the context of the lines that its tasks log (the MDC): the facts that
 * the context of the lines of a run, on the threads where Spark runs its tasks, is built on
 * (discovery §17, P11.6).
 *
 * A task runs on a thread of Spark's, and not on the thread that started its job, so the MDC of
 * that thread is not in it. Spark copies to the MDC of each task the local properties of its
 * job whose names start with `mdc.`, with their names as they are, and the name of the task;
 * and takes them off its thread when the task ends. A line that Spark logs on that thread, as
 * the error of a task that fails, has them; a line that it logs elsewhere, as the warning of
 * the scheduler that the task was lost, has none. With its structured logging off, as it is by
 * default, Spark puts nothing else of its own in the context of a line.
 *
 * Characterisation tests with no code of the application, for an upgrade of Spark to fail here
 * with the assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class SparkTaskMdcContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach {

  import SparkTaskMdcContractSpec._

  private def context: SparkContext = spark.sparkContext

  override def afterEach(): Unit =
    try {
      context.setLocalProperty(Property, null)
      MDC.clear()
    } finally super.afterEach()

  test("a local property mdc.* of a job is in the context of each of its tasks, as it is named") {
    context.setLocalProperty(Property, "r-1")
    val seen = contexts(context, tasks = 4)

    seen should have size 4
    all(seen.map(_._2.keySet)) shouldBe Set(Property, TaskName)
    all(seen.map(_._2(Property))) shouldBe "r-1"
  }

  test("the context of the thread that starts a job is not in its tasks") {
    MDC.put("run_id", "r-1")
    val seen = contexts(context, tasks = 4)

    all(seen.map(_._2.keySet)) shouldBe Set(TaskName)
  }

  test("what a task had in its context is taken off its thread when it ends") {
    context.setLocalProperty(Property, "r-1")
    val first = contexts(context, tasks = 8)
    context.setLocalProperty(Property, null)
    val second = contexts(context, tasks = 8)

    // The same threads of Spark's ran both jobs.
    second.map(_._1).toSet.intersect(first.map(_._1).toSet) should not be empty
    all(second.map(_._2.keySet)) shouldBe Set(TaskName)
  }

  test(
    "the error that Spark logs of a task that fails has the property, and the warning of the " +
      "scheduler that the task was lost has nothing"
  ) {
    context.setLocalProperty(Property, "r-1")
    val (_, logged) = CapturedLogs.under("org.apache.spark", Level.WARN) {
      Try(context.parallelize(Seq(1), 1).map(failing).collect())
    }

    val task = logged.filter(_.message.startsWith("Exception in task"))
    task.map(_.logger) shouldBe Seq("org.apache.spark.executor.Executor")
    task.head.context.keySet shouldBe Set(Property, TaskName)
    task.head.context(Property) shouldBe "r-1"
    val lost = logged.filter(_.message.startsWith("Lost task"))
    lost.map(_.logger) shouldBe Seq("org.apache.spark.scheduler.TaskSetManager")
    lost.head.context shouldBe Map.empty
  }
}

object SparkTaskMdcContractSpec {

  /** A local property of the kind that Spark copies to the MDC of a task. */
  private val Property = "mdc.run_id"

  /** The field of the MDC of a task where Spark puts its name. */
  private val TaskName = "task_name"

  /**
   * The thread of each task of a job of `tasks` tasks, by its id (Spark names a thread after
   * each task that it runs), and its MDC as the task saw it.
   */
  private def contexts(context: SparkContext, tasks: Int): Seq[(Long, Map[String, String])] =
    context
      .parallelize(0 until tasks, tasks)
      .map(_ => (Thread.currentThread.getId, copyOfTheContext()))
      .collect()
      .toSeq

  private def copyOfTheContext(): Map[String, String] =
    Option(MDC.getCopyOfContextMap).map(_.asScala.toMap).getOrElse(Map.empty)

  private def failing(i: Int): Int = throw new IllegalStateException(s"task $i fails")
}
