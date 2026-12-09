package lakehouse.ingestion.it.logging

import java.sql.SQLException

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.LogContext
import lakehouse.ingestion.engine.control.{Application, LeaseHeartbeat}
import lakehouse.ingestion.it.support.{CapturedLogs, LocalSparkSuite}
import org.apache.spark.SparkContext
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}
import org.slf4j.MDC

/**
 * What the lines of a run are said to be of (`LogContext`, discovery §15, P11.6): its run, its
 * source, its layer and its batch, on the thread of the run, in the tasks of the jobs that it
 * starts, and on the threads of the heartbeat of its lease; and nothing of it once it ended.
 * What the runs of a command log, and what the log of the command line writes of it, is in
 * `RunLogContextSpec`.
 */
final class LogContextSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach
    with Eventually {

  import LogContextSpec._

  private def context: SparkContext = spark.sparkContext

  override def afterEach(): Unit =
    try {
      MDC.clear()
      Fields.foreach(field => context.setLocalProperty(Prefix + field, null))
    } finally super.afterEach()

  private def onTheThread: Map[String, String] =
    Option(MDC.getCopyOfContextMap).map(_.asScala.toMap).getOrElse(Map.empty)

  private def ofItsTasks: Map[String, Option[String]] =
    Fields.map(field => field -> Option(context.getLocalProperty(Prefix + field))).toMap

  test("a run is said on its thread and in the local properties of its jobs, with no batch") {
    MDC.put(LogContext.Batch, "7")
    context.setLocalProperty(Prefix + LogContext.Batch, "7")

    LogContext.ofRun(Start, context) {
      onTheThread shouldBe OfTheRun
      ofItsTasks shouldBe OfTheRun.map { case (k, v) => k -> Some(v) } + (LogContext.Batch -> None)
    }
  }

  test("its batch is said from when it is known, and the run's context ends with the run") {
    LogContext.ofSource(Start.source) {
      LogContext.ofRun(Start, context) {
        LogContext.batch(Some(seq(3L)), context)
        onTheThread shouldBe OfTheRun + (LogContext.Batch -> "3")
        ofItsTasks(LogContext.Batch) shouldBe Some("3")
        LogContext.batch(None, context)
        onTheThread shouldBe OfTheRun
      }
      // The command goes on with its source, and with nothing of the run.
      onTheThread shouldBe Map(LogContext.Source -> Start.source.value)
      ofItsTasks.values.flatten shouldBe empty
    }
    onTheThread shouldBe Map.empty
  }

  test("what the thread had before is put back after a run that fails") {
    MDC.put("other", "kept")
    context.setLocalProperty(Prefix + LogContext.Run, "before")

    Try(LogContext.ofRun(Start, context) {
      LogContext.batch(Some(seq(1L)), context)
      throw new IllegalStateException("the run fails")
    }).isFailure shouldBe true

    onTheThread shouldBe Map("other" -> "kept")
    ofItsTasks shouldBe Fields.map(_ -> None).toMap + (LogContext.Run -> Some("before"))
  }

  test("each task of a job of the run has the run, its source, its layer and its batch") {
    val seen = LogContext.ofRun(Start, context) {
      LogContext.batch(Some(seq(3L)), context)
      contexts(context, tasks = 4)
    }

    seen should have size 4
    all(seen.map(_.view.filterKeys(_.startsWith(Prefix)).toMap)) shouldBe
      (OfTheRun + (LogContext.Batch -> "3")).map { case (k, v) => (Prefix + k) -> v }
  }

  test("the lines of the threads of the heartbeat of a lease are of the run that holds it") {
    val (_, logged) = CapturedLogs.of(classOf[LeaseHeartbeat]) {
      LogContext.ofRun(Start, context) {
        LogContext.batch(Some(seq(3L)), context)
        // A renewal that fails, which the heartbeat warns of from one of its threads.
        val heartbeat = new LeaseHeartbeat(
          "the lease",
          LeaseTiming(2.seconds),
          System.nanoTime(),
          () => throw new SQLException("the database is not there")
        )
        try
          eventually(timeout(Span(10, Seconds))) {
            heartbeat.lost should not be empty
          }
        finally heartbeat.close()
      }
    }

    val warned = logged.filter(_.message.contains("was not renewed"))
    warned should not be empty
    all(warned.map(_.context)) shouldBe OfTheRun + (LogContext.Batch -> "3")
    val lost = logged.filter(_.message.contains("is lost"))
    lost should not be empty
    all(lost.map(_.context)) shouldBe OfTheRun + (LogContext.Batch -> "3")
  }
}

object LogContextSpec {

  private val Prefix = LogContext.OfSparkTasks

  private val Fields = Seq(LogContext.Run, LogContext.Source, LogContext.Layer, LogContext.Batch)

  private val Start = RunStart(
    RunId.generate(),
    SourceId.parse("sales.orders").toOption.get,
    Layer.Silver,
    RunKind.Regular,
    Application.instance,
    Application.version,
    "c0ffee"
  )

  private def seq(value: Long): BatchSeq = BatchSeq.of(value).toOption.get

  private val OfTheRun = Map(
    LogContext.Run -> Start.id.toString,
    LogContext.Source -> "sales.orders",
    LogContext.Layer -> "silver"
  )

  /** The MDC of each task of a job of `tasks` tasks, as the task saw it. */
  private def contexts(context: SparkContext, tasks: Int): Seq[Map[String, String]] =
    context
      .parallelize(0 until tasks, tasks)
      .map(_ => Option(MDC.getCopyOfContextMap).map(_.asScala.toMap).getOrElse(Map.empty))
      .collect()
      .toSeq
}
