package lakehouse.ingestion.engine

import java.util.Collections

import lakehouse.ingestion.core.config.SourceId
import lakehouse.ingestion.core.control.{BatchSeq, RunStart}
import org.apache.spark.SparkContext
import org.slf4j.MDC

/**
 * What a line of the log is of (discovery §15): the run, its source, its layer, and its batch
 * once it has one. They are put in the context of the lines that a thread logs (the MDC of
 * slf4j), and in the local properties of the jobs of Spark that the thread starts, which Spark
 * puts in the context of each of their tasks as `mdc.<name>` (`SparkTaskMdcContractSpec`). The
 * log of the command line writes the four, by either name, and nothing else of the context. None
 * of them is a value of a source.
 *
 * They are of a thread, and of a body: what the thread had before is put back after it. A run
 * that a command runs after another has its own, and nothing of a run is left on the thread once
 * it ended. A thread that the engine starts has none, unless it is given them (`LeaseHeartbeat`).
 */
object LogContext {

  val Run = "run_id"
  val Source = "source_id"
  val Layer = "layer"
  val Batch = "batch_seq"

  /** What Spark names a local property of a job by, in the context of its tasks. */
  val OfSparkTasks = "mdc."

  private val Fields = Seq(Run, Source, Layer, Batch)

  /** Does `body` with the lines of the thread said to be of `source`: a command, before its run. */
  def ofSource[T](source: SourceId)(body: => T): T =
    within(Map(Source -> Some(source.value)), spark = None)(body)

  /**
   * Does `body` with the lines of the thread, and the jobs of Spark that it starts, said to be of
   * the run of `start`: of its source and its layer, and of no batch until one is said.
   */
  def ofRun[T](start: RunStart, spark: SparkContext)(body: => T): T =
    within(
      Map(
        Run -> Some(start.id.toString),
        Source -> Some(start.source.value),
        Layer -> Some(start.layer.name),
        Batch -> None
      ),
      Some(spark)
    )(body)

  /**
   * Says the batch of the run of the thread, or that it has none: until the context of the run
   * ends, so that how a run ended is said with its batch.
   */
  def batch(seq: Option[BatchSeq], spark: SparkContext): Unit =
    put(Batch, seq.map(_.value.toString), Some(spark))

  private def within[T](fields: Map[String, Option[String]], spark: Option[SparkContext])(
      body: => T
  ): T = {
    val context = Option(MDC.getCopyOfContextMap)
    val properties =
      spark.map(on => Fields.map(field => field -> on.getLocalProperty(OfSparkTasks + field)))
    try {
      fields.foreach { case (field, value) => put(field, value, spark) }
      body
    } finally {
      MDC.setContextMap(context.getOrElse(Collections.emptyMap[String, String]()))
      for (on <- spark; (field, value) <- properties.getOrElse(Nil))
        on.setLocalProperty(OfSparkTasks + field, value)
    }
  }

  private def put(field: String, value: Option[String], spark: Option[SparkContext]): Unit = {
    value.fold(MDC.remove(field))(MDC.put(field, _))
    spark.foreach(_.setLocalProperty(OfSparkTasks + field, value.orNull))
  }
}
