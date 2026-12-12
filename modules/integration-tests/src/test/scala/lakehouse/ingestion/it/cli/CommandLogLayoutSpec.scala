package lakehouse.ingestion.it.cli

import java.nio.file.{Files, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import lakehouse.ingestion.engine.RunEnded
import lakehouse.ingestion.it.support.CommandProcess
import lakehouse.ingestion.it.support.CommandProcess.LogLine
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.appender.ConsoleAppender
import org.apache.logging.log4j.core.config.properties.PropertiesConfigurationFactory
import org.apache.logging.log4j.core.config.{Configuration, ConfigurationSource}
import org.apache.logging.log4j.core.impl.{ContextDataFactory, Log4jLogEvent}
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.layout.template.json.JsonTemplateLayout
import org.apache.logging.log4j.message.{
  Message,
  ObjectMessage,
  ParameterizedMessage,
  SimpleMessage,
  StringMapMessage
}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The configuration of the log of the command line, as it is deployed (`log4j2.properties` and
 * `lakehouse-ingestion/log-layout.json` of its classpath): what it writes of a line, read in a
 * configuration of its own, and not in that of the tests (discovery §15, P11.6).
 *
 * A line is a JSON object, on one line, whatever its message and its stack hold, with the
 * moment, the level, the logger, the thread, the message, the stack, and the run, the source,
 * the layer and the batch where its context has them, by the engine's names or by those of the
 * local properties of Spark's tasks; how its run ended, on the line that ends the log of a run
 * (`RunEnded`); and nothing else of its context. What univocity parsed of a
 * value too long is taken out of its message and of its stack, as the pattern of the log did
 * before (P8.11), and a stack longer than what the layout writes by default is written whole.
 * What a process logs as it is deployed is in `RunCommandLogsSpec`, `SilverRunCommandLogsSpec`
 * and `QuarantineCommandSpec`.
 */
final class CommandLogLayoutSpec extends AnyFunSuite with Matchers {

  import CommandLogLayoutSpec._

  private lazy val configuration: Configuration = {
    val path = Paths.get(sys.props("repo.root"), "modules/cli/src/main/resources/log4j2.properties")
    Using.resource(Files.newInputStream(path)) { in =>
      val read = new PropertiesConfigurationFactory()
        .getConfiguration(new LoggerContext("command-log-layout"), new ConfigurationSource(in))
      read.initialize()
      read
    }
  }

  private lazy val console: ConsoleAppender =
    configuration.getAppender[ConsoleAppender]("console")

  private lazy val layout: JsonTemplateLayout =
    console.getLayout.asInstanceOf[JsonTemplateLayout]

  private def line(event: LogEvent): (String, LogLine) = {
    val written = layout.toSerializable(event)
    written -> CommandProcess.logLine(written).getOrElse(fail(s"not a line of the log: $written"))
  }

  test("it logs to the error output, the application at INFO and Spark's libraries at WARN") {
    console.getTarget shouldBe ConsoleAppender.Target.SYSTEM_ERR
    configuration.getRootLogger.getLevel shouldBe Level.INFO
    Libraries.foreach(name => configuration.getLoggerConfig(name).getLevel shouldBe Level.WARN)
  }

  test(
    "a line is one JSON object with the moment in UTC, the level, the logger, the thread, the " +
      "message and an empty stack where nothing failed"
  ) {
    val (written, read) = line(event("planned the batch 3", None, Map.empty))

    written.count(_ == '\n') shouldBe 1
    fieldsOf(written) shouldBe Set("@timestamp", "log", "process", "message", "error")
    mapper.readTree(written).get("@timestamp").asText shouldBe "2026-12-09T10:15:30.123Z"
    read shouldBe LogLine(
      level = "INFO",
      logger = "lakehouse.ingestion.engine.IngestionService",
      thread = "main",
      message = "planned the batch 3",
      stackTrace = "",
      context = Map.empty
    )
  }

  test(
    "the run, the source, the layer and the batch are written by the engine's names and by " +
      "those of the properties of a task, and nothing else of the context"
  ) {
    val ofTheEngine =
      Map("run_id" -> "r-1", "source_id" -> "sales.orders", "layer" -> "bronze", "batch_seq" -> "3")
    val ofATask = Map(
      "mdc.run_id" -> "r-1",
      "mdc.source_id" -> "sales.orders",
      "mdc.layer" -> "bronze",
      "mdc.batch_seq" -> "3",
      "task_name" -> "task 0.0 in stage 1.0 (TID 2)",
      "mdc.other" -> "x"
    )

    Seq(ofTheEngine, ofATask).foreach { context =>
      val (written, read) = line(event("x", None, context))
      read.context shouldBe ofTheEngine
      fieldsOf(written) shouldBe Set("@timestamp", "log", "process", "message", "error") ++
        CommandProcess.ContextFields
    }
  }

  test(
    "the line that ends a run says how it ended: event.outcome of ECS, the status of its row " +
      "and the class of its failure, where its context has them"
  ) {
    val ofTheRun = Map("run_id" -> "r-1", "source_id" -> "sales.orders", "layer" -> "bronze")
    val failed = ofTheRun ++ Map(
      RunEnded.Outcome -> "failure",
      RunEnded.Status -> "FAILED",
      RunEnded.ErrorClass -> "permanent"
    )
    val (written, read) = line(event("the run r-1 ended: failure", None, failed))

    val json = mapper.readTree(written)
    json.at("/event/outcome").asText shouldBe "failure"
    fieldsOf(json.get("event").toString) shouldBe Set("outcome")
    (json.get("run_status").asText, json.get("error_class").asText) shouldBe ((
      "FAILED",
      "permanent"
    ))
    fieldsOf(written) shouldBe Set("@timestamp", "log", "process", "message", "error") ++
      ofTheRun.keySet ++ Set("event", "run_status", "error_class")
    read.context shouldBe ofTheRun
    read.ended shouldBe Map(
      "event.outcome" -> "failure",
      "run_status" -> "FAILED",
      "error_class" -> "permanent"
    )

    // A run that was skipped failed with nothing; one that does not know its row has none.
    val skipped =
      ofTheRun ++ Map(RunEnded.Outcome -> "unknown", RunEnded.Status -> "SKIPPED_LOCKED")
    line(event("x", None, skipped))._2.ended shouldBe
      Map("event.outcome" -> "unknown", "run_status" -> "SKIPPED_LOCKED")
    val unknown = ofTheRun ++ Map(RunEnded.Outcome -> "unknown", RunEnded.ErrorClass -> "transient")
    line(event("x", None, unknown))._2.ended shouldBe
      Map("event.outcome" -> "unknown", "error_class" -> "transient")
    // Any other line has none of them.
    line(event("x", None, ofTheRun))._2.ended shouldBe Map.empty
  }

  test(
    "what univocity parsed of a value too long is taken out of the message and of the stack, " +
      "which is written once"
  ) {
    val failure = new IllegalStateException(
      s"Job aborted: content parsed=$Secret",
      new RuntimeException(s"content parsed=$Secret")
    )
    val (written, read) = line(event(s"Lost task 0.0: content parsed=$Secret", Some(failure)))

    written should not include Secret
    read.message shouldBe "Lost task 0.0: content parsed=<not logged>"
    read.stackTrace should startWith(
      "java.lang.IllegalStateException: Job aborted: content parsed=<not logged>"
    )
    "IllegalStateException".r.findAllMatchIn(read.stackTrace).size shouldBe 1
  }

  test("a stack longer than what the layout writes by default is written whole") {
    val failure = deep(new RuntimeException("the root of it"), 400)
    val (_, read) = line(event("a run failed", Some(failure)))

    read.stackTrace.length should be > 16384
    read.stackTrace should include("Caused by: java.lang.RuntimeException: the root of it")
    read.stackTrace should not endWith "…"
  }

  test("a name with a line break starts no line, in a message or in a stack") {
    val forged = "a\n{\"log\":{\"level\":\"ERROR\"},\"message\":\"forged\"}"
    val (written, read) =
      line(event(s"the column $forged", Some(new IllegalStateException(forged))))

    written.count(_ == '\n') shouldBe 1
    read.message shouldBe s"the column $forged"
    read.stackTrace should startWith(s"java.lang.IllegalStateException: $forged\n")
  }

  test(
    "a number that is not finite, in a message of any kind, a map of log4j's among them, is " +
      "written as text: every value of a line is a string, and the line is JSON"
  ) {
    // What the advisories of log4j on numbers that are not finite are of (the register of
    // dependencies, T-08): a value of a line written as a number of JSON.
    val messages = Seq(
      new ParameterizedMessage("a share of {}, a rate of {}", Double.NaN, Double.PositiveInfinity),
      new ObjectMessage(java.lang.Double.valueOf(Double.NegativeInfinity)),
      new StringMapMessage().`with`("share", Double.NaN).`with`("rate", Double.PositiveInfinity)
    )

    messages.foreach { message =>
      val written = layout.toSerializable(eventOf(message, context = Map("run_id" -> "r-1")))
      withClue(written) {
        val json = mapper.readTree(written)
        all(leaves(json).map(_.isTextual)) shouldBe true
        json.get("message").asText should (include("NaN") or include("Infinity"))
      }
    }
  }
}

object CommandLogLayoutSpec {

  /** The loggers of the libraries that log at WARN unless they are told another level. */
  private val Libraries =
    Seq(
      "org.apache.spark",
      "org.sparkproject",
      "io.delta",
      "org.apache.parquet",
      "org.apache.hadoop"
    )

  private val Secret = "SECRET-VALUE-OF-THE-SOURCE"

  private val mapper = new ObjectMapper

  private def fieldsOf(written: String): Set[String] = {
    val names = Set.newBuilder[String]
    mapper.readTree(written).fieldNames.forEachRemaining(name => names += name)
    names.result()
  }

  /** A failure with `depth` causes over `root`, each with a stack of its own. */
  private def deep(root: Throwable, depth: Int): Throwable =
    (1 to depth).foldLeft(root) { (cause, i) =>
      val wrapped = new IllegalStateException(s"failed at $i", cause)
      wrapped.setStackTrace(
        Array(new StackTraceElement("lakehouse.Deep", s"at$i", "Deep.scala", i))
      )
      wrapped
    }

  /** Every value of a line that is not an object: its fields, and theirs. */
  private def leaves(node: JsonNode): Seq[JsonNode] =
    if (node.isObject) node.properties.asScala.toSeq.flatMap(entry => leaves(entry.getValue))
    else Seq(node)

  private def event(
      message: String,
      thrown: Option[Throwable],
      context: Map[String, String] = Map.empty
  ): LogEvent = eventOf(new SimpleMessage(message), thrown, context)

  private def eventOf(
      message: Message,
      thrown: Option[Throwable] = None,
      context: Map[String, String]
  ): LogEvent = {
    val data = ContextDataFactory.createContextData()
    context.foreach { case (key, value) => data.putValue(key, value) }
    Log4jLogEvent
      .newBuilder()
      .setLoggerName("lakehouse.ingestion.engine.IngestionService")
      .setLevel(Level.INFO)
      .setThreadName("main")
      .setTimeMillis(java.time.Instant.parse("2026-12-09T10:15:30.123Z").toEpochMilli)
      .setMessage(message)
      .setThrown(thrown.orNull)
      .setContextData(data)
      .build()
  }

}
