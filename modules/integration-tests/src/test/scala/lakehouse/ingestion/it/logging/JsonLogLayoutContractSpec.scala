package lakehouse.ingestion.it.logging

import java.nio.file.Paths

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.LogEvent
import org.apache.logging.log4j.core.config.DefaultConfiguration
import org.apache.logging.log4j.core.impl.{ContextDataFactory, Log4jLogEvent}
import org.apache.logging.log4j.layout.template.json.JsonTemplateLayout
import org.apache.logging.log4j.message.SimpleMessage
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What log4j's `JsonTemplateLayout`, at the version that Spark 4.1 brings, writes of an event:
 * the facts that the log of the command line in JSON is built on (discovery §17, P11.6).
 *
 * The log of the command line keeps out of each line what univocity, Spark's parser of CSV,
 * parsed of a value too long (`content parsed=`, P8.11; `SparkCsvValueBoundContractSpec`): a
 * value of the source. In JSON, a field that a pattern of `PatternLayout` writes (the resolver
 * `pattern`) can still be replaced, and the layout escapes what the pattern gave, its line
 * breaks among it, so that an event is one line. What the resolvers of the message and of a
 * failure write is not replaced, nor is the stack that the resolver `pattern` writes after its
 * pattern where it writes stacks; and the truncation of a stack that log4j offers drops the
 * frames of a failure with the marker, or fails the line. A field of the context of a line (the
 * MDC) is written where it is named, or those whose names match a pattern, renamed, or all of
 * them where nothing is said, as the template that log4j ships for Elastic's schema (ECS), a
 * layout's own where it is given none, writes them.
 *
 * Characterisation tests with no code of the application, for an upgrade of log4j, or of the
 * Spark that brings it, to fail here with the assumption that it breaks (ADR-0014, upgrade
 * procedure).
 */
final class JsonLogLayoutContractSpec extends AnyFunSuite with Matchers {

  import JsonLogLayoutContractSpec._

  test("the layout is that of the line of log4j that Spark brings, at the version of its core") {
    jarOf(classOf[JsonTemplateLayout]) shouldBe s"log4j-layout-template-json-$Log4j.jar"
    jarOf(classOf[org.apache.logging.log4j.core.Layout[_]]) shouldBe s"log4j-core-$Log4j.jar"
  }

  test("an event is one line, and what its message and its failure hold comes back from it") {
    val layout = layoutOf(
      s"""{"message": ${resolver("%m", stacks = false)},
         | "stack": ${resolver("%ex", stacks = false)}}""".stripMargin
    )
    val message = "first\nsecond\r\nthird, \"quoted\""
    val line = layout.toSerializable(event(message, Some(failure("one\ntwo"))))

    line.count(_ == '\n') shouldBe 1
    line should endWith("\n")
    line should not include "\r"
    val json = parse(line)
    json.get("message").asText shouldBe message
    json.get("stack").asText should startWith("java.lang.IllegalStateException: one\ntwo\n\tat ")
  }

  test("a string longer than 16384 characters is cut, unless the layout is given a longer bound") {
    val template = s"""{"message": ${resolver("%m", stacks = false)}}"""
    val long = "x" * 20000
    def message(layout: JsonTemplateLayout) =
      parse(layout.toSerializable(event(long, None))).get("message").asText

    message(layoutOf(template)) shouldBe ("x" * 16384) + "…"
    message(
      JsonTemplateLayout
        .newBuilder()
        .setConfiguration(new DefaultConfiguration)
        .setEventTemplate(template)
        .setMaxStringLength(1 << 20)
        .build()
    ) shouldBe long
  }

  test(
    "where the resolver of a pattern writes stacks, the stack of a failure follows the pattern " +
      "whole, even where the pattern writes it replaced"
  ) {
    val layout = layoutOf(
      s"""{"message": ${resolver(replaced("%m"), stacks = true)},
         | "stack": ${resolver(replaced("%ex"), stacks = true)}}""".stripMargin
    )
    val json = parse(layout.toSerializable(withAValue))

    json.get("message").asText should startWith("it failed: content parsed=<not logged>")
    json.get("message").asText should include(Secret)
    json.get("stack").asText should startWith(
      "java.lang.IllegalStateException: content parsed=<not logged>"
    )
    json.get("stack").asText should include(Secret)
  }

  test(
    "where it writes none, the replacement takes the value out of the message and out of the " +
      "stack, written once, and a line with no failure has an empty stack"
  ) {
    val layout = layoutOf(
      s"""{"message": ${resolver(replaced("%m"), stacks = false)},
         | "stack": ${resolver(replaced("%ex"), stacks = false)}}""".stripMargin
    )
    val json = parse(layout.toSerializable(withAValue))
    val stack = json.get("stack").asText

    json.get("message").asText shouldBe "it failed: content parsed=<not logged>"
    stack should startWith("java.lang.IllegalStateException: content parsed=<not logged>")
    stack should not include Secret
    stack should include("\tat ")
    "IllegalStateException".r.findAllMatchIn(stack).size shouldBe 1
    parse(layout.toSerializable(event("nothing failed", None))).get("stack").asText shouldBe ""
  }

  test(
    "the resolver of a failure writes its stack as the JVM gives it, and is not written where " +
      "nothing failed"
  ) {
    val layout = layoutOf(s"""{"stack": $Stringified}""")

    parse(layout.toSerializable(withAValue)).get("stack").asText should include(Secret)
    parse(layout.toSerializable(event("nothing failed", None))).has("stack") shouldBe false
  }

  test(
    "its truncation at a marker drops the rest of each failure that has it, frames and all, " +
      "and fails the line where the marker is a regular expression and a cause has it"
  ) {
    // As a failure of Spark's and univocity's under it both say what was parsed.
    val cause = new RuntimeException(s"content parsed=$Secret")
    val thrown = failure(s"content parsed=$Secret", Some(cause))
    def truncated(matcher: String) = layoutOf(
      s"""{"stack": {"$$resolver": "exception", "field": "stackTrace", "stackTrace":
         | {"stringified": {"truncation":
         | {"suffix": "<not logged>", "$matcher": ["content parsed="]}}}}}""".stripMargin
    )

    parse(truncated("pointMatcherStrings").toSerializable(event("x", Some(thrown))))
      .get("stack")
      .asText shouldBe
      "java.lang.IllegalStateException: content parsed=\n<not logged>\n" +
      "Caused by: java.lang.RuntimeException: content parsed=\n<not logged>"
    an[IndexOutOfBoundsException] should be thrownBy
      truncated("pointMatcherRegexes").toSerializable(event("x", Some(thrown)))
  }

  test(
    "a field of the context is written where it is named and the line has it; the resolver " +
      "with no name writes every field of the context"
  ) {
    val layout = layoutOf(
      s"""{"run_id": {"$$resolver": "mdc", "key": "run_id"},
         | "all": {"$$resolver": "mdc"}}""".stripMargin
    )
    val context = Map("run_id" -> "r-1", "task_name" -> "task 0.0 in stage 1.0 (TID 2)")
    val json = parse(layout.toSerializable(event("x", None, context)))

    json.get("run_id").asText shouldBe "r-1"
    fields(json.get("all")) shouldBe context
    val none = parse(layout.toSerializable(event("x", None)))
    none.has("run_id") shouldBe false
    none.has("all") shouldBe false
  }

  test(
    "with a pattern, it writes at the top of the line each field whose whole name matches, " +
      "named by its replacement, and nothing of the others"
  ) {
    val layout = layoutOf(
      s"""{"message": "m", "context": {"$$resolver": "mdc", "flatten": true,
         | "pattern": "(?:mdc\\\\.)?(run_id|layer)", "replacement": "$$1"}}""".stripMargin
    )
    def line(context: (String, String)*): Map[String, String] =
      fields(parse(layout.toSerializable(event("m", None, context.toMap))))

    line("run_id" -> "r-1", "task_name" -> "t", "layer" -> "bronze") shouldBe
      Map("message" -> "m", "run_id" -> "r-1", "layer" -> "bronze")
    line("mdc.run_id" -> "r-2", "task_name" -> "t") shouldBe
      Map("message" -> "m", "run_id" -> "r-2")
    line("a_run_id" -> "x", "run_ids" -> "y", "mdc_run_id" -> "z") shouldBe Map("message" -> "m")
    line() shouldBe Map("message" -> "m")
  }

  test(
    "a layout with no template is that of ECS, which writes every field of the context at the " +
      "top of the line, and the message and the failure as they were logged"
  ) {
    JsonTemplateLayout.newBuilder().getEventTemplateUri shouldBe "classpath:EcsLayout.json"
    val ecs = JsonTemplateLayout.newBuilder().setConfiguration(new DefaultConfiguration).build()
    val json = parse(
      ecs.toSerializable(
        event(
          s"it failed: content parsed=$Secret",
          Some(failure(s"content parsed=$Secret")),
          Map("task_name" -> "task 0.0 in stage 1.0 (TID 2)")
        )
      )
    )

    json.get("task_name").asText shouldBe "task 0.0 in stage 1.0 (TID 2)"
    json.get("message").asText should include(Secret)
    json.get("error.message").asText should include(Secret)
    json.get("error.stack_trace").asText should include(Secret)
  }
}

object JsonLogLayoutContractSpec {

  /** The version of log4j of Spark 4.1.4 (`Dependencies.log4jAlignment`). */
  private val Log4j = "2.24.3"

  /** What stands for a value of the source in what univocity parsed. */
  private val Secret = "SECRET-VALUE-OF-THE-SOURCE"

  /**
   * The replacement of the log of the command line (P8.11): the 1003 characters after the
   * marker, and not the ends of line that close what was taken.
   */
  private val TakenOut = """(?s)content parsed=.{0,1003}(?<![\r\n])"""

  private val Stringified =
    """{"$resolver": "exception", "field": "stackTrace", "stackTrace": {"stringified": true}}"""

  private val mapper = new ObjectMapper

  private def jarOf(c: Class[_]): String =
    Paths.get(c.getProtectionDomain.getCodeSource.getLocation.toURI).getFileName.toString

  private def layoutOf(template: String): JsonTemplateLayout =
    JsonTemplateLayout
      .newBuilder()
      .setConfiguration(new DefaultConfiguration)
      .setEventTemplate(template)
      .build()

  /** The resolver `pattern` with `pattern`, writing the stack of a failure or not. */
  private def resolver(pattern: String, stacks: Boolean): String =
    s"""{"$$resolver": "pattern", "pattern": ${mapper.writeValueAsString(pattern)},
       | "stackTraceEnabled": $stacks}""".stripMargin

  private def replaced(pattern: String): String =
    s"%replace{$pattern}{$TakenOut}{content parsed=<not logged>}"

  private def failure(message: String, cause: Option[Throwable] = None): Throwable =
    new IllegalStateException(message, cause.orNull)

  private def event(
      message: String,
      thrown: Option[Throwable],
      context: Map[String, String] = Map.empty
  ): LogEvent = {
    val data = ContextDataFactory.createContextData()
    context.foreach { case (key, value) => data.putValue(key, value) }
    Log4jLogEvent
      .newBuilder()
      .setLoggerName("contract")
      .setLevel(Level.WARN)
      .setMessage(new SimpleMessage(message))
      .setThrown(thrown.orNull)
      .setContextData(data)
      .build()
  }

  /** A line of Spark's that a task failed with a value of the source in its failure. */
  private def withAValue: LogEvent =
    event(s"it failed: content parsed=$Secret", Some(failure(s"content parsed=$Secret")))

  private def parse(line: String): JsonNode = mapper.readTree(line)

  private def fields(node: JsonNode): Map[String, String] =
    node.properties.asScala.map(entry => entry.getKey -> entry.getValue.asText).toMap
}
