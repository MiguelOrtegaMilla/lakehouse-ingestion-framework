package lakehouse.ingestion.it.logging

import java.util.concurrent.atomic.AtomicReference

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.it.support.CapturedLogs
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.slf4j.{LoggerFactory, MDC}

/**
 * What the MDC of slf4j is under log4j, the backend that the application runs with (ADR-0002):
 * the facts that the context of each line of the log of a run is built on (discovery §17,
 * P11.6). The engine logs through slf4j, as the LogStore does, which may not see log4j
 * (ADR-0016): it puts the context of its lines through slf4j's MDC, which log4j-slf4j2-impl
 * keeps as log4j's `ThreadContext`.
 *
 * The context is of a thread: what one thread puts in it is in each line that thread logs, and
 * in none of a thread that it starts. A copy of it, put back, is that context and no other: what
 * a run put in it is gone after the run, and whatever the thread had before is there again.
 *
 * Characterisation tests with no code of the application, for an upgrade of log4j or of slf4j
 * to fail here with the assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class LogContextContractSpec extends AnyFunSuite with Matchers with BeforeAndAfterEach {

  private val log = LoggerFactory.getLogger(classOf[LogContextContractSpec])

  override def afterEach(): Unit =
    try MDC.clear()
    finally super.afterEach()

  private def context: Map[String, String] =
    Option(MDC.getCopyOfContextMap).map(_.asScala.toMap).orNull

  test("a field put in the MDC of slf4j is in the context of each line that its thread logs") {
    MDC.put("run_id", "r-1")
    val (_, logged) = CapturedLogs.of(classOf[LogContextContractSpec]) {
      log.warn("one")
      log.warn("two")
    }

    logged.map(_.context) shouldBe Seq(Map("run_id" -> "r-1"), Map("run_id" -> "r-1"))
  }

  test("the copy of an empty context is an empty map, and not null") {
    context shouldBe Map.empty
  }

  test("a copy that is put back is the context, and no field put after it is left") {
    MDC.put("source_id", "sales.orders")
    val before = MDC.getCopyOfContextMap
    MDC.put("source_id", "other")
    MDC.put("run_id", "r-1")

    MDC.setContextMap(before)
    context shouldBe Map("source_id" -> "sales.orders")
    MDC.setContextMap(java.util.Collections.emptyMap())
    context shouldBe Map.empty
  }

  test("a thread that a thread with a context starts has none") {
    MDC.put("run_id", "r-1")
    val seen = new AtomicReference[Map[String, String]]
    val started = new Thread(() => seen.set(context))
    started.start()
    started.join()

    seen.get shouldBe Map.empty
  }
}
