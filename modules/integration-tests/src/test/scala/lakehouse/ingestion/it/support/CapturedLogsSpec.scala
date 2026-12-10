package lakehouse.ingestion.it.support

import scala.jdk.CollectionConverters._

import org.apache.logging.log4j.core.LoggerContext
import org.apache.logging.log4j.{Level, LogManager}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the tests hear of the log, by itself: that hearing leaves the configuration of the log as
 * it found it, so that a suite hears the same whatever suites ran before it in the JVM; and that
 * hearing every logger hears each, those that the configuration of the tests gives a level of
 * their own among them.
 */
final class CapturedLogsSpec extends AnyFunSuite with Matchers {

  import CapturedLogsSpec._

  test(
    "under puts the configuration back as it found it: a prefix that had no logger of its own " +
      "has none after, and one that had its own level has it again"
  ) {
    val before = levels

    CapturedLogs.under(Unconfigured, Level.DEBUG)(())
    CapturedLogs.under(Configured, Level.DEBUG)(())

    levels shouldBe before
    levels.get(Unconfigured) shouldBe None
    levels.get(Configured) shouldBe Some(Level.INFO)
  }

  test("everything hears a logger as low as it is asked, after under was used on its prefix") {
    CapturedLogs.under(Unconfigured, Level.WARN)(())

    val (_, heard) = CapturedLogs.everything(Level.ALL)(_.startsWith(Marker)) {
      LogManager.getLogger(s"$Unconfigured.below").debug(s"$Marker of a prefix heard before")
    }

    heard.kept.map(_.message) shouldBe Seq(s"$Marker of a prefix heard before")
  }

  test(
    "everything hears the loggers that the configuration of the tests gives a level of their " +
      "own, as low as it is asked, and puts each level back"
  ) {
    val before = levels

    val (_, heard) = CapturedLogs.everything(Level.ALL)(_.startsWith(Marker)) {
      LogManager.getLogger(s"$Configured.below").debug(s"$Marker under INFO")
      LogManager.getLogger(AtError).info(s"$Marker under ERROR")
    }

    heard.kept.map(line => line.logger -> line.level) shouldBe Seq(
      s"$Configured.below" -> Level.DEBUG,
      AtError -> Level.INFO
    )
    levels shouldBe before
    LogManager.getLogger(AtError).getLevel shouldBe Level.ERROR
  }
}

object CapturedLogsSpec {

  /** A prefix that the configuration of the tests has no logger of. */
  private val Unconfigured = "lakehouse.ingestion.it.support.heard"

  /** Loggers that the configuration of the tests gives a level of their own: INFO and ERROR. */
  private val Configured = "org.testcontainers"
  private val AtError = "org.apache.spark.util.SparkStringUtils"

  private val Marker = "heard-by-CapturedLogsSpec"

  /** The loggers of the configuration of the log, each by its own level. */
  private def levels: Map[String, Level] =
    LogManager
      .getContext(false)
      .asInstanceOf[LoggerContext]
      .getConfiguration
      .getLoggers
      .asScala
      .map { case (name, logger) => name -> logger.getExplicitLevel }
      .toMap
}
