package lakehouse.ingestion.engine

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.core.control.{FailureClass, RunId, RunStatus}
import lakehouse.ingestion.engine.RunEnded.{EventOutcome, Said}
import lakehouse.ingestion.engine.control.LeasedRun.Learned
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.{LogEvent, Logger => CoreLogger}
import org.apache.logging.log4j.{Level, LogManager}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.slf4j.{LoggerFactory, MDC}

/**
 * What the line that ends the log of a run says of how it ended (`RunEnded`, discovery §15): for
 * each way that a run ends, its `event.outcome`, the status of its row as the run learned it,
 * and the class of its failure; and that only that line has them in its context.
 */
final class RunEndedSpec extends AnyFunSuite with Matchers {

  import EventOutcome._
  import FailureClass._

  // slf4j binds to its provider the first time that a logger is asked for, and until it has,
  // the context of a thread is kept by a stand-in that no event of log4j reads; and it goes on
  // being kept there, for as long as the JVM lives, once any thread has used it while another
  // was making slf4j start. Asking first is no wait: a thread that asks while another starts
  // slf4j is given the stand-in at once. And the first line that a class of Spark logs in a
  // JVM configures log4j again, which drops an appender that was added to it. So the suites of
  // this module run one after another in a JVM of their own (`build.sbt`), where neither can
  // happen under this one; and the CLI asks for its logger, alone, before any run starts.
  LoggerFactory.getILoggerFactory: Unit

  test("a run that ended well, or was skipped, says so with the status of its row") {
    RunEnded.of(None, Learned.Ended(RunStatus.Succeeded)) shouldBe
      Said(Success, Some(RunStatus.Succeeded), None)
    RunEnded.Skipped shouldBe Said(Unknown, Some(RunStatus.SkippedLocked), None)
  }

  test("a run that failed says its class, and its row where it learned how it ended") {
    // Recorded as it asked, or ended by the run that took its lease.
    RunEnded.of(Some(Permanent), Learned.Ended(RunStatus.Failed)) shouldBe
      Said(Failure, Some(RunStatus.Failed), Some(Permanent))
    RunEnded.of(Some(Transient), Learned.Ended(RunStatus.Abandoned)) shouldBe
      Said(Failure, Some(RunStatus.Abandoned), Some(Transient))
    // Its row not ended, or ended it does not know how: none.
    Seq(Learned.NoneMade, Learned.NotEnded, Learned.NoAnswer(RunStatus.Failed)).foreach { learned =>
      RunEnded.of(Some(Data), learned) shouldBe Said(Failure, None, Some(Data))
    }
    // Before it held its lease: it has no row that it knows of.
    RunEnded.unopened(Transient) shouldBe Said(Failure, None, Some(Transient))
  }

  test("a run that does not know whether it ended as succeeded is unknown, and fails as it may") {
    RunEnded.of(Some(Transient), Learned.NoAnswer(RunStatus.Succeeded)) shouldBe
      Said(Unknown, None, Some(Transient))
  }

  test("the values are those of ECS, and those of the views of the control plane") {
    Seq(Success, Failure, Unknown).map(_.name) shouldBe Seq("success", "failure", "unknown")
    (RunEnded.Outcome, RunEnded.Status, RunEnded.ErrorClass) shouldBe
      (("event.outcome", "run_status", "error_class"))
  }

  test("the fields are in the context of the line that ends the run, and of no other") {
    withClue("slf4j keeps the context of a thread where log4j does not read it: ") {
      MDC.getMDCAdapter.getClass.getName shouldBe "org.apache.logging.slf4j.Log4jMDCAdapter"
    }
    val run = RunId.generate()
    val heard = listening {
      MDC.put(LogContext.Run, run.toString)
      try {
        RunEnded.say(run, Said(Failure, Some(RunStatus.Failed), Some(Internal)))
        RunEnded.say(run, RunEnded.Skipped)
        RunEnded.log.info("a line after it")
      } finally MDC.remove(LogContext.Run)
    }

    heard.map(_._1) shouldBe Seq(
      s"the run $run ended: failure; its row says FAILED; it failed (internal)",
      s"the run $run ended: unknown; its row says SKIPPED_LOCKED",
      "a line after it"
    )
    heard.map(_._2) shouldBe Seq(
      Map(
        LogContext.Run -> run.toString,
        RunEnded.Outcome -> "failure",
        RunEnded.Status -> "FAILED",
        RunEnded.ErrorClass -> "internal"
      ),
      Map(
        LogContext.Run -> run.toString,
        RunEnded.Outcome -> "unknown",
        RunEnded.Status -> "SKIPPED_LOCKED"
      ),
      Map(LogContext.Run -> run.toString)
    )
    Option(MDC.getCopyOfContextMap).map(_.asScala.toMap).getOrElse(Map.empty) shouldBe Map.empty
    Said(Unknown, None, Some(Transient)).message(run) shouldBe
      s"the run $run ended: unknown; how its row ended is not known to it; it failed (transient)"
  }

  /** The message and the context of each line that the logger of the line logs in `body`. */
  private def listening(body: => Unit): Seq[(String, Map[String, String])] = {
    val logger = LogManager.getLogger(RunEnded.log.getName).asInstanceOf[CoreLogger]
    val heard = Vector.newBuilder[(String, Map[String, String])]
    val appender = new AbstractAppender("run-ended", null, null, true, Property.EMPTY_ARRAY) {
      override def append(event: LogEvent): Unit =
        heard += event.getMessage.getFormattedMessage -> event.getContextData.toMap.asScala.toMap
    }
    appender.start()
    val (level, additive) = (logger.getLevel, logger.isAdditive)
    logger.addAppender(appender)
    logger.setLevel(Level.INFO)
    try body
    finally {
      logger.removeAppender(appender)
      logger.setLevel(level)
      logger.setAdditive(additive)
      appender.stop()
    }
    heard.result()
  }
}
