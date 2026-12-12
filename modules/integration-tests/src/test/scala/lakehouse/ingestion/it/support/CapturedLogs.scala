package lakehouse.ingestion.it.support

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._

import lakehouse.ingestion.engine.{LogContext, RunEnded}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{Configurator, Property}
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.{Level, LogManager}

/**
 * What a class logs while a test runs, read from the logging backend that the application runs
 * with, log4j, through an appender of the test's own. Only what the configuration of the tests
 * lets through is heard, warnings and errors, unless a test sets the level of what it hears
 * (`under`).
 */
object CapturedLogs {

  /** How many captures were made, for the name of each. */
  private val Captures = new AtomicLong

  /**
   * @param thrown what the line was logged with, whole: its causes are those of the failure
   * @param logger the name of the logger that logged it
   * @param context the context of the line (the MDC of the thread that logged it), as log4j
   *   gave it to its appenders
   */
  final case class Logged(
      level: Level,
      message: String,
      thrown: Option[Throwable],
      logger: String,
      context: Map[String, String] = Map.empty
  )

  private def contextOf(event: LogEvent): Map[String, String] =
    event.getContextData.toMap.asScala.toMap

  /** What `by` logs while `body` runs, with what `body` gave. */
  def of[T](by: Class[_])(body: => T): (T, Seq[Logged]) =
    capture(_ == by.getName)(body)

  /**
   * What every logger whose name starts with `prefix` logs at `level` and above while `body`
   * runs, whatever the configuration of the tests lets through. The configuration is put back
   * as it was found: a prefix that had a logger of its own has its own level again, and one that
   * had none has none, so that it follows its parents again. (A level put back as the prefix had
   * it would leave it a logger of its own at that level, which hearing every logger, at any
   * level, would not reach for the rest of the JVM.)
   */
  def under[T](prefix: String, level: Level)(body: => T): (T, Seq[Logged]) = {
    val context = LogManager.getContext(false).asInstanceOf[LoggerContext]
    val configuration = context.getConfiguration
    val own = Option(configuration.getLoggers.get(prefix))
    val before = own.map(_.getExplicitLevel)
    Configurator.setLevel(prefix, level)
    try capture(_.startsWith(prefix))(body)
    finally {
      own match {
        case Some(logger) => logger.setLevel(before.orNull)
        case None => configuration.removeLogger(prefix)
      }
      context.updateLoggers()
    }
  }

  /**
   * What the line that ends the log of each run of `body` says of how it ended (`RunEnded`), in
   * the order they ended: the run, and the fields of the line that it has.
   */
  def endsOf[T](body: => T): (T, Seq[(String, Map[String, String])]) = {
    val (value, logged) = under(RunEnded.log.getName, Level.INFO)(body)
    val fields = Set(RunEnded.Outcome, RunEnded.Status, RunEnded.ErrorClass)
    value -> logged.map(line =>
      line.context.getOrElse(LogContext.Run, "") -> line.context.filter(field => fields(field._1))
    )
  }

  /**
   * What `everything` heard.
   *
   * @param events how many lines were logged, by every logger
   * @param levels the loggers that logged them, each by the lowest level that it logged at
   * @param kept those that were asked to be kept
   */
  final case class Heard(events: Long, levels: Map[String, Level], kept: Seq[Logged]) {

    /** The loggers that logged. */
    def loggers: Set[String] = levels.keySet

    /** The lowest level that a logger whose name starts with `prefix` logged at, if one did. */
    def lowest(prefix: String): Option[Level] =
      levels
        .collect { case (name, level) if name.startsWith(prefix) => level }
        .reduceOption((one, other) => if (one.isLessSpecificThan(other)) one else other)
  }

  /**
   * Hears every logger at `level` and above while `body` runs, whatever the configuration of
   * the tests lets through, and keeps the lines that `keep` says, by all that a line says: its
   * message, and each message of what it was logged with. Each logger of the configuration is
   * set to `level`, the root and those that it gives a level of their own, which do not follow
   * the root's. The lines are not all kept: at a low level they are very many. Nor are they
   * printed: the appenders of the root hear nothing meanwhile, and both they and the level of
   * each logger are put back after.
   */
  def everything[T](level: Level)(keep: String => Boolean)(body: => T): (T, Heard) = {
    val context = LogManager.getContext(false).asInstanceOf[LoggerContext]
    val configuration = context.getConfiguration
    val root = configuration.getRootLogger
    val levels = (configuration.getLoggers.asScala.values.toVector :+ root).distinct
      .map(logger => logger -> logger.getExplicitLevel)
    val theirs = root.getAppenders.asScala.values.toVector
    val events = new java.util.concurrent.atomic.AtomicLong
    val lowest = new java.util.concurrent.ConcurrentHashMap[String, Level]
    val kept = new ConcurrentLinkedQueue[Logged]
    val appender =
      new AbstractAppender("heard-by-test", null, null, false, Property.EMPTY_ARRAY) {
        override def append(event: LogEvent): Unit = {
          events.incrementAndGet()
          lowest.merge(
            event.getLoggerName,
            event.getLevel,
            (one, other) => if (one.isLessSpecificThan(other)) one else other
          )
          val message = event.getMessage.getFormattedMessage
          val causes = Iterator
            .iterate(event.getThrown)(_.getCause)
            .takeWhile(_ != null)
            .take(32)
            .map(cause => String.valueOf(cause.getMessage))
          if ((Iterator(message) ++ causes).exists(keep))
            kept.add(
              Logged(
                event.getLevel,
                message,
                Option(event.getThrown),
                event.getLoggerName,
                contextOf(event)
              )
            ): Unit
        }
      }
    appender.start()
    theirs.foreach(their => root.removeAppender(their.getName))
    root.addAppender(appender, null, null)
    levels.foreach { case (logger, _) => logger.setLevel(level) }
    context.updateLoggers()
    val result =
      try body
      finally {
        root.removeAppender(appender.getName)
        theirs.foreach(root.addAppender(_, null, null))
        levels.foreach { case (logger, before) => logger.setLevel(before) }
        context.updateLoggers()
        appender.stop()
      }
    (result, Heard(events.get, lowest.asScala.toMap, kept.asScala.toSeq))
  }

  private def capture[T](by: String => Boolean)(body: => T): (T, Seq[Logged]) = {
    val events = new ConcurrentLinkedQueue[Logged]
    // A name of its own: the root logger keeps its appenders by name, and one capture within
    // another would take its place, and then take it away.
    val name = s"captured-by-test-${Captures.incrementAndGet()}"
    val appender =
      new AbstractAppender(name, null, null, false, Property.EMPTY_ARRAY) {
        // An event may be used again by log4j once this returns: what is kept is read here.
        override def append(event: LogEvent): Unit =
          if (by(event.getLoggerName))
            events.add(
              Logged(
                event.getLevel,
                event.getMessage.getFormattedMessage,
                Option(event.getThrown),
                event.getLoggerName,
                contextOf(event)
              )
            ): Unit
      }
    appender.start()
    val root =
      LogManager.getContext(false).asInstanceOf[LoggerContext].getConfiguration.getRootLogger
    root.addAppender(appender, null, null)
    val result =
      try body
      finally {
        root.removeAppender(appender.getName)
        appender.stop()
      }
    (result, events.asScala.toSeq)
  }
}
