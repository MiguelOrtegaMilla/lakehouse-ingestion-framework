package lakehouse.ingestion.it.support

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import scala.annotation.tailrec
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import lakehouse.ingestion.cli.Main
import org.apache.spark.launcher.JavaModuleOptions
import org.scalatest.Assertions

/**
 * The command line of the application in a JVM of its own, as `cli/run` starts it: with the
 * classpath of this JVM, which has Spark, and the options of a JVM that embeds Spark. It ends
 * with the code of its command by `sys.exit`, as a deployment sees it.
 *
 * A process is started and awaited apart, so that a test may have several at once.
 */
final class CommandProcess private (process: Process, log: Path) {

  /**
   * Waits for the process to end, and fails the test if it does not: the process is then
   * killed, and the failure has the end of what it printed.
   */
  def await(within: FiniteDuration = 3.minutes): CommandProcess.Ended = {
    if (!process.waitFor(within.toMillis, TimeUnit.MILLISECONDS)) {
      process.destroyForcibly()
      Assertions.fail(s"the process did not end in $within:\n${CommandProcess.tail(log)}")
    }
    CommandProcess.Ended(process.exitValue(), CommandProcess.tail(log))
  }

  /** Sends the process a signal, by its name as `kill` takes it: TERM, INT, KILL. */
  def signal(name: String): Unit = {
    val kill = new ProcessBuilder("kill", s"-$name", process.pid().toString).inheritIO().start()
    if (!kill.waitFor(10, TimeUnit.SECONDS) || kill.exitValue() != 0)
      Assertions.fail(s"kill -$name of the process did not end well")
  }

  def isAlive: Boolean = process.isAlive

  /** What the process printed so far. */
  def printed: String = new String(Files.readAllBytes(log), UTF_8)

  /**
   * Waits for the process to print `line`, and fails the test if it ends first or does not
   * print it in time: a process held at a point says so once it is there (`HeldMain`).
   */
  def awaitPrinted(line: String, within: FiniteDuration): Unit = {
    val deadline = within.fromNow
    @tailrec
    def poll(): Unit =
      if (!printed.contains(line)) {
        if (!process.isAlive)
          Assertions.fail(s"the process ended before it printed \"$line\":\n${await().log}")
        if (deadline.isOverdue()) Assertions.fail(s"the process did not print \"$line\" in $within")
        Thread.sleep(100)
        poll()
      }
    poll()
  }

  /**
   * Closes the standard input of the process, which nothing else writes to: a process held until
   * its input ends (`HeldMain --hold-after-shape`) goes on.
   */
  def letGo(): Unit = process.getOutputStream.close()
}

object CommandProcess {

  /**
   * How a process ended.
   *
   * @param log the end of what it printed, for the clue of a test that expected another code
   */
  final case class Ended(exit: Int, log: String)

  /** A heap that a run of a few small files fits in, beside the JVM of the tests (§7.3). */
  val Heap = "768m"

  /**
   * The classpath of the command line as `cli/run` starts it, with nothing of the tests: that of
   * this JVM has the configuration of the log of the tests (`log4j2-test.properties`), which
   * log4j2 takes before the application's own. Given by the build (`cli.classpath`).
   */
  lazy val Deployed: String =
    sys.props.getOrElse("cli.classpath", Assertions.fail("the build gives no cli.classpath"))

  /**
   * Starts the command line, and does not wait for it.
   *
   * @param arguments those of the application, the command first
   * @param log the file that takes what the process prints, both streams in one unless
   *   `errors` is given
   * @param errors the file that takes its error output alone, apart from its standard output
   * @param jvm options of the JVM besides those that every process has, as system properties
   * @param main the class whose `main` the process runs: the application's, unless a test has a
   *   launcher of its own (`HeldMain`)
   * @param classpath that of this JVM, unless a test runs the command as it is deployed
   *   (`Deployed`)
   * @param environment variables of the process besides those that it takes from this one
   */
  def start(
      arguments: Seq[String],
      log: Path,
      heap: String = Heap,
      jvm: Seq[String] = Nil,
      main: String = Main.getClass.getName.stripSuffix("$"),
      errors: Option[Path] = None,
      classpath: String = sys.props("java.class.path"),
      environment: Map[String, String] = Map.empty
  ): CommandProcess = {
    val command =
      Seq(Paths.get(sys.props("java.home"), "bin", "java").toString) ++
        JavaModuleOptions.defaultModuleOptionArray().toSeq ++
        Seq(s"-Xmx$heap", "-Duser.timezone=UTC") ++ jvm ++
        Seq("-cp", classpath) ++
        Seq(main) ++
        arguments
    val builder = new ProcessBuilder(command.asJava).redirectOutput(log.toFile)
    errors.fold(builder.redirectErrorStream(true))(file => builder.redirectError(file.toFile))
    // Same reason as in project/SparkTestJvm.scala: no hostname lookup at session start.
    builder.environment().put("SPARK_LOCAL_IP", "127.0.0.1")
    environment.foreach { case (name, value) => builder.environment().put(name, value) }
    new CommandProcess(builder.start(), log)
  }

  private def tail(log: Path): String =
    Files.readAllLines(log, UTF_8).asScala.takeRight(40).mkString("\n")
}
