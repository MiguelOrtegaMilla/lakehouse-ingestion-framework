package lakehouse.ingestion.it.spark

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import scala.concurrent.duration._
import scala.util.control.NonFatal

import lakehouse.ingestion.it.support.{CommandProcess, ListeningSockets, LocalSparkSuite}
import org.apache.spark.SparkEnv
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Where a session of Spark 4.1 listens, in local mode, where every task runs in the process of
 * the session: the facts that the engine stands on when it says where the session of a run
 * listens (`RunSession.defaults`; the threat model, P12.5). No code of the engine is in it.
 *
 * A session starts two servers of its own, one for the messages of Spark and one for its
 * blocks, though nothing outside the process is ever to reach them in local mode, and a third
 * for its UI. None asks who connects, unless Spark is told to (`spark.authenticate`).
 *
 * The sessions are of a process of their own, without the `SPARK_LOCAL_IP` that every JVM of
 * the tests is given, which is itself a way of saying where Spark listens, the UI too (the
 * one test that has it says so): a command is started as its machine has it. What each listens on is read from the kernel
 * (`ListeningSockets`). The tests that say where Spark listens '''by itself''' are of a
 * machine with an address beside the loopback's, and are cancelled on one with none.
 */
final class SparkListeningContractSpec extends AnyFunSuite with Matchers {

  import SparkListeningProbe._

  /** What each session listened on, or that its job failed: one process runs them all. */
  private lazy val probed: Map[String, Probed] = probe(Nil, without = Set("SPARK_LOCAL_IP"))

  /**
   * The sessions of `cases`, every one where none is named, in a process whose environment is
   * that of every process of the tests (`SPARK_LOCAL_IP` at the loopback) but for `without`.
   */
  private def probe(cases: Seq[String], without: Set[String]): Map[String, Probed] = {
    val dir = Files.createTempDirectory("SparkListeningContractSpec-")
    try {
      val log = dir.resolve("probe.log")
      val ended = CommandProcess
        .start(
          dir.toString +: cases,
          log,
          main = SparkListeningProbe.getClass.getName.stripSuffix("$"),
          without = without
        )
        .await(5.minutes)
      withClue(ended.log)(ended.exit shouldBe 0)
      read(new String(Files.readAllBytes(log), UTF_8))
    } finally LocalSparkSuite.deleteRecursively(dir)
  }

  /** What the session of a case listened on, by what each socket is for. */
  private def listened(name: String): Map[String, ListeningSockets.Listening] =
    probed(name) match {
      case Listened(sockets) => sockets
      case JobFailed => fail(s"the job of the session of $name failed")
    }

  private def onAMachineWithANetwork(): Unit =
    if (!ListeningSockets.machineHasAnotherAddress)
      cancel("the machine has no address but the loopback's: Spark has nowhere else to listen")

  test(
    "with nothing said, a local session listens for its messages and its blocks on an address " +
      "of the machine that is not the loopback's, and serves its UI on every address"
  ) {
    onAMachineWithANetwork()
    val sockets = listened(AsItIs)
    sockets.keySet shouldBe Set(Driver, Blocks, Ui)
    sockets(Driver).isLoopback shouldBe false
    sockets(Blocks).isLoopback shouldBe false
    sockets(Driver).address shouldBe sockets(Blocks).address
    sockets(Ui).isEveryAddress shouldBe true
  }

  test(
    "spark.driver.host at the loopback has the messages and the blocks there: Spark binds to " +
      "the host that it is told, where nothing says another address to bind to"
  ) {
    val sockets = listened(HostAlone)
    sockets(Driver).isLoopback shouldBe true
    sockets(Blocks).isLoopback shouldBe true
  }

  test(
    "and the UI is on every address still, whatever host the session says and wherever it binds"
  ) {
    val sockets = listened(HostAlone)
    sockets(Ui).isEveryAddress shouldBe true
    // The address to bind to is of the two servers of the driver alone.
    val both = listened(HostAndBind)
    both(Driver).isLoopback shouldBe true
    both(Ui).isEveryAddress shouldBe true
  }

  test(
    "spark.driver.bindAddress at the loopback, alone, fails the jobs of the session: its tasks " +
      "are sent to the host that the session says, where nothing listens"
  ) {
    onAMachineWithANetwork()
    probed(BindAlone) shouldBe JobFailed
  }

  test("SPARK_LOCAL_IP of the environment at the loopback has the UI there as well, and the two") {
    probe(Seq(AsItIs), without = Set.empty)(AsItIs) match {
      case Listened(sockets) =>
        sockets.keySet shouldBe Set(Driver, Blocks, Ui)
        sockets.values.foreach(_.isLoopback shouldBe true)
      case JobFailed => fail("the job of the session failed")
    }
  }

  test("with spark.ui.enabled off no socket is the UI's: the session listens on its two alone") {
    val sockets = listened(HostAndNoUi)
    sockets.keySet shouldBe Set(Driver, Blocks)
    sockets.values.foreach(_.isLoopback shouldBe true)
  }
}

/**
 * Opens a session for each case, one after another, and prints what the process listens on:
 * `scratch case…`, every case where none is named.
 */
object SparkListeningProbe {

  private val Mark = "PROBE "
  private val Failed = "FAILED"
  private val Loopback = "127.0.0.1"

  val AsItIs = "as-it-is"
  val HostAlone = "host-alone"
  val BindAlone = "bind-alone"
  val HostAndBind = "host-and-bind"
  val HostAndNoUi = "host-and-no-ui"

  /** What a socket of a session is for. */
  val Driver = "driver"
  val Blocks = "blocks"
  val Ui = "ui"

  private val Cases: Seq[(String, Map[String, String])] = Seq(
    AsItIs -> Map.empty,
    HostAlone -> Map("spark.driver.host" -> Loopback),
    BindAlone -> Map("spark.driver.bindAddress" -> Loopback),
    HostAndBind -> Map("spark.driver.host" -> Loopback, "spark.driver.bindAddress" -> Loopback),
    HostAndNoUi -> Map("spark.driver.host" -> Loopback, "spark.ui.enabled" -> "false")
  )

  sealed trait Probed

  /** The sockets that the session listened on, by what each is for. */
  final case class Listened(sockets: Map[String, ListeningSockets.Listening]) extends Probed

  /** The session started, and a job of it failed. */
  case object JobFailed extends Probed

  def main(arguments: Array[String]): Unit = {
    val dir = Paths.get(arguments.head)
    val named = arguments.tail.toSet
    require(ListeningSockets.ofThisProcess().isEmpty, "the process listens before any session")
    Cases.filter { case (name, _) => named.isEmpty || named(name) }.foreach { case (name, extra) =>
      val conf = Map(
        "spark.master" -> "local[2]",
        "spark.app.name" -> "SparkListeningProbe",
        "spark.sql.warehouse.dir" -> dir.resolve("warehouse").toString
      ) ++ extra
      val spark =
        conf.foldLeft(SparkSession.builder()) { case (b, (k, v)) => b.config(k, v) }.getOrCreate()
      try {
        // A job whose tasks are sent, and that shuffles: both servers are used.
        spark.range(0L, 100L).repartition(2).count(): Unit
        val context = spark.sparkContext
        val roles = Map(
          context.getConf.get("spark.driver.port").toInt -> Driver,
          SparkEnv.get.blockManager.blockManagerId.port -> Blocks
        ) ++ context.uiWebUrl.map(url => url.split(":").last.toInt -> Ui)
        val sockets = ListeningSockets.ofThisProcess().map { socket =>
          s"${roles.getOrElse(socket.port, "other")}=${socket.address.getHostAddress}/${socket.port}"
        }
        println(s"$Mark$name ${sockets.mkString(" ")}")
      } catch {
        case NonFatal(_) => println(s"$Mark$name $Failed")
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
    require(ListeningSockets.ofThisProcess().isEmpty, "a session that stopped listens still")
  }

  /** What the process printed, by case. */
  def read(printed: String): Map[String, Probed] =
    printed.linesIterator
      .filter(_.startsWith(Mark))
      .map(_.stripPrefix(Mark).split(" ").toSeq)
      .map {
        case Seq(name, Failed) => name -> JobFailed
        case name +: sockets =>
          name -> Listened(sockets.map { socket =>
            val (role, at) = socket.splitAt(socket.indexOf('='))
            val (address, port) = at.drop(1).splitAt(at.lastIndexOf('/') - 1)
            role -> ListeningSockets
              .Listening(java.net.InetAddress.getByName(address), port.drop(1).toInt)
          }.toMap)
        case other => throw new IllegalStateException(s"not a line of the probe: $other")
      }
      .toMap
}
