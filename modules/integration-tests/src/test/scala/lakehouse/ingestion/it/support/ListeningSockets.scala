package lakehouse.ingestion.it.support

import java.net.InetAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using

/**
 * The sockets on which a process of this machine listens for connections over TCP, as Linux
 * says them: those of `/proc/net/tcp` and `/proc/net/tcp6` in the state of listening, which the
 * process holds among its descriptors (`/proc/<pid>/fd`). A process of the same user is read
 * so, with no tool of the machine.
 */
object ListeningSockets {

  /** @param address the address that the socket is bound to: one of the machine, or all */
  final case class Listening(address: InetAddress, port: Int) {

    /** Only a process of this machine reaches it. */
    def isLoopback: Boolean = address.isLoopbackAddress

    /** It takes a connection to any address of the machine. */
    def isEveryAddress: Boolean = address.isAnyLocalAddress

    override def toString: String = s"${address.getHostAddress}:$port"
  }

  private val Socket = """socket:\[(\d+)\]""".r
  private val ListenState = "0A"

  /** The sockets that the process `pid` listens on, by port. */
  def of(pid: Long): Seq[Listening] = {
    val held = Using
      .resource(Files.list(Paths.get(s"/proc/$pid/fd"))) { all =>
        all.iterator().asScala.toVector
      }
      .flatMap(inodeOf)
      .toSet
    Seq("/proc/net/tcp", "/proc/net/tcp6")
      .map(Paths.get(_))
      .filter(Files.exists(_))
      .flatMap(table => Files.readAllLines(table, UTF_8).asScala.drop(1))
      .map(_.trim.split("\\s+"))
      .collect {
        case fields if fields.length > 9 && fields(3) == ListenState && held(fields(9)) =>
          val at = fields(1).lastIndexOf(':')
          Listening(addressOf(fields(1).take(at)), Integer.parseInt(fields(1).drop(at + 1), 16))
      }
      .distinct
      .sortBy(_.port)
  }

  /** Those of this process. */
  def ofThisProcess(): Seq[Listening] = of(ProcessHandle.current().pid())

  /** Whether the machine has an address that is not the loopback's: a network to listen on. */
  def machineHasAnotherAddress: Boolean =
    java.net.NetworkInterface.getNetworkInterfaces.asScala
      .filter(interface => interface.isUp && !interface.isLoopback)
      .flatMap(_.getInetAddresses.asScala)
      .exists(address => !address.isLoopbackAddress && !address.isLinkLocalAddress)

  private def inodeOf(descriptor: Path): Option[String] =
    try
      Files.readSymbolicLink(descriptor).toString match {
        case Socket(inode) => Some(inode)
        case _ => None
      }
    catch { case _: java.io.IOException => None }

  /**
   * An address as the kernel prints it: words of 32 bits in the order of the bytes of the
   * machine, four of them for IPv6. An address of IPv4 inside one of IPv6 (`::ffff:a.b.c.d`), as
   * a socket of the JVM has it, is read as the one of IPv4.
   */
  private def addressOf(hex: String): InetAddress = {
    val bytes = hex
      .grouped(8)
      .flatMap(word => word.grouped(2).map(Integer.parseInt(_, 16).toByte).toSeq.reverse)
      .toArray
    InetAddress.getByAddress(bytes)
  }
}
