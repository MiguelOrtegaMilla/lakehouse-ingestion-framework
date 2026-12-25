package lakehouse.ingestion.it.support

import java.io.{ByteArrayOutputStream, PrintStream}
import java.nio.charset.StandardCharsets.UTF_8

/**
 * What a piece of code writes to the standard output of its process, by either of the two ways
 * that the JVM has to it: Scala's `Console.out`, which `println` writes to and which a thread
 * may be given another of (`Console.withOut`), and `System.out`, which Java's code writes to.
 * A test that looks at the first alone does not see what a library prints by the second.
 */
object StandardOutput {

  /** What `body` gave, and what it printed meanwhile. For a suite that runs a test at a time. */
  def printedBy[A](body: => A): (A, String) = {
    val printed = new ByteArrayOutputStream
    val stream = new PrintStream(printed, true, UTF_8)
    val before = System.out
    System.setOut(stream)
    try {
      val given = Console.withOut(stream)(body)
      stream.flush()
      given -> printed.toString(UTF_8)
    } finally System.setOut(before)
  }
}
