package lakehouse.ingestion.cli

import java.io.PrintStream
import java.util.concurrent.ConcurrentHashMap

import lakehouse.ingestion.engine.delta.TableWarnings

/**
 * What the runs of an invocation warn whoever started it of in the tables that they write to,
 * on the error output of the command, as a line of `warning:`, where what the configuration is
 * warned of is said too: each warning once, however many runs of the invocation say it. The log
 * has it for each run.
 */
final class SaidOnce(err: PrintStream) extends TableWarnings {

  private val said = ConcurrentHashMap.newKeySet[String]()

  override def say(warning: String): Unit =
    if (said.add(warning)) err.println(s"warning: $warning.")
}
