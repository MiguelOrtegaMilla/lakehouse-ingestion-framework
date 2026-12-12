package lakehouse.ingestion.cli

import java.io.{ByteArrayOutputStream, PrintStream}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the runs of an invocation warn whoever started it of in their tables (ADR-0033 §4): a
 * line of `warning:` on the error output of the command, each warning once.
 */
final class SaidOnceSpec extends AnyFunSuite with Matchers {

  private def said(warnings: String*): Seq[String] = {
    val err = new ByteArrayOutputStream
    val once = new SaidOnce(new PrintStream(err, true, "UTF-8"))
    warnings.foreach(once.say)
    err.toString("UTF-8").linesIterator.toSeq
  }

  test("a warning is a line of warning: on the error output, as one of the configuration is") {
    said("the table at file:/lake/bronze/orders asks for what the engine does not do") shouldBe
      Seq("warning: the table at file:/lake/bronze/orders asks for what the engine does not do.")
  }

  test("a warning that several runs of an invocation say is said once, and each other too") {
    said("of one table", "of another", "of one table", "of one table", "of another") shouldBe
      Seq("warning: of one table.", "warning: of another.")
  }
}
