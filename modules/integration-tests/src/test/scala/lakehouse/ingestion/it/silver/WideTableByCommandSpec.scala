package lakehouse.ingestion.it.silver

import java.nio.file.Path

import scala.concurrent.duration._

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{EngineColumns, RootUri}
import lakehouse.ingestion.it.ingestion.IngestionSuite
import lakehouse.ingestion.it.support.{CommandProcess, DeploymentFiles}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A source of very many columns taken to Silver by command, each run in a process of its own
 * (discovery §20; found in E12, a fault of 1.0.0).
 *
 * The `MERGE` of a range tells a change whose values are those of its row by comparing every
 * column of the source (`SameValues`, P12.0), and what joins those comparisons is as deep an
 * expression as it is made. Spark walks an expression by a call for each level of it: joined
 * one after the other, the comparisons of some hundreds of columns ended the analysis of the
 * statement with a `StackOverflowError`, which no run classifies, and its process with it.
 *
 * '''A process that starts cold, with the stack that a JVM has by itself.''' Whether a walk
 * that deep fits in a stack depends on how much of the code the JVM has compiled by then, as a
 * frame of compiled code is smaller: the same statement that ends a process that has just
 * started may pass in one that has run for a while, as a JVM of tests has. So the merge is the
 * first that its process makes, and the process is given no size of stack
 * (`CommandProcess.start` gives it a heap and nothing else).
 */
final class WideTableByCommandSpec extends AnyFunSuite with Matchers with IngestionSuite {

  import WideTableByCommandSpec._

  // The lake and the landing zone that the suite reads are those that the processes run on.
  private lazy val files = new DeploymentFiles(pg, workDir)
  override protected lazy val lakeRoot: RootUri = RootUri.parse(files.lake.toUri.toString).value
  override protected lazy val landingDirectory: Path = files.landing

  /** A command of the deployment, in a process of its own, awaited: it is to end well. */
  private def done(arguments: Seq[String]): Unit = {
    val ended = CommandProcess.start(arguments, files.newLog(), heap = Heap).await(Within)
    withClue(ended.log)(ended.exit shouldBe Main.Exit.Ok): Unit
  }

  test(
    "a range of a source of twelve hundred columns is merged into Silver by a process that " +
      "has just started, on the stack that a JVM has by itself"
  ) {
    val source = files.mergedSource(newSourceId())
    val names = (1 to Columns).map(n => f"a_column_of_the_source_$n%05d")
    def file(rows: (Int, Int)*): String =
      (s"id,amount,${names.mkString(",")}" +: rows.map { case (id, amount) =>
        s"$id,$amount,${names.map(_ => "x").mkString(",")}"
      }).mkString("", "\n", "\n")
    val toBronze = files.arguments(source)
    val toSilver = toBronze ++ Seq("--layer", "silver")

    // The first batch of Silver is a rebuild, which compares nothing.
    files.drop(source, "a.csv", file(1 -> 10, 2 -> 20)): Unit
    done(toBronze)
    done(toSilver)

    // The second is a range, merged: a row with the values that it had, one with another
    // amount, and one that is new. Every column of the three is compared, or given.
    files.drop(source, "b.csv", file(1 -> 10, 2 -> 21, 3 -> 30)): Unit
    done(toBronze)
    done(toSilver)

    val silver = spark.read
      .format("delta")
      .load(files.lake.resolve(s"silver/${source.id.value.replace('.', '/')}").toUri.toString)
    silver.columns.toSeq should contain allElementsOf names
    // The row whose values are those that it had was not written again: it is of the batch
    // that wrote it first (P12.0).
    silver
      .select("id", "amount", EngineColumns.BatchSeq)
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getInt(1), row.getLong(2)))
      .sortBy(_._1) shouldBe Seq(("1", 10, 1L), ("2", 21, 2L), ("3", 30, 2L))
  }
}

object WideTableByCommandSpec {

  /** How many columns the source has, besides its key and its amount. */
  private val Columns = 1200

  /** As the JVM of the tests has, beside which the processes run. */
  private val Heap = "1g"

  /** How long a command is given: the start of a JVM and of Spark, and its batch. */
  private val Within = 8.minutes
}
