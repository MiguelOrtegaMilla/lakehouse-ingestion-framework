package lakehouse.ingestion.it.compaction

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{EngineColumns, Source, TableLocation}
import lakehouse.ingestion.core.control.Layer
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.it.support.StressTest
import org.apache.spark.sql.functions.{col, concat, lit}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: how long the jobs of a compaction take to stop once
 * the time that it has under the leases of its writers has run out (discovery §17, P11.8 e;
 * ADR-0033 §2). It is what the pause of a source is longer by than `compaction.lease_wait` and
 * `compaction.lease_hold`.
 *
 * The compaction is the engine's, of a table that takes seconds to write again, with two seconds
 * under the leases: the time runs out with its tasks at work, or, where the machine is slow to
 * start its job, before the first. Each says which it was, by how long it took: a task stops
 * between two of its records, within milliseconds; a job that has not started is told again
 * every 200 ms until it has. A machine fast enough to compact in the two seconds measures
 * nothing, and says so. That the jobs are stopped, and that nothing is then committed or held,
 * is in `CompactionUnderLeasesSpec`, with the compaction held in a task and no table of this
 * size.
 *
 * What it says is printed, each line starting with `MEASURE`, and is what ADR-0033 has. Its
 * numbers are of this machine, with a local disk and `local[2]`: on a cluster a task is told to
 * stop over the network, and it is to be measured there (E2). It is tagged as a stress run, and
 * is run with `sbt stress`, or alone.
 */
final class CompactionStopMeasureSpec extends AnyFunSuite with Matchers with CompactionSuite {

  import CompactionStopMeasureSpec._

  /**
   * A table where the Silver of a source is, of `files` of a quarter of a million rows in each
   * of `partitions`. It is written here, and by no run: what is looked at is its compaction.
   *
   * @param by the column that it is partitioned by
   */
  private def heavy(of: Source, by: String, partitions: Seq[String], files: Int): TableLocation = {
    val table = silver(of)
    for (file <- 0 until files; (partition, n) <- partitions.zipWithIndex) {
      val from = (file.toLong * partitions.size + n) * Rows
      val rows = spark
        .range(from, from + Rows)
        .select(
          lit(partition).as(by),
          col("id").cast("string").as("id"),
          concat(lit("a value of the row "), col("id")).as("amount")
        )
      rows.coalesce(1).write.format("delta").partitionBy(by).mode("append").save(table.uri)
    }
    table
  }

  private def underLeases(of: Source, hold: FiniteDuration): Compactions.Outcome =
    compactionsOn(attempts = 0).compact(of, versionOf(of), Layer.Silver, leaseHold = Some(hold))

  private def measured(what: String, of: Source, table: TableLocation): Unit = {
    val files = filesOf(table)
    Seq.tabulate(Times) { time =>
      underLeases(of, Bound) match {
        case Compactions.Outcome.Failed(_, _, message) =>
          val took = TookToStop.findFirstMatchIn(message).map(_.group(1).toLong)
          println(
            s"MEASURE stop of a compaction of $what, $files files, ${time + 1} of $Times: " +
              took.fold(s"not stopped by its time: $message")(ms =>
                s"its jobs stopped $ms ms after they were told to"
              )
          )
        case other =>
          println(
            s"MEASURE stop of a compaction of $what, $files files, ${time + 1} of $Times: it " +
              s"was not stopped within ${Bound.toSeconds} s, and nothing is measured: $other"
          )
      }
    }: Unit
    // And what it takes whole, with the time that it needs.
    val started = System.nanoTime()
    compacted(underLeases(of, 10.minutes)): Unit
    println(
      s"MEASURE a compaction of $what, $files files, takes " +
        s"${(System.nanoTime() - started).nanos.toMillis} ms whole"
    )
  }

  test("the jobs of a compaction of the partition of its source, stopped at work", StressTest) {
    val ours = orders()
    measured(
      "the partition of its source",
      ours,
      heavy(ours, EngineColumns.SourceId, Seq(ours.id.value), files = 4)
    )
  }

  test(
    "the jobs of a compaction of a table whole, of three partitions, stopped at work",
    StressTest
  ) {
    val ours = orders(partitionBy = "[region]")
    measured(
      "a table whole of three partitions",
      ours,
      heavy(ours, "region", Seq("north", "south", "east"), files = 3)
    )
  }
}

object CompactionStopMeasureSpec {

  /** The rows of each file of a table that takes a compaction seconds to write again. */
  private val Rows = 250000L

  /** The time that each compaction has under the leases. */
  private val Bound = 2.seconds

  /** How many times each is stopped: what is not committed is there to compact again. */
  private val Times = 3

  private val TookToStop = """Its jobs were stopped, which took (\d+) ms""".r
}
