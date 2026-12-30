package lakehouse.ingestion.it.silver

import java.util.UUID

import lakehouse.ingestion.core.config.{EngineColumns, Source}
import lakehouse.ingestion.it.support.StressTest
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: what a small batch of Silver takes from end to end,
 * a range of Bronze of ten rows merged into a table that has many files already, as the engine
 * is. Run on two commits of the engine, in turn, it says what a change costs a batch: it was
 * written for the state of a sequence in the commit of its batch (ADR-0037 §1, discovery §17,
 * E12), which adds no commit and no read to a batch of Silver.
 *
 * The files that fill the table are in its log and nowhere else, as rows of another source, in
 * its own partition: a merge looks at the rows of its source alone, and reads none of them. What
 * grows with them is what Delta does with the log of the table, which is what a commit more, or
 * a snapshot more, would cost a batch.
 *
 * Each size is measured in two ways: `warm`, the batches of one process, one after the other;
 * and `cold`, with the cache of Delta emptied before each, as a process of its own has it. The
 * batch of Bronze that each batch of Silver reads is written before the clock starts.
 *
 * What it says is printed, each line starting with `MEASURE`. '''Its numbers are of this
 * machine, with a local disk, a PostgreSQL in a container beside it and `local[2]`.''' Nothing
 * is run unless it is asked for (`MEASURE_FILES=100,10000,100000`, and `MEASURE_TIMES`, 12
 * unless said), as a stress run.
 */
final class SilverBatchMeasureSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  import SilverBatchMeasureSpec._

  // The table has files in its log that are nowhere else: no ledger is asked of it.
  override protected def asksTheLedgerItself: Boolean = true

  private def logOf(of: Source): DeltaLog = DeltaLog.forTable(spark, new HadoopPath(silver(of).uri))

  /** A batch of Bronze of ten rows, five of keys that Silver has and five of new ones. */
  private def tenRows(of: Source, number: Int): Unit = {
    val rows = (0 until 10).map(row => s"${number * 5 + row},${number * 100 + row}")
    toBronze(
      of,
      f"orders-$number%06d.csv",
      ("id,amount" +: rows).mkString("", "\n", "\n"),
      anHourAgo.plusSeconds(number.toLong)
    ): Unit
  }

  /** The table of Silver of a source given `files` files more, of another source, in one commit. */
  private def filled(of: Source, files: Int): Unit = {
    val log = logOf(of)
    val now = System.currentTimeMillis()
    val adds = (0 until files).map { number =>
      AddFile(
        path = s"${EngineColumns.SourceId}=measure.another/" +
          f"part-$number%05d-${UUID.randomUUID()}-c000.snappy.parquet",
        partitionValues = Map(EngineColumns.SourceId -> "measure.another"),
        size = 1200L + number % 300,
        modificationTime = now,
        dataChange = true,
        stats = """{"numRecords":10}"""
      )
    }
    val took = timed(log.startTransaction(None).commit(adds, DeltaOperations.ManualUpdate))
    val snapshot = log.update()
    info(
      f"MEASURE-FILLED files=${snapshot.numOfFiles} version=${snapshot.version} commit_ms=$took%.0f"
    )
  }

  if (Sizes.nonEmpty)
    test("a small batch of Silver into a table that has many files", StressTest) {
      // What the machine and the JVM do first is in none of the measures.
      val warmed = orders()
      (1 to 4).foreach { number =>
        tenRows(warmed, number)
        ingested(toSilver(warmed))
      }

      Sizes.foreach { files =>
        val source = orders()
        tenRows(source, 1)
        ingested(toSilver(source))
        filled(source, files)
        var number = 1
        Seq("warm", "cold").foreach { mode =>
          val times = (1 to Times + 2).map { time =>
            number += 1
            tenRows(source, number)
            if (mode == "cold") DeltaLog.clearCache()
            Thread.sleep(200)
            val before = logOf(source).update().version
            val took = timed(ingested(toSilver(source)))
            val after = logOf(source).update().version
            info(
              f"MEASURE-ROW files=$files mode=$mode time=$time from=$before to=$after ms=$took%.0f"
            )
            took
          }
          // The first two of each way are not counted: the first after the table was filled
          // loads its log whole, in both ways.
          val counted = times.drop(2).sorted
          info(
            f"MEASURE files=$files mode=$mode times=${counted.size} " +
              f"median_ms=${(counted(counted.size / 2) + counted((counted.size - 1) / 2)) / 2}%.0f " +
              f"min_ms=${counted.head}%.0f max_ms=${counted.last}%.0f"
          )
        }
      }
    }
}

object SilverBatchMeasureSpec {

  private val Sizes: Vector[Int] =
    sys.env.get("MEASURE_FILES").toVector.flatMap(_.split(',')).map(_.trim.toInt)

  private val Times: Int = sys.env.get("MEASURE_TIMES").fold(12)(_.toInt)

  private def timed[A](body: => A): Double = {
    val from = System.nanoTime()
    body: Unit
    (System.nanoTime() - from) / 1e6
  }
}
