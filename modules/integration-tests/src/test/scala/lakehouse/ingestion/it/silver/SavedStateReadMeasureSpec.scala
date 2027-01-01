package lakehouse.ingestion.it.silver

import java.util.UUID

import scala.collection.mutable

import lakehouse.ingestion.core.config.{EngineColumns, Source, TableLocation}
import lakehouse.ingestion.core.control.TxnAppId
import lakehouse.ingestion.engine.delta.{
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceState,
  SequenceStates
}
import lakehouse.ingestion.it.support.StressTest
import lakehouse.ingestion.logstore.CommitContext
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: what it costs a small batch that its run reads what
 * the table has saved of the state of its sequence before it plans (ADR-0037 §7), with Delta
 * Kernel, in a table that has many files already.
 *
 * A batch of ten rows is run from end to end in two ways, in turn, each on a table of its own
 * that was filled alike:
 *
 *  - `read`: the engine as it is;
 *  - `none`: the engine with nothing that reads a saved state, which answers that the table has
 *    none (a double of `SequenceStates`). Everything else that a run asks of its table before it
 *    plans is in both.
 *
 * In Bronze the batch is a file of ten records; in Silver, a range of Bronze of ten rows merged
 * into the table. The files that fill a table are in its log and nowhere else, in the commit of
 * its version 10, where Delta writes a checkpoint: what grows with them is what Delta and Kernel
 * do with the log of the table.
 *
 * Each size is measured in two ways: `warm`, the batches of one process, one after the other;
 * and `cold`, with the cache of Delta emptied before each, as a process of its own has it.
 *
 * What it says is printed, each line starting with `MEASURE`. '''Its numbers are of this
 * machine, with a local disk, a PostgreSQL in a container beside it and `local[2]`.''' Nothing
 * is run unless it is asked for (`MEASURE_FILES=100,10000,100000`; `MEASURE_LAYERS`, both unless
 * said; `MEASURE_TIMES`, 12 unless said), as a stress run.
 */
final class SavedStateReadMeasureSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  import SavedStateReadMeasureSpec._

  // The tables have files in their logs that are nowhere else: no ledger is asked of them.
  override protected def asksTheLedgerItself: Boolean = true

  // What each read of a saved state took, in the way that reads one.
  private val reads = mutable.Buffer.empty[Double]

  private def clocked(session: SparkSession, tables: DeltaTableTransactions): SequenceStates = {
    val kernel = new KernelSequenceStates(session, tables)
    new SequenceStates {
      override def read(table: TableLocation, sequence: TxnAppId): SequenceStates.Read = {
        var found: SequenceStates.Read = null
        reads += timed { found = kernel.read(table, sequence) }
        found
      }
      override def say(
          table: TableLocation,
          sequence: TxnAppId,
          state: SequenceState,
          inPlaceOf: Option[SequenceState],
          by: CommitContext
      ): SequenceStates.Answer = kernel.say(table, sequence, state, inPlaceOf, by)
      override def sayAll(
          table: TableLocation,
          saying: Seq[SequenceStates.Saying],
          by: CommitContext
      ): SequenceStates.Answer = kernel.sayAll(table, saying, by)
    }
  }

  private def statesOf(arm: String): (SparkSession, DeltaTableTransactions) => SequenceStates =
    if (arm == Reads) clocked else (_, _) => NoStates

  private def logOf(table: TableLocation): DeltaLog =
    DeltaLog.forTable(spark, new HadoopPath(table.uri))

  private def tenRecords(number: Int): String = {
    val rows = (0 until 10).map(row => s"${number * 5 + row},${number * 100 + row}")
    ("id,amount" +: rows).mkString("", "\n", "\n")
  }

  /**
   * A table given `files` files more, of another source and in its own partition where the
   * table has one, in the commit of its version 10.
   */
  private def filled(table: TableLocation, files: Int, partitioned: Boolean): Unit = {
    val log = logOf(table)
    while (log.update().version < 9)
      log.startTransaction(None).commit(Nil, DeltaOperations.ManualUpdate): Unit
    log.update().version shouldBe 9
    val now = System.currentTimeMillis()
    val adds = (0 until files).map { number =>
      val name = f"part-$number%05d-${UUID.randomUUID()}-c000.snappy.parquet"
      AddFile(
        path = if (partitioned) s"${EngineColumns.SourceId}=measure.another/$name" else name,
        partitionValues =
          if (partitioned) Map(EngineColumns.SourceId -> "measure.another") else Map.empty,
        size = 1200L + number % 300,
        modificationTime = now,
        dataChange = true,
        stats = """{"numRecords":10}"""
      )
    }
    val took = timed(log.startTransaction(None).commit(adds, DeltaOperations.ManualUpdate))
    val snapshot = log.update()
    snapshot.version shouldBe 10
    info(
      f"MEASURE-FILLED table=${table.uri.split('/').takeRight(3).mkString("/")} " +
        f"files=${snapshot.numOfFiles} commit_ms=$took%.0f"
    )
  }

  /** A layer to measure: a source of it, its table, and one batch of ten rows into it. */
  private trait Measured {
    def table: TableLocation
    def partitioned: Boolean

    /** What a batch needs that is not measured. */
    def prepare(number: Int): Unit

    def batch(arm: String): Unit
  }

  private def bronzeOf(): Measured = new Measured {
    private val source = fileSource()
    override def table: TableLocation = bronze(source)
    override def partitioned: Boolean = false
    override def prepare(number: Int): Unit =
      drop(source, f"orders-$number%06d.csv", tenRecords(number)): Unit
    override def batch(arm: String): Unit =
      ingested(launch(source, service(statesOf = statesOf(arm)))): Unit
  }

  private def silverOf(): Measured = new Measured {
    private val source: Source = orders()
    override def table: TableLocation = silver(source)
    override def partitioned: Boolean = true
    // The batch of Bronze that the batch of Silver reads is written before the clock starts.
    override def prepare(number: Int): Unit =
      toBronze(
        source,
        f"orders-$number%06d.csv",
        tenRecords(number),
        anHourAgo.plusSeconds(number.toLong)
      ): Unit
    override def batch(arm: String): Unit =
      ingested(toSilver(source, statesOf = statesOf(arm))): Unit
  }

  private def median(of: Iterable[Double]): Double = {
    val sorted = of.toVector.sorted
    (sorted(sorted.size / 2) + sorted((sorted.size - 1) / 2)) / 2
  }

  if (Sizes.nonEmpty)
    test(
      "a small batch that reads the saved state of its sequence, and one that reads none",
      StressTest
    ) {
      Layers.foreach { layer =>
        def measured(): Measured = if (layer == "bronze") bronzeOf() else silverOf()
        // What the machine and the JVM do first is in none of the measures.
        Arms.foreach { arm =>
          val warmed = measured()
          (1 to 4).foreach { number =>
            warmed.prepare(number)
            warmed.batch(arm)
          }
        }

        Sizes.foreach { files =>
          val of = Arms.map(arm => arm -> measured()).toMap
          Arms.foreach { arm =>
            of(arm).prepare(1)
            of(arm).batch(arm)
            filled(of(arm).table, files, of(arm).partitioned)
          }
          var number = 1
          Seq("warm", "cold").foreach { mode =>
            val took = Arms.map(_ -> mutable.Buffer.empty[Double]).toMap
            val read = mutable.Buffer.empty[Double]
            (1 to Times + 2).foreach { time =>
              number += 1
              // Which goes first, in turn as well.
              val order = if (time % 2 == 0) Arms else Arms.reverse
              order.foreach { arm =>
                of(arm).prepare(number)
                Thread.sleep(200)
                reads.clear()
                val from = logOf(of(arm).table).update().version
                if (mode == "cold") DeltaLog.clearCache()
                val ms = timed(of(arm).batch(arm))
                val to = logOf(of(arm).table).update().version
                info(
                  f"MEASURE-ROW layer=$layer files=$files mode=$mode arm=$arm time=$time " +
                    f"from=$from to=$to ms=$ms%.0f read_ms=${reads.sum}%.0f reads=${reads.size}"
                )
                // The first two of each way are not counted: the first after the table was
                // filled loads its log whole.
                if (time > 2) {
                  took(arm) += ms
                  if (arm == Reads) read += reads.sum
                }
              }
            }
            val (reading, none) = (median(took(Reads)), median(took(ReadsNone)))
            info(
              f"MEASURE layer=$layer files=$files mode=$mode times=${took(Reads).size} " +
                f"read_median_ms=$reading%.0f none_median_ms=$none%.0f " +
                f"more_ms=${reading - none}%.0f more_pct=${(reading - none) / none * 100}%.1f " +
                f"read_min_ms=${took(Reads).min}%.0f none_min_ms=${took(ReadsNone).min}%.0f " +
                f"the_read_median_ms=${median(read)}%.0f"
            )
          }
        }
      }
    }
}

object SavedStateReadMeasureSpec {

  private val Reads = "read"
  private val ReadsNone = "none"
  private val Arms: Vector[String] = Vector(Reads, ReadsNone)

  private val Sizes: Vector[Int] =
    sys.env.get("MEASURE_FILES").toVector.flatMap(_.split(',')).map(_.trim.toInt)

  private val Layers: Vector[String] =
    sys.env.getOrElse("MEASURE_LAYERS", "bronze,silver").split(',').map(_.trim).toVector

  private val Times: Int = sys.env.get("MEASURE_TIMES").fold(12)(_.toInt)

  /** Nothing that reads a saved state: the table has none, and none is said. */
  private object NoStates extends SequenceStates {
    override def read(table: TableLocation, sequence: TxnAppId): SequenceStates.Read =
      SequenceStates.Read.NoTable
    override def say(
        table: TableLocation,
        sequence: TxnAppId,
        state: SequenceState,
        inPlaceOf: Option[SequenceState],
        by: CommitContext
    ): SequenceStates.Answer = throw new IllegalStateException("no state is said here")
    override def sayAll(
        table: TableLocation,
        saying: Seq[SequenceStates.Saying],
        by: CommitContext
    ): SequenceStates.Answer = throw new IllegalStateException("no state is said here")
  }

  private def timed[A](body: => A): Double = {
    val from = System.nanoTime()
    body: Unit
    (System.nanoTime() - from) / 1e6
  }
}
