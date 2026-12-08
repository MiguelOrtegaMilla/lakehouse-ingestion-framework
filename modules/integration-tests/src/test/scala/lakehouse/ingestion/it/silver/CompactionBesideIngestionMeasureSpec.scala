package lakehouse.ingestion.it.silver

import java.util.ConcurrentModificationException
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean

import scala.jdk.CollectionConverters._
import scala.util.Try

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{Profile, Source, TableLocation}
import lakehouse.ingestion.core.control.{Layer, RunEnd}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.it.support.{StressTest, TakenAtItsWord}
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: how an `OPTIMIZE` of the partition of a source fares
 * beside a writer of that partition that does not stop, and what it costs the writer, by how the
 * two are coordinated (discovery §17, P11.2; ADR-0031). The writer is the engine itself, a run of
 * the source into Bronze and then one into Silver, over and over, in this JVM, as a chain of runs
 * of one process would be, with no time between them; the compaction is Delta's, under the
 * LogStore of the engine, in a session of its own.
 *
 * The ways measured: with no lease, the `OPTIMIZE` tried again at once when it loses to a commit
 * of the writer (Delta does not try it again, `DeltaOptimizeContractSpec`); under the lease of
 * the source in Silver, taken as a run takes it, which the runs of the writer then skip; with no
 * lease for a number of attempts, and then under the lease; and, as the control, the `OPTIMIZE`
 * of the table of Bronze, which is not partitioned by its source and which the appends of the
 * writer never fail. Against two writers: one whose batches each change a key that Silver has,
 * whose `MERGE` leaves the partition in one file, so that a compaction finds nothing to put
 * together; and one whose batches add keys and, one in three, change some of the latest, so
 * that the partition gains a file at every batch and loses one at a correction. Each compaction
 * says the files of the partition before it, and whether it put any together.
 *
 * What it says is printed, each line starting with `MEASURE`, and is what ADR-0031 has. Its
 * numbers are of this machine, with a local disk and `local[2]`: on object storage a commit and
 * a compaction take longer, and the window in which they meet is wider (E2). It is tagged as a
 * stress run, and is run with `sbt stress`, or alone.
 */
final class CompactionBesideIngestionMeasureSpec
    extends AnyFunSuite
    with Matchers
    with SilverRunsSuite {

  import CompactionBesideIngestionMeasureSpec._

  // Two processes do not share Delta's lock of a commit, which one JVM has for a table: the
  // writer and the compaction here are to meet as two processes would (SilverConflictSpec).
  override protected def sparkConf: Map[String, String] =
    super.sparkConf.updated("spark.databricks.delta.commitLock.enabled", "false")

  // A run tries again as a profile has it by default.
  override protected def retries: Profile.Retries = Profile.Retries.Default

  test(
    "an OPTIMIZE beside a writer of batches that each change a key that Silver has",
    StressTest
  ) {
    measured(Intensity("upserts", changed = 1, added = 2, changeEvery = 1, gapMillis = 12000L))
  }

  test(
    "an OPTIMIZE beside a writer of batches of new keys, one in three with changes",
    StressTest
  ) {
    measured(
      Intensity(
        "inserts, and changes",
        changed = 50,
        added = 5000,
        changeEvery = 3,
        gapMillis = 12000L
      )
    )
  }

  /** Each way of compacting, beside a writer of one intensity, as it is said and measured. */
  private def measured(intensity: Intensity): Unit = {
    val source = orders()
    val writer = new Writer(source, intensity)
    // Batches enough for the partition to have files to put together, and keys to change.
    (1 to Warm).foreach(_ => writer.cycle())

    val running = new Thread(writer, "the writer of the partition")
    running.start()
    try {
      Thread.sleep(intensity.gapMillis)
      report(
        intensity,
        phase(writer, "the writer alone")((1 to Rounds).flatMap { _ =>
          Thread.sleep(intensity.gapMillis)
          None
        })
      )
      val ways = Seq(
        "Silver, no lease" -> (() => withoutLease(silver(source), source, MaxAttempts)),
        "Silver, under the lease" -> (() => underLease(source)),
        s"Silver, no lease for $Hybrid attempts, then the lease" -> (() => hybrid(source, Hybrid)),
        "Bronze, no lease" -> (() => withoutLease(bronze(source), source, MaxAttempts))
      )
      val measured = ways.map { case (way, compaction) =>
        val done = phase(writer, way)((1 to Rounds).map { _ =>
          Thread.sleep(intensity.gapMillis)
          val table = if (way.startsWith("Bronze")) bronze(source) else silver(source)
          val files = filesOf(table, source)
          val before = compactionsOf(table)
          val made = compaction()
          made.copy(files = files, worked = compactionsOf(table) - before)
        })
        report(intensity, done)
        done
      }

      // What holds whatever the machine: under the lease each compaction ends at its first
      // attempt, and the appends of Bronze fail none.
      measured(1).compactions.map(c => (c.done, c.attempts)).distinct shouldBe Seq((true, 1))
      measured(3).compactions.map(c => (c.done, c.attempts)).distinct shouldBe Seq((true, 1))
    } finally {
      writer.stop.set(true)
      running.join(JoinMillis)
    }
    writer.errors.asScala.toSeq shouldBe empty: Unit
  }

  // ---------------------------------------------------------------------------------------------
  // The writer
  // ---------------------------------------------------------------------------------------------

  /**
   * A run of a source into Bronze and one into Silver, again and again, until it is stopped. Each
   * batch changes keys that Silver has, spread over the partition, so that the `MERGE` of Silver
   * writes again files of it, as an update of a source does, and adds keys.
   */
  final private class Writer(source: Source, intensity: Intensity) extends Runnable {
    val stop = new AtomicBoolean(false)
    val runs = new ConcurrentLinkedQueue[Run]
    val errors = new ConcurrentLinkedQueue[Throwable]
    @volatile private var batch = 0
    @volatile private var keys = 0L
    private val random = new scala.util.Random(BatchSeed)

    def cycle(): Unit = {
      batch += 1
      val n = batch
      val text = new StringBuilder("id,amount\n")
      // Keys of the last two batches: the `MERGE` writes again the files that have them, which
      // are the latest of the partition, and adds one of the keys that it adds.
      val recent = math.min(keys, 2L * intensity.added)
      if (recent > 0 && n % intensity.changeEvery == 0)
        (1 to intensity.changed).foreach { _ =>
          text.append(s"k${keys - 1 - (random.nextDouble() * recent).toLong},$n\n")
        }
      (1 to intensity.added).foreach { _ =>
        text.append(s"k$keys,$n\n")
        keys += 1
      }
      toBronze(source, f"b$n%05d.csv", text.toString, at(n))
      val began = System.nanoTime()
      val outcome = toSilver(source)
      runs.add(Run(System.nanoTime(), (System.nanoTime() - began) / 1000000L, outcome)): Unit
    }

    override def run(): Unit =
      while (!stop.get())
        try cycle()
        catch { case e: Throwable => errors.add(e): Unit }
  }

  private def at(n: Int) = anHourAgo.plusSeconds(n.toLong)

  // ---------------------------------------------------------------------------------------------
  // The ways of compacting
  // ---------------------------------------------------------------------------------------------

  /**
   * An `OPTIMIZE` of the partition of the source, where the table is partitioned by its source,
   * as a table of Silver is here; of the whole table, where it is not, as a table of Bronze is.
   */
  private def compact(table: TableLocation, source: Source): Unit = {
    val optimize = DeltaTable.forPath(spark.newSession(), table.uri).optimize()
    val partitioned = delta.shapeOf(table).exists(_.partitionColumns.contains("_source_id"))
    (if (partitioned) optimize.where(s"_source_id = '${source.id.value}'") else optimize)
      .executeCompaction(): Unit
  }

  /** With no lease: tried again at once when it loses to another commit, up to `max` times. */
  private def withoutLease(table: TableLocation, source: Source, max: Int): Compaction = {
    val began = System.nanoTime()
    var attempts = 0
    var done = false
    while (!done && attempts < max) {
      attempts += 1
      done = Try(compact(table, source)).fold(
        {
          case lost if conflict(lost) => false
          case other => throw other
        },
        _ => true
      )
    }
    Compaction(done, attempts, millisSince(began), waited = 0L)
  }

  /** Under the lease of the source in Silver, asked for until it is free, as a run asks. */
  private def underLease(source: Source): Compaction = {
    val began = System.nanoTime()
    def taken(): LeasedRun =
      LeasedRun.open(
        database,
        starting(source, Layer.Silver),
        versionOf(source),
        timing,
        TakenAtItsWord
      ) match {
        case Right(run) => run
        case Left(_) => Thread.sleep(LeasePollMillis); taken()
      }
    val leased = taken()
    val waited = millisSince(began)
    try {
      compact(silver(source), source)
      Compaction(done = true, attempts = 1, millisSince(began), waited)
    } finally {
      leased.finish(RunEnd.Succeeded()): Unit
      leased.close()
    }
  }

  /** With no lease for `n` attempts, and then under the lease. */
  private def hybrid(source: Source, n: Int): Compaction = {
    val first = withoutLease(silver(source), source, n)
    if (first.done) first
    else {
      val leased = underLease(source)
      Compaction(
        done = true,
        first.attempts + 1,
        first.millis + leased.millis,
        leased.waited,
        leasedAfter = true
      )
    }
  }

  private def conflict(error: Throwable): Boolean =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .exists(_.isInstanceOf[ConcurrentModificationException])

  // ---------------------------------------------------------------------------------------------
  // What is measured
  // ---------------------------------------------------------------------------------------------

  /** The compactions of a way, and the runs of the writer that ended while they were made. */
  private def phase(writer: Writer, way: String)(compactions: => Seq[Compaction]): Phase = {
    val began = System.nanoTime()
    val made = compactions
    val ended = System.nanoTime()
    val runs = writer.runs.asScala.toSeq.filter(run => run.endedAt >= began && run.endedAt <= ended)
    Phase(way, made, runs, (ended - began) / 1000000L)
  }

  private def report(intensity: Intensity, phase: Phase): Unit = {
    val runs = phase.runs
    def count(p: Outcome => Boolean) = runs.count(run => p(run.outcome))
    val ingested = runs.collect { case Run(_, _, done: Outcome.Ingested) => done }
    val conflicts = ingested.flatMap(_.counts.writeConflicts).sum
    val retried = ingested.flatMap(_.counts.retries).sum
    println(
      s"MEASURE ${intensity.name}, ${phase.way}: ${phase.millis} ms; runs into Silver ${runs.size}, " +
        s"ingested ${ingested.size}, skipped ${count(_.isInstanceOf[Outcome.Skipped])}, " +
        s"failed ${count(_.isInstanceOf[Outcome.Failed])}, " +
        s"nothing new ${count(_.isInstanceOf[Outcome.NothingNew])}; write conflicts tried " +
        s"again $conflicts, retries $retried; a run took ${stats(runs.map(_.millis))} ms"
    )
    if (phase.compactions.nonEmpty)
      println(
        s"MEASURE ${intensity.name}, ${phase.way}: compactions ${phase.compactions.size}, " +
          s"ended " +
          s"${phase.compactions.count(_.done)}, under the lease after losing " +
          s"${phase.compactions.count(_.leasedAfter)}; that put files together " +
          s"${phase.compactions.count(_.worked > 0)}; files of the partition before " +
          s"${phase.compactions.map(_.files).mkString(",")}; attempts " +
          s"${phase.compactions.map(_.attempts).mkString(",")}; ms " +
          s"${stats(phase.compactions.map(_.millis))}; waited for the lease ms " +
          s"${stats(phase.compactions.map(_.waited))}"
      )
  }

  /** How many files the table has of the source, in its partition where it has one. */
  private def filesOf(table: TableLocation, source: Source): Int = {
    val all = DeltaLog.forTable(spark, table.uri).update().allFiles.collect().toSeq
    val partitioned = delta.shapeOf(table).exists(_.partitionColumns.contains("_source_id"))
    if (partitioned) all.count(_.partitionValues.get("_source_id").contains(source.id.value))
    else all.size
  }

  /** How many compactions a table has had. */
  private def compactionsOf(table: TableLocation): Long =
    DeltaTable.forPath(spark, table.uri).history().where("operation = 'OPTIMIZE'").count()

  private def stats(values: Seq[Long]): String =
    if (values.isEmpty) "-"
    else {
      val sorted = values.sorted
      s"min ${sorted.head}, median ${sorted(sorted.size / 2)}, max ${sorted.last}"
    }

  private def millisSince(began: Long): Long = (System.nanoTime() - began) / 1000000L
}

object CompactionBesideIngestionMeasureSpec {

  /** Batches before anything is measured. */
  private val Warm = 8

  /** Compactions of each way. */
  private val Rounds = 5

  /** Attempts of an OPTIMIZE with no lease, before it is counted as one that did not end. */
  private val MaxAttempts = 50

  /** Attempts with no lease before the hybrid way takes the lease. */
  private val Hybrid = 3

  private val LeasePollMillis = 100L

  /** Seeds the keys that a batch changes: the same batches at every measurement. */
  private val BatchSeed = 11L

  /**
   * How many keys of Silver a batch of the writer changes, in one batch of `changeEvery`, and how
   * many it adds, in every batch; and how long the compactions wait for each other.
   */
  final private case class Intensity(
      name: String,
      changed: Int,
      added: Int,
      changeEvery: Int,
      gapMillis: Long
  )

  final private case class Run(endedAt: Long, millis: Long, outcome: Outcome)

  final private case class Compaction(
      done: Boolean,
      attempts: Int,
      millis: Long,
      waited: Long,
      leasedAfter: Boolean = false,
      files: Int = 0,
      worked: Long = 0L
  )

  final private case class Phase(
      way: String,
      compactions: Seq[Compaction],
      runs: Seq[Run],
      millis: Long
  )

  /** How long the writer is waited for, once it is told to stop. */
  private val JoinMillis = 300000L
}
