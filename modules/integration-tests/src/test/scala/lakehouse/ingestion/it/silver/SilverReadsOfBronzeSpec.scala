package lakehouse.ingestion.it.silver

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import lakehouse.ingestion.core.config.{Profile, Source}
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild}
import org.apache.spark.scheduler.{
  SparkListener,
  SparkListenerJobEnd,
  SparkListenerJobStart,
  SparkListenerTaskEnd
}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * How many times a batch of Silver reads the rows of its source in Bronze, end to end: by the
 * service, real Delta through the coordinated LogStore and a real control plane. Once: what a
 * batch makes of its rows is made in one pass over them and staged (`SilverChanges`,
 * `SilverStaging`), and what it counts, what it sets apart and what it writes are read from
 * there. And not at all, for a batch that a run before staged and did not finish.
 *
 * The rows that the tasks of the run read are counted as Spark counts them, and held against the
 * rows that the batch reads of Bronze: a source of many rows of few keys, so that what the run
 * reads of its staging, of the table of Silver and of the logs is a small part of one read of
 * Bronze.
 */
final class SilverReadsOfBronzeSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  // What is held here is of a batch that stages its rows, as every batch of the suite does,
  // whatever its size: one that keeps them on the disks of its run reads Bronze once too, and
  // again where a run finishes what another left (`SilverLocalBatchSpec`).
  override protected def stagesFrom: Profile.Silver = Profile.Silver(stagingFromRows = 0L)

  private val read = new AtomicLong
  private val ended = ConcurrentHashMap.newKeySet[String]()
  private var listening = false

  /** The rows that the tasks of the session have read, as each task says when it ends. */
  private def listen(): Unit = if (!listening) {
    listening = true
    spark.sparkContext.addSparkListener(new SparkListener {
      private val tags = new ConcurrentHashMap[Int, String]
      override def onJobStart(job: SparkListenerJobStart): Unit =
        Option(job.properties).flatMap(p => Option(p.getProperty("spark.job.tags"))).foreach {
          tags.put(job.jobId, _): Unit
        }
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => read.addAndGet(m.inputMetrics.recordsRead): Unit)
      override def onJobEnd(job: SparkListenerJobEnd): Unit =
        Option(tags.get(job.jobId)).foreach(_.split(',').foreach(ended.add(_): Unit))
    })
  }

  /** Waits until what happened so far has been heard: a job of its own is heard to end. */
  private def settle(): Unit = {
    val tag = s"settle-${UUID.randomUUID()}"
    spark.sparkContext.addJobTag(tag)
    try spark.sparkContext.parallelize(Seq(1), 1).count(): Unit
    finally spark.sparkContext.removeJobTag(tag)
    val deadline = System.nanoTime() + 30L * 1000 * 1000 * 1000
    while (!ended.contains(tag)) {
      if (System.nanoTime() > deadline)
        throw new IllegalStateException("the listener did not hear of a job that ended")
      Thread.sleep(10)
    }
  }

  /** How many times over `rows` the tasks of `run` read: the reads of Bronze of a batch. */
  private def readsOf(rows: Long)(run: => Unit): Long = {
    listen()
    settle()
    val before = read.get()
    run
    settle()
    val records = read.get() - before
    info(s"$records rows read by the tasks of the run, for $rows rows of the batch in Bronze")
    Math.round(records.toDouble / rows)
  }

  private val Keys = 50
  private val Rows = 20000

  /** A file of `Rows` rows of `Keys` keys; one row in a hundred, from `bad`, is no number. */
  private def file(from: Int, bad: Boolean): String =
    (0 until Rows)
      .map { i =>
        val amount = if (bad && i % 100 == 7) "none" else (from + i).toString
        s"${i % Keys},$amount"
      }
      .mkString("id,amount\n", "\n", "\n")

  private def typed(): Source =
    orders(columns = "amount: { silver: { type: int } }", rejected = "0.5")

  /** What a run into Silver says of its batch: the rows read, written and set apart. */
  private def counted(of: Source): (Option[Long], Option[Long], Option[Long]) = {
    val counts = ingested(toSilver(of)).counts
    (counts.rowsRead, counts.rowsWritten, counts.rowsRejected)
  }

  test("the first batch of a source, a rebuild, reads Bronze once") {
    val source = orders()
    toBronze(source, "a.csv", file(0, bad = false))

    readsOf(Rows.toLong) {
      counted(source) shouldBe ((Some(Rows.toLong), Some(Keys.toLong), Some(0L))): Unit
    } shouldBe 1L
    planOf(source, 1) shouldBe a[Rebuild]
  }

  test("a rebuild that sets rows apart reads Bronze once: its quarantine is of what it staged") {
    val source = typed()
    toBronze(source, "a.csv", file(0, bad = true))

    readsOf(Rows.toLong) {
      counted(source) shouldBe ((Some(Rows.toLong), Some(Keys.toLong), Some(Rows / 100L))): Unit
    } shouldBe 1L
  }

  test("a range reads the rows that its versions added once") {
    val source = typed()
    toBronze(source, "a.csv", file(0, bad = false))
    ingested(toSilver(source))
    toBronze(source, "b.csv", file(100000, bad = true), anHourAgo.plusSeconds(60))

    readsOf(Rows.toLong) {
      counted(source) shouldBe ((Some(Rows.toLong), Some(Keys.toLong), Some(Rows / 100L))): Unit
    } shouldBe 1L
    planOf(source, 2) shouldBe a[Range]
  }

  Seq(FaultPoint.AfterRead, FaultPoint.AfterCounts, FaultPoint.AfterQuarantineWrite).foreach {
    point =>
      test(
        s"a batch that a run staged, and left at $point, is finished with nothing read of Bronze"
      ) {
        val source = typed()
        toBronze(source, "a.csv", file(0, bad = true))
        dies(source, point)

        readsOf(Rows.toLong) {
          counted(source) shouldBe ((Some(Rows.toLong), Some(Keys.toLong), Some(Rows / 100L))): Unit
        } shouldBe 0L
        statuses(source) shouldBe Seq(1L -> "COMMITTED")
      }
  }
}
