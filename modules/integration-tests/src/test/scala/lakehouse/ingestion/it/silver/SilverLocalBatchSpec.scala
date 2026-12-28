package lakehouse.ingestion.it.silver

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{EngineColumns, Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.silver.SilverPlan.Keeps
import lakehouse.ingestion.engine.silver.{BronzeAsSource, SilverPlan}
import lakehouse.ingestion.it.support.{CapturedLogs, JobsRun}
import org.apache.logging.log4j.Level
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A batch of Silver keeps the rows that it makes of Bronze by its size: in the staging of its
 * source from as many rows as its profile says (`silver.staging.from_rows`), and on the disks of
 * its run where its plan counted fewer, on real tables and a real control plane.
 *
 * How a batch keeps them is decided when it is planned, and its plan says it: the run that
 * finishes a batch keeps its rows as the run that planned it did, whatever its profile says by
 * then. A batch that keeps them on the disks of its run writes nothing to the staging of its
 * source, and is made again of Bronze by the run that finishes it. And the two ways write the
 * same: which one a batch goes by is what it costs, and nothing of what Silver has.
 */
final class SilverLocalBatchSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  // From how many rows the batches of a case stage them: as a profile that says nothing has it,
  // unless the case says otherwise for some of its runs.
  private var from = Profile.Silver.Default
  override protected def stagesFrom: Profile.Silver = from

  private val EveryBatch = Profile.Silver(stagingFromRows = 0L)

  /** The setting of a session that says whether a MERGE of Delta copies what it is given. */
  private val Copies = "spark.databricks.delta.merge.materializeSource"

  /** The name of that copy, as Delta gives it to what Spark keeps of it (`DeltaMergeContractSpec`). */
  private val DeltaCopy = "mergeMaterializedSource"

  /** Under a profile that stages its rows from so many. */
  private def staging[T](from: Profile.Silver)(body: => T): T = {
    val before = this.from
    this.from = from
    try body
    finally this.from = before
  }

  private def stagingOf(of: Source): TableLocation =
    locator.locate(Staging.table(of.id, Layer.Silver))

  private def keeps(of: Source, seq: Long): Keeps =
    SilverPlan.keepsOf(batch(of, seq).plan).fold(why => fail(s"the plan $why"), identity)

  private def typed(rejected: String, id: String = newSourceId().value): Source =
    orders(id = id, columns = "amount: { silver: { type: int } }", rejected = rejected)

  /** What a run says of the batches that it keeps on its disks: once for each. */
  private def keptOnDisk[T](body: => T): (T, Int) = {
    val (result, logged) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(body)
    (result, logged.map(_.message).count(_.contains("on the disks of its run")))
  }

  /** The rows of Silver of a source, with the value of each as text, and its quarantine. */
  private def written(of: Source): (Seq[String], Seq[String]) = {
    val rows = spark.read
      .format("delta")
      .load(silver(of).uri)
      .selectExpr(
        "id",
        "CAST(amount AS STRING)",
        EngineColumns.BronzeVersion,
        EngineColumns.BatchSeq
      )
      .collect()
      .map(_.mkString("|"))
      .sorted
      .toSeq
    val apart = spark.read
      .format("delta")
      .load(silverQuarantine(of).uri)
      .select(Quarantine.ErrorTypeColumn, Quarantine.BronzeVersion, Quarantine.BatchSeq)
      .collect()
      .map(_.mkString("|"))
      .sorted
      .toSeq
    (rows, apart)
  }

  test("a batch of fewer rows than a profile stages them from keeps them on the disks of its run") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")

    val (whole, kept) = keptOnDisk(ingested(toSilver(source)))

    keeps(source, 1) shouldBe Keeps.Local
    SilverPlan.bronzeRowsOf(batch(source, 1).plan) shouldBe Right(Some(3L))
    kept shouldBe 1
    whole.counts.rowsRead shouldBe Some(3L)
    // Nothing of it was staged: the source has no staging at all.
    isThere(stagingOf(source)) shouldBe false
    silverRows(source)
      .map(row => row._1 -> row._2) shouldBe Seq("1" -> "10", "2" -> "20", "3" -> "30")

    // And the batch after it, which reads a range.
    toBronze(source, "b.csv", "id,amount\n3,31\n4,40\n", anHourAgo.plusSeconds(60))
    keptOnDisk(ingested(toSilver(source)))._2 shouldBe 1
    keeps(source, 2) shouldBe Keeps.Local
    isThere(stagingOf(source)) shouldBe false
    silverRows(source).map(row => row._1 -> row._2) shouldBe
      Seq("1" -> "10", "2" -> "20", "3" -> "31", "4" -> "40")
  }

  test("a batch stages its rows from as many as its profile says, and every batch with 0") {
    val source = orders()
    val fromThree = Profile.Silver(stagingFromRows = 3L)

    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    staging(fromThree)(keptOnDisk(ingested(toSilver(source))))._2 shouldBe 0
    keeps(source, 1) shouldBe Keeps.Staged
    isThere(stagingOf(source)) shouldBe true

    toBronze(source, "b.csv", "id,amount\n4,40\n5,50\n", anHourAgo.plusSeconds(60))
    staging(fromThree)(keptOnDisk(ingested(toSilver(source))))._2 shouldBe 1
    keeps(source, 2) shouldBe Keeps.Local

    toBronze(source, "c.csv", "id,amount\n6,60\n", anHourAgo.plusSeconds(120))
    staging(EveryBatch)(keptOnDisk(ingested(toSilver(source))))._2 shouldBe 0
    keeps(source, 3) shouldBe Keeps.Staged
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3", "4", "5", "6")
  }

  test("a run finishes a batch as its plan says, whatever its profile says by then") {
    // Planned to be kept on the disks of its run, and finished under a profile that stages
    // every batch: nothing is staged.
    val small = orders()
    toBronze(small, "a.csv", "id,amount\n1,10\n2,20\n")
    dies(small, FaultPoint.AfterPlan)
    keeps(small, 1) shouldBe Keeps.Local
    staging(EveryBatch)(keptOnDisk(ingested(toSilver(small))))._2 shouldBe 1
    isThere(stagingOf(small)) shouldBe false
    silverRows(small).map(_._1) shouldBe Seq("1", "2")

    // Planned to be staged, and finished under a profile that would keep it on its disks.
    val staged = orders()
    toBronze(staged, "a.csv", "id,amount\n1,10\n2,20\n")
    staging(EveryBatch)(dies(staged, FaultPoint.AfterPlan))
    keeps(staged, 1) shouldBe Keeps.Staged
    keptOnDisk(ingested(toSilver(staged)))._2 shouldBe 0
    isThere(stagingOf(staged)) shouldBe true
    silverRows(staged).map(_._1) shouldBe Seq("1", "2")
  }

  test(
    "a batch kept on the disks of a run that left it is made again by the run that finishes it"
  ) {
    val strict = typed(rejected = "0.1")
    val at = toBronze(strict, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n")
    failed(toSilver(strict)).failure shouldBe FailureClass.Data
    statuses(strict) shouldBe Seq(1L -> "PLANNED")
    keeps(strict, 1) shouldBe Keeps.Local
    isThere(stagingOf(strict)) shouldBe false

    // The source allows the row that it set apart: its rows are made of Bronze again, and what
    // it sets apart is what the run before it did, which its quarantine has once.
    val lenient = typed(rejected = "0.9", id = strict.id.value)
    val (done, kept) = keptOnDisk(ingested(toSilver(lenient)))

    kept shouldBe 1
    done.counts.rowsRead shouldBe Some(3L)
    done.counts.rowsRejected shouldBe Some(1L)
    statuses(lenient) shouldBe Seq(1L -> "COMMITTED")
    written(lenient) shouldBe ((Seq(s"1|10|$at|1", s"3|30|$at|1"), Seq(s"failed_cast|$at|1")))
  }

  test("the two ways write the same rows, and set the same apart") {
    // Each batch of Bronze is one commit after the one that made its table: versions 1 and 2.
    def made(by: Profile.Silver): ((Seq[String], Seq[String]), Seq[Keeps]) = staging(by) {
      val source = typed(rejected = "0.9")
      toBronze(source, "a.csv", "id,amount\n1,10\n2,ten\n3,30\n") shouldBe 1L
      ingested(toSilver(source))
      toBronze(
        source,
        "b.csv",
        "id,amount\n3,31\n4,forty\n5,50\n",
        anHourAgo.plusSeconds(60)
      ) shouldBe 2L
      ingested(toSilver(source))
      (written(source), Seq(keeps(source, 1), keeps(source, 2)))
    }

    val (onDisk, local) = made(Profile.Silver.Default)
    val (inStaging, staged) = made(EveryBatch)

    local shouldBe Seq(Keeps.Local, Keeps.Local)
    staged shouldBe Seq(Keeps.Staged, Keeps.Staged)
    // The last image of each key that could be taken, and each row that could not.
    onDisk shouldBe ((
      Seq("1|10|1|1", "3|31|2|2", "5|50|2|2"),
      Seq("failed_cast|1|1", "failed_cast|2|2")
    ))
    inStaging shouldBe onDisk
  }

  test("a range kept on the disks of its run is merged with no copy of its rows made by Delta") {
    // Its rows are a copy that no read of them changes (`KeptRows`), which Delta would copy again
    // before its MERGE read them: it is told not to, for that MERGE alone, and the session says
    // after it what it said before, whatever that was.
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))

    toBronze(source, "b.csv", "id,amount\n2,21\n3,30\n", anHourAgo.plusSeconds(60))
    val unset = JobsRun.during(spark)(ingested(toSilver(source)): Unit)
    keeps(source, 2) shouldBe Keeps.Local
    unset.named should not contain DeltaCopy
    spark.conf.getAll.get(Copies) shouldBe None

    // A session that says that every MERGE copies what it is given.
    toBronze(source, "c.csv", "id,amount\n3,31\n4,40\n", anHourAgo.plusSeconds(120))
    spark.conf.set(Copies, "all")
    val all =
      try JobsRun.during(spark)(ingested(toSilver(source)): Unit)
      finally {
        spark.conf.getAll.get(Copies) shouldBe Some("all")
        spark.conf.unset(Copies)
      }
    keeps(source, 3) shouldBe Keeps.Local
    all.named should not contain DeltaCopy

    silverRows(source).map(row => row._1 -> row._2) shouldBe
      Seq("1" -> "10", "2" -> "21", "3" -> "31", "4" -> "40")
  }

  // ---------------------------------------------------------------------------------------------
  // The copy on the disks of a run, let go and lost
  // ---------------------------------------------------------------------------------------------

  /** The copies of rows that Spark keeps, by the id of each, but for what Delta keeps of a table. */
  private def keptBySpark(): Set[Int] =
    spark.sparkContext.getRDDStorageInfo.toSeq
      .filterNot(info => Option(info.name).exists(_.startsWith("Delta Table State")))
      .map(_.id)
      .toSet

  test("a batch lets go of the rows that it kept on the disks of its run once they are in Silver") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = keptBySpark()
    var whileWritten = Set.empty[Int]

    ingested(
      toSilver(
        source,
        hooks = hookAt(FaultPoint.AfterCounts)(_ => whileWritten = keptBySpark() -- before)
      )
    )

    // One copy while the batch is written, and none of it once its rows are in their table: a
    // command that goes on to the next batch leaves nothing of this one on its disks.
    whileWritten should have size 1
    (keptBySpark() & whileWritten) shouldBe empty
    keeps(source, 1) shouldBe Keeps.Local
    // Nothing of its staging was asked, which the source has none of.
    isThere(stagingOf(source)) shouldBe false
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test("a batch whose copy is lost fails as one to run again, and is made again by the run after") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = keptBySpark()
    // The rows are gone from the disks before they are written, as with the executor that had
    // them: at every attempt of the run, which tries again for a few seconds.
    val losing = hookAt(FaultPoint.AfterCounts) { _ =>
      (keptBySpark() -- before).foreach { id =>
        spark.sparkContext.getPersistentRDDs.get(id).foreach(_.unpersist(blocking = true))
      }
    }
    val short =
      Profile.Retries(budget = 3.seconds, firstBackoff = 200.millis, maxBackoff = 500.millis)

    val lost = failed(toSilver(source, hooks = losing, tries = short))

    lost.failure shouldBe FailureClass.Transient
    lost.message should include(
      "kept on the disks of its run while it wrote them are no longer there"
    )
    lost.message should include("The batch stays planned")
    statuses(source) shouldBe Seq(1L -> "PLANNED")
    // Its table has no batch of it: nothing of the batch was written.
    delta.lastVersion(silver(source), app(source)) shouldBe None

    // The run after it makes the rows of Bronze again, under the number of the batch.
    val (done, kept) = keptOnDisk(ingested(toSilver(source)))
    kept shouldBe 1
    done.batch shouldBe BatchId(app(source), BatchSeq.of(1).value)
    statuses(source) shouldBe Seq(1L -> "COMMITTED")
    silverRows(source).map(_._1) shouldBe Seq("1", "2", "3")
  }

}
