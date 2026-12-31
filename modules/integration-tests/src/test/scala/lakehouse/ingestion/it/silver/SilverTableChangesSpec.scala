package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{ConnectorKind, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.delta.{CommitMetadata, TableShape}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The commits that change the table of a batch of Silver for it, and not its rows, as the batch
 * records them when it is committed (`ingestion_batch.table_changes`, discovery §17, P11.4): the
 * partitioning that the configuration changes, given to the table by the rebuild after a reset,
 * by the run that writes it and by the one after a run that died after that commit. By the
 * service, on real tables through the coordinated LogStore, with a real control plane.
 */
final class SilverTableChangesSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the source changed in Silver").value

  /**
   * A source whose table of Silver has a batch, given another partitioning, and reset: the
   * reset says the state that it sets in the table, in a commit of its own (ADR-0037 §9), and
   * the versions of what comes after are counted from that one.
   */
  private def repartitionedAfterAReset(): Source = {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))
    val byKey = orders(id = source.id.value, partitionBy = "[id]")
    actions.resetSilver(byKey, versionOf(byKey), asked) shouldBe a[OperatorActions.Outcome.Done]
    byKey
  }

  /** What the commit of a version of the table of Silver of a source says of itself. */
  private def saidAt(of: Source, version: Long): Option[String] =
    DeltaLog
      .forTable(spark, silver(of).uri)
      .getChanges(version)
      .next()
      ._2
      .collectFirst { case info: CommitInfo => info.userMetadata }
      .flatten

  private def repartitioned(of: Source, version: Long) =
    BatchTableChange(of.targets.silver.value.table, version, TableChange.Partitioning)

  /**
   * The table told the columns that it keeps statistics of (ADR-0035): before it is partitioned
   * by its key, that it keeps them of the key no longer, which Delta asks; and after it, that
   * it keeps them of what it was partitioned by.
   */
  private def told(of: Source, version: Long) =
    BatchTableChange(of.targets.silver.value.table, version, TableChange.Statistics)

  test("the rebuild that partitions its table again records the commit that did, before its rows") {
    val byKey = repartitionedAfterAReset()
    val reset = versionAt(silver(byKey))
    val rebuilt = ingested(toSilver(byKey))

    // The second commit after the reset wrote every row again under the partitioning of now,
    // between the two commits that told the table its statistics; the fourth is the rebuild.
    versionAt(silver(byKey)) shouldBe reset + 4
    rebuilt.batch.seq.value shouldBe 2L
    batch(byKey, 1).tableChanges shouldBe None
    batch(byKey, 2).tableChanges shouldBe
      Some(Vector(told(byKey, reset + 1), repartitioned(byKey, reset + 2), told(byKey, reset + 3)))
    (reset + 1 to reset + 3)
      .map(saidAt(byKey, _).flatMap(CommitMetadata.runOf))
      .distinct shouldBe Seq(Some(rebuilt.run))
  }

  test(
    "a run into Silver that died after it partitioned its table leaves it to the next to record"
  ) {
    val byKey = repartitionedAfterAReset()
    val reset = versionAt(silver(byKey))

    // The rows of the rebuild shaped twice before the table was partitioned again, the second
    // time once it said no longer that it keeps statistics of its key, and once after: the run
    // dies there.
    var shapes = 0
    val dying = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def afterShape(batch: PlannedBatch): Unit = {
        shapes += 1
        if (shapes == 3) throw new Died
      }
    }
    intercept[Died](toSilver(byKey, hooks = dying))
    versionAt(silver(byKey)) shouldBe reset + 2
    val planner = batch(byKey, 2).plannedBy
    saidAt(byKey, reset + 2).flatMap(CommitMetadata.runOf) shouldBe Some(planner)
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(byKey.id, Layer.Silver).value
      ) shouldBe 1: Unit
    }

    // The next run finds the table partitioned as the configuration says, writes the rebuild,
    // and records the commits of the run that died, with its own.
    val rebuilt = ingested(toSilver(byKey))
    rebuilt.batch.seq.value shouldBe 2L
    rebuilt.run should not be planner
    versionAt(silver(byKey)) shouldBe reset + 4
    batch(byKey, 2).tableChanges shouldBe
      Some(Vector(told(byKey, reset + 1), repartitioned(byKey, reset + 2), told(byKey, reset + 3)))
    saidAt(byKey, reset + 3).flatMap(CommitMetadata.runOf) shouldBe Some(rebuilt.run)
  }

  test("a column that its source comes to say is of a person loses its statistics in Silver") {
    def statisticsOf(of: Source): Seq[String] =
      TableShape
        .statisticsIn(DeltaLog.forTable(spark, silver(of).uri).update().metadata.configuration)
        .value
        .map(TableShape.statisticsPath(_).mkString("."))
    val source = orders(columns = "amount: { statistics: true }, city: { statistics: true }")
    toBronze(source, "a.csv", "id,amount,city\n1,10,Lugo\n")
    ingested(toSilver(source))
    statisticsOf(source) should contain allOf ("id", "amount", "city")
    val told = versionAt(silver(source)) + 1

    // The key turns out to be a number of a person, and the amount a salary.
    val personal = orders(
      id = source.id.value,
      columns = "id: { pii: customer_number }, amount: { pii: salary }, city: { statistics: true }"
    )
    toBronze(personal, "b.csv", "id,amount,city\n2,20,Vigo\n", anHourAgo.plusSeconds(60))
    val next = ingested(toSilver(personal))

    // The table says so no longer, in a commit of its own before the rows, which the batch
    // records; and it goes on saying the column that is of no person.
    statisticsOf(personal) should contain noneOf ("id", "amount")
    statisticsOf(personal) should contain("city")
    batch(personal, next.batch.seq.value).tableChanges shouldBe
      Some(
        Vector(BatchTableChange(personal.targets.silver.value.table, told, TableChange.Statistics))
      )
    silverRows(personal).map(_._1) shouldBe Seq("1", "2")

    // The file of the row that the batch did not change keeps the least and greatest values
    // that it was written with. Silver made again (`reset-state --layer silver`, and a run)
    // writes every file of the source again, with what the table says by then.
    def kept: Seq[String] =
      DeltaLog.forTable(spark, silver(personal).uri).update().allFiles.collect().toSeq.map(_.stats)
    kept.exists(_.contains("\"amount\"")) shouldBe true
    actions.resetSilver(personal, versionOf(personal), asked) shouldBe
      a[OperatorActions.Outcome.Done]
    ingested(toSilver(personal))
    kept should not be empty
    kept.exists(stats => stats.contains("\"amount\"") || stats.contains("\"id\"")) shouldBe false
    kept.exists(_.contains("\"city\"")) shouldBe true
    silverRows(personal).map(_._1) shouldBe Seq("1", "2")
  }
}
