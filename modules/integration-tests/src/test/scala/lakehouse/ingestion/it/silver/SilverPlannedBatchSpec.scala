package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{ConnectorKind, Profile, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.quarantine.QuarantineReader
import lakehouse.ingestion.engine.silver.SilverPlan
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A batch of Silver that a run left planned is finished under the configuration that it was
 * planned under, and under no other that makes other rows of Bronze (ADR-0028 §13), on real
 * tables and a real control plane.
 *
 * The cases are of the first batch of a source, which is the one that nothing else holds: a
 * source that has committed a batch in Silver is held to the configuration that its state was
 * last advanced with, before a batch is looked for, and one that has committed none has no
 * state. Such a batch was finished under whatever configuration the next run came with: with
 * the records that it set apart made under one and its rows under another, or with its rows of
 * the one and the state that their commit advances of the other.
 *
 * A run with such a change is refused with nothing read, and says each field, with its two
 * values, and the ways on. An operator who wants the batch made again under the configuration
 * of now gives it up, and the next batch reads again the rows of Bronze that it would have
 * read: none is lost, and the records that the one given up set apart are left out of what its
 * quarantine counts. A batch whose rows are in Silver already is committed, and the
 * configuration of its plan is its one way on.
 */
final class SilverPlannedBatchSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with SilverRunsSuite {

  private val Typed = "amount: { silver: { type: int } }"

  // What holds a batch to the configuration of its plan is of neither way of keeping its rows:
  // one that stages them would be finished with rows of the other configuration, and one that
  // keeps them on the disks of its run would make them again under this one.
  private var from = Profile.Silver.Default
  override protected def stagesFrom: Profile.Silver = from

  /** A case, for a batch that keeps its rows each way. */
  private def onEachWay(name: String)(body: => Any): Unit =
    Seq(
      "kept on the disks of its run" -> Profile.Silver.Default,
      "staged" -> Profile.Silver(stagingFromRows = 0L)
    ).foreach { case (how, silver) =>
      test(s"$name, $how") {
        from = silver
        body
      }
    }

  /** What the run is refused for: the type of a column of Silver, which makes other rows. */
  private val TheChange =
    "columns.amount.silver.type of the source was int and is the type of Bronze"

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private lazy val reader = new QuarantineReader(database, spark, lakeRoot)

  private val asked =
    OperatorRequest.of("ops.oncall", "amount is no number in every row of its source").value

  private def abandon(of: Source, seq: Long): OperatorActions.Outcome =
    actions.abandon(of, versionOf(of), BatchSeq.of(seq).value, asked, layer = Layer.Silver)

  /** The batches of the records that the quarantine of Silver of a source has, as its table. */
  private def setApart(of: Source): Seq[Long] =
    spark.read
      .format("delta")
      .load(silverQuarantine(of).uri)
      .select(Quarantine.BatchSeq)
      .collect()
      .toSeq
      .map(_.getAs[Number](0).longValue)
      .sorted

  /** What its quarantine counts, and what it leaves out for a batch that was given up. */
  private def counted(of: Source): (Long, Long) =
    (
      reader.records(of.id, Layer.Silver).value.count(),
      reader.counts(of.id, layer = Layer.Silver).value.leftOut.records
    )

  /** The first batch of a source, stopped for the row that its typed column sets apart. */
  private def stoppedForItsRows(id: String): Source = {
    val typed = orders(id = id, columns = Typed, rejected = "0.1")
    toBronze(typed, "a.csv", "id,amount\n1,10\n2,20\n3,many\n")
    failed(toSilver(typed)).failure shouldBe FailureClass.Data
    statuses(typed) shouldBe Seq(1L -> "PLANNED")
    setApart(typed) shouldBe Seq(1L)
    // The batch keeps its rows the way of the case.
    SilverPlan.keepsOf(batch(typed, 1).plan) shouldBe
      Right(SilverPlan.Keeps.of(Some(3L), from.stagingFromRows))
    typed
  }

  /** Refused for the change, with the batch, its quarantine and the source as they were. */
  private def refusedFor(planned: Source, now: Source): String = {
    val refused = failed(toSilver(now))
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(
      s"the configuration of ${now.id} changed since the run ${batch(planned, 1).plannedBy} " +
        s"planned the batch ${app(planned)}#1, in a way that the batch cannot follow: $TheChange."
    )
    refused.message should include("Nothing was read or written, and the batch is as it was")
    // The configuration to give back, by the hash that the control plane has it under.
    refused.message should include(
      "give the source the configuration that the batch was planned under, which is in " +
        s"control.config_snapshot under the hash ${versionOf(planned).hash}, and run it again"
    )
    runOf(refused.run).status shouldBe RunStatus.Failed
    holderOfSilver(now) shouldBe None
    statuses(now) shouldBe Seq(1L -> "PLANNED")
    cursorOf(now) shouldBe None
    refused.message
  }

  onEachWay(
    "the first batch of a source is not finished under a configuration that makes other rows"
  ) {
    val id = newSourceId().value
    val typed = stoppedForItsRows(id)

    // The column is no longer typed: under this configuration no row of the batch is set
    // apart, and the one that the batch set apart is in its quarantine.
    val untyped = orders(id = id, rejected = "0.1")
    val message = refusedFor(typed, untyped)

    // The two ways on, and the commands of the second, with all but where the files are.
    message should include("There are two ways on. To finish the batch as it was planned, give")
    message should include(
      "give the batch up and run the source again, each with the --profile and the --sources " +
        s"of this command: abandon-batch --source $id --batch 1 --reason <text> --layer " +
        s"silver, and then run --source $id --layer silver."
    )
    isThere(silver(untyped)) shouldBe false
    setApart(untyped) shouldBe Seq(1L)
    counted(untyped) shouldBe ((1L, 0L))

    // The second: given up, and made again by the next run under the configuration of now.
    abandon(untyped, 1) shouldBe a[OperatorActions.Outcome.Done]
    val again = ingested(toSilver(untyped))

    again.batch shouldBe BatchId(app(untyped), BatchSeq.of(2).value)
    statuses(untyped) shouldBe Seq(1L -> "ABANDONED", 2L -> "COMMITTED")
    // The rows of Bronze that the batch given up would have read, every one: nothing is lost.
    silverRows(untyped).map(row => (row._1, row._2, row._4)) shouldBe
      Seq(("1", "10", 2L), ("2", "20", 2L), ("3", "many", 2L))
    // The record that the batch given up set apart is where it was, and counts for nothing.
    setApart(untyped) shouldBe Seq(1L)
    counted(untyped) shouldBe ((0L, 1L))
  }

  onEachWay("the configuration of its plan, and one that makes the same rows, finish the batch") {
    val id = newSourceId().value
    val typed = stoppedForItsRows(id)
    refusedFor(typed, orders(id = id, rejected = "0.1"))

    // The first way on: the configuration of before, under which the batch is as it was.
    failed(toSilver(typed)).failure shouldBe FailureClass.Data
    statuses(typed) shouldBe Seq(1L -> "PLANNED")

    // How many rows a batch may set apart makes no row: a change of it is followed.
    val lenient = orders(id = id, columns = Typed, rejected = "0.9")
    val done = ingested(toSilver(lenient))

    done.batch shouldBe BatchId(app(lenient), BatchSeq.of(1).value)
    done.counts.rowsRejected shouldBe Some(1L)
    statuses(lenient) shouldBe Seq(1L -> "COMMITTED")
    silverRows(lenient, value = "id").map(_._1) shouldBe Seq("1", "2")
    counted(lenient) shouldBe ((1L, 0L))
  }

  onEachWay(
    "a first batch whose rows are in Silver is committed under the configuration of its plan"
  ) {
    val id = newSourceId().value
    val typed = orders(id = id, columns = Typed)
    toBronze(typed, "a.csv", "id,amount\n1,10\n2,20\n")
    dies(typed, FaultPoint.AfterSilverCommit)
    val written = versionAt(silver(typed))

    // Its rows are numbers. Committed by this run, the state of the source would be of a
    // configuration that has them as text, and no later run would be told of the change.
    val untyped = orders(id = id)
    val message = refusedFor(typed, untyped)

    message should include(
      s"Its rows are in ${silver(typed).uri} already, and a batch whose rows are written is " +
        "committed, never given up: the one way on is to give the source the configuration"
    )
    message should include("which commits the batch with nothing read")
    // No command that gives the batch up, which an operator is refused too; and the way of a
    // change that what was ingested cannot follow, for after the batch is committed.
    message should not include "--batch 1"
    message should include("reset-state --layer silver")
    abandon(untyped, 1) match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Permanent, why) =>
        why should include("its rows are written")
      case other => fail(s"the batch was not refused to be given up: $other")
    }
    statuses(untyped) shouldBe Seq(1L -> "PLANNED")
    versionAt(silver(typed)) shouldBe written

    toSilver(typed) shouldBe a[Outcome.RolledForward]

    statuses(typed) shouldBe Seq(1L -> "COMMITTED")
    silverRows(typed, value = "id").map(_._1) shouldBe Seq("1", "2")
    versionAt(silver(typed)) shouldBe written
    // From its commit on, the source is held to what it has ingested, as any other.
    val later = failed(toSilver(untyped))
    later.failure shouldBe FailureClass.Permanent
    later.message should include("changed in a way that what was ingested of it cannot follow")
    later.message should include(TheChange)
    // The last run of the case is of the configuration that the table was written under.
    toSilver(typed) shouldBe a[Outcome.NothingNew]
  }
}
