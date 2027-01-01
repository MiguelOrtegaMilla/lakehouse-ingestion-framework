package lakehouse.ingestion.it.silver

import java.util.UUID

import lakehouse.ingestion.cli.Main
import lakehouse.ingestion.core.config.{ConnectorKind, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.ControlSchema
import lakehouse.ingestion.engine.operator.OperatorActions.{Recovered, WatermarkReset}
import lakehouse.ingestion.engine.operator.{OperatorActions, StateRecovery}
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.it.support.ControlPlaneSchema
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * `recover-state` for the sequence of a source into Silver (ADR-0037 §9): its state is how far
 * it has read its table of Bronze, which the commit of its last batch says, and it is recovered
 * after that of Bronze. Bronze has every row of the source, so a state of Silver that nothing
 * says is no loss of rows: the way on is a rebuild that is asked for on purpose.
 *
 * The control plane is lost for real, as in `RecoverStateSpec`.
 */
final class SilverRecoverStateSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private def actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the control plane was lost").toOption.get

  private def plane: UUID = database.run(ControlSchema.identity)

  private def planeLost(): Unit = {
    val before = plane
    asSuperuser { c =>
      Seq(
        "DROP SCHEMA control CASCADE",
        "DROP SCHEMA observability CASCADE",
        "CREATE SCHEMA control AUTHORIZATION ingest_migrator",
        "CREATE SCHEMA observability AUTHORIZATION ingest_migrator"
      ).foreach(update(c, _))
    }
    val ran = ControlPlaneSchema.migrate(pg)
    withClue(ran.err)(ran.exit shouldBe Main.Exit.Ok)
    (plane should not be before): Unit
  }

  private def of(source: Source, layer: Layer): StateRecovery.Of =
    StateRecovery.Of(
      source,
      layer,
      reads = Option.when(layer == Layer.Bronze)(connectors.bind(source))
    )

  private def recover(
      source: Source,
      layer: Layer,
      given: Option[WatermarkReset] = None
  ): Recovered = actions.recover(of(source, layer), versionOf(source), asked, given)

  private def done(recovered: Recovered): OperatorActions.Outcome.Done = recovered match {
    case Recovered.By(_, done: OperatorActions.Outcome.Done) => done
    case other => fail(s"nothing was recovered: $other")
  }

  private def refusedBy(recovered: Recovered): String = recovered match {
    case Recovered.By(_, OperatorActions.Outcome.Failed(_, FailureClass.Permanent, message)) =>
      message
    case other => fail(s"the recovery was not refused: $other")
  }

  /** Both layers of a source, with the epochs of the runs of the control plane of before. */
  private def aligned(of: Source): Unit =
    Layer.All.foreach(layer => epochsAligned(LeaseKey.of(of.id, layer)))

  test(
    "the state of a source in Silver is the cursor that the commit of its last batch says, " +
      "and the run after the recovery merges what Bronze has since, with no rebuild"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    toSilver(source) shouldBe a[Outcome.Ingested]
    val cursor = cursorOf(source).value
    planeLost()
    aligned(source)

    // Silver is refused as Bronze is, and told of the recovery.
    failed(toSilver(source)).message should include("recover-state")

    done(recover(source, Layer.Bronze))
    val recovered = done(recover(source, Layer.Silver))
    recovered.message should include(s"the state of ${app(source)} was recovered by the run")
    cursorOf(source).value shouldBe cursor

    // Bronze goes on, and Silver reads the versions after its cursor alone.
    val second = toBronze(source, "b.csv", "id,amount\n2,21\n3,30\n", anHourAgo.plusSeconds(60))
    toSilver(source) match {
      case merged: Outcome.Ingested =>
        merged.batch.seq.value shouldBe 2
        planOf(source, 2) shouldBe a[SilverPlan.Range]
      case other => fail(s"Silver did not go on: $other")
    }
    silverRows(source).map(row => (row._1, row._2, row._3)) shouldBe Seq(
      ("1", "10", cursor.bronzeVersion),
      ("2", "21", second),
      ("3", "30", second)
    )
    // Its tables have the batches of a control plane that is gone.
    leftWithAnothers(source)
  }

  test(
    "a state of Silver that nothing says is lost, and the way on is a rebuild that is asked " +
      "for: the next run makes the rows of the source again from all that Bronze has"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    toSilver(source) shouldBe a[Outcome.Ingested]
    toBronze(source, "b.csv", "id,amount\n2,21\n", anHourAgo.plusSeconds(60))
    toSilver(source) shouldBe a[Outcome.Ingested]
    // A commit of no batch after the last, and the log forgets the ones before it.
    spark.sql(s"ALTER TABLE delta.`${silver(source).uri}` SET TBLPROPERTIES ('note' = 'x')")
    logCleanedUp(silver(source))
    planeLost()
    aligned(source)
    done(recover(source, Layer.Bronze))

    val message = refusedBy(recover(source, Layer.Silver))
    message should include(s"The state of ${app(source)} is lost")
    message should include("Bronze has every row of the source")
    message should include("--rebuild")
    message should include("Nothing was changed")
    cursorOf(source) shouldBe None
    // A watermark is no state of Silver.
    refusedBy(recover(source, Layer.Silver, Some(WatermarkReset.Keep))) should include(
      "--rebuild is the one state that is given for it"
    )

    done(recover(source, Layer.Silver, Some(WatermarkReset.Forget)))

    cursorOf(source) shouldBe None
    toSilver(source) match {
      case rebuilt: Outcome.Ingested =>
        rebuilt.batch.seq.value shouldBe 3
        planOf(source, 3) shouldBe a[SilverPlan.Rebuild]
      case other => fail(s"Silver was not made again: $other")
    }
    silverRows(source).map(row => (row._1, row._2)) shouldBe Seq(("1", "10"), ("2", "21"))
    leftWithAnothers(source)
  }
}
