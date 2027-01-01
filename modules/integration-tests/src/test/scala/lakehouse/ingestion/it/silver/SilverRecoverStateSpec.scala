package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{ConnectorKind, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.operator.OperatorActions.{Recovered, WatermarkReset}
import lakehouse.ingestion.engine.operator.{OperatorActions, StateRecovery}
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, RecoverPoint}
import lakehouse.ingestion.it.support.Died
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

  private def actions: OperatorActions = actionsWith(FaultHooks.Off)

  private def actionsWith(hooks: FaultHooks) =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn, hooks)

  private val asked = OperatorRequest.of("ops.oncall", "the control plane was lost").toOption.get

  private def planeLost(): Unit = controlPlaneLost(): Unit

  private def of(source: Source, layer: Layer): StateRecovery.Of =
    StateRecovery.Of(
      source,
      layer,
      reads = Option.when(layer == Layer.Bronze)(connectors.bind(source))
    )

  private def recover(
      source: Source,
      layer: Layer,
      given: Option[WatermarkReset] = None,
      by: OperatorActions = actions
  ): Recovered = by.recover(of(source, layer), versionOf(source), asked, given)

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
    assertSilverLedger(source)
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
    assertSilverLedger(source)
  }

  test(
    "a recovery of Silver that dies before it says anything changed nothing, and one that " +
      "dies after it told the table is finished by asking again, with nothing said twice"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    toSilver(source) shouldBe a[Outcome.Ingested]
    val cursor = cursorOf(source).value
    planeLost()
    aligned(source)
    done(recover(source, Layer.Bronze))
    def dying(where: RecoverPoint): FaultHooks = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def recovering(point: RecoverPoint, run: RunStart): Unit =
        if (point == where) throw new Died
    }
    def expired(): Unit = asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(source.id, Layer.Silver).value
      ) shouldBe 1: Unit
    }
    def recoveries: Seq[Seq[String]] = asSuperuser { c =>
      query(
        c,
        "SELECT taken_from, table_transaction::text FROM control.state_recovery " +
          "WHERE txn_app_id = ? ORDER BY recovery_id",
        app(source).value
      )
    }
    def version: Long = versionAt(silver(source))

    val before = version
    intercept[Died](
      recover(source, Layer.Silver, by = actionsWith(dying(RecoverPoint.BeforeItsState)))
    )
    expired()
    version shouldBe before
    recoveries shouldBe empty

    intercept[Died](
      recover(source, Layer.Silver, by = actionsWith(dying(RecoverPoint.AfterItsState)))
    )
    val dead = holderOfSilver(source).value
    expired()
    // The table says the cursor, and the control plane does not have it: Silver is refused.
    version shouldBe before + 1
    cursorOf(source) shouldBe None
    failed(toSilver(source)).message should include("recover-state")

    val recovered = done(recover(source, Layer.Silver))

    version shouldBe before + 1
    recovered.run should not be dead
    recoveries shouldBe Seq(Seq("saved state", "1"))
    cursorOf(source).value shouldBe cursor
    toBronze(source, "b.csv", "id,amount\n2,21\n", anHourAgo.plusSeconds(60))
    toSilver(source) match {
      case _: Outcome.Ingested => planOf(source, 2) shouldBe a[SilverPlan.Range]
      case other => fail(s"Silver did not go on: $other")
    }
    silverRows(source).map(row => (row._1, row._2)) shouldBe Seq(("1", "10"), ("2", "21"))
    leftWithAnothers(source)
    assertSilverLedger(source)
  }
}
