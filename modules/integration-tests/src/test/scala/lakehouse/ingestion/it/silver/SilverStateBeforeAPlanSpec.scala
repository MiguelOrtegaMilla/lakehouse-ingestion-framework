package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.Paths

import scala.util.Using

import lakehouse.ingestion.core.config.{ConnectorKind, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, ResetPoint}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.ControlSchema
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.delta.{CommitMetadata, KernelSequenceStates, SequenceState}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.it.support.ControlPlaneSchema.update
import lakehouse.ingestion.it.support.{
  CoordinationSchema,
  CoordinationStores,
  Died,
  LocalSparkSuite
}
import lakehouse.ingestion.logstore.coordination.{MaintenanceRequest, PostgresRegistryMaintenance}
import lakehouse.ingestion.logstore.{CommitContext, TableMaintenance}
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a run into Silver asks of the table of Silver of its source before it plans a batch or
 * finishes one (ADR-0037 §7): what a run into Bronze asks of its own (`StateBeforeAPlanSpec`),
 * by the same code, with the commands of Silver in what it says. The table of Silver of a source
 * can be made again from its Bronze, and a reset of its state in Silver is the way to it.
 */
final class SilverStateBeforeAPlanSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  // What a test leaves in a table by hand is of no run of the source.
  override protected def asksTheLedgerItself: Boolean = true

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private lazy val states = new KernelSequenceStates(spark, delta)

  private val asked = OperatorRequest.of("ops.oncall", "the table is as it is").value

  private val later = anHourAgo.plusSeconds(60)
  private val laterStill = anHourAgo.plusSeconds(120)

  private def refused(outcome: Outcome): String = {
    val failed = this.failed(outcome)
    failed.failure shouldBe FailureClass.Permanent
    failed.message
  }

  private def done(outcome: OperatorActions.Outcome): OperatorActions.Outcome.Done =
    outcome match {
      case done: OperatorActions.Outcome.Done => done
      case other => fail(s"the action was not done: $other")
    }

  private def says(
      of: Source,
      batch: Long,
      state: CommitMetadata.State,
      run: RunId,
      from: SequenceState.From
  ): SequenceState = {
    val said = SequenceState(
      Some(BatchSeq.of(batch).value),
      state,
      run,
      from,
      Option.when(from.saved)(SequenceState.Saver(state.controlPlane, run))
    )
    states.say(silver(of), app(of), said, None, CommitContext.forRun(run.uuid)) shouldBe
      a[Answer.Said]
    said
  }

  private def lost(table: TableLocation): Unit = {
    val path = new HadoopPath(table.uri)
    LocalSparkSuite.deleteRecursively(Paths.get(URI.create(table.uri)))
    Using.resource(
      new PostgresRegistryMaintenance(
        CoordinationStores.settings(
          pg.jdbcUrl(CoordinationSchema.Database),
          pg,
          role = CoordinationSchema.MaintenanceRole
        )
      )
    ) { registry =>
      new TableMaintenance(registry).reset(
        path,
        path.getFileSystem(spark.sparkContext.hadoopConfiguration),
        MaintenanceRequest("an operator", "the table was lost")
      )
    }
    DeltaLog.clearCache()
  }

  private def idsOf(of: Source): Seq[String] = silverRows(of).map(_._1).sorted

  private def unmoved[A](of: Source)(refusal: => A): A = {
    val before = (statuses(of), versionAt(silver(of)), cursorOf(of))
    val result = refusal
    (statuses(of), versionAt(silver(of)), cursorOf(of)) shouldBe before
    holderOfSilver(of) shouldBe None
    result
  }

  test(
    "a run into Silver plans where its table has its last batch, with nothing saved, with " +
      "its state saved, and after a batch that changed no row"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    val first = ingested(toSilver(source))
    states.read(silver(source), app(source)) shouldBe Read.InItsCommit(1L, None)

    toBronze(source, "b.csv", "id,amount\n2,20\n", later)
    val second = ingested(toSilver(source))
    second.batch.seq.value shouldBe 2L
    first.run should not be second.run

    // Its state saved, as the control plane has it: the cursor that its last batch left.
    val saved =
      says(source, 2, saidAfterSilver(source, 2), second.run, SequenceState.From.Commit)
    states.read(silver(source), app(source)) shouldBe Read.Saved(saved)
    // A batch of Bronze that changes no row of Silver: its batch of Silver is a commit of its
    // table all the same, which the batch after it finds there.
    toBronze(source, "c.csv", "id,amount\n2,20\n", laterStill)
    ingested(toSilver(source)).batch.seq.value shouldBe 3L
    states.read(silver(source), app(source)) shouldBe Read.InItsCommit(3L, Some(saved))
    toBronze(source, "d.csv", "id,amount\n3,30\n", laterStill.plusSeconds(60))
    ingested(toSilver(source)).batch.seq.value shouldBe 4L
    idsOf(source) shouldBe Seq("1", "2", "3")
    assertSilverLedger(source)
  }

  test(
    "a table of Silver that was lost is refused until the state of its source in Silver is " +
      "reset, and is then made again from all that Bronze has"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    lost(silver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", later)

    val before = (statuses(source), cursorOf(source))
    val message = refused(toSilver(source))

    message should include(
      s"the table at ${silver(source).uri} is not there, and the control plane of this run " +
        "has #1 as the last batch of the sequence that was written there"
    )
    message should include(
      s"resets the state of the source (reset-state --source ${source.id} --layer silver " +
        "--reason <text>)"
    )
    message should include("Nothing was planned, read or written")
    message should include(
      "The run into Silver after it makes the rows of the source again from all that Bronze has"
    )
    message should not include "read from its start into a table of its own"
    (statuses(source), cursorOf(source)) shouldBe before
    holderOfSilver(source) shouldBe None

    done(actions.resetSilver(source, versionOf(source), asked))
    val rebuilt = ingested(toSilver(source))
    rebuilt.batch.seq.value shouldBe 2L
    idsOf(source) shouldBe Seq("1", "2")
    // The batch after it is held to what was written there again.
    toBronze(source, "c.csv", "id,amount\n3,30\n", laterStill)
    ingested(toSilver(source)).batch.seq.value shouldBe 3L
    idsOf(source) shouldBe Seq("1", "2", "3")
    // The ledger is not asked: the control plane records a first batch in a table that has no
    // commit of it, which is what the operator answered for.
  }

  test(
    "with a batch of Silver planned for a table that was lost, the batch is given up, the " +
      "state reset, and the table made again"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", later)
    dies(source, FaultPoint.AfterPlan)
    lost(silver(source))

    val message = refused(toSilver(source))

    val givenUp = message.indexOf(
      s"abandon-batch --source ${source.id} --batch 2 --reason <text> --layer silver"
    )
    val thenReset =
      message.indexOf(s"reset-state --source ${source.id} --layer silver --reason <text>")
    givenUp should be > 0
    thenReset should be > givenUp
    statuses(source) shouldBe Seq(1L -> "COMMITTED", 2L -> "PLANNED")

    done(
      actions.abandon(
        source,
        versionOf(source),
        BatchSeq.of(2).value,
        asked,
        layer = Layer.Silver
      )
    )
    done(actions.resetSilver(source, versionOf(source), asked))
    ingested(toSilver(source)).batch.seq.value shouldBe 3L
    idsOf(source) shouldBe Seq("1", "2")
  }

  test(
    "a reset of the state in Silver says it in the table of Silver first: one that dies " +
      "between the table and the control plane stops every run into Silver until it is asked " +
      "again, and the table is then made again from Bronze"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", later)
    val left = versionAt(silver(source))
    val cursor = cursorOf(source)
    cursor should not be empty
    val dying = new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def resetting(point: ResetPoint, run: RunStart): Unit =
        if (point == ResetPoint.AfterItsState) throw new Died
    }

    intercept[Died](
      new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn, dying)
        .resetSilver(source, versionOf(source), asked)
    )
    val dead = holderOfSilver(source).value
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(source.id, Layer.Silver).value
      ) shouldBe 1: Unit
    }

    // The table says a state with no cursor, under its last batch, and the control plane has
    // the cursor still.
    versionAt(silver(source)) shouldBe left + 1
    val said = SequenceState(
      Some(BatchSeq.First),
      CommitMetadata.State(database.run(ControlSchema.identity), None),
      dead,
      SequenceState.From.ResetState
    )
    states.read(silver(source), app(source)) shouldBe Read.Saved(said)
    cursorOf(source) shouldBe cursor

    val message = unmoved(source)(refused(toSilver(source)))

    message should include(
      s"the table at ${silver(source).uri} has a state of ${app(source)} saved under the " +
        "batch #1, and it is another state than the control plane has for the sequence"
    )
    message should include(
      s"The action is asked again as it was (reset-state --source ${source.id} --layer silver " +
        "--reason <text>"
    )

    // Asked again, it says nothing new to the table, and ends in the control plane.
    done(actions.resetSilver(source, versionOf(source), asked))
    versionAt(silver(source)) shouldBe left + 1
    states.read(silver(source), app(source)) shouldBe Read.Saved(said)
    cursorOf(source) shouldBe None
    ingested(toSilver(source)).batch.seq.value shouldBe 2L
    idsOf(source) shouldBe Seq("1", "2")
    states.read(silver(source), app(source)) shouldBe Read.InItsCommit(2L, Some(said))
    assertSilverLedger(source)
  }

  test(
    "a state saved under the last batch of Silver that is not the one of the control plane " +
      "is an action that did not end, and one of another control plane a table taken over"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    val first = ingested(toSilver(source))
    // As a reset of the state in Silver, which forgets its cursor, that died after its table.
    val plane = database.run(ControlSchema.identity)
    says(source, 1, CommitMetadata.State(plane, None), first.run, SequenceState.From.ResetState)
    toBronze(source, "b.csv", "id,amount\n2,20\n", later)

    val message = unmoved(source)(refused(toSilver(source)))

    message should include(
      s"the table at ${silver(source).uri} has a state of ${app(source)} saved under the " +
        "batch #1, and it is another state than the control plane has for the sequence"
    )
    message should include(
      s"reset-state --source ${source.id} --layer silver --reason <text>, with the --profile"
    )
    message should include(s"recover-state --source ${source.id} --layer silver --reason <text>")

    val returns = orders()
    toBronze(returns, "a.csv", "id,amount\n1,10\n")
    val its = ingested(toSilver(returns))
    val another = java.util.UUID.randomUUID()
    says(
      returns,
      1,
      saidAfterSilver(returns, 1).copy(controlPlane = another),
      its.run,
      SequenceState.From.RecoverState
    )
    toBronze(returns, "b.csv", "id,amount\n2,20\n", later)
    unmoved(returns)(refused(toSilver(returns))) should include(
      s"it is of the control plane $another, and this one is $plane"
    )
  }

  test(
    "a table of Silver that has a batch after the one that is planned is ahead of the control " +
      "plane, and the batch is not rolled forward"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", later)
    dies(source, FaultPoint.AfterPlan)
    // Another control plane wrote the batch that this one planned, and one more.
    Seq(2L, 3L).foreach { seq =>
      spark.read
        .format("delta")
        .load(silver(source).uri)
        .limit(0)
        .write
        .format("delta")
        .mode("append")
        .option("txnAppId", app(source).value)
        .option("txnVersion", seq)
        .save(silver(source).uri)
    }

    val message = unmoved(source)(refused(toSilver(source)))

    message should include(
      s"the table at ${silver(source).uri} has the batches of ${app(source)} up to #3, and " +
        "the control plane of this run knows them up to #2"
    )
    message should include(s"recover-state --source ${source.id} --layer silver --reason <text>")
    batch(source, 2).status shouldBe BatchStatus.Planned
  }
}
