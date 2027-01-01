package lakehouse.ingestion.it.ingestion

import java.io.IOException
import java.net.URI
import java.nio.file.Paths
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import java.util.UUID

import scala.concurrent.duration._
import scala.util.Using

import io.circe.Json
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table}
import lakehouse.ingestion.core.config.{ConnectorKind, Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.core.watermark.BackfillRange
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.ControlSchema
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.delta.{
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceState,
  SequenceStates
}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.operator.OperatorActions.WatermarkReset
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, ResetPoint}
import lakehouse.ingestion.it.support.{
  ControlPlaneSchema,
  CoordinationSchema,
  CoordinationStores,
  Died,
  LocalSparkSuite
}
import lakehouse.ingestion.logstore.coordination.{MaintenanceRequest, PostgresRegistryMaintenance}
import lakehouse.ingestion.logstore.{
  CommitContext,
  CommitPublicationPendingException,
  PostgresLogStore,
  TableIdentity,
  TableMaintenance
}
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a run asks of the table of its sequence before it plans a batch or finishes one
 * (ADR-0037 §7): that the table is at the batch that the control plane left it at, and that a
 * state which the table has saved under that batch is the one that the control plane has. Each
 * row of the table of that section is a test here, with the command that its refusal names.
 *
 * And what sets the state of a sequence outside a batch, a reset of it by an operator, says it
 * in the table first and then in the control plane (§9): what it says, where it says nothing,
 * and what a death between the two leaves, which is what the check above finds.
 *
 * What another control plane, or an action that did not end, leaves in a table is made by
 * hand: a batch under the name of the sequence and a number, and a state said as an action
 * says one.
 */
final class StateBeforeAPlanSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with JdbcIngestionSuite {

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private lazy val states = new KernelSequenceStates(spark, delta)

  private val asked = OperatorRequest.of("ops.oncall", "the table is as it is").toOption.get

  private val later = anHourAgo.plusSeconds(60)
  private val laterStill = anHourAgo.plusSeconds(120)

  private def plane: UUID = database.run(ControlSchema.identity)

  private def sequenceOf(of: Source): TxnAppId = batchId(of, 1).app

  /** A run of the source that dies at `point`, and whose lease then runs out. */
  private def dies(of: Source, at: FaultPoint): RunId = {
    intercept[Died](launch(of, service(hookAt(at)(_ => throw new Died))))
    val dead = holderOf(of).value
    expire(of)
    dead
  }

  /** Refused for good, with its run recorded as failed and its lease given up. */
  private def refused(outcome: Outcome): String = outcome match {
    case Outcome.Failed(run, FailureClass.Permanent, message) =>
      runOf(run).status shouldBe RunStatus.Failed
      message
    case other => fail(s"the run was not refused: $other")
  }

  private def reset(of: Source): OperatorActions.Outcome =
    actions.reset(of, versionOf(of), WatermarkReset.Keep, asked)

  private def done(outcome: OperatorActions.Outcome): OperatorActions.Outcome.Done =
    outcome match {
      case done: OperatorActions.Outcome.Done => done
      case other => fail(s"the action was not done: $other")
    }

  /** The state that the control plane has of a source of files now. */
  private def stateNow(of: Source): CommitMetadata.State =
    CommitMetadata.State(plane, stateOf(of).flatMap(_.watermark))

  /** Another state than a source of files ever has. */
  private def anotherState: CommitMetadata.State =
    CommitMetadata.State(plane, Some(Json.obj("value" -> Json.fromString("2026-01-01T00:00:00Z"))))

  /** What the table of a source has saved of its sequence, to say another in place of. */
  private def savedIn(table: TableLocation, sequence: TxnAppId): Option[SequenceState] =
    states.read(table, sequence) match {
      case Read.Saved(said) => Some(said)
      case Read.InItsCommit(_, before) => before
      case Read.Unreadable(_, saved) => saved
      case _ => None
    }

  /** Says a state of the sequence of a source in its table, as an action or a save says one. */
  private def says(
      of: Source,
      batch: Option[Long],
      state: CommitMetadata.State,
      run: RunId,
      from: SequenceState.From
  ): SequenceState = {
    val said = SequenceState(
      batch.map(BatchSeq.of(_).value),
      state,
      run,
      from,
      Option.when(from.saved)(SequenceState.Saver(state.controlPlane, run))
    )
    val table = bronze(of)
    states.say(
      table,
      sequenceOf(of),
      said,
      savedIn(table, sequenceOf(of)),
      CommitContext.forRun(run.uuid)
    ) shouldBe a[Answer.Said]
    said
  }

  /** A table is deleted, and its registry reset, as an operator does with the maintenance role. */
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

  /** A batch under the name of the sequence of a source and a number, with a row, by hand. */
  private def writtenByHand(of: Source, seq: Long, keeps: Boolean = true): Unit = {
    val session = spark
    import session.implicits._
    val rows = Seq(s"by-hand-$seq").toDF("id").write.format("delta").mode("append")
    (if (keeps) rows.option(KernelSequenceStates.FeatureProperty, "supported") else rows)
      .option("txnAppId", sequenceOf(of).value)
      .option("txnVersion", seq)
      .save(bronze(of).uri)
  }

  /** The rows of the table of a source: those of a batch made by hand have its `id` alone. */
  private def idsOf(of: Source): Seq[String] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id")
      .collect()
      .map(_.getString(0))
      .sorted
      .toSeq

  /** What a run that is refused leaves: the batches, the table and the lease as they were. */
  private def unmoved[A](of: Source)(refusal: => A): A = {
    val before = (batchesOf(of), Option.when(tableIsThere(of))(tableVersion(of)), stateOf(of))
    val result = refusal
    (batchesOf(of), Option.when(tableIsThere(of))(tableVersion(of)), stateOf(of)) shouldBe before
    holderOf(of) shouldBe None
    result
  }

  // -----------------------------------------------------------------------------------------------
  // The table is where the control plane left it
  // -----------------------------------------------------------------------------------------------

  test(
    "a run plans where its table has the last batch that the control plane wrote there, with " +
      "nothing saved, with its state saved, and with one saved of a batch before"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = ingested(launch(orders))
    first.batch shouldBe batchId(orders, 1)

    // Nothing saved: the state is in the control plane, and no commit is read for it.
    states.read(bronze(orders), sequenceOf(orders)) shouldBe Read.InItsCommit(1L, None)
    drop(orders, "b.csv", "id\n2\n", later)
    val second = ingested(launch(orders))
    second.batch shouldBe batchId(orders, 2)

    // The state of the last batch saved, as the control plane has it, by a run that it has.
    val saved = says(orders, Some(2), stateNow(orders), second.run, SequenceState.From.Commit)
    states.read(bronze(orders), sequenceOf(orders)) shouldBe Read.Saved(saved)
    drop(orders, "c.csv", "id\n3\n", laterStill)
    ingested(launch(orders)).batch shouldBe batchId(orders, 3)

    // And what is saved is by now of a batch before, which says nothing of the sequence.
    states.read(bronze(orders), sequenceOf(orders)) shouldBe Read.InItsCommit(3L, Some(saved))
    drop(orders, "d.csv", "id\n4\n", laterStill.plusSeconds(60))
    ingested(launch(orders)).batch shouldBe batchId(orders, 4)
    idsOf(orders) shouldBe Seq("1", "2", "3", "4")
    ledgerViolations(orders) shouldBe empty
  }

  test("a source whose first batches had no row has no table, and is at its beginning") {
    val orders = fileSource()
    drop(orders, "empty.csv", "id\n")
    ingested(launch(orders)).outputs shouldBe empty
    tableIsThere(orders) shouldBe false
    drop(orders, "none.csv", "id\n", later)
    ingested(launch(orders)).outputs shouldBe empty
    tableIsThere(orders) shouldBe false

    // No batch of it ever had an output in its table: that there is none is as it should be.
    drop(orders, "a.csv", "id\n1\n", laterStill)
    val third = ingested(launch(orders))
    third.batch shouldBe batchId(orders, 3)
    states.read(bronze(orders), sequenceOf(orders)) shouldBe Read.InItsCommit(3L, None)
    // And from then on the table is held to that batch.
    lost(bronze(orders))
    drop(orders, "b.csv", "id\n2\n", laterStill.plusSeconds(60))
    unmoved(orders)(refused(launch(orders))) should include("is not there")
  }

  test(
    "a batch that is planned and not written is run again, and one that is written is rolled forward"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    val second = batchId(orders, 2)

    // Planned, and the table has the batch before: its plan is run again.
    dies(orders, FaultPoint.AfterPlan)
    batchOf(second).status shouldBe BatchStatus.Planned
    ingested(launch(orders)).batch shouldBe second

    // Written, and not committed in the control plane: the table is ahead by the batch that
    // is planned, and by nothing else.
    drop(orders, "c.csv", "id\n3\n", laterStill)
    val third = batchId(orders, 3)
    val dead = dies(orders, FaultPoint.AfterBronzeCommit)
    // Its state saved meanwhile, as its commit says it, which is what its plan gives.
    says(orders, Some(3), saidAfter(orders, third), dead, SequenceState.From.Commit)
    launch(orders) match {
      case forward: Outcome.RolledForward => forward.batch shouldBe third
      case other => fail(s"the batch was not rolled forward: $other")
    }
    idsOf(orders) shouldBe Seq("1", "2", "3")
    ledgerViolations(orders) shouldBe empty
  }

  // -----------------------------------------------------------------------------------------------
  // A state that is saved under the last batch, and is not the control plane's
  // -----------------------------------------------------------------------------------------------

  test(
    "a state saved under the last batch that is not the one of the control plane is an action " +
      "that did not end: nothing is planned, and the message names the action and recover-state"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = ingested(launch(orders))
    // As a reset of the state that died between its table and its control plane leaves it.
    says(orders, Some(1), anotherState, first.run, SequenceState.From.ResetState)
    drop(orders, "b.csv", "id\n2\n", later)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include(
      s"the table at ${bronze(orders).uri} has a state of ${sequenceOf(orders)} saved under " +
        "the batch #1, and it is another state than the control plane has for the sequence"
    )
    message should include(
      s"by the run ${first.run}, a regular run that is SUCCEEDED (reset-state)"
    )
    message should include("Nothing was planned, read or written")
    message should include(
      s"reset-state --source ${orders.id} --reason <text>, with --keep-watermark, --watermark " +
        "or --forget-watermark"
    )
    message should include(s"recover-state --source ${orders.id} --reason <text>")
    // The next run is told the same, and the file is taken by none.
    unmoved(orders)(refused(launch(orders))) shouldBe message
    takenOf(orders).map(_._1) shouldBe Seq("a.csv")
  }

  test("nor is a batch rolled forward whose saved state is not the one that its plan gives") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = batchId(orders, 1)
    val dead = dies(orders, FaultPoint.AfterBronzeCommit)
    says(orders, Some(1), anotherState, dead, SequenceState.From.Commit)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include("another state than the control plane has for that batch, by its plan")
    message should include("recover-state")
    message should not include "reset-state --source"
    batchOf(first).status shouldBe BatchStatus.Planned
  }

  test(
    "a state saved under the last batch by another control plane, or by a run that this one " +
      "does not have, is a table that was taken over: nothing is planned"
  ) {
    val another = UUID.randomUUID()
    val stranger = RunId.generate()

    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = ingested(launch(orders))
    says(
      orders,
      Some(1),
      stateNow(orders).copy(controlPlane = another),
      first.run,
      SequenceState.From.RecoverState
    )
    drop(orders, "b.csv", "id\n2\n", later)
    val ofAnother = unmoved(orders)(refused(launch(orders)))
    ofAnother should include(s"it is of the control plane $another, and this one is $plane")
    ofAnother should include(s"recover-state --source ${orders.id} --reason <text>")
    // Nor does a reset take the table back: it says its state in place of one of this
    // control plane, and of no other.
    val taken = tableVersion(orders)
    val notBack = notReset(orders)
    notBack should include(
      s"the table at ${bronze(orders).uri} has a state of ${sequenceOf(orders)} saved under " +
        s"the batch #1, and it is of the control plane $another, and this one is $plane: " +
        "another control plane took the table over"
    )
    notBack should include(s"recover-state --source ${orders.id} --reason <text>")
    notBack should endWith("Nothing was changed")
    tableVersion(orders) shouldBe taken

    // A copy of a control plane has its identity, and not the runs that came after the copy.
    val returns = fileSource()
    drop(returns, "a.csv", "id\n1\n")
    ingested(launch(returns))
    says(returns, Some(1), stateNow(returns), stranger, SequenceState.From.RecoverState)
    drop(returns, "b.csv", "id\n2\n", later)
    val ofACopy = unmoved(returns)(refused(launch(returns)))
    ofACopy should include(s"it is of the run $stranger, which this control plane does not have")
    ofACopy should include(s"recover-state --source ${returns.id} --reason <text>")
    // A reset that left the state of such a run where it is, since the state is the one that
    // it sets, would end well and leave every run refused, time after time.
    val copied = tableVersion(returns)
    val ofTheCopy = notReset(returns)
    ofTheCopy should include(
      s"it is of the run $stranger, which this control plane does not have: a copy of this " +
        "control plane, or the one that this is a copy of, took the table over"
    )
    ofTheCopy should endWith("Nothing was changed")
    tableVersion(returns) shouldBe copied
  }

  // -----------------------------------------------------------------------------------------------
  // A table that is ahead of the control plane
  // -----------------------------------------------------------------------------------------------

  test(
    "a table that has batches after the one that is planned is ahead of the control plane: " +
      "the batch is not rolled forward, and the message names recover-state"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    dies(orders, FaultPoint.AfterPlan)
    // Another control plane wrote the batch that this one planned, and one more.
    writtenByHand(orders, 2)
    writtenByHand(orders, 3)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include(
      s"the table at ${bronze(orders).uri} has the batches of ${sequenceOf(orders)} up to #3, " +
        "and the control plane of this run knows them up to #2"
    )
    message should include(s"recover-state --source ${orders.id} --reason <text>")
    batchOf(batchId(orders, 2)).status shouldBe BatchStatus.Planned
  }

  test("nor is anything planned for a table that has the number of a batch that was given up") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    dies(orders, FaultPoint.AfterPlan)
    done(actions.abandon(orders, versionOf(orders), BatchSeq.of(2).value, asked, None))
    // Within the numbers that the control plane has, and not written there by it.
    writtenByHand(orders, 2)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include(
      s"the table at ${bronze(orders).uri} has the batches of ${sequenceOf(orders)} up to #2, " +
        "and the control plane of this run has #1 as the last batch of the sequence that was " +
        "written there"
    )
    message should include("did not write there, or gave up")
    message should include(s"recover-state --source ${orders.id} --reason <text>")
    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"))

    // Nor is a reset of the state the way around it: it goes on from what this control plane
    // committed, and takes over nothing that another wrote.
    val givenUp = notReset(orders)
    givenUp should include(
      s"the table at ${bronze(orders).uri} has the batches of ${sequenceOf(orders)} up to #2, " +
        "and this control plane has that batch as ABANDONED"
    )
    givenUp should include(s"recover-state --source ${orders.id} --reason <text>")
    givenUp should endWith("Nothing was changed")
    // A number that this control plane never gave a batch.
    writtenByHand(orders, 7)
    notReset(orders) should include(
      "up to #7, and this control plane has no batch of that number"
    )
    unmoved(orders)(refused(launch(orders))) should include("recover-state")
  }

  // -----------------------------------------------------------------------------------------------
  // A table that is behind the control plane
  // -----------------------------------------------------------------------------------------------

  test(
    "a table that was lost is refused until an operator resets the state of its source, and " +
      "then the source goes on in a table made anew"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    lost(bronze(orders))
    drop(orders, "b.csv", "id\n2\n", later)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include(
      s"the table at ${bronze(orders).uri} is not there, and the control plane of this run " +
        "has #1 as the last batch of the sequence that was written there"
    )
    message should include("Nothing was planned, read or written")
    message should include(
      s"resets the state of the source (reset-state --source ${orders.id} --reason <text>, " +
        "with --keep-watermark, --watermark or --forget-watermark)"
    )
    message should not include "abandon-batch"
    message should not include "recover-state"
    tableIsThere(orders) shouldBe false
    unmoved(orders)(refused(launch(orders))) shouldBe message

    // The operator answers for the table as it is: the reset records that it has no batch.
    done(reset(orders))
    val second = ingested(launch(orders))
    second.batch shouldBe batchId(orders, 2)
    idsOf(orders) shouldBe Seq("2")
    // And from the batch after it the table is held to what was written there again.
    drop(orders, "c.csv", "id\n3\n", laterStill)
    ingested(launch(orders)).batch shouldBe batchId(orders, 3)
    idsOf(orders) shouldBe Seq("2", "3")
  }

  test("a reset that came before the table was lost answers for the table that was there") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    done(reset(orders))
    lost(bronze(orders))
    drop(orders, "b.csv", "id\n2\n", later)

    unmoved(orders)(refused(launch(orders))) should include("is not there")

    done(reset(orders))
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
  }

  test(
    "a table that is put back after a reset has more than the reset saw: the run says so, and " +
      "a reset again answers for the table as it is"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    lost(bronze(orders))
    done(reset(orders))
    // The table comes back, with the batch that this control plane committed to it.
    writtenByHand(orders, 1)
    drop(orders, "b.csv", "id\n2\n", later)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include(
      s"the table at ${bronze(orders).uri} has the batches of ${sequenceOf(orders)} up to #1, " +
        "and the control plane of this run has that it had no batch of the sequence when the " +
        "state of the source was last reset"
    )
    message should include("it was put back, or given other files, after it")
    message should include(s"reset-state --source ${orders.id} --reason <text>")
    message should not include "recover-state"

    done(reset(orders))
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    idsOf(orders) shouldBe Seq("2", "by-hand-1")
  }

  test("a table that was deleted with its registry as it was is the LogStore's to refuse first") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    LocalSparkSuite.deleteRecursively(Paths.get(URI.create(bronze(orders).uri)))
    DeltaLog.clearCache()
    drop(orders, "b.csv", "id\n2\n", later)

    // The registry has commits that the directory does not: the table is asked nothing until
    // an operator says that it is gone, and the message names the command for that.
    val message = unmoved(orders)(refused(launch(orders)))

    message should include("maintain-table reset")
    tableIsThere(orders) shouldBe false
  }

  test(
    "a table put in the place of the one that was written, with an earlier batch of the " +
      "sequence or with none, is refused the same, and says what it has"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    ingested(launch(orders))
    // As a copy of the table that was taken after its first batch, put back.
    lost(bronze(orders))
    writtenByHand(orders, 1)
    drop(orders, "c.csv", "id\n3\n", laterStill)

    val earlier = unmoved(orders)(refused(launch(orders)))
    earlier should include(
      s"has the batches of ${sequenceOf(orders)} up to #1, and the control plane of this run " +
        "has #2 as the last batch of the sequence that was written there"
    )
    earlier should include("What the control plane wrote there is gone")
    done(reset(orders))
    ingested(launch(orders)).batch shouldBe batchId(orders, 3)
    idsOf(orders) shouldBe Seq("3", "by-hand-1")

    // A table that another source made, which has no batch of this one.
    val returns = fileSource()
    val shared = fileSource(table = Some(returns.targets.bronze.table.value))
    drop(returns, "a.csv", "id\n1\n")
    ingested(launch(returns))
    lost(bronze(returns))
    drop(shared, "a.csv", "id\n7\n")
    ingested(launch(shared))
    drop(returns, "b.csv", "id\n2\n", later)
    unmoved(returns)(refused(launch(returns))) should include(
      s"the table at ${bronze(returns).uri} has no batch of ${sequenceOf(returns)}, and the " +
        "control plane of this run has #1 as the last batch"
    )
  }

  test(
    "with a batch planned for a table that was lost, the batch is given up first: the message " +
      "has both commands, in their order"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    dies(orders, FaultPoint.AfterPlan)
    lost(bronze(orders))

    val message = unmoved(orders)(refused(launch(orders)))

    message should include(s"and ${batchId(orders, 2)} as planned and not written")
    val givenUp = message.indexOf(s"abandon-batch --source ${orders.id} --batch 2 --reason <text>")
    val thenReset = message.indexOf(s"reset-state --source ${orders.id} --reason <text>")
    givenUp should be > 0
    thenReset should be > givenUp

    // The reset is refused while the batch is planned, as it always was.
    reset(orders) shouldBe a[OperatorActions.Outcome.Failed]
    done(actions.abandon(orders, versionOf(orders), BatchSeq.of(2).value, asked, None))
    done(reset(orders))
    val third = ingested(launch(orders))
    third.batch shouldBe batchId(orders, 3)
    idsOf(orders) shouldBe Seq("2")
  }

  // -----------------------------------------------------------------------------------------------
  // A table that says no state that can be read
  // -----------------------------------------------------------------------------------------------

  test("a state saved under a batch that the table does not have is no state of its sequence") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    val first = ingested(launch(orders))
    says(orders, Some(2), stateNow(orders), first.run, SequenceState.From.ResetState)
    drop(orders, "b.csv", "id\n2\n", later)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include(
      s"the table at ${bronze(orders).uri} has no state of ${sequenceOf(orders)} that can be " +
        "read: the state that the table has saved for the sequence is of the batch 2, and " +
        "the last batch of the sequence that the table has is 1"
    )
    message should include(s"reset-state --source ${orders.id} --reason <text>")

    // The reset says the state of the sequence as the table is, in place of what is there.
    val again = done(reset(orders))
    states.read(bronze(orders), sequenceOf(orders)) shouldBe Read.Saved(
      SequenceState(
        Some(BatchSeq.First),
        stateNow(orders),
        again.run,
        SequenceState.From.ResetState
      )
    )
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
  }

  test("nor is a document under the name of the sequence that this version does not read") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    val kernel = {
      val conf = spark.sessionState.newHadoopConf()
      conf.set("io.delta.kernel.logStore.file.impl", classOf[PostgresLogStore].getName)
      DefaultEngine.create(conf)
    }
    val transaction = Table
      .forPath(kernel, bronze(orders).uri)
      .createTransactionBuilder(kernel, "another version", Operation.MANUAL_UPDATE)
      .withDomainMetadataSupported()
      .build(kernel)
    transaction.addDomainMetadata(
      SequenceStates.nameOf(sequenceOf(orders)),
      """{"format":2,"batch":1}"""
    )
    transaction.commit(kernel, CloseableIterable.emptyIterable())
    DeltaLog.clearCache()
    drop(orders, "b.csv", "id\n2\n", later)

    val message = unmoved(orders)(refused(launch(orders)))

    message should include("what the table has saved for the sequence is no state")
    message should include("its format is 2, and 1 is read")
    message should include("the version that wrote it reads it")
    message should not include "reset-state"

    // Nor does a reset say a state over what it cannot read.
    val left = tableVersion(orders)
    notReset(orders) should include(
      "a reset says no state over what it cannot read: the version that wrote it reads it. " +
        "Nothing was changed"
    )
    tableVersion(orders) shouldBe left
  }

  // -----------------------------------------------------------------------------------------------
  // A reset of the state says it in the table, and then in the control plane (ADR-0037 §9)
  // -----------------------------------------------------------------------------------------------

  private def resets(hooks: FaultHooks): OperatorActions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn, hooks)

  private def atReset(point: ResetPoint)(action: => Unit): FaultHooks = new FaultHooks {
    override def at(reached: FaultPoint, batch: PlannedBatch): Unit = ()
    override def resetting(reached: ResetPoint, run: RunStart): Unit =
      if (reached == point) action
  }

  /** A reset of the state of a source that dies at `point`, and whose lease then runs out. */
  private def resetDies(of: Source, to: WatermarkReset, point: ResetPoint): RunId = {
    intercept[Died](
      resets(atReset(point)(throw new Died)).reset(of, versionOf(of), to, asked)
    )
    val dead = holderOf(of).value
    expire(of)
    dead
  }

  /** A reset that is refused for good, and what it says: nothing of the source moved. */
  private def notReset(of: Source): String = unmoved(of) {
    reset(of) match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Permanent, why) => why
      case other => fail(s"the reset was not refused: $other")
    }
  }

  private def savedOf(of: Source): Read = states.read(bronze(of), sequenceOf(of))

  /** The state that a reset says: of this control plane, with the watermark that it leaves. */
  private def saidByAReset(of: Source, batch: Option[Long], watermark: Option[Json], run: RunId) =
    SequenceState(
      batch.map(BatchSeq.of(_).value),
      CommitMetadata.State(plane, watermark),
      run,
      SequenceState.From.ResetState
    )

  test(
    "a reset says the state that it sets in the table of the sequence, under its last batch, " +
      "and the run after it goes on from it"
  ) {
    val orders = changes(1, 2, 3)
    ingested(launch(orders, reading())).batch shouldBe batchId(orders, 1)
    val left = tableVersion(orders)
    savedOf(orders) shouldBe Read.InItsCommit(1L, None)
    stateOf(orders).value.watermark should not be empty

    val forgotten = done(actions.reset(orders, versionOf(orders), WatermarkReset.Forget, asked))

    // One commit more, with nothing but the state: under the batch that the table has.
    tableVersion(orders) shouldBe left + 1
    val said = saidByAReset(orders, Some(1), None, forgotten.run)
    savedOf(orders) shouldBe Read.Saved(said)
    stateOf(orders).value.watermark shouldBe None
    spark.read.format("delta").load(bronze(orders).uri).count() shouldBe 3L

    // The run after it reads the source from its start, as the state says, and from its
    // commit on the state of the sequence is that of the commit.
    val second = ingested(launch(orders, reading()))
    second.batch shouldBe batchId(orders, 2)
    spark.read.format("delta").load(bronze(orders).uri).count() shouldBe 6L
    savedOf(orders) shouldBe Read.InItsCommit(2L, Some(said))

    // A reset after it says its own in place of the one before.
    val kept = done(actions.reset(orders, versionOf(orders), WatermarkReset.Keep, asked))
    savedOf(orders) shouldBe Read.Saved(
      saidByAReset(orders, Some(2), stateOf(orders).value.watermark, kept.run)
    )
    // With the watermark kept, the run after it reads nothing again.
    ingested(launch(orders, reading())).counts.rowsRead shouldBe Some(0L)
    spark.read.format("delta").load(bronze(orders).uri).count() shouldBe 6L
  }

  test(
    "a reset that dies before it says its state leaves nothing, and one that dies between " +
      "the table and the control plane stops every run until it is asked again as it was"
  ) {
    val orders = changes(1, 2, 3)
    ingested(launch(orders, reading()))
    val left = tableVersion(orders)
    val state = stateOf(orders)
    def changesOfState(): Int = asSuperuser { c =>
      ControlPlaneSchema
        .query(c, "SELECT 1 FROM control.state_change_log WHERE source_id = ?", orders.id.value)
        .size
    }

    // Before the table: nothing is said anywhere, and the source goes on as it was.
    resetDies(orders, WatermarkReset.Forget, ResetPoint.BeforeItsState)
    tableVersion(orders) shouldBe left
    savedOf(orders) shouldBe Read.InItsCommit(1L, None)
    stateOf(orders) shouldBe state

    // Between the table and the control plane: the table says the state that the action set,
    // and the control plane the one of before.
    val dead = resetDies(orders, WatermarkReset.Forget, ResetPoint.AfterItsState)
    tableVersion(orders) shouldBe left + 1
    val said = saidByAReset(orders, Some(1), None, dead)
    savedOf(orders) shouldBe Read.Saved(said)
    stateOf(orders) shouldBe state
    changesOfState() shouldBe 0

    val message = unmoved(orders)(refused(launch(orders, reading())))

    message should include(
      s"the table at ${bronze(orders).uri} has a state of ${sequenceOf(orders)} saved under " +
        "the batch #1, and it is another state than the control plane has for the sequence"
    )
    message should include(s"It was said there by the run $dead, a reset run that is")
    message should include("(reset-state)")
    message should include(
      s"The action is asked again as it was (reset-state --source ${orders.id} --reason <text>"
    )
    message should include("recover-state")
    message should include("Nothing was planned, read or written")
    // Run after run, until the action is asked again.
    unmoved(orders)(refused(launch(orders, reading()))) should include("is another state")

    // Asked again as it was, it says nothing new to the table, and ends in the control plane.
    val again = done(actions.reset(orders, versionOf(orders), WatermarkReset.Forget, asked))
    again.run should not be dead
    tableVersion(orders) shouldBe left + 1
    savedOf(orders) shouldBe Read.Saved(said)
    stateOf(orders).value.watermark shouldBe None
    changesOfState() shouldBe 1
    ingested(launch(orders, reading())).batch shouldBe batchId(orders, 2)
    spark.read.format("delta").load(bronze(orders).uri).count() shouldBe 6L
  }

  test(
    "a reset that died between the table and the control plane, asked again with another " +
      "state, says that one in place of the first"
  ) {
    val orders = changes(1, 2, 3)
    ingested(launch(orders, reading()))
    val left = tableVersion(orders)
    val watermark = stateOf(orders).value.watermark
    val dead = resetDies(orders, WatermarkReset.Forget, ResetPoint.AfterItsState)
    savedOf(orders) shouldBe Read.Saved(saidByAReset(orders, Some(1), None, dead))

    // The operator thinks again, and keeps the watermark: the table says so, and then the
    // control plane, which has it already.
    val kept = done(actions.reset(orders, versionOf(orders), WatermarkReset.Keep, asked))

    tableVersion(orders) shouldBe left + 2
    savedOf(orders) shouldBe Read.Saved(saidByAReset(orders, Some(1), watermark, kept.run))
    stateOf(orders).value.watermark shouldBe watermark
    ingested(launch(orders, reading())).counts.rowsRead shouldBe Some(0L)
    spark.read.format("delta").load(bronze(orders).uri).count() shouldBe 3L
  }

  test(
    "a reset whose lease is taken between the table and the control plane says what it left " +
      "in the table, and not that nothing was changed"
  ) {
    val orders = changes(1, 2, 3)
    ingested(launch(orders, reading()))
    val left = tableVersion(orders)
    val state = stateOf(orders)
    // The lease of the action runs out once the table has its state, and a run of the source
    // takes it over: it is refused for what the table says, and the action wakes up after it.
    var refusal = ""
    val overtaken = atReset(ResetPoint.AfterItsState) {
      expire(orders)
      refusal = refused(launch(orders, reading()))
    }

    val outcome =
      resets(overtaken).reset(orders, versionOf(orders), WatermarkReset.Forget, asked)

    refusal should include("is another state than the control plane has for the sequence")
    val why = outcome match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Transient, said) => said
      case other => fail(s"the reset was not stopped: $other")
    }
    why should include(s"lost the lease of ${sequenceOf(orders)}")
    why should include(
      s"The table at ${bronze(orders).uri} says the state that the action sets for " +
        s"${sequenceOf(orders)}, under the batch #1, and the control plane does not have it: " +
        "every run of the source is refused until the action is asked again as it was, which " +
        "ends in the control plane"
    )
    why should not include "Nothing was changed"
    tableVersion(orders) shouldBe left + 1
    stateOf(orders) shouldBe state

    // And asked again as it was, it does.
    done(actions.reset(orders, versionOf(orders), WatermarkReset.Forget, asked))
    tableVersion(orders) shouldBe left + 1
    stateOf(orders).value.watermark shouldBe None
    ingested(launch(orders, reading())).batch shouldBe batchId(orders, 2)
  }

  /** The saved states of the engine, with the answer of the first commit of a state lost. */
  private def answerLost(
      as: SequenceState => Exception
  ): (SparkSession, DeltaTableTransactions) => SequenceStates = (session, transactions) =>
    new SequenceStates {
      private val kernel = new KernelSequenceStates(session, transactions)
      private var lost = false
      override def read(table: TableLocation, sequence: TxnAppId): Read =
        kernel.read(table, sequence)
      override def say(
          table: TableLocation,
          sequence: TxnAppId,
          state: SequenceState,
          inPlaceOf: Option[SequenceState],
          by: CommitContext
      ): Answer = {
        val answer = kernel.say(table, sequence, state, inPlaceOf, by)
        if (!lost) {
          lost = true
          throw as(state)
        }
        answer
      }
      override def sayAll(
          table: TableLocation,
          saying: Seq[SequenceStates.Saying],
          by: CommitContext
      ): Answer = kernel.sayAll(table, saying, by)
    }

  private def resetsWith(
      states: (SparkSession, DeltaTableTransactions) => SequenceStates,
      within: Profile.Retries = retries
  ): OperatorActions =
    new OperatorActions(
      database,
      spark,
      lakeRoot,
      timing,
      within,
      ConnectorKind.BuiltIn,
      FaultHooks.Off,
      states
    )

  test(
    "a reset whose commit of the state is made with its answer lost finds what it said, says " +
      "it once, and ends in the control plane"
  ) {
    val orders = changes(1, 2, 3)
    ingested(launch(orders, reading()))
    val left = tableVersion(orders)
    // As the LogStore answers a commit that is taken and whose file it could not write: the
    // next reader of the table publishes it.
    val pending = answerLost(_ =>
      new CommitPublicationPendingException(
        TableIdentity.of(
          new HadoopPath(bronze(orders).uri),
          FileSystem.getLocal(spark.sessionState.newHadoopConf())
        ),
        left + 1,
        new IOException("the link failed")
      )
    )

    // The action tries again within its budget, as a run does: it reads the table again,
    // which publishes the commit, and finds there the state that it said.
    val within =
      Profile.Retries(budget = 30.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)
    val answered = done(
      resetsWith(pending, within).reset(orders, versionOf(orders), WatermarkReset.Forget, asked)
    )

    tableVersion(orders) shouldBe left + 1
    savedOf(orders) shouldBe Read.Saved(saidByAReset(orders, Some(1), None, answered.run))
    stateOf(orders).value.watermark shouldBe None
    ingested(launch(orders, reading())).batch shouldBe batchId(orders, 2)
  }

  test(
    "a reset whose commit of the state fails for what nothing classifies says that the table " +
      "may have it, and asked again ends"
  ) {
    val orders = changes(1, 2, 3)
    ingested(launch(orders, reading()))
    val left = tableVersion(orders)
    val unknown = answerLost(_ => new IllegalStateException("a failure of no class"))

    val outcome =
      resetsWith(unknown).reset(orders, versionOf(orders), WatermarkReset.Forget, asked)

    val why = outcome match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Internal, said) => said
      case other => fail(s"the reset did not fail as what nothing classifies: $other")
    }
    why should include(
      s"The table at ${bronze(orders).uri} may say the state that the action sets for " +
        s"${sequenceOf(orders)}, under the batch #1, and the control plane does not have it"
    )
    why should not include "Nothing was changed"
    tableVersion(orders) shouldBe left + 1

    done(actions.reset(orders, versionOf(orders), WatermarkReset.Forget, asked))
    tableVersion(orders) shouldBe left + 1
    ingested(launch(orders, reading())).batch shouldBe batchId(orders, 2)
  }

  test("a reset that keeps the watermark says the state as it is, and asked again says no more") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    val left = tableVersion(orders)

    val first = done(reset(orders))

    tableVersion(orders) shouldBe left + 1
    val said = saidByAReset(orders, Some(1), stateOf(orders).flatMap(_.watermark), first.run)
    savedOf(orders) shouldBe Read.Saved(said)
    // The table says that state under that batch already: the run of the first stands.
    done(reset(orders)).run should not be first.run
    tableVersion(orders) shouldBe left + 1
    savedOf(orders) shouldBe Read.Saved(said)
    drop(orders, "b.csv", "id\n2\n", later)
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    idsOf(orders) shouldBe Seq("1", "2")
  }

  test(
    "with no table the state is set in the control plane alone, and in a table that has no " +
      "batch of the sequence it is said before its first batch there"
  ) {
    // No table: the first batch of the source had no row, and made none.
    val orders = fileSource()
    drop(orders, "empty.csv", "id\n")
    ingested(launch(orders)).outputs shouldBe empty
    done(reset(orders))
    tableIsThere(orders) shouldBe false
    drop(orders, "a.csv", "id\n1\n", later)
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    savedOf(orders) shouldBe Read.InItsCommit(2L, None)

    // A table that another source made, in the place of the one that this one wrote.
    val returns = fileSource()
    val shared = fileSource(table = Some(returns.targets.bronze.table.value))
    drop(returns, "a.csv", "id\n1\n")
    ingested(launch(returns))
    lost(bronze(returns))
    drop(shared, "a.csv", "id\n7\n")
    ingested(launch(shared))
    val left = tableVersion(returns)

    val answered = done(reset(returns))

    tableVersion(returns) shouldBe left + 1
    val said = saidByAReset(returns, None, stateOf(returns).flatMap(_.watermark), answered.run)
    savedOf(returns) shouldBe Read.Saved(said)
    // Nothing of the other sequence of the table is said, or changed.
    states.read(bronze(shared), sequenceOf(shared)) shouldBe Read.InItsCommit(1L, None)
    drop(returns, "b.csv", "id\n2\n", later)
    ingested(launch(returns)).batch shouldBe batchId(returns, 2)
    savedOf(returns) shouldBe Read.InItsCommit(2L, Some(said))
    drop(shared, "b.csv", "id\n8\n", later)
    ingested(launch(shared)).batch shouldBe batchId(shared, 2)
    idsOf(returns) shouldBe Seq("2", "7", "8")
  }

  test("a reset says no state to a table that does not keep the state of its sequences") {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    // As a table that a version of before this one made, put where the source writes.
    lost(bronze(orders))
    writtenByHand(orders, 1, keeps = false)
    val left = tableVersion(orders)

    val message = notReset(orders)

    message should include(
      s"the table at ${bronze(orders).uri} does not keep the state of the sequences that " +
        "write it: it does not have the feature domainMetadata of Delta"
    )
    message should endWith("Nothing was changed")
    tableVersion(orders) shouldBe left
    // Nor does a run write it.
    unmoved(orders)(refused(launch(orders))) should include(
      "does not keep the state of the sequences that write it"
    )
  }

  test(
    "a reset whose lease another run took before it said its state says nothing, and ends " +
      "as one that lost its lease"
  ) {
    val orders = fileSource()
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n", later)
    // The lease of the action runs out while it is stopped, and a run of the source takes it
    // over, announces its epoch, and writes its batch: the action wakes up after it.
    val overtaken = atReset(ResetPoint.BeforeItsState) {
      expire(orders)
      ingested(launch(orders)).batch shouldBe batchId(orders, 2): Unit
    }
    val left = stateOf(orders)

    val outcome = resets(overtaken).reset(orders, versionOf(orders), WatermarkReset.Keep, asked)

    outcome match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Transient, why) =>
        why should include(s"lost the lease of ${sequenceOf(orders)}")
        // By the commit of its state, which the LogStore refused for its epoch: it did not
        // get as far as the control plane.
        why should include("no commit of it will be taken")
        why should endWith("Nothing was changed")
      case other => fail(s"the reset was not stopped: $other")
    }
    // The table has the batch of the run that took the lease, and no state of the action.
    savedOf(orders) shouldBe Read.InItsCommit(2L, None)
    stateOf(orders).map(_.lastCommitted.value) shouldBe Some(2L)
    left.map(_.lastCommitted.value) shouldBe Some(1L)
    holderOf(orders) shouldBe None
  }

  // -----------------------------------------------------------------------------------------------
  // A backfill
  // -----------------------------------------------------------------------------------------------

  private def day(n: Int): Instant = Instant.parse(f"2025-01-$n%02dT00:00:00Z")

  /** A source of a table of changes of its own, with a row stamped on each of `days`. */
  private def changes(days: Int*): Source = {
    val id = newSourceId().value
    val table = s"public.${id.replace('.', '_')}"
    asOwner { c =>
      execute(c, s"CREATE TABLE $table (id int PRIMARY KEY, updated_at timestamptz NOT NULL)")
      Using.resource(c.prepareStatement(s"INSERT INTO $table (id, updated_at) VALUES (?, ?)")) {
        statement =>
          days.foreach { n =>
            statement.setInt(1, n)
            statement.setObject(
              2,
              OffsetDateTime.ofInstant(day(n).plusSeconds(3600), ZoneOffset.UTC)
            )
            statement.executeUpdate(): Unit
          }
      }
    }
    jdbcSource(
      table,
      load = """load:
               |  mode: incremental
               |  watermark: { column: updated_at, safety_margin: 1h }""".stripMargin,
      id = id
    )
  }

  private def backfill(of: Source, id: String, to: Int): Outcome =
    reading().backfill(
      of,
      versionOf(of),
      BackfillRequest(
        BackfillId.parse(id).value,
        BackfillRange.of(day(1), day(to)).value,
        Some(1.day)
      ),
      asked
    )

  test(
    "a backfill whose table was lost reads no more chunks of it: what is left is read under " +
      "another id, and one that is complete is asked nothing"
  ) {
    val orders = changes(1, 2, 3)
    ingested(backfill(orders, "h1", to = 4)).batch.seq.value shouldBe 1L
    // One that read its range whole, into the same table.
    ingested(backfill(orders, "done", to = 2))
    backfill(orders, "done", to = 2) shouldBe a[Outcome.NothingNew]
    lost(bronze(orders))

    val message = refused(backfill(orders, "h1", to = 4))

    message should include(
      s"the table at ${bronze(orders).uri} is not there, and the control plane of this run " +
        "has #1 as the last batch of the sequence that was written there"
    )
    message should include(
      "A backfill has no state to reset: an operator reads the range of h1 again from its " +
        "start, as a backfill of its own under another id: the chunks that it had written " +
        "were in what the table lost"
    )
    message should not include "reset-state"
    message should not include "abandon-batch"
    tableIsThere(orders) shouldBe false
    // The one that is complete reads nothing more, and writes nothing: it is asked nothing.
    backfill(orders, "done", to = 2) shouldBe a[Outcome.NothingNew]
    // And another, under an id of its own, is at its beginning.
    ingested(backfill(orders, "h2", to = 4)).batch.seq.value shouldBe 1L
  }

  test("a backfill with a chunk planned for a table that was lost has the chunk given up first") {
    val orders = changes(1, 2, 3)
    ingested(backfill(orders, "h1", to = 4)).batch.seq.value shouldBe 1L
    intercept[Died](
      reading(hookAt(FaultPoint.AfterPlan)(_ => throw new Died)).backfill(
        orders,
        versionOf(orders),
        BackfillRequest(
          BackfillId.parse("h1").value,
          BackfillRange.of(day(1), day(4)).value,
          Some(1.day)
        ),
        asked
      )
    )
    asSuperuser { c =>
      ControlPlaneSchema.update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.backfill(orders.id, Layer.Bronze, BackfillId.parse("h1").value).value
      ) shouldBe 1: Unit
    }
    lost(bronze(orders))

    val message = refused(backfill(orders, "h1", to = 4))

    message should include("as planned and not written")
    message should include(
      s"an operator gives up the batch that is planned (abandon-batch --source ${orders.id} " +
        "--batch 2 --reason <text> --backfill h1), which the table does not have, and then " +
        "reads the range of h1 again from its start"
    )
    done(
      actions.abandon(
        orders,
        versionOf(orders),
        BatchSeq.of(2).value,
        asked,
        Some(BackfillId.parse("h1").value)
      )
    )
    ingested(backfill(orders, "h2", to = 4)).batch.seq.value shouldBe 1L
  }
}
