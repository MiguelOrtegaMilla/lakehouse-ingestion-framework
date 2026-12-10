package lakehouse.ingestion.it.ingestion

import java.time.{Clock, ZoneOffset}

import cats.syntax.all._
import io.circe.Json
import lakehouse.ingestion.core.config.Read.{Obj, Result}
import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.connector._
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.it.support.Died
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A source whose configuration changed in a way that what was ingested of it cannot follow
 * (ADR-0007, P6.7a): its run is refused, under its lease and before a batch that a run left
 * planned is looked for, and the source goes on once it is given the configuration that it had.
 *
 * A change of where the rows come from breaks a source that is loaded by a watermark, so the
 * source here is one of the test's own that is: it counts on from its watermark, on a counter
 * that its configuration names, which is its origin. The table of Bronze is changed under a
 * source of files, as any source has one. The control plane, the tables and the LogStore are
 * real.
 *
 * A source that has committed nothing has no state that a configuration is compared with, and
 * until P10.12 its first batch, left planned, was finished under whatever configuration the
 * next run came with (P6.7a): run again as its plan says, read of the origin of now, where its
 * rows were not written; and committed as it was written, under the configuration of now, where
 * they were. A batch is now finished under the configuration that it was planned under, with or
 * without a state: the run that finds it planned is refused for the same changes, against the
 * configuration of the run that planned it.
 */
final class BreakingChangeSpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with IngestionSuite {

  import BreakingChangeSpec._

  /**
   * A source that counts on the counter `of`, loaded by a watermark.
   *
   * @param silver the key that it is merged into Silver by, and the table of Silver; none, for
   *   a source that goes no further than Bronze
   */
  private def counting(
      id: String,
      of: String = "a",
      silver: Option[(String, String)] = None
  ): Source =
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: counter, of: $of }
           |load: { mode: incremental, watermark: { column: counted_at, safety_margin: 1m } }
           |${silver.fold("") { case (key, _) => s"keys: [$key]" }}
           |targets:
           |  bronze: { table: bronze/${id.replace('.', '/')} }
           |  ${silver.fold("") { case (_, table) => s"silver: { table: $table }" }}
           |""".stripMargin,
        ConnectorRegistry(new CounterConnector).kinds
      )
      .value
      .value

  private def counter(hooks: FaultHooks = FaultHooks.Off): IngestionService =
    new IngestionService(
      database,
      ConnectorRegistry(new CounterConnector),
      spark,
      lakeRoot,
      timing,
      retries,
      Clock.fixed(Now, ZoneOffset.UTC),
      hooks
    )

  /** The numbers in the table of a source, each with the batch that wrote it. */
  private def counted(of: Source): Seq[(Long, Long)] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id", "_batch_seq")
      .collect()
      .map(row => row.getLong(0) -> row.getLong(1))
      .sorted
      .toSeq

  private def refused(outcome: Outcome): Outcome.Failed = outcome match {
    case failure: Outcome.Failed =>
      failure.failure shouldBe FailureClass.Permanent
      failure
    case other => fail(s"the run was not refused: $other")
  }

  private def dies(of: Source, at: FaultPoint): Unit = {
    intercept[Died](launch(of, counter(hookAt(at)(_ => throw new Died))))
    expire(of)
  }

  private lazy val actions = new OperatorActions(
    database,
    spark,
    lakeRoot,
    timing,
    retries,
    ConnectorRegistry(new CounterConnector).kinds
  )

  private val asked = OperatorRequest.of("ops.oncall", "the source reads another counter").value

  private def abandon(of: Source, seq: Long): OperatorActions.Outcome =
    actions.abandon(of, versionOf(of), BatchSeq.of(seq).value, asked)

  /** What a run is refused with for a batch that was planned under the counter a, read as b. */
  private def heldToItsPlan(id: String, batch: BatchId): String =
    s"the configuration of $id changed since the run ${batchOf(batch).plannedBy} planned the " +
      s"batch $batch, in a way that the batch cannot follow: connector.of of the source was a " +
      "and is b."

  test("a source that reads from somewhere else is refused, until it reads what it read") {
    val id = newSourceId().value
    val fromA = counting(id)
    val fromB = counting(id, of = "b")
    ingested(launch(fromA, counter())).batch shouldBe batchId(fromA, 1)

    val stopped = refused(launch(fromB, counter()))

    stopped.message shouldBe
      s"the configuration of $id changed in a way that what was ingested of it cannot " +
      "follow: connector.of of the source was a and is b: the watermark that is stored is of " +
      "what was read before, and going on from it would skip rows of what is read now " +
      "without a word. Nothing was planned, read or written, and a batch that a run left " +
      "planned is as it was. The configuration that the state of the source was last " +
      s"advanced with is in control.config_snapshot, under the hash ${versionOf(fromA).hash}: " +
      "give the source that one, and run it again. To go on under the new one, an operator " +
      "resets the state of the source with reset-state and a reason, setting its watermark " +
      "(--watermark), forgetting it (--forget-watermark) or keeping it (--keep-watermark); " +
      "its configuration is then the one that later runs are compared with"
    // The run is recorded as it ended, with the configuration that it came with, and gave its
    // lease up. Nothing of the source moved.
    val run = runOf(stopped.run)
    run.status shouldBe RunStatus.Failed
    run.failure.value.failure shouldBe FailureClass.Permanent
    run.start.configHash shouldBe versionOf(fromB).hash
    holderOf(fromA) shouldBe None
    batchesOf(fromA) shouldBe Seq((1L, "COMMITTED"))
    stateOf(fromA).value.watermark shouldBe Some(Json.fromLong(PerBatch))
    counted(fromA) shouldBe Seq((0L, 1L), (1L, 1L))

    // The run that was refused advanced nothing, and is not what the next is compared with.
    refused(launch(fromB, counter())).message shouldBe stopped.message
    // With the configuration that it had, the source goes on from where it was.
    ingested(launch(fromA, counter())).batch shouldBe batchId(fromA, 2)
    counted(fromA) shouldBe Seq((0L, 1L), (1L, 1L), (2L, 2L), (3L, 2L))
  }

  test("it is refused before the batch that a run left written is rolled forward") {
    val id = newSourceId().value
    val fromA = counting(id)
    val fromB = counting(id, of = "b")
    ingested(launch(fromA, counter()))
    // The second batch is in its table, and the control plane was not told.
    dies(fromA, FaultPoint.AfterBronzeCommit)
    batchesOf(fromA) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))

    // Rolled forward by this run, the state would be advanced under its configuration, and
    // the run after it would find nothing changed.
    refused(launch(fromB, counter())).message should include(
      "connector.of of the source was a and is b"
    )

    batchesOf(fromA) shouldBe Seq((1L, "COMMITTED"), (2L, "PLANNED"))
    stateOf(fromA).value.lastCommitted shouldBe BatchSeq.of(1).value
    holderOf(fromA) shouldBe None
    refused(launch(fromB, counter()))

    // The batch is finished under the configuration that it was planned under.
    launch(fromA, counter()) match {
      case forward: Outcome.RolledForward => forward.batch shouldBe batchId(fromA, 2)
      case other => fail(s"the batch was not rolled forward: $other")
    }
    counted(fromA) shouldBe Seq((0L, 1L), (1L, 1L), (2L, 2L), (3L, 2L))
    // And the change is still one: the state was advanced under the configuration of before.
    refused(launch(fromB, counter()))
  }

  test("another table of Bronze is refused, and nothing is written to it") {
    val id = newSourceId().value
    val orders = fileSource(id = id)
    val moved = fileSource(id = id, table = Some(s"bronze/moved/${id.replace('.', '/')}"))
    drop(orders, "a.csv", "id\n1\n")
    ingested(launch(orders))
    drop(orders, "b.csv", "id\n2\n")

    val stopped = refused(launch(moved))

    stopped.message should include(
      s"targets.bronze.table of the source was ${orders.targets.bronze.table} and is " +
        s"${moved.targets.bronze.table}: the Bronze table is another, and the state of the " +
        "source says what was written to the old one"
    )
    // The new file was not planned, and the other table was not made.
    isThere(bronze(moved)) shouldBe false
    batchesOf(orders) shouldBe Seq((1L, "COMMITTED"))
    takenOf(orders).map(_._1) shouldBe Seq("a.csv")

    // In the table that it had, the source takes the file.
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    rowsOf(orders) shouldBe Seq(("1", 1L, "a.csv"), ("2", 2L, "b.csv"))
  }

  test("a change that Bronze follows does not stop a run into Bronze") {
    val id = newSourceId().value
    val withSilver = counting(id, silver = Some("id" -> s"silver/${id.replace('.', '/')}"))
    val otherSilver =
      counting(id, silver = Some("number" -> s"silver/again/${id.replace('.', '/')}"))
    ingested(launch(withSilver, counter()))

    // Another key and another table of Silver: what was merged cannot follow them, and what
    // was ingested is as it was.
    ConfigVersion
      .breakingChanges(versionOf(withSilver).content, versionOf(otherSilver))
      .map(change => change.field -> change.breaksBronze) shouldBe
      Seq("targets.silver.table" -> false, "keys" -> false)

    ingested(launch(otherSilver, counter())).batch shouldBe batchId(withSilver, 2)
    counted(withSilver) shouldBe Seq((0L, 1L), (1L, 1L), (2L, 2L), (3L, 2L))
  }

  test("the first batch of a source, left planned, is not run again under another origin") {
    val id = newSourceId().value
    val fromA = counting(id)
    val fromB = counting(id, of = "b")
    val first = batchId(fromA, 1)
    // Its first batch is planned, and nothing of it is committed: the source has no state that
    // a configuration is compared with.
    dies(fromA, FaultPoint.AfterPlan)
    stateOf(fromA) shouldBe None

    // Until P10.12 this run read the plan of the batch, made of the counter a, of the counter
    // b, and committed it under its number. The batch is held to the configuration of its plan.
    val stopped = refused(launch(fromB, counter()))

    stopped.message should include(heldToItsPlan(id, first))
    stopped.message should include(
      "give the source the configuration that the batch was planned under, which is in " +
        s"control.config_snapshot under the hash ${versionOf(fromA).hash}, and run it again"
    )
    stopped.message should include(
      s"abandon-batch --source $id --batch 1 --reason <text>, and then run --source $id."
    )
    stopped.message should include("Nothing was read or written, and the batch is as it was")
    batchesOf(fromA) shouldBe Seq((1L, "PLANNED"))
    stateOf(fromA) shouldBe None
    isThere(bronze(fromA)) shouldBe false
    holderOf(fromA) shouldBe None

    // Given up, as the run says, the next batch is planned under the configuration of now.
    abandon(fromB, 1) shouldBe a[OperatorActions.Outcome.Done]
    ingested(launch(fromB, counter())).batch shouldBe batchId(fromB, 2)
    batchesOf(fromB) shouldBe Seq((1L, "ABANDONED"), (2L, "COMMITTED"))
    counted(fromB) shouldBe Seq((0L, 2L), (1L, 2L))

    // From here on it has a state, and it is the configuration that committed that is compared
    // with.
    refused(launch(fromA, counter())).message should include(
      "connector.of of the source was b and is a"
    )
  }

  test(
    "a first batch that is written and not committed is not rolled forward under another origin"
  ) {
    val id = newSourceId().value
    val fromA = counting(id)
    val fromB = counting(id, of = "b")
    val first = batchId(fromA, 1)
    // The rows of its first batch are in its table, read of the counter a, and the control
    // plane was not told: the source has no state.
    dies(fromA, FaultPoint.AfterBronzeCommit)
    stateOf(fromA) shouldBe None
    batchesOf(fromA) shouldBe Seq((1L, "PLANNED"))
    counted(fromA) shouldBe Seq((0L, 1L), (1L, 1L))

    // Until P10.12 this run committed the batch as it was written: the state of the source was
    // advanced under a configuration that reads the counter b, with the rows and the watermark
    // of a, and no run after it was told of a change.
    val stopped = refused(launch(fromB, counter()))

    stopped.message should include(heldToItsPlan(id, first))
    stopped.message should include(
      s"Its rows are in ${bronze(fromA).uri} already, and a batch whose rows are written is " +
        "committed, never given up: the one way on is to give the source the configuration " +
        "that the batch was planned under, which is in control.config_snapshot under the hash " +
        s"${versionOf(fromA).hash}, and run it again, which commits the batch with nothing read"
    )
    // No command that gives the batch up, which an operator is refused too.
    stopped.message should not include "--batch 1"
    batchesOf(fromA) shouldBe Seq((1L, "PLANNED"))
    stateOf(fromA) shouldBe None
    holderOf(fromA) shouldBe None
    abandon(fromB, 1) match {
      case OperatorActions.Outcome.Failed(_, FailureClass.Permanent, why) =>
        why should include("its rows are written")
      case other => fail(s"the batch was not refused to be given up: $other")
    }
    batchesOf(fromA) shouldBe Seq((1L, "PLANNED"))

    // The configuration of its plan commits it, with nothing read.
    launch(fromA, counter()) match {
      case forward: Outcome.RolledForward => forward.batch shouldBe first
      case other => fail(s"the batch was not rolled forward: $other")
    }
    batchesOf(fromA) shouldBe Seq((1L, "COMMITTED"))
    stateOf(fromA).value.watermark shouldBe Some(Json.fromLong(PerBatch))
    counted(fromA) shouldBe Seq((0L, 1L), (1L, 1L))
    // And the change is from then on one that what was ingested cannot follow, as any other.
    refused(launch(fromB, counter())).message should include(
      "connector.of of the source was a and is b: the watermark that is stored is of what " +
        "was read before"
    )
  }
}

object BreakingChangeSpec {

  /** How many numbers a batch of a counter has. */
  val PerBatch = 2L

  /** @param of the counter that is read: where the rows of the source come from */
  final case class Counter(of: String) extends ConnectorConfig {
    override def kind: String = CounterKind.name
    override def canonical: Json = Json.obj("of" -> Json.fromString(of))
    override def origin: Seq[String] = Seq("of")
  }

  object CounterKind extends ConnectorKind {
    override val name = "counter"
    override val loads: Set[Load.Mode] = Set(Load.Mode.Incremental)
    override def read(section: Obj): Result[ConnectorConfig] =
      section.required("of")(_.string).map(Counter(_))
  }

  /**
   * Counts on from the watermark of its source, `PerBatch` numbers a batch. Its plan names the
   * numbers and not the counter, so nothing of the connector tells a batch of one counter from
   * a batch of another: what does is the configuration that the state was advanced with.
   */
  final class CounterConnector extends SourceConnector[Counter] {

    override val kind: ConnectorKind = CounterKind

    override def plan(source: Source, config: Counter, context: PlanContext): Option[Json] = {
      val from = context.watermark.flatMap(_.asNumber).flatMap(_.toLong).getOrElse(0L)
      Some(
        Json.obj(
          "version" -> Json.fromInt(1),
          "from" -> Json.fromLong(from),
          "to" -> Json.fromLong(from + PerBatch)
        )
      )
    }

    override def read(
        source: Source,
        config: Counter,
        plan: Json,
        context: ReadContext
    ): ReadResult = {
      val (from, to) = rangeOf(source, plan)
      // Nothing is kept apart from the source: there is nothing to let go.
      ReadResult.Kept(context.spark.range(from, to).toDF("id"), unparsed = None, letGo = () => ())
    }

    override def progress(source: Source, config: Counter, plan: Json): Progress =
      Progress(watermark = Some(Json.fromLong(rangeOf(source, plan)._2)), files = None)

    private def rangeOf(source: Source, plan: Json): (Long, Long) = {
      val at = plan.hcursor
      (
        at.get[Int]("version").toOption.filter(_ == 1),
        at.get[Long]("from").toOption,
        at.get[Long]("to").toOption
      ).mapN((_, from, to) => (from, to))
        .getOrElse(
          throw RunFailedException.permanent(s"the plan of ${source.id} is not of version 1")
        )
    }
  }
}
