package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.{Files, Paths}

import lakehouse.ingestion.core.config.{ConnectorKind, Secret, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{LeasedRun, SourceStates}
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.operator.OperatorActions.WatermarkReset
import lakehouse.ingestion.engine.silver.SilverPlan.Rebuild
import lakehouse.ingestion.engine.silver.{MaskKey, SilverCursor, SilverPlan}
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What an operator does to the sequence of a source in Silver (ADR-0028 §13, ADR-0021 §2, §3):
 * `reset-state --layer silver` forgets its cursor, and with it the fingerprint of the key that
 * masked its rows, so that the next run makes them all again from Bronze under the configuration
 * of now; and `abandon-batch --layer silver` gives up a batch of Silver that is planned and that
 * its table does not have, before a reset that is refused while one is. Each is a run of its
 * kind under the lease of the sequence of the source in Silver, and not under that of Bronze.
 *
 * On real files, real Delta through the coordinated LogStore and a real control plane.
 */
final class SilverOperatorActionsSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the keys of the source changed").value

  private def reset(of: Source): OperatorActions.Outcome =
    actions.resetSilver(of, versionOf(of), asked)

  private def abandon(of: Source, seq: Long): OperatorActions.Outcome =
    actions.abandon(of, versionOf(of), BatchSeq.of(seq).value, asked, layer = Layer.Silver)

  private def done(outcome: OperatorActions.Outcome): OperatorActions.Outcome.Done =
    outcome match {
      case done: OperatorActions.Outcome.Done => done
      case other => fail(s"the action was not done: $other")
    }

  /** Refused for good, with its run recorded as failed, the lease of Silver free, and its text. */
  private def refused(of: Source, outcome: OperatorActions.Outcome, kind: RunKind): String =
    outcome match {
      case OperatorActions.Outcome.Failed(run, FailureClass.Permanent, message) =>
        val record = runOf(run)
        (record.start.kind, record.start.layer, record.status) shouldBe
          ((kind, Layer.Silver, RunStatus.Failed))
        holderOfSilver(of) shouldBe None
        message.toLowerCase should include("nothing was changed")
        message
      case other => fail(s"the action was not refused: $other")
    }

  private def silverState(of: Source): Option[SourceState] =
    database.run(SourceStates.find(_, of.id, Layer.Silver))

  /** The rows of `state_change_log` of a source in Silver: the run that changed its state. */
  private def changesOf(of: Source): Seq[String] = asSuperuser { c =>
    query(
      c,
      "SELECT run_id::text FROM control.state_change_log WHERE source_id = ? AND layer = " +
        "'silver' ORDER BY change_id",
      of.id.value
    ).map(_.head)
  }

  // ---------------------------------------------------------------------------------------------
  // reset-state --layer silver
  // ---------------------------------------------------------------------------------------------

  test("a reset of Silver forgets its cursor, and the next run makes the rows again, as now") {
    val source = orders(keys = "id")
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))
    val head =
      toBronze(source, "b.csv", "id,amount\n1,11\n", anHourAgo.plusSeconds(60))
    // Another key, which the rows that Silver has were not made by: the run is refused.
    val rekeyed = orders(id = source.id.value, keys = "id, amount")
    failed(toSilver(rekeyed)).message should include("reset-state --layer silver")
    val before = silverState(source).value
    val ofBronze = stateOf(source)

    val reset = done(this.reset(rekeyed))

    // Said: what it forgot, the numbers of the sequence, and the change that it lets through.
    reset.message should include(s"the state of ${app(source)} was reset by the run ${reset.run}")
    reset.message should include("asked by ops.oncall: the keys of the source changed")
    reset.message should include(
      s"Silver had the changes of the source up to the version $first of its table of Bronze"
    )
    reset.message should include("the last batch committed is still 1, and the next one is 2")
    reset.message should include("lets through: ")
    reset.message should include("keys of the source was")
    reset.warnings shouldBe empty
    // The run: of its kind, on the sequence of Silver, asked for by the operator.
    val run = runOf(reset.run)
    (run.start.kind, run.start.layer, run.start.request, run.status) shouldBe
      ((RunKind.Reset, Layer.Silver, Some(asked), RunStatus.Succeeded))
    holderOfSilver(source) shouldBe None
    // The state: no cursor and no fingerprint, the same last batch, changed by the reset; and
    // that of Bronze as it was.
    val after = silverState(source).value
    (after.watermark, after.lastCommitted) shouldBe ((None, before.lastCommitted))
    cursorOf(source) shouldBe None
    changesOf(source) shouldBe Seq(reset.run.toString)
    stateOf(source) shouldBe ofBronze

    // The next run makes the rows of the source again from all that Bronze has, by the new key,
    // under the next number: a rebuild with no cursor.
    val rebuilt = ingested(toSilver(rekeyed))
    rebuilt.batch.seq.value shouldBe 2L
    planOf(source, 2) shouldBe Rebuild(head, None, None)
    silverRows(source).map(row => (row._1, row._2)) shouldBe
      Seq(("1", "10"), ("1", "11"), ("2", "20"))
    // Its configuration is the one that the next run is compared with.
    toSilver(rekeyed) shouldBe a[Outcome.NothingNew]
  }

  test("a reset of Silver says the version of Bronze that it forgets") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))

    done(reset(source)).message should include(
      s"Silver had the changes of the source up to the version $first of its table of Bronze, " +
        "and its cursor is forgotten, with the fingerprint of the key that masked its rows: the " +
        "next run into Silver makes the rows of the source again from all that Bronze has, " +
        "masked with the key that it is given; the last batch committed is still 1"
    )
    // Reset again, with no cursor: what later runs are compared with is this run's.
    val again = done(reset(source))
    again.message should include("It had no cursor, and has none: the next run into Silver")
    again.message should include("it lets no breaking change through")
    changesOf(source) should have size 2
  }

  test("a reset of Silver is refused while a batch is planned, and goes once it is given up") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
    dies(source, FaultPoint.AfterPlan)
    val state = silverState(source)

    refused(source, reset(source), RunKind.Reset) should include(
      s"the batch ${app(source)}#2 is planned: the state of a source is not reset while a " +
        "batch is, since that batch is the next run's to finish under the configuration it " +
        "was planned under, or an operator's to give up first (abandon-batch --layer silver)"
    )
    silverState(source) shouldBe state

    val givenUp = done(abandon(source, 2))
    givenUp.message should include(s"the batch ${app(source)}#2 was given up by the run")
    givenUp.message should include(
      "does not have it, and the next run of the source into Silver plans the next batch from " +
        "its state as it is"
    )
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"))
    (runOf(givenUp.run).start.kind, runOf(givenUp.run).start.layer) shouldBe
      ((RunKind.Abandon, Layer.Silver))

    done(reset(source))
    cursorOf(source) shouldBe None
    ingested(toSilver(source)).batch.seq.value shouldBe 3L
  }

  test("a source with no state in Silver has nothing to reset") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")

    refused(source, reset(source), RunKind.Reset) shouldBe
      s"${source.id} has no state in silver: no batch of it was ever committed, and there is " +
      "nothing to reset. Its first run into Silver makes its rows of all that Bronze has. " +
      "Nothing was changed"
    silverState(source) shouldBe None
    // That of Bronze is not reset by it, and is there.
    stateOf(source) should not be empty
  }

  // ---------------------------------------------------------------------------------------------
  // A key of hmac that is lost
  // ---------------------------------------------------------------------------------------------

  private val lostKey = MaskKey.of(new Secret("k" * 32)).value
  private val newKey = MaskKey.of(new Secret("z" * 32)).value
  private val Masked = "email: { silver: { mask: hmac } }"

  test("a key that is lost, with a batch planned under it: given up, reset, and masked anew") {
    val source = orders(columns = Masked)
    toBronze(source, "a.csv", "id,amount,email\n1,10,ana@example.com\n")
    ingested(toSilver(source, Some(lostKey)))
    val head = toBronze(
      source,
      "b.csv",
      "id,amount,email\n2,20,luis@example.com\n",
      anHourAgo.plusSeconds(60)
    )
    dies(source, FaultPoint.AfterPlan, Some(lostKey))

    // The key that planned the batch is lost: the run is refused, and says the way on.
    val planned = failed(toSilver(source, Some(newKey)))
    planned.message should include(
      "give up the batch that is planned (abandon-batch --layer silver, with its number) and " +
        "then reset the state of the source in Silver (reset-state --layer silver)"
    )
    // The reset is refused while it is planned; the batch is given up first, with no key.
    refused(source, reset(source), RunKind.Reset) should include("abandon-batch --layer silver")
    done(abandon(source, 2))
    // With no batch planned, the run is refused for the fingerprint of the state, and says so.
    val ofTheState = failed(toSilver(source, Some(newKey)))
    ofTheState.message should include(
      "reset the state of the source in Silver (reset-state --layer silver)"
    )
    ofTheState.message should not include "abandon-batch"

    done(reset(source))

    // The next run makes every row again, masked with the key of now, whose fingerprint the
    // state has from then on.
    val rebuilt = ingested(toSilver(source, Some(newKey)))
    rebuilt.batch.seq.value shouldBe 3L
    planOf(source, 3) shouldBe Rebuild(head, None, Some(newKey.fingerprint))
    silverRows(source, "email").map(row => (row._1, row._2)) shouldBe Seq(
      ("1", newKey.token("ana@example.com")),
      ("2", newKey.token("luis@example.com"))
    )
    cursorOf(source).value shouldBe SilverCursor(head, Some(newKey.fingerprint))
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"), (3L, "COMMITTED"))
    // And the key that was lost is now the one that is refused.
    toBronze(source, "c.csv", "id,amount,email\n3,30,eva@example.com\n", anHourAgo.plusSeconds(120))
    failed(toSilver(source, Some(lostKey))).failure shouldBe FailureClass.Permanent
  }

  // ---------------------------------------------------------------------------------------------
  // abandon-batch --layer silver
  // ---------------------------------------------------------------------------------------------

  test("a batch of Silver that its table has is not given up: the next run commits it") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    dies(source, FaultPoint.AfterSilverCommit)

    refused(source, abandon(source, 1), RunKind.Abandon) should include(
      "its rows are written, and a batch whose rows are written is committed, never given up. " +
        "Nothing was changed: the next run of the source into Silver commits it"
    )
    statuses(source) shouldBe Seq((1L, "PLANNED"))
    toSilver(source) shouldBe a[Outcome.RolledForward]
  }

  test("a batch that keeps its rows on the disks of its run is given up, no staging made") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    dies(source, FaultPoint.AfterRead)
    SilverPlan.keepsOf(batch(source, 1).plan) shouldBe Right(SilverPlan.Keeps.Local)

    val givenUp = done(abandon(source, 1))

    givenUp.message should endWith("plans the next batch from its state as it is")
    statuses(source) shouldBe Seq((1L, "ABANDONED"))
    // It staged nothing, and nothing of a staging was made for it.
    val staging = locator.locate(Staging.table(source.id, Layer.Silver))
    Files.exists(Paths.get(URI.create(staging.uri))) shouldBe false
    ingested(toSilver(source)).batch.seq.value shouldBe 2L
  }

  test("a batch of Silver is given up only if it is the one planned") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")

    refused(source, abandon(source, 1), RunKind.Abandon) should include(
      s"no batch of ${app(source)} is planned: there is no batch 1 to give up"
    )
    dies(source, FaultPoint.AfterPlan)
    refused(source, abandon(source, 2), RunKind.Abandon) should include(
      s"the batch of ${app(source)} that is planned is 1, and not 2"
    )
    statuses(source) shouldBe Seq((1L, "PLANNED"))
  }

  // ---------------------------------------------------------------------------------------------
  // The lease of Silver
  // ---------------------------------------------------------------------------------------------

  test("an action on Silver takes the lease of Silver, and not that of Bronze") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    def holding(layer: Layer): LeasedRun =
      LeasedRun
        .open(database, starting(source, layer), versionOf(source), timing, TakenAtItsWord)
        .value

    // A run into Bronze is no hindrance.
    val ofBronze = holding(Layer.Bronze)
    try done(reset(source))
    finally ofBronze.finish(RunEnd.Succeeded()): Unit

    // One into Silver is: the action is skipped, recorded, and changes nothing.
    val state = silverState(source)
    val ofSilver = holding(Layer.Silver)
    val outcomes =
      try Seq(reset(source), abandon(source, 2))
      finally ofSilver.finish(RunEnd.Succeeded()): Unit
    outcomes.foreach {
      case OperatorActions.Outcome.Skipped(run, by, _, false, _, _) =>
        by shouldBe ofSilver.start.id
        (runOf(run).start.layer, runOf(run).status) shouldBe
          ((Layer.Silver, RunStatus.SkippedLocked))
      case other => fail(s"the action was not skipped: $other")
    }
    silverState(source) shouldBe state
  }

  test("the reset of Bronze is that of Bronze still, beside a state of Silver") {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    val ofSilver = silverState(source)

    done(actions.reset(source, versionOf(source), WatermarkReset.Keep, asked))

    silverState(source) shouldBe ofSilver
    changesOf(source) shouldBe empty
  }
}
