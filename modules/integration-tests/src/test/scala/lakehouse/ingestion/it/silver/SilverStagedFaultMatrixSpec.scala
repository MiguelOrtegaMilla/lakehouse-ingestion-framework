package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.{Files, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{Profile, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.{BronzeAsSource, SilverPlan}
import lakehouse.ingestion.it.ingestion.RecoveryOracle.recoveryAt
import lakehouse.ingestion.it.support.{AnotherProcess, CapturedLogs, Died}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{CommitInfo, SetTransaction}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The matrix of faults of a run into Silver whose batches stage their rows (P10.12), in one JVM:
 * the cells of `SilverFaultMatrixSpec` where the staging changes what the run after a fault
 * does, and those of the steps that the staging adds. Every batch here stages its rows, however
 * few (`stagesFrom`); those of the other matrix keep them on the disks of their run.
 *
 *  - '''After the rows of a batch are staged''' (`AfterRead`, `AfterCounts`,
 *    `AfterQuarantineWrite`), for each kind of batch that makes rows of Bronze, a run that dies
 *    and a run whose lease is taken over: the run that finishes the batch does it with the rows
 *    that the first staged, and reads nothing of Bronze, which it says; and the staging has the
 *    one commit of them.
 *  - '''Once its rows are in Silver and before its staging is emptied''' (`AfterSilverCommit`):
 *    the next run commits the batch, and empties the staging.
 *  - '''Inside the commit that empties the staging, and inside the one that starts its
 *    `VACUUM`''', at the point of the LogStore where the commit is durable and not visible: the
 *    next run commits the batch, and empties the staging, as the commit left it.
 *  - '''An operator who gives a batch up and dies inside the commit that empties its staging''':
 *    the batch is planned with nothing staged, which no run finishes and the action, asked
 *    again, gives up.
 *  - '''A range that can no longer be read once it is staged''': it is finished with its
 *    staging, and the next plan reads the table whole.
 *
 * What a cell expects of the batch is said by the same oracle (`RecoveryOracle`), and each ends
 * with the ledger of its source, which holds the staging to what it should have.
 */
final class SilverStagedFaultMatrixSpec extends AnyFunSuite with Matchers with SilverFaultCells {

  import SilverFaultMatrixSpec._

  override protected def stagesFrom: Profile.Silver = Profile.Silver(stagingFromRows = 0L)

  /** The kinds of batch that make rows of Bronze, and stage them. */
  private val Kinds = Seq(Kind.Whole, Kind.Shared, Kind.Range)

  private def staging(of: Source): TableLocation =
    locator.locate(Staging.table(of.id, Layer.Silver))

  /** The last version of the staging of a source; -1, where it has no table. */
  private def stagingVersion(of: Source): Long =
    if (!isThere(staging(of))) -1L else versionAt(staging(of))

  /** The versions of the staging of a source whose commits staged the rows of batch `seq`. */
  private def stagedAt(of: Source, seq: Long): Seq[Long] =
    if (!isThere(staging(of))) Nil
    else
      DeltaLog
        .forTable(spark, staging(of).uri)
        .getChanges(0L)
        .toSeq
        .collect {
          case (version, ofTheCommit) if ofTheCommit.exists {
                case txn: SetTransaction => txn.appId == app(of).value && txn.version == seq
                case _ => false
              } =>
            version
        }

  /** What the commits of the staging of a source were, in their order. */
  private def operations(of: Source): Seq[String] =
    DeltaLog
      .forTable(spark, staging(of).uri)
      .getChanges(0L)
      .toSeq
      .flatMap(_._2.collectFirst { case info: CommitInfo => info.operation })

  /** The staging of a source holds no row, and no file of one, whatever its log says. */
  private def emptyAndDeleted(of: Source): Unit = {
    spark.read.format("delta").load(staging(of).uri).count() shouldBe 0L
    Using.resource(Files.list(Paths.get(URI.create(staging(of).uri)))) {
      _.iterator.asScala.map(_.getFileName.toString).filterNot(_.startsWith("_")).toSeq
    } shouldBe empty: Unit
  }

  /** `next`, with what it says of the rows that it finishes its batch with. */
  private def heard(next: => Outcome): (Outcome, Seq[String]) = {
    val (outcome, logged) = CapturedLogs.under(classOf[BronzeAsSource].getName, Level.INFO)(next)
    (outcome, logged.map(_.message))
  }

  /** Said by a run that finished the batch of a cell with the rows that `by` staged. */
  private def finishedWithWhat(said: Seq[String], cell: Cell, by: RunId): Unit = {
    val line = said.filter(_.contains("is finished with the rows that the run"))
    line should have size 1
    line.head should startWith(
      s"${cell.batch} is finished with the rows that the run $by staged at " +
        s"${staging(cell.source).uri}"
    )
    line.head should include("nothing of Bronze is read")
    stagedAt(cell.source, cell.seq) should have size 1: Unit
  }

  // ---------------------------------------------------------------------------------------------
  // After the rows of a batch are staged
  // ---------------------------------------------------------------------------------------------

  private val Staged =
    Seq(FaultPoint.AfterRead, FaultPoint.AfterCounts, FaultPoint.AfterQuarantineWrite)

  /** A run of the batch of a cell that dies at `point`, once its rows are staged. */
  private def diesStaged(cell: Cell, point: FaultPoint, finish: Finish): Unit = {
    intercept[Died](cell.run(hookAt(point)(_ => throw new Died)))

    val dead = holderOfSilver(cell.source).value
    batchOf(cell.batch).status shouldBe BatchStatus.Planned
    stagedAt(cell.source, cell.seq) should have size 1
    // The source goes on: the batch is finished with what was staged, and not with it.
    cell.goesOn()
    runOut(cell.lease)
    val (next, said) = heard(cell.next())

    finishedWithWhat(said, cell, dead)
    assertFinished(cell, finish, dead, next, wentOn = true)
    emptyAndDeleted(cell.source)
    assertSettled(cell)
  }

  for (kind <- Kinds; point <- Staged) {
    val finish = finishAt(kind, recoveryAt(point))
    test(s"${kind.name}: a run that dies at $point ${finish.left}, with the rows that it staged") {
      diesStaged(cellOf(kind), point, finish)
    }
  }

  /** A run of the batch of a cell whose lease is taken over at `point`, once its rows are staged. */
  private def takenOverStaged(cell: Cell, point: FaultPoint, finish: Finish): Unit = {
    var taker = Option.empty[(Outcome, Seq[String])]
    val apart = new AnotherProcess(spark)

    val taken = cell.run(hookAt(point) { _ =>
      runOut(cell.lease)
      taker = Some(apart(heard(cell.next())))
    })

    apart.marked shouldBe empty
    lostTheLease(taken, cell.lease)
    val (next, said) = taker.value
    finishedWithWhat(said, cell, taken.run)
    assertFinished(cell, finish, taken.run, next, wentOn = false)
    emptyAndDeleted(cell.source)
    cell.goesOn()
    assertSettled(cell)
  }

  for (kind <- Kinds; point <- Staged) {
    val finish = finishAt(kind, recoveryAt(point))
    test(
      s"${kind.name}: a run whose lease is taken over at $point stops, and ${finish.taker}, " +
        "with the rows that it staged"
    )(takenOverStaged(cellOf(kind), point, finish))
  }

  // A rebuild that widens its table of two sources (P10.12 d), at the points after its rows are
  // staged: it sets nothing apart, and has no commit to its quarantine.
  for (point <- Staged.filterNot(_ == FaultPoint.AfterQuarantineWrite)) {
    val finish = finishAt(Kind.Shared, recoveryAt(point))
    test(s"a rebuild that widens its table: a run that dies at $point ${finish.left}, staged") {
      diesStaged(widening(), point, finish)
    }
    test(
      s"a rebuild that widens its table: a run whose lease is taken over at $point stops, and " +
        s"${finish.taker}, staged"
    )(takenOverStaged(widening(), point, finish))
  }

  // ---------------------------------------------------------------------------------------------
  // Once the rows are in Silver, before and while the staging is emptied
  // ---------------------------------------------------------------------------------------------

  for (kind <- Kinds) {
    val finish = finishAt(kind, recoveryAt(FaultPoint.AfterSilverCommit))
    test(s"${kind.name}: a run that dies with its rows in Silver and staged ${finish.left}") {
      val cell = cellOf(kind)

      intercept[Died](cell.run(hookAt(FaultPoint.AfterSilverCommit)(_ => throw new Died)))

      val dead = holderOfSilver(cell.source).value
      spark.read.format("delta").load(staging(cell.source).uri).count() should be > 0L
      runOut(cell.lease)
      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
      emptyAndDeleted(cell.source)
      operations(cell.source).takeRight(3) shouldBe Seq("WRITE", "VACUUM START", "VACUUM END")
    }
  }

  /**
   * The commits that a run of a batch makes to its staging, after its rows are in Silver: the
   * one that empties it, and the one that starts its `VACUUM`, each after the one that staged
   * the rows, whose version is the one after the last that the staging has before the run.
   */
  private val Emptying =
    Seq("the commit that empties its staging" -> 2L, "the start of its VACUUM" -> 3L)

  for (kind <- Kinds; (commit, after) <- Emptying) {
    val finish = Finish.RolledForward
    test(s"${kind.name}: a run that dies inside $commit, durable and not seen, ${finish.left}") {
      val cell = cellOf(kind)
      val version = stagingVersion(cell.source) + after

      val dead =
        diesInside(cell, LogPoint.AfterInsert)(theCommit(staging(cell.source).uri, version))

      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
      emptyAndDeleted(cell.source)
      operations(cell.source).last shouldBe "VACUUM END"
    }
  }

  // ---------------------------------------------------------------------------------------------
  // An operator who gives a batch up and dies in the sweep
  // ---------------------------------------------------------------------------------------------

  test("an abandon that dies inside the commit that empties the staging is asked again") {
    val cell = cellOf(Kind.Range)
    intercept[Died](cell.run(hookAt(FaultPoint.AfterCounts)(_ => throw new Died)))
    runOut(cell.lease)
    val asked = OperatorRequest.of("ops.oncall", "the matrix of the staging").value
    def abandon() =
      actions.abandon(
        cell.source,
        versionOf(cell.source),
        BatchSeq.of(cell.seq).value,
        asked,
        layer = Layer.Silver
      )
    val emptying = stagingVersion(cell.source) + 1

    HookedLogStore.crashAt(LogPoint.AfterInsert)(theCommit(staging(cell.source).uri, emptying))
    try intercept[SimulatedCrash](abandon()).point shouldBe LogPoint.AfterInsert
    finally HookedLogStore.disarm()

    // As a process that died leaves it: the action running, the lease held, the batch planned.
    val dead = holderOfSilver(cell.source).value
    runOf(dead).start.kind shouldBe RunKind.Abandon
    runOf(dead).status shouldBe RunStatus.Running
    batchOf(cell.batch).status shouldBe BatchStatus.Planned
    runOut(cell.lease)

    // No run finishes the batch, whose staging is emptied, and the run says the way on.
    val refused = failed(cell.next())
    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(
      s"the rows that ${cell.batch} staged at ${staging(cell.source).uri} cannot be used"
    )
    batchOf(cell.batch).status shouldBe BatchStatus.Planned

    // Asked again, the action gives it up; and the next run makes its rows again of Bronze.
    abandon() shouldBe a[OperatorActions.Outcome.Done]
    batchOf(cell.batch).status shouldBe BatchStatus.Abandoned
    emptyAndDeleted(cell.source)
    ingested(cell.next()).batch.seq.value shouldBe cell.seq + 1
    rowsOf(cell.source, cell.value) shouldBe cell.rows(Finish.Replayed, false)
    assertLedger(cell.source)
  }

  // ---------------------------------------------------------------------------------------------
  // A range that can no longer be read once it is staged
  // ---------------------------------------------------------------------------------------------

  test("a range that is staged and can no longer be read is finished, and the next is a rebuild") {
    val cell = cellOf(Kind.Range)
    intercept[Died](cell.run(hookAt(FaultPoint.AfterRead)(_ => throw new Died)))
    val dead = holderOfSilver(cell.source).value
    // Change data set off for the table of Bronze, as an operator sets it: the range of the
    // batch can no longer be read, which a batch that stages nothing gives up for.
    spark
      .sql(
        s"ALTER TABLE delta.`${bronze(cell.source).uri}` " +
          "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')"
      )
      .collect(): Unit
    runOut(cell.lease)

    val (next, said) = heard(cell.next())

    finishedWithWhat(said, cell, dead)
    assertFinished(cell, Finish.Replayed, dead, next, wentOn = false)
    emptyAndDeleted(cell.source)
    // The next batch reads the table whole, from the cursor that the range left.
    cell.goesOn()
    ingested(cell.settle()).batch.seq.value shouldBe cell.seq + 1
    planOf(cell.source, cell.seq + 1) match {
      case rebuild: SilverPlan.Rebuild =>
        rebuild.from shouldBe Some(planOf(cell.source, cell.seq).to)
        rebuild.why shouldBe Some(SilverPlan.Unreadable.ChangeDataOff)
      case other => fail(s"the next batch is no rebuild: $other")
    }
    rowsOf(cell.source, cell.value) shouldBe cell.settled
    assertLedger(cell.source)
  }
}
