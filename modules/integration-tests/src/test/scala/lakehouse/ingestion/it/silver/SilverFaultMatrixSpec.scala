package lakehouse.ingestion.it.silver

import scala.collection.mutable.ArrayBuffer

import lakehouse.ingestion.core.config.{EngineColumns, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.TableShape
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.RecoveryOracle.{
  recoveryAt,
  recoveryInside,
  LogTable,
  Recovery
}
import lakehouse.ingestion.it.support.{AnotherProcess, Died}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The matrix of faults of a run into Silver, in one JVM (discovery §17, P10.11): each fault point
 * of the engine that such a run reaches, for each kind of batch of Silver, with a fault there,
 * and the run after it. A cell is a kind, a point and a fault, and a test of its own, on a
 * source of its own; each ends with the ledger of the source, in Bronze and in Silver, which
 * finds what the cell does not ask. It is to Silver what `FaultMatrixSpec` is to Bronze, and
 * what a cell expects is said once, by the same oracle (`RecoveryOracle`): the table of Silver
 * says what the run that takes the lease of another does with the batch that it left.
 *
 * '''The kinds''' are the plans of a batch of Silver, and the ways in which each is written
 * (ADR-0028 §2, §8, §9): a rebuild of the table that one source writes, which overwrites the
 * whole table; a rebuild in a table of two sources, which overwrites the rows of its own; a
 * range, which is a `MERGE` of the changes of Bronze; and a reconciliation of the deletes of a
 * table of a database, a `MERGE` of its marks. Each rebuild and the range set a row apart, so
 * that their batch commits to the quarantine of Silver before its table.
 *
 * '''A reconciliation has two runs that may come after it''', and is two kinds. The next
 * reconciliation finishes it: not written, it reads the keys of the source again, as they are by
 * then, and written, it is committed as it was. A run into Silver reads what Bronze has, and no
 * key of the source: it commits a reconciliation that is written, and gives up one that is not
 * (`LeftToItsKind`), which the next reconciliation then makes under the next number.
 *
 * '''The columns.''' A run that dies at the point. While its batch is left, the source goes
 * on, Bronze takes a batch more, or the table of the database loses a row: a batch that is run
 * again reads what it was planned to read of Bronze, and a reconciliation the keys that there
 * are by then, which is the one thing here that a rolled forward batch and one run again differ
 * in. A run whose lease is taken over at the point, by the run after it, on the thread of the
 * run that lost it and as another process would (`AnotherProcess`), which then goes on and
 * commits nothing: its write is of a batch that the table has by then, which Delta skips, and
 * its commit to the control plane is refused. Where a run into Silver takes the lease of a
 * reconciliation that is not written and gives it up, no table has the batch, and the epoch that
 * the run that took the lease announced refuses the marks of the other at the LogStore, alone.
 * And a run that dies inside a commit, at each point
 * of the LogStore: to its table of Silver, for every kind; to its quarantine; and to each of the
 * four commits of the rebuild that gives its table another partitioning: the two that have the
 * table say other statistics, before and after the one that writes every row again, and the
 * one of its rows (ADR-0028 §9, ADR-0035).
 *
 * The lease of a run that died is made to run out in the database, as in `FaultMatrixSpec`.
 */
final class SilverFaultMatrixSpec extends AnyFunSuite with Matchers with SilverFaultCells {

  import SilverFaultMatrixSpec._

  // ---------------------------------------------------------------------------------------------
  // The matrix
  // ---------------------------------------------------------------------------------------------

  /** A run of the batch of a cell that reaches `points`, in that order, and commits its batch. */
  private def reaches(cell: Cell, points: Seq[FaultPoint]): Unit = {
    val seen = ArrayBuffer.empty[FaultPoint]
    val hooks: FaultHooks = (point, _) => { seen += point; () }

    ingested(cell.run(hooks)).batch shouldBe cell.batch

    seen.toSeq shouldBe points
    rowsOf(cell.source, cell.value) shouldBe cell.rows(Finish.Replayed, false)
    assertLedger(cell.source)
  }

  Kind.All.foreach { kind =>
    test(
      s"${kind.name}: a run reaches the ${kind.points.size} fault points of its column, in order"
    )(reaches(cellOf(kind), kind.points))
  }

  /**
   * A run of the batch of a cell that dies at `point`: the source goes on, and the next run takes
   * the lease over and finishes the batch as `finish` says.
   */
  private def diesAt(cell: Cell, point: FaultPoint, finish: Finish): Unit = {
    intercept[Died](cell.run(hookAt(point)(_ => throw new Died)))

    // As a process that died leaves it: its run running, its lease held, its batch planned.
    val dead = holderOfSilver(cell.source).value
    runOf(dead).status shouldBe RunStatus.Running
    batchOf(cell.batch).status shouldBe BatchStatus.Planned
    batchOf(cell.batch).plannedBy shouldBe dead

    cell.goesOn()
    runOut(cell.lease)
    assertFinished(cell, finish, dead, cell.next(), wentOn = true)
    assertSettled(cell)
  }

  // A run that dies at the point: the source goes on, and the next run takes the lease over and
  // finishes the batch.
  for (kind <- Kind.All; point <- kind.points) {
    val finish = finishAt(kind, recoveryAt(point))
    test(s"${kind.name}: a run that dies at $point ${finish.left}") {
      diesAt(cellOf(kind), point, finish)
    }
  }

  /**
   * A run of the batch of a cell whose lease is taken over at `point`, by the next, which finishes
   * the batch as `finish` says: the one that lost it goes on until it finds so, and commits
   * nothing.
   */
  private def takenOverAt(cell: Cell, point: FaultPoint, finish: Finish): Unit = {
    var taker = Option.empty[Outcome]
    val apart = new AnotherProcess(spark)

    val taken = cell.run(hookAt(point) { _ =>
      runOut(cell.lease)
      taker = Some(apart(cell.next()))
    })

    apart.marked shouldBe empty
    val said = lostTheLease(taken, cell.lease)
    if (finish == Finish.LeftToItsKind) {
      // The run that lost its lease went on to mark what it read, and no table has the batch,
      // which the other gave up: the LogStore refused its commit, for its epoch.
      withClue(s"the commits of ${cell.batch.app} in the table of Silver: ") {
        delta.lastVersion(silver(cell.source), cell.batch.app).filter(_ >= cell.seq) shouldBe None
      }
      said should include(s"the writer commits under epoch ${epochOf(taken.run)} of")
      said should include(s"the epoch in force is ${epochOf(taker.value.run)}")
    }
    assertFinished(cell, finish, taken.run, taker.value, wentOn = false)
    // The source goes on once the batch is finished, and the next run takes it.
    cell.goesOn()
    assertSettled(cell)
  }

  // A run whose lease is taken over at the point, by the next, which finishes its batch.
  for (kind <- Kind.All; point <- kind.points) {
    val finish = finishAt(kind, recoveryAt(point))
    test(s"${kind.name}: a run whose lease is taken over at $point stops, and ${finish.taker}") {
      takenOverAt(cellOf(kind), point, finish)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A run that dies inside a commit, at a point of the LogStore
  // ---------------------------------------------------------------------------------------------

  // At a point of its commit to its table of Silver: the next run takes its lease over, and
  // finishes its batch as the table says, once a reader has published what the LogStore has.
  for (kind <- Kind.All; point <- LogPoint.All) {
    val finish = finishAt(kind, recoveryInside(LogTable.Bronze, point))
    test(s"${kind.name}: a run that dies at $point of its commit to Silver ${finish.left}") {
      val cell = cellOf(kind)

      val dead = diesInside(cell, point)(inTheLogOf(silver(cell.source).uri))

      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
    }
  }

  // At a point of its commit to its quarantine: the rows of the batch are not in Silver, whether
  // the quarantine has those that it set apart or not.
  for (point <- LogPoint.All) {
    val finish = finishAt(Kind.Range, recoveryInside(LogTable.Quarantine, point))
    test(
      s"${Kind.Range.name}: a run that dies at $point of its commit to its quarantine ${finish.left}"
    ) {
      val cell = cellOf(Kind.Range)

      val dead = diesInside(cell, point)(inTheLogOf(silverQuarantine(cell.source).uri))

      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
    }
  }

  /**
   * A table of one source, made by a batch and then given another partitioning by the
   * configuration, with the state of the source in Silver reset: the next run makes the rows
   * again, in four commits (ADR-0028 §9, ADR-0035). The table is partitioned by what the
   * engine says of a source and is to be partitioned by its key, and Delta has no table say
   * the statistics of a column that it is partitioned by: so one commit has the table say
   * those of its key no longer, one writes every row of the table again with the partitioning
   * of now, under no transaction, one has the table say those of the column that it was
   * partitioned by, and then comes that of its rows.
   */
  private def repartitioning(): Cell = {
    val was = orders()
    toBronze(was, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(was))
    val of = orders(id = was.id.value, partitionBy = "[id]")
    actions.resetSilver(of, versionOf(of), asked) shouldBe a[OperatorActions.Outcome.Done]
    val had = Seq(("1", "10", false), ("2", "20", false))
    new Cell(
      of,
      seq = 2,
      toSilver(of, None, _),
      () => toSilver(of),
      () => (),
      (_, _) => had,
      () => toSilver(of),
      had,
      "amount",
      apart = 0
    )
  }

  private def partitioningOf(of: Source): Seq[String] =
    DeltaLog.forTable(spark, silver(of).uri).update().metadata.partitionColumns

  /** What the table of a source says that it keeps statistics of, as it names each column. */
  private def statisticsOf(of: Source): Seq[String] =
    TableShape
      .statisticsIn(DeltaLog.forTable(spark, silver(of).uri).update().metadata.configuration)
      .value

  /** The operation of each commit of the table of a source from a version on, in their order. */
  private def operationsFrom(of: Source, version: Long): Seq[String] =
    DeltaLog
      .forTable(spark, silver(of).uri)
      .getChanges(version)
      .map(_._2.collectFirst { case info: CommitInfo => info.operation }.value)
      .toSeq

  /** The changes of the table that the batch of such a rebuild records, whichever run made each. */
  private def changesOf(of: Source, first: Long): Vector[BatchTableChange] = {
    val table = of.targets.silver.value.table
    Vector(
      BatchTableChange(table, first + 1, TableChange.Statistics),
      BatchTableChange(table, first + 2, TableChange.Partitioning),
      BatchTableChange(table, first + 3, TableChange.Statistics)
    )
  }

  // The three commits before that of the rows are none of the batch: a run that dies in one of
  // them leaves a batch that its table does not have, whether the commit is durable or not, and
  // the next run makes what is left of them and then the batch, on the table as the one that
  // died left it. The table ends partitioned as the configuration says, saying the statistics
  // of the column that it was partitioned by and not of the one that it is, in four commits.
  for (commit <- BeforeItsRows; point <- LogPoint.All) {
    test(
      s"a rebuild that gives its table another partitioning: a run that dies at $point of " +
        s"${commit.name} ${Finish.Replayed.left}"
    ) {
      val cell = repartitioning()
      val first = versionAt(silver(cell.source))
      val durable = point != LogPoint.BeforeInsert

      val dead =
        diesInside(cell, point)(theCommit(silver(cell.source).uri, first + commit.version))

      // As the run that died left the table: with the partitioning of before until the commit
      // that writes every row again is durable, and saying no statistics of the column that it
      // is to be partitioned by once the first commit is.
      val repartitioned = commit.version > Repartitions.version ||
        (commit == Repartitions && durable)
      partitioningOf(cell.source) shouldBe
        (if (repartitioned) Seq("id") else Seq(EngineColumns.SourceId))

      val next = cell.next()
      assertFinished(cell, Finish.Replayed, dead, next, wentOn = false)
      partitioningOf(cell.source) shouldBe Seq("id")
      statisticsOf(cell.source) should contain(TableShape.statisticsName(EngineColumns.SourceId))
      statisticsOf(cell.source) should not contain TableShape.statisticsName("id")
      // Each of the four once, by the run that died or by the one after it.
      versionAt(silver(cell.source)) shouldBe first + 4
      operationsFrom(cell.source, first + 1) shouldBe
        Seq("SET TBLPROPERTIES", "WRITE", "SET TBLPROPERTIES", "WRITE")
      batchOf(cell.batch).tableChanges shouldBe Some(changesOf(cell.source, first))
      // The run that gave the table its partitioning says so: the one after, where the commit
      // of the one that died was not durable or it died before it.
      ingested(next).changed.repartitioned.isDefined shouldBe !repartitioned
    }
  }

  // The commit of its rows comes after the table has its partitioning and says its statistics:
  // it is as that of any rebuild of the table of one source.
  for (point <- LogPoint.All) {
    val finish = finishAt(Kind.Whole, recoveryInside(LogTable.Bronze, point))
    test(
      s"a rebuild that gives its table another partitioning: a run that dies at $point of the " +
        s"commit of its rows ${finish.left}"
    ) {
      val cell = repartitioning()
      val first = versionAt(silver(cell.source))

      val dead = diesInside(cell, point)(theCommit(silver(cell.source).uri, first + 4))

      partitioningOf(cell.source) shouldBe Seq("id")
      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
      partitioningOf(cell.source) shouldBe Seq("id")
      statisticsOf(cell.source) should contain(TableShape.statisticsName(EngineColumns.SourceId))
      statisticsOf(cell.source) should not contain TableShape.statisticsName("id")
      versionAt(silver(cell.source)) shouldBe first + 4
      operationsFrom(cell.source, first + 1) shouldBe
        Seq("SET TBLPROPERTIES", "WRITE", "SET TBLPROPERTIES", "WRITE")
      batchOf(cell.batch).tableChanges shouldBe Some(changesOf(cell.source, first))
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A rebuild that widens its table (P10.12 d)
  // ---------------------------------------------------------------------------------------------

  private val Widens = "a rebuild that widens its table of two sources"

  test(s"$Widens: a run reaches the ${OfAWidening.size} fault points of its column, in order") {
    val cell = widening()
    reaches(cell, OfAWidening)
    planOf(cell.source, cell.seq) shouldBe a[SilverPlan.Rebuild]
    wideningOf(cell.source) shouldBe Some("true")
    cell.others()
  }

  for (point <- OfAWidening) {
    val finish = finishAt(Kind.Shared, recoveryAt(point))
    test(s"$Widens: a run that dies at $point ${finish.left}") {
      diesAt(widening(), point, finish)
    }
    test(s"$Widens: a run whose lease is taken over at $point stops, and ${finish.taker}") {
      takenOverAt(widening(), point, finish)
    }
  }

  // The commit that turns type widening on is none of the batch: a run that dies in it leaves a
  // batch that its table does not have, whether the commit is durable or not, and the next run
  // makes the batch again, on the table as that commit left it. With the feature on and nothing
  // widened, no value changes.
  for (point <- LogPoint.All) {
    test(
      s"$Widens: a run that dies at $point of the commit that turns type widening on " +
        Finish.Replayed.left
    ) {
      val cell = widening()
      val first = versionAt(silver(cell.source))

      val dead = diesInside(cell, point)(theCommit(silver(cell.source).uri, first + 1))

      assertFinished(cell, Finish.Replayed, dead, cell.next(), wentOn = false)
      wideningOf(cell.source) shouldBe Some("true")
      // One commit that turned it on, of the run that died or of the one after it, and that of
      // the rows.
      versionAt(silver(cell.source)) shouldBe first + 2
    }
  }

  // The commit of its rows comes once the table has type widening on: it is as that of any
  // rebuild of a table of two sources.
  for (point <- LogPoint.All) {
    val finish = finishAt(Kind.Shared, recoveryInside(LogTable.Bronze, point))
    test(s"$Widens: a run that dies at $point of the commit of its rows ${finish.left}") {
      val cell = widening()
      val first = versionAt(silver(cell.source))

      val dead = diesInside(cell, point)(theCommit(silver(cell.source).uri, first + 2))

      wideningOf(cell.source) shouldBe Some("true")
      assertFinished(cell, finish, dead, cell.next(), wentOn = false)
      versionAt(silver(cell.source)) shouldBe first + 2
    }
  }
}

object SilverFaultMatrixSpec {

  /** A row of Silver, for a cell: its key, a value of it, and whether it is marked deleted. */
  type Row = (String, String, Boolean)

  /** A reconciliation sets no row apart: a key that cannot be typed is left out, and counted. */
  private val OfAReconciliation =
    FaultPoint.OfSilver.filterNot(_ == FaultPoint.AfterQuarantineWrite)

  /**
   * The kinds of batch of the matrix, each with the fault points that its run reaches.
   *
   * '''Nothing that a kind is made of is of `Kind`.''' A suite may name a kind before any suite
   * of its JVM has read `Kind.All`, as the matrix of a run that stages its rows does when it is
   * built: a kind made of a member of `Kind` would have `Kind` made while it is being made
   * itself, and `Kind.All` would hold it as null for as long as the JVM lives, which aborts this
   * suite where it is built after that one in the same JVM (`FaultMatrixKindsSpec`).
   */
  sealed abstract class Kind(val name: String, val points: Seq[FaultPoint])

  object Kind {

    /** The rebuild of a table that one source writes: an overwrite of the whole table. */
    case object Whole extends Kind("a rebuild of the table of one source", FaultPoint.OfSilver)

    /** The rebuild of the rows of a source in a table that another source writes too. */
    case object Shared extends Kind("a rebuild in a table of two sources", FaultPoint.OfSilver)

    case object Range extends Kind("a range", FaultPoint.OfSilver)

    /** A reconciliation, with the next reconciliation as the run after it. */
    case object Reconciled extends Kind("a reconciliation", OfAReconciliation)

    /** A reconciliation, with a run into Silver as the run after it. */
    case object ReconciledBeforeARun
        extends Kind("a reconciliation before a run into Silver", OfAReconciliation)

    val All: Seq[Kind] = Seq(Whole, Shared, Range, Reconciled, ReconciledBeforeARun)
  }

  /**
   * A commit of the rebuild that gives its table another partitioning which is none of its
   * rows, by how many versions after the table as the rebuild found it.
   */
  sealed abstract class BeforeTheRows(val name: String, val version: Int)

  case object SaysNoStatisticsOfItsKey
      extends BeforeTheRows(
        "the commit that has the table say no statistics of the column that it is to be " +
          "partitioned by",
        1
      )

  case object Repartitions extends BeforeTheRows("the commit that writes every row again", 2)

  case object SaysTheStatisticsOfWhatItWasPartitionedBy
      extends BeforeTheRows(
        "the commit that has the table say the statistics of the column that it was " +
          "partitioned by",
        3
      )

  val BeforeItsRows: Seq[BeforeTheRows] =
    Seq(SaysNoStatisticsOfItsKey, Repartitions, SaysTheStatisticsOfWhatItWasPartitionedBy)

  /** What the run after it does with the batch that a run left planned. */
  sealed abstract class Finish(val left: String, val taker: String)

  object Finish {

    case object Replayed extends Finish(Recovery.Replay.left, Recovery.Replay.taker)

    case object RolledForward extends Finish(Recovery.RollForward.left, Recovery.RollForward.taker)

    /** A reconciliation that is not written, by a run that reads no key of the source. */
    case object LeftToItsKind
        extends Finish(
          "leaves its batch to be given up by the run into Silver after it",
          "the run into Silver that took it gives the batch up"
        )
  }

  /**
   * What the oracle says of a batch, for a kind (`RecoveryOracle`; ADR-0028 §8): a run into
   * Silver gives up the reconciliation that it would have to run again, since it reads none of
   * the keys of the source.
   */
  def finishAt(kind: Kind, recovery: Recovery): Finish = (kind, recovery) match {
    case (Kind.ReconciledBeforeARun, Recovery.Replay) => Finish.LeftToItsKind
    case (_, Recovery.Replay) => Finish.Replayed
    case (_, Recovery.RollForward) => Finish.RolledForward
  }
}
