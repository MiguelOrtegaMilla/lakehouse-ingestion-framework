package lakehouse.ingestion.it.vacuum

import lakehouse.ingestion.core.config.{Source, TableLocation}
import scala.concurrent.duration._

import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, VacuumPoint}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.it.support.Died
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The fault matrix of a vacuum (ADR-0034; discovery §17, P12.3 e): each point that a vacuum
 * reaches (`VacuumPoint`), and each point of the LogStore inside each of its two commits, with
 * a fault there, and what comes after it. It is to a vacuum what `CompactionFaultMatrixSpec` is
 * to a compaction; a vacuum has no batch to finish, and what the next vacuum of its table
 * finishes is what the control plane says of the one that ended halfway.
 *
 * '''What a vacuum has of its own''' is that it deletes outside the log of its table, between
 * its two commits: one that dies at the second has deleted, and its table says only what it
 * was to delete. The next vacuum says that, and that how many it deleted is not known.
 *
 * '''The kinds''' are the tables that a vacuum is asked for: that of Bronze of a source, with
 * every point; and that of Silver and a quarantine, where a vacuum dies with its files deleted
 * and nothing said of it, which is the fault that no other writer of a table has. A vacuum
 * holds the lease of its table and no other, whatever its table.
 *
 * '''The columns.''' A vacuum that dies at the point. Its source goes on meanwhile, and takes a
 * batch more; the next vacuum of the table takes its lease over, says what the commits of the
 * one that died say, or that it made none, and deletes what is left. Each row is in the table
 * once, as a read of the table whole has them, and nothing is held. And a run of the source
 * that died with a batch halfway, written or not: no vacuum deletes anything until a run of
 * the source has ended it, and the vacuum after that deletes what the table has no longer,
 * and the file of the run that no commit names.
 *
 * A vacuum that fails and is tried again, one that the storage denies a delete, and one whose
 * lease is taken over are in `VacuumSpec`; one that is killed is in `KilledVacuumSpec`. The
 * lease of a run that died is made to run out in the database, as in the other matrices.
 */
final class VacuumFaultMatrixSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with VacuumSuite {

  import VacuumFaultMatrixSpec._

  private val muchLater = laterStill.plusSeconds(60)

  /** A table of a kind that has files no longer, old enough to be deleted, of a source of its own. */
  final private class Cell(val kind: Kind) {

    val source: Source = kind match {
      case Kind.Bronze => compactedInBronze()
      case Kind.Silver =>
        val ours = twoFilesInSilver()
        keeps(silver(ours))
        compacted(compact(ours, Layer.Silver)).compaction.value.commit.value.filesRemoved shouldBe 2
        ours
      case Kind.Quarantine =>
        val orders = fileSource(rejected = Some("0.9"))
        Seq("f1" -> anHourAgo, "f2" -> later, "f3" -> laterStill).zipWithIndex.foreach {
          case ((file, at), n) =>
            toBronze(orders, s"$file.csv", s"id,name\n$n,a\n9$n,b,one value too many\n", at)
        }
        keeps(quarantine(orders))
        compacted(compact(orders, Layer.Bronze, quarantine = true))
        orders
    }

    val table: TableLocation = kind match {
      case Kind.Bronze => bronze(source)
      case Kind.Silver => silver(source)
      case Kind.Quarantine => quarantine(source)
    }

    /** The files that the table has no longer, and that a vacuum is to delete. */
    val gone: Long = dataFilesIn(table).size - 1L
    oldEnough(table, gone)

    /** The version that the table has when a vacuum looks at it. */
    val before: Long = versionAt(table)

    def vacuum(hooks: FaultHooks = FaultHooks.Off): Vacuums.Outcome =
      vacuumsOn(hooks = hooks).vacuum(source, versionOf(source), kind.layer, kind.quarantine)

    /** The source takes a batch more: a row more in the table, and a file more. */
    def goesOn(): Unit = kind match {
      case Kind.Bronze => toBronze(source, "f4.csv", "id,name\n4,d\n", muchLater): Unit
      case Kind.Silver =>
        toBronze(source, "a3.csv", "id,amount\n4,40\n", laterStill)
        ingested(toSilver(source)): Unit
      case Kind.Quarantine =>
        toBronze(source, "f4.csv", "id,name\n4,a\n94,b,one value too many\n", muchLater): Unit
    }

    /** What the rows of the table say of themselves, each as many times as it is there. */
    def rows: Seq[String] = kind match {
      case Kind.Bronze => rowsOf(source).map(_._1)
      case Kind.Silver => amountsOf(source).map(_._1)
      case Kind.Quarantine => quarantinedOf(source).map(_._2)
    }

    /** What they are once the source has gone on. */
    def every: Seq[String] = kind match {
      case Kind.Bronze | Kind.Silver => Seq("1", "2", "3", "4")
      case Kind.Quarantine => Seq("f1.csv", "f2.csv", "f3.csv", "f4.csv")
    }
  }

  /**
   * What comes after a vacuum of a cell that ended halfway, with its lease run out: its source
   * goes on, and the next vacuum of the table takes the lease over, says what the one that died
   * left, as `left` has it, and deletes what there is to delete.
   */
  private def recovers(cell: Cell, dead: RunId, left: Left): Unit = {
    // What the one that died left on disk: every file, or those alone that the table has.
    dataFilesIn(cell.table) should have size (if (left.deleted) 1L else cell.gone + 1L)
    vacuumsIn(cell.table).map(_._2) shouldBe left.commits

    cell.goesOn()
    val next = vacuumed(cell.vacuum())

    // The run that died is ended as abandoned, and its row says nothing of what it did.
    val record = runOf(dead)
    (record.status, record.vacuum) shouldBe ((RunStatus.Abandoned, None))
    left match {
      case Left.NotLooked =>
        record.vacuumFrom shouldBe None
        vacuumFoundOf(dead) shouldBe None
      case looked =>
        record.vacuumFrom shouldBe Some(cell.before)
        vacuumFoundOf(dead) shouldBe Some(next.run -> looked.found(cell.gone))
    }
    // The next deletes what the one that died left: every file that the table has no longer,
    // or none; never the file of the batch that came after, which the table has.
    val did = next.vacuum.value
    val toDelete = if (left.deleted) 0L else cell.gone
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((toDelete, toDelete))
    vacuumsIn(cell.table).map(_._2) shouldBe left.commits ++ Seq("VACUUM START", "VACUUM END")
    // Once: the vacuum after it looks for nothing.
    val after = vacuumed(cell.vacuum())
    vacuumFoundOf(next.run) shouldBe None
    vacuumFoundOf(after.run) shouldBe None
    settled(cell)
  }

  /** The table of a cell has each row once, read from the files that it names, and nothing held. */
  private def settled(cell: Cell): Unit = {
    cell.rows shouldBe cell.every
    dataFilesIn(cell.table) should have size 2
    holderOf(cell.table) shouldBe None
    assertLedger(cell.source)
  }

  // At a point of its own: with its lease, with the table looked at, and with its VACUUM ended.
  VacuumPoint.All.foreach { point =>
    val left = leftAt(point)
    test(s"a vacuum of Bronze that dies at $point ${left.said}") {
      val cell = new Cell(Kind.Bronze)

      intercept[Died](cell.vacuum(vacuumingAt(point)(_ => throw new Died)))

      // As a process that died leaves it: its run running, and the lease of its table held.
      val dead = holderOf(cell.table).value
      runOf(dead).status shouldBe RunStatus.Running
      runsOut(leaseOf(cell.table))
      recovers(cell, dead, left)
    }
  }

  // Inside each of its two commits, at a point of the LogStore: that of its start, before it
  // deletes anything, and that of its end, once it has deleted.
  for (commit <- Seq(1, 2); point <- LogPoint.All) {
    val left = leftInside(commit, point)
    test(
      s"a vacuum of Bronze that dies at $point of the commit of its ${ofCommit(commit)} " +
        left.said
    ) {
      val cell = new Cell(Kind.Bronze)

      val dead = diesAtCommit(commit, point, cell.table)(cell.vacuum())

      recovers(cell, dead, left)
    }
  }

  // The fault that is of a vacuum alone, in the other tables that one is asked for.
  Seq(Kind.Silver, Kind.Quarantine).foreach { kind =>
    val left = leftInside(2, LogPoint.BeforeInsert)
    test(
      s"a vacuum of ${kind.name} that dies with its files deleted and no commit of its end " +
        left.said
    ) {
      val cell = new Cell(kind)
      val rows = cell.rows

      val dead = diesAtCommit(2, LogPoint.BeforeInsert, cell.table)(cell.vacuum())

      // What it deleted, no commit of the table names: its rows are read as they were.
      cell.rows shouldBe rows
      recovers(cell, dead, left)
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A run of the source that died with a batch halfway, and a vacuum before the run that
  // finishes it
  // ---------------------------------------------------------------------------------------------

  /**
   * A run of the source of a cell of Bronze has died with a batch halfway. For as long as no
   * run of the source has ended it, it is a run in flight that writes the table, whether its
   * lease has run out or not: no vacuum deletes anything. The run that finishes the batch ends
   * it, and the vacuum after that deletes what the table has no longer, and what the run that
   * died left that no commit names.
   *
   * @param orphans the files that the run that died wrote and that no commit names
   */
  private def keptUntilItsBatchIsFinished(cell: Cell, dead: RunId, orphans: Int): Unit = {
    val key = LeaseKey.of(cell.source.id, Layer.Bronze)
    runOf(dead).status shouldBe RunStatus.Running
    dataFilesIn(cell.table) should have size cell.gone + 2L
    // Its file is old enough for a VACUUM of Delta to delete it, where no commit names it.
    oldEnough(cell.table, cell.gone + orphans)
    inFlightFor(dead, Keeps - Margin + 500.millis)

    val held = keptBack(cell.vacuum())
    held.writer.run shouldBe dead
    // And with its lease run out: its run is not ended, and nothing says what its file is.
    runsOut(key)
    keptBack(cell.vacuum()).writer.run shouldBe dead
    vacuumsIn(cell.table) shouldBe empty
    dataFilesIn(cell.table) should have size cell.gone + 2L

    // The next run of the source takes its lease, ends it, and finishes its batch: with its
    // rows written again, or with those that the table has of it.
    launch(cell.source, service(at = muchLater.plusSeconds(3600))) match {
      case _: Outcome.Ingested | _: Outcome.RolledForward => ()
      case other => fail(s"the batch was not finished: $other")
    }
    runOf(dead).status shouldBe RunStatus.Abandoned
    cell.rows shouldBe cell.every

    val next = vacuumed(cell.vacuum())
    next.vacuum.value.end.value.filesDeleted shouldBe cell.gone + orphans
    settled(cell)
  }

  /** The run that holds the lease of the source of a cell, into Bronze. */
  private def writerOf(cell: Cell): RunId =
    database
      .run(Leases.find(_, LeaseKey.of(cell.source.id, Layer.Bronze)))
      .flatMap(_.holder)
      .value
      .run

  test(
    "a run into Bronze that died with its file written and no commit keeps every vacuum from " +
      "deleting until a run of its source has finished its batch, and its file is deleted then"
  ) {
    val cell = new Cell(Kind.Bronze)
    drop(cell.source, "f4.csv", "id,name\n4,d\n", muchLater)

    HookedLogStore.crashAt(LogPoint.BeforeInsert)(inTheLogOf(cell.table.uri))
    try
      intercept[SimulatedCrash] {
        launch(cell.source, service(at = muchLater.plusSeconds(3600)))
      }.point shouldBe LogPoint.BeforeInsert
    finally HookedLogStore.disarm()

    val dead = writerOf(cell)
    cell.rows shouldBe Seq("1", "2", "3")
    keptUntilItsBatchIsFinished(cell, dead, orphans = 1)
  }

  test(
    "a run into Bronze that died with its rows committed and its batch not keeps every vacuum " +
      "from deleting until a run of its source has finished its batch"
  ) {
    val cell = new Cell(Kind.Bronze)
    drop(cell.source, "f4.csv", "id,name\n4,d\n", muchLater)

    val hooks = hookAt(FaultPoint.AfterBronzeCommit)(_ => throw new Died)
    intercept[Died](launch(cell.source, service(hooks, at = muchLater.plusSeconds(3600))))

    val dead = writerOf(cell)
    cell.rows shouldBe cell.every
    keptUntilItsBatchIsFinished(cell, dead, orphans = 0)
  }
}

object VacuumFaultMatrixSpec {

  /** A table that a vacuum is asked for. */
  sealed abstract class Kind(val name: String, val layer: Layer, val quarantine: Boolean)

  object Kind {
    case object Bronze extends Kind("Bronze", Layer.Bronze, quarantine = false)
    case object Silver extends Kind("Silver", Layer.Silver, quarantine = false)
    case object Quarantine extends Kind("a quarantine", Layer.Bronze, quarantine = true)
  }

  /**
   * What a vacuum that ended halfway left, for the next vacuum of its table to find.
   *
   * @param commits the commits of it that the log of its table has, by their operation
   * @param deleted whether it had deleted what it was to delete
   */
  sealed abstract class Left(val said: String, val commits: Seq[String], val deleted: Boolean) {

    /** What the next vacuum writes that it found of it, for a table with `gone` files to delete. */
    def found(gone: Long): Option[FoundCommits] = commits.size match {
      case 0 => None
      case 1 => Some(FoundCommits(gone, None, None))
      case _ => Some(FoundCommits(gone, Some(gone), Some(true)))
    }
  }

  object Left {

    /** It had not looked at its table: it made no commit, and nobody looks for one of its. */
    case object NotLooked
        extends Left("is not looked for, having looked at no table", Nil, deleted = false)

    /** It had looked at its table, and no commit of it is in the log. */
    case object Nothing
        extends Left("is found to have made no commit, and deleted nothing", Nil, deleted = false)

    /** The commit of its start is in the log, and it had deleted nothing. */
    case object Started
        extends Left(
          "is said by the next, which deletes what it was to delete",
          Seq("VACUUM START"),
          deleted = false
        )

    /** The commit of its start is in the log, that of its end is not, and it had deleted. */
    case object Deleted
        extends Left(
          "is said by the next with what it was to delete, which finds nothing left",
          Seq("VACUUM START"),
          deleted = true
        )

    /**
     * Both its commits are in the log, and that of its end says that it failed: its delete was
     * stopped, and Delta commits its end whether it deleted or not. It had deleted nothing.
     */
    case object Stopped
        extends Left(
          "is said by the next with a commit of its end that says that it failed",
          Seq("VACUUM START", "VACUUM END"),
          deleted = false
        ) {
      override def found(gone: Long): Option[FoundCommits] =
        Some(FoundCommits(gone, Some(0), Some(false)))
    }

    /** Both its commits are in the log. */
    case object Ended
        extends Left(
          "is said by the next with what both its commits say",
          Seq("VACUUM START", "VACUUM END"),
          deleted = true
        )
  }

  /** What a vacuum that dies at a point of its own leaves. */
  def leftAt(point: VacuumPoint): Left = point match {
    case VacuumPoint.WithItsLease => Left.NotLooked
    // With the states of its table saved, which is no commit of a vacuum, and nothing looked for.
    case VacuumPoint.AfterItsStates => Left.NotLooked
    case VacuumPoint.BeforeItsVacuum => Left.Nothing
    case VacuumPoint.AfterItsVacuum => Left.Ended
    case VacuumPoint.AfterItsLog => Left.Ended
  }

  /**
   * What a vacuum that dies at a point of the LogStore inside one of its commits leaves: a
   * commit that is durable is one, published or not, and a reader of the table publishes it.
   *
   * @param commit the first, of its start, or the second, of its end
   */
  def leftInside(commit: Int, point: LogPoint): Left = (commit, point) match {
    case (1, LogPoint.BeforeInsert) => Left.Nothing
    case (1, _) => Left.Started
    case (_, LogPoint.BeforeInsert) => Left.Deleted
    case _ => Left.Ended
  }

  def ofCommit(commit: Int): String = if (commit == 1) "start" else "end"
}
