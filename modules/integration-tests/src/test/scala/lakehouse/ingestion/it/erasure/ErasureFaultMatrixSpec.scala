package lakehouse.ingestion.it.erasure

import lakehouse.ingestion.engine.ErasurePoint
import lakehouse.ingestion.it.support.Died
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The fault matrix of an erasure (ADR-0035; discovery §17, P12.4 g): each point that an erasure
 * reaches (`ErasurePoint`), and each point of the LogStore inside each of its commits, with a
 * fault there, and what comes after it. It is to an erasure what `VacuumFaultMatrixSpec` is to
 * a vacuum.
 *
 * '''What an erasure has of its own''' is that it commits in several tables, one after another,
 * under the leases of every sequence that writes them: one that dies has deleted from some and
 * not from the rest, and holds the leases of sequences that are not its own. Whatever it
 * deleted was to be deleted, and what is left is deleted by the next erasure of the same keys:
 * nothing is rolled back.
 *
 * '''The rows.''' A source with a table of Silver, whose erasure deletes from Silver, from
 * Bronze and from what Silver set apart, in that order, a commit in each.
 *
 * '''The columns.''' An erasure that dies at the point, and its leases run out. Then, in one of
 * two orders, the source goes on, into Bronze and into Silver, with the row of another person,
 * and the erasure is asked for again with the same keys. The one that died is ended as
 * abandoned, by whichever takes one of its leases over first; what it did in each table that it
 * had looked at is said by the next erasure, as the log of the table has it, once; the next
 * deletes from the tables that it left; no table has a row of the keys, and each has every
 * other row once; and no lease is held. The points of an erasure are with the source first,
 * and those inside a commit with the erasure first, which then finds a commit that its
 * LogStore had not published.
 *
 * An erasure whose keys or configuration are refused, one that waits for a lease and one that
 * shares its tables are in `ErasureSpec`; one that is killed is in `KilledErasureSpec`. The
 * leases of a run that died are made to run out in the database, as in the other matrices.
 */
final class ErasureFaultMatrixSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with ErasureSuite {

  import ErasureFaultMatrixSpec._
  import ErasureSuite._

  // At a point of its own.
  ErasurePoint.All.foreach { point =>
    val left = leftAt(point)
    test(s"an erasure that dies at $point ${left.said}") {
      val ours = threePeople()

      intercept[Died](erase(ours, Seq(Anna), hooks = erasingAt(point)(_ => throw new Died)))

      recovers(ours, deadErasureOf(ours), left, sourceFirst = true)
    }
  }

  // Inside its commit to each of its tables, at a point of the LogStore.
  for ((name, table) <- Tables.zipWithIndex; point <- LogPoint.All) {
    val left = leftInside(table, point)
    test(s"an erasure that dies at $point of its commit to $name ${left.said}") {
      val ours = threePeople()

      HookedLogStore.crashAt(point)(inTheLogOf(tablesOf(ours)(table).uri))
      try
        intercept[SimulatedCrash](erase(ours, Seq(Anna))).point shouldBe point
      finally HookedLogStore.disarm()

      recovers(ours, deadErasureOf(ours), left, sourceFirst = false)
    }
  }
}

object ErasureFaultMatrixSpec {
  import ErasureSuite._

  /** What an erasure that dies at a point of its own leaves. */
  def leftAt(point: ErasurePoint): Left = point match {
    // With the lease of Silver taken and not announced, as with every lease: no table looked at.
    case ErasurePoint.WithItsLeases | ErasurePoint.BeforeItsMarks | ErasurePoint.WithAWritersLease |
        ErasurePoint.BeforeItsDeletes =>
      Left(0, 0)
    case ErasurePoint.AfterSilver => Left(1, 1)
    case ErasurePoint.AfterBronze => Left(2, 2)
    case ErasurePoint.AfterItsDeletes => Left(3, 3)
  }

  /**
   * What an erasure that dies inside its commit to one of its tables leaves: the commit is in
   * the log of the table once the LogStore has its entry, published or not.
   *
   * @param table which of its tables, the first being 0
   */
  def leftInside(table: Int, point: LogPoint): Left = point match {
    case LogPoint.BeforeInsert => Left(table + 1, table)
    case _ => Left(table + 1, table + 1)
  }
}
