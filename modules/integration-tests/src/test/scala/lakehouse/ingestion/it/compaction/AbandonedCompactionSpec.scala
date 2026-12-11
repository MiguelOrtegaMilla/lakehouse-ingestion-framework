package lakehouse.ingestion.it.compaction

import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A compaction that ended halfway, and what the control plane says of it afterwards (discovery
 * §17, P11.8 f): a run that dies after its commit says nothing, and is marked `ABANDONED`, while
 * its table is compacted. The control plane and the table do not disagree about it for good: the
 * next compaction of the table looks for its commit in the log, and what it finds is recorded,
 * in a row of its own (`control.abandoned_compaction`), with the row of the run as it ended.
 *
 * A compaction dies here inside its commit, at a point of the LogStore, as a process that is
 * killed there (`CompactionSuite.diesAtItsCommit`): before its commit is durable, or once it is
 * published. Killed for real, in a process of its own, it is in `KilledCompactionSpec`.
 */
final class AbandonedCompactionSpec extends AnyFunSuite with Matchers with CompactionSuite {

  /** A source of files with three batches in its table of Bronze: three files. */
  private def threeFilesInBronze(): Source = {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    filesOf(bronze(orders)) shouldBe 3
    orders
  }

  /**
   * A compaction of `table` that takes its lease and dies before it looks at the table: its run
   * stays running, and its lease runs out.
   */
  private def diesBeforeItLooks(of: Source, layer: Layer, table: TableLocation): RunId = {
    val start = starting(of, layer).copy(
      kind = RunKind.Compact,
      compacts = Some(CompactedTable(SourceLayer.table(of, layer).value, leaseOf(table)))
    )
    LeasedRun.open(database, start, versionOf(of), timing, TakenAtItsWord).value.close()
    runsOut(leaseOf(table))
    start.id
  }

  /** Of how many compactions of a table that ended halfway the control plane says something. */
  private def saidOfThoseOf(table: TableLocation): Int = database
    .run { c =>
      query(
        c,
        "SELECT count(*)::text FROM control.abandoned_compaction found " +
          "JOIN control.ingestion_run run USING (run_id) WHERE run.compaction_lease_key = ?",
        leaseOf(table).value
      )
    }
    .head
    .head
    .toInt

  test(
    "a compaction that died after its commit is said by the next compaction of its table: " +
      "what it had compacted, as the log has it"
  ) {
    val orders = threeFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)

    // Its commit is published, and it dies before it says anything of it.
    val dead = diesAtItsCommit(LogPoint.AfterPublish, table)(compact(orders, Layer.Bronze))

    // The table is compacted, by a commit that says its run; and the control plane knows of it
    // only that it looked at the table, and from which version.
    filesOf(table) shouldBe 1
    compactionsIn(table).map(_._1) shouldBe Seq(before + 1)
    runOf(dead).compactionFrom shouldBe Some(before)
    saidOf(dead) shouldBe None

    val next = compacted(compact(orders, Layer.Bronze))

    // The next compaction took its lease over, and it is ended as abandoned, as it was: its
    // row says nothing of what it did.
    val record = runOf(dead)
    record.status shouldBe RunStatus.Abandoned
    record.compaction shouldBe None
    // What it had compacted is recorded, by the run that looked for its commit in the log.
    saidOf(dead).value shouldBe SaidOfTheDead(
      next.run.toString,
      Some(Compaction(whole = true, underLeases = false, None) -> ((before + 1, 3L, 1L)))
    )
    // And that run found nothing more to put together.
    next.compaction.value shouldBe Compaction(whole = true, underLeases = false, None)
    runOf(next.run).compactionFrom shouldBe Some(before + 1)
    versionAt(table) shouldBe before + 1

    // Said once: the compactions that come after look for it no more.
    compacted(compact(orders, Layer.Bronze))
    saidOfThoseOf(table) shouldBe 1
    saidOf(dead).value.by shouldBe next.run.toString
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "a compaction that died before its commit is found to have committed nothing, and one " +
      "that died before it looked at its table is not looked for"
  ) {
    val orders = threeFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)

    // One dies with nothing of its commit durable, and the next before it looks at the table.
    val dead = diesAtItsCommit(LogPoint.BeforeInsert, table)(compact(orders, Layer.Bronze))
    filesOf(table) shouldBe 3
    runOf(dead).compactionFrom shouldBe Some(before)
    val blind = diesBeforeItLooks(orders, Layer.Bronze, table)
    runOf(dead).status shouldBe RunStatus.Abandoned
    runOf(blind).compactionFrom shouldBe None
    // Nobody has looked for the commit of the first yet: the one that took its lease died.
    saidOf(dead) shouldBe None

    val next = compacted(compact(orders, Layer.Bronze))

    // The first is looked for, by the compaction that came after the two, and has no commit.
    saidOf(dead).value shouldBe SaidOfTheDead(next.run.toString, None)
    // The second looked at no table, and so committed nothing: nothing is said of it.
    runOf(blind).status shouldBe RunStatus.Abandoned
    saidOf(blind) shouldBe None
    saidOfThoseOf(table) shouldBe 1
    // And the compaction that looked compacts what neither did.
    val commit = next.compaction.value.commit.value
    (commit.version, commit.filesRemoved, commit.filesAdded) shouldBe ((before + 1, 3L, 1L))
    filesOf(table) shouldBe 1
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "a compaction that died after its commit is said even if the one that took its lease " +
      "died before it looked for it"
  ) {
    val orders = threeFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)

    // One dies with its commit published; the next takes its lease over, which ends it as
    // abandoned, and dies before it looks at the table; and so does one more.
    val dead = diesAtItsCommit(LogPoint.AfterPublish, table)(compact(orders, Layer.Bronze))
    val second = diesBeforeItLooks(orders, Layer.Bronze, table)
    val third = diesBeforeItLooks(orders, Layer.Bronze, table)
    Seq(dead, second, third).map(runOf(_).status) shouldBe
      Seq(RunStatus.Abandoned, RunStatus.Abandoned, RunStatus.Running)
    saidOf(dead) shouldBe None

    // The compaction that comes after took the lease of the third, and not that of the first:
    // it finds the first by what the control plane says of it, and not by whose lease it took.
    val next = compacted(compact(orders, Layer.Bronze))

    saidOf(dead).value shouldBe SaidOfTheDead(
      next.run.toString,
      Some(Compaction(whole = true, underLeases = false, None) -> ((before + 1, 3L, 1L)))
    )
    Seq(second, third).foreach { blind =>
      runOf(blind).status shouldBe RunStatus.Abandoned
      saidOf(blind) shouldBe None
    }
    next.compaction.value.commit shouldBe None
    filesOf(table) shouldBe 1
    assertLedger(orders)
  }

  test(
    "a compaction of Silver that died after its commit under the leases of its writers is " +
      "said as one that compacted under them, and its source goes on"
  ) {
    val ours = twoFilesInSilver()
    val table = silver(ours)
    val before = versionAt(table)

    // With no attempt with no lease, it takes the lease of its source at once, and dies with
    // its commit published.
    val dead = diesAtItsCommit(LogPoint.AfterPublish, table) {
      compactionsOn(attempts = 0).compact(ours, versionOf(ours), Layer.Silver)
    }
    filesOf(table, Some(ours)) shouldBe 1

    // Its source goes on, on the table as the compaction left it.
    toBronze(ours, "a3.csv", "id,amount\n1,11\n4,40\n", laterStill)
    ingested(toSilver(ours))
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30", "4" -> "40")

    // And the next compaction of the table says what the one that died had done: the partition
    // of its source, under the leases of its writers.
    val next = compacted(compact(ours, Layer.Silver))
    runOf(dead).status shouldBe RunStatus.Abandoned
    saidOf(dead).value shouldBe SaidOfTheDead(
      next.run.toString,
      Some(Compaction(whole = false, underLeases = true, None) -> ((before + 1, 2L, 1L)))
    )
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30", "4" -> "40")
  }
}
