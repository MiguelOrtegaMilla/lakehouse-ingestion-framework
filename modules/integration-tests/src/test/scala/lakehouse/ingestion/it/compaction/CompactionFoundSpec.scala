package lakehouse.ingestion.it.compaction

import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.CompactionPoint
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.it.support.CapturedLogs
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.apache.logging.log4j.Level
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A compaction that ended with no commit said, and what the control plane says of it afterwards
 * (discovery §17, P11.8 f; ADR-0033 §6): a run that dies after its commit says nothing, and is
 * marked `ABANDONED`, and one that fails after it says that it failed, and no commit, while
 * their table is compacted. The control plane and the table do not disagree about it for good:
 * the next compaction of the table looks for its commit in the log, and what it finds is
 * recorded, in a row of its own (`control.compaction_found`), with the row of the run as it
 * ended.
 *
 * A compaction dies here inside its commit, at a point of the LogStore, as a process that is
 * killed there (`CompactionSuite.diesAtItsCommit`): before its commit is durable, or once it is
 * published. Killed for real, in a process of its own, it is in `KilledCompactionSpec`. And one
 * fails at a point of its own, once its `OPTIMIZE` has ended, or before it.
 */
final class CompactionFoundSpec extends AnyFunSuite with Matchers with CompactionSuite {

  /** A source of files with three batches in its table of Bronze: three files. */
  private def threeFilesInBronze(): Source = {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    filesOf(bronze(orders)) shouldBe 3
    orders
  }

  /** Of how many compactions of a table that said no commit the control plane says something. */
  private def foundOfThoseOf(table: TableLocation): Int = database
    .run { c =>
      query(
        c,
        "SELECT count(*)::text FROM control.compaction_found found " +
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
    foundOf(dead) shouldBe None

    val next = compacted(compact(orders, Layer.Bronze))

    // The next compaction took its lease over, and it is ended as abandoned, as it was: its
    // row says nothing of what it did.
    val record = runOf(dead)
    record.status shouldBe RunStatus.Abandoned
    record.compaction shouldBe None
    // What it had compacted is recorded, by the run that looked for its commit in the log.
    foundOf(dead).value shouldBe Found(
      next.run.toString,
      Some(Compaction(whole = true, underLeases = false, None) -> ((before + 1, 3L, 1L)))
    )
    // And that run found nothing more to put together.
    next.compaction.value shouldBe Compaction(whole = true, underLeases = false, None)
    runOf(next.run).compactionFrom shouldBe Some(before + 1)
    versionAt(table) shouldBe before + 1

    // Said once: the compactions that come after look for it no more.
    compacted(compact(orders, Layer.Bronze))
    foundOfThoseOf(table) shouldBe 1
    foundOf(dead).value.by shouldBe next.run.toString
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "a compaction of a table says nothing of one of another table that ended halfway, which " +
      "the next compaction of that table says"
  ) {
    // Found by the mutants of P11.10 d: a compaction asks the control plane for those of its
    // own table alone, and no test held it to it.
    val ours = threeFilesInBronze()
    val theirs = threeFilesInBronze()
    val before = versionAt(bronze(theirs))

    // A compaction of their table dies once its commit is published, having looked at it; the
    // next takes its lease over and ends it as abandoned, and dies before it looks for it.
    val dead =
      diesAtItsCommit(LogPoint.AfterPublish, bronze(theirs))(compact(theirs, Layer.Bronze))
    diesBeforeItLooks(theirs, Layer.Bronze, bronze(theirs))
    runOf(dead).status shouldBe RunStatus.Abandoned
    foundOf(dead) shouldBe None

    // A compaction of our table compacts it, and says nothing of that one.
    val done = compacted(compact(ours, Layer.Bronze))
    done.compaction.value.commit.value.filesRemoved shouldBe 3L
    foundOf(dead) shouldBe None
    foundOfThoseOf(bronze(ours)) shouldBe 0

    // The next compaction of their table says it.
    val next = compacted(compact(theirs, Layer.Bronze))
    foundOf(dead).value shouldBe Found(
      next.run.toString,
      Some(Compaction(whole = true, underLeases = false, None) -> ((before + 1, 3L, 1L)))
    )
    rowsOf(ours).map(_._1) shouldBe Seq("1", "2", "3")
    rowsOf(theirs).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(ours)
    assertLedger(theirs)
  }

  test(
    "a compaction whose commit the log no longer keeps is said to be not known, and not to " +
      "have committed nothing"
  ) {
    // ADR-0033 §6, found in review (P11.10 c): what the log of a table no longer keeps is not
    // known, and what is written of it is written once.
    val orders = threeFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)

    // Its commit is published, and it dies before it says anything of it.
    val dead = diesAtItsCommit(LogPoint.AfterPublish, table)(compact(orders, Layer.Bronze))
    filesOf(table) shouldBe 1
    compactionsIn(table).map(_._1) shouldBe Seq(before + 1)

    // A batch more, forty days, and a checkpoint: the log lets the commit of the compaction go.
    toBronze(orders, "f4.csv", "id,name\n4,d\n", laterStill.plusSeconds(60))
    logCleanedUp(orders)
    compactionsIn(table) shouldBe empty

    val (next, logged) =
      CapturedLogs.under(classOf[Compactions].getName, Level.INFO) {
        compacted(compact(orders, Layer.Bronze))
      }

    // It is looked for, once, and nothing is found; with where the log was read from, which is
    // past the version after the one that it looked at its table from.
    foundOf(dead).value shouldBe Found(next.run.toString, None)
    asSuperuser { c =>
      query(
        c,
        "SELECT committed, coalesce(version::text, '-'), found_by_run::text, " +
          "compaction_from_version::text, found_from_version::text " +
          "FROM observability.compactions WHERE run_id = ?",
        dead.uuid
      )
    } shouldBe Seq(
      Seq("unknown", "-", next.run.toString, before.toString, (before + 2).toString)
    )
    val said = logged.map(_.message).filter(_.contains(s"the run $dead, a compaction"))
    said should have size 1
    said.head should include(
      "may have compacted it, and that is not known: the log of the table no longer keeps " +
        s"its commits before version ${before + 2}"
    )
    // And it is looked for no more.
    compacted(compact(orders, Layer.Bronze))
    foundOfThoseOf(table) shouldBe 1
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
    foundOf(dead) shouldBe None

    val next = compacted(compact(orders, Layer.Bronze))

    // The first is looked for, by the compaction that came after the two, and has no commit.
    foundOf(dead).value shouldBe Found(next.run.toString, None)
    // The second looked at no table, and so committed nothing: nothing is said of it.
    runOf(blind).status shouldBe RunStatus.Abandoned
    foundOf(blind) shouldBe None
    foundOfThoseOf(table) shouldBe 1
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
    foundOf(dead) shouldBe None

    // The compaction that comes after took the lease of the third, and not that of the first:
    // it finds the first by what the control plane says of it, and not by whose lease it took.
    val next = compacted(compact(orders, Layer.Bronze))

    foundOf(dead).value shouldBe Found(
      next.run.toString,
      Some(Compaction(whole = true, underLeases = false, None) -> ((before + 1, 3L, 1L)))
    )
    Seq(second, third).foreach { blind =>
      runOf(blind).status shouldBe RunStatus.Abandoned
      foundOf(blind) shouldBe None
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
    foundOf(dead).value shouldBe Found(
      next.run.toString,
      Some(Compaction(whole = false, underLeases = true, None) -> ((before + 1, 2L, 1L)))
    )
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30", "4" -> "40")
  }

  test(
    "a compaction that failed after its commit is said by the next compaction of its table, " +
      "as one that died after it is"
  ) {
    val orders = threeFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)
    val whole = Compaction(whole = true, underLeases = false, commit = None)

    // Its OPTIMIZE has ended, with its commit in the table, and what comes after fails it for
    // good: its run says that it failed, how it tried, and no commit, and gives its lease up.
    val failed = notCompacted(
      compactionsOn(hooks = compactingAt(CompactionPoint.AfterItsCommit) { _ =>
        throw RunFailedException.permanent("the log of the table could not be read")
      }).compact(orders, versionOf(orders), Layer.Bronze)
    )
    failed.failure shouldBe FailureClass.Permanent
    filesOf(table) shouldBe 1
    compactionsIn(table).map(_._1) shouldBe Seq(before + 1)
    val record = runOf(failed.run)
    record.status shouldBe RunStatus.Failed
    record.compaction shouldBe Some(whole)
    record.compactionFrom shouldBe Some(before)
    holderOf(table) shouldBe None
    foundOf(failed.run) shouldBe None

    val next = compacted(compact(orders, Layer.Bronze))

    // What it had compacted is recorded, by the run that looked for its commit in the log, and
    // its own row is as it ended: it failed, and that stands.
    foundOf(failed.run).value shouldBe
      Found(next.run.toString, Some(whole -> ((before + 1, 3L, 1L))))
    runOf(failed.run).compaction shouldBe Some(whole)
    runOf(failed.run).status shouldBe RunStatus.Failed
    next.compaction.value shouldBe whole
    // Said once: the compactions that come after look for it no more.
    compacted(compact(orders, Layer.Bronze))
    foundOfThoseOf(table) shouldBe 1
    foundOf(failed.run).value.by shouldBe next.run.toString
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }

  test(
    "a compaction that failed before its commit is found to have committed nothing, and one " +
      "that ended well is not looked for"
  ) {
    val ours = twoFilesInSilver()
    val table = silver(ours)
    val before = versionAt(table)
    val underLeases = Compaction(whole = false, underLeases = true, commit = None)

    // It holds the lease of its source, and fails for good before it compacts under it.
    val failed = notCompacted(
      compactionsOn(
        attempts = 0,
        hooks = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { _ =>
          throw RunFailedException.permanent("the table could not be read")
        }
      ).compact(ours, versionOf(ours), Layer.Silver)
    )
    failed.failure shouldBe FailureClass.Permanent
    runOf(failed.run).compaction shouldBe Some(underLeases)
    runOf(failed.run).compactionFrom shouldBe Some(before)
    filesOf(table, Some(ours)) shouldBe 2
    (holderOf(table), holderOfSilver(ours)) shouldBe ((None, None))

    // The next compaction looks for its commit, finds none, and compacts what it did not.
    val next = compacted(compact(ours, Layer.Silver))
    foundOf(failed.run).value shouldBe Found(next.run.toString, None)
    next.compaction.value.commit.value.filesRemoved shouldBe 2L
    // And that one ended well, and said what it did: the one after it looks for nothing of it.
    compacted(compact(ours, Layer.Silver))
    foundOf(next.run) shouldBe None
    foundOfThoseOf(table) shouldBe 1
    amountsOf(ours) shouldBe Seq("1" -> "10", "2" -> "20", "3" -> "30")
  }
}
