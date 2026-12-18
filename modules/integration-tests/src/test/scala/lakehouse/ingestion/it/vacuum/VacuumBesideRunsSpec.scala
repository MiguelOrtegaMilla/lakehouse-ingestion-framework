package lakehouse.ingestion.it.vacuum

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Try

import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{FaultPoint, RunJobs}
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.engine.silver.SilverPlan
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.it.support.HeldTasks
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A vacuum beside the runs of the sources of its table (ADR-0034; discovery §17, P12.3 e): the
 * run of Silver whose files of Bronze it deletes under its read, the run into Bronze that
 * keeps it from deleting, and the runs into Bronze that commit under its commits and between
 * them, which keep nothing from it and lose nothing to it.
 *
 * Each run is held at a point of wait, and nothing of it goes on while the vacuum runs: a run
 * of Silver in the tasks of the job that reads its rows (`HeldTasks`), and a run into Bronze at
 * the commit of its rows, with its file written (`HookedLogStore`). No test waits for a run to
 * be slow.
 */
final class VacuumBesideRunsSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with VacuumSuite {

  test(
    "a vacuum of Bronze that deletes the files of a range between the read of a batch of " +
      "Silver and its rows is a conflict: the run tries again and gives the batch up, and the " +
      "next reads the table whole"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n2,20\n", later)
    toBronze(source, "c.csv", "id,amount\n3,30\n", laterStill)
    // The compaction takes away the files that the range of the next batch of Silver reads as
    // change data. They are on disk, and the table keeps them for a week, as any does that says
    // nothing else: the batch is planned as a range, whatever the time that this takes.
    compacted(compact(source, Layer.Bronze)).compaction.value.commit.value.filesRemoved shouldBe 3

    // A task of the run is held from the moment its batch is planned: the first that starts,
    // which is of its read, once the read has found every file of its range on disk. One, and
    // no more: the vacuum has the other thread of the session for its jobs.
    val hold = new AtomicReference[HeldTasks.Hold]
    val running = Future {
      toSilver(
        source,
        hooks = hookAt(FaultPoint.AfterPlan) { batch =>
          if (hold.get == null)
            hold.set(HeldTasks.hold(RunJobs.TagPrefix + batch.plannedBy, tasks = 1))
        }
      )
    }(ExecutionContext.global)
    val outcome =
      try {
        eventually("the batch of Silver is planned")(hold.get != null)
        withClue("no task of the run of Silver waited: ") {
          hold.get.awaitHeld(1.minute) shouldBe true
        }
        planOf(source, 2) shouldBe a[SilverPlan.Range]
        // Whoever owns the table has it keep its files for seconds, and it is vacuumed once
        // they are that old: by the engine, by the time that the table says and by no other.
        // No run in flight writes the table of Bronze, and nothing keeps it from deleting.
        keeps(bronze(source))
        oldEnough(bronze(source), files = 3)
        vacuumed(
          vacuumElsewhere(source, Layer.Bronze)
        ).vacuum.value.end.value.filesDeleted shouldBe 3
        hold.get.letGo()
        Await.result(running, 2.minutes)
      } finally Option(hold.get).foreach(_.letGo())

    // The read failed at a file that the table no longer has and that is gone: a conflict,
    // which the run counts and tried again once, and the read of that attempt gave the batch up.
    val gave = outcome match {
      case given: Outcome.GivenUp => given
      case other => fail(s"the batch was not given up: $other")
    }
    gave.reason should include("can no longer be read so: ")
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"))
    val record = runOf(gave.run)
    withClue(s"${record.counts}: ")(record.counts.writeConflicts shouldBe Some(1))
    record.status shouldBe RunStatus.Failed
    amountsOf(source) shouldBe Seq("1" -> "10")

    // The next plan reads the table whole, and says why: Silver has every row of Bronze.
    ingested(toSilver(source))
    planOf(source, 3) match {
      case rebuild: SilverPlan.Rebuild => rebuild.why should not be empty
      case other => fail(s"the batch after it is no rebuild: $other")
    }
    statuses(source) shouldBe Seq((1L, "COMMITTED"), (2L, "ABANDONED"), (3L, "COMMITTED"))
    amountsOf(source) shouldBe Seq("1" -> "10", "2" -> "20", "3" -> "30")
    // And the vacuum after it has nothing to delete in Bronze, with Silver as it is.
    vacuumed(vacuum(source, Layer.Bronze)).message should include("found nothing to delete")
    amountsOf(source) shouldBe Seq("1" -> "10", "2" -> "20", "3" -> "30")
  }

  test(
    "a vacuum deletes nothing while a run into Bronze is at its commit with a file older than " +
      "the table keeps one for, which a VACUUM would delete; the run commits, and its rows " +
      "are read"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val kept = new AtomicReference[Vacuums.Outcome]

    // The run has written the file of its rows, and no commit names it: it is held there until
    // the file is older than the table keeps one for.
    val (written, held) = underItsCommits(table) { _ =>
      val writer = database
        .run(Leases.find(_, LeaseKey.of(orders.id, Layer.Bronze)))
        .flatMap(_.holder)
        .value
        .run
      dataFilesIn(table) should have size 5
      // What Delta would delete now, the file of the run among them: the three that the
      // compaction took away, and the one that no commit names.
      oldEnough(table, files = 4)
      inFlightFor(writer, Keeps - Margin + 500.millis)
      kept.set(vacuumElsewhere(orders, Layer.Bronze))
      writer
    } {
      drop(orders, "f4.csv", "id,name\n4,d\n", laterStill.plusSeconds(60))
      ingested(launch(orders, service(at = laterStill.plusSeconds(3660))))
    }

    // What was asked at the commit held, and the run that it was the commit of.
    held.loneElement.get shouldBe written.run
    // It deleted nothing, and says the run: every file is where it was, that of the run too.
    val back = keptBack(kept.get)
    back.writer.run shouldBe written.run
    (back.writer.source, back.writer.kind) shouldBe ((orders.id, RunKind.Regular))
    vacuumsIn(table) shouldBe empty
    dataFilesIn(table) should have size 5
    runOf(back.run).keptFor shouldBe Some(written.run)
    // The commit of the run names a file that is there: its rows are read.
    spark.read.format("delta").load(table.uri).count() shouldBe 4
    assertLedger(orders)

    // Once the run has ended, the vacuum deletes what the table has no longer, and no more.
    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 3
    dataFilesIn(table) should have size 2
    spark.read.format("delta").load(table.uri).count() shouldBe 4
    assertLedger(orders)
  }

  test(
    "a run into Bronze that takes the version that the commit of the start of a vacuum was to " +
      "take keeps nothing from it: the vacuum commits after it, counts it, and deletes"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)

    val (done, loads) = underItsCommits(table) { _ =>
      ingested(bronzeElsewhere(orders, "f4.csv", "id,name\n4,d\n", laterStill.plusSeconds(60)))
    }(vacuumed(vacuum(orders, Layer.Bronze)))

    loads.loneElement.isSuccess shouldBe true
    // The run took the version: the commits of the vacuum are the two after it.
    val did = done.vacuum.value
    val loaded = loads.loneElement.get.outputs.loneElement.version.value
    (did.start.value.version, did.end.value.version) shouldBe ((loaded + 1, loaded + 2))
    runOf(done.run).counts.commitContention shouldBe Some(1)
    // It deleted what the table had no longer when it looked, and the file of the run is there.
    did.end.value.filesDeleted shouldBe 3
    dataFilesIn(table) should have size 2
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3", "4")
    assertLedger(orders)
  }

  test(
    "a run into Bronze that writes and commits between the two commits of a vacuum loses " +
      "nothing: the vacuum deletes what it had listed, and no file that came after"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val loaded = new AtomicReference[Try[Outcome.Ingested]]

    // The commit of the start of the vacuum is published: it has listed what it is to delete,
    // and has deleted nothing. The run writes its file and commits it there.
    HookedLogStore.runAt(LogPoint.AfterPublish, 1)(inTheLogOf(table.uri)) { _ =>
      if (loaded.get == null)
        loaded.set(
          Try(
            ingested(
              bronzeElsewhere(orders, "f4.csv", "id,name\n4,d\n", laterStill.plusSeconds(60))
            )
          )
        )
    }
    val done =
      try vacuumed(vacuum(orders, Layer.Bronze))
      finally HookedLogStore.disarm()

    val did = done.vacuum.value
    // Between the two: the version of the run is the one after the start of the vacuum.
    loaded.get.get.outputs.loneElement.version.value shouldBe did.start.value.version + 1
    did.end.value.version shouldBe did.start.value.version + 2
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((3L, 3L))
    dataFilesIn(table) should have size 2
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3", "4")
    assertLedger(orders)
  }
}
