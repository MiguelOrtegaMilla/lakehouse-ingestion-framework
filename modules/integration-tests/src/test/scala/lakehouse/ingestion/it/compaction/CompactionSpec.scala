package lakehouse.ingestion.it.compaction

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{Profile, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{FaultPoint, RunEnded}
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.delta.CommitMetadata
import lakehouse.ingestion.it.support.CapturedLogs
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The compaction of a table beside the runs that write it, for real (discovery §17, P11.8;
 * ADR-0031, ADR-0033 §5): a run of its own under the lease of its table, whose commit says its
 * run and is held to its epoch, and which a write of what it compacts fails, and fails.
 *
 * The other writer commits at the commit of the one that is looked at, at a hook of the
 * LogStore (`CompactionSuite`).
 *
 * Every test of a source that was run into Silver ends with the ledger of that sequence
 * (`SilverRunsSuite`): a compaction changes nothing of what the control plane and a table say of
 * each other.
 */
final class CompactionSpec extends AnyFunSuite with Matchers with LoneElement with CompactionSuite {

  // ---------------------------------------------------------------------------------------------
  // What a compaction does
  // ---------------------------------------------------------------------------------------------

  test(
    "a compaction of Silver writes the files of the partition of its source again as one, in " +
      "a commit that says its run, and those of no other source"
  ) {
    val theirs = orders()
    val shared = Some(theirs.targets.silver.value.table.value)
    val ours = orders(silverTable = shared)
    toBronze(theirs, "t1.csv", "id,amount\n7,70\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a1.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(ours, others = Seq(theirs.id)))
    toBronze(theirs, "t2.csv", "id,amount\n8,80\n", later)
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a2.csv", "id,amount\n3,30\n", later)
    ingested(toSilver(ours, others = Seq(theirs.id)))
    val table = silver(ours)
    (filesOf(table, Some(ours)), filesOf(table, Some(theirs))) shouldBe ((2, 2))
    val (oursBefore, theirsBefore) = (silverRows(ours), silverRows(theirs))
    val before = versionAt(table)

    val done = compacted(compact(ours, Layer.Silver))

    // The partition of the source that asked, and of no other (ADR-0031 §1).
    (filesOf(table, Some(ours)), filesOf(table, Some(theirs))) shouldBe ((1, 2))
    (silverRows(ours), silverRows(theirs)) shouldBe ((oursBefore, theirsBefore))
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Compaction(whole = false, underLeases = false, Some(commit))
    (commit.version, commit.filesRemoved, commit.filesAdded) shouldBe ((before + 1, 2L, 1L))
    commit.bytesRemoved should be > 0L
    commit.bytesAdded should be > 0L
    done.message should include(s"compacted the partition of ${ours.id} in")
    done.message should include("2 files")
    // Its commit says its run and that it is a compaction, and is of no batch.
    compactionsIn(table) shouldBe Seq(
      (before + 1) -> Some(
        CommitMetadata.compaction(
          done.run,
          ours.id,
          TxnAppId.of(ours.id, Layer.Silver),
          whole = false,
          underLeases = false
        )
      )
    )

    // A run of its own kind, of its source and layer, with no batch, which says what it did.
    val record = runOf(done.run)
    record.start.kind shouldBe RunKind.Compact
    record.status shouldBe RunStatus.Succeeded
    record.txnAppId shouldBe TxnAppId.of(ours.id, Layer.Silver)
    record.batch shouldBe None
    record.start.compacts.value shouldBe
      CompactedTable(ours.targets.silver.value.table, leaseOf(table))
    record.compaction shouldBe done.compaction
    record.counts.writeConflicts shouldBe None
    // No other writer took a version of the table from its commit: it is counted, as none.
    record.counts.commitContention shouldBe Some(0)
    // Its lease is given up, and the leases of the runs of the sources were never asked for.
    holderOf(table) shouldBe None
    holderOfSilver(ours) shouldBe None

    // Asked again, it finds nothing to put together, and commits nothing.
    val again = compacted(compact(ours, Layer.Silver))
    again.compaction.value shouldBe Compaction(whole = false, underLeases = false, None)
    again.message should include("found nothing to put together")
    versionAt(table) shouldBe before + 1
    // And the other source of the table asks for its own partition.
    compacted(compact(theirs, Layer.Silver)).compaction.value.commit.value.filesRemoved shouldBe 2L
    (filesOf(table, Some(ours)), filesOf(table, Some(theirs))) shouldBe ((1, 1))
    silverRows(theirs) shouldBe theirsBefore
  }

  test(
    "a compaction of Bronze writes again the files that keep the statistics of a column that " +
      "came to be of a person"
  ) {
    // The least and greatest values of a file are in the log for as long as the file is of the
    // table. A column that its source comes to say is of a person is taken out of what the
    // table keeps them of by the batch after, and the files of before keep theirs: a
    // compaction writes them again, with what the table says by then.
    def kept(of: Source): Seq[String] =
      DeltaLog.forTable(spark, bronze(of).uri).update().allFiles.collect().toSeq.map(_.stats)
    val source = orders(columns = "amount: { statistics: true }")
    toBronze(source, "f1.csv", "id,amount\n1,10\n")
    toBronze(source, "f2.csv", "id,amount\n2,20\n", later)
    val personal = orders(id = source.id.value, columns = "amount: { pii: salary }")
    toBronze(personal, "f3.csv", "id,amount\n3,30\n", laterStill)
    kept(personal).count(_.contains("\"amount\"")) shouldBe 2

    compacted(
      compact(personal, Layer.Bronze)
    ).compaction.value.commit.value.filesRemoved shouldBe 3L

    val now = kept(personal).loneElement
    now should (include("\"id\"") and not include "\"amount\"")
    // A file that is alone in what is compacted is not written again: the compaction after it
    // finds nothing to put together.
    compacted(compact(personal, Layer.Bronze)).compaction.value.commit shouldBe None
  }

  test("a table that is not partitioned by its source is compacted whole") {
    // A table of Silver that one source writes, partitioned as that source likes: not at all.
    val ours = orders(partitionBy = "[]")
    toBronze(ours, "a1.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(ours))
    toBronze(ours, "a2.csv", "id,amount\n3,30\n", later)
    ingested(toSilver(ours))
    filesOf(silver(ours)) shouldBe 2
    val before = amountsOf(ours)

    val done = compacted(compact(ours, Layer.Silver))

    done.compaction.value.whole shouldBe true
    done.compaction.value.commit.value.filesRemoved shouldBe 2L
    done.message should include(s"compacted the table ${ours.targets.silver.value.table}")
    filesOf(silver(ours)) shouldBe 1
    amountsOf(ours) shouldBe before

    // And so is its table of Bronze, which is never partitioned by it.
    filesOf(bronze(ours)) shouldBe 2
    val ofBronze = compacted(compact(ours, Layer.Bronze))
    ofBronze.compaction.value.whole shouldBe true
    runOf(ofBronze.run).txnAppId shouldBe TxnAppId.of(ours.id, Layer.Bronze)
    filesOf(bronze(ours)) shouldBe 1
    rowsOf(ours).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(ours)
  }

  test(
    "a table that is not there yet, or that has one file, has nothing to compact: it ends well"
  ) {
    val orders = fileSource()

    val none = compacted(compact(orders, Layer.Bronze))
    none.compaction shouldBe None
    none.message should include(s"found no table at ${bronze(orders).uri}")
    runOf(none.run).status shouldBe RunStatus.Succeeded
    runOf(none.run).compaction shouldBe None
    // No record of it was ever set apart: it has no quarantine.
    compacted(compact(orders, Layer.Bronze, quarantine = true)).compaction shouldBe None
    isThere(bronze(orders)) shouldBe false
    isThere(quarantine(orders)) shouldBe false

    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    val one = compacted(compact(orders, Layer.Bronze))
    one.compaction.value shouldBe Compaction(whole = true, underLeases = false, None)
    tableVersion(orders) shouldBe rowsAt(orders, 1)
    assertLedger(orders)
  }

  test(
    "the quarantine of a source is compacted as a table of Bronze is, under a lease of its own"
  ) {
    val orders = fileSource(rejected = Some("0.9"))
    Seq("f1" -> anHourAgo, "f2" -> later, "f3" -> laterStill).zipWithIndex.foreach {
      case ((file, at), n) =>
        toBronze(orders, s"$file.csv", s"id,name\n$n,a\n9$n,b,one value too many\n", at)
    }
    (filesOf(quarantine(orders)), filesOf(bronze(orders))) shouldBe ((3, 3))
    val before = quarantinedOf(orders)
    before should have size 3

    val done = compacted(compact(orders, Layer.Bronze, quarantine = true))

    // ADR-0033 §5: whole, with no lease of a writer, and the table of the source as it was.
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Compaction(whole = true, underLeases = false, Some(commit))
    (commit.filesRemoved, commit.filesAdded) shouldBe ((3L, 1L))
    (filesOf(quarantine(orders)), filesOf(bronze(orders))) shouldBe ((1, 3))
    quarantinedOf(orders) shouldBe before
    // What tells it from a compaction of the table of the source is the table that its run says.
    val record = runOf(done.run)
    record.start.compacts.value shouldBe
      CompactedTable(quarantineTable(orders), leaseOf(quarantine(orders)))
    record.txnAppId shouldBe TxnAppId.of(orders.id, Layer.Bronze)
    leaseOf(quarantine(orders)) should not be leaseOf(bronze(orders))
    done.message should include(s"compacted the table ${quarantineTable(orders)}")

    // A batch after it sets its records apart as before, beside those that were put together.
    toBronze(
      orders,
      "f4.csv",
      "id,name\n4,a\n94,b,one value too many\n",
      laterStill.plusSeconds(60)
    )
    quarantinedOf(orders) should have size 4
    assertLedger(orders)
  }

  // ---------------------------------------------------------------------------------------------
  // Beside the runs of its sources
  // ---------------------------------------------------------------------------------------------

  test(
    "a table of Bronze that a source appends to under its compaction has each row once, and " +
      "the range that Silver reads with the compaction inside it too"
  ) {
    val ours = orders()
    // Another source of the same table of Bronze: a fan-in (ADR-0010 §3).
    val theirs = fileSource(table = Some(ours.targets.bronze.table.value))
    toBronze(ours, "a1.csv", "id,amount\n1,10\n")
    ingested(toSilver(ours))
    toBronze(theirs, "t1.csv", "id,amount\n7,70\n")
    toBronze(ours, "a2.csv", "id,amount\n2,20\n", later)
    filesOf(bronze(ours)) shouldBe 3

    val (outcome, others) = underItsCommits(bronze(ours)) { _ =>
      bronzeElsewhere(theirs, "t2.csv", "id,amount\n8,80\n", later)
    }(compact(ours, Layer.Bronze))

    // The append was committed under the compaction, and neither failed the other: an append
    // takes no file away (ADR-0031 §2). The compaction holds no lease of a writer.
    val appended = ingested(others.loneElement.get)
    val done = compacted(outcome)
    val commit = done.compaction.value.commit.value
    (commit.filesRemoved, commit.filesAdded) shouldBe ((3L, 1L))
    commit.version shouldBe appended.outputs.loneElement.version.value + 1
    runOf(done.run).counts.writeConflicts shouldBe None
    runOf(done.run).counts.retries shouldBe None
    // Its commit found the version that it had read the table at taken by the append, and took
    // the next: the run counts that version, as any run counts those that it lost.
    runOf(done.run).counts.commitContention shouldBe Some(1)
    filesOf(bronze(ours)) shouldBe 2
    rowsOf(ours).map(_._1) shouldBe Seq("1", "2", "7", "8")

    // Silver reads its range of Bronze, the compaction in the middle of it, each row once, and
    // its counts agree with what the log of Bronze says (ADR-0032).
    ingested(toSilver(ours))
    amountsOf(ours) shouldBe Seq("1" -> "10", "2" -> "20")
    assertLedger(ours)
    assertLedger(theirs)
  }

  test(
    "a compaction that commits in the middle of a batch of its source ends well, and is none " +
      "of the commits of that batch"
  ) {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    drop(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    var compaction = Option.empty[Compactions.Outcome]

    // The batch is planned and read, and not written: the compaction runs whole there.
    val written = ingested(
      launch(
        orders,
        service(
          hooks = hookAt(FaultPoint.AfterCounts) { _ =>
            compaction = Some(compactElsewhere(orders, Layer.Bronze))
          },
          at = laterStill.plusSeconds(3600)
        )
      )
    )

    // It ended as succeeded with a batch of the sequence that it is seen beside planned: the
    // batch is of the run that planned it, whose lease the compaction never held.
    val done = compacted(compaction.value)
    val commit = done.compaction.value.commit.value
    commit.filesRemoved shouldBe 2L
    runOf(done.run).status shouldBe RunStatus.Succeeded
    // The batch was written after it, and does not take the compaction for a commit that
    // changed its table for it, nor for its own.
    written.outputs.loneElement.version shouldBe Some(commit.version + 1)
    batchOf(written.batch).tableChanges shouldBe None
    runOf(written.run).counts.rowsWritten shouldBe Some(1L)
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    filesOf(bronze(orders)) shouldBe 2
    assertLedger(orders)
  }

  test("a run into Silver that a compaction commits under is tried again, and commits once") {
    val ours = twoFilesInSilver()
    // Its next batch changes a key that Silver has: its merge takes a file of the partition away.
    toBronze(ours, "a3.csv", "id,amount\n1,11\n", laterStill)

    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      compactElsewhere(ours, Layer.Silver)
    }(toSilver(ours))

    // The compaction put the two files together under the first attempt of the merge, which
    // had read them: Delta failed the merge, its run tried it again within its budget
    // (ADR-0022), on the table as it was then, and committed its batch once.
    val compaction = compacted(others.loneElement.get).compaction.value.commit.value
    compaction.filesRemoved shouldBe 2L
    val done = ingested(outcome)
    val counts = runOf(done.run).counts
    counts.writeConflicts shouldBe Some(1)
    counts.retries shouldBe None
    done.outputs.find(_.table == ours.targets.silver.value.table).value.version shouldBe
      Some(compaction.version + 1)
    statuses(ours) shouldBe Seq((1L, "COMMITTED"), (2L, "COMMITTED"), (3L, "COMMITTED"))
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")
  }

  test("a compaction of Silver that a run of its source commits under is tried again at once") {
    val ours = twoFilesInSilver()
    toBronze(ours, "a3.csv", "id,amount\n1,11\n", laterStill)

    val (outcome, others) = underItsCommits(silver(ours)) { _ =>
      silverElsewhere(ours)
    }(compact(ours, Layer.Silver))

    // The merge took away a file that the first attempt had read, and Delta failed the
    // compaction. It is of what the runs of its source do all day, so it is tried again at
    // once, on the table as it is then, with no lease of the source (ADR-0031 §2).
    val merged = ingested(others.loneElement.get)
    val done = compacted(outcome)
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Compaction(whole = false, underLeases = false, Some(commit))
    commit.version shouldBe
      merged.outputs.find(_.table == ours.targets.silver.value.table).value.version.value + 1
    (commit.filesRemoved, commit.filesAdded) shouldBe ((2L, 1L))
    // The attempt that it lost is counted as the conflict of any run is, and the version that
    // its commit found taken by the merge with it, though that attempt failed.
    val counts = runOf(done.run).counts
    counts.writeConflicts shouldBe Some(1)
    counts.retries shouldBe None
    counts.commitContention shouldBe Some(1)
    compactionsIn(silver(ours)).map(_._1) shouldBe Seq(commit.version)
    filesOf(silver(ours), Some(ours)) shouldBe 1
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")
    holderOfSilver(ours) shouldBe None
  }

  test(
    "a compaction of Silver that loses every attempt that it has with no lease has one more, " +
      "under the lease of its source"
  ) {
    val ours = twoFilesInSilver()

    // At each of its two attempts, a batch of the source that changes a key that Silver has.
    val (outcome, others) = underItsCommits(silver(ours), times = 2) { n =>
      ingested(
        bronzeElsewhere(
          ours,
          s"c$n.csv",
          s"id,amount\n1,${100 + n}\n",
          laterStill.plusSeconds(60L * n)
        )
      )
      silverElsewhere(ours)
    }(compactionsOn(attempts = 2).compact(ours, versionOf(ours), Layer.Silver))

    others.map(_.get).foreach(ingested)
    others should have size 2
    // The third is under the lease of the source, which no run of it writes under meanwhile
    // (ADR-0033 §1; `CompactionUnderLeasesSpec`): its run says so, and the two that it lost.
    val done = compacted(outcome)
    val commit = done.compaction.value.commit.value
    done.compaction.value shouldBe Compaction(whole = false, underLeases = true, Some(commit))
    val record = runOf(done.run)
    record.status shouldBe RunStatus.Succeeded
    record.counts.writeConflicts shouldBe Some(2)
    holderOf(silver(ours)) shouldBe None
    holderOfSilver(ours) shouldBe None
    // One commit of it is in the table, and the runs of the source lost nothing by it.
    compactionsIn(silver(ours)).map(_._1) shouldBe Seq(commit.version)
    statuses(ours).map(_._2).distinct shouldBe Seq("COMMITTED")
    amountsOf(ours) shouldBe Seq("1" -> "102", "2" -> "20", "3" -> "30")
  }

  // ---------------------------------------------------------------------------------------------
  // One compaction of a table at a time
  // ---------------------------------------------------------------------------------------------

  test(
    "a compaction of Bronze that a writer from outside the engine fails is tried again as a " +
      "conflict of any run, and ends in a conflict once its budget is spent"
  ) {
    // ADR-0031 §2: nothing that the engine writes to Bronze fails its compaction, and what is
    // left is a change from outside, met as a conflict and tried again within the budget of
    // the retries of a run (P11.10 c: no test had one).
    val ours = fileSource()
    toBronze(ours, "a1.csv", "id,name\n1,a\n")
    toBronze(ours, "a2.csv", "id,name\n2,b\n", later)
    toBronze(ours, "a3.csv", "id,name\n3,c\n", laterStill)
    val table = bronze(ours)
    def rewrittenElsewhere(): Unit = elsewhere { session =>
      session.sql(s"UPDATE delta.`${table.uri}` SET name = name").collect(): Unit
    }

    // Once: the attempt after it compacts what the other left.
    val (outcome, others) = underItsCommits(table)(_ => rewrittenElsewhere())(
      compact(ours, Layer.Bronze)
    )
    others.loneElement.isSuccess shouldBe true
    val done = compacted(outcome)
    val record = runOf(done.run)
    (record.status, record.counts.writeConflicts) shouldBe ((RunStatus.Succeeded, Some(1)))
    record.compaction.value.underLeases shouldBe false
    rowsOf(ours).map(_._1) shouldBe Seq("1", "2", "3")

    // At every commit, for longer than the budget: it ends as a conflict, in 3, having taken
    // the lease of no writer.
    toBronze(ours, "a4.csv", "id,name\n4,d\n", laterStill.plusSeconds(60))
    val brief =
      Profile.Retries(budget = 3.seconds, firstBackoff = 100.millis, maxBackoff = 200.millis)
    val losing = new Compactions(
      database,
      spark,
      lakeRoot,
      timing,
      brief,
      Profile.Compaction.Default
    )
    val (lost, again) = underItsCommits(table, times = 100)(_ => rewrittenElsewhere())(
      losing.compact(ours, versionOf(ours), Layer.Bronze)
    )
    again.size should be >= 2
    val failed = notCompacted(lost)
    failed.failure shouldBe FailureClass.Conflict
    val spent = runOf(failed.run)
    (spent.status, spent.failure.value.failure) shouldBe
      ((RunStatus.Failed, FailureClass.Conflict))
    spent.counts.writeConflicts.value should be >= 2
    spent.compaction.value.underLeases shouldBe false
    holderOf(table) shouldBe None
    rowsOf(ours).map(_._1) shouldBe Seq("1", "2", "3", "4")
  }

  test("of two compactions of one table, whichever of its sources asks, the second is skipped") {
    val ours = fileSource()
    val theirs = fileSource(table = Some(ours.targets.bronze.table.value))
    toBronze(ours, "a1.csv", "id,name\n1,a\n")
    toBronze(theirs, "t1.csv", "id,name\n7,g\n")
    filesOf(bronze(ours)) shouldBe 2

    val ((outcome, others), ends) = CapturedLogs.endsOf {
      underItsCommits(bronze(ours)) { _ =>
        compactElsewhere(theirs, Layer.Bronze)
      }(compact(ours, Layer.Bronze))
    }

    val done = compacted(outcome)
    val skipped = others.loneElement.get match {
      case skipped: Compactions.Outcome.Skipped => skipped
      case other => fail(s"the second compaction was not skipped: $other")
    }
    // The log of each ends with how it ended: one that was skipped is neither a failure nor a
    // success (P11.10 c).
    ends shouldBe Seq(
      skipped.run.toString ->
        Map(RunEnded.Outcome -> "unknown", RunEnded.Status -> "SKIPPED_LOCKED"),
      done.run.toString -> Map(RunEnded.Outcome -> "success", RunEnded.Status -> "SUCCEEDED")
    )
    skipped.holder shouldBe done.run
    skipped.table shouldBe ours.targets.bronze.table
    val record = runOf(skipped.run)
    record.status shouldBe RunStatus.SkippedLocked
    record.start.source shouldBe theirs.id
    record.start.compacts.value.lease shouldBe leaseOf(bronze(ours))
    compactionsIn(bronze(ours)) should have size 1
    filesOf(bronze(ours)) shouldBe 1
    assertLedger(ours)
    assertLedger(theirs)
  }

  test(
    "a compaction whose lease another took commits nothing: its commit is refused for its epoch"
  ) {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    toBronze(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    val table = bronze(orders)

    // Its lease runs out as it is about to commit, and another compaction of the table takes
    // it, announces its epoch and compacts.
    val (outcome, others) = underItsCommits(table) { _ =>
      asSuperuser { c =>
        update(
          c,
          "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
            "WHERE lease_key = ?",
          leaseOf(table).value
        ) shouldBe 1
      }
      compactElsewhere(orders, Layer.Bronze)
    }(compact(orders, Layer.Bronze))

    val theirs = compacted(others.loneElement.get)
    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should include(s"lost the lease of ${leaseOf(table)}")
    failed.message should include("Nothing of it was committed")
    // The run that took its lease over ended it, and the one commit of a compaction is the
    // other's: what it had written is in no commit.
    runOf(failed.run).status shouldBe RunStatus.Abandoned
    compactionsIn(table) shouldBe Seq(
      theirs.compaction.value.commit.value.version -> Some(
        CommitMetadata.compaction(
          theirs.run,
          orders.id,
          TxnAppId.of(orders.id, Layer.Bronze),
          whole = true,
          underLeases = false
        )
      )
    )
    filesOf(table) shouldBe 1
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }
}
