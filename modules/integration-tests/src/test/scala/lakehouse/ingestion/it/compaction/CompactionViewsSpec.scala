package lakehouse.ingestion.it.compaction

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Await
import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.CompactionPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{Application, LeasedRun}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.it.control.ReadsTheViews
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TakenAtItsWord
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint}
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What the views of the control plane say of a compaction, on real runs, read by the role that
 * reads them and nothing else (discovery §13.5, §17, P11.8 h).
 *
 * What they say while a compaction runs is read at a point of it, on its own thread: nothing
 * of the compaction goes on meanwhile.
 */
final class CompactionViewsSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with CompactionSuite
    with ReadsTheViews {

  /**
   * Two sources of one table of Silver, each with a batch in it. The table is partitioned by a
   * column of their key and not by the source, so its compaction is of the table whole, under
   * the leases of both (ADR-0031 §1, ADR-0033 §1).
   */
  private def twoSourcesOfATable(): (Source, Source) = {
    val theirs = orders(keys = "id, region", partitionBy = "[region]")
    val shared = Some(theirs.targets.silver.value.table.value)
    val ours = orders(keys = "id, region", partitionBy = "[region]", silverTable = shared)
    toBronze(theirs, "t1.csv", "id,region,amount\n7,north,70\n")
    ingested(toSilver(theirs, others = Seq(ours.id)))
    toBronze(ours, "a1.csv", "id,region,amount\n1,north,10\n")
    ingested(toSilver(ours, others = Seq(theirs.id)))
    filesOf(silver(ours)) shouldBe 2
    (ours, theirs)
  }

  // ---------------------------------------------------------------------------------------------
  // A run in flight
  // ---------------------------------------------------------------------------------------------

  test("a compaction that holds the leases of its writers is one run in flight, and no more") {
    val (ours, theirs) = twoSourcesOfATable()
    val seen = ArrayBuffer.empty[(RunId, Seq[Seq[String]])]

    // It holds three leases by then: that of its table, and those of the two sources.
    val done = compacted(
      compactionsOn(
        attempts = 0,
        hooks = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { run =>
          seen += run.id -> read(
            "SELECT run_id::text, source_id, layer, run_kind, coalesce(batch_seq::text, '-'), " +
              "compaction_table, (last_moved_at = started_at)::text " +
              "FROM observability.runs_in_flight WHERE source_id IN (?, ?)",
            ours.id.value,
            theirs.id.value
          )
        }
      ).compact(ours, versionOf(ours), Layer.Silver, others = Seq(theirs.id))
    )

    val (run, rows) = seen.loneElement
    run shouldBe done.run
    rows shouldBe Seq(
      Seq(
        run.toString,
        ours.id.value,
        "silver",
        "compact",
        "-",
        ours.targets.silver.value.table.value,
        "true"
      )
    )
    read(
      "SELECT run_id::text FROM observability.runs_in_flight WHERE source_id IN (?, ?)",
      ours.id.value,
      theirs.id.value
    ) shouldBe empty
  }

  // ---------------------------------------------------------------------------------------------
  // What a compaction did, whoever says it
  // ---------------------------------------------------------------------------------------------

  /** A source of files with two batches in its table of Bronze: two files. */
  private def twoFilesInBronze(): Source = {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    toBronze(orders, "f2.csv", "id,name\n2,b\n", later)
    filesOf(bronze(orders)) shouldBe 2
    orders
  }

  /**
   * What the view of compactions says of one: how it ended; whether it committed; whether of
   * its table whole, and under the leases of its writers; the version of its commit, the files
   * that it took away and added; and the run that looked for its commit.
   */
  private def compactionOf(run: RunId): Seq[String] =
    read(
      "SELECT status, committed, coalesce(whole::text, '-'), " +
        "coalesce(under_leases::text, '-'), coalesce(version::text, '-'), " +
        "coalesce(files_removed::text, '-'), coalesce(files_added::text, '-'), " +
        "coalesce(found_by_run::text, '-') " +
        "FROM observability.compactions WHERE run_id = ?",
      run.uuid
    ).loneElement

  /** What the view of every run says of a compaction: how it ended, its table and its commit. */
  private def compactionAmongRuns(run: RunId): Seq[String] =
    read(
      "SELECT status, run_kind, compaction_table, compaction_committed, " +
        "coalesce(compaction_version::text, '-') FROM observability.runs WHERE run_id = ?",
      run.uuid
    ).loneElement

  test("a compaction that ends well is seen with what it did, and every other run with none") {
    val orders = twoFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)
    val done = compacted(compact(orders, Layer.Bronze))

    compactionOf(done.run) shouldBe
      Seq("SUCCEEDED", "yes", "true", "false", (before + 1).toString, "2", "1", "-")
    val commit = done.compaction.value.commit.value
    read(
      "SELECT source_id, layer, table_path, compaction_from_version::text, bytes_removed::text, " +
        "bytes_added::text, (took >= interval '0')::text, (found_at IS NULL)::text " +
        "FROM observability.compactions WHERE run_id = ?",
      done.run.uuid
    ).loneElement shouldBe Seq(
      orders.id.value,
      "bronze",
      orders.targets.bronze.table.value,
      before.toString,
      commit.bytesRemoved.toString,
      commit.bytesAdded.toString,
      "true",
      "true"
    )
    compactionAmongRuns(done.run) shouldBe
      Seq("SUCCEEDED", "compact", orders.targets.bronze.table.value, "yes", s"${before + 1}")

    // One that finds nothing to put together committed nothing, and that is known.
    val nothing = compacted(compact(orders, Layer.Bronze))
    compactionOf(nothing.run) shouldBe Seq("SUCCEEDED", "no", "true", "false", "-", "-", "-", "-")
    // And so it is of one of a table that is not there: no record of it was set apart.
    val noTable = compacted(compact(orders, Layer.Bronze, quarantine = true))
    compactionOf(noTable.run) shouldBe Seq("SUCCEEDED", "no", "-", "-", "-", "-", "-", "-")

    // Each compaction is one run among those of its source, and the others are none.
    read(
      "SELECT run_kind, (compaction_committed IS NULL)::text, " +
        "(compaction_table IS NULL)::text, count(*)::text FROM observability.runs " +
        "WHERE source_id = ? GROUP BY 1, 2, 3 ORDER BY 1",
      orders.id.value
    ) shouldBe Seq(Seq("compact", "false", "false", "3"), Seq("regular", "true", "true", "2"))
    read(
      "SELECT count(*)::text FROM observability.compactions WHERE source_id = ?",
      orders.id.value
    ) shouldBe Seq(Seq("3"))
  }

  test("a compaction is seen with the versions that another writer took first from its commit") {
    val orders = twoFilesInBronze()
    val table = bronze(orders)

    // A batch of its source is appended at the moment its commit is about to take its version.
    val (outcome, others) = underItsCommits(table) { _ =>
      bronzeElsewhere(orders, "f3.csv", "id,name\n3,c\n", laterStill)
    }(compact(orders, Layer.Bronze))
    ingested(others.loneElement.get)
    val beside = compacted(outcome)
    // Then one with no writer beside it, and one of a table that is not there.
    val alone = compacted(compact(orders, Layer.Bronze))
    alone.compaction.value.commit should not be empty
    val noTable = compacted(compact(orders, Layer.Bronze, quarantine = true))

    def contentionOf(run: RunId): String =
      read(
        "SELECT coalesce(commit_contention::text, '-') FROM observability.runs WHERE run_id = ?",
        run.uuid
      ).loneElement.loneElement
    // The one that asked for no commit counted nothing.
    (contentionOf(beside.run), contentionOf(alone.run), contentionOf(noTable.run)) shouldBe
      (("1", "0", "-"))
  }

  test("a compaction that died after its commit is not seen as one that did nothing") {
    val orders = twoFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)
    val name = orders.targets.bronze.table.value

    // Its commit is in the table, and it says nothing of it: nor does the view, which does not
    // say that there is none. First it is taken for one that runs, and then for a dead one.
    val dead = diesAtItsCommit(LogPoint.AfterPublish, table)(compact(orders, Layer.Bronze))
    compactionOf(dead) shouldBe Seq("RUNNING", "unknown", "-", "-", "-", "-", "-", "-")
    val blind = diesBeforeItLooks(orders, Layer.Bronze, table)
    compactionOf(dead) shouldBe Seq("ABANDONED", "unknown", "-", "-", "-", "-", "-", "-")
    compactionAmongRuns(dead) shouldBe Seq("ABANDONED", "compact", name, "unknown", "-")
    compactionOf(blind).take(2) shouldBe Seq("RUNNING", "unknown")

    // The next compaction of the table looks for its commit, and it is seen as if it had said
    // it: as abandoned, with what it had compacted, and who looked.
    val next = compacted(compact(orders, Layer.Bronze))
    compactionOf(dead) shouldBe
      Seq("ABANDONED", "yes", "true", "false", s"${before + 1}", "2", "1", next.run.toString)
    compactionAmongRuns(dead) shouldBe
      Seq("ABANDONED", "compact", name, "yes", s"${before + 1}")
    read(
      "SELECT (found_at IS NOT NULL)::text FROM observability.compactions WHERE run_id = ?",
      dead.uuid
    ) shouldBe Seq(Seq("true"))
    // The one that died before it looked at the table committed nothing, and nobody looks.
    compactionOf(blind) shouldBe Seq("ABANDONED", "no", "-", "-", "-", "-", "-", "-")
    compactionOf(next.run).take(2) shouldBe Seq("SUCCEEDED", "no")
  }

  test("a compaction that failed after its commit is not seen as one that did nothing") {
    val orders = twoFilesInBronze()
    val table = bronze(orders)
    val before = versionAt(table)

    // Its own row says how it tried, and no commit, which is not the whole of it.
    val failed = notCompacted(
      compactionsOn(hooks = compactingAt(CompactionPoint.AfterItsCommit) { _ =>
        throw RunFailedException.permanent("the log of the table could not be read")
      }).compact(orders, versionOf(orders), Layer.Bronze)
    ).run
    compactionOf(failed) shouldBe Seq("FAILED", "unknown", "true", "false", "-", "-", "-", "-")
    compactionAmongRuns(failed).drop(3) shouldBe Seq("unknown", "-")

    val next = compacted(compact(orders, Layer.Bronze)).run
    compactionOf(failed) shouldBe
      Seq("FAILED", "yes", "true", "false", s"${before + 1}", "2", "1", next.toString)
    compactionAmongRuns(failed).drop(3) shouldBe Seq("yes", s"${before + 1}")
    // That it failed, and what with, stands.
    read(
      "SELECT error_class, error_message FROM observability.compactions WHERE run_id = ?",
      failed.uuid
    ).loneElement shouldBe Seq("permanent", "the log of the table could not be read")
  }

  test(
    "a compaction that died before its commit is seen as one that did nothing once it is known"
  ) {
    val orders = twoFilesInBronze()
    val table = bronze(orders)

    val dead = diesAtItsCommit(LogPoint.BeforeInsert, table)(compact(orders, Layer.Bronze))
    compactionOf(dead).take(2) shouldBe Seq("RUNNING", "unknown")

    val next = compacted(compact(orders, Layer.Bronze)).run
    compactionOf(dead) shouldBe Seq("ABANDONED", "no", "-", "-", "-", "-", "-", next.toString)
    compactionOf(next).take(2) shouldBe Seq("SUCCEEDED", "yes")
  }

  // ---------------------------------------------------------------------------------------------
  // A source whose runs are skipped for a compaction
  // ---------------------------------------------------------------------------------------------

  /**
   * The sources that are paused among `sources`, in order: which, whether the compaction waits
   * for its lease or holds it, since when, which compaction, and the run that it waits for.
   */
  private def paused(sources: Source*): Seq[Seq[String]] =
    read(
      "SELECT source_id, layer, phase, paused_since::text, compaction_run::text, " +
        "coalesce(waits_for_run::text, '-') FROM observability.paused_sources " +
        s"WHERE source_id IN (${sources.map(_ => "?").mkString(", ")}) ORDER BY source_id",
      sources.map(_.id.value): _*
    )

  test(
    "a source whose lease a compaction marked, or took, is seen with since when and for which, " +
      "and a run of it that was skipped says for which after"
  ) {
    val (ours, theirs) = twoSourcesOfATable()
    val table = ours.targets.silver.value.table.value
    paused(ours, theirs) shouldBe empty

    // The other source has a run in flight, of another process, so that the instance that the
    // view says is that of the compaction and of no other run; the compaction takes the lease
    // of ours, and waits for that run.
    val elsewhere = InstanceId.parse("another-host:4242:1700000000000").value
    val running = LeasedRun
      .open(
        database,
        starting(theirs, Layer.Silver).copy(instance = elsewhere),
        versionOf(theirs),
        timing,
        TakenAtItsWord
      )
      .value
    val held = ArrayBuffer.empty[Seq[Seq[String]]]
    val compaction = meanwhile { session =>
      compactionsOn(
        session,
        attempts = 0,
        hooks = compactingAt(CompactionPoint.WithTheLeasesOfItsWriters) { _ =>
          held += paused(ours, theirs)
        }
      ).compact(ours, versionOf(ours), Layer.Silver, others = Seq(theirs.id))
    }
    eventually("ours is held, and the other is waited for") {
      paused(ours, theirs).map(row => row.head -> row(2)).toMap ==
        Map(ours.id.value -> "holding", theirs.id.value -> "waiting")
    }
    val waiting = paused(ours, theirs)
    val compacts = waiting.map(_(4)).distinct.loneElement
    waiting.map(row => Seq(row.head, row(1), row(5))).toSet shouldBe Set(
      Seq(ours.id.value, "silver", "-"),
      Seq(theirs.id.value, "silver", running.start.id.toString)
    )
    read(
      "SELECT DISTINCT compaction_source, compaction_table, compaction_instance, " +
        "(paused_for >= interval '0')::text, (paused_until > now())::text " +
        "FROM observability.paused_sources WHERE compaction_run = ?::uuid",
      compacts
    ) shouldBe Seq(Seq(ours.id.value, table, Application.instance.value, "true", "true"))
    Application.instance should not be elsewhere

    // A run of ours that comes meanwhile is skipped.
    val skipped = toSilver(ours, others = Seq(theirs.id)) match {
      case Outcome.Skipped(run, _, _, _, _, _) => run
      case other => fail(s"the run of the source was not skipped: $other")
    }
    compaction.isCompleted shouldBe false

    // The run in flight ends, and the compaction holds both: each since it was marked.
    running.finish(RunEnd.Succeeded()) shouldBe true
    val done = compacted(Await.result(compaction, 2.minutes))
    done.run.toString shouldBe compacts
    held.loneElement.map(row => row.head -> row(2)).toMap shouldBe
      Map(ours.id.value -> "holding", theirs.id.value -> "holding")
    held.loneElement.map(row => row.head -> row(3)).toMap shouldBe
      waiting.map(row => row.head -> row(3)).toMap

    // It is over, and nobody is paused. The run that was skipped says for which it was, when
    // no lease does any more.
    paused(ours, theirs) shouldBe empty
    read(
      "SELECT status, skipped_for_run::text, skipped_for_kind FROM observability.runs " +
        "WHERE run_id = ?",
      skipped.uuid
    ) shouldBe Seq(Seq("SKIPPED_LOCKED", compacts, "compact"))
    // And that is said of no run that was not.
    read(
      "SELECT count(*)::text FROM observability.runs WHERE source_id IN (?, ?) " +
        "AND status <> 'SKIPPED_LOCKED' AND skipped_for_run IS NOT NULL",
      ours.id.value,
      theirs.id.value
    ) shouldBe Seq(Seq("0"))
  }

  test("a run that another run of its source kept out says so, and its source is not paused") {
    val orders = twoFilesInSilver()
    val running = inFlight(orders)
    val skipped = toSilver(orders) match {
      case Outcome.Skipped(run, _, _, _, _, _) => run
      case other => fail(s"the run of the source was not skipped: $other")
    }
    paused(orders) shouldBe empty
    running.finish(RunEnd.Succeeded()) shouldBe true

    read(
      "SELECT status, skipped_for_run::text, skipped_for_kind FROM observability.runs " +
        "WHERE run_id = ?",
      skipped.uuid
    ) shouldBe Seq(Seq("SKIPPED_LOCKED", running.start.id.toString, "regular"))
  }

  test("a source is not seen as paused by a compaction that died, once its mark or lease ran out") {
    val orders = twoFilesInSilver()
    val table: TableLocation = silver(orders)
    val start = starting(orders, Layer.Silver).copy(
      kind = RunKind.Compact,
      compacts = Some(CompactedTable(orders.targets.silver.value.table, leaseOf(table)))
    )
    val compaction =
      LeasedRun.open(database, start, versionOf(orders), timing, TakenAtItsWord).value
    val running = inFlight(orders)
    val writers = compaction.writers(Seq(silverKey(orders)))

    // Its mark.
    writers.ask().waiting should not be empty
    paused(orders).map(row => Seq(row(2), row(4), row(5))) shouldBe
      Seq(Seq("waiting", start.id.toString, running.start.id.toString))
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET waiting_until = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        silverKey(orders).value
      ) shouldBe 1
    }
    paused(orders) shouldBe empty

    // And its lease, which it took once the run that held it had ended.
    running.finish(RunEnd.Succeeded()) shouldBe true
    writers.ask().waiting shouldBe empty
    paused(orders).map(row => Seq(row(2), row(4), row(5))) shouldBe
      Seq(Seq("holding", start.id.toString, "-"))
    compaction.close()
    runsOut(silverKey(orders))
    paused(orders) shouldBe empty
    runsOut(leaseOf(table))
  }

  test(
    "a source whose lease a compaction that died holds, and another marks, or gives up, is " +
      "seen once, since the first mark"
  ) {
    val orders = twoFilesInSilver()
    val table: TableLocation = silver(orders)
    def compaction(): LeasedRun = LeasedRun
      .open(
        database,
        starting(orders, Layer.Silver).copy(
          kind = RunKind.Compact,
          compacts = Some(CompactedTable(orders.targets.silver.value.table, leaseOf(table)))
        ),
        versionOf(orders),
        timing,
        TakenAtItsWord
      )
      .value

    // The first marks the lease of its source and takes it, and dies holding it: the lease of
    // its table runs out first, as the lease of a writer was taken after its last renewal.
    val first = compaction()
    first.writers(Seq(silverKey(orders))).ask().waiting shouldBe empty
    val since = paused(orders).loneElement match {
      case Seq(_, _, "holding", at, run, "-") if run == first.start.id.toString => at
      case other => fail(s"the source is not seen paused by the first compaction: $other")
    }
    first.close()
    runsOut(leaseOf(table))

    // The second takes the table and marks the lease, which the first still holds: one pause,
    // seen once, as the mark of the second, waiting for the first, since the first mark.
    def waiting(compaction: LeasedRun) = Seq(
      Seq(
        orders.id.value,
        "silver",
        "waiting",
        since,
        compaction.start.id.toString,
        first.start.id.toString
      )
    )
    val second = compaction()
    val asked = second.writers(Seq(silverKey(orders)))
    asked.ask().waiting should not be empty
    paused(orders) shouldBe waiting(second)

    // The second gives up, as one that was told to stop while it waited, and the first still
    // holds the lease: it is the first that keeps the source out, since its mark. And a third
    // that marks the lease waits for the first since that mark, and not since its own.
    asked.giveUp()
    paused(orders) shouldBe Seq(
      Seq(orders.id.value, "silver", "holding", since, first.start.id.toString, "-")
    )
    second.close()
    runsOut(leaseOf(table))
    val third = compaction()
    third.writers(Seq(silverKey(orders))).ask().waiting should not be empty
    paused(orders) shouldBe waiting(third)

    third.close()
    runsOut(silverKey(orders))
    markRunsOut(silverKey(orders))
    paused(orders) shouldBe empty
    runsOut(leaseOf(table))
  }

  test(
    "a source whose lease a compaction waits for is seen waiting for the run that holds it " +
      "only while the lease of that run is in force"
  ) {
    // Found by the mutants of P11.10 d: no test held the view to it.
    val orders = twoFilesInSilver()
    val table: TableLocation = silver(orders)
    val start = starting(orders, Layer.Silver).copy(
      kind = RunKind.Compact,
      compacts = Some(CompactedTable(orders.targets.silver.value.table, leaseOf(table)))
    )
    val compaction =
      LeasedRun.open(database, start, versionOf(orders), timing, TakenAtItsWord).value
    val running = inFlight(orders)
    compaction.writers(Seq(silverKey(orders))).ask().waiting should not be empty
    paused(orders).map(row => Seq(row(2), row(4), row(5))) shouldBe
      Seq(Seq("waiting", start.id.toString, running.start.id.toString))

    // The run that holds the lease dies, and its lease runs out, with the mark of the compaction
    // in force: the compaction waits for no run, and takes the lease at its next look.
    running.close()
    runsOut(silverKey(orders))
    paused(orders).map(row => Seq(row(2), row(4), row(5))) shouldBe
      Seq(Seq("waiting", start.id.toString, "-"))

    // The compaction dies too. Once its mark runs out nobody is paused; the next run of the
    // source takes its lease over, and the next compaction of the table its own, each ending
    // the run that died as abandoned.
    compaction.close()
    markRunsOut(silverKey(orders))
    paused(orders) shouldBe empty
    toSilver(orders) shouldBe a[Outcome.NothingNew]
    runOf(running.start.id).status shouldBe RunStatus.Abandoned
    runsOut(leaseOf(table))
    compacted(compactionsOn(attempts = 0).compact(orders, versionOf(orders), Layer.Silver))
    runOf(start.id).status shouldBe RunStatus.Abandoned
  }
}
