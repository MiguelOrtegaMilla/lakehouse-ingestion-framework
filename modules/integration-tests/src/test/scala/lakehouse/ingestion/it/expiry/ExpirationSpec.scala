package lakehouse.ingestion.it.expiry

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{Durations, QuarantinePolicy, Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{ExpiryPoint, FaultHooks, FaultPoint, RunEnded}
import lakehouse.ingestion.engine.IngestionService
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.{Deletions, LeasedRun}
import lakehouse.ingestion.engine.delta.CommitMetadata
import lakehouse.ingestion.engine.expiry.Expirations
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.it.support.{CapturedLogs, Died, TakenAtItsWord}
import lakehouse.ingestion.it.vacuum.VacuumSuite
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore, SimulatedCrash}
import org.apache.logging.log4j.Level
import org.apache.spark.sql.SparkSession
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The expiry of a quarantine (ADR-0035; discovery §17, P12.4): which records it deletes and
 * which it leaves, what its commit and its run say of it, what holds its table against it, and
 * what the next expiry of a quarantine finds of one that ended without saying what it did. What
 * Delta does with a `DELETE` is pinned with no code of the engine (`DeltaErasureContractSpec`).
 *
 * A record is as old as the instance that rejected it says. The clock of a run of these suites
 * is given: `Now` is a moment of November 2026, long before any run of these tests, and the
 * moment that the machine says it is, for a record that was rejected just now.
 */
final class ExpirationSpec extends AnyFunSuite with Matchers with LoneElement with VacuumSuite {

  private val Week = 7.days.toMillis
  private val Month = 30.days.toMillis

  private def expirationsOn(
      session: SparkSession = spark,
      hooks: FaultHooks = FaultHooks.Off
  ): Expirations = new Expirations(database, session, lakeRoot, timing, retries, hooks)

  /** Hooks that do `action` when an expiry reaches `where`, and nothing anywhere else. */
  private def expiringAt(where: ExpiryPoint)(action: RunStart => Unit): FaultHooks =
    new FaultHooks {
      override def at(point: FaultPoint, batch: PlannedBatch): Unit = ()
      override def expiring(point: ExpiryPoint, run: RunStart): Unit =
        if (point == where) action(run)
    }

  private def expiry(
      of: Source,
      layer: Layer = Layer.Bronze,
      hooks: FaultHooks = FaultHooks.Off
  ): Expirations.Outcome = expirationsOn(hooks = hooks).expire(of, versionOf(of), layer)

  private def expired(outcome: Expirations.Outcome): Expirations.Outcome.Done = outcome match {
    case done: Expirations.Outcome.Done => done
    case other => fail(s"nothing expired: $other")
  }

  private def deletionsOf(run: RunId): Seq[Deletions.Record] = database.run(Deletions.of(_, run))

  /** What the commits of an expiry of a source say of themselves. */
  private def saidOfItsCommits(
      run: RunId,
      of: Source,
      layer: Layer = Layer.Bronze
  ): Option[String] =
    Some(CommitMetadata.deletion(run, of.id, TxnAppId.of(of.id, layer), RunKind.Expire))

  private def keysOfSilver(of: Source): Seq[String] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .select("id")
      .collect()
      .map(_.get(0).toString)
      .toSeq
      .sorted

  /** A record that a source rejects, in a file with a row that it takes. */
  private def withARejected(n: Int): String = s"id,name\n$n,a\n9$n,b,one value too many\n"

  /** A moment ago, by the clock of the machine: when a batch that is written now reads. */
  private def justNow: Instant = Instant.now().minusSeconds(3600)

  /**
   * A source whose quarantine has a record of each of three batches, each in a file of its
   * own: two that were rejected in November 2026, and one that was rejected just now.
   */
  private def rejecting(): Source = {
    val orders = fileSource(rejected = Some("0.9"))
    toBronze(orders, "f1.csv", withARejected(1))
    toBronze(orders, "f2.csv", withARejected(2), later)
    toBronze(orders, "f3.csv", withARejected(3), justNow)
    quarantinedOf(orders).map(_._2) shouldBe Seq("f1.csv", "f2.csv", "f3.csv")
    orders
  }

  // ---------------------------------------------------------------------------------------------
  // What it deletes, and what its run says
  // ---------------------------------------------------------------------------------------------

  test(
    "an expiry deletes the records that a quarantine has kept for longer than its source " +
      "says, in a commit that says its run, and its run says what it did"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    val (before, ofBronze) = (versionAt(table), tableVersion(orders))
    val asked = Instant.now()

    val (outcome, ends) = CapturedLogs.endsOf(expiry(orders))
    val done = expired(outcome)

    quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv")
    val did = done.expired.value
    val deleted = did.deleted.delete.value
    (deleted.version, deleted.rows, did.deleted.purge) shouldBe ((before + 1, 2L, None))
    // A week before the moment that the control plane said it was: what a source that says
    // nothing keeps a record for.
    did.before should be > asked.minus(7, ChronoUnit.DAYS).minusSeconds(60)
    did.before should be < Instant.now().minus(7, ChronoUnit.DAYS).plusSeconds(60)
    // ADR-0035: its commit says its run and that it is of an expiry, and names no batch.
    commitsOf(table).last shouldBe ((before + 1, "DELETE", saidOfItsCommits(done.run, orders)))
    done.message should include(s"deleted 2 records from ${quarantineTable(orders)}")
    done.message should include("vacuum --quarantine")

    // Its run says the table and the lease, and what it looked at and did there.
    val record = runOf(done.run)
    (record.status, record.start.kind, record.batch) shouldBe
      ((RunStatus.Succeeded, RunKind.Expire, None))
    record.start.expires.value shouldBe ExpiredTable(quarantineTable(orders), leaseOf(table))
    val said = deletionsOf(done.run).loneElement
    said.deletion shouldBe Deletion(
      quarantineTable(orders),
      leaseOf(table),
      from = before,
      keepsFilesMillis = Week,
      keepsLogMillis = Month,
      deletionVectors = false,
      rejectedBefore = Some(did.before)
    )
    val result = said.result.value
    (result.deleted, result.foundBy, result.lookedFrom) shouldBe ((did.deleted, None, None))
    // Its lease is given up, and its log ends with how it ended.
    holderOf(table) shouldBe None
    ends shouldBe Seq(
      done.run.toString -> Map(RunEnded.Outcome -> "success", RunEnded.Status -> "SUCCEEDED")
    )
    // The table of the source is as it was: it is another table.
    tableVersion(orders) shouldBe ofBronze
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")

    // One after it finds nothing that old, and commits nothing.
    val again = expired(expiry(orders))
    again.expired.value.deleted shouldBe Deleted.Nothing
    again.message should include("found nothing to delete")
    versionAt(table) shouldBe before + 1
    deletionsOf(again.run).loneElement.result.value.deleted shouldBe Deleted.Nothing
    runOf(again.run).status shouldBe RunStatus.Succeeded
    // And a run of the source goes on as before.
    toBronze(orders, "f4.csv", withARejected(4), justNow.plusSeconds(60))
    quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv", "f4.csv")
    assertLedger(orders)
  }

  test(
    "a quarantine that still keeps what an expiry took away is vacuumed: Delta counts " +
      "nothing in it that it cannot delete, whether the expiry took whole files or wrote one again"
  ) {
    // Each record in a file of its own: the expiry takes two files away, and writes none.
    val whole = rejecting()
    expired(expiry(whole)).expired.value.deleted.delete.value.rows shouldBe 2
    wouldDelete(quarantine(whole)) shouldBe 0
    val first = vacuumed(vacuum(whole, Layer.Bronze, quarantine = true)).vacuum.value
    (first.start.value.filesToDelete, first.end.value.filesDeleted) shouldBe ((0L, 0L))
    first.log.value.checkpoint shouldBe versionAt(quarantine(whole))

    // The three in one file, which the expiry writes again with the record that stays: a
    // quarantine has no change data, and the write leaves no file that no version has.
    val again = rejecting()
    compacted(compact(again, Layer.Bronze, quarantine = true))
    dataFilesIn(quarantine(again)) should have size 4
    expired(expiry(again)).expired.value.deleted.delete.value.rows shouldBe 2
    quarantinedOf(again).map(_._2) shouldBe Seq("f3.csv")
    wouldDelete(quarantine(again)) shouldBe 0
    val second = vacuumed(vacuum(again, Layer.Bronze, quarantine = true)).vacuum.value
    (second.start.value.filesToDelete, second.end.value.filesDeleted) shouldBe ((0L, 0L))
    dataFilesIn(quarantine(again)) should have size 5
  }

  test("an expiry goes by what its source says that its quarantine keeps a record for") {
    val orders = rejecting().copy(quarantine = QuarantinePolicy(Durations.Max))
    val table = quarantine(orders)
    val before = versionAt(table)

    val done = expired(expiry(orders))

    // Ten years: no record is that old.
    done.expired.value.deleted shouldBe Deleted.Nothing
    quarantinedOf(orders) should have size 3
    versionAt(table) shouldBe before
    val looked = deletionsOf(done.run).loneElement.deletion.rejectedBefore.value
    looked should be < Instant.now().minus(3649, ChronoUnit.DAYS)
  }

  test("a quarantine that is not there yet has nothing to expire: the run ends well") {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")

    val done = expired(expiry(orders))

    done.expired shouldBe None
    done.message should include("there is nothing to delete")
    runOf(done.run).status shouldBe RunStatus.Succeeded
    deletionsOf(done.run) shouldBe empty
    isThere(quarantine(orders)) shouldBe false
  }

  test("the quarantine of Silver of a source expires as that of Bronze, under a lease of its own") {
    val source = orders(columns = "amount: { silver: { type: int } }", rejected = "0.5")
    toBronze(source, "a.csv", "id,amount\n1,10\n")
    ingested(toSilver(source))
    toBronze(source, "b.csv", "id,amount\n1,11\n2,ten\n3,30\n", later)
    ingested(toSilver(source))
    val table = silverQuarantine(source)
    def records = spark.read.format("delta").load(table.uri).count()
    records shouldBe 1L
    val (before, rows) = (versionAt(table), keysOfSilver(source))

    val done = expired(expiry(source, Layer.Silver))

    records shouldBe 0L
    val deleted = done.expired.value.deleted.delete.value
    (deleted.version, deleted.rows) shouldBe ((before + 1, 1L))
    commitsOf(table).last shouldBe
      ((before + 1, "DELETE", saidOfItsCommits(done.run, source, Layer.Silver)))
    val record = runOf(done.run)
    (record.start.layer, record.start.expires.value) shouldBe
      ((Layer.Silver, ExpiredTable(Quarantine.table(source.id, Layer.Silver), leaseOf(table))))
    // The table of Silver is as it was.
    keysOfSilver(source) shouldBe rows
  }

  // ---------------------------------------------------------------------------------------------
  // A quarantine that deletes rows by vectors
  // ---------------------------------------------------------------------------------------------

  test(
    "in a quarantine that deletes rows by vectors, an expiry writes the files of the " +
      "records that it deleted again without them, in a second commit"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    // One file with the three records, as a compaction leaves them; and somebody gives the
    // table vectors, which the engine gives no quarantine.
    compacted(compact(orders, Layer.Bronze, quarantine = true))
    spark
      .sql(
        s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES " +
          "('delta.enableDeletionVectors' = 'true')"
      )
      .collect()
    val before = versionAt(table)

    val done = expired(expiry(orders))

    val did = done.expired.value.deleted
    (did.delete.value.version, did.delete.value.rows) shouldBe ((before + 1, 2L))
    did.purge.value.version shouldBe before + 2
    commitsOf(table).takeRight(2).map(commit => commit._2 -> commit._3) shouldBe
      Seq(
        "DELETE" -> saidOfItsCommits(done.run, orders),
        "REORG" -> saidOfItsCommits(done.run, orders)
      )
    quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv")
    // The one file that the table has now has the one record, and no vector hides a row in it.
    val files = spark.read.format("delta").load(table.uri).inputFiles
    files should have size 1
    spark.read.parquet(files.head).count() shouldBe 1L
    val said = deletionsOf(done.run).loneElement
    said.deletion.deletionVectors shouldBe true
    said.result.value.deleted shouldBe did
    done.message should include(s"written again without them in its version ${before + 2}")
  }

  // ---------------------------------------------------------------------------------------------
  // Beside the runs of its source, and the other runs that hold its table
  // ---------------------------------------------------------------------------------------------

  test(
    "a run of the source that sets a record apart under the DELETE of an expiry is a " +
      "conflict, whether the DELETE takes whole files away or writes one again: the expiry " +
      "is tried again, and deletes"
  ) {
    Seq(false, true).foreach { oneFile =>
      withClue(if (oneFile) "one file of the three records: " else "a file a record: ") {
        val orders = rejecting()
        val table = quarantine(orders)
        // One file with the three records, as a compaction leaves them: the DELETE writes it
        // again with the one that is left. A file a record, and it takes two of them away.
        if (oneFile) compacted(compact(orders, Layer.Bronze, quarantine = true))
        val before = versionAt(table)

        val (outcome, others) = underItsCommits(table) { _ =>
          bronzeElsewhere(orders, "f4.csv", withARejected(4), justNow.plusSeconds(60))
        }(expiry(orders))

        others.loneElement.get shouldBe a[IngestionService.Outcome.Ingested]
        val done = expired(outcome)
        // The batch took the version that the DELETE was to have, and the DELETE of the
        // second attempt the one after.
        val deleted = done.expired.value.deleted.delete.value
        (deleted.version, deleted.rows) shouldBe ((before + 2, 2L))
        quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv", "f4.csv")
        val record = runOf(done.run)
        (record.status, record.counts.writeConflicts, record.counts.commitContention) shouldBe
          ((RunStatus.Succeeded, Some(1), Some(1)))
        // By the moment that it first looked with, and from the version that it first looked at.
        val said = deletionsOf(done.run).loneElement
        (said.deletion.from, said.deletion.rejectedBefore) shouldBe
          ((before, Some(done.expired.value.before)))
        assertLedger(orders)
      }
    }
  }

  test("an expiry, a vacuum and a compaction of a quarantine run one at a time") {
    val orders = rejecting()
    val table = quarantine(orders)
    var others = Seq.empty[LeasedRun.TableHolder]
    val hooks = expiringAt(ExpiryPoint.BeforeItsDelete) { _ =>
      // Each is recorded as skipped, and says what holds the table.
      val vacuum = elsewhere { session =>
        vacuumsOn(session).vacuum(orders, versionOf(orders), Layer.Bronze, quarantine = true)
      }
      val compaction = elsewhere { session =>
        compactionsOn(session).compact(orders, versionOf(orders), Layer.Bronze, quarantine = true)
      }
      val another =
        elsewhere(session => expirationsOn(session).expire(orders, versionOf(orders), Layer.Bronze))
      others = Seq(
        vacuum match {
          case skipped: Vacuums.Outcome.Skipped => skipped.holderIs
          case other => fail(s"a vacuum was not skipped: $other")
        },
        compaction match {
          case skipped: Compactions.Outcome.Skipped => skipped.holderIs
          case other => fail(s"a compaction was not skipped: $other")
        },
        another match {
          case skipped: Expirations.Outcome.Skipped =>
            runOf(skipped.run).status shouldBe RunStatus.SkippedLocked
            skipped.holderIs
          case other => fail(s"an expiry was not skipped: $other")
        }
      )
    }

    val done = expired(expiry(orders, hooks = hooks))

    others shouldBe Seq.fill(3)(LeasedRun.TableHolder.Expiry)
    done.expired.value.deleted.delete.value.rows shouldBe 2L
    // And an expiry is skipped for a vacuum of its quarantine that holds the lease.
    val vacuuming = LeasedRun
      .open(
        database,
        starting(orders, Layer.Bronze).copy(
          kind = RunKind.Vacuum,
          vacuums = Some(VacuumedTable(quarantineTable(orders), leaseOf(table)))
        ),
        versionOf(orders),
        timing,
        TakenAtItsWord
      )
      .value
    try
      expiry(orders) match {
        case skipped: Expirations.Outcome.Skipped =>
          (skipped.holder, skipped.holderIs, skipped.table) shouldBe
            ((vacuuming.start.id, LeasedRun.TableHolder.Vacuum, quarantineTable(orders)))
        case other => fail(s"an expiry was not skipped: $other")
      }
    finally vacuuming.finish(RunEnd.Succeeded()): Unit
  }

  test("an expiry in flight keeps no vacuum of the table of its source from deleting") {
    // A table of Bronze with three files that it has no longer, and a quarantine beside it.
    val orders = compactedInBronze()
    val table = bronze(orders)
    var vacuum = Option.empty[Vacuums.Outcome]
    val hooks = expiringAt(ExpiryPoint.WithItsLease) { run =>
      // It has been in flight since before the table keeps its files from: a run of the source
      // in its layer, which a vacuum of the table would wait for were it one that writes it.
      inFlightFor(run.id, Keeps)
      oldEnough(table, files = 3)
      vacuum = Some(vacuumElsewhere(orders, Layer.Bronze))
    }

    expired(expiry(orders, hooks = hooks))

    vacuumed(vacuum.value).vacuum.value.end.value.filesDeleted shouldBe 3
  }

  // ---------------------------------------------------------------------------------------------
  // An expiry that failed, or ended without saying what it did
  // ---------------------------------------------------------------------------------------------

  test(
    "an expiry that fails once it has deleted, for a reason that passes, is tried again and " +
      "deletes no more: it says the commit that it made"
  ) {
    val orders = rejecting()
    val table = quarantine(orders)
    val before = versionAt(table)
    val reached = new AtomicInteger
    val hooks = expiringAt(ExpiryPoint.AfterItsDelete) { _ =>
      if (reached.getAndIncrement() == 0)
        throw RunFailedException.transient("the control plane gave no answer")
    }

    val done = expired(expiry(orders, hooks = hooks))

    reached.get shouldBe 2
    versionAt(table) shouldBe before + 1
    val did = done.expired.value
    (did.deleted.delete.value.version, did.deleted.delete.value.rows) shouldBe ((before + 1, 2L))
    val record = runOf(done.run)
    (record.status, record.counts.retries) shouldBe ((RunStatus.Succeeded, Some(1)))
    deletionsOf(done.run).loneElement.result.value.deleted shouldBe did.deleted
  }

  /** An expiry that dies at a point of its own: its run running, and the lease of its table held. */
  private def diesAt(point: ExpiryPoint, of: Source, table: TableLocation): RunId = {
    intercept[Died](expiry(of, hooks = expiringAt(point)(_ => throw new Died)))
    val dead = holderOf(table).value
    runOf(dead).status shouldBe RunStatus.Running
    runsOut(leaseOf(table))
    dead
  }

  test("an expiry that died once it had deleted is said by the next expiry of its quarantine") {
    val orders = rejecting()
    val table = quarantine(orders)
    val before = versionAt(table)

    val dead = diesAt(ExpiryPoint.AfterItsDelete, orders, table)
    quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv")
    deletionsOf(dead).loneElement.result shouldBe None

    val (next, logged) =
      CapturedLogs.under(classOf[Expirations].getName, Level.INFO) {
        expired(expiry(orders))
      }

    // The run that died is ended as abandoned, and what its commit says is said of it, by the
    // run that read it in the log of the table.
    runOf(dead).status shouldBe RunStatus.Abandoned
    val found = deletionsOf(dead).loneElement.result.value
    (found.foundBy, found.lookedFrom) shouldBe ((Some(next.run), Some(before + 1)))
    val deleted = found.deleted.delete.value
    (deleted.version, deleted.rows, found.deleted.purge) shouldBe ((before + 1, 2L, None))
    logged.map(_.message).filter(_.contains(dead.toString)).loneElement should include(
      s"had deleted 2 records from it, in its version ${before + 1}"
    )
    // The next had nothing left to delete.
    next.expired.value.deleted shouldBe Deleted.Nothing
    versionAt(table) shouldBe before + 1
    holderOf(table) shouldBe None
  }

  test("an expiry that died before it deleted is found to have committed nothing") {
    val orders = rejecting()
    val table = quarantine(orders)
    val before = versionAt(table)

    val dead = diesAt(ExpiryPoint.BeforeItsDelete, orders, table)
    quarantinedOf(orders) should have size 3

    val next = expired(expiry(orders))

    runOf(dead).status shouldBe RunStatus.Abandoned
    val found = deletionsOf(dead).loneElement.result.value
    (found.deleted, found.foundBy) shouldBe ((Deleted.Nothing, Some(next.run)))
    // And the next deletes what it left.
    next.expired.value.deleted.delete.value.rows shouldBe 2L
    versionAt(table) shouldBe before + 1
    quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv")
    assertLedger(orders)
  }

  test("an expiry that died with its lease alone had looked at no table, and the next deletes") {
    val orders = rejecting()
    val table = quarantine(orders)

    val dead = diesAt(ExpiryPoint.WithItsLease, orders, table)

    val next = expired(expiry(orders))

    // Nobody looks for a commit of it: it had not looked at its table.
    (runOf(dead).status, deletionsOf(dead)) shouldBe ((RunStatus.Abandoned, Nil))
    next.expired.value.deleted.delete.value.rows shouldBe 2L
    quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv")
    holderOf(table) shouldBe None
  }

  // Inside its commit, at each point of the LogStore: the commit is in the log of the table
  // once the LogStore has its entry, published or not.
  LogPoint.All.foreach { point =>
    val committed = point != LogPoint.BeforeInsert
    test(
      s"an expiry that dies at $point of its commit is said by the next, with " +
        (if (committed) "what its commit says" else "no commit, and the next deletes")
    ) {
      val orders = rejecting()
      val table = quarantine(orders)
      val before = versionAt(table)

      HookedLogStore.crashAt(point)(inTheLogOf(table.uri))
      try intercept[SimulatedCrash](expiry(orders)).point shouldBe point
      finally HookedLogStore.disarm()
      val dead = holderOf(table).value
      runOf(dead).status shouldBe RunStatus.Running
      runsOut(leaseOf(table))
      // Its source goes on meanwhile, and sets a record more apart.
      toBronze(orders, "f4.csv", withARejected(4), justNow.plusSeconds(60))

      val next = expired(expiry(orders))

      runOf(dead).status shouldBe RunStatus.Abandoned
      val found = deletionsOf(dead).loneElement.result.value
      (found.foundBy, found.deleted.delete.map(d => d.version -> d.rows)) shouldBe
        ((Some(next.run), Option.when(committed)((before + 1, 2L))))
      // What it left to delete, the next deletes: the two records, once.
      next.expired.value.deleted.delete.map(_.rows) shouldBe Option.when(!committed)(2L)
      quarantinedOf(orders).map(_._2) shouldBe Seq("f3.csv", "f4.csv")
      holderOf(table) shouldBe None
      // And once: the expiry after it looks for nothing.
      val after = expired(expiry(orders))
      after.expired.value.deleted shouldBe Deleted.Nothing
      deletionsOf(dead).loneElement.result.value.foundBy shouldBe Some(next.run)
      assertLedger(orders)
    }
  }
}
