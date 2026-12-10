package lakehouse.ingestion.it.compaction

import java.time.{Clock, Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.concurrent.{Await, Promise}
import scala.util.Try

import lakehouse.ingestion.core.config._
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.Leases
import lakehouse.ingestion.engine.delta.{CommitMetadata, Lake}
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.engine.{FaultPoint, IngestionService}
import lakehouse.ingestion.it.silver.SilverRunsSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.TimeLimitedCells
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, HookedLogStore}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The compaction of a table beside the runs that write it, for real (discovery §17, P11.8;
 * ADR-0031, ADR-0033 §5): a run of its own under the lease of its table, whose commit says its
 * run and is held to its epoch, and which a write of what it compacts fails, and fails.
 *
 * '''The other writer commits at the commit of the one that is looked at''', at a hook of the
 * LogStore, the moment that commit is about to take its version: a run of a source, into Bronze
 * or into Silver, or another compaction. What Delta then says is Delta's own, with nothing of it
 * thrown by a test. It runs in this JVM as another process would, in a session and on a thread
 * of its own; the lock that Delta holds on the log of a table while it commits to it, which two
 * processes do not share, is off for the suite, as in `SilverConflictSpec`.
 *
 * Every test of a source that was run into Silver ends with the ledger of that sequence
 * (`SilverRunsSuite`): a compaction changes nothing of what the control plane and a table say of
 * each other.
 */
final class CompactionSpec
    extends AnyFunSuite
    with Matchers
    with LoneElement
    with SilverRunsSuite
    with TimeLimitedCells {

  override protected def cellTimeLimit: FiniteDuration = 3.minutes

  override protected def sparkConf: Map[String, String] =
    super.sparkConf
      .updated("spark.delta.logStore.file.impl", classOf[HookedLogStore].getName)
      .updated("spark.databricks.delta.commitLock.enabled", "false")

  // A run tries again for a minute: far longer than a conflict that is met once takes.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 1.minute, firstBackoff = 200.millis, maxBackoff = 1.second)

  private val later = anHourAgo.plusSeconds(60)
  private val laterStill = anHourAgo.plusSeconds(120)

  // ---------------------------------------------------------------------------------------------
  // A compaction, and another writer at a commit
  // ---------------------------------------------------------------------------------------------

  /** The compactions of a process: those of the suite, unless a session of another is given. */
  private def compactionsOn(
      session: SparkSession = spark,
      attempts: Int = Profile.Compaction.Default.attemptsWithoutLease
  ): Compactions =
    new Compactions(
      database,
      session,
      lakeRoot,
      timing,
      retries,
      Profile.Compaction.Default.copy(attemptsWithoutLease = attempts)
    )

  private def compact(of: Source, layer: Layer, quarantine: Boolean = false): Compactions.Outcome =
    compactionsOn().compact(of, versionOf(of), layer, quarantine)

  private def compacted(outcome: Compactions.Outcome): Compactions.Outcome.Done = outcome match {
    case done: Compactions.Outcome.Done => done
    case other => fail(s"nothing was compacted: $other")
  }

  private def notCompacted(outcome: Compactions.Outcome): Compactions.Outcome.Failed =
    outcome match {
      case failed: Compactions.Outcome.Failed => failed
      case other => fail(s"the compaction did not fail: $other")
    }

  /** What another process does: in a session of its own, on a thread of its own. */
  private def elsewhere[T](body: SparkSession => T): T = {
    val done = Promise[T]()
    val thread = new Thread(() => done.complete(Try(body(spark.newSession()))): Unit)
    thread.setName("another writer")
    thread.setDaemon(true)
    thread.start()
    Await.result(done.future, 2.minutes)
  }

  private def serviceOn(session: SparkSession, at: Instant = Now): IngestionService =
    new IngestionService(
      database,
      connectors,
      session,
      lakeRoot,
      timing,
      retries,
      Clock.fixed(at, ZoneOffset.UTC)
    )

  /** A run of a source into Silver, by another writer. */
  private def silverElsewhere(of: Source, others: Seq[SourceId] = Nil): IngestionService.Outcome =
    elsewhere { session =>
      serviceOn(session).run(
        SilverSequence.of(of, others, None, session, lakeRoot, database, stagesFrom),
        versionOf(of),
        None
      )
    }

  /** A batch of Bronze of one file of a source, by another writer. */
  private def bronzeElsewhere(
      of: Source,
      file: String,
      text: String,
      at: Instant
  ): IngestionService.Outcome = {
    drop(of, file, text, at)
    elsewhere(session => serviceOn(session, at.plusSeconds(3600)).run(of, versionOf(of)))
  }

  private def compactElsewhere(of: Source, layer: Layer): Compactions.Outcome =
    elsewhere(session => compactionsOn(session).compact(of, versionOf(of), layer))

  /** Whether a file is of the log of the table at `uri`. */
  private def inTheLogOf(uri: String)(file: Path): Boolean =
    file.toUri.getPath.startsWith(new Path(uri).toUri.getPath + "/_delta_log/")

  /**
   * Runs `run` with another writer at its commits: at the moment each of the next `times`
   * commits to `table` is about to take its version, `another` is done, and the commit goes on
   * once it has ended. What it throws is kept, and not thrown into the commit that it is done
   * under.
   *
   * @return what `run` gave, and what each of the others did
   */
  private def underItsCommits[T, A](table: TableLocation, times: Int = 1)(another: Int => A)(
      run: => T
  ): (T, Seq[Try[A]]) = {
    val met = new AtomicInteger
    val others = ArrayBuffer.empty[Try[A]]
    HookedLogStore.runAt(LogPoint.BeforeInsert, times)(inTheLogOf(table.uri)) { _ =>
      val n = met.incrementAndGet()
      others.synchronized(others += Try(another(n))): Unit
    }
    val outcome =
      try run
      finally HookedLogStore.disarm()
    (outcome, others.toSeq)
  }

  // ---------------------------------------------------------------------------------------------
  // What a table and the control plane have
  // ---------------------------------------------------------------------------------------------

  /** How many files a table has: those of the partition of a source, where one is given. */
  private def filesOf(table: TableLocation, of: Option[Source] = None): Int = {
    val files = DeltaLog.forTable(spark, table.uri).update().allFiles.collect().toSeq
    of.fold(files)(source =>
      files.filter(_.partitionValues.get(EngineColumns.SourceId).contains(source.id.value))
    ).size
  }

  /** The commits of a table, the first of its log first: the version, the operation, what it says. */
  private def commitsOf(table: TableLocation): Seq[(Long, String, Option[String])] = {
    val log = DeltaLog.forTable(spark, table.uri)
    log.update(): Unit
    log.history
      .getHistory(None)
      .map(commit => (commit.version.value, commit.operation, commit.userMetadata))
      .sortBy(_._1)
  }

  private def compactionsIn(table: TableLocation): Seq[(Long, Option[String])] =
    commitsOf(table).collect { case (version, "OPTIMIZE", said) => version -> said }

  /** The lease of the compaction of a table, as a compaction names it. */
  private def leaseOf(table: TableLocation): LeaseKey =
    LeaseKey
      .compaction(new Lake(lakeRoot, spark.sessionState.newHadoopConf()).keyOf(table))
      .value

  private def holderOf(table: TableLocation): Option[RunId] =
    database.run(Leases.find(_, leaseOf(table))).flatMap(_.holder).map(_.run)

  /** A source of files with a table of Silver, and its first two batches there: two files. */
  private def twoFilesInSilver(silverTable: Option[String] = None): Source = {
    val ours = orders(silverTable = silverTable)
    toBronze(ours, "a1.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(ours))
    toBronze(ours, "a2.csv", "id,amount\n3,30\n", later)
    ingested(toSilver(ours))
    filesOf(silver(ours), Some(ours)) shouldBe 2
    ours
  }

  private def amountsOf(of: Source): Seq[(String, String)] =
    silverRows(of).map(row => row._1 -> row._2)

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
        CommitMetadata.compaction(done.run, ours.id, TxnAppId.of(ours.id, Layer.Silver))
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
    tableVersion(orders) shouldBe 0L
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
    // The attempt that it lost is counted as the conflict of any run is.
    val counts = runOf(done.run).counts
    counts.writeConflicts shouldBe Some(1)
    counts.retries shouldBe None
    compactionsIn(silver(ours)).map(_._1) shouldBe Seq(commit.version)
    filesOf(silver(ours), Some(ours)) shouldBe 1
    amountsOf(ours) shouldBe Seq("1" -> "11", "2" -> "20", "3" -> "30")
    holderOfSilver(ours) shouldBe None
  }

  test(
    "a compaction of Silver that loses every attempt that it has with no lease ends as a " +
      "conflict, with nothing compacted"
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
    val failed = notCompacted(outcome)
    failed.failure shouldBe FailureClass.Conflict
    failed.message should include("every attempt that it has with no lease of the sources")
    failed.message should include("(compaction.attempts_without_lease: 2)")
    failed.message should include("Nothing was compacted")
    // Its run says how it tried, and the attempts that it lost; and it gave its lease up.
    val record = runOf(failed.run)
    record.status shouldBe RunStatus.Failed
    record.failure.value.failure shouldBe FailureClass.Conflict
    record.compaction shouldBe Some(Compaction(whole = false, underLeases = false, None))
    record.counts.writeConflicts shouldBe Some(2)
    holderOf(silver(ours)) shouldBe None
    // No commit of it is in the table, and the runs of the source lost nothing by it.
    compactionsIn(silver(ours)) shouldBe empty
    statuses(ours).map(_._2).distinct shouldBe Seq("COMMITTED")
    amountsOf(ours) shouldBe Seq("1" -> "102", "2" -> "20", "3" -> "30")
  }

  // ---------------------------------------------------------------------------------------------
  // One compaction of a table at a time
  // ---------------------------------------------------------------------------------------------

  test("of two compactions of one table, whichever of its sources asks, the second is skipped") {
    val ours = fileSource()
    val theirs = fileSource(table = Some(ours.targets.bronze.table.value))
    toBronze(ours, "a1.csv", "id,name\n1,a\n")
    toBronze(theirs, "t1.csv", "id,name\n7,g\n")
    filesOf(bronze(ours)) shouldBe 2

    val (outcome, others) = underItsCommits(bronze(ours)) { _ =>
      compactElsewhere(theirs, Layer.Bronze)
    }(compact(ours, Layer.Bronze))

    val done = compacted(outcome)
    val skipped = others.loneElement.get match {
      case skipped: Compactions.Outcome.Skipped => skipped
      case other => fail(s"the second compaction was not skipped: $other")
    }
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
        CommitMetadata.compaction(theirs.run, orders.id, TxnAppId.of(orders.id, Layer.Bronze))
      )
    )
    filesOf(table) shouldBe 1
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    assertLedger(orders)
  }
}
