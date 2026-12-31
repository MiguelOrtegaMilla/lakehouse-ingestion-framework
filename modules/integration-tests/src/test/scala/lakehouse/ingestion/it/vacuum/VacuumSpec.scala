package lakehouse.ingestion.it.vacuum

import java.nio.file.{Files, Path}
import java.nio.file.attribute.{FileTime, PosixFilePermissions}
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

import io.circe.Json
import lakehouse.ingestion.core.config.{Source, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.{RunEnded, VacuumPoint}
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.control.LeasedRun
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.vacuum.Vacuums
import lakehouse.ingestion.it.support.{CapturedLogs, TakenAtItsWord}
import lakehouse.ingestion.logstore.{FaultPoint => LogPoint, WriterEpochs}
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import org.apache.logging.log4j.Level
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.LoneElement
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The vacuum of a table (ADR-0034; discovery §17, P12.3): what it deletes and what it does not,
 * what its run says of it, what keeps it from deleting, and what the next vacuum of a table
 * finds of one that ended with no end said. What Delta does with a `VACUUM` is pinned with no
 * code of the engine (`DeltaVacuumContractSpec`), and a vacuum that lost its lease, by the
 * LogStore (`PostgresLogStoreVacuumSpec`).
 */
final class VacuumSpec extends AnyFunSuite with Matchers with LoneElement with VacuumSuite {

  private def openedBy(start: RunStart, of: Source): LeasedRun =
    LeasedRun.open(database, start, versionOf(of), timing, TakenAtItsWord).value

  /** A vacuum of the table of Bronze of a source that holds its lease, and has done nothing. */
  private def vacuumInFlight(of: Source, table: TableLocation): LeasedRun = openedBy(
    starting(of, Layer.Bronze).copy(
      kind = RunKind.Vacuum,
      vacuums = Some(VacuumedTable(of.targets.bronze.table, leaseOf(table)))
    ),
    of
  )

  // ---------------------------------------------------------------------------------------------
  // What it deletes, and what its run says
  // ---------------------------------------------------------------------------------------------

  test(
    "a vacuum deletes what its table has had no longer for the time that it keeps a file, in " +
      "two commits that say its run, and its run says what they say"
  ) {
    // A table of Silver, of which a compaction wrote the partition of its source again.
    val ours = twoFilesInSilver()
    val table = silver(ours)
    keeps(table)
    compacted(compact(ours, Layer.Silver))
    val rows = amountsOf(ours)
    dataFilesIn(table) should have size 3
    oldEnough(table, files = 2)
    val before = versionAt(table)

    val (outcome, ends) = CapturedLogs.endsOf(vacuum(ours, Layer.Silver))
    val done = vacuumed(outcome)

    // The two files that the compaction took away, and the one that it wrote is there.
    dataFilesIn(table) should have size 1
    amountsOf(ours) shouldBe rows
    val did = done.vacuum.value
    did.retentionMillis shouldBe Keeps.toMillis
    val (started, end) = (did.start.value, did.end.value)
    // After the commit that saves the state of the sequence of the table (ADR-0037 §2).
    (started.version, end.version) shouldBe ((before + 2, before + 3))
    started.filesToDelete shouldBe 2
    started.bytesToDelete should be > 0L
    (end.filesDeleted, end.completed) shouldBe ((2L, true))
    did.filesLeft shouldBe None
    done.message should include(s"vacuumed ${ours.targets.silver.value.table}")
    done.message should include("2 files")

    // ADR-0034: its two commits say its run and that they are of a vacuum, and name no batch.
    vacuumsIn(table) shouldBe Seq(
      (before + 2, "VACUUM START", saidBy(done.run, ours, Layer.Silver)),
      (before + 3, "VACUUM END", saidBy(done.run, ours, Layer.Silver))
    )
    // And its run says them, with the version that it looked at its table from, and the moment
    // from which its table kept its files, by the clock of the control plane.
    val record = runOf(done.run)
    record.status shouldBe RunStatus.Succeeded
    record.start.kind shouldBe RunKind.Vacuum
    record.start.vacuums.value shouldBe
      VacuumedTable(ours.targets.silver.value.table, leaseOf(table))
    record.txnAppId shouldBe TxnAppId.of(ours.id, Layer.Silver)
    record.batch shouldBe None
    record.vacuum shouldBe Some(did)
    record.vacuumFrom shouldBe Some(before)
    record.keptFor shouldBe None
    val horizon = did.horizon.value
    val ended = record.finishedAt.value
    horizon should be < ended.minusMillis(Keeps.toMillis - 1)
    horizon should be > record.startedAt.minusMillis(Keeps.toMillis + 1)
    // Its lease is given up, and its log ends with how it ended.
    holderOf(table) shouldBe None
    ends shouldBe Seq(
      done.run.toString -> Map(RunEnded.Outcome -> "success", RunEnded.Status -> "SUCCEEDED")
    )

    // One after it finds nothing to delete, and makes its two commits all the same.
    val again = vacuumed(vacuum(ours, Layer.Silver))
    val nothing = again.vacuum.value
    (nothing.start.value.filesToDelete, nothing.end.value.filesDeleted) shouldBe ((0L, 0L))
    again.message should include("found nothing to delete")
    vacuumsIn(table) should have size 4
    dataFilesIn(table) should have size 1
    // A run of the source into Silver goes on as before.
    toBronze(ours, "a3.csv", "id,amount\n4,40\n", laterStill)
    ingested(toSilver(ours))
    amountsOf(ours).map(_._1) should contain("4")
  }

  test(
    "a vacuum deletes the file that no commit names once it is older than its table keeps a " +
      "file, and leaves one that is not"
  ) {
    val orders = fileSource()
    toBronze(orders, "f1.csv", "id,name\n1,a\n")
    val table = bronze(orders)
    keeps(table, 1.hour)
    // What a write that died before its commit left: two hours ago, and a moment ago.
    val old = stray(table, "left-long-ago", Instant.now().minusSeconds(7200))
    val young = stray(table, "left-now", Instant.now())
    oldEnough(table, files = 1)

    val did = vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value

    // Whole, and not by the log alone, which names neither.
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((1L, 1L))
    Files.exists(old) shouldBe false
    Files.exists(young) shouldBe true
    rowsOf(orders).map(_._1) shouldBe Seq("1")
    assertLedger(orders)
  }

  test("the quarantine of a source is vacuumed as its table is, under a lease of its own") {
    val orders = fileSource(rejected = Some("0.9"))
    Seq("f1" -> anHourAgo, "f2" -> later, "f3" -> laterStill).zipWithIndex.foreach {
      case ((file, at), n) =>
        toBronze(orders, s"$file.csv", s"id,name\n$n,a\n9$n,b,one value too many\n", at)
    }
    val table = quarantine(orders)
    keeps(table)
    compacted(compact(orders, Layer.Bronze, quarantine = true))
    val before = quarantinedOf(orders)
    oldEnough(table, files = 3)

    val done = vacuumed(vacuum(orders, Layer.Bronze, quarantine = true))

    done.vacuum.value.end.value.filesDeleted shouldBe 3
    dataFilesIn(table) should have size 1
    quarantinedOf(orders) shouldBe before
    // The table of the source is as it was: it is another table, with a lease of its own.
    dataFilesIn(bronze(orders)) should have size 3
    vacuumsIn(bronze(orders)) shouldBe empty
    runOf(done.run).start.vacuums.value shouldBe
      VacuumedTable(quarantineTable(orders), leaseOf(table))
    done.message should include(s"vacuumed ${quarantineTable(orders)}")
    assertLedger(orders)
  }

  // ---------------------------------------------------------------------------------------------
  // The log of its table (ADR-0035)
  // ---------------------------------------------------------------------------------------------

  private def logOf(table: TableLocation): Path = directoryOf(table).resolve("_delta_log")

  /** The versions whose commit the log of a table has. */
  private def commitsIn(table: TableLocation): Seq[Long] =
    Using.resource(Files.list(logOf(table))) { files =>
      files
        .iterator()
        .asScala
        .map(_.getFileName.toString)
        .collect { case name if name.matches("\\d{20}\\.json") => name.take(20).toLong }
        .toVector
        .sorted
    }

  /** The temporary files that the LogStore keeps of the commits of a table. */
  private def tempsIn(table: TableLocation): Seq[String] = {
    val directory = logOf(table).resolve(".tmp")
    if (!Files.isDirectory(directory)) Nil
    else
      Using.resource(Files.list(directory))(
        _.iterator().asScala.map(_.getFileName.toString).toVector
      )
  }

  test(
    "a vacuum collects the temporary files of the commits of its table that nothing needs, " +
      "and says what it left of its log"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val before = versionAt(table)
    // A copy of each commit of the table, which says the least and greatest value of the
    // columns of each file that it added.
    val copies = tempsIn(table)
    copies should have size before + 1
    // And two files that no commit is of, as a writer that died before it took a version
    // leaves one: of before the table keeps its files from, and of now.
    def orphan(name: String, at: Instant): Path = {
      val file = Files.write(logOf(table).resolve(".tmp").resolve(name), Array[Byte](1))
      Files.setLastModifiedTime(file, FileTime.from(at))
      file
    }
    val old = orphan(f"${99L}%020d.json.left-long-ago", Instant.now().minusSeconds(7200))
    val young = orphan(f"${99L}%020d.json.left-now", Instant.now().plusSeconds(60))

    val done = vacuumed(vacuum(orders, Layer.Bronze))

    val did = done.vacuum.value
    val end = did.end.value.version
    // The commit that saves the state of the sequence of the table, and its two.
    end shouldBe before + 3
    // A checkpoint of the version of its end; nothing of the log is old enough to go. The
    // copies of its commits, those of the vacuum among them, and the old file of no commit
    // are collected; the young one stays.
    did.log.value shouldBe
      Vacuum.Log(checkpoint = end, firstCommit = 0, tempsRemoved = before + 5, tempsKept = 1)
    tempsIn(table) shouldBe Seq(young.getFileName.toString)
    Files.exists(old) shouldBe false
    Files.exists(logOf(table).resolve(f"$end%020d.checkpoint.parquet")) shouldBe true
    commitsIn(table) shouldBe (0L to end)
    runOf(done.run).vacuum shouldBe Some(did)
    done.message should include(
      s"Its log has a checkpoint of version $end and the commits from version 0 on, and " +
        s"${before + 5} temporary files of its commits were collected (1 left)"
    )
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")

    // The table keeps its log for a day, and what it has up to that checkpoint is of forty
    // days ago: the next vacuum writes a checkpoint, and Delta takes the commits before the
    // last one out of the log. The table reads as it did.
    spark
      .sql(
        s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES " +
          "('delta.logRetentionDuration' = 'interval 1 days', " +
          s"'delta.deletedFileRetentionDuration' = 'interval ${Keeps.toSeconds} seconds')"
      )
      .collect()
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    (0L to end).foreach { version =>
      Files.setLastModifiedTime(logOf(table).resolve(f"$version%020d.json"), fortyDaysAgo)
    }
    DeltaLog.clearCache()

    val again = vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value

    val left = again.log.value
    (left.checkpoint, left.firstCommit) shouldBe ((end + 3, end))
    commitsIn(table) shouldBe (end to end + 3)
    // The copies of the commits since, which are published: that of the operator and the two
    // of this vacuum.
    (left.tempsRemoved, left.tempsKept) shouldBe ((3L, 1L))
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    // And a run of the source goes on as before.
    toBronze(orders, "f4.csv", "id,name\n4,d\n", laterStill)
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3", "4")
    assertLedger(orders)
  }

  test("a table that is not there yet has nothing to vacuum: the run ends well, and says none") {
    val orders = fileSource()

    val done = vacuumed(vacuum(orders, Layer.Bronze))

    done.vacuum shouldBe None
    done.message should include("there is nothing to vacuum")
    val record = runOf(done.run)
    (record.status, record.vacuum, record.vacuumFrom) shouldBe
      ((RunStatus.Succeeded, None, None))
    isThere(bronze(orders)) shouldBe false
  }

  // ---------------------------------------------------------------------------------------------
  // What keeps it from deleting
  // ---------------------------------------------------------------------------------------------

  test(
    "a vacuum deletes nothing while a run that writes its table has been in flight since " +
      "before the table keeps its files from, and says which run"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    // A run of the source into Bronze in the middle of its batch, for longer than the table
    // keeps a file less the margin: a file of its write may be as old as what a VACUUM deletes.
    val writer = openedBy(starting(orders, Layer.Bronze), orders)
    inFlightFor(writer.start.id, Keeps - Margin + 500.millis)

    val (outcome, ends) = CapturedLogs.endsOf(vacuum(orders, Layer.Bronze))
    val kept = keptBack(outcome)

    kept.writer.run shouldBe writer.start.id
    (kept.writer.source, kept.writer.kind, kept.writer.leaseRanOut) shouldBe
      ((orders.id, RunKind.Regular, false))
    kept.message should include(s"deleted nothing in ${orders.targets.bronze.table}")
    kept.message should include(s"the run ${writer.start.id} of ${orders.id} (regular)")
    kept.message should include("vacuum.guard_margin, 2s")
    kept.message should include(s"It holds the lease of ${LeaseKey.of(orders.id, Layer.Bronze)}")
    // And how that run is ended, should it have died: a vacuum is kept back until it is.
    kept.message should include(
      s"If it has died, its lease runs out, and it is ended then by a run of its sequence " +
        s"(run --source ${orders.id}), which takes the lease over and ends it"
    )
    // Nothing of it is in the table, and every file is where it was.
    vacuumsIn(table) shouldBe empty
    dataFilesIn(table) should have size 4
    // Its run failed, for a reason that passes, and says the run, by what it went and no commit.
    val record = runOf(kept.run)
    record.status shouldBe RunStatus.Failed
    record.failure.map(_.failure) shouldBe Some(FailureClass.Transient)
    record.keptFor shouldBe Some(writer.start.id)
    record.vacuumFrom shouldBe None
    val went = record.vacuum.value
    (went.retentionMillis, went.start, went.end) shouldBe ((Keeps.toMillis, None, None))
    went.horizon.value.plusMillis(Margin.toMillis) should be > runOf(writer.start.id).startedAt
    holderOf(table) shouldBe None
    ends shouldBe Seq(
      kept.run.toString -> Map(
        RunEnded.Outcome -> "failure",
        RunEnded.Status -> "FAILED",
        RunEnded.ErrorClass -> "transient"
      )
    )

    // Its lease runs out, and nothing takes it over: it may go on all the same, and it counts.
    runsOut(LeaseKey.of(orders.id, Layer.Bronze))
    val stillKept = keptBack(vacuum(orders, Layer.Bronze))
    stillKept.writer.leaseRanOut shouldBe true
    stillKept.message should include("ran out, and no run has taken it over: it may have died")
    stillKept.message should include(
      s"It is ended by a run of its sequence (run --source ${orders.id}), which takes the " +
        "lease over and ends it"
    )
    dataFilesIn(table) should have size 4

    // A run of the source takes the lease over, ends it, and ends: the vacuum deletes.
    val next = openedBy(starting(orders, Layer.Bronze), orders)
    runOf(writer.start.id).status shouldBe RunStatus.Abandoned
    next.finish(RunEnd.Succeeded()) shouldBe true
    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 3
    dataFilesIn(table) should have size 1
    // Neither of those that deleted nothing left anything for another to look for.
    vacuumFoundOf(kept.run) shouldBe None
    vacuumFoundOf(stillKept.run) shouldBe None
  }

  test(
    "a vacuum deletes nothing while a run that another ended is in turn still: the epoch " +
      "that it announced is in force, and it would commit what it wrote"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val key = LeaseKey.of(orders.id, Layer.Bronze)
    val conf = spark.sessionState.newHadoopConf()
    // A run of the source into Bronze that announced its epoch, and stalled in the middle of
    // its batch, for longer than the table keeps a file less the margin.
    val stalled = openedBy(starting(orders, Layer.Bronze), orders)
    val turn = WriterEpoch(key.value, stalled.epoch.value)
    val by = stalled.start.id.uuid
    WriterEpochs.announce(conf, turn, by).isOf(turn, by) shouldBe true
    inFlightFor(stalled.start.id, Keeps - Margin + 500.millis)
    // Its lease runs out, and the run that takes it over ends before it announces an epoch of
    // its own: its configuration was refused, the store did not answer, or it was killed.
    runsOut(key)
    val relief = openedBy(starting(orders, Layer.Bronze), orders)
    runOf(stalled.start.id).status shouldBe RunStatus.Abandoned
    relief.finish(RunEnd.Failed(FailureClass.Permanent, "its configuration was refused")) shouldBe
      true
    // No run is in flight, and the store holds the one that stalled in turn: it commits yet.
    WriterEpochs.announce(conf, turn, by).isOf(turn, by) shouldBe true

    val kept = keptBack(vacuum(orders, Layer.Bronze))
    kept.writer.run shouldBe stalled.start.id
    (kept.writer.source, kept.writer.kind, kept.writer.abandonedInTurn) shouldBe
      ((orders.id, RunKind.Regular, Some(turn.epoch)))
    kept.message should include(s"deleted nothing in ${orders.targets.bronze.table}")
    kept.message should include(s"the run ${stalled.start.id} of ${orders.id} (regular)")
    // Why it counts, and what puts it out of turn: the command, whole.
    kept.message should include(
      s"Another run took its lease, of $key, and ended it, and announced no epoch of its own: " +
        s"the epoch that it announced, ${turn.epoch}, is in force still, and a process of it " +
        "that goes on commits what it wrote. It is put out of turn by a run of its sequence " +
        s"(run --source ${orders.id}), which announces a later epoch. Where ${orders.id} is " +
        "disabled (enabled: false), it is enabled first: a run of it does nothing while it " +
        "is. A vacuum that is asked for once a later epoch of that lease is in force deletes " +
        "what there is to delete"
    )
    vacuumsIn(table) shouldBe empty
    dataFilesIn(table) should have size 4
    val record = runOf(kept.run)
    (record.status, record.failure.map(_.failure), record.keptFor) shouldBe
      ((RunStatus.Failed, Some(FailureClass.Transient), Some(stalled.start.id)))
    // And a dry run says the same of it.
    val dry = vacuumsOn().wouldVacuum(orders, Layer.Bronze)(_ => ()).found.value
    dry.keptFor.map(_.run) shouldBe Some(stalled.start.id)

    // A run of the source that announces its epoch puts it out of turn: the vacuum deletes.
    val next = openedBy(starting(orders, Layer.Bronze), orders)
    val later = WriterEpoch(key.value, next.epoch.value)
    WriterEpochs.announce(conf, later, next.start.id.uuid).isOf(later, next.start.id.uuid) shouldBe
      true
    next.finish(RunEnd.Succeeded()) shouldBe true
    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 3
    dataFilesIn(table) should have size 1
  }

  test(
    "a run in flight that does not write the table, or that started after the table keeps its " +
      "files from, keeps no vacuum from deleting"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    // Of another source, which the configuration does not give the table to; and of the
    // source itself, into another layer.
    val another = fileSource()
    val others = Seq(
      openedBy(starting(another, Layer.Bronze), another),
      openedBy(starting(orders, Layer.Silver), orders)
    )
    others.foreach(run => inFlightFor(run.start.id, Keeps - Margin + 500.millis))

    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 3

    // And of a source that writes it, where the configuration gives the table to it too.
    val theirs = fileSource(table = Some(orders.targets.bronze.table.value))
    val writer = openedBy(starting(theirs, Layer.Bronze), theirs)
    inFlightFor(writer.start.id, Keeps - Margin + 500.millis)
    vacuumed(vacuum(orders, Layer.Bronze))
    keptBack(vacuum(orders, Layer.Bronze, others = Seq(theirs.id))).writer.run shouldBe
      writer.start.id
    // A table that keeps its files for an hour is in no danger from a run of seconds.
    keeps(table, 1.hour)
    vacuumed(vacuum(orders, Layer.Bronze, others = Seq(theirs.id)))
    (others :+ writer).foreach(_.finish(RunEnd.Succeeded()) shouldBe true)
  }

  test(
    "a run with a batch planned for the table keeps a vacuum from deleting, though the " +
      "configuration gives the table to its source no longer, and the vacuum says how to end it"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    // A source that the table was given to when its run started, and its batch was planned;
    // the configuration that the vacuum is asked with gives the table to the other alone.
    val theirs = fileSource()
    val writer = openedBy(starting(theirs, Layer.Bronze), theirs)
    val planned = writer.plan(Json.obj("files" -> Json.arr()), table).id
    inFlightFor(writer.start.id, Keeps - Margin + 500.millis)

    val kept = keptBack(vacuum(orders, Layer.Bronze))

    kept.writer.run shouldBe writer.start.id
    (kept.writer.planned, kept.writer.byItsBatchAlone) shouldBe ((Some(planned.seq), true))
    kept.message should include(
      s"the run ${writer.start.id} of ${theirs.id} (regular) writes the table, which its " +
        s"batch ${planned.seq} was planned for, though the configuration does not give the " +
        s"table to ${theirs.id} now, and started at"
    )
    kept.message should include(
      s"finishes its batch ${planned.seq}, or by giving that batch up (abandon-batch --source " +
        s"${theirs.id} --batch ${planned.seq} --reason <text>)"
    )
    runOf(kept.run).keptFor shouldBe Some(writer.start.id)
    dataFilesIn(table) should have size 4
    // The quarantine of the source is not the table of that batch: its own runs write it.
    vacuumed(vacuum(orders, Layer.Bronze, quarantine = true))

    // The batch is given up, and its run ends with it: the vacuum deletes.
    val gaveUp = RunEnd.Failed(FailureClass.Transient, "its files changed")
    writer.abandon(planned, "its files changed", None, gaveUp) shouldBe true
    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 3
    dataFilesIn(table) should have size 1
  }

  test(
    "a table that keeps its files for less than the margin of the guard is vacuumed by no run"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    keeps(table, 1.second)
    oldEnough(table, files = 3)

    val failed = notVacuumed(vacuum(orders, Layer.Bronze))

    failed.failure shouldBe FailureClass.Permanent
    failed.message should include("keeps a file that it has no longer for 1s")
    failed.message should include("which is less than vacuum.guard_margin, 2s")
    vacuumsIn(table) shouldBe empty
    dataFilesIn(table) should have size 4
    val record = runOf(failed.run)
    (record.status, record.vacuum, record.vacuumFrom, record.keptFor) shouldBe
      ((RunStatus.Failed, None, None, None))
    holderOf(table) shouldBe None
    // With a margin that the table is above, it is.
    vacuumed(vacuumsOn(margin = 1.second).vacuum(orders, versionOf(orders), Layer.Bronze))
    dataFilesIn(table) should have size 1
  }

  test(
    "a vacuum that takes more than half the margin from its look for the runs in flight to " +
      "its VACUUM starts none, and looks again"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    // Held once between the two, as a process that is stopped there.
    val held = new AtomicInteger
    val hooks = vacuumingAt(VacuumPoint.BeforeItsVacuum) { _ =>
      if (held.getAndIncrement() == 0) Thread.sleep(Margin.toMillis / 2 + 200)
    }

    val done = vacuumed(vacuumsOn(hooks = hooks).vacuum(orders, versionOf(orders), Layer.Bronze))

    held.get shouldBe 2
    // One VACUUM, at the second look: the first deleted nothing, and committed nothing.
    vacuumsIn(table) should have size 2
    done.vacuum.value.end.value.filesDeleted shouldBe 3
    runOf(done.run).counts.retries shouldBe Some(1)
  }

  // ---------------------------------------------------------------------------------------------
  // Beside a compaction, and beside another vacuum
  // ---------------------------------------------------------------------------------------------

  test(
    "a vacuum and a compaction of one table run one at a time, and so do two vacuums: the " +
      "second is skipped"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)

    // A compaction holds the lease of the table: the vacuum is skipped, and deletes nothing.
    val compacting = openedBy(
      starting(orders, Layer.Bronze).copy(
        kind = RunKind.Compact,
        compacts = Some(CompactedTable(orders.targets.bronze.table, leaseOf(table)))
      ),
      orders
    )
    val (outcome, ends) = CapturedLogs.endsOf(vacuum(orders, Layer.Bronze))
    val skipped = outcome match {
      case skipped: Vacuums.Outcome.Skipped => skipped
      case other => fail(s"the vacuum was not skipped: $other")
    }
    (skipped.holder, skipped.table) shouldBe ((compacting.start.id, orders.targets.bronze.table))
    val record = runOf(skipped.run)
    (record.status, record.skippedFor) shouldBe
      ((RunStatus.SkippedLocked, Some(compacting.start.id)))
    record.start.vacuums.value.lease shouldBe leaseOf(table)
    ends shouldBe Seq(
      skipped.run.toString ->
        Map(RunEnded.Outcome -> "unknown", RunEnded.Status -> "SKIPPED_LOCKED")
    )
    dataFilesIn(table) should have size 4
    compacting.finish(RunEnd.Succeeded(compaction = Some(Compaction(true, false, None)))) shouldBe
      true

    // A vacuum holds it: a compaction of the table is skipped, and so is another vacuum of it.
    val others = Seq.newBuilder[Any]
    val hooks = vacuumingAt(VacuumPoint.BeforeItsVacuum) { _ =>
      others += compactElsewhere(orders, Layer.Bronze)
      others += vacuumElsewhere(orders, Layer.Bronze)
    }
    val done = vacuumed(vacuumsOn(hooks = hooks).vacuum(orders, versionOf(orders), Layer.Bronze))

    others.result() match {
      case Seq(compaction: Compactions.Outcome.Skipped, another: Vacuums.Outcome.Skipped) =>
        (compaction.holder, another.holder) shouldBe ((done.run, done.run))
      case other => fail(s"the two were not skipped: $other")
    }
    done.vacuum.value.end.value.filesDeleted shouldBe 3
    vacuumsIn(table) should have size 2
    assertLedger(orders)
  }

  // ---------------------------------------------------------------------------------------------
  // What it could not delete, and what failed after it
  // ---------------------------------------------------------------------------------------------

  test(
    "a vacuum that the storage does not let delete a file fails, and says both its commits; " +
      "the next deletes what is left"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    // The directory of the table lets nothing in it be deleted; that of its log is another.
    val directory = directoryOf(table)
    val takenAway = {
      val has = spark.read.format("delta").load(table.uri).inputFiles.map(_.split('/').last)
      dataFilesIn(table).map(_.getFileName.toString).filterNot(has.contains)
    }
    takenAway should have size 3
    val asItWas = Files.getPosixFilePermissions(directory)
    Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("r-xr-xr-x"))
    assume(!Files.isWritable(directory), "whoever runs this may write whatever a directory says")

    val (failed, logged) = CapturedLogs.under(classOf[Vacuums].getName, Level.DEBUG) {
      try notVacuumed(vacuum(orders, Layer.Bronze))
      finally Files.setPosixFilePermissions(directory, asItWas): Unit
    }

    // Delta says that it completed, and of the files that it left nothing but a count: the
    // run says so, and fails for a reason that may pass.
    failed.failure shouldBe FailureClass.Transient
    failed.message should include("did not delete all that it was to delete")
    failed.message should include("3 files that the storage did not let it delete are still there")
    dataFilesIn(table) should have size 4
    val record = runOf(failed.run)
    record.status shouldBe RunStatus.Failed
    val did = record.vacuum.value
    (did.start.value.filesToDelete, did.end.value.filesDeleted, did.end.value.completed) shouldBe
      ((3L, 0L, true))
    did.filesLeft shouldBe Some(3L)
    // It said both its commits: there is nothing of it for another to look for.
    val next = vacuumed(vacuum(orders, Layer.Bronze))
    vacuumFoundOf(failed.run) shouldBe None
    next.vacuum.value.end.value.filesDeleted shouldBe 3
    dataFilesIn(table) should have size 1
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
    // It names none of them where a message is kept: a path under a table has in it the
    // values that the table is partitioned by, which are of the source (D-118). Not in what
    // the run says, nor in its row, nor in its log from INFO up; and it says where they are.
    failed.message should include(
      "A dry run gives the path of each, on its output alone (vacuum --source " +
        s"${orders.id} --layer bronze --dry-run)"
    )
    takenAway.foreach { file =>
      failed.message should not include file
      record.failure.value.message should not include file
      logged
        .filter(_.level.isMoreSpecificThan(Level.INFO))
        .foreach(_.message should not include file)
      // At DEBUG it does, for who looks at the storage.
      logged.filter(_.level == Level.DEBUG).map(_.message).mkString should include(file)
    }
  }

  test(
    "a directory that holds a file which is not old enough fails no vacuum, though Delta " +
      "counts it and cannot delete it; one with nothing in it that the storage keeps fails it"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 3
    // What a write that died before its commit leaves, where it wrote the first file of a
    // directory: no file of the table is in it, and its file is younger than the table keeps
    // one for, whenever the vacuum comes.
    val directory = directoryOf(table)
    val young = Files.createDirectory(directory.resolve("young"))
    val stray = Files.write(young.resolve("part-00000-stray.snappy.parquet"), Array[Byte](1))
    Files.setLastModifiedTime(stray, FileTime.from(Instant.now().plus(1, ChronoUnit.HOURS)))

    val (done, logged) =
      CapturedLogs.under(classOf[Vacuums].getName, Level.DEBUG)(
        vacuumed(vacuum(orders, Layer.Bronze))
      )

    val did = done.vacuum.value
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((1L, 0L))
    // By how many, and never by its name, which a directory of a partition has a value in.
    done.message should include(
      "1 directory that Delta counted among what it was to delete is still there: it holds"
    )
    done.message should not include "young"
    logged
      .filter(_.level.isMoreSpecificThan(Level.INFO))
      .foreach(_.message should not include "young")
    logged.filter(_.level == Level.DEBUG).map(_.message).mkString should include("young")
    did.log.value.checkpoint shouldBe versionAt(table)
    Files.exists(stray) shouldBe true

    // A directory with nothing in it is one that a VACUUM deletes. Where the storage does not
    // let it, the count that Delta gives is one more than the directories that hold a file.
    val empty = Files.createDirectory(directory.resolve("empty"))
    val asItWas = Files.getPosixFilePermissions(directory)
    Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("r-xr-xr-x"))
    assume(!Files.isWritable(directory), "whoever runs this may write whatever a directory says")

    val failed =
      try notVacuumed(vacuum(orders, Layer.Bronze))
      finally Files.setPosixFilePermissions(directory, asItWas): Unit

    failed.failure shouldBe FailureClass.Transient
    failed.message should include("did not delete all that it was to delete")
    failed.message should include("1 directory with nothing in it is still there. ")
    failed.message should not include "empty"
    val left = runOf(failed.run).vacuum.value
    (left.start.value.filesToDelete, left.end.value.filesDeleted) shouldBe ((2L, 0L))
    Files.exists(empty) shouldBe true
    // Once it may, the next deletes it, and leaves the other.
    vacuumed(vacuum(orders, Layer.Bronze)).vacuum.value.end.value.filesDeleted shouldBe 1
    Files.exists(empty) shouldBe false
    Files.exists(stray) shouldBe true
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
  }

  test(
    "a vacuum that fails once its VACUUM has ended, for a reason that passes, is tried again " +
      "and vacuums no more: it says the commits that it made"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val reached = new AtomicInteger
    val hooks = vacuumingAt(VacuumPoint.AfterItsVacuum) { _ =>
      if (reached.getAndIncrement() == 0)
        throw RunFailedException.transient("the storage gave no answer")
    }

    val done = vacuumed(vacuumsOn(hooks = hooks).vacuum(orders, versionOf(orders), Layer.Bronze))

    // It got to its VACUUM once: tried again, it found its two commits, and ended with them.
    reached.get shouldBe 1
    vacuumsIn(table) should have size 2
    val did = done.vacuum.value
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((3L, 3L))
    did.horizon should not be empty
    val record = runOf(done.run)
    (record.status, record.vacuum, record.counts.retries) shouldBe
      ((RunStatus.Succeeded, Some(did), Some(1)))
    dataFilesIn(table) should have size 1
  }

  test(
    "a vacuum that is tried again once its VACUUM has ended is held to the time that it " +
      "looked with, and not to what its table keeps its files for by then"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val reached = new AtomicInteger
    // The table comes to keep its files for longer once the VACUUM has ended, and the run
    // fails there, for a reason that passes.
    val hooks = vacuumingAt(VacuumPoint.AfterItsVacuum) { _ =>
      if (reached.getAndIncrement() == 0) {
        keeps(table, Keeps * 2)
        throw RunFailedException.transient("the storage gave no answer")
      }
    }

    val done = vacuumed(vacuumsOn(hooks = hooks).vacuum(orders, versionOf(orders), Layer.Bronze))

    // Its VACUUM went by the time that it looked for the runs in flight with: it did all, well.
    reached.get shouldBe 1
    val did = done.vacuum.value
    (did.retentionMillis, did.end.value.filesDeleted) shouldBe ((Keeps.toMillis, 3L))
    runOf(done.run).status shouldBe RunStatus.Succeeded
    dataFilesIn(table) should have size 1
  }

  test(
    "a vacuum that fails once it has looked at the log of its table, for a reason that " +
      "passes, is tried again: it vacuums no more, looks at the log again, and says what it left"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val before = versionAt(table)
    val reached = new AtomicInteger
    val hooks = vacuumingAt(VacuumPoint.AfterItsLog) { _ =>
      if (reached.getAndIncrement() == 0)
        throw RunFailedException.transient("the control plane gave no answer")
    }

    val done = vacuumed(vacuumsOn(hooks = hooks).vacuum(orders, versionOf(orders), Layer.Bronze))

    // Its two commits once, and the log looked at twice: the first time collected the copies
    // of the commits of the table, and the second found none left.
    reached.get shouldBe 2
    vacuumsIn(table) should have size 2
    val did = done.vacuum.value
    (did.start.value.filesToDelete, did.end.value.filesDeleted) shouldBe ((3L, 3L))
    did.log.value shouldBe
      Vacuum.Log(checkpoint = before + 3, firstCommit = 0, tempsRemoved = 0, tempsKept = 0)
    tempsIn(table) shouldBe empty
    val record = runOf(done.run)
    (record.status, record.vacuum, record.counts.retries) shouldBe
      ((RunStatus.Succeeded, Some(did), Some(1)))
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3")
  }

  // ---------------------------------------------------------------------------------------------
  // What the next vacuum finds of one that ended with no end said
  // ---------------------------------------------------------------------------------------------

  test(
    "a vacuum that died between its two commits is said by the next vacuum of its table, " +
      "which deletes what it left"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)
    val before = versionAt(table)

    // The commit of its start is published, and it dies before it deletes anything.
    val dead = diesAtCommit(1, LogPoint.AfterPublish, table)(vacuum(orders, Layer.Bronze))
    vacuumsIn(table).map(_._2) shouldBe Seq("VACUUM START")
    dataFilesIn(table) should have size 4
    runOf(dead).vacuumFrom shouldBe Some(before)

    val (next, logged) = CapturedLogs.under(classOf[Vacuums].getName, Level.INFO) {
      vacuumed(vacuum(orders, Layer.Bronze))
    }

    // It took the lease over and ended the dead one, whose row stays as it ended; and it wrote
    // what the log has of it: the commit of its start, and none of its end.
    val abandoned = runOf(dead)
    (abandoned.status, abandoned.vacuum) shouldBe ((RunStatus.Abandoned, None))
    vacuumFoundOf(dead) shouldBe Some(next.run -> Some(FoundCommits(3, None, None)))
    logged.map(_.message).filter(_.contains(s"the run $dead, a vacuum of")).loneElement should (
      include("ended halfway and is marked ABANDONED") and
        include(s"at version ${before + 2} it was to delete 3 files") and
        include("How many of them it deleted is not known")
    )
    // And it deleted what that one was to delete, with two commits of its own.
    next.vacuum.value.end.value.filesDeleted shouldBe 3
    vacuumsIn(table).map(_._2) shouldBe Seq("VACUUM START", "VACUUM START", "VACUUM END")
    dataFilesIn(table) should have size 1
    // Once: the vacuum after it looks for nothing.
    val after = vacuumed(vacuum(orders, Layer.Bronze))
    vacuumFoundOf(dead).value._1 shouldBe next.run
    vacuumFoundOf(next.run) shouldBe None
    vacuumFoundOf(after.run) shouldBe None
    assertLedger(orders)
  }

  test(
    "a vacuum that died after its two commits, and one that failed after them, are said by " +
      "the next with what both commits say; one that died before it looked is not looked for"
  ) {
    val orders = compactedInBronze()
    val table = bronze(orders)
    oldEnough(table, files = 3)

    // One that takes the lease and dies before it looks at the table.
    val blind = vacuumInFlight(orders, table)
    blind.close()
    runsOut(leaseOf(table))
    // One that dies as the commit of its end is published: it deleted, and said nothing.
    val dead = diesAtCommit(2, LogPoint.AfterPublish, table)(vacuum(orders, Layer.Bronze))
    dataFilesIn(table) should have size 1
    // And one that fails after its VACUUM with what nothing classifies, and says no commit.
    val hooks = vacuumingAt(VacuumPoint.AfterItsVacuum) { _ =>
      throw new IllegalStateException("a mistake of the application")
    }
    val failed =
      notVacuumed(vacuumsOn(hooks = hooks).vacuum(orders, versionOf(orders), Layer.Bronze))
    failed.failure shouldBe FailureClass.Internal
    val itsRow = runOf(failed.run)
    (itsRow.status, itsRow.vacuum.value.start, itsRow.vacuumFrom.nonEmpty) shouldBe
      ((RunStatus.Failed, None, true))
    // The one that failed found the one that died, as it had its epoch announced by then.
    vacuumFoundOf(dead) shouldBe
      Some(failed.run -> Some(FoundCommits(3, Some(3), Some(true))))

    val next = vacuumed(vacuum(orders, Layer.Bronze))

    vacuumFoundOf(failed.run) shouldBe
      Some(next.run -> Some(FoundCommits(0, Some(0), Some(true))))
    vacuumFoundOf(blind.start.id) shouldBe None
    Seq(blind.start.id, dead).map(runOf(_).status) shouldBe
      Seq(RunStatus.Abandoned, RunStatus.Abandoned)
    vacuumsIn(table) should have size 6
    assertLedger(orders)
  }

  test("a vacuum whose lease a compaction took deletes nothing: its commit is refused") {
    val orders = compactedInBronze()
    toBronze(orders, "f4.csv", "id,name\n4,d\n", laterStill.plusSeconds(60))
    val table = bronze(orders)
    oldEnough(table, files = 3)

    // Its lease runs out as the commit of its start is about to take its version, and a
    // compaction of the table takes it, announces its epoch and compacts.
    val (outcome, others) = underItsVacuum(table) { _ =>
      runsOut(leaseOf(table))
      compactElsewhere(orders, Layer.Bronze)
    }(vacuum(orders, Layer.Bronze))

    compacted(others.loneElement.get)
    val failed = notVacuumed(outcome)
    failed.failure shouldBe FailureClass.Transient
    failed.message should include(s"lost the lease of ${leaseOf(table)}")
    // What it was to delete is there, with what the compaction took away: it said nothing in
    // the log of what it would delete, and so deleted nothing.
    runOf(failed.run).status shouldBe RunStatus.Abandoned
    vacuumsIn(table) shouldBe empty
    dataFilesIn(table) should have size 6
    rowsOf(orders).map(_._1) shouldBe Seq("1", "2", "3", "4")
    assertLedger(orders)
  }
}
