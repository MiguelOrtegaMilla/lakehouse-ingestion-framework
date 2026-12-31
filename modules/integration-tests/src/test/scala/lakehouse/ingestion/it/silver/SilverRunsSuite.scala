package lakehouse.ingestion.it.silver

import java.net.URI
import java.nio.file.attribute.FileTime
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Using

import lakehouse.ingestion.core.config.{EngineColumns, Profile, Source, SourceId, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{Batches, ControlSchema, Leases, SourceStates}
import lakehouse.ingestion.engine.delta.{
  CommitMetadata,
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceStates
}
import lakehouse.ingestion.engine.silver.SilverPlan.{Rebuild, Unreadable}
import lakehouse.ingestion.engine.silver.{MaskKey, SilverCursor, SilverPlan, SilverSequence}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.IngestionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.matchers.should.Matchers
import org.scalatest.{EitherValues, OptionValues, TestSuite, TestSuiteMixin}

/**
 * What the specs of a run into Silver share: a source of files with a table of Silver, a batch
 * of it into Bronze, a run of it into Silver by the service that runs a source into Bronze, and
 * what the run left in the lake and in the control plane.
 *
 * '''Every test ends with the ledger''' of the sequence into Silver of each source that it ran
 * there (`toSilver`), under the configuration of its last run, whatever the test asks
 * (P10.11): what the control plane and the tables of Silver say of each other. It is asked once
 * the test has passed, and of a source that no run holds the lease of: one that a test leaves
 * with a run that died in the middle of a batch is in flight, and the ledger is of what is left
 * once the next run has finished. A suite whose tests ask the ledger themselves, each of its own
 * source, says so (`asksTheLedgerItself`).
 */
trait SilverRunsSuite
    extends IngestionSuite
    with OptionValues
    with EitherValues
    with TestSuiteMixin {
  this: TestSuite with Matchers =>

  /** The sources that the test that is running ran into Silver, as each was last configured. */
  private val ranIntoSilver = mutable.LinkedHashMap.empty[SourceId, Source]

  /** Whether every test of the suite asks the ledger of its sources, or breaks it by hand. */
  protected def asksTheLedgerItself: Boolean = false

  /**
   * A source whose tables the test that is running left with what a writer that is no run of
   * its control plane wrote: its ledger does not hold, as the test showed, and is not asked
   * again once the test is over.
   */
  protected def leftWithAnothers(of: Source): Unit = ranIntoSilver.remove(of.id): Unit

  abstract override def withFixture(test: NoArgTest): org.scalatest.Outcome = {
    ranIntoSilver.clear()
    val outcome = super.withFixture(test)
    if (outcome.isSucceeded && !asksTheLedgerItself)
      ranIntoSilver.values.toSeq.filter(holderOfSilver(_).isEmpty).foreach(assertSilverLedger)
    outcome
  }

  protected def holderOfSilver(of: Source): Option[RunId] =
    database.run(Leases.find(_, LeaseKey.of(of.id, Layer.Silver))).flatMap(_.holder).map(_.run)

  /** A source of files with a table of Silver, of what a case says of it: of CSV, unless said. */
  protected def orders(
      id: String = newSourceId().value,
      keys: String = "id",
      columns: String = "",
      rejected: String = "",
      bronzeTable: Option[String] = None,
      more: String = "",
      format: String = "csv",
      partitionBy: String = "[_source_id]",
      silverTable: Option[String] = None
  ): Source = {
    val directory = id.replace('.', '_')
    Files.createDirectories(landingDirectory.resolve(directory))
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector: { type: file, path: $directory, format: $format }
           |load: { mode: new_files }
           |keys: [$keys]
           |$more
           |${if (columns.isEmpty) "" else s"columns: { $columns }"}
           |${if (rejected.isEmpty) "" else s"quality: { max_rejected_ratio: $rejected }"}
           |targets:
           |  bronze: { table: ${bronzeTable.getOrElse(s"bronze/${id.replace('.', '/')}")} }
           |  silver: { table: ${silverTable.getOrElse(
            s"silver/${id.replace('.', '/')}"
          )}, partition_by: $partitionBy }
           |""".stripMargin
      )
      .value
      .value
  }

  /** A batch of Bronze of one file, and the version of the table that it is at. */
  protected def toBronze(of: Source, file: String, text: String, at: Instant = anHourAgo): Long = {
    drop(of, file, text, at)
    val written = ingested(launch(of, service(at = at.plusSeconds(3600))))
    written.outputs.find(_.table == of.targets.bronze.table).value.version.value
  }

  /**
   * One run of the source into Silver.
   *
   * @param others the other sources of the configuration that name its table of Silver: none,
   *   unless a case says so, as for a source whose table is its own
   * @param tries for how long the run tries again: as the suite says, unless a case says otherwise
   */
  protected def toSilver(
      of: Source,
      key: Option[MaskKey] = None,
      hooks: FaultHooks = FaultHooks.Off,
      others: Seq[SourceId] = Nil,
      tries: Profile.Retries = retries,
      statesOf: (SparkSession, DeltaTableTransactions) => SequenceStates =
        new KernelSequenceStates(_, _)
  ): Outcome = {
    ranIntoSilver.update(of.id, of)
    service(hooks, tries = tries, statesOf = statesOf).run(
      SilverSequence.of(of, others, key, spark, lakeRoot, database, stagesFrom),
      versionOf(of),
      None
    )
  }

  protected def silver(of: Source): TableLocation = locator.locate(of.targets.silver.value.table)

  protected def silverQuarantine(of: Source): TableLocation =
    locator.locate(Quarantine.table(of.id, Layer.Silver))

  protected def versionAt(table: TableLocation): Long =
    DeltaLog.forTable(spark, table.uri).update().version

  /** The rows of Silver of a source: the key, a value, the version of Bronze and the batch. */
  protected def silverRows(
      of: Source,
      value: String = "amount"
  ): Seq[(String, String, Long, Long)] =
    spark.read
      .format("delta")
      .load(silver(of).uri)
      .where(s"${EngineColumns.SourceId} = '${of.id.value}'")
      .select("id", value, EngineColumns.BronzeVersion, EngineColumns.BatchSeq)
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), row.getLong(2), row.getLong(3)))
      .sorted

  protected def app(of: Source): TxnAppId = TxnAppId.of(of.id, Layer.Silver)

  protected def cursorOf(of: Source): Option[SilverCursor] =
    database
      .run(SourceStates.find(_, of.id, Layer.Silver))
      .flatMap(_.watermark)
      .map(SilverCursor.of(_).value)

  protected def batch(of: Source, seq: Long): BatchRecord =
    database.run(Batches.find(_, BatchId(app(of), BatchSeq.of(seq).value))).value

  protected def planOf(of: Source, seq: Long): SilverPlan = SilverPlan.of(batch(of, seq).plan).value

  /**
   * The state of the sequence of a source into Silver once a batch of it is committed, as the
   * commit of the batch says it (ADR-0037 §1): of this control plane, and the cursor that the
   * plan of the batch leaves. It is what any writer of the sequence says that writes the batch
   * from its plan, a test among them.
   */
  protected def saidAfterSilver(of: Source, seq: Long): CommitMetadata.State =
    CommitMetadata.State(database.run(ControlSchema.identity), Some(planOf(of, seq).cursor.json))

  protected def statuses(of: Source): Seq[(Long, String)] = asSuperuser { c =>
    query(
      c,
      "SELECT batch_seq::text, status FROM control.ingestion_batch " +
        "WHERE txn_app_id = ? ORDER BY batch_seq",
      app(of).value
    ).map(row => (row(0).toLong, row(1)))
  }

  /**
   * From how many rows of Bronze a batch of the runs of a suite stages its rows: as a profile
   * that says nothing has it, so that the batches of a few rows that a suite makes keep them on
   * the disks of their run, unless the suite says otherwise.
   */
  protected def stagesFrom: Profile.Silver = Profile.Silver.Default

  /** A run of the source into Silver that dies at `point`, and whose lease then runs out. */
  protected def dies(of: Source, at: FaultPoint, key: Option[MaskKey] = None): Unit =
    diesOf(of, hookAt(at)(_ => throw new Died), key)

  /** A run of the source into Silver that dies of what its hooks do, and whose lease runs out. */
  protected def diesOf(of: Source, hooks: FaultHooks, key: Option[MaskKey] = None): Unit = {
    intercept[Died](toSilver(of, key, hooks))
    database.run(Leases.find(_, LeaseKey.of(of.id, Layer.Silver))).flatMap(_.holder) should
      not be empty
    asSuperuser { c =>
      update(
        c,
        "UPDATE control.source_lease SET expires_at = now() - interval '1 second' " +
          "WHERE lease_key = ?",
        LeaseKey.of(of.id, Layer.Silver).value
      ) shouldBe 1: Unit
    }
  }

  protected def failed(outcome: Outcome): Outcome.Failed = outcome match {
    case failed: Outcome.Failed => failed
    case other => fail(s"the run did not fail: $other")
  }

  /**
   * Forty days pass for the log of the table of Bronze of a source, which is more than the
   * thirty that Delta keeps a commit for, and a checkpoint is written, which is when it cleans a
   * log up: no version before the checkpoint can be made again.
   */
  protected def logCleanedUp(of: Source): Unit = logCleanedUp(bronze(of))

  /** The same, of whichever table. */
  protected def logCleanedUp(of: TableLocation): Unit = {
    val log = Paths.get(URI.create(of.uri)).resolve("_delta_log")
    def commits: Seq[String] = Using.resource(Files.list(log)) {
      _.iterator().asScala.map(_.getFileName.toString).filter(_.matches("\\d{20}\\.json")).toList
    }
    val old = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    commits.foreach(name => Files.setLastModifiedTime(log.resolve(name), old))
    val table = DeltaLog.forTable(spark, of.uri)
    table.checkpoint(table.update())
    DeltaLog.clearCache()
    commits shouldBe Seq(f"${versionAt(of)}%020d.json"): Unit
  }

  /**
   * Days pass for the commits of the table of Bronze of a source, up to a version: Delta takes
   * the time of a version from the file of its commit, keeps the files of a version for seven
   * days unless the table says otherwise, and reads no version older than that but the last of
   * the table (`DeltaVacuumContractSpec`).
   */
  protected def agedUpTo(of: Source, days: Long, version: Long): Unit = {
    val log = Paths.get(URI.create(bronze(of).uri)).resolve("_delta_log")
    val old = FileTime.from(Instant.now().minus(days, ChronoUnit.DAYS))
    (0L to version).map(v => log.resolve(f"$v%020d.json")).filter(Files.exists(_)).foreach {
      commit => Files.setLastModifiedTime(commit, old)
    }
    DeltaLog.clearCache()
  }

  /**
   * A batch of Silver planned at a version of the table of Bronze that is then older than what
   * the table keeps the files of a version for (ADR-0018, ADR-0029 §4): read by a run that died,
   * with Bronze gone on after it by a batch, and eight days passed for what the batch reads. It is
   * given up, with nothing of it written and what it staged unused, since Delta reads the table
   * at that version for it no longer, and the next plan is a rebuild of the table as it is.
   *
   * @param range whether the batch is a range, after the first batch of the source; else the
   *   first, a rebuild
   * @param keeps how the batch keeps its rows, which the suite says
   */
  protected def pastItsRetention(range: Boolean, keeps: SilverPlan.Keeps): Unit = {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    val before = if (range) {
      ingested(toSilver(source))
      toBronze(source, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
      Seq((1L, "COMMITTED"))
    } else Nil
    val seq = before.size + 1L
    dies(source, FaultPoint.AfterRead)
    val planned = planOf(source, seq)
    SilverPlan.keepsOf(batch(source, seq).plan) shouldBe Right(keeps)
    toBronze(source, "c.csv", "id,amount\n3,30\n", anHourAgo.plusSeconds(120))
    agedUpTo(source, days = 8, planned.to)
    val head = versionAt(bronze(source))

    val givenUp = toSilver(source) match {
      case givenUp: Outcome.GivenUp => givenUp
      case other => fail(s"the batch was not given up: $other")
    }
    givenUp.reason should include(
      (if (range) "can no longer be read so: "
       else s"whole, up to its version ${planned.to}, and it can no longer be read so: ") +
        Unreadable.BeyondRetention.text
    )
    val unused = "What it staged is not used, and is emptied before the next is planned"
    if (keeps == SilverPlan.Keeps.Staged) givenUp.reason should include(unused)
    else givenUp.reason should not include unused
    statuses(source) shouldBe before :+ ((seq, "ABANDONED"))

    // The next plan reads the table whole, from the cursor of the source where it has one.
    ingested(toSilver(source))
    planOf(source, seq + 1) shouldBe
      (if (range) Rebuild(head, Some(first), None, Some(Unreadable.BeyondRetention))
       else Rebuild(head, None, None, None))
    cursorOf(source).map(_.bronzeVersion) shouldBe Some(head)
    silverRows(source).map(_._1) shouldBe (if (range) Seq("1", "2", "3") else Seq("1", "3")): Unit
  }

  /**
   * A batch of Silver planned at a version of the table of Bronze that its log then no longer
   * makes (ADR-0018, ADR-0029 §4): read by a run that died, with Bronze gone on after it by two
   * batches, and the log cleaned up. It is given up, with nothing of it written and what it
   * staged unused, and the next plan is a rebuild of the table as it is.
   *
   * @param range whether the batch is a range, after the first batch of the source; else the
   *   first, a rebuild
   * @param keeps how the batch keeps its rows, which the suite says
   */
  protected def givenUpPastItsLog(range: Boolean, keeps: SilverPlan.Keeps): Unit = {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n")
    val before = if (range) {
      ingested(toSilver(source))
      toBronze(source, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
      Seq((1L, "COMMITTED"))
    } else Nil
    val seq = before.size + 1L
    dies(source, FaultPoint.AfterRead)
    val planned = planOf(source, seq)
    SilverPlan.keepsOf(batch(source, seq).plan) shouldBe Right(keeps)
    toBronze(source, "c.csv", "id,amount\n3,30\n", anHourAgo.plusSeconds(120))
    toBronze(source, "d.csv", "id,amount\n4,40\n", anHourAgo.plusSeconds(180))
    logCleanedUp(source)
    val head = versionAt(bronze(source))

    val givenUp = toSilver(source) match {
      case givenUp: Outcome.GivenUp => givenUp
      case other => fail(s"the batch was not given up: $other")
    }
    givenUp.reason should include(
      if (range)
        "can no longer be read so: the log of the table no longer keeps every commit of the range"
      else
        s"whole, up to its version ${planned.to}, and it can no longer be read so: the log of " +
          "the table no longer keeps a checkpoint at that version or before it"
    )
    val unused = "What it staged is not used, and is emptied before the next is planned"
    if (keeps == SilverPlan.Keeps.Staged) givenUp.reason should include(unused)
    else givenUp.reason should not include unused
    statuses(source) shouldBe before :+ ((seq, "ABANDONED"))

    // The next plan reads the table whole, from the cursor of the source where it has one.
    ingested(toSilver(source))
    planOf(source, seq + 1) shouldBe
      (if (range) Rebuild(head, Some(first), None, Some(Unreadable.LogCleaned))
       else Rebuild(head, None, None, None))
    silverRows(source).map(_._1) shouldBe (if (range) Seq("1", "2", "3", "4")
                                           else Seq("1", "3", "4")): Unit
  }
}
