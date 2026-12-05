package lakehouse.ingestion.it.silver

import java.nio.file.Files
import java.time.Instant

import scala.collection.mutable

import lakehouse.ingestion.core.config.{EngineColumns, Profile, Source, SourceId, TableLocation}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.control.{Batches, Leases, SourceStates}
import lakehouse.ingestion.engine.silver.{MaskKey, SilverCursor, SilverPlan, SilverSequence}
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint}
import lakehouse.ingestion.it.ingestion.IngestionSuite
import lakehouse.ingestion.it.support.ControlPlaneSchema._
import lakehouse.ingestion.it.support.Died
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
      tries: Profile.Retries = retries
  ): Outcome = {
    ranIntoSilver.update(of.id, of)
    service(hooks, tries = tries).run(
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
  protected def dies(of: Source, at: FaultPoint, key: Option[MaskKey] = None): Unit = {
    intercept[Died](toSilver(of, key, hookAt(at)(_ => throw new Died)))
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
}
