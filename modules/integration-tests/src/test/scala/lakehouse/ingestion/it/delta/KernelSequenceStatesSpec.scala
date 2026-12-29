package lakehouse.ingestion.it.delta

import java.nio.file.Files

import scala.jdk.CollectionConverters._

import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table}
import lakehouse.ingestion.core.config.{PathTableLocator, RelativePath, RootUri, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, RunId, TxnAppId}
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.delta.{
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceState,
  SequenceStates
}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import lakehouse.ingestion.logstore.{CommitContext, PostgresLogStore, WriterEpochs}
import org.apache.spark.sql.delta.DeltaLog

/**
 * The state of a sequence kept in a domain of its table of Delta and said by Delta Kernel
 * (`KernelSequenceStates`), on the coordinated LogStore: the contract of whatever keeps it
 * (`SequenceStatesContract`), and what is of this way of keeping it.
 */
final class KernelSequenceStatesSpec extends SequenceStatesContract with CoordinatedDeltaSuite {

  private lazy val locator =
    new PathTableLocator(RootUri.parse(workDir.resolve("tables").toUri.toString).value)

  private lazy val delta = new DeltaTableTransactions(spark)

  override protected def states(attempts: Int, between: () => Unit): SequenceStates =
    new KernelSequenceStates(spark, delta, attempts, between)

  override protected def noTable(name: String): TableLocation =
    locator.locate(RelativePath.parse(name).value)

  // A table is made by an append of no rows, and takes the feature from that write, as the
  // engine is to make one (ADR-0037 §5).
  override protected def newTable(name: String, keeps: Boolean): TableLocation = {
    val table = noTable(name)
    val made = rows(0L, 0L).write.format("delta")
    (if (keeps) made.option(KernelSequenceStates.FeatureProperty, "supported") else made)
      .save(table.uri)
    table
  }

  override protected def write(table: TableLocation, batch: BatchId): Boolean = {
    val before = versionOf(table)
    rows(batch.seq.value, batch.seq.value + 1).write
      .format("delta")
      .mode("append")
      .option("txnAppId", batch.app.value)
      .option("txnVersion", batch.seq.value)
      .save(table.uri)
    versionOf(table) > before
  }

  private lazy val kernel: Engine = {
    val conf = spark.sessionState.newHadoopConf()
    conf.set("io.delta.kernel.logStore.file.impl", classOf[PostgresLogStore].getName)
    DefaultEngine.create(conf)
  }

  override protected def sayAsItIs(
      table: TableLocation,
      sequence: TxnAppId,
      document: String
  ): Unit = {
    val transaction = Table
      .forPath(kernel, table.uri)
      .createTransactionBuilder(kernel, "lakehouse-ingestion/contract", Operation.MANUAL_UPDATE)
      .withDomainMetadataSupported()
      .build(kernel)
    transaction.addDomainMetadata(SequenceStates.nameOf(sequence), document)
    transaction.commit(kernel, CloseableIterable.emptyIterable()): Unit
  }

  override protected def checkpointed(table: TableLocation): Unit = {
    val log = DeltaLog.forTable(spark, table.uri)
    log.checkpoint(log.update())
    DeltaLog.clearCache()
  }

  override protected def versionOf(table: TableLocation): Long = versionOf(table.uri)

  override protected def countOf(table: TableLocation): Long = countOf(table.uri)

  override protected def turn(key: String, epoch: Long): CommitContext = {
    val turn = WriterEpoch(key, epoch)
    val run = CommitContext.forRun(RunId.generate().uuid, turn)
    WriterEpochs.announce(spark.sessionState.newHadoopConf(), turn, run.runId).epoch shouldBe epoch
    run
  }

  private def actionsOf(table: TableLocation, version: Long): Seq[String] =
    Files
      .readAllLines(commitFile(table.uri, version))
      .asScala
      .toSeq
      .map(line => line.substring(2, line.indexOf('"', 2)))

  test("the commit of a state is of its run in the registry, and changes nothing of its table") {
    val table = newTable("registered")
    val by = run()

    states().say(table, orders, state(1, by), None, by) shouldBe Answer.Said(1L, 0)

    // Two lines: for the LogStore it changes nothing that a writer shaped its rows against.
    actionsOf(table, 1L).toSet shouldBe Set("commitInfo", "domainMetadata")
    entry(table.uri, 1L).complete shouldBe true
    entry(table.uri, 1L).runId shouldBe Some(by.runId)
    // And the commit of a batch that writes nothing else has its transaction too, and no file.
    states().commitAlone(table, orders, state(1, by), Some(state(1, by)), by) shouldBe
      Answer.Said(2L, 0)
    actionsOf(table, 2L).toSet shouldBe Set("commitInfo", "txn", "domainMetadata")
    entry(table.uri, 2L).runId shouldBe Some(by.runId)
    DeltaLog.forTable(spark, table.uri).update().transactions shouldBe Map(orders.value -> 1L)
  }

  test("a state whose commit a writer took and died before it published is read, and said over") {
    val table = newTable("unpublished")
    val by = run()
    val first = state(1, by)
    val document = SequenceState.render(first).replace("\\", "\\\\").replace("\"", "\\\"")
    dieAfterTaking(
      table.uri,
      version = 1L,
      Seq(
        CoordinatedDeltaSuite.EmptyCommit,
        s"""{"domainMetadata":{"domain":"${SequenceStates.nameOf(orders)}",""" +
          s""""configuration":"$document","removed":false}}"""
      )
    )
    Files.exists(commitFile(table.uri, 1L)) shouldBe false

    // What reads the transactions of the table goes through the LogStore, which publishes the
    // commit; Kernel, which lists the log by the file system, reads after it.
    states().read(table, orders) shouldBe Read.Before(first)
    states().say(table, orders, state(2, by), Some(first), by) shouldBe Answer.Said(2L, 0)
  }
}
