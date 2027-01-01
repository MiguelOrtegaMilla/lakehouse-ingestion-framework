package lakehouse.ingestion.it.delta

import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermissions
import java.util.Comparator

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{PathTableLocator, RelativePath, RootUri, TableLocation}
import lakehouse.ingestion.core.control.{BatchId, FailureClass, RunId, TxnAppId}
import lakehouse.ingestion.engine.Failures
import lakehouse.ingestion.engine.delta.SequenceStates.{Answer, Read}
import lakehouse.ingestion.engine.delta.{
  DeltaTableTransactions,
  KernelSequenceStates,
  SequenceState,
  SequenceStates
}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.JobsRun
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

    states().say(table, orders, before(1, by), None, by) shouldBe Answer.Said(1L, 0)

    // Two lines: for the LogStore it changes nothing that a writer shaped its rows against.
    actionsOf(table, 1L).toSet shouldBe Set("commitInfo", "domainMetadata")
    entry(table.uri, 1L).complete shouldBe true
    entry(table.uri, 1L).runId shouldBe Some(by.runId)
    // It is no batch: the table has no transaction for it.
    DeltaLog.forTable(spark, table.uri).update().transactions shouldBe Map.empty
  }

  test("whether a table keeps the state of its sequences is read from its protocol, with no job") {
    val kept = newTable("kept")
    val notKept = newTable("not-kept", keeps = false)
    delta.shapeOf(kept).value.keepsStates shouldBe true
    delta.shapeOf(notKept).value.keepsStates shouldBe false
    delta.shapeOf(noTable("kept-none")) shouldBe None

    // As the description of the table has it, which is the public way to the same.
    def features(of: TableLocation): Seq[String] =
      DeltaTable.forPath(spark, of.uri).detail().select("tableFeatures").head().getSeq[String](0)
    features(kept) should contain(KernelSequenceStates.Feature)
    features(notKept) should not contain KernelSequenceStates.Feature

    // What a table that keeps none has saved for a sequence is asked of nothing: no job, and
    // no look at its log by Kernel.
    JobsRun.during(spark)(states().read(notKept, orders): Unit).jobs shouldBe 0
  }

  test("a state whose commit a writer took and died before it published is read, and said over") {
    val table = newTable("unpublished")
    val by = run()
    val first = before(1, by)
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
    // commit, and so does Kernel (`DeltaKernelFailuresContractSpec`), which reads after it.
    states().read(table, orders) shouldBe Read.Saved(first)
    states().say(table, orders, before(2, by), Some(first), by) shouldBe Answer.Said(2L, 0)
  }

  private def without[A](permissions: String, of: java.nio.file.Path)(body: => A): A = {
    val before = Files.getPosixFilePermissions(of)
    Files.setPosixFilePermissions(of, PosixFilePermissions.fromString(permissions))
    try body
    finally Files.setPosixFilePermissions(of, before): Unit
  }

  private def classed(failure: Throwable): Option[FailureClass] =
    Failures.classify(failure).map(_.failure)

  test(
    "what a table has saved is not read while a file of its log cannot be: a failure that " +
      "passes, which says no path of a file; and the table is read once the file can be"
  ) {
    val table = newTable("log-not-read")
    val by = run()
    val first = before(1, by)
    states().say(table, orders, first, None, by) shouldBe Answer.Said(1L, 0)
    // delta-spark has the table as it is from here on, and Kernel reads its log each time.
    states().read(table, orders) shouldBe Read.Saved(first)

    val failure = without("---------", of = commitFile(table.uri, 1L)) {
      assume(!Files.isReadable(commitFile(table.uri, 1L)), "this user may read any file")
      intercept[Exception](states().read(table, orders))
    }

    val classed = Failures.classify(failure).value
    classed.failure shouldBe FailureClass.Transient
    classed.getMessage shouldBe
      s"what the table at ${table.uri} has saved of the state of shop.orders/bronze could " +
      "not be read: the storage of the table failed (java.io.FileNotFoundException). Nothing " +
      "was written for it, and the table is read again when this is tried again. The log of " +
      "the instance has the failure whole"
    states().read(table, orders) shouldBe Read.Saved(first)
  }

  test(
    "a file of the log of a table that is cut short is no failure that passes: it has no class"
  ) {
    val table = newTable("log-cut-short")
    val by = run()
    val first = before(1, by)
    states().say(table, orders, first, None, by) shouldBe Answer.Said(1L, 0)
    states().read(table, orders) shouldBe Read.Saved(first)
    val whole = Files.readAllBytes(commitFile(table.uri, 1L))
    Files.write(commitFile(table.uri, 1L), whole.take(whole.length / 2))

    val failure = intercept[Exception](states().read(table, orders))

    // delta-spark, which sees that the file changed, reads it first, and has no class either.
    classed(failure) shouldBe None
  }

  test(
    "a state whose commit the LogStore takes and cannot publish: a failure that passes, and " +
      "whoever asks again finds the state that it said in the table, and commits nothing more"
  ) {
    val table = newTable("pending")
    val by = run()
    val first = before(1, by)

    val failure = without("r-xr-xr-x", of = logOf(table.uri)) {
      assume(!Files.isWritable(logOf(table.uri)), "this user may write to any directory")
      intercept[Exception](states().say(table, orders, first, None, by))
    }

    classed(failure) shouldBe Some(FailureClass.Transient)
    Failures.classify(failure).value.getMessage should startWith(
      "a commit of the run is to be looked at again, from the table as it is now: version 1 of"
    )
    entry(table.uri, 1L).complete shouldBe false
    // The read publishes the commit, and the state is the one that was said.
    states().read(table, orders) shouldBe Read.Saved(first)
    states().say(table, orders, first, None, by) shouldBe Answer.Anothers(Some(Right(first)))
    versionOf(table) shouldBe 1L
  }

  test(
    "a state that is said to a table that is gone since it was read is refused by the " +
      "LogStore, as a table that is gone under its registry is, and takes no version"
  ) {
    val table = newTable("gone-under-its-state")
    val by = run()
    val gone = states(
      attempts = 1,
      between = () =>
        Using.resource(Files.walk(directoryOf(table.uri)))(
          _.sorted(Comparator.reverseOrder[java.nio.file.Path]()).forEach(file =>
            Files.delete(file)
          )
        )
    )

    val failure = intercept[Exception](gone.say(table, orders, before(1, by), None, by))

    // What the LogStore refused is among the causes of what Kernel threw, and says its class.
    val refused = Failures.classify(failure).value
    refused.failure shouldBe FailureClass.Permanent
    refused.getMessage should startWith(
      "the LogStore refused a table of the run, and running again does not mend it: version 0 of"
    )
    refused.getMessage should include("lakehouse-ingestion maintain-table reset --table")
    store.entry(keyOf(table.uri), 1L) shouldBe None
  }
}
