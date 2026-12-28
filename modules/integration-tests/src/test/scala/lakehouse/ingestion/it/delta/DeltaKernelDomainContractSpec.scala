package lakehouse.ingestion.it.delta

import java.nio.file.Files
import java.util.{Optional, UUID}

import scala.jdk.CollectionConverters._

import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.ConcurrentWriteException
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table, Transaction}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.logstore._
import lakehouse.ingestion.logstore.coordination.WriterEpoch
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta Kernel 4.4.1 does with a commit that says a domain of metadata and nothing else, on
 * a table that delta-spark writes, through the LogStore of the engine. A contract of Kernel and
 * of Delta, and no code of the engine is in it but the LogStore (discovery §17, E12).
 *
 * Kernel is in the classpath already: delta-spark 4.4.1 depends on `delta-kernel-api` and on
 * `delta-kernel-defaults` at its own version. Its transaction says a domain by a public method
 * (`Transaction.addDomainMetadata`), where delta-spark has none, and its default engine writes
 * a commit through the `io.delta.storage.LogStore` that the Hadoop configuration names for the
 * scheme (`io.delta.kernel.logStore.<scheme>.impl`), which is the interface that the LogStore of
 * the engine implements.
 */
final class DeltaKernelDomainContractSpec
    extends AnyFunSuite
    with Matchers
    with CoordinatedDeltaSuite {

  import DeltaKernelDomainContractSpec._

  /** Kernel's engine, with the LogStore of the engine for the scheme of the tables of a test. */
  private def kernelConf: Configuration = {
    val conf = spark.sessionState.newHadoopConf()
    conf.set("io.delta.kernel.logStore.file.impl", classOf[PostgresLogStore].getName)
    conf
  }

  private lazy val kernel: Engine = DefaultEngine.create(kernelConf)

  private def started(path: String): Transaction =
    Table
      .forPath(kernel, path)
      .createTransactionBuilder(kernel, EngineInfo, Operation.MANUAL_UPDATE)
      .withDomainMetadataSupported()
      .build(kernel)

  /** A transaction that asks for its version once, and is told what its one asking met. */
  private def startedOnce(path: String): Transaction =
    Table
      .forPath(kernel, path)
      .createTransactionBuilder(kernel, EngineInfo, Operation.MANUAL_UPDATE)
      .withDomainMetadataSupported()
      .withMaxRetries(0)
      .build(kernel)

  private def transactionsBySpark(path: String): Map[String, Long] =
    DeltaLog.forTable(spark, path).update().transactions

  private def actionsOf(path: String, version: Long): Seq[String] =
    linesOf(path, version).map(line => line.substring(2, line.indexOf('"', 2)))

  /** Commits `value` as the domain `domain` and nothing else, and says the version. */
  private def say(path: String, domain: String, value: String): Long = {
    val transaction = started(path)
    transaction.addDomainMetadata(domain, value)
    transaction.commit(kernel, CloseableIterable.emptyIterable()).getVersion
  }

  private def domainByKernel(path: String, domain: String): Option[String] =
    option(Table.forPath(kernel, path).getLatestSnapshot(kernel).getDomainMetadata(domain))

  private def domainsBySpark(path: String): Map[String, String] =
    DeltaLog
      .forTable(spark, path)
      .update()
      .domainMetadata
      .filterNot(_.removed)
      .map(domain => domain.domain -> domain.configuration)
      .toMap

  private def protocolOf(path: String): (Int, Int, Set[String], Set[String]) = {
    val protocol = DeltaLog.forTable(spark, path).update().protocol
    (
      protocol.minReaderVersion,
      protocol.minWriterVersion,
      protocol.readerFeatures.getOrElse(Set.empty),
      protocol.writerFeatures.getOrElse(Set.empty)
    )
  }

  private def linesOf(path: String, version: Long): Seq[String] =
    Files.readAllLines(commitFile(path, version)).asScala.toSeq

  private def batch(path: String, app: String, number: Long): Unit =
    rows(number * 10, number * 10 + 10).write
      .format("delta")
      .mode("append")
      .option("txnAppId", app)
      .option("txnVersion", number)
      .save(path)

  test("Kernel commits a domain alone through the LogStore of the engine, with its run") {
    val path = create("said-by-kernel") // version 0, by delta-spark
    val run = CommitContext.forRun(UUID.randomUUID())

    val version = run.attribute(say(path, Orders, """{"batch":1}"""))

    version shouldBe 1L
    // The LogStore of the engine took the version: the registry has it, complete, with the run.
    entry(path, 1).complete shouldBe true
    entry(path, 1).runId shouldBe Some(run.runId)
    info(s"MEASURE the lines of a commit of Kernel: ${linesOf(path, 1).mkString(" ")}")
    info(s"MEASURE the protocol after it: ${protocolOf(path)}")
    // Both read it.
    domainByKernel(path, Orders) shouldBe Some("""{"batch":1}""")
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":1}""")
    countOf(path) shouldBe 10L
  }

  test("a commit of Kernel under an epoch that a later one replaced is refused") {
    val path = create("out-of-turn")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"out-of-turn.${UUID.randomUUID()}/bronze"
    val lost = WriterEpoch(key, 1L)
    val zombie = CommitContext.forRun(UUID.randomUUID(), lost)
    WriterEpochs.announce(conf, lost, zombie.runId).epoch shouldBe 1L
    zombie.attribute(say(path, key, """{"batch":1}""")) shouldBe 1L

    val next = UUID.randomUUID()
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), next).epoch shouldBe 2L
    val from = System.nanoTime()
    val failure = intercept[Exception](zombie.attribute(say(path, key, """{"batch":2}""")))

    // Kernel takes what the LogStore throws for a failure of its storage, and asks for the
    // same version again, up to the retries that its transaction was built with.
    info(
      s"MEASURE a commit refused for its epoch, with the retries of Kernel as they come: " +
        s"${(System.nanoTime() - from) / 1000000} ms, ${causesOf(failure).map(_.getClass.getSimpleName)}"
    )
    val once = System.nanoTime()
    val atOnce = intercept[Exception](zombie.attribute {
      val transaction = Table
        .forPath(kernel, path)
        .createTransactionBuilder(kernel, EngineInfo, Operation.MANUAL_UPDATE)
        .withDomainMetadataSupported()
        .withMaxRetries(0)
        .build(kernel)
      transaction.addDomainMetadata(key, """{"batch":2}""")
      transaction.commit(kernel, CloseableIterable.emptyIterable())
    })
    info(s"MEASURE and with none: ${(System.nanoTime() - once) / 1000000} ms")
    causesOf(atOnce).exists(_.isInstanceOf[EpochNotInForceException]) shouldBe true
    causesOf(failure).collectFirst { case e: EpochNotInForceException => e.inForce } shouldBe
      Some(Some(2L))
    versionOf(path) shouldBe 1L
    Files.exists(commitFile(path, 2)) shouldBe false
    domainsBySpark(path) shouldBe Map(key -> """{"batch":1}""")
    // The run that has the turn says it.
    CommitContext
      .forRun(next, WriterEpoch(key, 2L))
      .attribute(say(path, key, """{"batch":2}""")) shouldBe 2L
  }

  test(
    "a transaction of Kernel with no retries that another writer beat to its version is told " +
      "so, and not as one whose epoch is not in force"
  ) {
    val path = create("beaten")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"beaten.${UUID.randomUUID()}/bronze"
    val epoch = WriterEpoch(key, 1L)
    val run = CommitContext.forRun(UUID.randomUUID(), epoch)
    WriterEpochs.announce(conf, epoch, run.runId).epoch shouldBe 1L
    val transaction = startedOnce(path) // it read version 0
    transaction.addDomainMetadata(key, """{"batch":1}""")
    batch(path, Returns, 1L) // and another writer takes version 1

    val failure = intercept[Exception](
      run.attribute(transaction.commit(kernel, CloseableIterable.emptyIterable()))
    )

    info(s"MEASURE a version lost with no retries: ${causesOf(failure).map(_.getClass.getName)}")
    // What tells the two apart is in the causes: the version was there, and no epoch was
    // refused. The one is tried again from the table as it is; the other is the end of a run.
    causesOf(failure).exists(_.isInstanceOf[java.nio.file.FileAlreadyExistsException]) shouldBe true
    causesOf(failure).exists(_.isInstanceOf[EpochNotInForceException]) shouldBe false
    versionOf(path) shouldBe 1L
    domainsBySpark(path) shouldBe Map.empty
    val again = startedOnce(path)
    again.addDomainMetadata(key, """{"batch":1}""")
    run.attribute(again.commit(kernel, CloseableIterable.emptyIterable())).getVersion shouldBe 2L
    domainsBySpark(path) shouldBe Map(key -> """{"batch":1}""")
    transactionsBySpark(path) shouldBe Map(Returns -> 1L)
  }

  test("a batch of no rows is one commit of Kernel, with its transaction and its domain") {
    val path = create("no-rows")
    batch(path, Orders, 1L) // version 1, by delta-spark
    val run = CommitContext.forRun(UUID.randomUUID())

    val version = run.attribute {
      val transaction = Table
        .forPath(kernel, path)
        .createTransactionBuilder(kernel, EngineInfo, Operation.MANUAL_UPDATE)
        .withDomainMetadataSupported()
        .withTransactionId(kernel, Orders, 2L)
        .withMaxRetries(0)
        .build(kernel)
      transaction.addDomainMetadata(Orders, """{"batch":2,"rows":0}""")
      transaction.commit(kernel, CloseableIterable.emptyIterable()).getVersion
    }

    version shouldBe 2L
    info(s"MEASURE the lines of a batch of no rows by Kernel: ${actionsOf(path, 2)}")
    actionsOf(path, 2).toSet should contain allOf ("commitInfo", "txn", "domainMetadata")
    actionsOf(path, 2) should not contain "add"
    entry(path, 2).runId shouldBe Some(run.runId)
    // delta-spark reads both, and a write of the batch under its number is one that the table
    // has: it is skipped.
    transactionsBySpark(path) shouldBe Map(Orders -> 2L)
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":2,"rows":0}""")
    batch(path, Orders, 2L)
    versionOf(path) shouldBe 2L
    countOf(path) shouldBe 20L
    // And Kernel does not take the number twice.
    val twice = intercept[Exception] {
      Table
        .forPath(kernel, path)
        .createTransactionBuilder(kernel, EngineInfo, Operation.MANUAL_UPDATE)
        .withTransactionId(kernel, Orders, 2L)
        .build(kernel)
        .commit(kernel, CloseableIterable.emptyIterable())
    }
    info(s"MEASURE the number of a batch asked for twice: ${twice.getClass.getName}")
    versionOf(path) shouldBe 2L
  }

  test("a table made with the feature takes a domain with no change of what it is") {
    val path = tablePath("made-with-it")
    // An append of no rows makes the table, with the property as delta-spark takes it.
    rows(0L, 0L).write.format("delta").option(Feature, "supported").save(path)

    versionOf(path) shouldBe 0L
    protocolOf(path) shouldBe ((1, 7, Set.empty, Set("appendOnly", "invariants", "domainMetadata")))
    actionsOf(path, 0) should not contain "add"
    DeltaLog.forTable(spark, path).update().metadata.configuration.keySet should not contain Feature

    say(path, Orders, """{"batch":1}""") shouldBe 1L

    // The commit of the domain says nothing of the metadata or the protocol of the table: for
    // the LogStore of the engine it changes nothing that a writer shaped its rows against.
    actionsOf(path, 1).toSet shouldBe Set("commitInfo", "domainMetadata")
    entry(path, 1).complete shouldBe true
    batch(path, Orders, 1L)
    countOf(path) shouldBe 10L
    protocolOf(path) shouldBe ((1, 7, Set.empty, Set("appendOnly", "invariants", "domainMetadata")))
  }

  test(
    "a RESTORE through the LogStore of the engine is a commit as any other, which says what it is"
  ) {
    val path = create("restored-here")
    batch(path, Orders, 1L) // 1
    say(path, Orders, """{"batch":2}""") // 2
    batch(path, Orders, 2L) // 3
    countOf(path) shouldBe 30L

    DeltaTable.forPath(spark, path).restoreToVersion(1L): Unit

    // Nothing of the engine refuses it today, with no run to its name: the rows of the second
    // batch are gone, and the table says the batch committed.
    versionOf(path) shouldBe 4L
    entry(path, 4).complete shouldBe true
    entry(path, 4).runId shouldBe None
    countOf(path) shouldBe 20L
    transactionsBySpark(path) shouldBe Map(Orders -> 2L)
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":2}""")
    // Its first line is what the LogStore is given first, and says the operation by its name.
    linesOf(path, 4).head should startWith("""{"commitInfo":{""")
    linesOf(path, 4).head should include(""""operation":"RESTORE"""")
    info(s"MEASURE the first line of a RESTORE: ${linesOf(path, 4).head.take(260)}")
  }

  test("a table that both write: batches, a MERGE, a checkpoint and a domain between them") {
    val path = create("shared")
    say(path, Orders, """{"batch":1}""") shouldBe 1L
    batch(path, Orders, 1L) // 2
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":1}""")
    say(path, Orders, """{"batch":2}""") shouldBe 3L
    batch(path, Orders, 2L) // 4
    DeltaTable
      .forPath(spark, path)
      .as("target")
      .merge(rows(25L, 35L).as("source"), "target.id = source.id")
      .whenNotMatched()
      .insertAll()
      .execute() // 5
    say(path, Returns, """{"batch":1}""") shouldBe 6L

    // Kernel reads the transaction that delta-spark wrote, and delta-spark what Kernel said.
    val snapshot = Table.forPath(kernel, path).getLatestSnapshot(kernel)
    option(snapshot.getLatestTransactionVersion(kernel, Orders)) shouldBe Some(2L)
    DeltaLog.forTable(spark, path).update().transactions.get(Orders) shouldBe Some(2L)
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":2}""", Returns -> """{"batch":1}""")

    // A checkpoint of delta-spark, and both read from it.
    val log = DeltaLog.forTable(spark, path)
    log.checkpoint(log.update())
    DeltaLog.clearCache()
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":2}""", Returns -> """{"batch":1}""")
    domainByKernel(path, Orders) shouldBe Some("""{"batch":2}""")
    // And Kernel commits after it, and delta-spark after Kernel.
    say(path, Orders, """{"batch":3}""") shouldBe 7L
    batch(path, Orders, 3L) // 8
    versionOf(path) shouldBe 8L
    countOf(path) shouldBe 45L
    (0L to 8L).forall(entry(path, _).complete) shouldBe true
    val checksums =
      (0L to 8L).filter(version => Files.exists(logOf(path).resolve(f"$version%020d.crc")))
    info(s"MEASURE the versions with a checksum: $checksums")
    info(s"MEASURE the protocol of the table: ${protocolOf(path)}")
  }

  test("a commit of delta-spark under a transaction of Kernel: Kernel commits after it") {
    val path = create("under-kernel")
    say(path, Orders, """{"batch":1}""") shouldBe 1L

    val other = started(path)
    other.addDomainMetadata(Returns, """{"batch":1}""")
    val same = started(path)
    same.addDomainMetadata(Orders, """{"batch":2}""")
    batch(path, Orders, 1L) // 2, under both
    DeltaTable.forPath(spark, path).delete("id < 3") // 3

    // Another domain than any that was said meanwhile: no conflict.
    other.commit(kernel, CloseableIterable.emptyIterable()).getVersion shouldBe 4L
    // The same domain as a commit that won said: here, the one of `other` is not its own, and
    // nothing said its own meanwhile, so it commits too.
    same.commit(kernel, CloseableIterable.emptyIterable()).getVersion shouldBe 5L

    // Two that say the same domain from the same version: the second is refused.
    val first = started(path)
    first.addDomainMetadata(Orders, """{"batch":3}""")
    val second = started(path)
    second.addDomainMetadata(Orders, """{"batch":3, "other":true}""")
    first.commit(kernel, CloseableIterable.emptyIterable()).getVersion shouldBe 6L
    val refused =
      intercept[Exception](second.commit(kernel, CloseableIterable.emptyIterable()))
    info(s"MEASURE the same domain twice: ${refused.getClass.getName}: ${refused.getMessage}")
    refused shouldBe a[ConcurrentWriteException]
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":3}""", Returns -> """{"batch":1}""")
    countOf(path) shouldBe 17L
  }

  test("a commit that a dead writer took and did not publish: Kernel writes after it") {
    val path = create("after-the-dead")
    say(path, Orders, """{"batch":1}""") shouldBe 1L
    dieAfterTaking(path, version = 2, Seq(CoordinatedDeltaSuite.EmptyCommit))
    Files.exists(commitFile(path, 2)) shouldBe false

    // Kernel lists the log by the file system, and not by the LogStore.
    val version = say(path, Orders, """{"batch":2}""")

    info(s"MEASURE the version that Kernel took after an unpublished commit: $version")
    entry(path, 2).complete shouldBe true
    version shouldBe 3L
    domainsBySpark(path) shouldBe Map(Orders -> """{"batch":2}""")
  }
}

object DeltaKernelDomainContractSpec {

  /** The property that gives a table the feature as it is made, as delta-spark takes it. */
  private val Feature = "delta.feature.domainMetadata"

  private val EngineInfo = "lakehouse-ingestion/contract"

  /** Two domains, named as the engine names the sequences of two sources. */
  private val Orders = "lakehouse.ingestion/shop.orders/bronze"
  private val Returns = "lakehouse.ingestion/shop.returns/bronze"

  private def option[A](value: Optional[A]): Option[A] =
    if (value.isPresent) Some(value.get) else None
}
