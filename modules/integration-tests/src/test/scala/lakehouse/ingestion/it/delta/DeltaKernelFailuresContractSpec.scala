package lakehouse.ingestion.it.delta

import java.io.IOException
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.{FileAlreadyExistsException, Files, Path => LocalPath}
import java.sql.SQLException
import java.util.{Comparator, Optional, UUID}

import scala.util.Using

import com.fasterxml.jackson.core.JsonProcessingException
import io.delta.kernel.defaults.engine.DefaultEngine
import io.delta.kernel.engine.Engine
import io.delta.kernel.utils.CloseableIterable
import io.delta.kernel.{Operation, Table, Transaction}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.logstore._
import lakehouse.ingestion.logstore.coordination.CoordinationSettings
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta Kernel 4.4.1 fails with, and whether what it fails with still has what made it
 * fail, where it reads a domain of a table and where it commits one through the LogStore of the
 * engine: a contract of Kernel, and no code of the engine is in it but the LogStore (discovery
 * §17, E12, the facts that the saving of a state stands on).
 *
 * The engine gives a failure its class by its causes (ADR-0022). A failure that starts inside
 * Kernel has one only if Kernel keeps what the LogStore, the storage or the database threw
 * among the causes of what it throws itself, which nothing of its interface promises.
 */
final class DeltaKernelFailuresContractSpec
    extends AnyFunSuite
    with Matchers
    with CoordinatedDeltaSuite {

  import DeltaKernelFailuresContractSpec._

  private def kernelWith(settings: (String, String)*): Engine = {
    val conf = spark.sessionState.newHadoopConf()
    conf.set("io.delta.kernel.logStore.file.impl", classOf[PostgresLogStore].getName)
    settings.foreach { case (name, value) => conf.set(name, value) }
    DefaultEngine.create(conf)
  }

  private lazy val kernel: Engine = kernelWith()

  /** A transaction that asks for its version once, as the engine builds one. */
  private def startedOnce(path: String, by: Engine = kernel): Transaction =
    Table
      .forPath(by, path)
      .createTransactionBuilder(by, EngineInfo, Operation.MANUAL_UPDATE)
      .withDomainMetadataSupported()
      .withMaxRetries(0)
      .build(by)

  private def say(path: String, value: String, by: Engine = kernel): Long = {
    val transaction = startedOnce(path, by)
    transaction.addDomainMetadata(Orders, value)
    transaction.commit(by, CloseableIterable.emptyIterable()).getVersion
  }

  private def domainByKernel(path: String, by: Engine = kernel): Option[String] =
    option(Table.forPath(by, path).getLatestSnapshot(by).getDomainMetadata(Orders))

  private def domainBySpark(path: String): Option[String] =
    DeltaLog
      .forTable(spark, path)
      .update()
      .domainMetadata
      .filterNot(_.removed)
      .collectFirst { case domain if domain.domain == Orders => domain.configuration }

  /** A table with the feature, and a domain said to it at version 1. */
  private def withADomain(name: String): String = {
    val path = tablePath(name)
    rows(0L, 10L).write.format("delta").option(Feature, "supported").save(path)
    say(path, """{"batch":1}""") shouldBe 1L
    path
  }

  private def namesOf(failure: Throwable): String =
    causesOf(failure).map(_.getClass.getName).mkString(" <- ")

  private def without[A](permissions: String, of: LocalPath)(body: => A): A = {
    val before = Files.getPosixFilePermissions(of)
    Files.setPosixFilePermissions(of, PosixFilePermissions.fromString(permissions))
    try body
    finally Files.setPosixFilePermissions(of, before): Unit
  }

  test(
    "a commit of Kernel that the LogStore takes and cannot publish: Kernel keeps the cause, " +
      "and its next read of the table publishes the commit"
  ) {
    val path = withADomain("pending")
    val run = CommitContext.forRun(UUID.randomUUID())

    val failure = without("r-xr-xr-x", of = logOf(path)) {
      assume(!Files.isWritable(logOf(path)), "this user may write to any directory")
      intercept[Exception](run.attribute(say(path, """{"batch":2}""")))
    }

    info(s"MEASURE a commit whose publication is pending, as Kernel throws it: ${namesOf(failure)}")
    // What the LogStore threw is among the causes of what Kernel throws, as it was thrown.
    val pending = causesOf(failure).collectFirst { case e: CommitPublicationPendingException => e }
    pending.map(_.version) shouldBe Some(2L)
    causesOf(failure).exists(_.isInstanceOf[FileAlreadyExistsException]) shouldBe false
    // The version is taken, with the run, and its file is not in the log.
    entry(path, 2).complete shouldBe false
    entry(path, 2).runId shouldBe Some(run.runId)
    Files.exists(commitFile(path, 2)) shouldBe false

    // Kernel lists the log of a table through the LogStore, as delta-spark does: its read is
    // the next reader of the table, which publishes the commit, and it reads what was said.
    domainByKernel(path) shouldBe Some("""{"batch":2}""")

    entry(path, 2).complete shouldBe true
    Files.exists(commitFile(path, 2)) shouldBe true
    domainBySpark(path) shouldBe Some("""{"batch":2}""")
    versionOf(path) shouldBe 2L
  }

  test(
    "while the database of the LogStore does not answer, a commit of Kernel and a read of " +
      "Kernel fail with the failure of the database among their causes, and nothing is committed"
  ) {
    val path = withADomain("no-answer")
    // A store of its own, which gives up soon: the one of the session waits for ten seconds.
    val impatient = kernelWith(
      CoordinationSettings.StatementTimeoutMs -> "1000",
      CoordinationSettings.ConnectTimeoutMs -> "2000"
    )
    say(path, """{"batch":2}""", impatient) shouldBe 2L
    val transaction = startedOnce(path, impatient)
    transaction.addDomainMetadata(Orders, """{"batch":3}""")

    pg.pause()
    val (commit, read) =
      try {
        val from = System.nanoTime()
        val failed =
          intercept[Exception](transaction.commit(impatient, CloseableIterable.emptyIterable()))
        info(
          s"MEASURE a commit with no answer of the database: ${namesOf(failed)}, in " +
            s"${(System.nanoTime() - from) / 1000000} ms"
        )
        // A read of Kernel lists the log through the LogStore, which asks its database.
        (failed, intercept[Exception](domainByKernel(path, impatient)))
      } finally pg.unpause()

    info(s"MEASURE a read with no answer of the database: ${namesOf(read)}")
    // As the LogStore gives every failure of its database: a failure of I/O around that of SQL.
    Seq(commit, read).foreach { failure =>
      val causes = causesOf(failure)
      val sql = causes.indexWhere(_.isInstanceOf[SQLException])
      sql should be >= 0
      causes.take(sql).exists(_.isInstanceOf[IOException]) shouldBe true
      causes.exists(_.isInstanceOf[WriteRefusedException]) shouldBe false
      causes.exists(_.isInstanceOf[CommitPublicationPendingException]) shouldBe false
    }
    // With the database back: nothing was committed, and the same commit is made.
    Files.exists(commitFile(path, 3)) shouldBe false
    store.entry(keyOf(path), 3) shouldBe None
    domainByKernel(path, impatient) shouldBe Some("""{"batch":2}""")
    say(path, """{"batch":3}""", impatient) shouldBe 3L
  }

  test(
    "a table that is gone between the read of a transaction of Kernel and its commit: the " +
      "commit fails with a failure of I/O that is not of the LogStore, and takes no version"
  ) {
    val path = withADomain("gone-before-its-commit")
    val transaction = startedOnce(path)
    transaction.addDomainMetadata(Orders, """{"batch":2}""")
    deleted(directoryOf(path))

    val failure =
      intercept[Exception](transaction.commit(kernel, CloseableIterable.emptyIterable()))

    val missing = causesOf(failure).collectFirst { case e: java.io.FileNotFoundException => e }
    info(
      s"MEASURE a commit to a table that is gone: ${namesOf(failure)}, from " +
        missing.toSeq.flatMap(_.getStackTrace.take(12)).mkString(" < ")
    )
    missing should not be empty
    causesOf(failure).exists(_.getClass.getName.startsWith("lakehouse.")) shouldBe false
    Files.exists(commitFile(path, 2)) shouldBe false
    store.entry(keyOf(path), 2) shouldBe None
  }

  test(
    "a table that is gone before Kernel reads it: the LogStore refuses the listing for its " +
      "registry, and Kernel keeps the refusal"
  ) {
    val path = withADomain("gone-before-its-read")
    val there = Table.forPath(kernel, path)
    deleted(directoryOf(path))

    val read = intercept[Exception](there.getLatestSnapshot(kernel))
    val built = intercept[Exception](startedOnce(path))

    info(s"MEASURE a read of a table that is gone: ${namesOf(read)}")
    info(s"MEASURE a transaction of a table that is gone: ${namesOf(built)}")
    // The registry has two commits of a table whose log has none: the refusal of a table that
    // was deleted under its registry, which an operator ends (`maintain-table reset`).
    causesOf(read).exists(_.isInstanceOf[CommitMissingException]) shouldBe true
    causesOf(built).exists(_.isInstanceOf[CommitMissingException]) shouldBe true
  }

  test("a path with no table, which the registry does not know: Kernel says that there is none") {
    val path = tablePath("never-there")

    val read = intercept[Exception](Table.forPath(kernel, path).getLatestSnapshot(kernel))
    val built = intercept[Exception](startedOnce(path))

    info(s"MEASURE a read of no table: ${namesOf(read)}")
    info(s"MEASURE a transaction of no table: ${namesOf(built)}")
    read shouldBe a[io.delta.kernel.exceptions.TableNotFoundException]
    built shouldBe a[io.delta.kernel.exceptions.TableNotFoundException]
  }

  test(
    "a commit of the log that Kernel cannot read: it fails with the failure of I/O among its " +
      "causes, and reads the table once the file can be read"
  ) {
    val path = withADomain("not-read")

    val failure = without("---------", of = commitFile(path, 1)) {
      assume(!Files.isReadable(commitFile(path, 1)), "this user may read any file")
      intercept[Exception](domainByKernel(path))
    }

    info(s"MEASURE a read of a log with a commit that cannot be read: ${namesOf(failure)}")
    failure shouldBe a[io.delta.kernel.exceptions.KernelEngineException]
    causesOf(failure).exists(_.isInstanceOf[IOException]) shouldBe true
    causesOf(failure).exists(_.isInstanceOf[JsonProcessingException]) shouldBe false
    causesOf(failure).exists(_.isInstanceOf[SQLException]) shouldBe false
    domainByKernel(path) shouldBe Some("""{"batch":1}""")
  }

  test(
    "a commit of the log that is cut short: Kernel fails with what its parser threw, which " +
      "is a failure of I/O by its type and is not one of reading"
  ) {
    val path = withADomain("cut-short")
    val whole = Files.readAllBytes(commitFile(path, 1))
    Files.write(commitFile(path, 1), whole.take(whole.length / 2))

    val failure = intercept[Exception](domainByKernel(path))

    info(s"MEASURE a read of a log with a commit that is cut short: ${namesOf(failure)}")
    failure shouldBe a[io.delta.kernel.exceptions.KernelEngineException]
    // What tells a log that could not be read from one that is not right: the parser's failure
    // extends that of I/O, and every failure of I/O among the causes is the parser's.
    val ofIo = causesOf(failure).filter(_.isInstanceOf[IOException])
    ofIo should not be empty
    ofIo.forall(_.isInstanceOf[JsonProcessingException]) shouldBe true
  }

  private def deleted(directory: LocalPath): Unit =
    Using.resource(Files.walk(directory))(
      _.sorted(Comparator.reverseOrder[LocalPath]()).forEach(file => Files.delete(file))
    )
}

object DeltaKernelFailuresContractSpec {

  private val Feature = "delta.feature.domainMetadata"
  private val EngineInfo = "lakehouse-ingestion/contract"
  private val Orders = "lakehouse.ingestion/shop.orders/bronze"

  private def option[A](value: Optional[A]): Option[A] =
    if (value.isPresent) Some(value.get) else None
}
