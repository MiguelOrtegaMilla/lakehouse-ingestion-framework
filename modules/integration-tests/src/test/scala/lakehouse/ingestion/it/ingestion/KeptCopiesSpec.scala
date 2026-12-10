package lakehouse.ingestion.it.ingestion

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration._

import lakehouse.ingestion.core.config.{Profile, Source}
import lakehouse.ingestion.core.control.FailureClass
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.silver.SilverSequence
import lakehouse.ingestion.engine.{FaultHooks, FaultPoint, IngestionService}
import lakehouse.ingestion.it.silver.SilverRunsSuite
import lakehouse.ingestion.it.support.CapturedLogs
import org.apache.logging.log4j.Level
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What a read keeps of a batch apart from its source, on the disks of the executors
 * (`KeptRows`), is let go by the engine once the attempt at the batch is over, whether the batch
 * was written or not (`ReadResult.Kept.letGo`): a process that runs batch after batch has, while
 * it reads one, the copies of that one alone, and none once it is done. A read that fails after
 * it kept something lets it go before it says so. And a failure to let go fails nothing.
 *
 * Spark is told to let go of nothing by itself (`spark.cleaner.referenceTracking`): what is let
 * go is what the run lets go of, whenever the driver collects.
 */
final class KeptCopiesSpec
    extends AnyFunSuite
    with Matchers
    with JdbcIngestionSuite
    with SilverRunsSuite {

  override protected def sparkConf: Map[String, String] =
    super.sparkConf.updated("spark.cleaner.referenceTracking", "false")

  // A failure that passes is tried again, for long enough for an attempt or two.
  override protected def retries: Profile.Retries =
    Profile.Retries(budget = 30.seconds, firstBackoff = 200.millis, maxBackoff = 1.second)

  /**
   * The copies of rows apart from what they were read of that Spark has blocks of, by the id of
   * each: what a run keeps on the disks of its executors.
   */
  private def copiesKept(): Set[Int] = {
    val persisted = spark.sparkContext.getPersistentRDDs
    spark.sparkContext.getRDDStorageInfo.toSeq
      .map(_.id)
      .filter(id => persisted.get(id).exists(_.isCheckpointed))
      .toSet
  }

  /**
   * Three batches of `source`, one run after another, each of the files that `files` gives for
   * it: the copies that Spark keeps when each has read its files, but for those of before.
   */
  private def batchAfterBatch(
      source: Source,
      files: Int => Seq[(String, String)]
  ): (Seq[Set[Int]], Set[Int]) = {
    val before = copiesKept()
    val whileRead = (1 to 3).map { n =>
      files(n).foreach { case (name, text) => drop(source, name, text) }
      var kept = Set.empty[Int]
      ingested(
        launch(source, service(hooks = hookAt(FaultPoint.AfterRead)(_ => kept = copiesKept())))
      )
      kept -- before
    }
    (whileRead, copiesKept() -- before)
  }

  test(
    "a process that runs batch after batch of files keeps, while it reads one, the copies of " +
      "that one alone, and none once they are written"
  ) {
    // Two headers in each batch of CSV: two groups of files, a copy of each.
    val csv = orders()
    val (ofCsv, afterCsv) = batchAfterBatch(
      csv,
      n => Seq(s"a$n.csv" -> s"id,amount\n${n}1,10\n", s"b$n.csv" -> s"amount,id\n20,${n}2\n")
    )
    ofCsv.map(_.size) shouldBe Seq(2, 2, 2)
    afterCsv shouldBe empty

    // The lines of JSON: a copy for each batch.
    val json = orders(format = "json")
    val (ofJson, afterJson) = batchAfterBatch(
      json,
      n => Seq(s"a$n.json" -> s"""{"id":"${n}1","amount":"10"}\n""")
    )
    ofJson.map(_.size) shouldBe Seq(1, 1, 1)
    afterJson shouldBe empty

    rowsOf(csv).map(_._1).sorted shouldBe Seq("11", "12", "21", "22", "31", "32")
    rowsOf(json).map(_._1).sorted shouldBe Seq("11", "21", "31")
  }

  test(
    "an attempt that fails after its read lets go of its copy, and the attempt after reads its " +
      "files again into a copy of its own"
  ) {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = copiesKept()
    val failures = new AtomicInteger
    var atEachRead = Vector.empty[Set[Int]]
    val hooks: FaultHooks = (point, _) =>
      point match {
        case FaultPoint.AfterRead => atEachRead :+= copiesKept() -- before
        case FaultPoint.AfterCounts if failures.getAndIncrement() == 0 =>
          throw RunFailedException.transient("an attempt that fails for what passes")
        case _ => ()
      }

    val done = ingested(launch(source, service(hooks = hooks)))

    runOf(done.run).counts.retries shouldBe Some(1)
    atEachRead.map(_.size) shouldBe Seq(1, 1)
    (atEachRead(0) & atEachRead(1)) shouldBe empty
    (copiesKept() -- before) shouldBe empty
    rowsOf(source).map(_._1).sorted shouldBe Seq("1", "2", "3")
  }

  test(
    "an attempt that fails once its rows are written lets go of its copy, and the attempt after " +
      "commits the batch with nothing read"
  ) {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = copiesKept()
    val failures = new AtomicInteger
    val reads = new AtomicInteger
    val hooks: FaultHooks = (point, _) =>
      point match {
        case FaultPoint.AfterRead => reads.incrementAndGet(): Unit
        case FaultPoint.AfterBronzeCommit if failures.getAndIncrement() == 0 =>
          throw RunFailedException.transient("an attempt that fails for what passes")
        case _ => ()
      }

    val done = launch(source, service(hooks = hooks))

    done shouldBe a[Outcome.RolledForward]
    runOf(done.run).counts.retries shouldBe Some(1)
    reads.get shouldBe 1
    (copiesKept() -- before) shouldBe empty
    batchesOf(source) shouldBe Seq(1L -> "COMMITTED")
  }

  test("a read that fails after it kept its rows lets go of them: a file changed meanwhile") {
    val source = orders()
    val path = drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = copiesKept()

    // Once Spark has read the file, and before the reader looks at it again.
    val changed = launch(
      source,
      service(afterRead = () => Files.write(path, "id,amount\n9,90\n".getBytes(UTF_8)): Unit)
    )

    changed shouldBe a[Outcome.GivenUp]
    (copiesKept() -- before) shouldBe empty
  }

  test("what a read kept is let go once for each attempt, after its batch is committed") {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    var whenLetGo = Vector.empty[Seq[(Long, String)]]
    val reads = new WatchedFileReads(
      landingRoot,
      read =>
        read.copy(letGo = () => {
          whenLetGo :+= batchesOf(source)
          read.letGo()
        })
    )

    ingested(serviceWith(reads).run(source, versionOf(source), None))

    whenLetGo shouldBe Seq(Seq(1L -> "COMMITTED"))
  }

  test(
    "a batch of Silver on the disks of its run keeps its copy until its commit, and lets it go " +
      "once its attempt is over"
  ) {
    val source = orders()
    toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val before = copiesKept()
    var beforeItsCommit = Set.empty[Int]

    ingested(
      toSilver(
        source,
        hooks = hookAt(FaultPoint.BeforeStateCommit)(_ => beforeItsCommit = copiesKept() -- before)
      )
    )

    beforeItsCommit should have size 1
    (copiesKept() -- before) shouldBe empty
    statuses(source) shouldBe Seq(1L -> "COMMITTED")
  }

  test("a letGo that fails after a batch that was written is a warning, and the batch is written") {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val reads = new WatchedFileReads(
      landingRoot,
      read =>
        read.copy(letGo = () => {
          read.letGo()
          throw new IllegalStateException("letting go failed")
        })
    )

    val (outcome, logged) = CapturedLogs.of(classOf[IngestionService]) {
      serviceWith(reads).run(source, versionOf(source), None)
    }

    ingested(outcome)
    batchesOf(source) shouldBe Seq(1L -> "COMMITTED")
    val warned = logged.filter(line => line.message.contains("could not be let go"))
    warned.map(_.level) shouldBe Seq(Level.WARN)
    warned.flatMap(_.thrown).map(_.getMessage) shouldBe Seq("letting go failed")
  }

  test(
    "a letGo that fails after an attempt that failed is logged, and what the attempt failed " +
      "with is what the run says"
  ) {
    val source = orders()
    drop(source, "a.csv", "id,amount\n1,10\n2,20\n3,30\n")
    val reads = new WatchedFileReads(
      landingRoot,
      read =>
        read.copy(letGo = () => {
          read.letGo()
          throw new IllegalStateException("letting go failed")
        })
    )
    val failing =
      hookAt(FaultPoint.AfterCounts)(_ => throw RunFailedException.permanent("the attempt fails"))

    val (outcome, logged) = CapturedLogs.of(classOf[IngestionService]) {
      serviceWith(reads, failing).run(source, versionOf(source), None)
    }

    val said = failed(outcome)
    said.failure shouldBe FailureClass.Permanent
    said.message should include("the attempt fails")
    said.message should not include "letting go failed"
    val warned = logged.filter(line => line.message.contains("could not be let go after it"))
    warned.map(_.level) shouldBe Seq(Level.WARN)
    warned.flatMap(_.thrown).map(_.getMessage) shouldBe Seq("letting go failed")
    batchesOf(source) shouldBe Seq(1L -> "PLANNED")
  }

  test("a reconciliation lets go of the keys that it read once its attempt is over") {
    asOwner { c =>
      execute(
        c,
        "CREATE TABLE let_go_keys (id int PRIMARY KEY, name text, updated_at timestamptz NOT NULL)"
      )
      execute(
        c,
        "INSERT INTO let_go_keys SELECT g, 'n' || g, now() - interval '1 hour' " +
          "FROM generate_series(1, 100) g"
      )
    }
    val source = keyed("let_go_keys")
    ingested(launch(source, reading()))
    ingested(toSilver(source))
    asOwner(execute(_, "DELETE FROM let_go_keys WHERE id <= 10"))
    val before = copiesKept()
    var whileWritten = Set.empty[Int]

    val done = ingested(
      reading(hookAt(FaultPoint.AfterCounts)(_ => whileWritten = copiesKept() -- before))
        .reconcile(
          SilverSequence.reconciling(
            source,
            Nil,
            None,
            spark,
            lakeRoot,
            database,
            stagesFrom,
            connectors.bind(source)
          ),
          versionOf(source)
        )
    )

    whileWritten should have size 1
    (copiesKept() -- before) shouldBe empty
    done.counts.rowsWritten shouldBe Some(10L)
  }

  /** A source of a table of PostgreSQL whose deletes are reconciled by its keys. */
  private def keyed(table: String): Source = {
    val id = newSourceId().value
    val path = id.replace('.', '/')
    Source
      .load(
        s"$id.yaml",
        s"""id: $id
           |connector:
           |  type: jdbc
           |  connection:
           |    url: "${pg.jdbcUrl("sales")}"
           |    user: sales_ro
           |    password: { secretRef: "env:SALES_RO_PASSWORD" }
           |    tls: { mode: disable }
           |  table: public.$table
           |load: { mode: incremental, watermark: { column: updated_at, safety_margin: 60s } }
           |keys: [id]
           |deletes: { strategy: key_reconciliation }
           |targets:
           |  bronze: { table: bronze/$path }
           |  silver: { table: silver/$path, partition_by: [_source_id] }
           |""".stripMargin
      )
      .value
      .value
  }
}
