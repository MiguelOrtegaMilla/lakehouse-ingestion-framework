package lakehouse.ingestion.it.logstore

import java.nio.file.Files
import java.util.UUID

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.delta.storage.HDFSLogStore
import io.delta.tables.DeltaTable
import lakehouse.ingestion.logstore._
import lakehouse.ingestion.logstore.coordination.{EpochInForce, Registration, WriterEpoch}
import org.apache.hadoop.fs.Path
import lakehouse.ingestion.logstore.CommitContext.Expected
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.functions.udf
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Delta on `PostgresLogStore`: the LogStore driven by the engine it is written for, loaded the
 * way a deployment loads it, by name and with its settings in the Spark configuration, against
 * a real PostgreSQL.
 *
 * It is a smoke test: a table is created, appended to and read; a commit that a dead writer
 * left is found by Delta; a version conflict is retried by Delta; the commits of a run are
 * attributed to it. The suites that call the LogStore's methods themselves test each scenario;
 * this one shows that Delta and the LogStore agree on what those methods mean.
 * `PostgresLogStoreEndToEndSpec` goes on from here, with the operations an ingestion makes.
 */
final class PostgresLogStoreDeltaSpec extends AnyFunSuite with Matchers with CoordinatedDeltaSuite {

  import CoordinatedDeltaSuite.EmptyCommit

  // The setting of a session that says what its commits say of themselves: all that a MERGE has.
  private val SaidByCommits = "spark.databricks.delta.commitInfo.userMetadata"

  test("Delta creates, appends to and reads a table, and the registry has every commit") {
    val path = create("orders")
    append(path, 10L, 20L)
    append(path, 20L, 30L)

    countOf(path) shouldBe 30L
    versionOf(path) shouldBe 2L

    // The table registered itself with its first commit, under the id Delta gave it.
    val tableId = DeltaLog.forTable(spark, path).update().metadata.id
    val registration = store.registration(keyOf(path)).getOrElse(fail("not registered"))
    registration shouldBe Registration(
      keyOf(path),
      Registration.NotYetCreated,
      Some(tableId),
      taintReason = None,
      registration.generation
    )
    (0L to 2L).foreach { version =>
      val committed = entry(path, version)
      committed.complete shouldBe true
      committed.writerInstance should endWith(s":${spark.sparkContext.applicationId}")
      // Each commit is its temporary file under a second name, and has no checksum sidecar.
      Files.isSameFile(
        logOf(path).resolve(committed.tempPath),
        commitFile(path, version)
      ) shouldBe true
      Files.exists(logOf(path).resolve(f".$version%020d.json.crc")) shouldBe false
    }
  }

  test("a commit that a dead writer took is found by Delta the next time it reads the table") {
    val path = create("recovered")
    append(path, 10L, 20L)

    // Another process takes version 2 and dies before publishing it. The commit is empty, as a
    // transaction that changed nothing: what matters is that it has a version.
    dieAfterTaking(path, version = 2, Seq(EmptyCommit))
    Files.exists(commitFile(path, 2)) shouldBe false
    entry(path, 2).complete shouldBe false

    // Delta knows nothing of the protocol: it lists the log.
    versionOf(path) shouldBe 2L
    countOf(path) shouldBe 20L
    entry(path, 2).complete shouldBe true
    Files.readAllLines(commitFile(path, 2)).asScala shouldBe Seq(EmptyCommit)

    // And it writes after the recovered commit, not over it.
    append(path, 20L, 30L)
    versionOf(path) shouldBe 3L
    countOf(path) shouldBe 30L
  }

  test("a version that another transaction took is retried by Delta at the next one") {
    val path = create("contended")
    val transaction = DeltaLog.forTable(spark, path).startTransaction(None) // reads version 0
    append(path, 10L, 20L) // another writer takes version 1

    // The LogStore answers with java.nio's FileAlreadyExistsException; Delta finds no logical
    // conflict with the winner, and commits at version 2.
    transaction.commit(Nil, DeltaOperations.ManualUpdate) shouldBe 2L

    versionOf(path) shouldBe 2L
    countOf(path) shouldBe 20L
    (0L to 2L).map(entry(path, _).complete) shouldBe Seq(true, true, true)
  }

  test("every commit Delta makes inside a run's context has the run in its entry") {
    val run = CommitContext.forRun(UUID.randomUUID())
    val path = create("attributed") // version 0, outside the context

    run.attribute {
      // An idempotent append, as the engine writes a batch (ADR-0005).
      rows(10L, 20L).write
        .format("delta")
        .mode("append")
        .option("txnAppId", "attributed-source")
        .option("txnVersion", 1L)
        .save(path)
      DeltaTable
        .forPath(spark, path)
        .as("target")
        .merge(rows(15L, 25L).as("source"), "target.id = source.id")
        .whenNotMatched()
        .insertAll()
        .execute()
      DeltaTable.forPath(spark, path).delete("id < 5")
      // Compaction runs its jobs on a thread pool, and commits on this thread.
      DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit
    }
    append(path, 25L, 30L) // outside again

    versionOf(path) shouldBe 5L
    countOf(path) shouldBe 25L
    (0L to 5L).map(entry(path, _).runId) shouldBe
      None +: Seq.fill(4)(Some(run.runId)) :+ None
    run.contention shouldBe 0L
  }

  test("a version that a run loses to another writer is counted for the run, once") {
    val run = CommitContext.forRun(UUID.randomUUID())
    val path = create("contended-by-a-run")
    val transaction = DeltaLog.forTable(spark, path).startTransaction(None) // reads version 0
    append(path, 10L, 20L) // another writer, in no run, takes version 1

    // Delta tries version 1, is told it is taken, and commits at version 2: both attempts are
    // on this thread, inside the context.
    run.attribute(transaction.commit(Nil, DeltaOperations.ManualUpdate)) shouldBe 2L

    run.contention shouldBe 1L
    // The other writer's commit was in the log by then: this one was behind, not beside it.
    run.contentionAtInsert shouldBe 0L
    (0L to 2L).map(entry(path, _).runId) shouldBe Seq(None, None, Some(run.runId))
  }

  test("Delta's commit under an epoch that a later one replaced is refused, and not tried again") {
    val path = create("out-of-turn")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"out-of-turn.${UUID.randomUUID()}/bronze"
    // A run takes the work, says so, and writes; then another takes it over.
    val lost = WriterEpoch(key, 1L)
    val zombie = CommitContext.forRun(UUID.randomUUID(), lost)
    WriterEpochs.announce(conf, lost, zombie.runId).epoch shouldBe 1L
    val next = UUID.randomUUID()
    def batch(of: CommitContext, number: Long): Unit = of.attribute {
      rows(number * 10, number * 10 + 10).write
        .format("delta")
        .mode("append")
        .option("txnAppId", key)
        .option("txnVersion", number)
        .save(path)
    }
    batch(zombie, 1L)
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), next).epoch shouldBe 2L
    // The run that lost its turn is told so when it asks, too.
    WriterEpochs.announce(conf, lost, zombie.runId) shouldBe EpochInForce(2L, Some(next))

    val failure = intercept[Exception](batch(zombie, 2L))

    val refusal = causesOf(failure).collectFirst { case e: EpochNotInForceException => e }
    refusal.map(e => (e.epoch, e.inForce)) shouldBe Some((lost, Some(2L)))
    // Delta neither tried the version again nor moved on to the next: the table is as it was,
    // and no version was taken for the commit.
    versionOf(path) shouldBe 1L
    countOf(path) shouldBe 20L
    store.latestEntry(keyOf(path)).map(_.version) shouldBe Some(1L)
    Files.exists(commitFile(path, 2)) shouldBe false
    DeltaLog.forTable(spark, path).update().transactions.get(key) shouldBe Some(1L)
    zombie.contention shouldBe 0L

    // The run that has the turn writes the batch that the other could not.
    batch(CommitContext.forRun(next, WriterEpoch(key, 2L)), 2L)
    versionOf(path) shouldBe 2L
    countOf(path) shouldBe 30L
  }

  test("an OPTIMIZE under an epoch that a later one replaced is refused, and not tried again") {
    // Files to put together, and a compaction that held the turn at the table, and lost it.
    val path = create("compacted-out-of-turn")
    append(path, 10L, 20L)
    append(path, 20L, 30L)
    val conf = spark.sessionState.newHadoopConf()
    val key = s"compaction-out-of-turn.${UUID.randomUUID()}"
    val lost = WriterEpoch(key, 1L)
    val zombie = CommitContext.forRun(UUID.randomUUID(), lost)
    WriterEpochs.announce(conf, lost, zombie.runId).epoch shouldBe 1L
    val inTurn = CommitContext.forRun(UUID.randomUUID(), WriterEpoch(key, 2L))
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), inTurn.runId).epoch shouldBe 2L
    def files(): Seq[String] =
      DeltaLog.forTable(spark, path).update().allFiles.collect().toSeq.map(_.path).sorted
    val before = files()
    before.size should be > 1
    def compact(of: CommitContext): Unit =
      of.attribute(DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit)

    val failure = intercept[Exception](compact(zombie))

    // The refusal of the store is what the compaction fails with, on the thread that ran it.
    val refusal = causesOf(failure).collectFirst { case e: EpochNotInForceException => e }
    refusal.map(e => (e.epoch, e.inForce)) shouldBe Some((lost, Some(2L)))
    // Delta neither tried the version again nor made the compaction again: the table is as it
    // was, with its files, and no version was taken for the commit.
    versionOf(path) shouldBe 2L
    files() shouldBe before
    countOf(path) shouldBe 30L
    store.latestEntry(keyOf(path)).map(_.version) shouldBe Some(2L)
    Files.exists(commitFile(path, 3)) shouldBe false
    zombie.contention shouldBe 0L

    // The one that has the turn compacts the table, in a commit that is its run's.
    compact(inTurn)
    versionOf(path) shouldBe 3L
    files() should have size 1
    countOf(path) shouldBe 30L
    entry(path, 3).runId shouldBe Some(inTurn.runId)
  }

  test("Delta's commit that says another count than its run expects is refused, and not retried") {
    val path = create("counted")
    val run = CommitContext.forRun(UUID.randomUUID())
    def batch(expected: Long): Unit =
      run.expecting(path, Expected.exactly("numOutputRows", expected)) {
        rows(10L, 15L).write.format("delta").mode("append").save(path)
      }

    val failure = intercept[Exception](batch(6L))

    val refusal = causesOf(failure).collectFirst { case e: CountNotExpectedException => e }
    refusal.map(e => (e.version, e.expected, e.said)) shouldBe
      Some((1L, "numOutputRows 6", Right(5L)))
    // Nothing of it is in the table, and no version was taken for it.
    versionOf(path) shouldBe 0L
    countOf(path) shouldBe 10L
    store.latestEntry(keyOf(path)).map(_.version) shouldBe Some(0L)
    Files.exists(commitFile(path, 1)) shouldBe false

    // Expected as it is, it is written.
    batch(5L)
    versionOf(path) shouldBe 1L
    countOf(path) shouldBe 15L
  }

  test("a MERGE is held to the rows that it was given, and a count to what it is at the commit") {
    val path = create("merged")
    val run = CommitContext.forRun(UUID.randomUUID())
    val given = rows(5L, 12L)
    def merge(): Unit =
      DeltaTable
        .forPath(spark, path)
        .as("t")
        .merge(given.as("s"), "t.id = s.id")
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .execute(): Unit

    an[Exception] should be thrownBy
      run.expecting(path, Expected.exactly("numSourceRows", 8L))(merge())
    versionOf(path) shouldBe 0L
    run.expecting(path, Expected.exactly("numSourceRows", 7L))(merge())
    versionOf(path) shouldBe 1L
    countOf(path) shouldBe 12L

    // A count that the write makes as it reads its rows, whole by the time of its commit.
    val read = spark.sparkContext.longAccumulator("rows read")
    val counted = udf { () => read.add(1L); true }.asNondeterministic()
    run.expecting(path, Expected.askedAtCommit("numOutputRows", () => read.sum)) {
      rows(20L, 23L).where(counted()).write.format("delta").mode("append").save(path)
    }
    read.sum shouldBe 3L
    countOf(path) shouldBe 15L
  }

  test(
    "a commit in the context of the rows of a batch that does not say the state that its run " +
      "gave it gets no version"
  ) {
    val path = create("said")
    val run = CommitContext.forRun(UUID.randomUUID())
    // As the engine says the state of a sequence in the commit of a batch (ADR-0037 §1): a
    // field of what the commit says of itself, which Delta writes as a text in its commitInfo.
    def state(at: String) =
      s""""state":{"format":1,"control_plane":"0bde0d73-51be-4a2a-a47a-c10d2258749e",""" +
        s""""after":{"watermark":{"version":1,"value":"$at"}}}"""
    val given = state("2026-11-19T11:00:00Z")
    def batch(says: Option[String]): Unit = run.saying(path, given) {
      val writer = rows(10L, 15L).write.format("delta").mode("append")
      says.fold(writer)(writer.option("userMetadata", _)).save(path)
    }

    // A commit that says its batch and no state, one that says the state of another batch, and
    // one that says nothing of itself: none of them is in the table, and no version was taken.
    Seq(
      Some("""{"run_id":"r","batch_seq":2}"""),
      Some(s"""{"run_id":"r","batch_seq":2,${state("2026-11-19T12:00:00Z")}}"""),
      None
    ).foreach { says =>
      withClue(says) {
        val failure = intercept[Exception](batch(says))
        val refusal = causesOf(failure).collectFirst { case e: NotSaidException => e }
        refusal.map(e => (e.version, e.expected)) shouldBe Some((1L, given))
        versionOf(path) shouldBe 0L
        countOf(path) shouldBe 10L
        store.latestEntry(keyOf(path)).map(_.version) shouldBe Some(0L)
        Files.exists(commitFile(path, 1)) shouldBe false
      }
    }

    // Said as it was given, it is written; and the commit after it in the block is held to
    // nothing, as it is of no batch.
    run.saying(path, given) {
      rows(10L, 15L).write
        .format("delta")
        .mode("append")
        .option("userMetadata", s"""{"run_id":"r","batch_seq":2,$given}""")
        .save(path)
      append(path, 15L, 16L)
    }
    versionOf(path) shouldBe 2L
    countOf(path) shouldBe 16L

    // A MERGE says it by the setting of its session, which is all that it has, and is held to
    // it the same.
    def merge(): Unit =
      DeltaTable
        .forPath(spark, path)
        .as("t")
        .merge(rows(14L, 18L).as("s"), "t.id = s.id")
        .whenNotMatched()
        .insertAll()
        .execute(): Unit
    an[Exception] should be thrownBy run.saying(path, given)(merge())
    versionOf(path) shouldBe 2L
    spark.conf.set(SaidByCommits, s"""{"run_id":"r","batch_seq":3,$given}""")
    try run.saying(path, given)(merge())
    finally spark.conf.unset(SaidByCommits)
    versionOf(path) shouldBe 3L
    countOf(path) shouldBe 18L

    // And beside a count and a base, each of which holds the same commit.
    an[Exception] should be thrownBy
      run.saying(path, given) {
        run.expecting(path, Expected.exactly("numOutputRows", 2L)) {
          run.basedOn(path, 3L)(append(path, 18L, 20L))
        }
      }
    versionOf(path) shouldBe 3L

    // A state with what a text of JSON escapes, and with letters that it does not: quotes, a
    // backslash and a line break as JSON writes them, and letters outside ASCII as they are.
    // Delta writes each as the LogStore looks for it.
    val escaped =
      """"state":{"after":{"watermark":{"value":"a \"b\" \\ c\nd \u00f1 € 日"}}}"""
    run.saying(path, escaped) {
      rows(18L, 19L).write
        .format("delta")
        .mode("append")
        .option("userMetadata", s"""{"batch_seq":4,$escaped}""")
        .save(path)
    }
    versionOf(path) shouldBe 4L
  }

  test("what no epoch numbers is written as before: maintenance, and a run that names none") {
    val path = create("unnumbered")
    val conf = spark.sessionState.newHadoopConf()
    val key = s"unnumbered.${UUID.randomUUID()}/bronze"
    val numbered = CommitContext.forRun(UUID.randomUUID(), WriterEpoch(key, 1L))
    WriterEpochs.announce(conf, WriterEpoch(key, 1L), numbered.runId).epoch shouldBe 1L
    numbered.attribute(append(path, 10L, 20L))
    WriterEpochs.announce(conf, WriterEpoch(key, 2L), UUID.randomUUID()).epoch shouldBe 2L

    // An operator's OPTIMIZE and DELETE, outside any context; a MERGE of a run that names no
    // epoch, as a writer that no lease numbers. None is held to the epochs of the table's
    // other writers.
    append(path, 20L, 30L)
    DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit
    DeltaTable.forPath(spark, path).delete("id < 5")
    CommitContext.forRun(UUID.randomUUID()).attribute {
      DeltaTable
        .forPath(spark, path)
        .as("target")
        .merge(rows(25L, 35L).as("source"), "target.id = source.id")
        .whenNotMatched()
        .insertAll()
        .execute()
    }

    versionOf(path) shouldBe 5L
    countOf(path) shouldBe 30L
  }

  test("a checkpoint's pointer is written through the LogStore, and a new reader follows it") {
    val path = create("checkpointed")
    append(path, 10L, 20L)
    val log = DeltaLog.forTable(spark, path)
    log.checkpoint(log.update())

    // Replaced whole, without a sidecar that could go stale; and no entry for it.
    val logFiles = Using.resource(Files.list(logOf(path))) {
      _.iterator.asScala.map(_.getFileName.toString).toList
    }
    logFiles should contain("_last_checkpoint")
    logFiles should not contain "._last_checkpoint.crc"
    store.latestEntry(keyOf(path)).map(_.version) shouldBe Some(1L)

    // A reader that has nothing cached starts from the pointer.
    DeltaLog.clearCache()
    versionOf(path) shouldBe 1L
    countOf(path) shouldBe 20L
  }

  test("a commit made without the LogStore is in what Delta reads, and stops what Delta writes") {
    val path = create("tainted")
    append(path, 10L, 20L)
    // Another process, with Delta's default LogStore, commits version 2.
    val hadoopConf = spark.sessionState.newHadoopConf()
    new HDFSLogStore(hadoopConf)
      .write(new Path(commitFile(path, 2).toUri), Iterator(EmptyCommit).asJava, false, hadoopConf)

    // Delta's read finds it, and goes on: the commit is in the log.
    versionOf(path) shouldBe 2L
    countOf(path) shouldBe 20L
    val reason = store.registration(keyOf(path)).flatMap(_.taintReason)
    reason.getOrElse(fail("the table is not tainted")) should include("version 2")

    // Delta's next commit is refused by the LogStore, and nothing is written.
    val failure = intercept[Exception](append(path, 20L, 30L))
    causesOf(failure).exists(_.isInstanceOf[TableTaintedException]) shouldBe true
    versionOf(path) shouldBe 2L
    Files.exists(commitFile(path, 3)) shouldBe false
  }
}
