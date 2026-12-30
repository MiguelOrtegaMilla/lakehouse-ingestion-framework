package lakehouse.ingestion.it.delta

import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.time.Instant
import java.time.temporal.ChronoUnit

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.circe.Json
import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.{
  PathTableLocator,
  Profile,
  RelativePath,
  RootUri,
  SourceId,
  TableLocation
}
import lakehouse.ingestion.core.control.{
  BatchId,
  Compaction,
  FailureClass,
  Layer,
  RunId,
  TableChange,
  TableTransactions,
  TxnAppId
}
import lakehouse.ingestion.engine.failure.RunFailedException
import lakehouse.ingestion.engine.delta.{BatchCommit, CommitMetadata, DeltaTableTransactions}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.logstore.{LakeFixture, LogStores}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.sources.DeltaSQLConf

/**
 * What a real Delta table says of its batches, read from its log through the coordinated
 * LogStore (P5.4): the contract that the simulation of P4 passes too, and what only a real
 * table can get wrong.
 *
 * What is assumed of Delta itself in the answers is pinned apart, with no code of the engine
 * (`DeltaSetTransactionContractSpec`).
 */
final class DeltaTableTransactionsSpec
    extends TableTransactionsContract
    with CoordinatedDeltaSuite {

  private lazy val locator =
    new PathTableLocator(RootUri.parse(workDir.resolve("tables").toUri.toString).value)

  private lazy val delta = new DeltaTableTransactions(spark)

  override protected def tables: TableTransactions = delta

  override protected def newTable(name: String): TableLocation =
    locator.locate(RelativePath.parse(name).value)

  /** An idempotent append that says its batch in its commit, as the engine writes one. */
  override protected def write(
      table: TableLocation,
      source: SourceId,
      batch: BatchId,
      rows: Seq[String]
  ): Option[Long] = {
    val before = versionOf(table.uri)
    val after =
      append(table, batch, rows, Some(CommitMetadata(RunId.generate(), source, batch).text))
    Option.when(after > before)(after)
  }

  /**
   * An idempotent append, with whatever its commit is to say of itself.
   *
   * @return the version of the table after it
   */
  private def append(
      table: TableLocation,
      batch: BatchId,
      rows: Seq[String],
      userMetadata: Option[String]
  ): Long = {
    val writer = frame(rows).write
      .format("delta")
      .mode("append")
      .option("txnAppId", batch.app.value)
      .option("txnVersion", batch.seq.value)
    userMetadata.fold(writer)(writer.option(CommitMetadata.WriteOption, _)).save(table.uri)
    versionOf(table.uri)
  }

  override protected def rowsOf(table: TableLocation): Seq[String] =
    spark.read.format("delta").load(table.uri).collect().map(_.getString(0)).sorted.toSeq

  private def frame(rows: Seq[String]) = {
    val session = spark
    import session.implicits._
    rows.toDF("value")
  }

  /** A commit of some other writer: no transaction, and whatever it says of itself. */
  private def foreign(table: TableLocation, userMetadata: Option[String]): Long = {
    val writer = frame(Seq("not a batch")).write.format("delta").mode("append")
    userMetadata.fold(writer)(writer.option(CommitMetadata.WriteOption, _)).save(table.uri)
    versionOf(table.uri)
  }

  test("asking for a table that is not there makes nothing: no directory, no registration") {
    val table = newTable("never-made")

    delta.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe None
    delta.committedAt(table, batch(returns, 1)) shouldBe None

    Files.exists(directoryOf(table.uri)) shouldBe false
    store.registration(keyOf(table.uri)) shouldBe None
  }

  test("a directory that is no table has no batch, and is left as it is") {
    val table = newTable("just-files")
    val directory = Files.createDirectories(directoryOf(table.uri))
    Files.write(directory.resolve("data.csv"), "a,b\n1,2\n".getBytes("UTF-8"))

    delta.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe None
    delta.committedAt(table, batch(returns, 1)) shouldBe None

    Using.resource(Files.list(directory)) { files =>
      files.iterator.asScala.map(_.getFileName.toString).toSeq shouldBe Seq("data.csv")
    }
  }

  test("the log is read, and not what this process remembers of the table") {
    val table = newTable("another-process")
    writeBatch(table, returns, 1).value shouldBe 0
    // This process has looked at the table, and has it in its cache at version 0.
    delta.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe Some(1)

    // Another process commits batch 2: through a LogStore of its own, on the same
    // coordination, with nothing of this session in between.
    val metadata = CommitMetadata(RunId.generate(), returns, batch(returns, 2))
    val commit = Seq(
      Json.obj(
        "commitInfo" -> Json.obj(
          "timestamp" -> Json.fromLong(System.currentTimeMillis()),
          "operation" -> Json.fromString("WRITE"),
          "operationParameters" -> Json.obj(),
          "userMetadata" -> Json.fromString(metadata.text)
        )
      ),
      Json.obj(
        "txn" -> Json.obj(
          "appId" -> Json.fromString(metadata.batch.app.value),
          "version" -> Json.fromLong(2),
          "lastUpdated" -> Json.fromLong(System.currentTimeMillis())
        )
      )
    ).map(_.noSpaces)
    LogStores
      .over(store)
      .write(
        new Path(commitFile(table.uri, 1).toUri),
        commit.iterator.asJava,
        false,
        spark.sessionState.newHadoopConf()
      )

    delta.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe Some(2)
    delta.committedAt(table, batch(returns, 2)) shouldBe Some(1)
    // And Delta, asked to write that batch again, skips it: the two agree on what is there.
    writeBatch(table, returns, 2) shouldBe None
  }

  test("a log longer than a page is read further back, across checkpoints") {
    val table = newTable("long-log")
    val one = new DeltaTableTransactions(spark, firstPage = 1)
    val two = new DeltaTableTransactions(spark, firstPage = 2)
    // A checkpoint every three commits: the state of the table is then read from one, and the
    // commits before it are still in the log.
    val interval = "spark.databricks.delta.properties.defaults.checkpointInterval"
    spark.conf.set(interval, "3")
    val versions =
      try (1L to 10L).map(seq => writeBatch(table, returns, seq).value)
      finally spark.conf.unset(interval)

    Files.exists(logOf(table.uri).resolve("_last_checkpoint")) shouldBe true
    versions shouldBe (0L to 9L)
    one.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe Some(10)
    // Three pages: the last commit, the eight before it, and the first of the table.
    (1L to 10L).map(seq => one.committedAt(table, batch(returns, seq)).value) shouldBe versions
    // Two: the last two commits, and the other eight in a page of sixteen.
    (1L to 10L).map(seq => two.committedAt(table, batch(returns, seq)).value) shouldBe versions
    (1L to 10L).map(seq => delta.committedAt(table, batch(returns, seq)).value) shouldBe versions
  }

  /** A commit by where it is and what it counts, as the tests of before ADR-0037 compare it. */
  private def counts(commit: BatchCommit): BatchCommit = commit.copy(run = None, state = None)

  test("the commit of a batch says the run that wrote it, and the state that it says") {
    val table = newTable("whose")
    val run = RunId.generate()
    val state = CommitMetadata.State(java.util.UUID.randomUUID(), None)
    append(
      table,
      batch(returns, 1),
      Seq("a"),
      Some(CommitMetadata(run, returns, batch(returns, 1), state = Some(state)).text)
    ) shouldBe 0
    append(
      table,
      batch(returns, 2),
      Seq("b"),
      Some(CommitMetadata(run, returns, batch(returns, 2)).text)
    ) shouldBe 1
    append(table, batch(returns, 3), Seq("c"), None) shouldBe 2

    delta.commit(table, batch(returns, 1)) shouldBe
      Some(BatchCommit(0, Some(1), run = Some(run), state = Some(state)))
    // A commit that says its run and no state, as that of a quarantine; and one that says
    // nothing of itself, which is of nobody that can be told.
    delta.commit(table, batch(returns, 2)) shouldBe Some(BatchCommit(1, Some(1), run = Some(run)))
    delta.commit(table, batch(returns, 3)) shouldBe Some(BatchCommit(2, Some(1)))
  }

  test("the commit of a batch says how many rows it wrote, wherever in the log it is") {
    val table = newTable("counted")
    val one = new DeltaTableTransactions(spark, firstPage = 1)
    write(table, returns, batch(returns, 1), Seq("a", "b", "c")).value shouldBe 0
    write(table, returns, batch(returns, 2), Nil).value shouldBe 1
    write(table, returns, batch(returns, 3), Seq("d")).value shouldBe 2
    // A commit of no batch, which counts rows of its own.
    foreign(table, None) shouldBe 3

    // The last page, and the pages before it.
    Seq(delta, one).foreach { asked =>
      asked.commit(table, batch(returns, 1)).map(counts) shouldBe Some(BatchCommit(0, Some(3)))
      asked.commit(table, batch(returns, 2)).map(counts) shouldBe Some(BatchCommit(1, Some(0)))
      asked.commit(table, batch(returns, 3)).map(counts) shouldBe Some(BatchCommit(2, Some(1)))
      // A batch that the table does not have has no commit, as it has no version.
      asked.commit(table, batch(returns, 4)) shouldBe None
      asked.commit(table, batch(orders, 1)) shouldBe None
    }
    delta.commit(newTable("counted-nowhere"), batch(returns, 1)) shouldBe None
  }

  test("what a commit says of the changes that came late is of a version before its own") {
    val table = newTable("late")
    def saying(seq: Long, asOf: Long): Option[CommitMetadata.Late] = {
      val of = batch(returns, seq)
      val late = CommitMetadata.Late(rows = 1, asOf)
      append(
        table,
        of,
        Seq("a"),
        Some(CommitMetadata(RunId.generate(), returns, of, late = Some(late)).text)
      ) shouldBe seq - 1
      delta.commit(table, of).value.late
    }
    // Nothing is counted of a table before its first commit.
    saying(1, asOf = 0) shouldBe None
    saying(2, asOf = 0) shouldBe Some(CommitMetadata.Late(1, 0))
    saying(3, asOf = 0) shouldBe Some(CommitMetadata.Late(1, 0))
    // Its own version, or one after it: no count was made of a table that was not there yet,
    // and the commits between the two, which say whether it is still true, would be none.
    saying(4, asOf = 3) shouldBe None
    saying(5, asOf = 9) shouldBe None
  }

  test("a commit that added no file wrote no row, and says so by its files") {
    val table = newTable("no-file")
    write(table, returns, batch(returns, 1), Seq("a", "b")).value shouldBe 0
    // Rows in place of those that the table has, where there are none: Delta takes the files
    // away, adds none, and counts no rows in the commit.
    frame(Nil).write
      .format("delta")
      .mode("overwrite")
      .option("txnAppId", batch(returns, 2).app.value)
      .option("txnVersion", batch(returns, 2).seq.value)
      .save(table.uri)
    versionOf(table.uri) shouldBe 1
    rowsOf(table) shouldBe empty

    delta.commit(table, batch(returns, 2)).map(counts) shouldBe Some(BatchCommit(1, Some(0)))
  }

  test("a commit of a session that records no metrics has its version, and no count") {
    val table = newTable("uncounted")
    val metrics = DeltaSQLConf.DELTA_HISTORY_METRICS_ENABLED.key
    spark.conf.set(metrics, "false")
    try write(table, returns, batch(returns, 1), Seq("a", "b")).value shouldBe 0
    finally spark.conf.unset(metrics)
    write(table, returns, batch(returns, 2), Seq("c")).value shouldBe 1

    delta.commit(table, batch(returns, 1)).map(counts) shouldBe Some(BatchCommit(0, None))
    delta.committedAt(table, batch(returns, 1)) shouldBe Some(0)
    delta.commit(table, batch(returns, 2)).map(counts) shouldBe Some(BatchCommit(1, Some(1)))
  }

  test("a log that ends on the edge of a page is read to its beginning, and no further") {
    // A number that was passed over is looked for in every commit: two commits and pages of
    // one, then of eight, and then nothing is left to read.
    val table = newTable("page-edge")
    val one = new DeltaTableTransactions(spark, firstPage = 1)
    writeBatch(table, returns, 1).value shouldBe 0
    writeBatch(table, returns, 3).value shouldBe 1

    one.committedAt(table, batch(returns, 2)) shouldBe None
    one.committedAt(table, batch(returns, 1)) shouldBe Some(0)
    one.committedAt(table, batch(returns, 3)) shouldBe Some(1)
    // Exactly a page of commits, with the batch in none of them.
    new DeltaTableTransactions(spark, firstPage = 2)
      .committedAt(table, batch(returns, 2)) shouldBe None
  }

  test("commits that are of no batch are passed over, whatever they say of themselves") {
    val table = newTable("other-writers")
    val small = new DeltaTableTransactions(spark, firstPage = 2)

    writeBatch(table, returns, 1).value shouldBe 0
    foreign(table, None) shouldBe 1
    foreign(table, Some("nightly load, by hand")) shouldBe 2
    foreign(table, Some("""{"job":"backfill","batch_seq":2}""")) shouldBe 3
    writeBatch(table, returns, 2).value shouldBe 4
    foreign(table, Some("[1,2,3]")) shouldBe 5
    foreign(table, Some("x" * 5000)) shouldBe 6

    small.committedAt(table, batch(returns, 1)) shouldBe Some(0)
    small.committedAt(table, batch(returns, 2)) shouldBe Some(4)
    small.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe Some(2)
    rowsOf(table).count(_ == "not a batch") shouldBe 5
  }

  test("a commit that names a batch which the table does not have is not believed") {
    val table = newTable("forged")
    writeBatch(table, returns, 1).value shouldBe 0
    // The words of a batch, on a write that is not one: no `txn`, so Delta knows no batch 2.
    val claimed = CommitMetadata(RunId.generate(), returns, batch(returns, 2))
    foreign(table, Some(claimed.text)) shouldBe 1

    delta.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe Some(1)
    delta.committedAt(table, batch(returns, 2)) shouldBe None
    // The batch is still to be written, and is: its rows get in, at a version of their own.
    writeBatch(table, returns, 2).value shouldBe 2
    delta.committedAt(table, batch(returns, 2)) shouldBe Some(2)
  }

  test("a batch is where its transaction is, whatever any commit says of itself") {
    val table = newTable("exact")
    def saying(source: SourceId, seq: Long): Option[String] =
      Some(CommitMetadata(RunId.generate(), source, batch(source, seq)).text)

    // Batch 1 says nothing of itself, and batch 2 says that it is a batch of another source.
    append(table, batch(returns, 1), Seq("returns-1"), None) shouldBe 0
    append(table, batch(returns, 2), Seq("returns-2"), saying(orders, 7)) shouldBe 1
    // Then two commits that are of no batch say that they are the two, after them.
    foreign(table, saying(returns, 1)) shouldBe 2
    foreign(table, saying(returns, 2)) shouldBe 3

    delta.committedAt(table, batch(returns, 1)) shouldBe Some(0)
    delta.committedAt(table, batch(returns, 2)) shouldBe Some(1)
    delta.lastVersion(table, TxnAppId.of(orders, Layer.Bronze)) shouldBe None
    delta.committedAt(table, batch(orders, 7)) shouldBe None
  }

  test("the commits that changed a table for a batch are found in a range, and no other") {
    val table = newTable("changed-for-a-batch")
    def changing(source: SourceId, seq: Long, change: TableChange): Option[String] =
      Some(
        CommitMetadata(
          RunId.generate(),
          source,
          batch(source, seq),
          tableChange = Some(change)
        ).text
      )

    writeBatch(table, returns, 1).value shouldBe 0
    // Two for batch 2, as a run that turns two properties on writes them, one of them by a run
    // that died; one for another batch, and one for a batch of another source; then the rows.
    foreign(table, changing(returns, 2, TableChange.ChangeData)) shouldBe 1
    foreign(table, changing(returns, 3, TableChange.TypeWidening)) shouldBe 2
    foreign(table, changing(orders, 2, TableChange.TypeWidening)) shouldBe 3
    foreign(table, None) shouldBe 4
    foreign(table, changing(returns, 2, TableChange.TypeWidening)) shouldBe 5
    writeBatch(table, returns, 2).value shouldBe 6

    delta.changesWithin(table, batch(returns, 2), 1L, 5L) shouldBe
      Vector(1L -> TableChange.ChangeData, 5L -> TableChange.TypeWidening)
    // Within the range alone, from the first commit of the log.
    delta.changesWithin(table, batch(returns, 2), 0L, 4L) shouldBe
      Vector(1L -> TableChange.ChangeData)
    delta.changesWithin(table, batch(returns, 2), 2L, 5L) shouldBe
      Vector(5L -> TableChange.TypeWidening)
    delta.changesWithin(table, batch(returns, 3), 0L, 6L) shouldBe
      Vector(2L -> TableChange.TypeWidening)
    // A range of nothing, and the commit of the rows of the batch, which changes nothing.
    delta.changesWithin(table, batch(returns, 2), 6L, 5L) shouldBe empty
    delta.changesWithin(table, batch(returns, 2), 6L, 6L) shouldBe empty
    // None of them is the batch, whose transaction is in the commit of its rows.
    delta.committedAt(table, batch(returns, 2)) shouldBe Some(6)
    delta.committedAt(table, batch(returns, 3)) shouldBe None
  }

  test("a batch whose commit the log no longer keeps is known to be written, and not where") {
    val table = newTable("cleaned-up")
    val two = new DeltaTableTransactions(spark, firstPage = 2)
    (1L to 5L).map(seq => writeBatch(table, returns, seq).value) shouldBe (0L to 4L)

    // Forty days pass, which is more than the thirty that Delta keeps a commit for, and a
    // checkpoint is written, which is when it cleans a log up.
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    (0L to 4L).foreach(version =>
      Files.setLastModifiedTime(commitFile(table.uri, version), fortyDaysAgo)
    )
    val log = DeltaLog.forTable(spark, table.uri)
    log.checkpoint(log.update())
    (0L to 4L).filter(version => Files.exists(commitFile(table.uri, version))) shouldBe Seq(4L)
    // A run that starts remembers nothing of the table: its state comes from the checkpoint.
    DeltaLog.clearCache()

    Seq(delta, two).foreach { asked =>
      asked.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)) shouldBe Some(5)
      asked.committedAt(table, batch(returns, 5)) shouldBe Some(4)
      (1L to 4L).map(seq => asked.committedAt(table, batch(returns, seq))) shouldBe
        Seq.fill(4)(None)
    }
    // And none of them is written again: Delta has their transaction, and skips them.
    (1L to 5L).map(seq => writeBatch(table, returns, seq)) shouldBe Seq.fill(5)(None)
    rowsOf(table) should have size 15
  }

  test("the commits that changed a table for a batch are found in a log that was cleaned up") {
    val table = newTable("changed-and-cleaned-up")
    def changing(seq: Long, change: TableChange): Option[String] =
      Some(
        CommitMetadata(
          RunId.generate(),
          returns,
          batch(returns, seq),
          tableChange = Some(change)
        ).text
      )
    (1L to 4L).map(seq => writeBatch(table, returns, seq).value) shouldBe (0L to 3L)
    foreign(table, changing(5, TableChange.ChangeData)) shouldBe 4

    // Forty days pass, and a checkpoint cleans the log up: it keeps the commit of version 4.
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    (0L to 4L).foreach(version =>
      Files.setLastModifiedTime(commitFile(table.uri, version), fortyDaysAgo)
    )
    val log = DeltaLog.forTable(spark, table.uri)
    log.checkpoint(log.update())
    (0L to 4L).filter(version => Files.exists(commitFile(table.uri, version))) shouldBe Seq(4L)
    DeltaLog.clearCache()

    // The batch that it changed the table for, written after it: its first batch in the table
    // as far as the log can tell, which is read from the first commit of the log.
    foreign(table, changing(5, TableChange.TypeWidening)) shouldBe 5
    writeBatch(table, returns, 5).value shouldBe 6
    delta.changesWithin(table, batch(returns, 5), 0L, 5L) shouldBe
      Vector(4L -> TableChange.ChangeData, 5L -> TableChange.TypeWidening)
    // A range that the log no longer keeps a commit of has nothing that is known.
    delta.changesWithin(table, batch(returns, 5), 0L, 3L) shouldBe empty
  }

  test(
    "the commit of a compaction is found by its run, from any version before it, and is not " +
      "known once the log no longer keeps it"
  ) {
    val table = newTable("compacted-and-cleaned-up")
    (1L to 3L).map(seq => writeBatch(table, returns, seq).value) shouldBe (0L to 2L)
    val run = RunId.generate()
    // As the engine compacts: in a session of its own, whose commits say what it is.
    val own = spark.newSession()
    own.conf.set(
      Profile.EngineSpark.CommitUserMetadata,
      CommitMetadata.compaction(
        run,
        returns,
        TxnAppId.of(returns, Layer.Bronze),
        whole = true,
        underLeases = false
      )
    )
    DeltaTable.forPath(own, table.uri).optimize().executeCompaction(): Unit
    versionOf(table.uri) shouldBe 3

    // By the run itself, from the version that it looked at the table from; and by a
    // compaction that looks for the commit of one that ended halfway, from as far back as that
    // one looked (P11.8 f): how it compacted is what the commit says, and so is what it counts.
    val did = delta.compactionBy(table, run, 2L).value
    val commit = did.commit.value
    did shouldBe Compaction(whole = true, underLeases = false, Some(commit))
    (commit.version, commit.filesAdded) shouldBe ((3L, 1L))
    commit.filesRemoved should be >= 3L
    delta.compactionBy(table, run, -1L) shouldBe Some(did)
    // Not after it, and not of another run.
    delta.compactionBy(table, run, 3L) shouldBe None
    delta.compactionBy(table, RunId.generate(), -1L) shouldBe None
    // With how far back the log was read: every commit after the version asked, so that none
    // found is none made.
    val looked = delta.lookedFor(table, run, 2L)
    (looked.found, looked.from, looked.whole) shouldBe ((Some(did), 3L, true))
    val nothing = delta.lookedFor(table, run, 3L)
    (nothing.found, nothing.from, nothing.whole) shouldBe ((None, 4L, true))

    // Forty days pass, and a checkpoint cleans the log up: it keeps the commit of version 4.
    writeBatch(table, returns, 4).value shouldBe 4
    val fortyDaysAgo = FileTime.from(Instant.now().minus(40, ChronoUnit.DAYS))
    (0L to 4L).foreach(version =>
      Files.setLastModifiedTime(commitFile(table.uri, version), fortyDaysAgo)
    )
    val log = DeltaLog.forTable(spark, table.uri)
    log.checkpoint(log.update())
    (0L to 4L).filter(version => Files.exists(commitFile(table.uri, version))) shouldBe Seq(4L)
    DeltaLog.clearCache()

    // What the log no longer keeps is not known: asked from a version that it has let go, or
    // from one that it keeps, nothing is found, and nothing fails.
    delta.compactionBy(table, run, -1L) shouldBe None
    delta.compactionBy(table, run, 2L) shouldBe None
    delta.compactionBy(table, run, 3L) shouldBe None
    // And the look says so: it read from the version that the log keeps, which is past the one
    // after the version asked, and so none found is not none made (P11.10 c).
    val past = delta.lookedFor(table, run, 2L)
    (past.found, past.from, past.whole) shouldBe ((None, 4L, false))
    // From a version whose next commit the log keeps, and from the last, it is whole.
    delta.lookedFor(table, run, 3L).whole shouldBe true
    val last = delta.lookedFor(table, run, 4L)
    (last.found, last.from, last.whole) shouldBe ((None, 5L, true))
  }

  test("a commit that took its version and is not published yet is in what a table says") {
    val app = TxnAppId.of(returns, Layer.Bronze)
    // The commit of a batch as Delta writes one: what it did, and the transaction of the batch.
    def commitOf(batch: BatchId): Seq[String] = Seq(
      """{"commitInfo":{"timestamp":1763200000000,"operation":"WRITE","operationParameters":{"mode":"Append"}}}""",
      s"""{"txn":{"appId":"${batch.app.value}","version":${batch.seq.value},"lastUpdated":1763200000000}}"""
    )

    // A run that lost its lease writes batch 2 before the lease is taken again, and dies
    // between the registry and the log: its commit exists, and has no name in the log yet.
    val table = newTable("taken-not-published")
    writeBatch(table, returns, 1).value shouldBe 0
    dieAfterTaking(table.uri, 1L, commitOf(batch(returns, 2)))
    Files.exists(commitFile(table.uri, 1)) shouldBe false
    entry(table.uri, 1L).complete shouldBe false

    // The run that recovers the batch is answered with it: whoever lists the log of a table
    // publishes the commit that was taken first (ADR-0004 §3.3), so the answer is the table's
    // as the registry has it, and not as the storage happened to be.
    delta.lastVersion(table, app) shouldBe Some(2)
    delta.committedAt(table, batch(returns, 2)) shouldBe Some(1)
    Files.exists(commitFile(table.uri, 1)) shouldBe true
    entry(table.uri, 1L).complete shouldBe true

    // The same for a table that is not there yet, whose first commit is the one taken.
    val unborn = newTable("taken-before-it-was-there")
    Files.createDirectories(logOf(unborn.uri))
    dieAfterTaking(unborn.uri, 0L, LakeFixture.Creation :+ commitOf(batch(returns, 1)).last)
    Files.exists(commitFile(unborn.uri, 0)) shouldBe false
    delta.lastVersion(unborn, app) shouldBe Some(1)
    delta.committedAt(unborn, batch(returns, 1)) shouldBe Some(0)
    Files.exists(commitFile(unborn.uri, 0)) shouldBe true
  }

  test("a table that forgets its transactions gets no answer, and a permanent failure for one") {
    val table = newTable("forgetful")
    writeBatch(table, returns, 1).value shouldBe 0
    spark.sql(
      s"ALTER TABLE delta.`${table.uri}` SET TBLPROPERTIES " +
        "('delta.setTransactionRetentionDuration' = 'interval 30 days')"
    ): Unit

    // The batch is there, and within the time that the table keeps it for: the answer would
    // be right today, and is not given, since it is the next that would be wrong.
    Seq[() => Any](
      () => delta.lastVersion(table, TxnAppId.of(returns, Layer.Bronze)),
      () => delta.committedAt(table, batch(returns, 1))
    ).foreach { ask =>
      val refused = intercept[RunFailedException](ask())
      refused.failure shouldBe FailureClass.Permanent
      refused.getMessage should include(DeltaTableTransactions.TransactionRetention)
      refused.getMessage should include(table.uri)
    }
  }
}
