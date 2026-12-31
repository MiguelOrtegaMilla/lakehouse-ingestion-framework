package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.file.{Files, Paths}

import scala.util.Try

import io.delta.exceptions.{
  ConcurrentAppendException,
  ConcurrentTransactionException,
  MetadataChangedException
}
import com.fasterxml.jackson.databind.ObjectMapper
import io.delta.tables.{DeltaMergeBuilder, DeltaTable}
import lakehouse.ingestion.it.logstore.{HeldCommit, RecordingLogStore}
import lakehouse.ingestion.it.support.{JobsRun, LocalSparkSuite}
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.actions.{
  Action,
  AddFile,
  CommitInfo,
  Metadata,
  RemoveFile,
  SetTransaction
}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.storage.StorageLevel
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 does with a `MERGE`: what it records of one whose session names a
 * transaction, and when it takes it for written. The facts that the write of Silver is built on
 * (ADR-0005 §6, ADR-0010 §5; discovery §17, P10; §20).
 *
 * A `MERGE` has no option of its own, as a write of a `DataFrame` has `txnAppId` and
 * `txnVersion`: its transaction is named by two settings of its session, which are internal to
 * Delta. What recovers a batch asks its table for the last transaction of its sequence
 * (`DeltaTableTransactions`), so a `MERGE` that left none in the log of its table, or the one
 * of another session, would leave nothing to ask.
 *
 * Nor has it an option for what its commit says of itself (`userMetadata`), which is a setting
 * of its session too, and stays in it as the transaction does. And its commit counts the rows
 * that it added and those that it changed apart from those that it wrote again as they were,
 * which are every row of a file with a row that it was given, where it has a clause for the
 * rows that the table does not have. And it copies what it is given before it reads it, unless
 * it reads tables of Delta alone or its session says otherwise, which is a setting too.
 *
 * A clause that compares a change with the row of its key, column by column with `<=>`, is what
 * P12.0 builds on: what `<=>` takes as the same value of each type, that the text of a double
 * or a float tells -0.0 from 0.0 where `<=>` does not, the forms of a struct, an array and a map
 * that a clause can compare, what a clause may say of a column that its `MERGE` adds, what
 * change data a `MERGE` that writes rows again as they were has, and what deletion vectors
 * spare it.
 *
 * These are characterisation tests, as those of `DeltaSetTransactionContractSpec` are: they test
 * Delta, and no code of the engine is in them. Each table is one of rows of two sources, by
 * `_source_id`, which it is partitioned by, as a table of Silver that several sources write
 * (ADR-0010 §3). An upgrade that changes one of these facts fails here, with the name of the
 * assumption that it breaks (ADR-0014, upgrade procedure).
 *
 * A write that another commits under is held at the commit of its file by `HeldCommit`.
 */
final class DeltaMergeContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach {

  import DeltaMergeContractSpec._

  override protected def sparkConf: Map[String, String] = Map(
    "spark.delta.logStore.file.impl" -> classOf[RecordingLogStore].getName
  )

  override def beforeEach(): Unit = {
    super.beforeEach()
    RecordingLogStore.reset()
  }

  override def afterEach(): Unit =
    try RecordingLogStore.reset()
    finally super.afterEach()

  // ---------------------------------------------------------------------------------------------
  // The transaction of a MERGE
  // ---------------------------------------------------------------------------------------------

  test("the transaction of a MERGE is named by two settings of its session, which has none") {
    // Settings internal to Delta: one that named them otherwise would leave the engine setting
    // what nothing reads, and every MERGE of it written again by the run that recovers it.
    DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID.key shouldBe TxnAppId
    DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION.key shouldBe TxnVersion
    DeltaSQLConf.DELTA_IDEMPOTENT_DML_AUTO_RESET_ENABLED.key shouldBe AutoReset
    DeltaSQLConf.DELTA_IDEMPOTENT_DML_AUTO_RESET_ENABLED.defaultValue shouldBe Some(false)

    val session = spark.newSession()
    session.conf.getOption(TxnAppId) shouldBe None
    session.conf.getOption(TxnVersion) shouldBe None
  }

  test("a MERGE in a session that names a transaction has it recorded in the commit of its rows") {
    val path = made("recorded", (Orders, 1, "a"), (Orders, 2, "b"))
    val session = sessionOf(OrdersSilver -> 1L)

    upsert(session, path, Seq((Orders, 2, "b2"), (Orders, 3, "c")))

    // One commit, which is the one that takes the old rows away and adds the new ones.
    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.operation shouldBe Some("MERGE")
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    commit.added should not be empty
    commit.removed should not be empty
    rowsAt(path, 0) shouldBe Seq((Orders, 1, "a"), (Orders, 2, "b"))
    rowsOf(path) shouldBe Seq((Orders, 1, "a"), (Orders, 2, "b2"), (Orders, 3, "c"))
    // And the table knows it as it knows the one of a write, which is where it is asked.
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 1L)

    // A session that names none records none.
    upsert(spark.newSession(), path, Seq((Orders, 4, "d")))
    lastCommit(path).version shouldBe 2L
    lastCommit(path).transactions shouldBe empty
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 1L)
  }

  test("a MERGE whose transaction the table has is not committed, and changes no row") {
    val path = made("skipped", (Orders, 1, "a"))
    upsert(sessionOf(OrdersSilver -> 1L), path, Seq((Orders, 1, "a1")))
    upsert(sessionOf(OrdersSilver -> 2L), path, Seq((Orders, 1, "a2")))
    upsert(sessionOf(ReturnsSilver -> 1L), path, Seq((Returns, 1, "r")))
    snapshot(path).version shouldBe 3L
    val written = Seq((Orders, 1, "a2"), (Returns, 1, "r"))
    rowsOf(path) shouldBe written

    // The last of a sequence, one before it, and the last of another: in a session of its own
    // each, as the run that writes a batch again has.
    Seq(OrdersSilver -> 2L, OrdersSilver -> 1L, ReturnsSilver -> 1L).foreach { transaction =>
      withClue(s"$transaction: ") {
        upsert(sessionOf(transaction), path, Seq((Orders, 1, "again"), (Orders, 9, "new")))
        snapshot(path).version shouldBe 3L
        rowsOf(path) shouldBe written
      }
    }
    // The next of a sequence is.
    upsert(sessionOf(OrdersSilver -> 3L), path, Seq((Orders, 1, "a3")))
    snapshot(path).version shouldBe 4L
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 3L, ReturnsSilver -> 1L)
  }

  test("a MERGE that changes no row commits its transaction all the same, with no file") {
    val path = made("nothing", (Orders, 1, "a"))

    // With no row to merge.
    upsert(sessionOf(OrdersSilver -> 1L), path, Nil)
    val empty = lastCommit(path)
    empty.version shouldBe 1L
    empty.transactions shouldBe Seq(OrdersSilver -> 1L)
    (empty.added, empty.removed) shouldBe ((Nil, Nil))

    // And with rows that its conditions let none of through.
    val session = sessionOf(OrdersSilver -> 2L)
    import session.implicits._
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(Seq((Orders, 1, "a1")).toDF(Columns: _*).as("s"), Key)
      .whenMatched("s.v < t.v")
      .updateAll()
      .execute(): Unit
    val guarded = lastCommit(path)
    guarded.version shouldBe 2L
    guarded.transactions shouldBe Seq(OrdersSilver -> 2L)
    (guarded.added, guarded.removed) shouldBe ((Nil, Nil))

    rowsOf(path) shouldBe Seq((Orders, 1, "a"))
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 2L)
  }

  test("a session that names a sequence and no version of it, or the other way, merges nothing") {
    val path = made("half", (Orders, 1, "a"))
    Seq(TxnAppId -> OrdersSilver, TxnVersion -> "1").foreach { case (setting, value) =>
      withClue(s"$setting alone: ") {
        val session = spark.newSession()
        session.conf.set(setting, value)
        val refusal = intercept[Exception](upsert(session, path, Seq((Orders, 1, "a1"))))
        conditionOf(refusal) shouldBe Some("DELTA_INVALID_IDEMPOTENT_WRITES_OPTIONS")
        snapshot(path).version shouldBe 0L
      }
    }
  }

  test("the transaction stays named in its session after a MERGE, unless it is told to reset") {
    val path = made("stays", (Orders, 1, "a"))
    val session = sessionOf(OrdersSilver -> 1L)
    upsert(session, path, Seq((Orders, 1, "a1")))
    session.conf.getOption(TxnAppId) shouldBe Some(OrdersSilver)
    session.conf.getOption(TxnVersion) shouldBe Some("1")
    // So the next MERGE of the session is the same transaction, and is not written.
    upsert(session, path, Seq((Orders, 2, "b")))
    snapshot(path).version shouldBe 1L
    rowsOf(path) shouldBe Seq((Orders, 1, "a1"))

    // Told to, Delta takes the version off the session, and leaves the sequence: after a MERGE
    // that it committed, and after one that it did not.
    val resetting = sessionOf(OrdersSilver -> 2L)
    resetting.conf.set(AutoReset, "true")
    upsert(resetting, path, Seq((Orders, 1, "a2")))
    snapshot(path).version shouldBe 2L
    resetting.conf.getOption(TxnVersion) shouldBe None
    resetting.conf.getOption(TxnAppId) shouldBe Some(OrdersSilver)

    resetting.conf.set(TxnVersion, "2")
    upsert(resetting, path, Seq((Orders, 1, "again")))
    snapshot(path).version shouldBe 2L
    resetting.conf.getOption(TxnVersion) shouldBe None
    // What is left names half a transaction, which merges nothing.
    conditionOf(intercept[Exception](upsert(resetting, path, Seq((Orders, 1, "a3"))))) shouldBe
      Some("DELTA_INVALID_IDEMPOTENT_WRITES_OPTIONS")
    rowsOf(path) shouldBe Seq((Orders, 1, "a2"))
  }

  test("the transaction of a MERGE is that of the session of its table, whichever is active") {
    val path = made("of-its-session", (Orders, 1, "a"))
    val ours = sessionOf(OrdersSilver -> 1L)
    val other = sessionOf(ReturnsSilver -> 7L)

    SparkSession.setActiveSession(other)
    try upsert(ours, path, Seq((Orders, 1, "a1")))
    finally SparkSession.setActiveSession(spark)

    lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 1L)
    // And the sessions are as they were: neither took anything of the other.
    other.conf.getOption(TxnAppId) shouldBe Some(ReturnsSilver)
    other.conf.getOption(TxnVersion) shouldBe Some("7")
    spark.conf.getOption(TxnAppId) shouldBe None
  }

  test("two sessions that merge at once record each its own transaction") {
    val orders = made("at-once-orders", (Orders, 1, "a"))
    val returns = made("at-once-returns", (Returns, 1, "r"))

    // Five times over, each with the next of both sequences: the MERGE of one is held at its
    // commit, with its rows written, while the other is run from its first line to its last.
    (1L to 5L).foreach { version =>
      val ours = sessionOf(OrdersSilver -> version)
      val theirs = sessionOf(ReturnsSilver -> (version + 100))
      val outcome = HeldCommit.under(snapshot(orders).version + 1) {
        upsert(ours, orders, Seq((Orders, 1, s"a$version")))
      } {
        upsert(theirs, returns, Seq((Returns, 1, s"r$version")))
      }
      outcome.isSuccess shouldBe true
    }

    commits(orders).drop(1).map(_.transactions) shouldBe (1L to 5L).map(v => Seq(OrdersSilver -> v))
    commits(returns).drop(1).map(_.transactions) shouldBe
      (1L to 5L).map(v => Seq(ReturnsSilver -> (v + 100)))
    rowsOf(orders) shouldBe Seq((Orders, 1, "a5"))
    rowsOf(returns) shouldBe Seq((Returns, 1, "r5"))
  }

  test("a MERGE whose transaction another commits under it fails, and writes nothing") {
    // Another writer under the name of the sequence: a run that lost its lease and went on, or
    // this one, if it is the one that lost it (ADR-0010).
    val theirs = Seq[(String, String => Unit)](
      // The same batch, merged by the other from its first line to its last.
      "the same MERGE" -> { path =>
        upsert(sessionOf(OrdersSilver -> 1L), path, Seq((Orders, 1, "merged")), OfOrders)
      },
      // And rows that by themselves are in the way of no MERGE of this source: of another one,
      // which the condition of ours leaves out.
      "an append of another source" -> { path =>
        append(spark, path, Seq((Returns, 1, "appended")), Some(OrdersSilver -> 1L))
      }
    )
    theirs.foreach { case (kind, write) =>
      withClue(s"under $kind: ") {
        val path = made("same-transaction", (Orders, 1, "a"))
        val outcome = under(path) {
          upsert(sessionOf(OrdersSilver -> 1L), path, Seq((Orders, 1, "merged")), OfOrders)
        }(write(path))

        // Delta checks the transactions of a commit before its files: it is this failure also
        // where the rows of the other are in the way of ours.
        failureOf(outcome) shouldBe a[ConcurrentTransactionException]
        snapshot(path).version shouldBe 1L
        commits(path).flatMap(_.transactions) shouldBe Seq(OrdersSilver -> 1L)
      }
    }

    // Under another name, the append fails none.
    val path = made("another-transaction", (Orders, 1, "a"))
    under(path) {
      upsert(sessionOf(OrdersSilver -> 1L), path, Seq((Orders, 1, "merged")), OfOrders)
    } {
      append(spark, path, Seq((Returns, 1, "appended")), Some(ReturnsSilver -> 1L))
    }.isSuccess shouldBe true
    commits(path).map(_.transactions) shouldBe
      Seq(Nil, Seq(ReturnsSilver -> 1L), Seq(OrdersSilver -> 1L))
    rowsOf(path) shouldBe Seq((Orders, 1, "merged"), (Returns, 1, "appended"))
  }

  test("every write of a session that names a transaction takes it, unless it names its own") {
    val path = made("every-write", (Orders, 1, "a"))
    val session = sessionOf(OrdersSilver -> 1L)

    // An append by a writer with no option, as the MERGE of the session would be.
    append(session, path, Seq((Orders, 2, "b")), None)
    lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
    // So the MERGE that comes after it in the session finds its transaction there.
    upsert(session, path, Seq((Orders, 3, "c")))
    snapshot(path).version shouldBe 1L

    // A writer that names its own is recorded under it, whatever the session names.
    append(session, path, Seq((Orders, 4, "d")), Some(ReturnsSilver -> 1L))
    lastCommit(path).version shouldBe 2L
    lastCommit(path).transactions shouldBe Seq(ReturnsSilver -> 1L)

    // And a statement that changes the table, and no row of it, takes none: the MERGE that
    // comes after it in the session is written.
    val altering = sessionOf(OrdersSilver -> 2L)
    altering.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('lakehouse.x' = 'y')").collect()
    lastCommit(path).version shouldBe 3L
    lastCommit(path).transactions shouldBe empty
    upsert(altering, path, Seq((Orders, 5, "e")))
    lastCommit(path).version shouldBe 4L
    lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 2L)
  }

  // ---------------------------------------------------------------------------------------------
  // What the commit of a MERGE says of itself
  // ---------------------------------------------------------------------------------------------

  test("the commit of a MERGE counts the rows that it was given, added and changed") {
    // Three rows of a source in one file, so that what is written again of it is known.
    val path = madeInOneFile("counted", (Orders, 1, "a"), (Orders, 2, "b"), (Orders, 3, "c"))

    // One row that is changed, one that the table has and that the clause does not let through,
    // and one that the table does not have.
    guarded(
      sessionOf(OrdersSilver -> 1L),
      path,
      Seq((Orders, 2, "b2"), (Orders, 3, Kept), (Orders, 4, "d"))
    )
    val commit = lastCommit(path)
    commit.operation shouldBe Some("MERGE")
    commit.metric("numSourceRows") shouldBe Some(3L)
    commit.metric("numTargetRowsInserted") shouldBe Some(1L)
    commit.metric("numTargetRowsUpdated") shouldBe Some(1L)
    // The file is written again whole: the two rows that are as they were are counted with
    // those that the MERGE wrote, and apart.
    commit.metric("numTargetRowsCopied") shouldBe Some(2L)
    commit.metric("numOutputRows") shouldBe Some(4L)
    rowsOf(path) shouldBe Seq(
      (Orders, 1, "a"),
      (Orders, 2, "b2"),
      (Orders, 3, "c"),
      (Orders, 4, "d")
    )

    // With no row to merge: a commit with no file, which counts none.
    guarded(sessionOf(OrdersSilver -> 2L), path, Nil)
    val empty = lastCommit(path)
    empty.version shouldBe 2L
    (empty.added, empty.removed) shouldBe ((Nil, Nil))
    empty.metric("numSourceRows") shouldBe Some(0L)
    empty.metric("numTargetRowsInserted") shouldBe Some(0L)
    empty.metric("numTargetRowsUpdated") shouldBe Some(0L)
    empty.metric("numOutputRows") shouldBe Some(0L)
  }

  test("a MERGE that may add rows writes again the file of a row that it does not change") {
    val path = madeInOneFile("written-again", (Orders, 1, "a"), (Orders, 2, "b"))
    val before = filesOf(path, Orders)

    // Rows that the table has, and that the clause lets none of through.
    guarded(sessionOf(OrdersSilver -> 1L), path, Seq((Orders, 1, Kept), (Orders, 2, Kept)))
    val commit = lastCommit(path)
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    commit.metric("numTargetRowsInserted") shouldBe Some(0L)
    commit.metric("numTargetRowsUpdated") shouldBe Some(0L)
    rowsOf(path) shouldBe Seq((Orders, 1, "a"), (Orders, 2, "b"))
    // The rows are as they were, in files that are not.
    commit.removed shouldBe before
    commit.added should have size 1
    commit.metric("numTargetRowsCopied") shouldBe Some(2L)
    commit.metric("numOutputRows") shouldBe Some(2L)
  }

  test("the commit of a MERGE says what its session says, and so does every commit after it") {
    DeltaSQLConf.DELTA_USER_METADATA.key shouldBe UserMetadata

    val path = made("says", (Orders, 1, "a"))
    val session = sessionOf(OrdersSilver -> 1L)
    session.conf.getOption(UserMetadata) shouldBe None
    session.conf.set(UserMetadata, "of the batch 1")

    upsert(session, path, Seq((Orders, 1, "a1")))
    lastCommit(path).version shouldBe 1L
    lastCommit(path).userMetadata shouldBe Some("of the batch 1")
    lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)

    // A commit of the transaction alone says it too.
    session.conf.set(TxnVersion, "2")
    session.conf.set(UserMetadata, "of the batch 2")
    upsert(session, path, Nil)
    lastCommit(path).version shouldBe 2L
    lastCommit(path).userMetadata shouldBe Some("of the batch 2")
    (lastCommit(path).added, lastCommit(path).removed) shouldBe ((Nil, Nil))

    // It stays in the session, and a commit of anything else there says it: of an append by a
    // writer that says nothing of its own, and of a statement that changes the table.
    session.conf.getOption(UserMetadata) shouldBe Some("of the batch 2")
    append(session, path, Seq((Orders, 2, "b")), Some(ReturnsSilver -> 1L))
    lastCommit(path).version shouldBe 3L
    lastCommit(path).userMetadata shouldBe Some("of the batch 2")
    session.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('lakehouse.x' = 'y')").collect()
    lastCommit(path).version shouldBe 4L
    lastCommit(path).userMetadata shouldBe Some("of the batch 2")

    // A writer that says its own has its own in its commit.
    import session.implicits._
    Seq((Orders, 3, "c"))
      .toDF(Columns: _*)
      .write
      .format("delta")
      .mode("append")
      .option("txnAppId", ReturnsSilver)
      .option("txnVersion", 2L)
      .option("userMetadata", "of the writer")
      .save(path)
    lastCommit(path).version shouldBe 5L
    lastCommit(path).userMetadata shouldBe Some("of the writer")

    // Taken off the session, the commits after it say nothing.
    session.conf.unset(UserMetadata)
    session.conf.set(TxnVersion, "3")
    upsert(session, path, Seq((Orders, 1, "a3")))
    lastCommit(path).version shouldBe 6L
    lastCommit(path).userMetadata shouldBe None

    // Nor does a MERGE of a session that was told nothing.
    upsert(sessionOf(OrdersSilver -> 4L), path, Seq((Orders, 1, "a4")))
    lastCommit(path).version shouldBe 7L
    lastCommit(path).userMetadata shouldBe None
  }

  test(
    "the commit that has the transaction of a MERGE is the one that says what its session says"
  ) {
    // What a batch of Silver says the state of its sequence by (ADR-0037 §1): the commit that
    // has the transaction of the batch says it, whatever the MERGE does, and it is one commit.
    // A text as the engine writes one, with what a line of JSON escapes in it.
    def said(batch: Long): String =
      s"""{"batch":$batch,"state":{"format":1,"after":{"watermark":"a \\"b\\" \\\\ c"}}}"""
    val path = made("says-with-its-transaction", (Orders, 1, "a"), (Orders, 3, "c"))

    def merged(batch: Long)(merge: SparkSession => Unit): Commit = {
      val before = snapshot(path).version
      val session = sessionOf(OrdersSilver -> batch)
      session.conf.set(UserMetadata, said(batch))
      merge(session)
      val commit = lastCommit(path)
      withClue(s"the batch $batch: ") {
        // One commit, which has the transaction and says the text, as it was given.
        commit.version shouldBe before + 1
        commit.operation shouldBe Some("MERGE")
        commit.transactions shouldBe Seq(OrdersSilver -> batch)
        commit.userMetadata shouldBe Some(said(batch))
        // And as the LogStore reads it (`CommitSaid`): in the first line of the commit, which is
        // its commitInfo, once, with its quotes and its backslashes after a backslash each.
        val first = firstLineOf(path, commit.version)
        first should startWith("{\"commitInfo\":{")
        val escaped = said(batch).replace("\\", "\\\\").replace("\"", "\\\"")
        first should include("\"userMetadata\":\"" + escaped + "\"")
        "\"userMetadata\":".r.findAllIn(first) should have size 1
      }
      commit
    }

    // Rows changed and added.
    val changed = merged(1L)(upsert(_, path, Seq((Orders, 1, "a1"), (Orders, 2, "b"))))
    changed.added should not be empty
    // Given no row: a commit of the transaction alone.
    val none = merged(2L)(upsert(_, path, Nil))
    (none.added, none.removed) shouldBe ((Nil, Nil))
    // Given a row that its clause does not let through: no row is written, either.
    val kept = merged(3L)(guarded(_, path, Seq((Orders, 1, Kept))))
    kept.metric("numTargetRowsUpdated") shouldBe Some(0L)
    // Told to evolve its schema, with a column to add: the schema is in that commit too.
    val evolved = merged(4L) { session =>
      DeltaTable
        .forPath(session, path)
        .as("t")
        .merge(withExtra(session, (1, "a4", "x")).as("s"), OfOrders)
        .withSchemaEvolution()
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .execute(): Unit
    }
    evolved.metadata should have size 1
    columnsOf(path) shouldBe Columns :+ "extra"

    // No other commit of the table has a transaction, and the table has the last.
    commits(path).filter(_.transactions.nonEmpty).map(_.version) shouldBe Seq(1L, 2L, 3L, 4L)
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 4L)
  }

  test("a reference in what a session says for its commits is said by its value, and no other") {
    // What a MERGE says the state of its sequence by is a setting of its session (ADR-0037 §1),
    // and Spark reads a setting with what it has as a reference put in its place: a text that had
    // one would be said otherwise than it was given. Nothing that the engine says has one, since
    // a dollar is written in it as JSON lets any character be (`CommitMetadata`).
    val path = made("says-a-reference", (Orders, 1, "a"))
    var batch = 0L
    def merged(text: String): String = {
      batch += 1
      val session = sessionOf(OrdersSilver -> batch)
      session.conf.set(UserMetadata, text)
      // The session has it as it was given: it is the commit that reads it otherwise.
      session.conf.get(UserMetadata) shouldBe text
      upsert(session, path, Seq((Orders, 1, s"a$batch")))
      lastCommit(path).transactions shouldBe Seq(OrdersSilver -> batch)
      lastCommit(path).userMetadata.getOrElse(fail("the commit says nothing of itself"))
    }
    def text(watermark: String): String = s"""{"state":{"after":{"watermark":"$watermark"}}}"""
    // A reference, as a setting has one: a dollar and a name in braces.
    def reference(to: String): String = "$" + "{" + to + "}"
    val version = reference("system:java.version")

    // A setting of the session, a property of the JVM and a variable of the environment.
    merged(text(reference(TxnAppId))) shouldBe text(OrdersSilver)
    merged(text(version)) shouldBe text(System.getProperty("java.version"))
    sys.env.get("PATH").filter(_.nonEmpty).foreach { value =>
      merged(text(reference("env:PATH"))) shouldBe text(value)
    }
    // What names nothing that Spark knows is said as it was given, as a dollar alone is.
    val dollar = "$"
    val alone =
      Seq(reference("no.such.setting"), reference("nothing:at all")) ++
        Seq(" {a}", "a", "", "}").map(dollar + _) :+ s"{$dollar}"
    for (one <- alone) withClue(s"$one: ")(merged(text(one)) shouldBe text(one))
    // A dollar written by its number, as a text of JSON may write any character, is no
    // reference: the commit says it as it was given, and whoever reads the text reads a dollar.
    val byItsNumber = text("\\u0024{system:java.version}")
    byItsNumber should not include dollar
    merged(byItsNumber) shouldBe byItsNumber
    new ObjectMapper().readTree(byItsNumber).at("/state/after/watermark").asText shouldBe version

    // The option of a writer is no setting: its commit says a reference as it was given.
    val session = sessionOf(OrdersSilver -> (batch + 1))
    import session.implicits._
    Seq((Orders, 9, "z"))
      .toDF(Columns: _*)
      .write
      .format("delta")
      .mode("append")
      .option("userMetadata", text(version))
      .save(path)
    lastCommit(path).userMetadata shouldBe Some(text(version))
  }

  // ---------------------------------------------------------------------------------------------
  // Two writers of one table at once
  // ---------------------------------------------------------------------------------------------

  /** A table of a row of each source. */
  private def ofBoth(name: String): String = made(name, (Orders, 1, "a"), (Returns, 1, "r"))

  /** Writes by another that change the rows of returns of such a table, and none of orders. */
  private def toAnother: Seq[(String, String => Unit)] = Seq(
    "an append" -> { path =>
      append(spark, path, Seq((Returns, 2, "theirs")), None)
    },
    "a MERGE that changes a row" -> { path =>
      upsert(spark.newSession(), path, Seq((Returns, 1, "theirs")), OfReturns)
    },
    "a MERGE that adds a row" -> { path =>
      upsert(spark.newSession(), path, Seq((Returns, 2, "theirs")), OfReturns)
    }
  )

  /** And writes by another that change its rows of orders. */
  private def toTheSame: Seq[(String, String => Unit)] = Seq(
    "an append" -> { path =>
      append(spark, path, Seq((Orders, 2, "theirs")), None)
    },
    "a MERGE that changes the row" -> { path =>
      upsert(spark.newSession(), path, Seq((Orders, 1, "theirs")), OfOrders)
    },
    "a MERGE that adds a row" -> { path =>
      upsert(spark.newSession(), path, Seq((Orders, 2, "theirs")), OfOrders)
    }
  )

  test("a MERGE that names its partition in its condition is failed by no write to another") {
    toAnother.foreach { case (kind, theirs) =>
      withClue(s"under $kind: ") {
        val path = ofBoth("named")
        val session = sessionOf(OrdersSilver -> 1L)
        val outcome =
          under(path)(upsert(session, path, Seq((Orders, 1, "ours")), OfOrders))(theirs(path))

        // Theirs is the commit that ours was held at, and ours the next one, with what it had
        // written and its transaction.
        outcome.isSuccess shouldBe true
        snapshot(path).version shouldBe 2L
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path).filter(_._1 == Orders) shouldBe Seq((Orders, 1, "ours"))
        rowsOf(path).count(_._3 == "theirs") shouldBe 1
      }
    }
  }

  test("a MERGE that names no partition in its condition is failed by any write to its table") {
    toAnother.foreach { case (kind, theirs) =>
      withClue(s"under $kind: ") {
        val path = ofBoth("unnamed")
        val session = sessionOf(OrdersSilver -> 1L)
        // Every row given is of orders, and the condition says that a row of the table is of
        // the source of the one given: Delta takes no partition from that, and reads them all.
        val outcome =
          under(path)(upsert(session, path, Seq((Orders, 1, "ours")), Key))(theirs(path))

        failureOf(outcome) shouldBe a[ConcurrentAppendException]
        snapshot(path).version shouldBe 1L
        snapshot(path).transactions.get(OrdersSilver) shouldBe None
        rowsOf(path).filter(_._1 == Orders) shouldBe Seq((Orders, 1, "a"))

        // Merged again in its session, it is written: nothing of the one that failed is left.
        upsert(session, path, Seq((Orders, 1, "ours")), Key)
        lastCommit(path).version shouldBe 2L
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path).filter(_._1 == Orders) shouldBe Seq((Orders, 1, "ours"))
        rowsOf(path).count(_._3 == "theirs") shouldBe 1
      }
    }
  }

  test("a write to the partition of a MERGE fails it, whatever its condition names") {
    toTheSame.foreach { case (kind, theirs) =>
      withClue(s"under $kind: ") {
        val path = ofBoth("same-partition")
        val session = sessionOf(OrdersSilver -> 1L)
        val outcome =
          under(path)(upsert(session, path, Seq((Orders, 1, "ours")), OfOrders))(theirs(path))

        failureOf(outcome) shouldBe a[ConcurrentAppendException]
        snapshot(path).version shouldBe 1L
        snapshot(path).transactions.get(OrdersSilver) shouldBe None

        // Merged again, over what the other wrote.
        upsert(session, path, Seq((Orders, 1, "ours")), OfOrders)
        lastCommit(path).version shouldBe 2L
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path) should contain((Orders, 1, "ours"))
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The rows of a table that are not among the rows given
  // ---------------------------------------------------------------------------------------------

  /** A table of two rows of each source, and all the rows that there are of orders after it. */
  private def ofTwoEach(name: String): String =
    made(name, (Orders, 1, "a"), (Orders, 2, "b"), (Returns, 1, "r"), (Returns, 2, "s"))
  private val allOfOrders = Seq((Orders, 1, "a1"), (Orders, 3, "c"))
  private val ordersMarked = Seq((Orders, 1, "a1"), (Orders, 2, Gone), (Orders, 3, "c"))

  test("a MERGE marks the rows that are not among the rows given, of the partition that it says") {
    val bounded = ofTwoEach("bounded")
    whole(sessionOf(OrdersSilver -> 1L), bounded, allOfOrders, Some(s"t.$Source = '$Orders'"))
    rowsOf(bounded) shouldBe ordersMarked ++ Seq((Returns, 1, "r"), (Returns, 2, "s"))
    lastCommit(bounded).version shouldBe 1L
    lastCommit(bounded).transactions shouldBe Seq(OrdersSilver -> 1L)

    // The partition that the condition of the MERGE names does not bound it: a row of another
    // is not among the rows given either.
    val unbounded = ofTwoEach("unbounded")
    whole(sessionOf(OrdersSilver -> 1L), unbounded, allOfOrders, None)
    rowsOf(unbounded) shouldBe ordersMarked ++ Seq((Returns, 1, Gone), (Returns, 2, Gone))
  }

  test("a MERGE that marks such rows writes the files of every partition again, as they were") {
    val path = ofTwoEach("written-again")
    val before = filesOf(path, Returns)
    before should not be empty

    whole(sessionOf(OrdersSilver -> 1L), path, allOfOrders, Some(s"t.$Source = '$Orders'"))

    // Every file with a row that is not among the rows given is taken away and written again,
    // whatever the MERGE says of which of them it marks: those of the other source too, whose
    // rows are as they were.
    val commit = lastCommit(path)
    commit.removed.filter(_.startsWith(s"$Source=$Returns/")).sorted shouldBe before
    filesOf(path, Returns) should not be empty
    filesOf(path, Returns).intersect(before) shouldBe empty
    rowsOf(path).filter(_._1 == Returns) shouldBe Seq((Returns, 1, "r"), (Returns, 2, "s"))
  }

  test("a MERGE that marks such rows is failed by any write to its table, and fails any MERGE") {
    // It reads every partition, whatever its conditions name.
    toAnother.foreach { case (kind, theirs) =>
      withClue(s"under $kind: ") {
        val path = ofBoth("marking")
        val session = sessionOf(OrdersSilver -> 1L)
        def ours(): Unit =
          whole(session, path, Seq((Orders, 2, "ours")), Some(s"t.$Source = '$Orders'"))
        val outcome = under(path)(ours())(theirs(path))

        failureOf(outcome) shouldBe a[ConcurrentAppendException]
        snapshot(path).version shouldBe 1L
        snapshot(path).transactions.get(OrdersSilver) shouldBe None

        ours()
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path).filter(_._1 == Orders) shouldBe Seq((Orders, 1, Gone), (Orders, 2, "ours"))
        rowsOf(path).count(_._3 == "theirs") shouldBe 1
      }
    }

    // And it writes to every partition: the MERGE of another source, which names its own, is
    // failed by one that marks the rows of orders.
    val path = ofBoth("marked-under")
    val outcome = under(path) {
      upsert(sessionOf(ReturnsSilver -> 1L), path, Seq((Returns, 1, "ours")), OfReturns)
    } {
      whole(spark.newSession(), path, Seq((Orders, 2, "theirs")), Some(s"t.$Source = '$Orders'"))
    }
    failureOf(outcome) shouldBe a[ConcurrentAppendException]
    snapshot(path).transactions.get(ReturnsSilver) shouldBe None
  }

  test("a MERGE given the rows of its partition that are missing, read by it, reads no other") {
    // The same rows marked, with no clause for them: the rows of orders of the table that are
    // not among the rows given are read from the table by what the MERGE is given, marked.
    val path = ofTwoEach("given-missing")
    wholeByItsRows(sessionOf(OrdersSilver -> 1L), path, allOfOrders).execute(): Unit
    rowsOf(path) shouldBe ordersMarked ++ Seq((Returns, 1, "r"), (Returns, 2, "s"))
    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    (commit.added ++ commit.removed).filterNot(_.startsWith(s"$Source=$Orders/")) shouldBe empty
    // The commit counts the rows that it was given once, those that it read from the table among
    // them: the two given and the one that is missing, which it changed with the one that matched.
    commit.metric("numSourceRows") shouldBe Some(3L)
    commit.metric("numTargetRowsUpdated") shouldBe Some(2L)
    commit.metric("numTargetRowsInserted") shouldBe Some(1L)

    // The table is read when the MERGE is run, as the MERGE reads it, and not when it is said
    // what to read: a row committed between the two is one of the table.
    val late = ofTwoEach("given-missing-late")
    val merge = wholeByItsRows(sessionOf(OrdersSilver -> 1L), late, allOfOrders)
    append(spark, late, Seq((Orders, 9, "late")), None)
    merge.execute(): Unit
    rowsOf(late).filter(_._1 == Orders) shouldBe ordersMarked :+ ((Orders, 9, Gone))

    // No write to another partition fails it.
    toAnother.foreach { case (kind, theirs) =>
      withClue(s"under $kind: ") {
        val path = ofBoth("given-missing-under")
        val session = sessionOf(OrdersSilver -> 1L)
        val outcome = under(path) {
          wholeByItsRows(session, path, Seq((Orders, 2, "ours"))).execute(): Unit
        }(theirs(path))

        outcome.isSuccess shouldBe true
        snapshot(path).version shouldBe 2L
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path).filter(_._1 == Orders) shouldBe Seq((Orders, 1, Gone), (Orders, 2, "ours"))
        rowsOf(path).count(_._3 == "theirs") shouldBe 1
      }
    }
    // And one to its own does, as it fails any MERGE: the row that the other added is not
    // left out of the rows that are missing.
    toTheSame.foreach { case (kind, theirs) =>
      withClue(s"under $kind, to its partition: ") {
        val path = ofBoth("given-missing-same")
        val outcome = under(path) {
          wholeByItsRows(sessionOf(OrdersSilver -> 1L), path, Seq((Orders, 3, "ours")))
            .execute(): Unit
        }(theirs(path))
        failureOf(outcome) shouldBe a[ConcurrentAppendException]
      }
    }
  }

  test("what a MERGE is given that is read from its table is read as the MERGE reads the table") {
    // Rows of orders made of those of returns, which the condition of the MERGE leaves out: a
    // write to returns fails it, as one to a partition that the MERGE itself read does.
    val path = ofBoth("given-read")
    val session = sessionOf(OrdersSilver -> 1L)
    val outcome = under(path) {
      val ofReturns = session.read
        .format("delta")
        .load(path)
        .where(col(Source) === Returns)
        .select(lit(Orders).as(Source), col("id"), col("v"))
      DeltaTable
        .forPath(session, path)
        .as("t")
        .merge(ofReturns.as("s"), OfOrders)
        .whenMatched()
        .updateAll()
        .execute(): Unit
    } {
      append(spark, path, Seq((Returns, 2, "theirs")), None)
    }

    failureOf(outcome) shouldBe a[ConcurrentAppendException]
    snapshot(path).version shouldBe 1L
    snapshot(path).transactions.get(OrdersSilver) shouldBe None
  }

  // ---------------------------------------------------------------------------------------------
  // What a MERGE is given that Spark keeps
  // ---------------------------------------------------------------------------------------------

  test("a MERGE copies rows that Spark keeps before it reads them, unless its session says none") {
    // The setting that says it is internal to Delta, and copies, unless it is set, all that a
    // MERGE is given but what reads tables of Delta alone, by steps that are deterministic and
    // with no function of a user.
    DeltaSQLConf.MERGE_MATERIALIZE_SOURCE.key shouldBe Copies
    DeltaSQLConf.MERGE_MATERIALIZE_SOURCE.defaultValueString shouldBe "auto"

    // Rows kept on the local disks, as a batch of Silver keeps its own (`KeptRows`): alone, or
    // with those of the partition that are missing, read from the table by what the MERGE is
    // given, as a range of a full load has them.
    def mergedOfKept(copies: Option[String], missing: Boolean): (Seq[Image], JobsRun.Heard) = {
      val path = ofTwoEach("given-kept")
      val session = spark.newSession()
      copies.foreach(session.conf.set(Copies, _))
      import session.implicits._
      val kept = allOfOrders
        .toDF(Columns: _*)
        .localCheckpoint(eager = true, StorageLevel.DISK_ONLY)
      val given =
        if (!missing) kept
        else
          kept.unionByName(
            session.read
              .format("delta")
              .load(path)
              .where(col(Source) === Orders)
              .join(kept, Seq(Source, "id"), "left_anti")
              .select(col(Source), col("id"), lit(Gone).as("v"))
          )
      val merge = DeltaTable
        .forPath(session, path)
        .as("t")
        .merge(given.as("s"), OfOrders)
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
      val heard = JobsRun.during(session)(merge.execute(): Unit)
      (rowsOf(path), heard)
    }
    val returns = Seq((Returns, 1, "r"), (Returns, 2, "s"))

    // Alone, the copy is a job of its own, and the rows that the MERGE writes are the same.
    val (copied, byDelta) = mergedOfKept(None, missing = false)
    val (asKept, notCopied) = mergedOfKept(Some("none"), missing = false)
    byDelta.named should contain(DeltaCopy)
    notCopied.named should not contain DeltaCopy
    notCopied.jobs shouldBe byDelta.jobs - 1
    copied shouldBe Seq((Orders, 1, "a1"), (Orders, 2, "b"), (Orders, 3, "c")) ++ returns
    asKept shouldBe copied

    // With the rows read of the table, what the MERGE is given is made once for the copy, and at
    // each of its two reads with none: a copy costs less than it saves.
    val (copiedWhole, byDeltaWhole) = mergedOfKept(None, missing = true)
    val (asKeptWhole, notCopiedWhole) = mergedOfKept(Some("none"), missing = true)
    byDeltaWhole.named should contain(DeltaCopy)
    notCopiedWhole.named should not contain DeltaCopy
    notCopiedWhole.jobs should be > byDeltaWhole.jobs
    copiedWhole shouldBe ordersMarked ++ returns
    asKeptWhole shouldBe copiedWhole
  }

  // ---------------------------------------------------------------------------------------------
  // Rows with a column that the table does not have
  // ---------------------------------------------------------------------------------------------

  /** Rows of orders with a column more than the table has: `extra`, after the others. */
  private def withExtra(session: SparkSession, rows: (Int, String, String)*): DataFrame = {
    import session.implicits._
    rows.map { case (id, v, extra) => (Orders, id, v, extra) }.toDF(Columns :+ "extra": _*)
  }

  /** The rows of a table with their `extra`, by source and `id`. */
  private def extrasOf(path: String): Seq[(String, Int, String, Option[String])] =
    spark.read
      .format("delta")
      .load(path)
      .select(Source, "id", "v", "extra")
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getInt(1), row.getString(2), Option(row.getString(3))))
      .sorted

  test("a MERGE of all the columns of its rows leaves out those that its table does not have") {
    val path = made("left-out", (Orders, 1, "a"))
    val session = spark.newSession()

    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(withExtra(session, (1, "a1", "x"), (2, "b", "y")).as("s"), OfOrders)
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit

    // The rows are written, without it, and nothing says that it was left out.
    columnsOf(path) shouldBe Columns
    rowsOf(path) shouldBe Seq((Orders, 1, "a1"), (Orders, 2, "b"))
    lastCommit(path).metadata shouldBe empty

    // Named by a clause, a column that the table does not have is refused, and nothing written.
    val refusal = intercept[Exception] {
      DeltaTable
        .forPath(session, path)
        .as("t")
        .merge(withExtra(session, (1, "a2", "x")).as("s"), OfOrders)
        .whenMatched()
        .updateExpr(Map("v" -> "s.v", "extra" -> "s.extra"))
        .execute(): Unit
    }
    conditionOf(refusal) shouldBe Some("DELTA_MERGE_UNRESOLVED_EXPRESSION")
    snapshot(path).version shouldBe 1L
  }

  test("told to evolve its schema, a MERGE adds the columns of its rows in the commit of them") {
    val path = made("evolved", (Orders, 1, "a"), (Orders, 3, "c"))
    val session = sessionOf(OrdersSilver -> 1L)

    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(withExtra(session, (1, "a1", "x"), (2, "b", "y")).as("s"), OfOrders)
      .withSchemaEvolution()
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit

    // One commit: of the schema, of the rows, and of the transaction.
    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.metadata should have size 1
    commit.added should not be empty
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    // The column goes after the others, with nothing in it for the rows that were not given.
    columnsOf(path) shouldBe Columns :+ "extra"
    extrasOf(path) shouldBe Seq(
      (Orders, 1, "a1", Some("x")),
      (Orders, 2, "b", Some("y")),
      (Orders, 3, "c", None)
    )

    // With no column to add, it commits no schema.
    val next = sessionOf(OrdersSilver -> 2L)
    DeltaTable
      .forPath(next, path)
      .as("t")
      .merge(withExtra(next, (1, "a2", "x2")).as("s"), OfOrders)
      .withSchemaEvolution()
      .whenMatched()
      .updateAll()
      .execute(): Unit
    lastCommit(path).version shouldBe 2L
    lastCommit(path).metadata shouldBe empty
  }

  test("told to evolve its schema, a MERGE adds a column that its clauses name one by one") {
    val path = made("evolved-by-name", (Orders, 1, "a"))
    val session = spark.newSession()

    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(withExtra(session, (1, "a1", "x"), (2, "b", "y")).as("s"), OfOrders)
      .withSchemaEvolution()
      .whenMatched()
      .updateExpr(Map("v" -> "s.v", "extra" -> "s.extra"))
      .whenNotMatched()
      .insertExpr(Map(Source -> s"s.$Source", "id" -> "s.id", "v" -> "s.v", "extra" -> "s.extra"))
      .execute(): Unit

    columnsOf(path) shouldBe Columns :+ "extra"
    extrasOf(path) shouldBe Seq((Orders, 1, "a1", Some("x")), (Orders, 2, "b", Some("y")))
    lastCommit(path).metadata should have size 1
  }

  test("a field that the rows of a MERGE add within a struct is taken as a column is") {
    def struct(session: SparkSession, id: Int, fields: String): DataFrame =
      session.sql(s"SELECT '$Orders' AS $Source, $id AS id, named_struct($fields) AS s")
    def table(name: String): String = {
      count += 1
      val path = tablePath(s"$name-$count")
      struct(spark, 1, "'a', 'one'").write.format("delta").partitionBy(Source).save(path)
      path
    }
    def merge(path: String, evolving: Boolean): Unit = {
      val session = spark.newSession()
      val rows = struct(session, 1, "'a', 'uno', 'b', 'x'")
        .unionByName(struct(session, 2, "'a', 'two', 'b', 'y'"))
      val merge = DeltaTable.forPath(session, path).as("t").merge(rows.as("s"), OfOrders)
      (if (evolving) merge.withSchemaEvolution() else merge)
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .execute(): Unit
    }
    def structOf(path: String): String =
      spark.read.format("delta").load(path).schema("s").dataType.sql

    // Not told to evolve, the MERGE is refused: a field is not left out as a column is.
    val refused = table("field-refused")
    val refusal = intercept[Exception](merge(refused, evolving = false))
    conditionOf(refusal) shouldBe Some("DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION")
    snapshot(refused).version shouldBe 0L

    val evolved = table("field-evolved")
    merge(evolved, evolving = true)
    structOf(evolved) shouldBe "STRUCT<a: STRING, b: STRING>"
    lastCommit(evolved).metadata should have size 1
    spark.read
      .format("delta")
      .load(evolved)
      .select("id", "s.a", "s.b")
      .collect()
      .toSeq
      .map(row => (row.getInt(0), row.getString(1), row.getString(2)))
      .sortBy(_._1) shouldBe Seq((1, "uno", "x"), (2, "two", "y"))
  }

  test("a field that the rows of a MERGE add within an array or a map is taken as in a struct") {
    def nested(session: SparkSession, source: String, id: Int, fields: String): DataFrame =
      session.sql(
        s"SELECT '$source' AS $Source, $id AS id, array(named_struct($fields)) AS l, " +
          s"map('k', named_struct($fields)) AS m"
      )
    def table(name: String): String = {
      count += 1
      val path = tablePath(s"$name-$count")
      nested(spark, Orders, 1, "'a', 'one'")
        .unionByName(nested(spark, Orders, 3, "'a', 'three'"))
        .unionByName(nested(spark, Returns, 1, "'a', 'uno'"))
        .write
        .format("delta")
        .partitionBy(Source)
        .save(path)
      path
    }
    // Every column given by its name, to a row that is changed and to one that is added, as the
    // engine gives them.
    def merge(path: String, evolving: Boolean): Unit = {
      val session = spark.newSession()
      val rows = nested(session, Orders, 1, "'a', 'ein', 'b', 'x'")
        .unionByName(nested(session, Orders, 2, "'a', 'two', 'b', 'y'"))
      val values = rows.columns.toSeq.map(name => name -> col(s"s.$name")).toMap
      val merge = DeltaTable.forPath(session, path).as("t").merge(rows.as("s"), OfOrders)
      (if (evolving) merge.withSchemaEvolution() else merge)
        .whenMatched()
        .update(values)
        .whenNotMatched()
        .insert(values)
        .execute(): Unit
    }

    // Not told to evolve, the MERGE is refused, as for a field more within a struct.
    val refused = table("nested-refused")
    val refusal = intercept[Exception](merge(refused, evolving = false))
    conditionOf(refusal) shouldBe Some("DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION")
    snapshot(refused).version shouldBe 0L

    // Told to, it adds the field within the elements of the array and the values of the map, in
    // the one commit of its rows, with nothing in it in the rows that it was not given.
    val evolved = table("nested-evolved")
    merge(evolved, evolving = true)
    lastCommit(evolved).metadata should have size 1
    snapshot(evolved).schema("l").dataType.sql shouldBe "ARRAY<STRUCT<a: STRING, b: STRING>>"
    snapshot(evolved).schema("m").dataType.sql shouldBe "MAP<STRING, STRUCT<a: STRING, b: STRING>>"
    spark.read
      .format("delta")
      .load(evolved)
      .selectExpr(Source, "id", "l[0].a", "l[0].b", "m['k'].a", "m['k'].b")
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getInt(1), (2 to 5).map(i => Option(row.getString(i)))))
      .sortBy(row => (row._1, row._2)) shouldBe Seq(
      (Orders, 1, Seq(Some("ein"), Some("x"), Some("ein"), Some("x"))),
      (Orders, 2, Seq(Some("two"), Some("y"), Some("two"), Some("y"))),
      (Orders, 3, Seq(Some("three"), None, Some("three"), None)),
      (Returns, 1, Seq(Some("uno"), None, Some("uno"), None))
    )
  }

  test("rows that lack a column of the table are refused by a MERGE of all their columns") {
    val path = made("lacking", (Orders, 1, "a"))
    spark.sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (extra STRING)").collect()
    spark.sql(s"UPDATE delta.`$path` SET extra = 'kept'").collect()
    val before = snapshot(path).version

    val refusal = intercept[Exception] {
      upsert(spark.newSession(), path, Seq((Orders, 1, "a1"), (Orders, 2, "b")), OfOrders)
    }
    conditionOf(refusal) shouldBe Some("DELTA_MERGE_UNRESOLVED_EXPRESSION")
    snapshot(path).version shouldBe before

    // Told to evolve, it takes them: the column is left as it was in a row that the table had,
    // and has nothing in one that it did not.
    val session = spark.newSession()
    import session.implicits._
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(Seq((Orders, 1, "a1"), (Orders, 2, "b")).toDF(Columns: _*).as("s"), OfOrders)
      .withSchemaEvolution()
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit
    extrasOf(path) shouldBe Seq((Orders, 1, "a1", Some("kept")), (Orders, 2, "b", None))
    lastCommit(path).metadata shouldBe empty
  }

  test("a column added by ALTER TABLE before a MERGE is a commit of its own, of no transaction") {
    val path = made("altered", (Orders, 1, "a"))
    val session = sessionOf(OrdersSilver -> 1L)

    session.sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (extra STRING)").collect()
    val altered = lastCommit(path)
    altered.version shouldBe 1L
    altered.metadata should have size 1
    altered.transactions shouldBe empty
    (altered.added, altered.removed) shouldBe ((Nil, Nil))

    // And the MERGE of the session, which is not told to evolve, is the next one.
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(withExtra(session, (1, "a1", "x")).as("s"), OfOrders)
      .whenMatched()
      .updateAll()
      .execute(): Unit
    val merged = lastCommit(path)
    merged.version shouldBe 2L
    merged.metadata shouldBe empty
    merged.transactions shouldBe Seq(OrdersSilver -> 1L)
    extrasOf(path) shouldBe Seq((Orders, 1, "a1", Some("x")))
  }

  test("a column added to a table fails the MERGE that it is committed under, of any partition") {
    def evolving(session: SparkSession, path: String): Unit =
      DeltaTable
        .forPath(session, path)
        .as("t")
        .merge(withExtra(session, (1, "theirs", "x")).as("s"), OfOrders)
        .withSchemaEvolution()
        .whenMatched()
        .updateAll()
        .execute(): Unit
    val added = Seq[(String, String => Unit)](
      "a MERGE that evolves the schema" -> (path => evolving(spark.newSession(), path)),
      "ALTER TABLE" -> { path =>
        spark.sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (extra STRING)").collect(): Unit
      }
    )
    added.foreach { case (kind, theirs) =>
      withClue(s"under $kind: ") {
        val path = ofBoth("column-under")
        val session = sessionOf(ReturnsSilver -> 1L)
        def ours(): Unit = upsert(session, path, Seq((Returns, 1, "ours")), OfReturns)
        val outcome = under(path)(ours())(theirs(path))

        failureOf(outcome) shouldBe a[MetadataChangedException]
        snapshot(path).version shouldBe 1L
        snapshot(path).transactions.get(ReturnsSilver) shouldBe None

        // Merged again, its rows lack a column of the table.
        conditionOf(intercept[Exception](ours())) shouldBe Some("DELTA_MERGE_UNRESOLVED_EXPRESSION")
      }
    }

    // The MERGE that adds the column is failed by no write to another partition.
    toAnother.foreach { case (kind, theirs) =>
      withClue(s"that evolves, under $kind: ") {
        val path = ofBoth("column-over")
        val outcome = under(path)(evolving(sessionOf(OrdersSilver -> 1L), path))(theirs(path))

        outcome.isSuccess shouldBe true
        snapshot(path).version shouldBe 2L
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        lastCommit(path).metadata should have size 1
        columnsOf(path) shouldBe Columns :+ "extra"
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A change whose values are those of its row (discovery §17, P12.0)
  // ---------------------------------------------------------------------------------------------

  test("a change that the clause does not let through as its row is given, and not written") {
    val path = madeInOneFile("the-same", (Orders, 1, "a"), (Orders, 2, "b"), (Orders, 3, "c"))
    val before = filesOf(path, Orders)

    // One change that is its row, one that is not, and one that the table does not have.
    guarded(
      sessionOf(OrdersSilver -> 1L),
      path,
      Seq((Orders, 1, "a"), (Orders, 2, "b2"), (Orders, 4, "d")),
      Unequal
    )
    val commit = lastCommit(path)
    commit.metric("numSourceRows") shouldBe Some(3L)
    commit.metric("numTargetRowsInserted") shouldBe Some(1L)
    commit.metric("numTargetRowsUpdated") shouldBe Some(1L)
    commit.metric("numTargetRowsCopied") shouldBe Some(2L)
    commit.removed shouldBe before

    // Every change its row: given, none written, and the file of them written again all the same.
    val same = filesOf(path, Orders)
    guarded(sessionOf(OrdersSilver -> 2L), path, Seq((Orders, 1, "a"), (Orders, 2, "b2")), Unequal)
    val none = lastCommit(path)
    none.transactions shouldBe Seq(OrdersSilver -> 2L)
    none.metric("numSourceRows") shouldBe Some(2L)
    none.metric("numTargetRowsInserted") shouldBe Some(0L)
    none.metric("numTargetRowsUpdated") shouldBe Some(0L)
    none.metric("numTargetRowsCopied") shouldBe Some(4L)
    none.removed shouldBe same
    rowsOf(path) shouldBe Seq(
      (Orders, 1, "a"),
      (Orders, 2, "b2"),
      (Orders, 3, "c"),
      (Orders, 4, "d")
    )
  }

  test("`<=>` in the clause of a MERGE takes NaN as NaN, and -0.0 as 0.0, of a number") {
    val pairs = Seq(
      "1.0" -> "1.0",
      floating("NaN") -> floating("NaN"),
      "0.0" -> floating("-0.0"),
      "NULL" -> "NULL",
      "NULL" -> "1.0",
      "1.0" -> "1.0000000000000002"
    )
    // 0.0 and -0.0 are another value, which a change from one to the other leaves as it was.
    unequalOf("doubles", "DOUBLE", pairs) shouldBe Seq(4, 5)
    unequalOf("floats", "FLOAT", Seq("0.0" -> "'-0.0'", "'NaN'" -> "'NaN'")) shouldBe Nil
    unequalOf("decimals", "DECIMAL(10, 2)", Seq("1.00" -> "1.00", "1.00" -> "1.01")) shouldBe
      Seq(1)
    unequalOf("bytes", "BINARY", Seq("X'01'" -> "X'01'", "X'01'" -> "X'0100'")) shouldBe Seq(1)
  }

  test("`<=>` in the clause of a MERGE looks within a struct and an array, as within a number") {
    def struct(a: String, b: String): String = s"named_struct('a', $a, 'b', $b)"
    val structs = Seq(
      struct("1", "1.0") -> struct("1", "1.0"),
      struct("1", "0.0") -> struct("1", floating("-0.0")),
      "NULL" -> struct("NULL", "NULL"),
      struct("NULL", floating("NaN")) -> struct("NULL", floating("NaN")),
      struct("1", "1.0") -> struct("2", "1.0")
    )
    unequalOf("structs", "STRUCT<a: INT, b: DOUBLE>", structs) shouldBe Seq(2, 4)

    val arrays = Seq(
      "array(1.0)" -> "array(1.0)",
      "array(0.0)" -> s"array(${floating("-0.0")})",
      "array(1.0)" -> "array(1.0, NULL)",
      "array(NULL)" -> "array(NULL)",
      "array()" -> "NULL",
      "array(1.0, 2.0)" -> "array(2.0, 1.0)"
    )
    unequalOf("arrays", "ARRAY<DOUBLE>", arrays) shouldBe Seq(2, 4, 5)
  }

  test("`<=>` in the clause of a MERGE is refused of a map") {
    val refusal = intercept[Exception] {
      unequalOf("maps", "MAP<STRING, INT>", Seq("map('k', 1)" -> "map('k', 1)"))
    }
    conditionOf(refusal) shouldBe Some("DATATYPE_MISMATCH.INVALID_ORDERING_TYPE")
  }

  test("the text of a double or a float tells -0.0 from 0.0, and any two values apart") {
    def text(column: String): String = s"CAST($column AS STRING)"
    val doubles = Seq(
      "0.0" -> floating("-0.0"),
      floating("NaN") -> floating("NaN"),
      "1.0" -> "1.0000000000000002",
      "0.0" -> floating("4.9E-324"),
      floating("1.7976931348623157E308") -> floating("1.7976931348623155E308"),
      "0.3" -> "CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE)",
      "100.0" -> "1E2",
      "NULL" -> "NULL",
      "NULL" -> "0.0"
    )
    unequalOf("double-texts", "DOUBLE", doubles, text) shouldBe Seq(0, 2, 3, 4, 5, 8)

    val floats = Seq(
      "0.0" -> "'-0.0'",
      "'1.0'" -> "'1.0000001'",
      "'NaN'" -> "'NaN'",
      "'3.4028235E38'" -> "'3.4028233E38'"
    )
    unequalOf("float-texts", "FLOAT", floats, text) shouldBe Seq(0, 1, 3)
  }

  test("a clause can compare a struct, an array and a map by forms of them, with their texts") {
    // The fields of a struct that is not there are there, with nothing in them: a form of a
    // struct is none where the struct is none.
    spark
      .sql("SELECT named_struct('a', s.a) IS NULL FROM (SELECT CAST(NULL AS STRUCT<a: INT>) AS s)")
      .head()
      .getBoolean(0) shouldBe false

    def struct(column: String): String =
      s"if($column IS NULL, NULL, named_struct('a', $column.a, 'b', CAST($column.b AS STRING)))"
    def named(a: String, b: String): String = s"named_struct('a', $a, 'b', $b)"
    val structs = Seq(
      named("1", "0.0") -> named("1", floating("-0.0")),
      named("1", "1.0") -> named("1", "1.0"),
      "NULL" -> named("NULL", "NULL")
    )
    unequalOf("struct-forms", "STRUCT<a: INT, b: DOUBLE>", structs, struct) shouldBe Seq(0, 2)

    def array(column: String): String = s"transform($column, x -> CAST(x AS STRING))"
    val arrays = Seq(
      "array(0.0)" -> s"array(${floating("-0.0")})",
      "array(1.0, NULL)" -> "array(1.0, NULL)",
      "array()" -> "NULL"
    )
    unequalOf("array-forms", "ARRAY<DOUBLE>", arrays, array) shouldBe Seq(0, 2)

    // A map, by its entries in their order.
    def map(column: String): String =
      s"transform(map_entries($column), e -> named_struct('k', e.key, 'v', CAST(e.value AS STRING)))"
    val maps = Seq(
      "map('a', 1.0, 'b', 2.0)" -> "map('a', 1.0, 'b', 2.0)",
      "map('a', 1.0, 'b', 2.0)" -> "map('b', 2.0, 'a', 1.0)",
      "map('a', 0.0)" -> s"map('a', ${floating("-0.0")})",
      "map()" -> "NULL",
      "map('a', NULL)" -> "map('a', NULL)"
    )
    unequalOf("map-forms", "MAP<STRING, DOUBLE>", maps, map) shouldBe Seq(1, 2, 3)
  }

  test("a clause can say nothing of a column that its MERGE adds, but of the change") {
    val path = made("added-unequal", (Orders, 1, "a"), (Orders, 2, "b"))
    val session = spark.newSession()
    def evolving(rows: DataFrame, clause: String): Unit =
      DeltaTable
        .forPath(session, path)
        .as("t")
        .merge(rows.as("s"), OfOrders)
        .withSchemaEvolution()
        .whenMatched(clause)
        .updateExpr(Map("v" -> "s.v", "extra" -> "s.extra"))
        .execute(): Unit

    // Named of the table, the column is refused, and nothing written.
    val refusal = intercept[Exception] {
      evolving(withExtra(session, (1, "a", null)), "NOT (t.v <=> s.v AND t.extra <=> s.extra)")
    }
    conditionOf(refusal) shouldBe Some("DELTA_MERGE_UNRESOLVED_EXPRESSION")
    snapshot(path).version shouldBe 0L

    // Of the change alone: what has nothing in it is the row, as the row will have nothing.
    evolving(
      withExtra(session, (1, "a", null), (2, "b", "x")),
      s"NOT (t.v <=> s.v) OR s.extra IS NOT NULL"
    )
    val commit = lastCommit(path)
    commit.metadata should have size 1
    commit.metric("numTargetRowsUpdated") shouldBe Some(1L)
    extrasOf(path) shouldBe Seq((Orders, 1, "a", None), (Orders, 2, "b", Some("x")))

    // A MERGE that writes no row adds the column all the same, in its commit.
    val other = made("added-unwritten", (Orders, 1, "a"))
    DeltaTable
      .forPath(session, other)
      .as("t")
      .merge(withExtra(session, (1, "a", null)).as("s"), OfOrders)
      .withSchemaEvolution()
      .whenMatched("NOT (t.v <=> s.v) OR s.extra IS NOT NULL")
      .updateExpr(Map("v" -> "s.v", "extra" -> "s.extra"))
      .execute(): Unit
    lastCommit(other).metadata should have size 1
    lastCommit(other).metric("numTargetRowsUpdated") shouldBe Some(0L)
    columnsOf(other) shouldBe Columns :+ "extra"
  }

  test("the change data of a MERGE has the rows that it added and changed, and not its copies") {
    val path = madeInOneFile("change-data", (Orders, 1, "a"), (Orders, 2, "b"), (Orders, 3, "c"))
    turnedOn(path, "delta.enableChangeDataFeed")

    guarded(spark, path, Seq((Orders, 1, "a"), (Orders, 2, "b2"), (Orders, 4, "d")), Unequal)
    val mixed = snapshot(path).version
    lastCommit(path).metric("numTargetRowsCopied") shouldBe Some(2L)
    changesAt(path, mixed) shouldBe Seq(
      ("insert", 4, "d"),
      ("update_postimage", 2, "b2"),
      ("update_preimage", 2, "b")
    )

    // A MERGE that changes no row, and writes a file again: no change.
    guarded(spark, path, Seq((Orders, 1, "a"), (Orders, 2, "b2")), Unequal)
    val none = snapshot(path).version
    lastCommit(path).removed should not be empty
    changesAt(path, none) shouldBe Nil
  }

  test("with deletion vectors, a MERGE writes again no row that it does not change") {
    val path = madeInOneFile("vectors", (Orders, 1, "a"), (Orders, 2, "b"), (Orders, 3, "c"))
    turnedOn(path, "delta.enableDeletionVectors")
    val before = filesOf(path, Orders)

    val rows = Seq((Orders, 1, "a"), (Orders, 2, "b2"))
    guarded(sessionOf(OrdersSilver -> 1L), path, rows, Unequal)
    val mixed = lastCommit(path)
    mixed.metric("numTargetRowsUpdated") shouldBe Some(1L)
    mixed.metric("numTargetRowsCopied") shouldBe Some(0L)
    mixed.metric("numOutputRows") shouldBe Some(1L)
    // The file stays, with the changed row deleted from it by a vector, and the change is in a
    // file of its own.
    mixed.removed shouldBe before
    mixed.added should have size 2
    mixed.added should contain allElementsOf before

    // A MERGE that changes no row writes no file, and commits its transaction alone.
    guarded(sessionOf(OrdersSilver -> 2L), path, rows, Unequal)
    val none = lastCommit(path)
    none.version shouldBe mixed.version + 1
    none.transactions shouldBe Seq(OrdersSilver -> 2L)
    none.metric("numSourceRows") shouldBe Some(2L)
    none.metric("numTargetRowsUpdated") shouldBe Some(0L)
    none.metric("numTargetRowsCopied") shouldBe Some(0L)
    (none.added, none.removed) shouldBe ((Nil, Nil))
    rowsOf(path) shouldBe Seq((Orders, 1, "a"), (Orders, 2, "b2"), (Orders, 3, "c"))

    // Named by no transaction, it commits nothing at all.
    guarded(spark.newSession(), path, rows, Unequal)
    snapshot(path).version shouldBe none.version
  }

  /** A value of a floating point type, from its text: `-0.0` as a literal is a decimal. */
  private def floating(text: String): String = s"CAST('$text' AS DOUBLE)"

  /**
   * The keys of the rows that a `MERGE` changes whose clause lets through a change that is not,
   * by `<=>`, the row of its key, of a table of one column `c` of a type: each key with the
   * value of its row and that of its change, as text of SQL. A row that the clause lets through
   * is told by `w`, which the clause sets, and not by its value.
   *
   * @param form what is compared of the column, of the row and of the change: the column itself,
   *   unless it says otherwise
   */
  private def unequalOf(
      name: String,
      kind: String,
      pairs: Seq[(String, String)],
      form: String => String = identity
  ): Seq[Int] = {
    def rows(values: Seq[String], w: String): DataFrame =
      spark.sql(
        values.zipWithIndex
          .map { case (value, id) =>
            s"SELECT '$Orders' AS $Source, $id AS id, CAST($value AS $kind) AS c, '$w' AS w"
          }
          .mkString(" UNION ALL ")
      )
    count += 1
    val path = tablePath(s"$name-$count")
    rows(pairs.map(_._1), "row").write.format("delta").partitionBy(Source).save(path)
    DeltaTable
      .forPath(spark, path)
      .as("t")
      .merge(rows(pairs.map(_._2), "change").as("s"), OfOrders)
      .whenMatched(s"NOT (${form("t.c")} <=> ${form("s.c")})")
      .updateExpr(Map("c" -> "s.c", "w" -> "s.w"))
      .execute(): Unit
    spark.read
      .format("delta")
      .load(path)
      .where(col("w") === "change")
      .select("id")
      .collect()
      .toSeq
      .map(_.getInt(0))
      .sorted
  }

  /** A property of a table set to true, in a commit of its own. */
  private def turnedOn(path: String, property: String): Unit =
    spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$property' = 'true')").collect(): Unit

  /** The change data of a version of a table, as the kind of each change and its row. */
  private def changesAt(path: String, version: Long): Seq[(String, Int, String)] =
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version)
      .option("endingVersion", version)
      .load(path)
      .select("_change_type", "id", "v")
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getInt(1), row.getString(2)))
      .sorted

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private var count = 0

  /** A table of its own with the rows given, partitioned by the source of each. */
  private def made(name: String, rows: Image*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    val session = spark
    import session.implicits._
    rows.toDF(Columns: _*).write.format("delta").partitionBy(Source).save(path)
    path
  }

  /** A table of rows of one source that are all in one file. */
  private def madeInOneFile(name: String, rows: Image*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    val session = spark
    import session.implicits._
    rows.toDF(Columns: _*).coalesce(1).write.format("delta").partitionBy(Source).save(path)
    filesOf(path, rows.head._1) should have size 1
    path
  }

  /**
   * A `MERGE` of rows of orders into a table, in a session, with a clause for the rows that the
   * table has and one for those that it does not: a row that the table has is the one given
   * from then on, unless the one given has the value `Kept`, or the clause says otherwise.
   */
  private def guarded(
      session: SparkSession,
      path: String,
      rows: Seq[Image],
      clause: String = s"s.v <> '$Kept'"
  ): Unit = {
    import session.implicits._
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(rows.toDF(Columns: _*).as("s"), OfOrders)
      .whenMatched(clause)
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit
  }

  /** A session of its own that names a transaction, as the run that writes a batch has. */
  private def sessionOf(transaction: (String, Long)): SparkSession = {
    val session = spark.newSession()
    session.conf.set(TxnAppId, transaction._1)
    session.conf.set(TxnVersion, transaction._2)
    session
  }

  /**
   * A `MERGE` of rows into a table, in a session: a row that the table has, by its source and
   * its `id`, is the one given from then on, and one that it does not have is added.
   *
   * @param on what the condition says of a row of the table and one of the rows given
   */
  private def upsert(
      session: SparkSession,
      path: String,
      rows: Seq[Image],
      on: String = Key
  ): Unit = {
    import session.implicits._
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(rows.toDF(Columns: _*).as("s"), on)
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit
  }

  /**
   * A `MERGE` of all the rows that there are of orders, as an `upsert` of them: and a row of
   * the table that is not among them is marked, by its value.
   *
   * @param marked which rows of the table that are not among the rows given are marked, as a
   *   condition on one; every one, if it gives none
   */
  private def whole(
      session: SparkSession,
      path: String,
      rows: Seq[Image],
      marked: Option[String]
  ): Unit = {
    import session.implicits._
    val merge = DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(rows.toDF(Columns: _*).as("s"), OfOrders)
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
    marked
      .fold(merge.whenNotMatchedBySource())(merge.whenNotMatchedBySource(_))
      .updateExpr(Map("v" -> s"'$Gone'"))
      .execute(): Unit
  }

  /**
   * What `whole` does, bounded to the rows of orders, by a `MERGE` with no clause for the rows
   * that it is not given: they are read from the table, and given with the others, marked.
   *
   * @return the `MERGE`, to be run
   */
  private def wholeByItsRows(
      session: SparkSession,
      path: String,
      rows: Seq[Image]
  ): DeltaMergeBuilder = {
    import session.implicits._
    val all = rows.toDF(Columns: _*)
    val missing = session.read
      .format("delta")
      .load(path)
      .where(col(Source) === Orders)
      .join(all, Seq(Source, "id"), "left_anti")
      .select(col(Source), col("id"), lit(Gone).as("v"))
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(all.unionByName(missing).as("s"), OfOrders)
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
  }

  /** The files of the rows of a source that a table has now. */
  private def filesOf(path: String, source: String): Seq[String] =
    snapshot(path).allFiles
      .collect()
      .toSeq
      .map(_.path)
      .filter(_.startsWith(s"$Source=$source/"))
      .sorted

  /** An append of rows by a writer, in a session, under a transaction if it names one. */
  private def append(
      session: SparkSession,
      path: String,
      rows: Seq[Image],
      transaction: Option[(String, Long)]
  ): Unit = {
    import session.implicits._
    val writer = rows.toDF(Columns: _*).write.format("delta").mode("append")
    transaction
      .fold(writer) { case (app, version) =>
        writer.option("txnAppId", app).option("txnVersion", version)
      }
      .save(path)
  }

  /** `ours`, held at the commit of the next version of a table while `theirs` commits. */
  private def under(path: String)(ours: => Unit)(theirs: => Unit): Try[Unit] =
    HeldCommit.under(snapshot(path).version + 1)(ours)(theirs)

  /** What a write that was to fail raised. */
  private def failureOf(outcome: Try[Unit]): Throwable =
    outcome.fold(identity, _ => fail("the write was taken"))

  private def snapshot(path: String): Snapshot = DeltaLog.forTable(spark, path).update()

  private def rowsOf(path: String): Seq[Image] = imagesOf(spark.read.format("delta").load(path))

  private def columnsOf(path: String): Seq[String] =
    spark.read.format("delta").load(path).columns.toSeq

  private def rowsAt(path: String, version: Long): Seq[Image] =
    imagesOf(spark.read.format("delta").option("versionAsOf", version).load(path))

  private def commits(path: String): Seq[Commit] =
    DeltaLog.forTable(spark, path).getChanges(0L).toSeq.map { case (v, actions) =>
      Commit(v, actions)
    }

  private def lastCommit(path: String): Commit = commits(path).last

  /** The first line of the file of a commit, as Delta wrote it. */
  private def firstLineOf(path: String, version: Long): String =
    Files
      .readAllLines(
        Paths.get(URI.create(path)).resolve("_delta_log").resolve(f"$version%020d.json")
      )
      .get(0)
}

object DeltaMergeContractSpec {

  private val TxnAppId = "spark.databricks.delta.write.txnAppId"
  private val TxnVersion = "spark.databricks.delta.write.txnVersion"
  private val AutoReset = "spark.databricks.delta.write.txnVersion.autoReset.enabled"

  /** The setting of a session that says what its commits say of themselves (`userMetadata`). */
  private val UserMetadata = "spark.databricks.delta.commitInfo.userMetadata"

  /** And the one that says whether a MERGE copies what it is given before it reads it. */
  private val Copies = "spark.databricks.delta.merge.materializeSource"

  /** The name of that copy, as Delta gives it to what Spark keeps of it. */
  private val DeltaCopy = "mergeMaterializedSource"

  /** Two sources that write one table, and the sequences of their batches of Silver. */
  private val Orders = "shop.orders"
  private val Returns = "shop.returns"
  private val OrdersSilver = "shop.orders/silver"
  private val ReturnsSilver = "shop.returns/silver"

  /** A row of a table of these tests: its source, its key within it, and a value. */
  private type Image = (String, Int, String)

  private val Source = "_source_id"
  private val Columns = Seq(Source, "id", "v")

  /** A row of the table is the one given of its source and its `id`. */
  private val Key = s"t.$Source = s.$Source AND t.id = s.id"

  /** And the same, of a table of which only the rows of one source are looked at. */
  private val OfOrders = s"$Key AND t.$Source = '$Orders'"
  private val OfReturns = s"$Key AND t.$Source = '$Returns'"

  /** The value of a row that a MERGE marked as not among the rows that it was given. */
  private val Gone = "gone"

  /** The value of a row given to a MERGE that its clause does not let through (`guarded`). */
  private val Kept = "kept"

  /** A clause that lets through a change that is not, by `<=>`, the row of its key (P12.0). */
  private val Unequal = "NOT (t.v <=> s.v)"

  private def imagesOf(rows: DataFrame): Seq[Image] =
    rows
      .select(Source, "id", "v")
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getInt(1), row.getString(2)))
      .sorted

  private def conditionOf(error: Throwable): Option[String] = error match {
    case spark: SparkThrowable => Option(spark.getCondition)
    case _ => None
  }

  final private case class Commit(version: Long, actions: Seq[Action]) {
    def transactions: Seq[(String, Long)] =
      actions.collect { case SetTransaction(app, version, _) => app -> version }
    def added: Seq[String] = actions.collect { case a: AddFile => a.path }
    def removed: Seq[String] = actions.collect { case r: RemoveFile => r.path }
    def operation: Option[String] = actions.collectFirst { case c: CommitInfo => c.operation }
    def metadata: Seq[Metadata] = actions.collect { case m: Metadata => m }

    /** What the commit says of itself, as the session or the writer of it told it to. */
    def userMetadata: Option[String] =
      actions.collectFirst { case c: CommitInfo => c.userMetadata }.flatten

    /** A count of what the operation of the commit did, by its name; none, if it has none. */
    def metric(name: String): Option[Long] =
      actions
        .collectFirst { case c: CommitInfo => c.operationMetrics }
        .flatten
        .flatMap(_.get(name))
        .flatMap(_.toLongOption)
  }
}
