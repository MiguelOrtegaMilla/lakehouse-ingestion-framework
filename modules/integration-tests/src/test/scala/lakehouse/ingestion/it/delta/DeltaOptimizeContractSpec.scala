package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.file.{Files, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Try

import io.delta.exceptions.{ConcurrentAppendException, ConcurrentDeleteReadException}
import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.RecordingLogStore.{commitVersion, FileKind, ThreadRef, Write}
import lakehouse.ingestion.it.logstore.{HeldCommit, RecordingLogStore}
import lakehouse.ingestion.it.support.{HeardJobs, JobsRun, LocalSparkSuite}
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.actions.{
  Action,
  AddFile,
  CommitInfo,
  Metadata,
  Protocol,
  RemoveFile,
  SetTransaction
}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.functions.{col, concat, lit}
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 does with an `OPTIMIZE` of a table that is written as the engine writes its
 * tables: what its commit says and counts, and where it is made, what is left of one whose jobs
 * are stopped, which writes of the engine it fails and which fail it, and the compaction that
 * Delta runs after a write where a table or a session turns it on, and which of the two is
 * obeyed; and whether deletion vectors, with row tracking or without, spare a `MERGE` that
 * changes a row the conflict with an `OPTIMIZE` of its rows. The facts that a compaction beside
 * ingestion is decided on (discovery §17, P11; §20), and built on (P11.8, ADR-0031). What a
 * store that refuses its commit makes of it is pinned with that store
 * (`PostgresLogStoreDeltaSpec`).
 *
 * These are characterisation tests, as those of `DeltaMergeContractSpec` are: they test Delta,
 * and no code of the engine is in them. Each table is one of rows of two sources, by
 * `_source_id`, which it is partitioned by, as a table that several sources write (ADR-0010
 * §3), and each write puts its rows in one file, so that a partition has as many files as it had
 * writes. The writes are those of the engine: an append of a batch of Bronze; and, of Silver,
 * a `MERGE` with the partition of its source in its condition, an overwrite of the rows of its
 * source (`replaceWhere`), and a `MERGE` given the rows that are gone, read of its table. An
 * upgrade that changes one of these facts fails here, with the name of the assumption that it
 * breaks (ADR-0014, upgrade procedure).
 *
 * A write that another commits under is held at the commit of its file by `HeldCommit`, and the
 * store under Delta is its own for `file://` with a journal (`RecordingLogStore`), which says what
 * Delta gave it to write, and on which thread.
 */
final class DeltaOptimizeContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach {

  import DeltaOptimizeContractSpec._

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
  // The commit of an OPTIMIZE
  // ---------------------------------------------------------------------------------------------

  test("an OPTIMIZE writes the files of each partition again as one, in a commit of no row") {
    val path = fragmented("compacted")
    val before = rowsOf(path)
    val files = snapshot(path).allFiles.collect().toSeq.map(_.path).sorted
    (filesOf(path, Orders).size, filesOf(path, Returns).size) shouldBe ((3, 2))
    RecordingLogStore.clearJournal()

    compact(spark, path, None)

    snapshot(path).version shouldBe 5L
    val commit = lastCommit(path)
    commit.operation shouldBe Some("OPTIMIZE")
    commit.removed.map(_.path).sorted shouldBe files
    commit.added should have size 2
    // No file that it adds or takes away changes a row: what a read of change data leaves out.
    (commit.removed.map(_.dataChange) ++ commit.added.map(_.dataChange)).distinct shouldBe
      Seq(false)
    commit.transactions shouldBe Nil
    (commit.changesMetadata, commit.changesProtocol) shouldBe ((false, false))
    commit.metric("numRemovedFiles") shouldBe Some(5L)
    commit.metric("numAddedFiles") shouldBe Some(2L)
    (filesOf(path, Orders).size, filesOf(path, Returns).size) shouldBe ((1, 1))
    rowsOf(path) shouldBe before

    // As the store is given it: one line for each action, named as a LogStore reads them
    // (ADR-0026 §2), and none of them one that may change the metadata or the protocol.
    actionsWritten(path, 5L).toSet shouldBe Set("commitInfo", "add", "remove")
  }

  test("an OPTIMIZE with nothing to put together commits nothing") {
    val path = made("one-each", Seq((Orders, 1, "a")), Seq((Returns, 1, "r")))
    compact(spark, path, None)
    snapshot(path).version shouldBe 1L

    // Nor does one of a table that another has compacted already.
    val compacted = fragmented("again")
    compact(spark, compacted, None)
    snapshot(compacted).version shouldBe 5L
    compact(spark, compacted, None)
    snapshot(compacted).version shouldBe 5L
  }

  test("the commit of an OPTIMIZE counts the files and the bytes that it took away and added") {
    val path = fragmented("counted")
    RecordingLogStore.clearJournal()

    compact(spark, path, Some(Orders))

    val commit = lastCommit(path)
    // Each file that it takes away says its size, as each that it adds does.
    commit.removed.map(_.size.isDefined) shouldBe Seq(true, true, true)
    val (removed, added) = (commit.removed.flatMap(_.size).sum, commit.added.map(_.size).sum)
    removed should be > 0L
    added should be > 0L
    val counts = Seq(
      "numRemovedFiles" -> 3L,
      "numRemovedBytes" -> removed,
      "numAddedFiles" -> 1L,
      "numAddedBytes" -> added
    )
    counts.map { case (name, _) => commit.metric(name) } shouldBe counts.map(c => Some(c._2))

    // As the store is given them: in the first line of the commit, each a name and its digits
    // in quotes, once, as the counts of a write are (`DeltaCommitMetricsContractSpec`).
    val first = commitsWritten(path).last.lines.head
    actionOf(first) shouldBe "commitInfo"
    counts.foreach { case (name, count) =>
      withClue(s"$name, in $first: ") {
        first.sliding(name.length + 2).count(_ == s""""$name"""") shouldBe 1
        first should include(s""""$name":"$count"""")
      }
    }
  }

  test("an OPTIMIZE writes again the files smaller than its session says, and leaves the others") {
    // What a compaction has to write again is what of a table is in files smaller than the
    // size at which Delta leaves a file alone, which is of the session: a gigabyte, unless it
    // says otherwise (ADR-0033, Consequences).
    spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_OPTIMIZE_MIN_FILE_SIZE) shouldBe
      1024L * 1024 * 1024
    def sized(name: String): String = made(
      name,
      (1 to 20000).map(id => (Orders, id, s"a value of the row $id")),
      Seq((Orders, 20001, "b")),
      Seq((Orders, 20002, "c"))
    )

    // Every file of a table that is smaller than that is written again, the large one too.
    val all = sized("under-a-gigabyte")
    compact(spark, all, None)
    lastCommit(all).removed should have size 3
    lastCommit(all).added should have size 1

    // A session that says a size between those of its files has the smaller ones put together,
    // and the file that is as large as it says, or larger, is neither read nor written.
    val path = sized("sized")
    val before = rowsOf(path)
    val files = snapshot(path).allFiles.collect().toSeq.map(file => file.path -> file.size)
    val (large, small) = files.sortBy(-_._2).splitAt(1)
    large.head._2 should be > small.map(_._2).max * 4
    val session = spark.newSession()
    session.conf.set(DeltaSQLConf.DELTA_OPTIMIZE_MIN_FILE_SIZE.key, large.head._2.toString)

    compact(session, path, None)

    val commit = lastCommit(path)
    commit.operation shouldBe Some("OPTIMIZE")
    commit.removed.map(_.path).sorted shouldBe small.map(_._1).sorted
    commit.added should have size 1
    snapshot(path).allFiles.collect().toSeq.map(_.path) should contain(large.head._1)
    rowsOf(path) shouldBe before
    // And a session that says a size that none of them reaches finds nothing to put together.
    val none = spark.newSession()
    none.conf.set(DeltaSQLConf.DELTA_OPTIMIZE_MIN_FILE_SIZE.key, "1")
    val version = snapshot(path).version
    compact(none, path, None)
    snapshot(path).version shouldBe version
  }

  test("an OPTIMIZE says what its session says of its commits, and takes no transaction of it") {
    val path = fragmented("session")
    val session = spark.newSession()
    session.conf.set(UserMetadata, "of the compaction")
    session.conf.set(TxnAppId, OrdersSilver)
    session.conf.set(TxnVersion, "1")

    compact(session, path, None)

    val commit = lastCommit(path)
    commit.operation shouldBe Some("OPTIMIZE")
    commit.userMetadata shouldBe Some("of the compaction")
    commit.transactions shouldBe Nil
    snapshot(path).transactions.get(OrdersSilver) shouldBe None
  }

  test(
    "an OPTIMIZE commits on the thread that runs it, and its jobs have the tags of that thread"
  ) {
    val path = fragmented("thread")
    val heard = new HeardJobs(spark)
    heard.settle()
    val before = heard.started.map(_.id).toSet
    RecordingLogStore.clearJournal()

    val tag = "lakehouse-optimize-of-a-run"
    spark.sparkContext.addJobTag(tag)
    try compact(spark, path, None)
    finally spark.sparkContext.removeJobTag(tag)
    heard.settle()

    val during = heard.started.filterNot(job => before(job.id))
    during should not be empty
    // Each partition is a job, run on threads of Delta's own: they have the tag all the same.
    during.filterNot(_.tags(tag)) shouldBe Nil
    commitsWritten(path).map(_.thread) shouldBe Seq(ThreadRef.current())
  }

  test("an OPTIMIZE whose jobs are stopped by a tag of its thread fails, and commits nothing") {
    // A partition that takes a compaction seconds to write again, stopped as the engine stops
    // the jobs of a run (`RunJobs`): by a tag of the thread, with no task interrupted.
    val path = heavy("stopped")
    val before = snapshot(path).version
    val files = filesOf(path, Orders)
    val rows = spark.read.format("delta").load(path).count()
    val context = spark.sparkContext
    val tag = "lakehouse-optimize-that-is-stopped"
    val reason = "its run lost its lease"

    // Once the task that writes the partition again has made its file: the job of the
    // compaction is running then, and has seconds of rows left to write.
    val stopper = new Thread(() =>
      try {
        val deadline = System.nanoTime() + StopWithinNanos
        while (unnamedFilesOf(path, files).isEmpty && System.nanoTime() < deadline) Thread.sleep(5)
        context.cancelJobsWithTag(tag, reason)
      } catch { case _: InterruptedException => () }
    )
    stopper.setDaemon(true)
    context.addJobTag(tag)
    context.setInterruptOnCancel(false)
    stopper.start()
    val outcome =
      try Try(compact(spark.newSession(), path, Some(Orders)))
      finally {
        context.removeJobTag(tag)
        context.setLocalProperty(InterruptOnCancel, null)
        stopper.interrupt()
      }

    // It fails on the thread that ran it, with the job that was stopped as its cause, which
    // says why it was.
    val causes = Iterator.iterate(failureOf(outcome))(_.getCause).takeWhile(_ != null).toSeq
    causes.flatMap(conditionOf) shouldBe Seq("SPARK_JOB_CANCELLED")
    causes.last.getMessage should include(reason)
    // Nothing is committed, and the table is as it was.
    snapshot(path).version shouldBe before
    filesOf(path, Orders) shouldBe files
    spark.read.format("delta").load(path).count() shouldBe rows
    // The file that its task was writing stays, named by no commit: Delta deletes nothing of a
    // task that is stopped, and what is left is a `VACUUM`'s to delete.
    unnamedFilesOf(path, files) should have size 1
  }

  test("an OPTIMIZE told one partition writes its files again, and those of no other") {
    val path = fragmented("one-partition")
    val returns = filesOf(path, Returns)

    compact(spark, path, Some(Orders))

    filesOf(path, Orders) should have size 1
    filesOf(path, Returns) shouldBe returns
    lastCommit(path).removed.map(_.path).filterNot(_.startsWith(s"$Source=$Orders/")) shouldBe Nil

    // A condition on a column that the table is not partitioned by is refused, and commits nothing.
    val refused = intercept[Throwable] {
      DeltaTable.forPath(spark, path).optimize().where("id = 1").executeCompaction()
    }
    conditionOf(refused) shouldBe Some("DELTA_NON_PARTITION_COLUMN_REFERENCE")
    snapshot(path).version shouldBe 5L
  }

  test("a table made by the write of a DataFrame has no deletion vectors") {
    val path = made("vectors", Seq((Orders, 1, "a"), (Orders, 2, "b")))
    val table = snapshot(path)
    table.protocol.readerAndWriterFeatureNames should not contain "deletionVectors"
    table.metadata.configuration.get("delta.enableDeletionVectors") shouldBe None

    // So a DELETE writes the file of the row again, without it, and marks nothing.
    DeltaTable.forPath(spark, path).delete(s"$Source = '$Orders' AND id = 1")
    val commit = lastCommit(path)
    commit.removed should have size 1
    commit.added.map(file => Option(file.deletionVector)) shouldBe Seq(None)
    rowsOf(path) shouldBe Seq((Orders, 2, "b"))
  }

  test("an OPTIMIZE of a table with a column widened and one added gives each row as it was") {
    // As a table of the engine comes to be (ADR-0025): a file of before a type was widened, one
    // of the wider type, and one of after a column was added.
    count += 1
    val path = tablePath(s"widened-$count")
    def write(rows: String, first: Boolean = false): Unit = {
      val write = spark.sql(rows).coalesce(1).write.format("delta")
      (if (first) write.partitionBy(Source) else write.mode("append").option("mergeSchema", "true"))
        .save(path)
    }
    write(s"SELECT '$Orders' AS $Source, 1 AS id, CAST(7 AS INT) AS n", first = true)
    spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$TypeWidening' = 'true')").collect()
    write(s"SELECT '$Orders' AS $Source, 2 AS id, $BeyondAnInt AS n")
    write(s"SELECT '$Orders' AS $Source, 3 AS id, CAST(9 AS BIGINT) AS n, 'late' AS note")
    def read(): Seq[(Int, Long, Option[String])] =
      spark.read
        .format("delta")
        .load(path)
        .select("id", "n", "note")
        .collect()
        .toSeq
        .map(row => (row.getInt(0), row.getLong(1), Option(row.getString(2))))
        .sorted
    val schema = snapshot(path).schema
    read() shouldBe Seq((1, 7L, None), (2, BeyondAnInt, None), (3, 9L, Some("late")))

    compact(spark, path, None)

    val commit = lastCommit(path)
    commit.operation shouldBe Some("OPTIMIZE")
    (commit.removed.size, commit.added.size) shouldBe ((3, 1))
    (commit.changesMetadata, commit.changesProtocol) shouldBe ((false, false))
    snapshot(path).schema shouldBe schema
    read() shouldBe Seq((1, 7L, None), (2, BeyondAnInt, None), (3, 9L, Some("late")))
    // The file that it writes is of the table as it is now: every row with the wider type, and
    // with the column that was added.
    val written = spark.read.parquet(s"$path/${commit.added.head.path}").schema
    written("n").dataType shouldBe LongType
    written.fieldNames should contain("note")
  }

  // ---------------------------------------------------------------------------------------------
  // An OPTIMIZE beside the writes of the engine
  // ---------------------------------------------------------------------------------------------

  /** The writes of the engine, each to the rows of orders of a table, in a session of its own. */
  private def writes: Seq[(String, String => Unit)] = Seq(
    Append -> { path => append(spark.newSession(), path, Seq((Orders, 9, Theirs))) },
    MergeThatChanges -> { path =>
      upsert(spark.newSession(), path, Seq((Orders, 1, Theirs)))
    },
    MergeThatAdds -> { path => upsert(spark.newSession(), path, Seq((Orders, 9, Theirs))) },
    Overwrite -> { path => overwrite(spark.newSession(), path, Seq((Orders, 1, Theirs))) },
    MergeOfWhatIsGone -> { path =>
      wholeByItsRows(spark.newSession(), path, Seq((Orders, 1, Theirs)))
    }
  )

  test("an OPTIMIZE of the partition of a write that commits under it fails it, but an append") {
    // For each write: how it ended, the version of the table once it was written again where it
    // failed, and how many of its rows the table has.
    val outcomes = writes.map { case (kind, write) =>
      val path = fragmented("write-under")
      val outcome = under(path)(write(path))(compact(spark, path, Some(Orders)))
      // The OPTIMIZE is the commit that the write was held at.
      val compacted = commits(path)(5).operation
      if (outcome.isFailure) write(path)
      kind -> ((nameOf(outcome), compacted, snapshot(path).version, theirsIn(path)))
    }.toMap

    val conflict = "ConcurrentAppendException"
    outcomes shouldBe Map(
      Append -> ((Taken, Some("OPTIMIZE"), 6L, 1)),
      MergeThatChanges -> ((conflict, Some("OPTIMIZE"), 6L, 1)),
      MergeThatAdds -> ((conflict, Some("OPTIMIZE"), 6L, 1)),
      Overwrite -> ((conflict, Some("OPTIMIZE"), 6L, 1)),
      MergeOfWhatIsGone -> ((conflict, Some("OPTIMIZE"), 6L, 1))
    )

    // An OPTIMIZE of the whole table is one of every partition.
    val path = fragmented("whole-under")
    failureOf(
      under(path)(upsert(spark.newSession(), path, Seq((Orders, 1, Theirs))))(
        compact(spark, path, None)
      )
    ) shouldBe a[ConcurrentAppendException]
  }

  test("a write that commits under an OPTIMIZE of its partition fails it, if it takes a file") {
    // For each write: how the OPTIMIZE ended, the commit after the version that it read, how
    // many compactions the table has, and how many rows of the write.
    val outcomes = writes.map { case (kind, write) =>
      val path = fragmented("optimize-under")
      val outcome = under(path)(compact(spark.newSession(), path, Some(Orders)))(write(path))
      val compactions = commits(path).count(_.operation.contains("OPTIMIZE"))
      kind -> ((nameOf(outcome), commits(path)(5).operation, compactions, theirsIn(path)))
    }.toMap

    val conflict = "ConcurrentDeleteReadException"
    outcomes shouldBe Map(
      Append -> ((Taken, Some("WRITE"), 1, 1)),
      MergeThatChanges -> ((conflict, Some("MERGE"), 0, 1)),
      MergeThatAdds -> ((Taken, Some("MERGE"), 1, 1)),
      Overwrite -> ((conflict, Some("WRITE"), 0, 1)),
      MergeOfWhatIsGone -> ((conflict, Some("MERGE"), 0, 1))
    )
  }

  test("an OPTIMIZE of another partition fails no write of the engine, and none fails it") {
    writes.foreach { case (kind, write) =>
      withClue(s"$kind, under an OPTIMIZE of another partition: ") {
        val path = fragmented("other-under")
        under(path)(write(path))(compact(spark, path, Some(Returns))).isSuccess shouldBe true
        snapshot(path).version shouldBe 6L
      }
      withClue(s"an OPTIMIZE of another partition, under $kind: ") {
        val path = fragmented("other-over")
        under(path)(compact(spark.newSession(), path, Some(Returns)))(
          write(path)
        ).isSuccess shouldBe
          true
        snapshot(path).version shouldBe 6L
        filesOf(path, Returns) should have size 1
      }
    }
  }

  test("a change of the metadata and an OPTIMIZE: which fails the other") {
    val changes: Seq[(String, String => Unit)] = Seq(
      "a column added" -> { path =>
        spark.sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (note STRING)").collect(): Unit
      },
      "change data turned on" -> { path =>
        spark
          .sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$ChangeData' = 'true')")
          .collect(): Unit
      }
    )
    // How the one committed second ended, and what the table has at the two versions after it.
    val outcomes = changes.flatMap { case (kind, change) =>
      val compacted = fragmented("metadata-under")
      val optimizeUnder = under(compacted)(compact(spark.newSession(), compacted, None))(
        change(compacted)
      )
      val changed = fragmented("metadata-over")
      val changeUnder = under(changed)(change(changed))(compact(spark, changed, None))
      def after(path: String): Seq[Option[String]] = commits(path).drop(5).map(_.operation)
      Seq(
        s"an OPTIMIZE, under $kind" -> ((nameOf(optimizeUnder), after(compacted))),
        s"$kind, under an OPTIMIZE" -> ((nameOf(changeUnder), after(changed)))
      )
    }.toMap

    val (alter, optimize) = (Some("ADD COLUMNS"), Some("OPTIMIZE"))
    val property = Some("SET TBLPROPERTIES")
    outcomes shouldBe Map(
      "an OPTIMIZE, under a column added" -> ((Taken, Seq(alter, optimize))),
      "a column added, under an OPTIMIZE" -> ((Taken, Seq(optimize, alter))),
      "an OPTIMIZE, under change data turned on" -> ((Taken, Seq(property, optimize))),
      "change data turned on, under an OPTIMIZE" -> ((Taken, Seq(optimize, property)))
    )
  }

  test("of two OPTIMIZE of one partition the one committed under the other fails, of two none") {
    val path = fragmented("two-of-one")
    failureOf(
      under(path)(compact(spark.newSession(), path, Some(Orders)))(
        compact(spark, path, Some(Orders))
      )
    ) shouldBe a[ConcurrentDeleteReadException]
    filesOf(path, Orders) should have size 1
    commits(path).count(_.operation.contains("OPTIMIZE")) shouldBe 1

    val apart = fragmented("two-of-two")
    under(apart)(compact(spark.newSession(), apart, Some(Orders)))(
      compact(spark, apart, Some(Returns))
    ).isSuccess shouldBe true
    (filesOf(apart, Orders).size, filesOf(apart, Returns).size) shouldBe ((1, 1))
  }

  // ---------------------------------------------------------------------------------------------
  // An OPTIMIZE beside a MERGE, with deletion vectors
  // ---------------------------------------------------------------------------------------------

  test("with deletion vectors, a MERGE marks a row that it changes, and an OPTIMIZE drops it") {
    val path = sharing("vectors-merge", Seq(DeletionVectors), partitioned = true)
    snapshot(path).protocol.readerAndWriterFeatureNames should contain("deletionVectors")
    val shared = filesOf(path, Orders).filter(rowsWrittenIn(path, _) == 2L)
    shared should have size 1

    upsert(spark, path, Seq((Orders, 1, Theirs)))

    // The file that has the row is taken away and added again, the same file with a vector that
    // marks the row; the row as it is now is in a file of its own. The partition has one file
    // more, where a MERGE without them writes the file again in place of the one it had.
    val merge = lastCommit(path)
    merge.removed.map(_.path) shouldBe shared
    merge.added.filter(_.deletionVector != null).map(_.path) shouldBe shared
    merge.added.count(_.deletionVector == null) shouldBe 1
    filesOf(path, Orders) should have size 3
    rowsOf(path) shouldBe Seq(
      (Orders, 1, Theirs),
      (Orders, 2, "b"),
      (Orders, 3, "c"),
      (Returns, 1, "r"),
      (Returns, 2, "s")
    )
    // What the engine reads of the commit of a MERGE is what it reads without them.
    (merge.metric("numSourceRows"), merge.metric("numTargetRowsUpdated")) shouldBe
      ((Some(1L), Some(1L)))
    merge.metric("numTargetRowsInserted") shouldBe Some(0L)

    compact(spark, path, Some(Orders))

    // The OPTIMIZE writes the rows that no vector marks, and leaves no vector in the partition.
    lastCommit(path).operation shouldBe Some("OPTIMIZE")
    lastCommit(path).metric("numDeletionVectorsRemoved") shouldBe Some(1L)
    val compacted =
      snapshot(path).allFiles.collect().toSeq.filter(_.path.startsWith(s"$Source=$Orders/"))
    compacted.map(file => Option(file.deletionVector)) shouldBe Seq(None)
    rowsOf(path)
      .filter(_._1 == Orders) shouldBe Seq((Orders, 1, Theirs), (Orders, 2, "b"), (Orders, 3, "c"))
  }

  test("deletion vectors, with row tracking or without, spare no MERGE that changes a row") {
    // A MERGE that changes one row of a file of two, beside an OPTIMIZE of its rows: how the
    // MERGE ends where it commits second, and how the OPTIMIZE ends where it does. Without
    // deletion vectors; with them, which a MERGE marks the row with; and with row tracking as
    // well, which with them is what row-level concurrency stands on where it is built.
    def crossed(properties: Seq[String], partitioned: Boolean, of: Option[String]) = {
      val write = writes.toMap.apply(MergeThatChanges)
      val merged = sharing("vectors-merge-under", properties, partitioned)
      val mergeUnder = under(merged)(write(merged))(compact(spark, merged, of))
      val compacted = sharing("vectors-optimize-under", properties, partitioned)
      val held = snapshot(compacted).version + 1
      val optimizeUnder =
        under(compacted)(compact(spark.newSession(), compacted, of))(write(compacted))
      // Whether the MERGE that the OPTIMIZE was held under marked its row with a vector.
      val marked = commits(compacted)(held.toInt).added.exists(_.deletionVector != null)
      (nameOf(mergeUnder), nameOf(optimizeUnder), marked)
    }
    val (none, vectors, tracked) =
      (Seq.empty[String], Seq(DeletionVectors), Seq(DeletionVectors, RowTracking))

    val outcomes = Map(
      "without them" -> crossed(none, partitioned = true, Some(Orders)),
      "with deletion vectors" -> crossed(vectors, partitioned = true, Some(Orders)),
      "with row tracking as well" -> crossed(tracked, partitioned = true, Some(Orders)),
      "in a table not partitioned" -> crossed(tracked, partitioned = false, None),
      "of another partition" -> crossed(tracked, partitioned = true, Some(Returns))
    )

    val (append, deleteRead) = ("ConcurrentAppendException", "ConcurrentDeleteReadException")
    outcomes shouldBe Map(
      "without them" -> ((append, deleteRead, false)),
      "with deletion vectors" -> ((append, deleteRead, true)),
      "with row tracking as well" -> ((append, deleteRead, true)),
      "in a table not partitioned" -> ((append, deleteRead, true)),
      "of another partition" -> ((Taken, Taken, true))
    )
    // Delta 4.4.1 tells a conflict by the files that each commit read and took away, never by
    // its rows. An OPTIMIZE that loses its commit tries it again only where every file that it
    // put together is still in the table, with the vector that it read: a vector added to one
    // fails it, as the file taken away does.
  }

  // ---------------------------------------------------------------------------------------------
  // The compaction that Delta runs after a write
  // ---------------------------------------------------------------------------------------------

  test("Delta compacts nothing after a write unless a session or the table turns it on") {
    val path = made("never", (1 to 6).map(id => Seq((Orders, id, "a"))): _*)
    spark.conf.getOption(AutoCompact) shouldBe None
    spark.conf.get(AutoCompactMinFiles) shouldBe "50"
    commits(path).flatMap(_.operation).distinct shouldBe Seq("WRITE")
    filesOf(path, Orders) should have size 6
  }

  test("a session that says whether Delta compacts after a write is obeyed, whatever the table") {
    // Off in the session, and on in the table: nothing is compacted, write after write.
    val on = made("session-off", Seq((Orders, 1, "a")))
    spark.sql(s"ALTER TABLE delta.`$on` SET TBLPROPERTIES ('$AutoCompactProperty' = 'true')")
    val off = spark.newSession()
    off.conf.set(AutoCompact, "false")
    def appended(session: SparkSession, path: String, id: Int): (Option[String], Int) = {
      append(session, path, Seq((Orders, id, "x")))
      (lastCommit(path).operation, filesOf(path, Orders).size)
    }
    appended(off, on, 2) shouldBe ((Some("WRITE"), 2))
    appended(off, on, 3) shouldBe ((Some("WRITE"), 3))
    // The table is one that a session that says nothing compacts, at its next write.
    appended(spark.newSession(), on, 4) shouldBe ((Some("OPTIMIZE"), 1))

    // And the other way: on in the session, and off in the table, it is compacted.
    val tableOff = made("session-on", Seq((Orders, 1, "a")))
    spark.sql(s"ALTER TABLE delta.`$tableOff` SET TBLPROPERTIES ('$AutoCompactProperty' = 'false')")
    val sessionOn = spark.newSession()
    sessionOn.conf.set(AutoCompact, "true")
    appended(sessionOn, tableOff, 2) shouldBe ((Some("OPTIMIZE"), 1))
  }

  test("turned on, Delta compacts a partition that it has not compacted in its JVM, at any count") {
    // What Delta knows of a partition to compact it after a write is kept in the JVM, and for it
    // alone (`AutoCompactPartitionStats`, one for the JVM): whether it has compacted the
    // partition, and how many small files it has. One that it has not compacted is compacted
    // after the first write that leaves more than one file in it, whatever the minimum says; and
    // then when it has as many small files as the minimum.
    val path = made("auto", Seq((Orders, 1, "a")), Seq((Returns, 1, "r")))
    spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$AutoCompactProperty' = 'true')")
    spark.conf.set(AutoCompactMinFiles, "3")
    RecordingLogStore.clearJournal()
    def appended(id: Int): (Option[String], Option[String], Int, Int) = {
      append(spark, path, Seq((Orders, id, "x")))
      val last = lastCommit(path)
      (
        last.operation,
        last.parameter("auto"),
        filesOf(path, Orders).size,
        filesOf(path, Returns).size
      )
    }
    val trace =
      try
        Seq(
          appended(2),
          appended(3),
          appended(4),
          { DeltaLog.clearCache(); appended(5) },
          appended(6)
        )
      finally spark.conf.unset(AutoCompactMinFiles)

    trace shouldBe Seq(
      // Two files of a partition that it has not compacted: compacted, the minimum aside.
      (Some("OPTIMIZE"), Some("true"), 1, 1),
      (Some("WRITE"), None, 2, 1),
      // Three, the minimum.
      (Some("OPTIMIZE"), Some("true"), 1, 1),
      // Not in the cache of the logs of tables: the JVM knows that it compacted it.
      (Some("WRITE"), None, 2, 1),
      (Some("OPTIMIZE"), Some("true"), 1, 1)
    )
    // Of the partition of the write alone, in the operation of the write, on its thread.
    lastCommit(path).parameter("predicate").getOrElse("") should include(Orders)
    commitsWritten(path).map(_.thread).distinct shouldBe Seq(ThreadRef.current())
  }

  test("turned on, a write that leaves too few small files runs no job more than without it") {
    def jobsOfAnAppend(on: Boolean): Int = {
      val path = made(if (on) "jobs-on" else "jobs-off", Seq((Orders, 1, "a")))
      if (on) {
        spark.sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$AutoCompactProperty' = 'true')")
        // The first write is compacted: the partition is one that Delta has compacted, after it.
        append(spark, path, Seq((Orders, 2, "b")))
        lastCommit(path).operation shouldBe Some("OPTIMIZE")
      } else append(spark, path, Seq((Orders, 2, "b")))
      val heard = JobsRun.during(spark)(append(spark, path, Seq((Orders, 3, "c"))))
      lastCommit(path).operation shouldBe Some("WRITE")
      heard.jobs
    }
    jobsOfAnAppend(on = true) shouldBe jobsOfAnAppend(on = false)
  }

  test("a compaction after a write that another writer fails leaves the write as it committed") {
    val path = fragmented("auto-failed")
    val session = spark.newSession()
    session.conf.set(AutoCompact, "true")
    session.conf.set(AutoCompactMinFiles, "4")
    // The append is the next version, and the compaction after it the one after.
    val outcome = HeldCommit.under(snapshot(path).version + 2) {
      append(session, path, Seq((Orders, 4, "d")))
    } {
      upsert(spark.newSession(), path, Seq((Orders, 1, Theirs)))
    }

    // Delta logs the failure of a hook that runs after a commit, and fails no write for it
    // (`DeltaAppendContractSpec`): the rows of the append are in the table.
    outcome.isSuccess shouldBe true
    commits(path).map(_.operation).drop(5) shouldBe Seq(Some("WRITE"), Some("MERGE"))
    rowsOf(path) should contain((Orders, 4, "d"))
    rowsOf(path) should contain((Orders, 1, Theirs))
    filesOf(path, Orders).size should be > 1
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private var count = 0

  /** A table of its own, partitioned by the source of each row, with a file for each write. */
  private def made(name: String, writes: Seq[Image]*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    val session = spark
    import session.implicits._
    writes.zipWithIndex.foreach { case (rows, at) =>
      val write = rows.toDF(Columns: _*).coalesce(1).write.format("delta").partitionBy(Source)
      (if (at == 0) write else write.mode("append")).save(path)
    }
    path
  }

  /** Three files of orders and two of returns, at version 4: what an OPTIMIZE puts together. */
  private def fragmented(name: String): String =
    made(
      name,
      Seq((Orders, 1, "a")),
      Seq((Orders, 2, "b")),
      Seq((Orders, 3, "c")),
      Seq((Returns, 1, "r")),
      Seq((Returns, 2, "s"))
    )

  /**
   * Two files of orders, the first of two rows, and two of returns, at version 3: a table in
   * which a `MERGE` may change a row of a file and leave the other, made in a session that gives
   * a new table each of `properties`, and partitioned by source where `partitioned`.
   */
  private def sharing(name: String, properties: Seq[String], partitioned: Boolean): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    val session = spark.newSession()
    properties.foreach(property =>
      session.conf.set(TableDefaults + property.stripPrefix("delta."), "true")
    )
    import session.implicits._
    Seq(
      Seq((Orders, 1, "a"), (Orders, 2, "b")),
      Seq((Orders, 3, "c")),
      Seq((Returns, 1, "r")),
      Seq((Returns, 2, "s"))
    ).zipWithIndex.foreach { case (rows, at) =>
      val write = rows.toDF(Columns: _*).coalesce(1).write.format("delta")
      val laid = if (partitioned) write.partitionBy(Source) else write
      (if (at == 0) laid else laid.mode("append")).save(path)
    }
    path
  }

  /** How many rows a file of a table was written with: no vector of the table is read. */
  private def rowsWrittenIn(path: String, file: String): Long =
    spark.read.parquet(s"$path/$file").count()

  /**
   * A table whose partition of orders takes a compaction seconds to write again: four files of
   * a quarter of a million rows each, at version 3.
   */
  private def heavy(name: String): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    (0L until HeavyFiles).foreach { file =>
      val rows = spark
        .range(file * HeavyRows, (file + 1) * HeavyRows)
        .select(
          lit(Orders).as(Source),
          col("id").cast("int").as("id"),
          concat(lit("a value of the row "), col("id")).as("v")
        )
      val write = rows.coalesce(1).write.format("delta").partitionBy(Source)
      (if (file == 0) write else write.mode("append")).save(path)
    }
    path
  }

  /**
   * The data files in the directory of the partition of orders of a table that are not among
   * `named`, as the files of a table are named in its log.
   */
  private def unnamedFilesOf(path: String, named: Seq[String]): Seq[String] = {
    val listed = Files.list(Paths.get(URI.create(path)).resolve(s"$Source=$Orders"))
    try
      listed
        .iterator()
        .asScala
        .map(_.getFileName.toString)
        .filter(name => name.endsWith(".parquet") && !name.startsWith("."))
        .map(name => s"$Source=$Orders/$name")
        .filterNot(named.contains)
        .toSeq
        .sorted
    finally listed.close()
  }

  /** An `OPTIMIZE` of a table, in a session: of the partition of a source, or of every one. */
  private def compact(session: SparkSession, path: String, of: Option[String]): Unit = {
    val optimize = DeltaTable.forPath(session, path).optimize()
    of.fold(optimize)(source => optimize.where(s"$Source = '$source'")).executeCompaction(): Unit
  }

  /** An append of rows, as Bronze appends a batch. */
  private def append(session: SparkSession, path: String, rows: Seq[Image]): Unit = {
    import session.implicits._
    rows.toDF(Columns: _*).coalesce(1).write.format("delta").mode("append").save(path)
  }

  /** A `MERGE` of rows of orders, as Silver merges a range: by key, within its partition. */
  private def upsert(session: SparkSession, path: String, rows: Seq[Image]): Unit = {
    import session.implicits._
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(rows.toDF(Columns: _*).as("s"), OfOrders)
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit
  }

  /** The rows of orders in place of those that the table has, as Silver rebuilds a source. */
  private def overwrite(session: SparkSession, path: String, rows: Seq[Image]): Unit = {
    import session.implicits._
    rows
      .toDF(Columns: _*)
      .write
      .format("delta")
      .mode("overwrite")
      .option("replaceWhere", s"$Source = '$Orders'")
      .save(path)
  }

  /**
   * A `MERGE` of all the rows that there are of orders, given with those of the table that are
   * not among them, marked, as Silver merges a range of a full load (`DeltaMergeContractSpec`).
   */
  private def wholeByItsRows(session: SparkSession, path: String, rows: Seq[Image]): Unit = {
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
      .execute(): Unit
  }

  /** `ours`, held at the commit of the next version of a table while `theirs` commits. */
  private def under(path: String)(ours: => Unit)(theirs: => Unit): Try[Unit] =
    HeldCommit.under(snapshot(path).version + 1)(ours)(theirs)

  /** How a write ended: the simple name of what it raised, or `Taken`. */
  private def nameOf(outcome: Try[Unit]): String =
    outcome.fold(_.getClass.getSimpleName, _ => Taken)

  /** How many rows that a write of the engine wrote beside an OPTIMIZE the table has. */
  private def theirsIn(path: String): Int = rowsOf(path).count(_._3 == Theirs)

  /** What a write that was to fail raised. */
  private def failureOf(outcome: Try[Unit]): Throwable =
    outcome.fold(identity, _ => fail("the write was taken"))

  /** The files of the rows of a source that a table has now. */
  private def filesOf(path: String, source: String): Seq[String] =
    snapshot(path).allFiles
      .collect()
      .toSeq
      .map(_.path)
      .filter(_.startsWith(s"$Source=$source/"))
      .sorted

  /** The commit files of a table that the store wrote since its journal was cleared. */
  private def commitsWritten(path: String): Seq[Write] = {
    val log = s"${new URI(path).getPath.stripSuffix("/")}/_delta_log/"
    RecordingLogStore.events.collect {
      case write: Write
          if write.kind == FileKind.Commit && write.outcome == RecordingLogStore.Written &&
            write.path.toUri.getPath.startsWith(log) =>
        write
    }
  }

  /** The actions of a commit of a table, by name, as the store was given its lines. */
  private def actionsWritten(path: String, version: Long): Seq[String] =
    commitsWritten(path)
      .filter(write => commitVersion(write.path) == version)
      .flatMap(_.lines)
      .map(actionOf)

  private def snapshot(path: String): Snapshot = DeltaLog.forTable(spark, path).update()

  private def rowsOf(path: String): Seq[Image] = imagesOf(spark.read.format("delta").load(path))

  private def commits(path: String): Seq[Commit] =
    DeltaLog.forTable(spark, path).getChanges(0L).toSeq.map { case (version, actions) =>
      Commit(version, actions)
    }

  private def lastCommit(path: String): Commit = commits(path).last
}

object DeltaOptimizeContractSpec {

  private val TxnAppId = "spark.databricks.delta.write.txnAppId"
  private val TxnVersion = "spark.databricks.delta.write.txnVersion"

  /** The setting of a session that says what its commits say of themselves (`userMetadata`). */
  private val UserMetadata = "spark.databricks.delta.commitInfo.userMetadata"

  /** What turns on the compaction after a write: a setting of a session, and a property. */
  private val AutoCompact = "spark.databricks.delta.autoCompact.enabled"
  private val AutoCompactProperty = "delta.autoOptimize.autoCompact"

  /** How many small files of a partition a write leaves before it is compacted after it. */
  private val AutoCompactMinFiles = "spark.databricks.delta.autoCompact.minNumFiles"

  /** The property of a table that lets a column take a wider type (ADR-0025). */
  private val TypeWidening = "delta.enableTypeWidening"

  /** A value that an `INT` does not hold, and a `BIGINT` does. */
  private val BeyondAnInt = 3000000000L

  /** The property of a thread that says whether the tasks of its jobs are interrupted. */
  private val InterruptOnCancel = "spark.job.interruptOnCancel"

  /** The files of a table that is slow to compact, and the rows of each. */
  private val HeavyFiles = 4L
  private val HeavyRows = 250000L

  /** For how long a test waits for a compaction to start writing, before it stops it anyway. */
  private val StopWithinNanos = 120L * 1000 * 1000 * 1000

  private val ChangeData = "delta.enableChangeDataFeed"

  /**
   * The properties that turn on deletion vectors and row tracking, and the prefix of the
   * settings of a session that give them to every table that it makes (`DeltaConfigs`).
   */
  private val DeletionVectors = "delta.enableDeletionVectors"
  private val RowTracking = "delta.enableRowTracking"
  private val TableDefaults = "spark.databricks.delta.properties.defaults."

  /** Two sources that write one table, and the sequence of the batches of one in Silver. */
  private val Orders = "shop.orders"
  private val Returns = "shop.returns"
  private val OrdersSilver = "shop.orders/silver"

  /** The kinds of write of the engine. */
  private val Append = "an append"
  private val MergeThatChanges = "a MERGE that changes a row"
  private val MergeThatAdds = "a MERGE that adds a row"
  private val Overwrite = "an overwrite of the rows of a source"
  private val MergeOfWhatIsGone = "a MERGE given the rows that are gone"

  /** The value of what a write of the engine writes, beside an OPTIMIZE. */
  private val Theirs = "theirs"

  /** The value of a row that a MERGE marked as not among the rows that it was given. */
  private val Gone = "gone"

  /** What a write that raised nothing came to. */
  private val Taken = "taken"

  /** A row of a table of these tests: its source, its key within it, and a value. */
  private type Image = (String, Int, String)

  private val Source = "_source_id"
  private val Columns = Seq(Source, "id", "v")

  /** A row of the table is the one given of its source and its `id`, of orders alone. */
  private val OfOrders = s"t.$Source = s.$Source AND t.id = s.id AND t.$Source = '$Orders'"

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

  /** The name of the action of a line of a commit, as Delta writes one: `{"<name>":{`. */
  private def actionOf(line: String): String = {
    val end = line.indexOf('"', 2)
    if (line.startsWith("{\"") && end > 2 && line.startsWith("\":{", end)) line.substring(2, end)
    else line
  }

  final private case class Commit(version: Long, actions: Seq[Action]) {
    private def info: Option[CommitInfo] = actions.collectFirst { case c: CommitInfo => c }
    def operation: Option[String] = info.map(_.operation)
    def transactions: Seq[(String, Long)] =
      actions.collect { case SetTransaction(app, version, _) => app -> version }
    def added: Seq[AddFile] = actions.collect { case a: AddFile => a }
    def removed: Seq[RemoveFile] = actions.collect { case r: RemoveFile => r }
    def changesMetadata: Boolean = actions.exists(_.isInstanceOf[Metadata])
    def changesProtocol: Boolean = actions.exists(_.isInstanceOf[Protocol])
    def userMetadata: Option[String] = info.flatMap(_.userMetadata)
    def parameter(name: String): Option[String] = info.flatMap(_.operationParameters.get(name))
    def metric(name: String): Option[Long] =
      info.flatMap(_.operationMetrics).flatMap(_.get(name)).flatMap(_.toLongOption)
  }
}
