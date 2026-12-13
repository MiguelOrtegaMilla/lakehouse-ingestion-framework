package lakehouse.ingestion.it.delta

import java.net.URI

import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.RecordingLogStore.{commitVersion, FileKind, Write}
import lakehouse.ingestion.it.logstore.{HeldCommit, RecordingLogStore}
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.sql.functions.{col, lit, udf}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.util.LongAccumulator
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 gives a LogStore to write for the commit of a write: where the counts of the
 * operation are, and in what form, as the store sees them, one line for each action, with no
 * parser of JSON (ADR-0026 §2). The facts that a guard of the count of a batch at its commit is
 * built on (discovery §17, P11; the decision of the user of 2026-12-08: a commit whose count is
 * not the one that its run expects is refused by the LogStore).
 *
 * These are characterisation tests: they test Delta, and no code of the engine is in them. The
 * writes are those of the engine: an append of a batch under its transaction, as Bronze and a
 * quarantine append, an overwrite of the rows of a source (`replaceWhere`), as Silver rebuilds a
 * source of a table of several, an overwrite of every row, as it rebuilds the table of one, and
 * a `MERGE` under the transaction of its session, as Silver writes a range; each of them with
 * rows and with none. An upgrade that changes one of these facts fails here, with the name of
 * the assumption that it breaks (ADR-0014, upgrade procedure).
 *
 * The store under Delta is its own for `file://` with a journal (`RecordingLogStore`), which
 * keeps the lines that Delta gave it for each commit.
 */
final class DeltaCommitMetricsContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach {

  import DeltaCommitMetricsContractSpec._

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
  // Where the counts are, and in what form
  // ---------------------------------------------------------------------------------------------

  test("the first line of a commit is its commitInfo, with each count of it as a string") {
    val path = tablePath("first-line")
    append(spark, path, Some(Bronze -> 1L), (Orders, 1, "a"), (Orders, 2, "b"))
    append(spark, path, Some(Bronze -> 2L))
    overwrite(spark, path, (Orders, 1, "a1"), (Orders, 3, "c"), (Orders, 4, "d"))
    merge(sessionOf(Silver -> 1L), path, (Orders, 1, "a2"), (Orders, 5, "e"))

    val firsts = commitsWritten(path).map(write => commitVersion(write.path) -> write.lines.head)
    firsts.map(_._1) shouldBe Seq(0L, 1L, 2L, 3L)
    firsts.foreach { case (version, line) =>
      withClue(s"version $version: ") {
        line should startWith("{\"commitInfo\":{")
        line should include("\"operationMetrics\":{")
      }
    }
    // Each count as a string, under its name, once in the line.
    val counts = firsts.map { case (version, line) => version -> countsIn(line) }.toMap
    counts(0L)("numOutputRows") shouldBe Seq("2")
    counts(1L)("numOutputRows") shouldBe Seq("0")
    counts(2L)("numOutputRows") shouldBe Seq("3")
    counts(3L)("numSourceRows") shouldBe Seq("2")
    counts(3L)("numTargetRowsInserted") shouldBe Seq("1")
    counts(3L)("numTargetRowsUpdated") shouldBe Seq("1")
  }

  test("a count is in no line but the first, whatever the rows or the commit say of themselves") {
    val path = tablePath("said-once")
    val said = "\"numOutputRows\":\"999\""
    val session = spark.newSession()
    // What a commit says of itself, and a value of a row, with the form of a count in them; and a
    // column under the name of one.
    session.conf.set(UserMetadata, s"{$said}")
    val rows = {
      import session.implicits._
      Seq((Orders, 1, said, 7L)).toDF(Source, "id", "v", "numOutputRows")
    }
    rows.write.format("delta").mode("append").save(path)

    val lines = commitsWritten(path).flatMap(_.lines)
    lines.head should include("\"userMetadata\":")
    lines.flatMap(line => countsIn(line).getOrElse("numOutputRows", Nil)) shouldBe Seq("1")
    lines.tail.flatMap(countsIn) shouldBe empty
  }

  test("a commit that loses its version to another writer is given again with the same counts") {
    val path = tablePath("lost-version")
    append(spark, path, Some(Bronze -> 1L), (Orders, 1, "a"))
    val ours = spark.newSession()
    val (outcome, events) = HeldCommit.heard(1L)(
      append(ours, path, Some(Bronze -> 2L), (Orders, 2, "b"), (Orders, 3, "c"))
    )(append(spark, path, Some(Returns -> 1L), (Returns, 1, "r")))
    outcome.isSuccess shouldBe true

    // The other's commit of the version, of one row; then ours of the same version, of two,
    // which fails as the file is there; then ours of the version after it, with the same counts.
    commitsIn(events, path, all = true)
      .map { write =>
        (
          commitVersion(write.path),
          write.outcome == RecordingLogStore.Written,
          countsIn(write.lines.head)("numOutputRows")
        )
      }
      .filter(_._1 >= 1L) shouldBe Seq(
      (1L, true, Seq("1")),
      (1L, false, Seq("2")),
      (2L, true, Seq("2"))
    )
  }

  test("a session that records no counts of a commit gives a commitInfo with none") {
    val path = tablePath("no-counts")
    val session = spark.newSession()
    session.conf.set(CommitMetrics, "false")
    append(session, path, Some(Bronze -> 1L), (Orders, 1, "a"))

    val first = commitsWritten(path).head.lines.head
    first should startWith("{\"commitInfo\":{")
    first should not include "\"operationMetrics\""
    countsIn(first) shouldBe empty
  }

  // ---------------------------------------------------------------------------------------------
  // What a MERGE counts as the rows that it was given
  // ---------------------------------------------------------------------------------------------

  test("a MERGE counts the rows that it is given, copied by Delta first or not") {
    val path = tablePath("given")
    append(spark, path, Some(Bronze -> 1L), (Orders, 1, "a"), (Orders, 2, "b"))
    Seq("auto", "none").zipWithIndex.foreach { case (copies, at) =>
      withClue(s"with the copy of Delta $copies: ") {
        val session = sessionOf(Silver -> (at + 1L))
        session.conf.set(Copies, copies)
        val kept = imagesOf(session, (Orders, 1, s"a$at"), (Orders, 2, s"b$at"), (Orders, 9, "z"))
          .localCheckpoint(eager = true, storageLevel = StorageLevel.DISK_ONLY)
        mergeOf(session, path, kept)
        lastCounts(path)("numSourceRows") shouldBe Seq("3")
      }
    }
  }

  test("a MERGE given rows read of its own table counts them with the rows given") {
    val path = tablePath("given-with-the-table")
    append(spark, path, Some(Bronze -> 1L), (Orders, 1, "a"), (Orders, 2, "b"), (Orders, 3, "c"))
    val session = sessionOf(Silver -> 1L)
    val given = imagesOf(session, (Orders, 1, "a1"))
    // The rows of the table that are not among the rows given, marked, as Silver marks the rows
    // that the last snapshot of a full load does not have.
    val missing = session.read
      .format("delta")
      .load(path)
      .join(given, Seq(Source, "id"), "left_anti")
      .select(col(Source), col("id"), lit("gone").as("v"))
    mergeOf(session, path, given.unionByName(missing))
    lastCounts(path)("numSourceRows") shouldBe Seq("3")
    lastCounts(path)("numTargetRowsUpdated") shouldBe Seq("3")
  }

  // ---------------------------------------------------------------------------------------------
  // A count of the rows given to a write, made by the writer (ADR-0032 §3)
  // ---------------------------------------------------------------------------------------------

  test("an accumulator over the rows given to an append counts each once, whole at the commit") {
    val path = tablePath("counted")
    val rows = spark.range(0L, 1000L, 1L, 4).selectExpr("id", "cast(id as string) as v")
    val given = spark.sparkContext.longAccumulator("rows given")
    // What the accumulator has as Delta writes the file of the commit.
    val atTheCommit = new java.util.concurrent.atomic.AtomicLong(-1L)
    RecordingLogStore.onCommitWrite { _ =>
      atTheCommit.set(given.sum)
      RecordingLogStore.Delegate
    }
    countedInto(rows, given).write.format("delta").mode("append").save(path)

    atTheCommit.get shouldBe 1000L
    given.sum shouldBe 1000L
    lastCounts(path)("numOutputRows") shouldBe Seq("1000")
  }

  test("a job of its own over the counted rows counts in the accumulator too") {
    val given = spark.sparkContext.longAccumulator("rows probed")
    val rows = countedInto(spark.range(0L, 1000L, 1L, 4).toDF("id"), given)
    // A probe of a first row, as the engine asks a read of a database for one before it writes:
    // it runs the count as well, so the count is of the rows that the write is given alone.
    rows.head(1) should have size 1
    given.sum should be > 0L
  }

  test("what the count of the rows given to an append costs, measured") {
    val rows = spark.range(0L, CostRows, 1L, 2).selectExpr("id", "cast(id as string) as v")
    def timed(count: Boolean): Long = {
      val path = tablePath(s"cost-$count-${System.nanoTime()}")
      val written = if (count) countedInto(rows, spark.sparkContext.longAccumulator) else rows
      val began = System.nanoTime()
      written.write.format("delta").mode("append").save(path)
      val millis = (System.nanoTime() - began) / 1000000L
      lastCounts(path)("numOutputRows") shouldBe Seq(CostRows.toString)
      millis
    }
    timed(count = true): Unit // warms the JVM up
    val (plain, counted) = (1 to 3).map(_ => (timed(count = false), timed(count = true))).unzip
    info(
      s"an append of $CostRows rows took ${plain.sorted.apply(1)} ms, and with its rows counted " +
        s"${counted.sorted.apply(1)} ms (medians of three, on this machine)"
    )
  }

  // ---------------------------------------------------------------------------------------------
  // A write of no row, and the rows of another source that an overwrite copies
  // ---------------------------------------------------------------------------------------------

  test("an append and an overwrite of every row, of no row, say that they wrote none") {
    val cases = for {
      way <- Seq[Way](Way.Append, Way.Whole)
      partitioned <- Seq(false, true)
      there <- Seq(false, true)
    } yield (way, partitioned, there)
    cases.zipWithIndex.foreach { case ((way, partitioned, there), at) =>
      val path = tablePath(s"no-row-$at")
      if (there) written(path, Way.Append, partitioned, imagesOf(spark, (Returns, 1, "r")))
      val commit = written(path, way, partitioned, imagesOf(spark), Some(Silver -> 1L))
      withClue(
        s"$way, ${partitioning(partitioned)}, ${if (there) "to a table there" else "making it"}: "
      ) {
        countsIn(commit.lines.head)("numOutputRows") shouldBe Seq("0")
        actionsIn(commit, "add") shouldBe 0
        actionsIn(commit, "txn") shouldBe 1
      }
    }
  }

  test("an overwrite of the rows of a source, of no row, says no count of rows, and adds no file") {
    // Making the table; to a table with rows of another source alone; and to one with rows of
    // the source too, whose files it takes away.
    val cases = for {
      partitioned <- Seq(false, true)
      there <- Seq(
        Seq.empty[Image],
        Seq((Returns, 1, "r")),
        Seq((Returns, 1, "r"), (Orders, 1, "a"))
      )
    } yield (partitioned, there)
    cases.zipWithIndex.foreach { case ((partitioned, there), at) =>
      val path = tablePath(s"no-row-of-orders-$at")
      // Each row in a file of its own, as the batches of two sources leave them.
      there.foreach(row => written(path, Way.Append, partitioned, imagesOf(spark, row)))
      val commit = written(path, Way.OfOrders, partitioned, imagesOf(spark), Some(Silver -> 1L))
      withClue(s"${partitioning(partitioned)}, over ${there.size} rows: ") {
        val counts = countsIn(commit.lines.head)
        counts.keySet should contain noneOf ("numOutputRows", "numCopiedRows", "numDeletedRows")
        counts("numFiles") shouldBe Seq("0")
        actionsIn(commit, "add") shouldBe 0
        actionsIn(commit, "remove") shouldBe there.count(_._1 == Orders)
        actionsIn(commit, "txn") shouldBe 1
      }
    }
  }

  test("a MERGE given no row says that it was given none") {
    val path = tablePath("merge-no-row")
    append(spark, path, Some(Bronze -> 1L), (Returns, 1, "r"), (Orders, 1, "a"))
    merge(sessionOf(Silver -> 1L), path)

    lastCounts(path)("numSourceRows") shouldBe Seq("0")
    lastCounts(path)("numOutputRows") shouldBe Seq("0")
    actionsIn(commitsWritten(path).last, "add") shouldBe 0
  }

  test(
    "an overwrite of the rows of a source counts as rows that it wrote those of another that it copies"
  ) {
    // A table compacted whole, as one that is not partitioned by the source is (`compact`): one
    // file with the rows of both sources. The overwrite writes again the rows of the other
    // source in it.
    def compacted(name: String, partitioned: Boolean): String = {
      val path = tablePath(name)
      written(path, Way.Append, partitioned, imagesOf(spark, (Returns, 1, "r")))
      written(path, Way.Append, partitioned, imagesOf(spark, (Orders, 1, "a"), (Orders, 2, "b")))
      DeltaTable.forPath(spark, path).optimize().executeCompaction(): Unit
      // One file, or one for each source.
      spark.read.format("delta").load(path).inputFiles should have size (if (partitioned) 2 else 1)
      path
    }
    val given = imagesOf(spark, (Orders, 1, "a1"), (Orders, 3, "c"))

    val mixed = written(compacted("copies", false), Way.OfOrders, false, given, Some(Silver -> 1L))
    val counts = countsIn(mixed.lines.head)
    counts("numOutputRows") shouldBe Seq("3")
    counts("numCopiedRows") shouldBe Seq("1")
    counts("numDeletedRows") shouldBe Seq("2")

    // Of no row: the rows copied alone, and a file that has them.
    val none = written(
      compacted("copies-no-row", false),
      Way.OfOrders,
      false,
      imagesOf(spark),
      Some(Silver -> 1L)
    )
    countsIn(none.lines.head)("numOutputRows") shouldBe Seq("1")
    countsIn(none.lines.head)("numCopiedRows") shouldBe Seq("1")
    actionsIn(none, "add") shouldBe 1

    // Partitioned by the source, a file of the source has no row of another, and none is copied.
    val apart = written(compacted("no-copies", true), Way.OfOrders, true, given, Some(Silver -> 1L))
    countsIn(apart.lines.head)("numOutputRows") shouldBe Seq("2")
    countsIn(apart.lines.head)("numCopiedRows") shouldBe Seq("0")

    // Making the table.
    val made = written(tablePath("copies-made"), Way.OfOrders, false, given, Some(Silver -> 1L))
    countsIn(made.lines.head)("numOutputRows") shouldBe Seq("2")
    countsIn(made.lines.head).get("numCopiedRows") shouldBe Some(Seq("0"))
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  /** An append of rows, under a transaction where it names one, as a batch of Bronze is. */
  private def append(
      session: SparkSession,
      path: String,
      transaction: Option[(String, Long)],
      rows: Image*
  ): Unit = {
    val writer = imagesOf(session, rows: _*).write.format("delta").mode("append")
    transaction
      .fold(writer) { case (app, version) =>
        writer.option("txnAppId", app).option("txnVersion", version)
      }
      .save(path)
  }

  /**
   * A write of rows as the engine makes it, under a transaction where it names one, partitioned
   * by the source or not: the last commit of the table that the store wrote, which is its own.
   */
  private def written(
      path: String,
      way: Way,
      partitioned: Boolean,
      rows: DataFrame,
      transaction: Option[(String, Long)] = None
  ): Write = {
    val writer = rows.write.format("delta")
    val parted = if (partitioned) writer.partitionBy(Source) else writer
    val told = way match {
      case Way.Append => parted.mode("append")
      case Way.OfOrders => parted.mode("overwrite").option("replaceWhere", s"$Source = '$Orders'")
      case Way.Whole => parted.mode("overwrite").option("partitionOverwriteMode", "static")
    }
    transaction
      .fold(told) { case (app, version) =>
        told.option("txnAppId", app).option("txnVersion", version)
      }
      .save(path)
    commitsWritten(path).last
  }

  /** The rows of orders in place of those that the table has, as Silver rebuilds a source. */
  private def overwrite(session: SparkSession, path: String, rows: Image*): Unit =
    imagesOf(session, rows: _*).write
      .format("delta")
      .mode("overwrite")
      .option("replaceWhere", s"$Source = '$Orders'")
      .save(path)

  private def merge(session: SparkSession, path: String, rows: Image*): Unit =
    mergeOf(session, path, imagesOf(session, rows: _*))

  /** A `MERGE` of rows of orders by key, under the transaction that its session names. */
  private def mergeOf(session: SparkSession, path: String, rows: DataFrame): Unit =
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(rows.as("s"), s"t.$Source = s.$Source AND t.id = s.id AND t.$Source = '$Orders'")
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit

  private def imagesOf(session: SparkSession, rows: Image*): DataFrame = {
    import session.implicits._
    rows.toDF(Source, "id", "v")
  }

  /** A session of its own that names a transaction, as the run that writes a batch has. */
  private def sessionOf(transaction: (String, Long)): SparkSession = {
    val session = spark.newSession()
    session.conf.set(TxnAppId, transaction._1)
    session.conf.set(TxnVersion, transaction._2)
    session
  }

  private def within(path: String)(write: Write): Boolean =
    write.path.toUri.getPath.startsWith(s"${new URI(path).getPath.stripSuffix("/")}/_delta_log/")

  /** The commit files of a table that the store wrote, in order: those written, or all asked. */
  private def commitsWritten(path: String, all: Boolean = false): Seq[Write] =
    commitsIn(RecordingLogStore.events, path, all)

  private def commitsIn(
      events: Seq[RecordingLogStore.Event],
      path: String,
      all: Boolean
  ): Seq[Write] =
    events.collect {
      case write: Write
          if write.kind == FileKind.Commit && within(path)(write) &&
            (all || write.outcome == RecordingLogStore.Written) =>
        write
    }

  /**
   * The rows given, each counted into an accumulator as a step of the plan reaches it, as the
   * engine counts the rows that it gives a write: a function of no column that the plan keeps
   * where it is, since it is not deterministic.
   */
  private def countedInto(rows: DataFrame, into: LongAccumulator): DataFrame = {
    val counted = udf { () => into.add(1L); true }.asNondeterministic()
    rows.where(counted())
  }

  /** The counts in the first line of the last commit that the store wrote for a table. */
  private def lastCounts(path: String): Map[String, Seq[String]] =
    countsIn(commitsWritten(path).last.lines.head)
}

object DeltaCommitMetricsContractSpec {

  private val TxnAppId = "spark.databricks.delta.write.txnAppId"
  private val TxnVersion = "spark.databricks.delta.write.txnVersion"
  private val UserMetadata = "spark.databricks.delta.commitInfo.userMetadata"
  private val CommitMetrics = "spark.databricks.delta.history.metricsEnabled"
  private val Copies = "spark.databricks.delta.merge.materializeSource"

  private val Orders = "shop.orders"
  private val Returns = "shop.returns"
  private val Bronze = "shop.orders/bronze"
  private val Silver = "shop.orders/silver"

  private type Image = (String, Int, String)

  /** How a write of the engine puts its rows in its table. */
  sealed private trait Way

  private object Way {

    /** After the rows of the table, as Bronze and a quarantine write. */
    case object Append extends Way {
      override def toString: String = "an append"
    }

    /** In place of the rows of orders, as Silver rebuilds a source of a table of several. */
    case object OfOrders extends Way {
      override def toString: String = "an overwrite of the rows of orders"
    }

    /** In place of every row, as Silver rebuilds the table of one source. */
    case object Whole extends Way {
      override def toString: String = "an overwrite of every row"
    }
  }

  private def partitioning(partitioned: Boolean): String =
    if (partitioned) s"partitioned by $Source" else "not partitioned"

  /** How many lines of a commit are of an action. */
  private def actionsIn(write: Write, action: String): Int =
    write.lines.count(_.startsWith(s"{\"$action\":"))

  /** The rows of an append whose count is measured. */
  private val CostRows = 2000000L
  private val Source = "_source_id"

  /**
   * The counts that a line says, as a reader with no parser of JSON finds them: each name in
   * quotes, a colon, and a value of digits in quotes, where the quotes are not escaped, with the
   * values of each name in the order in which they are found.
   */
  private def countsIn(line: String): Map[String, Seq[String]] =
    Count
      .findAllMatchIn(line)
      .map(found => found.group(1) -> found.group(2))
      .toSeq
      .groupMap(_._1)(_._2)

  private val Count = """(?<!\\)"(num[A-Za-z]+)":"(\d+)"""".r
}
