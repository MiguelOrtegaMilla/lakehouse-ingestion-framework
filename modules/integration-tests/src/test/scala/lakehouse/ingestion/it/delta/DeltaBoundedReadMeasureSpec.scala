package lakehouse.ingestion.it.delta

import scala.collection.mutable

import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.support.{JobsRun, LocalSparkSuite, StressTest}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, count, expr, lit, min, when}
import org.apache.spark.sql.{Column, DataFrame, Row}
import org.apache.spark.storage.StorageLevel
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A measurement, and no test of the engine: what a read of Silver before the `MERGE` of a batch
 * costs beside that `MERGE`, where the read counts the changes of the batch that are not after
 * the row of their key and is bounded by the least order among them (discovery §17, P12.0). No
 * code of the engine is in it: the read is written here as the engine is to make it, and the
 * `MERGE` as the engine makes it, with the clause of P12.0, over changes that are kept apart from
 * their source as a run keeps them, which Delta does not copy.
 *
 * '''The read''' is the bound and the count. The bound is a condition on a row of the table whose
 * values are read from the changes first, since it leaves files out only as a value
 * (`DeltaDataSkippingContractSpec`): the least order of the changes, and the least version of
 * Bronze of those that have none. The count is of the changes joined by their key with the rows
 * of the source that the bound leaves, by the rule that the `MERGE` has.
 *
 * '''And two ways to make it cost less''', each measured, and both together:
 *
 *  1. the values of the bound taken in the pass that counts the changes of the batch, which a
 *     run makes whatever else it does, and not in a job of their own. What that adds to the pass
 *     is measured as what three aggregates more add to a count of the changes;
 *  2. Delta asked first which files the bound leaves (`Dataset.inputFiles`), and no join made
 *     where it leaves none: no change is late there.
 *
 * '''The cases''', each in a table of few rows and in one of many, for a batch of 10 changes and
 * one of 1000:
 *
 *  - '''A''', a load by a watermark with no lookback: every change is of an order after any that
 *    the table has, and the bound leaves no file.
 *  - '''B''', one with a lookback: half of the changes are rows that the table has, read again,
 *    two of them late, and the bound leaves the last file.
 *  - '''C''', as A in a table of 40 columns of its source, whose files do not say the order of
 *    their rows: no file is left out.
 *  - '''D''', a backfill: the changes are rows of the whole table, read again, and the bound
 *    leaves every file.
 *  - '''E''', a full load: no row has an order, the bound is on the version of Bronze, and it
 *    leaves no file.
 *
 * What it says is printed, each line starting with `MEASURE`. '''Its numbers are of this machine,
 * with a local disk and `local[2]`.''' What they say is what a batch pays for the read whatever
 * its table is: its jobs and their time, where the bound leaves no file. What they do not say is
 * what a read that leaves files costs in a table of thousands of millions of rows on a cluster
 * and on object storage, which no table that fits here tells (E3).
 *
 * '''No case is run unless it is asked for.''' Each case is a test, tagged as a stress run, and
 * only those that the environment names are there to run, each by the start of its name
 * (`MEASURE_CASES=B-1M-10,D-1M-10`), or all of them (`MEASURE_CASES=all`): `sbt stress` with
 * nothing asked runs none, and the stress runs of every week are not made longer by a
 * measurement that is read once. The first case of a JVM is slower than it is again, so that one
 * that is not looked at is put before those that are compared.
 */
final class DeltaBoundedReadMeasureSpec extends AnyFunSuite with Matchers with LocalSparkSuite {

  import DeltaBoundedReadMeasureSpec._

  private val tables = mutable.Map.empty[String, Table]

  for {
    (tag, said, rows, files) <- Seq(("10k", "10 000", 10000L, 4), ("1M", "1 000 000", 1000000L, 16))
    changes <- Seq(10, 1000)
    name <- Seq("A", "B", "C", "D", "E")
    if Asked("all") || Asked(s"$name-$tag-$changes")
  } test(
    s"$name-$tag-$changes, a table of $said rows and a batch of $changes changes",
    StressTest
  ) {
    val batch = Batch(rows, changes)
    name match {
      case "A" => one(name, incremental(rows, files), batch.later(more = 6), late = 0L)
      case "B" => one(name, incremental(rows, files), batch.readAgain(more = 6), late = 2L)
      case "C" => one(name, wide(rows, files), batch.later(more = 38), late = 0L)
      case "D" => one(name, incremental(rows, files), batch.backfilled(more = 6), late = 0L)
      case _ => one(name, fullLoad(rows, files), batch.ofAFullLoad(more = 6), late = 0L)
    }
  }

  private def incremental(rows: Long, files: Int): Table =
    tables.getOrElseUpdate(s"incremental-$rows", made(s"incremental-$rows", rows, files, 6, true))

  private def wide(rows: Long, files: Int): Table =
    tables.getOrElseUpdate(s"wide-$rows", made(s"wide-$rows", rows, files, 38, true))

  private def fullLoad(rows: Long, files: Int): Table =
    tables.getOrElseUpdate(s"full-load-$rows", made(s"full-load-$rows", rows, files, 6, false))

  /** One case: the read and the `MERGE` of one batch, over the table as it was made. */
  private def one(name: String, table: Table, batch: String, late: Long): Unit = {
    // Kept apart from their source, as a run keeps the changes of its batch (`KeptRows`).
    val changes = spark
      .range(table.rows)
      .selectExpr(batch.split("\n").toSeq: _*)
      .where(col("id").isNotNull)
      .localCheckpoint(eager = true, StorageLevel.DISK_ONLY)
    val size = changes.count()
    try {
      val base = DeltaLog.forTable(spark, table.path).update().version
      val bound = boundOf(changes)
      val left = bounded(table.path, bound).inputFiles.length
      def jobsOf(work: => Any): Int = JobsRun.during(spark)(work: Unit).jobs

      // ---- The read as it is: its bound, in a job of its own, and its count ----
      var found = -1L
      val whole = timesOf { found = lateOf(table.path, changes, boundOf(changes)) }
      found shouldBe late
      val wholeJobs = jobsOf(lateOf(table.path, changes, boundOf(changes)))
      val itsBound = timesOf(boundOf(changes): Unit)
      val itsCount = timesOf(lateOf(table.path, changes, bound): Unit)
      val countJobs = jobsOf(lateOf(table.path, changes, bound))

      // ---- (1) The bound, of the pass that counts the changes: what it adds to that pass ----
      val counting = timesOf(changes.agg(count(lit(1))).head(): Unit)
      val countingWithIt = timesOf(valuesOf(changes, counted = true): Unit)
      val added = math.max(0.0, countingWithIt.median - counting.median)

      // ---- (2) Delta asked first which files the bound leaves, and no join where none ----
      val asking = timesOf(bounded(table.path, bound).inputFiles: Unit)
      val askingJobs = jobsOf(bounded(table.path, bound).inputFiles)
      val asked = timesOf { found = askedFirst(table.path, changes, boundOf(changes)) }
      found shouldBe late
      val askedJobs = jobsOf(askedFirst(table.path, changes, boundOf(changes)))

      // ---- Both: the bound is there, and Delta is asked first ----
      val both = timesOf { found = askedFirst(table.path, changes, bound) }
      found shouldBe late
      val bothJobs = jobsOf(askedFirst(table.path, changes, bound))

      // ---- The MERGE, of the table as it was: it is put back after each ----
      def merged(): Unit = mergeOf(table, changes)
      def back(): Unit =
        DeltaTable.forPath(spark, table.path).restoreToVersion(base).collect(): Unit
      val merging = timesOf(merged(), after = back())
      val mergeJobs = JobsRun.during(spark)(merged()).jobs
      val metrics = DeltaTable
        .forPath(spark, table.path)
        .history(1)
        .head()
        .getAs[Map[String, String]]("operationMetrics")
      val notApplied = metrics("numSourceRows").toLong -
        metrics("numTargetRowsInserted").toLong - metrics("numTargetRowsUpdated").toLong
      back()

      def of(part: Double): String = f"${100.0 * part / merging.median}%.0f%%"
      val what = f"MEASURE $name, ${table.rows}%d rows, $size%d changes"
      println(
        f"$what: the bound leaves $left%d of ${table.files}%d files; not applied $notApplied, " +
          f"late $found; the MERGE ${merging.median}%.0f ms (least ${merging.least}%.0f), " +
          f"$mergeJobs jobs, ${metrics("numTargetFilesRemoved")} files rewritten"
      )
      println(
        f"$what: the read as it is ${whole.median}%.0f ms (least ${whole.least}%.0f), " +
          f"$wholeJobs jobs, ${of(whole.median)} of the MERGE: its bound ${itsBound.median}%.0f, " +
          f"its count ${itsCount.median}%.0f ($countJobs jobs)"
      )
      println(
        f"$what: (1) the bound of the pass that counts ${itsCount.median + added}%.0f ms " +
          f"(${of(itsCount.median + added)}), $countJobs jobs: the pass ${counting.median}%.0f, " +
          f"with the bound ${countingWithIt.median}%.0f; (2) Delta asked first " +
          f"${asked.median}%.0f ms (least ${asked.least}%.0f, ${of(asked.median)}), $askedJobs " +
          f"jobs: asking it ${asking.median}%.0f ($askingJobs jobs); both " +
          f"${both.median + added}%.0f ms (${of(both.median + added)}), $bothJobs jobs"
      )
    } finally changes.unpersist(blocking = true): Unit
  }

  /**
   * What the bound is made of, read from the changes: the least order among them, how many have
   * none, and the least version of Bronze of those.
   *
   * @param counted whether the changes are counted in the same pass
   */
  private def valuesOf(changes: DataFrame, counted: Boolean = false): Row = {
    val values = Seq(
      min(col(Order)).as("order"),
      count(when(col(Order).isNull, lit(1))).as("unordered"),
      min(when(col(Order).isNull, col(Version))).as("version")
    )
    val all = if (counted) values :+ count(lit(1)).as("changes") else values
    changes.agg(all.head, all.tail: _*).head()
  }

  /**
   * The rows that a change of the batch may be not after, as a condition on a row of the table
   * whose values are read from the changes first: one of the least order among them or a later
   * one, for the changes that have an order; and, for those that have none, one with an order,
   * or one of their least version of Bronze or a later one. One job.
   */
  private def boundOf(changes: DataFrame): Column = {
    val said = valuesOf(changes)
    val ordered = Option(said.getTimestamp(0)).map(order => col(Order) >= lit(order))
    val unordered = Option.when(said.getLong(1) > 0)(
      col(Order).isNotNull || col(Version) >= lit(said.getLong(2))
    )
    (ordered.toSeq ++ unordered).reduceOption(_ || _).getOrElse(lit(false))
  }

  private def bounded(path: String, bound: Column): DataFrame =
    spark.read
      .format("delta")
      .load(path)
      .where(col(Source) === lit(OfTheBatch) && bound)
      .select("id", Order, Version)

  /** How many changes are not after the row that the table has of their key. */
  private def lateOf(path: String, changes: DataFrame, bound: Column): Long =
    lateAmong(changes, bounded(path, bound))

  private def lateAmong(changes: DataFrame, rows: DataFrame): Long =
    changes
      .as("s")
      .join(rows.as("t"), col("s.id") === col("t.id") && !expr(After), "left_semi")
      .count()

  /** The same, with Delta asked first which files the bound leaves: none, and no change is late. */
  private def askedFirst(path: String, changes: DataFrame, bound: Column): Long = {
    val rows = bounded(path, bound)
    if (rows.inputFiles.isEmpty) 0L else lateAmong(changes, rows)
  }

  /** The `MERGE` of Silver: a change is applied where it is after its row and is not the row. */
  private def mergeOf(table: Table, changes: DataFrame): Unit = {
    val session = spark.newSession()
    session.conf.set(Copies, "none")
    val same = table.compared.map(name => s"t.`$name` <=> s.`$name`").mkString(" AND ")
    DeltaTable
      .forPath(session, table.path)
      .as("t")
      .merge(changes.as("s"), s"t.$Source = '$OfTheBatch' AND t.id = s.id")
      .whenMatched(s"($After) AND NOT ($same)")
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit
  }

  /**
   * A table of `rows` rows of one source in `files` files, each of the rows of a range of keys,
   * which is a range of orders and one version of Bronze, as the batches of a load leave them;
   * and a file of another source.
   *
   * @param ordered whether the rows have the order of their source: not, in a table of a full load
   */
  private def made(name: String, rows: Long, files: Int, more: Int, ordered: Boolean): Table = {
    val path = tablePath(name)
    val perFile = rows / files
    val columns = Seq("id", "concat('v', id) AS v") ++ fillers(more) ++ Seq(
      s"'$OfTheBatch' AS $Source",
      if (ordered) s"timestamp_seconds($Epoch + id) AS $Order"
      else s"CAST(NULL AS TIMESTAMP) AS $Order",
      s"id DIV $perFile + 1 AS $Version"
    ) ++ OfItsWriter
    spark
      .range(rows)
      .selectExpr(columns: _*)
      .repartitionByRange(files, col("id"))
      .write
      .format("delta")
      .partitionBy(Source)
      .save(path)
    spark
      .range(1000)
      .selectExpr(columns: _*)
      .withColumn(Source, lit("another"))
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .save(path)
    val names = spark.read.format("delta").load(path).columns.toSeq
    Table(path, rows, files, names.filterNot(Apart))
  }

  /**
   * How long `work` takes, in milliseconds, each of `Repeats` times after `Warm` that are not
   * counted, by a clock that does not step.
   */
  private def timesOf(work: => Unit, after: => Unit = ()): Timed = {
    def once(): Double = {
      val start = System.nanoTime()
      work
      val took = (System.nanoTime() - start) / 1e6
      after
      took
    }
    (1 to Warm).foreach(_ => once())
    Timed((1 to Repeats).map(_ => once()).sorted)
  }
}

object DeltaBoundedReadMeasureSpec {

  private val Source = "_source_id"
  private val Order = "_source_order"
  private val Version = "_bronze_version"
  private val OfTheBatch = "a"

  /** The setting of a session that says whether a MERGE copies what it is given. */
  private val Copies = "spark.databricks.delta.merge.materializeSource"

  /** The moment of the row of key 0, in seconds: a row is one second after the one before. */
  private val Epoch = 1767225600L

  /** The cases that the environment asks for: none, where it names none. */
  private val Asked: Set[String] =
    sys.env.get("MEASURE_CASES").toSeq.flatMap(_.split(',')).map(_.trim).filter(_.nonEmpty).toSet

  private val Warm = 2
  private val Repeats = 7

  /** Whether a change is after the row of its key, as the `MERGE` of Silver says it. */
  private val After =
    s"(s.$Order IS NOT NULL AND (t.$Order IS NULL OR s.$Order > t.$Order)) OR " +
      s"(s.$Order <=> t.$Order AND s.$Version > t.$Version)"

  /** The columns that a change is not compared with its row by. */
  private val Apart = Set("id", Source, Version, "_deleted_at", "_run_id", "_batch_seq")

  private val OfItsWriter = Seq(
    "false AS _is_deleted",
    "CAST(NULL AS TIMESTAMP) AS _deleted_at",
    "'run' AS _run_id",
    s"id DIV 1000 AS _batch_seq"
  )

  private def fillers(more: Int): Seq[String] = (1 to more).map(i => s"CAST(id % 7 AS INT) AS c$i")

  /** @param compared the columns that a change is compared with its row by */
  final private case class Table(path: String, rows: Long, files: Int, compared: Seq[String])

  final private case class Timed(sorted: Seq[Double]) {
    def median: Double = sorted(sorted.size / 2)
    def least: Double = sorted.head
  }

  /**
   * The changes of a batch for a table of `rows` rows, as expressions over the keys of the table,
   * one to a line: a key that is not of the batch has no `id`.
   */
  final private case class Batch(rows: Long, changes: Int) {
    private val half = changes / 2
    private val after = s"CAST(999999 AS BIGINT) AS $Version"

    /** The half that is of rows that the table has, the latest; and as many new keys. */
    private val recent = s"id >= $rows - $half"
    private val fresh = s"id < $half"
    private val key =
      s"CASE WHEN $recent THEN id WHEN $fresh THEN $rows + id END AS id"

    private def shaped(more: Int, v: String, order: String): String =
      (Seq(key, v) ++ fillers(more) ++ Seq(s"'$OfTheBatch' AS $Source", order, after) ++
        OfItsWriter).mkString("\n")

    /** A: the rows that the table has are changed, at an order after any; the others are new. */
    def later(more: Int): String =
      shaped(more, "'changed' AS v", s"timestamp_seconds($Epoch + $rows + id) AS $Order")

    /**
     * B: the rows that the table has are read again as they are, at their order, but two of them,
     * of a second before; the others are new, of an order after any.
     */
    def readAgain(more: Int): String =
      shaped(
        more,
        "concat('v', id) AS v",
        s"timestamp_seconds($Epoch + CASE WHEN id >= $rows - 2 THEN id - 1 WHEN $recent THEN id " +
          s"ELSE $rows + id END) AS $Order"
      )

    /** D: rows of the whole table, one in every so many, read again as they are. */
    def backfilled(more: Int): String =
      (Seq(s"CASE WHEN id % ${rows / changes} = 0 THEN id END AS id", "concat('v', id) AS v") ++
        fillers(more) ++ Seq(
          s"'$OfTheBatch' AS $Source",
          s"timestamp_seconds($Epoch + id) AS $Order",
          after
        ) ++ OfItsWriter).mkString("\n")

    /** E: as B, of a table whose rows have no order, and with none late. */
    def ofAFullLoad(more: Int): String =
      shaped(more, "concat('v', id) AS v", s"CAST(NULL AS TIMESTAMP) AS $Order")
  }
}
