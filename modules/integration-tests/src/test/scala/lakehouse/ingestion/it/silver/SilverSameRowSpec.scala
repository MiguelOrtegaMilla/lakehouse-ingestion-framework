package lakehouse.ingestion.it.silver

import java.nio.file.{Files, Path => LocalPath}
import java.sql.Timestamp
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, TimeUnit}

import lakehouse.ingestion.core.config.{
  EngineColumns,
  PathTableLocator,
  RelativePath,
  RootUri,
  SourceId,
  TableLocation
}
import lakehouse.ingestion.core.control.{BatchId, BatchSeq, Layer, RunId, TxnAppId}
import lakehouse.ingestion.engine.delta.BatchWrite.Merged
import lakehouse.ingestion.engine.delta.{BatchWrite, DeltaTableTransactions, Lake}
import lakehouse.ingestion.engine.silver.{SilverBatch, SilverWriter}
import lakehouse.ingestion.it.logstore.CoordinatedDeltaSuite
import lakehouse.ingestion.it.support.SaidByHand
import lakehouse.ingestion.logstore.CommitContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{And, Expression, Or}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.functions.{col, lit, when}
import org.apache.spark.sql.util.QueryExecutionListener
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A change whose values are those of the row of its key is given to the merge of Silver, and
 * not applied (discovery §17, P12.0): an image that a `lookback` or a backfill reads again
 * writes nothing, and the row says the batch that last changed it. A change is compared with its
 * row column by column, by what may err only towards a change that is not its row: a double or
 * a float by its text, which tells -0.0 from 0.0, within a struct, an array and a map as well; a
 * map by its entries in their order; and a column of a type that has no such comparison is never
 * the row (`DeltaMergeContractSpec`, P12.0).
 *
 * Every table is made as a run makes it: by a rebuild, the first batch of its source.
 */
final class SilverSameRowSpec
    extends AnyFunSuite
    with Matchers
    with EitherValues
    with CoordinatedDeltaSuite {

  import SilverSameRowSpec._

  private lazy val lakeDirectory: LocalPath = Files.createDirectories(workDir.resolve("lake"))
  private lazy val root = RootUri.parse(s"file://$lakeDirectory").value
  private lazy val locator = new PathTableLocator(root)
  private lazy val lake = new Lake(root, spark.sessionState.newHadoopConf())

  private val orders = SourceId.parse("shop.orders").value
  private val madeAt = Instant.parse("2026-12-01T10:15:30.123456Z")
  private val mergedAt = Instant.parse("2026-12-02T09:00:00.654321Z")

  private def table(name: String): TableLocation = locator.locate(RelativePath.parse(name).value)

  private def batch(seq: Long, at: Instant = mergedAt): SilverBatch =
    SilverBatch(
      RunId.generate(),
      orders,
      BatchId(TxnAppId.of(orders, Layer.Silver), BatchSeq.of(seq).value),
      at,
      SaidByHand.NoWatermark
    )

  private def writerOf(batch: SilverBatch): SilverWriter =
    new SilverWriter(lake, new DeltaTableTransactions(spark), CommitContext.forRun(batch.run.uuid))

  /** Changes of orders as `SilverChanges` gives them: a key, a value, and what a change says. */
  private def changes(rows: Change*): DataFrame = {
    val session = spark
    import session.implicits._
    rows
      .map(row => (row.id, row.amount, orders.value, row.order, row.version, row.deleted))
      .toDF(
        "order_id",
        "amount",
        EngineColumns.SourceId,
        EngineColumns.SourceOrder,
        EngineColumns.BronzeVersion,
        EngineColumns.IsDeleted
      )
  }

  /**
   * Changes of orders of one column `c` of a type, with no order of their source: each key with
   * its value, as text of SQL, in the order given, from 0.
   */
  private def typed(kind: String, version: Long, values: Seq[String]): DataFrame =
    spark.sql(
      values.zipWithIndex
        .map { case (value, id) =>
          s"SELECT CAST($id AS BIGINT) AS order_id, CAST($value AS $kind) AS c, " +
            s"'${orders.value}' AS ${EngineColumns.SourceId}, " +
            s"CAST(NULL AS TIMESTAMP) AS ${EngineColumns.SourceOrder}, " +
            s"CAST($version AS BIGINT) AS ${EngineColumns.BronzeVersion}, " +
            s"false AS ${EngineColumns.IsDeleted}"
        }
        .mkString(" UNION ALL ")
    )

  /** A table of the rows given, as its first batch leaves it. */
  private def made(name: String, rows: DataFrame): TableLocation = {
    val target = table(s"silver/shop/$name")
    val first = batch(1, madeAt)
    writerOf(first).rebuild(target, first, rows, Seq(EngineColumns.SourceId), Nil) shouldBe
      a[BatchWrite.Written]
    target
  }

  private def merge(target: TableLocation, batch: SilverBatch, changes: DataFrame): Merged =
    writerOf(batch).merge(target, batch, changes, Keys) match {
      case done: Merged => done
      case other => fail(s"the batch was not merged by this write: $other")
    }

  private def read(table: TableLocation): DataFrame = spark.read.format("delta").load(table.uri)

  /** The keys of the rows that a batch wrote. */
  private def writtenBy(table: TableLocation, seq: Long): Seq[Long] =
    read(table)
      .where(col(EngineColumns.BatchSeq) === seq)
      .select("order_id")
      .collect()
      .toSeq
      .map(_.getLong(0))
      .sorted

  /**
   * The keys of the rows of a table of one column of a type that a merge applies its change to:
   * each key with the value of its row and that of its change, as text of SQL. Every change is
   * after its row, by its version of Bronze.
   */
  private def appliedOf(name: String, kind: String, pairs: Seq[(String, String)]): Seq[Long] = {
    val target = made(name, typed(kind, 1, pairs.map(_._1)))
    val second = batch(2)
    val done = merge(target, second, typed(kind, 2, pairs.map(_._2)))
    val applied = writtenBy(target, 2)
    // What the commit says that it wrote is what it applied, and it was given every change.
    (done.rows, done.rowsGiven) shouldBe ((Some(applied.size.toLong), Some(pairs.size.toLong)))
    applied
  }

  /** The row of a key of orders, with what the engine says of it. */
  private def keptOf(table: TableLocation, id: Long): Kept = {
    val row = read(table)
      .where(col("order_id") === id)
      .select(
        "amount",
        EngineColumns.SourceOrder,
        EngineColumns.BronzeVersion,
        EngineColumns.IsDeleted,
        EngineColumns.DeletedAt,
        EngineColumns.RunId,
        EngineColumns.BatchSeq
      )
      .head()
    Kept(
      row.getString(0),
      Option(row.getTimestamp(1)),
      row.getLong(2),
      row.getBoolean(3),
      Option(row.getTimestamp(4)),
      row.getString(5),
      row.getLong(6)
    )
  }

  // ---------------------------------------------------------------------------------------------
  // A change that is its row
  // ---------------------------------------------------------------------------------------------

  test("a change whose values are those of its row is given and not applied, and its row stays") {
    val target = made("same", changes(Change(1, "10", Some(At), 5), Change(2, "20", Some(At), 5)))
    val before = keptOf(target, 1)

    // An image read again, with the order of its row and a later version of Bronze; and one
    // that changes the value.
    val second = batch(2)
    val done =
      merge(target, second, changes(Change(1, "10", Some(At), 6), Change(2, "21", Some(At), 6)))

    (done.rows, done.rowsGiven) shouldBe ((Some(1L), Some(2L)))
    // The row says the batch that last changed it, and the version of Bronze of that change.
    keptOf(target, 1) shouldBe before
    keptOf(target, 2) shouldBe
      Kept("21", Some(At), 6L, deleted = false, None, second.run.toString, 2L)
  }

  test("what the engine says of a row is compared where it is of the source: order, and a mark") {
    val target = made(
      "engine-columns",
      changes(Change(1, "10", Some(At), 5), Change(2, "20", Some(At), 5))
    )

    // A later order with the same values is a change: the row takes its order.
    val second = batch(2)
    merge(target, second, changes(Change(1, "10", Some(Later), 6))).rows shouldBe Some(1L)
    keptOf(target, 1).order shouldBe Some(Later)

    // An image that says the row is deleted, with its values, marks it.
    val third = batch(3, mergedAt.plusSeconds(60))
    merge(target, third, changes(Change(2, "20", Some(At), 7, deleted = true))).rows shouldBe
      Some(1L)
    val marked = keptOf(target, 2)
    (marked.deleted, marked.deletedAt) shouldBe ((true, Some(Timestamp.from(third.writtenAt))))

    // The same image read again leaves the mark as it was, with the moment of its batch.
    merge(
      target,
      batch(4, mergedAt.plusSeconds(120)),
      changes(Change(2, "20", Some(At), 8, true))
    ).rows shouldBe Some(0L)
    keptOf(target, 2) shouldBe marked
  }

  // ---------------------------------------------------------------------------------------------
  // The values of a type
  // ---------------------------------------------------------------------------------------------

  test("a double or a float is its row where its text is: -0.0 is not 0.0, and NaN is NaN") {
    val doubles = Seq(
      "0.0" -> "'-0.0'",
      "'NaN'" -> "'NaN'",
      "1.0" -> "1.0",
      "NULL" -> "NULL",
      "NULL" -> "1.0",
      "1.0" -> "1.0000000000000002"
    )
    appliedOf("doubles", "DOUBLE", doubles) shouldBe Seq(0L, 4L, 5L)
    appliedOf("floats", "FLOAT", Seq("0.0" -> "'-0.0'", "'NaN'" -> "'NaN'")) shouldBe Seq(0L)
  }

  test("a value of any other type at the top of a row is its row where `<=>` says it is") {
    appliedOf("decimals", "DECIMAL(10, 2)", Seq("1.00" -> "1.00", "1.00" -> "1.01")) shouldBe
      Seq(1L)
    appliedOf("texts", "STRING", Seq("'a'" -> "'a'", "'a'" -> "'a '", "''" -> "NULL")) shouldBe
      Seq(1L, 2L)
    appliedOf("bytes", "BINARY", Seq("X'01'" -> "X'01'", "X'01'" -> "X'0100'")) shouldBe Seq(1L)
    appliedOf(
      "moments",
      "TIMESTAMP",
      Seq(
        "'2026-12-01 10:00:00.000001'" -> "'2026-12-01 10:00:00.000001'",
        "'2026-12-01 10:00:00.000001'" -> "'2026-12-01 10:00:00.000002'"
      )
    ) shouldBe Seq(1L)
    appliedOf(
      "days",
      "DATE",
      Seq("'2026-12-01'" -> "'2026-12-01'", "NULL" -> "'2026-12-01'")
    ) shouldBe
      Seq(1L)
    appliedOf("flags", "BOOLEAN", Seq("true" -> "true", "true" -> "false")) shouldBe Seq(1L)
    appliedOf("wholes", "BIGINT", Seq("1" -> "1", "1" -> "2")) shouldBe Seq(1L)
  }

  test("a struct and an array are their row where each value within them is, by the same rule") {
    def named(a: String, b: String): String = s"named_struct('a', $a, 'b', $b)"
    val structs = Seq(
      named("1", "1.0") -> named("1", "1.0"),
      named("1", "0.0") -> named("1", "'-0.0'"),
      "NULL" -> named("NULL", "NULL"),
      named("NULL", "'NaN'") -> named("NULL", "'NaN'"),
      named("1", "1.0") -> named("2", "1.0")
    )
    appliedOf("structs", "STRUCT<a: INT, b: DOUBLE>", structs) shouldBe Seq(1L, 2L, 4L)

    val arrays = Seq(
      "array(1.0)" -> "array(1.0)",
      "array(0.0)" -> "array(CAST('-0.0' AS DOUBLE))",
      "array(1.0)" -> "array(1.0, NULL)",
      "array(NULL)" -> "array(NULL)",
      "array()" -> "NULL",
      "array(1.0, 2.0)" -> "array(2.0, 1.0)"
    )
    appliedOf("arrays", "ARRAY<DOUBLE>", arrays) shouldBe Seq(1L, 2L, 4L, 5L)

    // Within one another, as deep as they go.
    val deep = Seq(
      "array(named_struct('x', 0.0))" -> "array(named_struct('x', CAST('-0.0' AS DOUBLE)))",
      "array(named_struct('x', 1.0))" -> "array(named_struct('x', 1.0))",
      "array(CAST(NULL AS STRUCT<x: DOUBLE>))" -> "array(named_struct('x', NULL))"
    )
    appliedOf("deep", "ARRAY<STRUCT<x: DOUBLE>>", deep) shouldBe Seq(0L, 2L)
  }

  test("a map is its row where its entries are, in their order, by the same rule") {
    val maps = Seq(
      "map('a', 1.0, 'b', 2.0)" -> "map('a', 1.0, 'b', 2.0)",
      "map('a', 1.0, 'b', 2.0)" -> "map('b', 2.0, 'a', 1.0)",
      "map('a', 0.0)" -> "map('a', CAST('-0.0' AS DOUBLE))",
      "map()" -> "NULL",
      "map('a', NULL)" -> "map('a', NULL)",
      "map('a', 1.0)" -> "map('a', 2.0)"
    )
    appliedOf("maps", "MAP<STRING, DOUBLE>", maps) shouldBe Seq(1L, 2L, 3L, 5L)

    // A map within a struct, and a struct within a map.
    val within = Seq(
      "named_struct('m', map('a', 1.0))" -> "named_struct('m', map('a', 1.0))",
      "named_struct('m', map('a', 0.0))" -> "named_struct('m', map('a', CAST('-0.0' AS DOUBLE)))"
    )
    appliedOf("map-within", "STRUCT<m: MAP<STRING, DOUBLE>>", within) shouldBe Seq(1L)
    val keyed = Seq(
      "map(named_struct('k', 1), 1)" -> "map(named_struct('k', 1), 1)",
      "map(named_struct('k', 1), 1)" -> "map(named_struct('k', 2), 1)"
    )
    appliedOf("struct-keys", "MAP<STRUCT<k: INT>, INT>", keyed) shouldBe Seq(1L)
  }

  test("a value of a type that has no such comparison is never its row") {
    val variants = Seq("parse_json('{\"a\": 1}')" -> "parse_json('{\"a\": 1}')")
    appliedOf("variants", "VARIANT", variants) shouldBe Seq(0L)
  }

  // ---------------------------------------------------------------------------------------------
  // The columns of a change that its table does not have
  // ---------------------------------------------------------------------------------------------

  test("a column that the changes add is its row where they have nothing in it") {
    val target = made("added", changes(Change(1, "10", None, 1), Change(2, "20", None, 1)))
    val noted = changes(Change(1, "10", None, 2), Change(2, "20", None, 2))
      .withColumn("note", when(col("order_id") === 2, lit("n")))

    val done = merge(target, batch(2), noted)

    // The column is added in the commit of the rows, which writes the one that has something.
    done.change.added.map(_.name) shouldBe Vector("note")
    (done.rows, done.rowsGiven) shouldBe ((Some(1L), Some(2L)))
    writtenBy(target, 2) shouldBe Seq(2L)
    read(target).columns should contain("note")
  }

  test("a field that the changes add within a struct makes their column another, in that batch") {
    val target = made("within", typed("STRUCT<a: INT>", 1, Seq("named_struct('a', 1)")))

    val done = merge(
      target,
      batch(2),
      typed("STRUCT<a: INT, b: INT>", 2, Seq("named_struct('a', 1, 'b', NULL)"))
    )

    done.change.within.added should have size 1
    writtenBy(target, 2) shouldBe Seq(0L)
  }

  // ---------------------------------------------------------------------------------------------
  // A table of very many columns
  // ---------------------------------------------------------------------------------------------

  /**
   * How many conditions the plans of a body have joined one within another, at most: by `AND`
   * as they are given, and by `OR` once Spark has turned the negation of those of a merge into
   * the negations of each. Every plan that the session runs meanwhile, as it was analysed and
   * as it was optimized: a rule of Spark that split a condition and joined its parts again one
   * after the other would have them as deep as they are many.
   */
  private def joinedWithin(body: => Unit): Int = {
    def ofAPlan(plan: LogicalPlan): Int = {
      // Of an expression: the deepest anywhere in it, and how deep it is itself joined.
      def of(expression: Expression): (Int, Int) = {
        val within = expression.children.map(of)
        val itself = expression match {
          case _: And | _: Or => 1 + within.map(_._2).max
          case _ => 0
        }
        (within.map(_._1).foldLeft(itself)(math.max), itself)
      }
      var deepest = 0
      plan.foreach(_.expressions.foreach(e => deepest = math.max(deepest, of(e)._1)))
      deepest
    }
    val deepest = new AtomicInteger(0)
    val ended = new CountDownLatch(1)
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, execution: QueryExecution, nanos: Long): Unit = {
        Seq(execution.analyzed, execution.optimizedPlan).foreach { plan =>
          deepest.accumulateAndGet(ofAPlan(plan), (a: Int, b: Int) => math.max(a, b)): Unit
        }
        if (execution.analyzed.output.exists(_.name == LastOfTheBody)) ended.countDown()
      }
      override def onFailure(name: String, execution: QueryExecution, error: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    try {
      body
      // The session tells its listeners of a query after it has ended, in their order: one
      // more, which this waits to be told of.
      spark.range(1).select(col("id").as(LastOfTheBody)).collect(): Unit
      withClue("the listener was not told of the last query: ") {
        ended.await(2, TimeUnit.MINUTES) shouldBe true
      }
    } finally spark.listenerManager.unregister(listener)
    deepest.get()
  }

  test(
    "a table of twelve hundred columns is merged, its changes compared column by column, by " +
      "a condition that is nowhere as deep as its columns are many"
  ) {
    // Found in E12, a fault of 1.0.0: the comparisons were joined one after the other, and
    // Spark walks a condition by a call for each level of it. Those of some hundreds of
    // columns ended the analysis of the merge with a StackOverflowError, or took it minutes
    // (`Conditions`; `WideTableByCommandSpec` has the merge in a process that has just started).
    val names = (1 to ManyColumns).map(n => f"c_$n%05d")
    def wide(rows: (Change, String)*): DataFrame = {
      val ofTheLast = rows.map { case (change, last) => change.id -> last }.toMap
      val last = rows.foldLeft(lit(null).cast("string")) { case (otherwise, (change, value)) =>
        when(col("order_id") === change.id, lit(value)).otherwise(otherwise)
      }
      ofTheLast should have size rows.size.toLong
      changes(rows.map(_._1): _*)
        .select(col("*") +: (names.init.map(lit("x").as(_)) :+ last.as(names.last)): _*)
    }
    val target = made(
      "wide",
      wide(
        Change(1, "10", None, 1) -> "x",
        Change(2, "20", None, 1) -> "x",
        Change(3, "30", None, 1) -> "x"
      )
    )

    val second = batch(2)
    var done = Option.empty[Merged]
    val joined = joinedWithin {
      // The first with every value of its row; the second with another in the first column of
      // the source; the third with another in the last one, which is the last compared.
      done = Some(
        merge(
          target,
          second,
          wide(
            Change(1, "10", None, 2) -> "x",
            Change(2, "21", None, 2) -> "x",
            Change(3, "30", None, 2) -> "y"
          )
        )
      )
    }

    done.map(merged => (merged.rows, merged.rowsGiven)) shouldBe Some((Some(2L), Some(3L)))
    writtenBy(target, 2) shouldBe Seq(2L, 3L)
    read(target)
      .where(col(names.last) === "y")
      .select("order_id")
      .collect()
      .map(_.getLong(0)) shouldBe
      Array(3L)
    // Twelve hundred comparisons joined two by two are eleven deep, and the condition of the
    // merge has them under one more. Joined one after the other they were twelve hundred deep.
    withClue("how deep the conditions of the plans of the merge were joined: ") {
      joined should (be >= 11 and be <= 2 * 11)
    }
  }
}

object SilverSameRowSpec {

  private val Keys: Seq[String] = Seq("order_id")

  /** As many columns as a wide table of a source has: more than Spark analysed, joined in a row. */
  private val ManyColumns = 1200

  /** The column of the query that ends what `joinedWithin` looks at. */
  private val LastOfTheBody = "last_of_the_body"

  private val At = Timestamp.from(Instant.parse("2026-11-30T08:00:00Z"))
  private val Later = Timestamp.from(Instant.parse("2026-12-01T08:00:00Z"))

  /** A change of a key: its value, the order of its source, its version of Bronze, its kind. */
  final private case class Change(
      id: Long,
      amount: String,
      order: Option[Timestamp],
      version: Long,
      deleted: Boolean = false
  )

  /** A row of a table, with what the engine says of it. */
  final private case class Kept(
      amount: String,
      order: Option[Timestamp],
      version: Long,
      deleted: Boolean,
      deletedAt: Option[Timestamp],
      run: String,
      batch: Long
  )
}
