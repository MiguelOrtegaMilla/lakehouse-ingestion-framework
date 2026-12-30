package lakehouse.ingestion.it.delta

import java.net.URI
import java.nio.file.{Files, Paths}

import scala.util.Try

import io.delta.exceptions.ConcurrentAppendException
import io.delta.tables.DeltaTable
import lakehouse.ingestion.it.logstore.{HeldCommit, RecordingLogStore}
import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.delta.actions.{
  Action,
  AddFile,
  CommitInfo,
  Metadata,
  RemoveFile,
  SetTransaction
}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.functions.{col, lit, raise_error}
import org.apache.spark.sql.{AnalysisException, DataFrame}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Delta 4.4.1 does with an overwrite of part of a table, the rows that a condition says
 * (`replaceWhere`), under a transaction: what its commit holds, when it is taken for written,
 * what it changes of the schema of the table, and what another writer at once makes of it. The
 * facts that the write of Silver that makes the rows of a source again is built on (discovery
 * §17, P10; §20), and that of one whose rows are read from the rows that it takes the place of,
 * as a rebuild that keeps what a reconciliation marked reads them (ADR-0028 §9; P10.9). And an
 * overwrite of the whole table, as the rebuild of a table that one source writes makes it,
 * which may give the table another type or another partitioning: what it keeps of what the table
 * says of itself, and what another writer at once makes of it (ADR-0028 §9, §12; P10.10); and a
 * field added within a struct by either, also within the elements of an array and the values of
 * a map (ADR-0027). And what such an overwrite reads of its table, as the rebuild of a table that
 * one source writes reads it to find a row of another source: by its transaction, when it is
 * run, and not by an overwrite that gives the table another partitioning (P10.10). And what a
 * session whose overwrites are dynamic makes of an overwrite of the whole table that does not say
 * its mode, and of one of the rows of a source (P10.12).
 *
 * These are characterisation tests, as those of `DeltaMergeContractSpec` are: they test Delta,
 * and no code of the engine is in them. Each table is one of rows of two sources, by
 * `_source_id`, which it is partitioned by, as a table of Silver that several sources write
 * (ADR-0010 §3), and the part overwritten is the partition of one; and, apart, tables that are
 * partitioned by a key alone or by nothing, where the rows of a source are in no partition of
 * their own (ADR-0028 §7, §9). An upgrade that changes one of these facts fails here, with the
 * name of the assumption that it breaks (ADR-0014, upgrade procedure).
 *
 * A write that another commits under is held at the commit of its file by `HeldCommit`.
 */
final class DeltaReplaceWhereContractSpec
    extends AnyFunSuite
    with Matchers
    with LocalSparkSuite
    with BeforeAndAfterEach {

  import DeltaReplaceWhereContractSpec._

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
  // The commit of an overwrite of the rows of a source
  // ---------------------------------------------------------------------------------------------

  test("an overwrite of the rows of a source is one commit, with its transaction") {
    val path = made("one-commit")((Orders, 1, 10), (Orders, 2, 20), (Returns, 1, 30))
    val before = filesOf(path, Orders)

    replace(path, Orders, ints((Orders, 1, 11), (Orders, 3, 33)), Some(OrdersSilver -> 1L))

    // It takes away every file of the source, adds the new ones, and names the transaction.
    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.operation shouldBe Some("WRITE")
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    commit.removed.sorted shouldBe before
    commit.added should not be empty
    (commit.added ++ commit.removed).filterNot(_.startsWith(s"$Source=$Orders/")) shouldBe empty
    rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Orders, 3, 33L), (Returns, 1, 30L))
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 1L)
    rowsAt(path, 0) shouldBe Seq((Orders, 1, 10L), (Orders, 2, 20L), (Returns, 1, 30L))
  }

  test("an overwrite whose transaction the table has is not committed, and changes no row") {
    val path = made("skipped")((Orders, 1, 10), (Returns, 1, 30))
    replace(path, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L))
    replace(path, Orders, ints((Orders, 1, 12)), Some(OrdersSilver -> 2L))
    val written = Seq((Orders, 1, 12L), (Returns, 1, 30L))
    rowsOf(path) shouldBe written

    Seq(OrdersSilver -> 2L, OrdersSilver -> 1L).foreach { transaction =>
      withClue(s"$transaction: ") {
        replace(path, Orders, ints((Orders, 9, 99)), Some(transaction))
        snapshot(path).version shouldBe 2L
        rowsOf(path) shouldBe written
      }
    }
    // The next of its sequence is, and so is one of another, of the same rows.
    replace(path, Orders, ints((Orders, 1, 13)), Some(OrdersSilver -> 3L))
    replace(path, Orders, ints((Orders, 1, 14)), Some(ReturnsSilver -> 1L))
    snapshot(path).version shouldBe 4L
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 3L, ReturnsSilver -> 1L)
  }

  test("an overwrite of no rows takes the rows of the source away, under its transaction") {
    val path = made("no-rows")((Orders, 1, 10), (Returns, 1, 30))
    val before = filesOf(path, Orders)

    replace(path, Orders, ints(), Some(OrdersSilver -> 1L))
    val emptied = lastCommit(path)
    emptied.version shouldBe 1L
    emptied.transactions shouldBe Seq(OrdersSilver -> 1L)
    (emptied.added, emptied.removed.sorted) shouldBe ((Nil, before))
    rowsOf(path) shouldBe Seq((Returns, 1, 30L))

    // Of a source of which the table has no row, it is a commit of the transaction alone.
    replace(path, Orders, ints(), Some(OrdersSilver -> 2L))
    val nothing = lastCommit(path)
    nothing.version shouldBe 2L
    nothing.transactions shouldBe Seq(OrdersSilver -> 2L)
    (nothing.added, nothing.removed) shouldBe ((Nil, Nil))
  }

  test("an overwrite of the rows of a source takes no row of another") {
    val path = made("of-another")((Orders, 1, 10), (Returns, 1, 30))

    val refusal = intercept[Exception] {
      replace(path, Orders, ints((Orders, 1, 11), (Returns, 2, 31)), Some(OrdersSilver -> 1L))
    }
    conditionOf(refusal) shouldBe Some("DELTA_REPLACE_WHERE_MISMATCH")
    snapshot(path).version shouldBe 0L
    snapshot(path).transactions shouldBe empty
  }

  test("an overwrite of the rows of a source makes the table that is not there") {
    val path = tablePath("made-by-it")
    replace(path, Orders, ints((Orders, 1, 10)), Some(OrdersSilver -> 1L))

    val commit = lastCommit(path)
    commit.version shouldBe 0L
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    snapshot(path).metadata.partitionColumns shouldBe Seq(Source)
    rowsOf(path) shouldBe Seq((Orders, 1, 10L))

    // And the rows of another source are added to it by the same kind of write.
    replace(path, Returns, ints((Returns, 1, 30)), Some(ReturnsSilver -> 1L))
    rowsOf(path) shouldBe Seq((Orders, 1, 10L), (Returns, 1, 30L))
    lastCommit(path).removed shouldBe empty
  }

  test("an overwrite of no rows makes the table that is not there, with its transaction") {
    val path = tablePath("made-of-no-rows")
    replace(path, Orders, ints(), Some(OrdersSilver -> 1L))

    // A table with the columns of the rows that were not there, and no file.
    val commit = lastCommit(path)
    commit.version shouldBe 0L
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    (commit.added, commit.removed) shouldBe ((Nil, Nil))
    snapshot(path).metadata.partitionColumns shouldBe Seq(Source)
    snapshot(path).schema.fieldNames.toSeq shouldBe Seq(Source, "id", "n")
    rowsOf(path) shouldBe empty

    // It is the table of that transaction from then on: written again it is not committed,
    // and the next one writes its rows there.
    replace(path, Orders, ints((Orders, 1, 10)), Some(OrdersSilver -> 1L))
    snapshot(path).version shouldBe 0L
    rowsOf(path) shouldBe empty
    replace(path, Orders, ints((Orders, 1, 10)), Some(OrdersSilver -> 2L))
    snapshot(path).version shouldBe 1L
    rowsOf(path) shouldBe Seq((Orders, 1, 10L))
  }

  // ---------------------------------------------------------------------------------------------
  // What an overwrite of the rows of a source changes of the schema of its table
  // ---------------------------------------------------------------------------------------------

  test("with mergeSchema, it widens a column of a table with type widening, in its commit") {
    val path = made("widened", TypeWidening -> "true")((Orders, 1, 10), (Returns, 1, 30))

    replace(
      path,
      Orders,
      longs((Orders, 1, Long.MaxValue)),
      Some(OrdersSilver -> 1L),
      "mergeSchema" -> "true"
    )

    // One commit: of the schema, of the rows, and of the transaction.
    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.metadata should have size 1
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    typeOf(path) shouldBe "BIGINT"
    // The rows of the other source are in the files that they were in, and are read as wider.
    (commit.added ++ commit.removed).filterNot(_.startsWith(s"$Source=$Orders/")) shouldBe empty
    rowsOf(path) shouldBe Seq((Orders, 1, Long.MaxValue), (Returns, 1, 30L))

    // Written again, it is not committed.
    replace(
      path,
      Orders,
      longs((Orders, 1, 1L)),
      Some(OrdersSilver -> 1L),
      "mergeSchema" -> "true"
    )
    snapshot(path).version shouldBe 1L
  }

  test("a wider type is refused of a table without type widening, and without mergeSchema") {
    val without = made("not-widened")((Orders, 1, 10), (Returns, 1, 30))
    val unwidened = intercept[Exception] {
      replace(without, Orders, longs((Orders, 1, 1L)), None, "mergeSchema" -> "true")
    }
    unwidened shouldBe an[AnalysisException]
    conditionOf(unwidened) shouldBe Some("DELTA_FAILED_TO_MERGE_FIELDS")
    conditionOf(unwidened.getCause) shouldBe Some("DELTA_MERGE_INCOMPATIBLE_DATATYPE")

    val unmerged = made("not-merged", TypeWidening -> "true")((Orders, 1, 10), (Returns, 1, 30))
    val refusal = intercept[Exception](replace(unmerged, Orders, longs((Orders, 1, 1L)), None))
    refusal shouldBe an[AnalysisException]
    conditionOf(refusal) shouldBe Some("DELTA_METADATA_MISMATCH")

    Seq(without, unmerged).foreach { path =>
      snapshot(path).version shouldBe 0L
      typeOf(path) shouldBe "INT"
    }
  }

  test("with mergeSchema, it adds the columns of its rows, with nothing in the rows of others") {
    val path = made("column-added")((Orders, 1, 10), (Returns, 1, 30))
    val rows = spark.sql(s"SELECT '$Orders' AS $Source, 1 AS id, 11 AS n, 'x' AS extra")

    replace(path, Orders, rows, Some(OrdersSilver -> 1L), "mergeSchema" -> "true")

    lastCommit(path).metadata should have size 1
    spark.read.format("delta").load(path).columns.toSeq shouldBe Seq(Source, "id", "n", "extra")
    spark.read
      .format("delta")
      .load(path)
      .select(Source, "extra")
      .collect()
      .toSeq
      .map(row => row.getString(0) -> Option(row.getString(1)))
      .sorted shouldBe Seq(Orders -> Some("x"), Returns -> None)
  }

  test("no overwrite of the rows of a source gives its table another schema") {
    // A column of another type than the one of the table, which no widening gives: only an
    // overwrite of the whole table writes it, and that of the rows of a source is not one.
    val path = made("another-schema")((Orders, 1, 10), (Returns, 1, 30))
    val rows = spark.sql(s"SELECT '$Orders' AS $Source, 1 AS id, 'eleven' AS n")

    val refusal = intercept[Exception] {
      replace(path, Orders, rows, Some(OrdersSilver -> 1L), "overwriteSchema" -> "true")
    }
    // Told to overwrite the schema, it is refused as it is without being told: for the type.
    refusal shouldBe an[AnalysisException]
    conditionOf(refusal) shouldBe Some("DELTA_FAILED_TO_MERGE_FIELDS")
    conditionOf(refusal.getCause) shouldBe Some("DELTA_MERGE_INCOMPATIBLE_DATATYPE")
    snapshot(path).version shouldBe 0L

    // The table whole is, in one commit, under its transaction.
    rows.write
      .format("delta")
      .mode("overwrite")
      .partitionBy(Source)
      .option("overwriteSchema", "true")
      .option("txnAppId", OrdersSilver)
      .option("txnVersion", 1L)
      .save(path)
    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.metadata should have size 1
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    typeOf(path) shouldBe "STRING"
    spark.read.format("delta").load(path).count() shouldBe 1L
  }

  // ---------------------------------------------------------------------------------------------
  // A table that is not partitioned by the source of its rows: by a key alone, or by nothing
  // ---------------------------------------------------------------------------------------------

  test("in a table partitioned by no source, an overwrite of the rows of one is one commit") {
    NotBySource.foreach { by =>
      withClue(s"partitioned by ${by.mkString("(", ", ", ")")}: ") {
        // One file holds rows of both sources, where the two have a row of one key.
        val path = madeBy("mixed", by)((Orders, 1, 10), (Returns, 1, 30), (Orders, 2, 20))
        val before = allFilesOf(path)

        replaceIn(path, by, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L))

        val commit = lastCommit(path)
        commit.version shouldBe 1L
        commit.transactions shouldBe Seq(OrdersSilver -> 1L)
        // The rows of the source are the ones given, and those of the other are as they were:
        // a file that held rows of both is written again without those of the source.
        rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Returns, 1, 30L))
        commit.removed.sorted shouldBe before
        snapshot(path).metadata.partitionColumns shouldBe by

        // Written again under its transaction, it is not committed.
        replaceIn(path, by, Orders, ints((Orders, 1, 99)), Some(OrdersSilver -> 1L))
        snapshot(path).version shouldBe 1L
        rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Returns, 1, 30L))
      }
    }
  }

  test("there too it takes no row of another source, and with no rows takes its own away") {
    NotBySource.foreach { by =>
      withClue(s"partitioned by ${by.mkString("(", ", ", ")")}: ") {
        val path = madeBy("held", by)((Orders, 1, 10), (Returns, 1, 30))

        val refusal = intercept[Exception] {
          replaceIn(
            path,
            by,
            Orders,
            ints((Orders, 1, 11), (Returns, 2, 31)),
            Some(OrdersSilver -> 1L)
          )
        }
        conditionOf(refusal) shouldBe Some("DELTA_REPLACE_WHERE_MISMATCH")
        snapshot(path).version shouldBe 0L
        snapshot(path).transactions shouldBe empty

        replaceIn(path, by, Orders, ints(), Some(OrdersSilver -> 1L))
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path) shouldBe Seq((Returns, 1, 30L))

        // Of a source of which the table has no row, it is a commit of the transaction alone.
        replaceIn(path, by, Orders, ints(), Some(OrdersSilver -> 2L))
        val nothing = lastCommit(path)
        nothing.version shouldBe 2L
        nothing.transactions shouldBe Seq(OrdersSilver -> 2L)
        (nothing.added, nothing.removed) shouldBe ((Nil, Nil))
      }
    }
  }

  test("and makes the table that is not there, partitioned as the write says") {
    NotBySource.foreach { by =>
      withClue(s"partitioned by ${by.mkString("(", ", ", ")")}: ") {
        count += 1
        val path = tablePath(s"made-not-by-source-$count")
        replaceIn(path, by, Orders, ints((Orders, 1, 10)), Some(OrdersSilver -> 1L))

        val commit = lastCommit(path)
        commit.version shouldBe 0L
        commit.transactions shouldBe Seq(OrdersSilver -> 1L)
        snapshot(path).metadata.partitionColumns shouldBe by
        rowsOf(path) shouldBe Seq((Orders, 1, 10L))

        replaceIn(path, by, Returns, ints((Returns, 1, 30)), Some(ReturnsSilver -> 1L))
        rowsOf(path) shouldBe Seq((Orders, 1, 10L), (Returns, 1, 30L))
      }
    }
  }

  test("there a write of another source at once fails it, and it is written again over it") {
    NotBySource.foreach { by =>
      withClue(s"partitioned by ${by.mkString("(", ", ", ")")}: ") {
        val path = madeBy("met", by)((Orders, 1, 10), (Returns, 1, 30))
        def ours(): Unit =
          replaceIn(path, by, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L))
        val outcome = under(path)(ours()) {
          ints((Returns, 2, 31)).write.format("delta").mode("append").save(path)
        }

        // The rows of a source are in no partition of their own, so the overwrite read what
        // the other wrote to: a conflict, with nothing of the overwrite committed.
        failureOf(outcome) shouldBe a[ConcurrentAppendException]
        snapshot(path).version shouldBe 1L
        snapshot(path).transactions.get(OrdersSilver) shouldBe None

        ours()
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Returns, 1, 30L), (Returns, 2, 31L))
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Two writers of one table at once
  // ---------------------------------------------------------------------------------------------

  test("an overwrite of the rows of a source is failed by no write to those of another") {
    val theirs = Seq[(String, String => Unit)](
      "an overwrite of the rows of the other" -> { path =>
        replace(path, Returns, ints((Returns, 2, 31)), Some(ReturnsSilver -> 1L))
      },
      "an append" -> { path =>
        ints((Returns, 2, 31)).write.format("delta").mode("append").save(path)
      },
      "a MERGE" -> (path => merge(path, Returns, (Returns, 2, 31)))
    )
    theirs.foreach { case (kind, write) =>
      withClue(s"under $kind: ") {
        val path = made("beside")((Orders, 1, 10), (Returns, 1, 30))
        val outcome = under(path) {
          replace(path, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L))
        }(write(path))

        outcome.isSuccess shouldBe true
        snapshot(path).version shouldBe 2L
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path).filter(_._1 == Orders) shouldBe Seq((Orders, 1, 11L))
        rowsOf(path) should contain((Returns, 2, 31L))
      }
    }
  }

  test("and fails no MERGE of another source that it commits under") {
    val path = made("under-it")((Orders, 1, 10), (Returns, 1, 30))
    val outcome = under(path)(merge(path, Returns, (Returns, 1, 31))) {
      replace(path, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L))
    }

    outcome.isSuccess shouldBe true
    rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Returns, 1, 31L))
  }

  test("a write to the rows of its source fails it") {
    val theirs = Seq[(String, String => Unit)](
      "an overwrite of them" -> { path =>
        replace(path, Orders, ints((Orders, 2, 22)), Some(ReturnsSilver -> 1L))
      },
      "an append" -> { path =>
        ints((Orders, 2, 22)).write.format("delta").mode("append").save(path)
      },
      "a MERGE" -> (path => merge(path, Orders, (Orders, 2, 22)))
    )
    theirs.foreach { case (kind, write) =>
      withClue(s"under $kind: ") {
        val path = made("same-source")((Orders, 1, 10), (Returns, 1, 30))
        def ours(): Unit = replace(path, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L))
        val outcome = under(path)(ours())(write(path))

        // By the file that the other added, also where it took away the ones that ours does.
        failureOf(outcome) shouldBe a[ConcurrentAppendException]
        snapshot(path).version shouldBe 1L
        snapshot(path).transactions.get(OrdersSilver) shouldBe None

        // Written again, it is over what the other wrote.
        ours()
        lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Returns, 1, 30L))
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // An overwrite whose rows are read from the rows that it overwrites
  // ---------------------------------------------------------------------------------------------

  test("an overwrite of the rows of a source may be made of those rows, as the table has them") {
    (Seq(Source) +: NotBySource).foreach { by =>
      withClue(s"partitioned by ${by.mkString("(", ", ", ")")}: ") {
        val path = madeBy("of-itself", by)((Orders, 1, 10), (Orders, 2, 20), (Returns, 1, 30))
        // One of its rows with another number, one left out, and one that the table had not.
        val kept = ofTheSource(path, Orders).where(col("id") === 2).withColumn("n", col("n") + 1)
        val rows = kept.unionByName(ints((Orders, 3, 33)))
        replaceIn(path, by, Orders, rows, Some(OrdersSilver -> 1L))

        // Nothing refuses a write of what is read from where it is written, and the rows are
        // read as they were before it: one commit, which takes them away and adds what it read.
        val commit = lastCommit(path)
        commit.version shouldBe 1L
        commit.operation shouldBe Some("WRITE")
        commit.transactions shouldBe Seq(OrdersSilver -> 1L)
        rowsOf(path) shouldBe Seq((Orders, 2, 21L), (Orders, 3, 33L), (Returns, 1, 30L))
        rowsAt(path, 0) shouldBe Seq((Orders, 1, 10L), (Orders, 2, 20L), (Returns, 1, 30L))
      }
    }
  }

  test("its rows are read when the overwrite is run, and not when it is said what to read") {
    val path = made("of-itself-late")((Orders, 1, 10), (Returns, 1, 30))
    val kept = ofTheSource(path, Orders)
    ints((Orders, 9, 90)).write.format("delta").mode("append").save(path)

    // A row committed between the two is one of the table, and is not lost to the overwrite.
    replace(path, Orders, kept, Some(OrdersSilver -> 1L))
    rowsOf(path) shouldBe Seq((Orders, 1, 10L), (Orders, 9, 90L), (Returns, 1, 30L))
  }

  test("what an overwrite reads of its table is read by its transaction") {
    // Rows of orders made of those of returns, which the condition of the overwrite leaves out:
    // a write to returns that it is committed under fails it, as one to its own rows does.
    val path = made("of-itself-read")((Orders, 1, 10), (Returns, 1, 30))
    def ours(): Unit = {
      val ofReturns = ofTheSource(path, Returns).withColumn(Source, lit(Orders))
      replace(path, Orders, ofReturns, Some(OrdersSilver -> 1L))
    }
    val outcome = under(path)(ours()) {
      ints((Returns, 2, 31)).write.format("delta").mode("append").save(path)
    }

    failureOf(outcome) shouldBe a[ConcurrentAppendException]
    snapshot(path).version shouldBe 1L
    snapshot(path).transactions.get(OrdersSilver) shouldBe None

    // Written again, it has the row that the other wrote among those that it reads.
    ours()
    rowsOf(path).filter(_._1 == Orders) shouldBe Seq((Orders, 1, 30L), (Orders, 2, 31L))
  }

  test("an overwrite made of the rows of its source is failed by no write to those of another") {
    val path = made("of-itself-beside")((Orders, 1, 10), (Orders, 2, 20), (Returns, 1, 30))
    val outcome = under(path) {
      val kept = ofTheSource(path, Orders).where(col("id") === 2)
      replace(path, Orders, kept, Some(OrdersSilver -> 1L))
    } {
      ints((Returns, 2, 31)).write.format("delta").mode("append").save(path)
    }

    outcome.isSuccess shouldBe true
    snapshot(path).version shouldBe 2L
    lastCommit(path).transactions shouldBe Seq(OrdersSilver -> 1L)
    rowsOf(path) shouldBe Seq((Orders, 2, 20L), (Returns, 1, 30L), (Returns, 2, 31L))
  }

  // ---------------------------------------------------------------------------------------------
  // An overwrite of the whole table, which one source writes
  // ---------------------------------------------------------------------------------------------

  test("an overwrite of the whole table with the schema of its rows keeps what the table says") {
    // A table of one source with what a table may say of itself: change data and type widening,
    // which the engine turns on; a retention, a property of no meaning to Delta and a
    // constraint, which an operator sets; a column widened; and the transaction of another.
    val path = made("whole", TypeWidening -> "true", ChangeData -> "true")(
      (Orders, 1, 10),
      (Orders, 2, 20)
    )
    spark.sql(
      s"ALTER TABLE delta.`$path` SET TBLPROPERTIES " +
        s"('$LogRetention' = 'interval 60 days', 'team' = 'silver')"
    )
    spark.sql(s"ALTER TABLE delta.`$path` ADD CONSTRAINT positive CHECK (id > 0)")
    widen(path)
    longs((Orders, 4, 40L)).write
      .format("delta")
      .mode("append")
      .option("txnAppId", OtherSequence)
      .option("txnVersion", 5L)
      .save(path)
    val before = snapshot(path)
    before.metadata.configuration shouldBe Map(
      ChangeData -> "true",
      TypeWidening -> "true",
      LogRetention -> "interval 60 days",
      "team" -> "silver",
      "delta.constraints.positive" -> "id > 0"
    )
    widenedIn(path) shouldBe true

    // Of another type, which no widening gives, and partitioned by another column.
    val rows = spark.sql(s"SELECT '$Orders' AS $Source, 1 AS id, 'eleven' AS n")
    overwrite(path, rows, Seq("id"), Some(OrdersSilver -> 1L), "overwriteSchema" -> "true")

    // One commit: of the schema, of the rows, and of the transaction.
    val commit = lastCommit(path)
    commit.version shouldBe before.version + 1
    commit.operation shouldBe Some("WRITE")
    commit.metadata should have size 1
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    commit.removed.sorted shouldBe allFilesAt(path, before.version)
    // Everything that the table said of itself is as it was, its protocol and the transactions
    // of other sequences too: nothing is lost that a rebuild would have to put back.
    val after = snapshot(path)
    after.metadata.configuration shouldBe before.metadata.configuration
    after.protocol shouldBe before.protocol
    after.transactions shouldBe before.transactions + (OrdersSilver -> 1L)
    // And it has the schema and the partitioning of the rows, with no record of a widening.
    after.metadata.partitionColumns shouldBe Seq("id")
    typeOf(path) shouldBe "STRING"
    widenedIn(path) shouldBe false
    spark.read.format("delta").load(path).count() shouldBe 1L

    // Written again, it is not committed.
    overwrite(path, rows, Seq("id"), Some(OrdersSilver -> 1L), "overwriteSchema" -> "true")
    snapshot(path).version shouldBe after.version
  }

  test("without the schema of its rows, it gives the table no other type, nor partitioning") {
    val path = made("whole-refused")((Orders, 1, 10), (Orders, 2, 20))
    val typed = spark.sql(s"SELECT '$Orders' AS $Source, 1 AS id, 'eleven' AS n")

    val retyped = intercept[Exception](overwrite(path, typed, Seq(Source), None))
    conditionOf(retyped) shouldBe Some("DELTA_FAILED_TO_MERGE_FIELDS")
    conditionOf(retyped.getCause) shouldBe Some("DELTA_MERGE_INCOMPATIBLE_DATATYPE")
    // Neither the partitioning, with mergeSchema or without.
    Seq(Nil, Seq("mergeSchema" -> "true")).foreach { options =>
      withClue(s"with $options: ") {
        val repartitioned = intercept[Exception] {
          overwrite(path, ints((Orders, 1, 11)), Seq("id"), None, options: _*)
        }
        conditionOf(repartitioned) shouldBe Some("DELTA_METADATA_MISMATCH")
      }
    }
    snapshot(path).version shouldBe 0L
    snapshot(path).metadata.partitionColumns shouldBe Seq(Source)
  }

  test("without it, a widened column keeps the record of its widening, and with it, does not") {
    val path = made("whole-widened", TypeWidening -> "true")((Orders, 1, 10))
    widen(path)

    // Of the type that the table has, the overwrite changes nothing of the schema.
    overwrite(path, longs((Orders, 1, 1L)), Seq(Source), Some(OrdersSilver -> 1L))
    widenedIn(path) shouldBe true
    lastCommit(path).metadata shouldBe empty

    // Given the schema of its rows, the record goes, and the type stays: every file of the table
    // is one of the overwrite, and of the wider type. A version of before is read as it was.
    overwrite(
      path,
      longs((Orders, 1, 2L)),
      Seq(Source),
      Some(OrdersSilver -> 2L),
      "overwriteSchema" -> "true"
    )
    typeOf(path) shouldBe "BIGINT"
    widenedIn(path) shouldBe false
    rowsAt(path, 1) shouldBe Seq((Orders, 1, 10L), (Orders, 2, Long.MaxValue))
  }

  test("a column that the rows of an overwrite of the whole table lack is kept, with nothing") {
    val lacking = spark.sql(s"SELECT '$Orders' AS $Source, 2 AS id")

    val kept = made("whole-lacking")((Orders, 1, 10))
    overwrite(kept, lacking, Seq(Source), Some(OrdersSilver -> 1L))
    snapshot(kept).schema.fieldNames.toSeq shouldBe Seq(Source, "id", "n")
    spark.read.format("delta").load(kept).select("n").collect().toSeq.map(_.isNullAt(0)) shouldBe
      Seq(true)

    // Given the schema of its rows, the table has the columns of the rows alone.
    val dropped = made("whole-dropped")((Orders, 1, 10))
    overwrite(dropped, lacking, Seq(Source), Some(OrdersSilver -> 1L), "overwriteSchema" -> "true")
    snapshot(dropped).schema.fieldNames.toSeq shouldBe Seq(Source, "id")
  }

  test("an overwrite of the whole table that does not say its mode is as the session says") {
    val path = made("whole-dynamic")((Orders, 1, 10), (Returns, 1, 30))
    dynamically {
      // It takes the place of the partitions that its rows are of, and leaves the others.
      overwrite(path, ints((Orders, 2, 20)), Seq(Source), Some(OrdersSilver -> 1L))
      rowsOf(path) shouldBe Seq((Orders, 2, 20L), (Returns, 1, 30L))
      // And it is refused the schema of its rows, another partitioning among it.
      val refused = intercept[Exception] {
        overwrite(path, ints((Orders, 3, 30)), Seq("id"), None, "overwriteSchema" -> "true")
      }
      conditionOf(refused) shouldBe Some(DynamicWithSchema)

      // Said static, it takes the place of every row, with the schema of its rows.
      overwrite(path, ints((Orders, 3, 30)), Seq("id"), None, "overwriteSchema" -> "true", Static)
      rowsOf(path) shouldBe Seq((Orders, 3, 30L))
      snapshot(path).metadata.partitionColumns shouldBe Seq("id")
      overwrite(path, ints((Orders, 4, 40)), Seq("id"), Some(OrdersSilver -> 2L), Static)
      rowsOf(path) shouldBe Seq((Orders, 4, 40L))
    }
  }

  test("an overwrite of the rows of a source takes the place of what its condition says, always") {
    // Partitioned by a key, so that the condition and the partitions of the rows say other rows:
    // dynamic, the key 1 of the other source would go, and the key 2 of this one would stay.
    val path =
      madeBy("replace-dynamic", Seq("id"))((Orders, 1, 10), (Orders, 2, 20), (Returns, 1, 30))
    dynamically(replaceIn(path, Seq("id"), Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L)))
    rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Returns, 1, 30L))
  }

  test("an overwrite of the whole table may be made of its rows, with another schema") {
    val path = made("whole-of-itself")((Orders, 1, 10), (Orders, 2, 20))
    val own = spark.read
      .format("delta")
      .load(path)
      .where(col("id") === 2)
      .withColumn("n", col("n").cast("string"))

    overwrite(path, own, Seq("id"), Some(OrdersSilver -> 1L), "overwriteSchema" -> "true")

    val commit = lastCommit(path)
    commit.version shouldBe 1L
    commit.operation shouldBe Some("WRITE")
    commit.transactions shouldBe Seq(OrdersSilver -> 1L)
    snapshot(path).metadata.partitionColumns shouldBe Seq("id")
    spark.read
      .format("delta")
      .load(path)
      .collect()
      .toSeq
      .map(row =>
        (row.getAs[String](Source), row.getAs[Int]("id"), row.getAs[String]("n"))
      ) shouldBe
      Seq((Orders, 2, "20"))
  }

  test("a write of another source committed under an overwrite of the whole table fails it") {
    Seq(Nil, Seq("overwriteSchema" -> "true")).foreach { options =>
      withClue(s"with $options: ") {
        val path = made("whole-met")((Orders, 1, 10))
        def ours(): Unit =
          overwrite(path, ints((Orders, 1, 11)), Seq(Source), Some(OrdersSilver -> 1L), options: _*)
        val outcome = under(path)(ours()) {
          ints((Returns, 2, 31)).write.format("delta").mode("append").save(path)
        }

        failureOf(outcome) shouldBe a[ConcurrentAppendException]
        snapshot(path).version shouldBe 1L
        snapshot(path).transactions.get(OrdersSilver) shouldBe None

        // Written again, over what the other wrote, it takes the rows of the other away: a table
        // is overwritten whole only where no other source has a row in it.
        ours()
        rowsOf(path) shouldBe Seq((Orders, 1, 11L))
      }
    }
  }

  /**
   * Rows of orders, with what refuses their overwrite where the table has a row of another
   * source: a read of the table, made when the overwrite is run, that raises for the first such
   * row that it finds.
   */
  private def guarded(path: String, rows: DataFrame): DataFrame = {
    val others = spark.read
      .format("delta")
      .load(path)
      .where(!(col(Source) <=> lit(Orders)))
      .limit(1)
    rows.union(others.select(rows.schema.fields.toSeq.map { field =>
      raise_error(lit(OfAnother)).cast(field.dataType).as(field.name)
    }: _*))
  }

  /** What a guarded overwrite raised, as Spark says it: its condition, and its message. */
  private def raisedIn(failure: Throwable): Option[(String, String)] =
    Iterator
      .iterate(failure)(_.getCause)
      .takeWhile(_ != null)
      .take(16)
      .collectFirst { case raised: SparkThrowable if raised.getCondition != null => raised }
      .map(raised => raised.getCondition -> raised.getMessageParameters.get("errorMessage"))

  test("what an overwrite of the whole table reads is read by its transaction, and may refuse it") {
    // Said what to read before a row of another source is committed, and run after it: the row
    // is read, and refuses it, with nothing committed.
    val late = made("guard-late")((Orders, 1, 10))
    val said = guarded(late, ints((Orders, 1, 11)))
    ints((Returns, 2, 31)).write.format("delta").mode("append").save(late)
    val refusal = intercept[Exception](overwrite(late, said, Seq(Source), Some(OrdersSilver -> 1L)))
    raisedIn(refusal) shouldBe Some("USER_RAISED_EXCEPTION" -> OfAnother)
    snapshot(late).version shouldBe 1L
    rowsOf(late) shouldBe Seq((Orders, 1, 10L), (Returns, 2, 31L))

    // A row of another source committed under it fails it, and written again it is refused: it
    // takes no row of the other away.
    val met = made("guard-met")((Orders, 1, 10))
    def ours(): Unit =
      overwrite(met, guarded(met, ints((Orders, 1, 11))), Seq(Source), Some(OrdersSilver -> 1L))
    val outcome = under(met)(ours()) {
      ints((Returns, 2, 31)).write.format("delta").mode("append").save(met)
    }
    failureOf(outcome) shouldBe a[ConcurrentAppendException]
    raisedIn(intercept[Exception](ours())) shouldBe Some("USER_RAISED_EXCEPTION" -> OfAnother)
    rowsOf(met) shouldBe Seq((Orders, 1, 10L), (Returns, 2, 31L))

    // A table of its source alone is overwritten, with the schema of the rows too: the read adds
    // no row.
    val alone = made("guard-alone")((Orders, 1, 10), (Orders, 2, 20))
    val typed = spark.sql(s"SELECT '$Orders' AS $Source, 1 AS id, 'eleven' AS n")
    overwrite(
      alone,
      guarded(alone, typed),
      Seq(Source),
      Some(OrdersSilver -> 1L),
      "overwriteSchema" -> "true"
    )
    lastCommit(alone).transactions shouldBe Seq(OrdersSilver -> 1L)
    typeOf(alone) shouldBe "STRING"
    spark.read.format("delta").load(alone).count() shouldBe 1L
  }

  test(
    "one that gives its table another partitioning cannot read it by a column of the one before"
  ) {
    // Partitioned by the source, and read by it while the overwrite gives it another partitioning:
    // Delta fails it in the plan, with nothing committed.
    val path = made("guard-repartitioned")((Orders, 1, 10))
    val refusal = intercept[Exception] {
      overwrite(
        path,
        guarded(path, ints((Orders, 1, 11))),
        Seq("id"),
        Some(OrdersSilver -> 1L),
        "overwriteSchema" -> "true"
      )
    }
    conditionOf(refusal) shouldBe Some("INTERNAL_ERROR")
    Iterator
      .iterate[Throwable](refusal)(_.getCause)
      .takeWhile(_ != null)
      .toSeq
      .last
      .getMessage should include("Only filters on partition columns [id] expected")
    snapshot(path).version shouldBe 0L

    // Read whole, by no filter, it is given the other partitioning with every row it has, of
    // every source; and a guarded overwrite of the same partitioning then reads it, and refuses.
    ints((Returns, 2, 31)).write.format("delta").mode("append").save(path)
    overwrite(
      path,
      spark.read.format("delta").load(path),
      Seq("id"),
      None,
      "overwriteSchema" -> "true"
    )
    snapshot(path).metadata.partitionColumns shouldBe Seq("id")
    rowsOf(path) shouldBe Seq((Orders, 1, 10L), (Returns, 2, 31L))
    raisedIn(intercept[Exception] {
      overwrite(path, guarded(path, ints((Orders, 1, 11))), Seq("id"), Some(OrdersSilver -> 1L))
    }) shouldBe Some("USER_RAISED_EXCEPTION" -> OfAnother)
    rowsOf(path) shouldBe Seq((Orders, 1, 10L), (Returns, 2, 31L))
  }

  // ---------------------------------------------------------------------------------------------
  // A field added within a struct
  // ---------------------------------------------------------------------------------------------

  test("with mergeSchema, it adds a field within a struct, with nothing in the rows of others") {
    def struct(source: String, fields: String): DataFrame =
      spark.sql(s"SELECT '$source' AS $Source, 1 AS id, named_struct($fields) AS s")
    def table(name: String): String = {
      count += 1
      val path = tablePath(s"$name-$count")
      struct(Orders, "'a', 'one'")
        .unionByName(struct(Returns, "'a', 'uno'"))
        .write
        .format("delta")
        .partitionBy(Source)
        .save(path)
      path
    }
    def structOf(path: String): String = snapshot(path).schema("s").dataType.sql
    val added = struct(Orders, "'a', 'one', 'b', 'x'")

    // Not told to merge the schema, it is refused, as a column added is.
    val refused = table("field-refused")
    val refusal = intercept[Exception](replace(refused, Orders, added, Some(OrdersSilver -> 1L)))
    conditionOf(refusal) shouldBe Some("DELTA_METADATA_MISMATCH")
    snapshot(refused).version shouldBe 0L

    // The rows of a source: the field is added, and the rows of the other have nothing in it.
    val merged = table("field-merged")
    replace(merged, Orders, added, Some(OrdersSilver -> 1L), "mergeSchema" -> "true")
    lastCommit(merged).metadata should have size 1
    structOf(merged) shouldBe "STRUCT<a: STRING, b: STRING>"
    spark.read
      .format("delta")
      .load(merged)
      .select(Source, "s.a", "s.b")
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getString(1), Option(row.getString(2))))
      .sorted shouldBe Seq((Orders, "one", Some("x")), (Returns, "uno", None))

    // And an overwrite of the whole table, in one commit.
    count += 1
    val whole = tablePath(s"field-whole-$count")
    struct(Orders, "'a', 'one'").write.format("delta").partitionBy(Source).save(whole)
    overwrite(whole, added, Seq(Source), Some(OrdersSilver -> 1L), "mergeSchema" -> "true")
    lastCommit(whole).metadata should have size 1
    structOf(whole) shouldBe "STRUCT<a: STRING, b: STRING>"
  }

  test("with mergeSchema, it adds a field within an array or a map, as within a struct") {
    def nested(source: String, fields: String): DataFrame =
      spark.sql(
        s"SELECT '$source' AS $Source, 1 AS id, array(named_struct($fields)) AS l, " +
          s"map('k', named_struct($fields)) AS m"
      )
    def table(name: String): String = {
      count += 1
      val path = tablePath(s"$name-$count")
      nested(Orders, "'a', 'one'")
        .unionByName(nested(Returns, "'a', 'uno'"))
        .write
        .format("delta")
        .partitionBy(Source)
        .save(path)
      path
    }
    def typesOf(path: String): Seq[String] =
      Seq("l", "m").map(snapshot(path).schema(_).dataType.sql)
    val added = nested(Orders, "'a', 'one', 'b', 'x'")
    val Merged =
      Seq("ARRAY<STRUCT<a: STRING, b: STRING>>", "MAP<STRING, STRUCT<a: STRING, b: STRING>>")

    // Not told to merge the schema, it is refused, as for a field more within a struct.
    val refused = table("nested-refused")
    val refusal = intercept[Exception](replace(refused, Orders, added, Some(OrdersSilver -> 1L)))
    conditionOf(refusal) shouldBe Some("DELTA_METADATA_MISMATCH")
    snapshot(refused).version shouldBe 0L

    // The rows of a source: the field is added, and the rows of the other have nothing in it.
    val merged = table("nested-merged")
    replace(merged, Orders, added, Some(OrdersSilver -> 1L), "mergeSchema" -> "true")
    lastCommit(merged).metadata should have size 1
    typesOf(merged) shouldBe Merged
    spark.read
      .format("delta")
      .load(merged)
      .selectExpr(Source, "l[0].a", "l[0].b", "m['k'].a", "m['k'].b")
      .collect()
      .toSeq
      .map(row => row.getString(0) -> (1 to 4).map(i => Option(row.getString(i))))
      .sortBy(_._1) shouldBe Seq(
      Orders -> Seq(Some("one"), Some("x"), Some("one"), Some("x")),
      Returns -> Seq(Some("uno"), None, Some("uno"), None)
    )

    // And an overwrite of the whole table, in one commit.
    count += 1
    val whole = tablePath(s"nested-whole-$count")
    nested(Orders, "'a', 'one'").write.format("delta").partitionBy(Source).save(whole)
    overwrite(whole, added, Seq(Source), Some(OrdersSilver -> 1L), "mergeSchema" -> "true")
    lastCommit(whole).metadata should have size 1
    typesOf(whole) shouldBe Merged
  }

  // ---------------------------------------------------------------------------------------------
  // What the commit of an overwrite says of itself, and which commit has its transaction
  // ---------------------------------------------------------------------------------------------

  test("the commit that has the transaction of an overwrite is the one that says what it says") {
    // What a rebuild of Silver says the state of its sequence by (ADR-0037 §1): the commit that
    // has the transaction of the batch says what the write was told to, and it is one commit.
    def said(batch: Long): String =
      s"""{"batch":$batch,"state":{"format":1,"after":{"watermark":"a \\"b\\" \\\\ c"}}}"""
    def held(path: String, batch: Long, before: Option[Long]): Commit = {
      val commit = lastCommit(path)
      withClue(s"the batch $batch: ") {
        commit.version shouldBe before.fold(0L)(_ + 1)
        commit.operation shouldBe Some("WRITE")
        commit.transactions shouldBe Seq(OrdersSilver -> batch)
        commit.userMetadata shouldBe Some(said(batch))
        // As the LogStore reads it (`CommitSaid`): in the first line of the commit, once.
        val first = firstLineOf(path, commit.version)
        first should startWith("{\"commitInfo\":{")
        val escaped = said(batch).replace("\\", "\\\\").replace("\"", "\\\"")
        first should include("\"userMetadata\":\"" + escaped + "\"")
        "\"userMetadata\":".r.findAllIn(first) should have size 1
      }
      commit
    }
    def version(path: String): Option[Long] = Some(snapshot(path).version)

    // Of the rows of a source: with rows, with none, and with none where the table has none.
    val shared = made("says")((Orders, 1, 10), (Returns, 1, 30))
    val saying = (batch: Long) => "userMetadata" -> said(batch)
    var before = version(shared)
    replace(shared, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L), saying(1L))
    held(shared, 1L, before).added should not be empty
    before = version(shared)
    replace(shared, Orders, ints(), Some(OrdersSilver -> 2L), saying(2L))
    held(shared, 2L, before).added shouldBe empty
    before = version(shared)
    replace(shared, Orders, ints(), Some(OrdersSilver -> 3L), saying(3L))
    val alone = held(shared, 3L, before)
    (alone.added, alone.removed) shouldBe ((Nil, Nil))

    // The one that makes its table, with rows and with none.
    count += 1
    val madeByIt = tablePath(s"says-made-$count")
    replace(madeByIt, Orders, ints((Orders, 1, 11)), Some(OrdersSilver -> 1L), saying(1L))
    held(madeByIt, 1L, None)
    count += 1
    val madeOfNone = tablePath(s"says-made-of-none-$count")
    replace(madeOfNone, Orders, ints(), Some(OrdersSilver -> 1L), saying(1L))
    held(madeOfNone, 1L, None)

    // Of the whole table: as it is, with no rows, and with the schema of its rows.
    val own = made("says-whole")((Orders, 1, 10), (Orders, 2, 20))
    before = version(own)
    overwrite(own, ints((Orders, 1, 11)), Seq(Source), Some(OrdersSilver -> 1L), Static, saying(1L))
    held(own, 1L, before)
    before = version(own)
    overwrite(own, ints(), Seq(Source), Some(OrdersSilver -> 2L), Static, saying(2L))
    held(own, 2L, before)
    before = version(own)
    val typed = spark.sql(s"SELECT '$Orders' AS $Source, 1 AS id, 'eleven' AS n")
    overwrite(
      own,
      typed,
      Seq(Source),
      Some(OrdersSilver -> 3L),
      Static,
      "overwriteSchema" -> "true",
      saying(3L)
    )
    held(own, 3L, before).metadata should have size 1
    count += 1
    val wholeMadeByIt = tablePath(s"says-whole-made-$count")
    overwrite(
      wholeMadeByIt,
      ints((Orders, 1, 11)),
      Seq(Source),
      Some(OrdersSilver -> 1L),
      Static,
      saying(1L)
    )
    held(wholeMadeByIt, 1L, None)
  }

  test("of the commits that a rebuild makes before that of its rows, none has its transaction") {
    // The rebuild of a table that its source alone writes may change the table in commits of
    // its own before it writes its rows: a property of the table, set by a statement whose
    // commit says what the session says, and another partitioning, by an overwrite of every row
    // that the table has. Neither names a transaction, and the commit of the rows alone has it:
    // the state of the sequence is said there, and in no other (ADR-0037 §1).
    val path = made("before-its-rows")((Orders, 1, 10), (Orders, 2, 20))
    val start = snapshot(path).version
    val session = spark.newSession()
    val ofTheBatch = "spark.databricks.delta.commitInfo.userMetadata"

    session.conf.set(ofTheBatch, "statistics")
    try
      session
        .sql(
          s"ALTER TABLE delta.`$path` SET TBLPROPERTIES " +
            "('delta.dataSkippingStatsColumns' = 'n')"
        )
        .collect(): Unit
    finally session.conf.unset(ofTheBatch)
    session.read
      .format("delta")
      .load(path)
      .write
      .format("delta")
      .mode("overwrite")
      .option(Static._1, Static._2)
      .partitionBy("id")
      .option("overwriteSchema", "true")
      .option("userMetadata", "partitioning")
      .save(path)
    ints((Orders, 1, 11), (Orders, 3, 33)).write
      .format("delta")
      .mode("overwrite")
      .option(Static._1, Static._2)
      .partitionBy("id")
      .option("txnAppId", OrdersSilver)
      .option("txnVersion", 1L)
      .option("userMetadata", "the rows, and the state")
      .save(path)

    val ofTheRebuild = commitsOf(path).filter(_.version > start)
    ofTheRebuild.map(_.userMetadata) shouldBe
      Seq(Some("statistics"), Some("partitioning"), Some("the rows, and the state"))
    ofTheRebuild.map(_.transactions) shouldBe Seq(Nil, Nil, Seq(OrdersSilver -> 1L))
    snapshot(path).transactions shouldBe Map(OrdersSilver -> 1L)
    snapshot(path).metadata.partitionColumns shouldBe Seq("id")
    rowsOf(path) shouldBe Seq((Orders, 1, 11L), (Orders, 3, 33L))

    // Written again from its first commit, as the run that finds the batch planned would: the
    // table has the transaction, the write of the rows is not committed, and the commits of
    // before it are not asked for, by a write that asks the table for its batch first.
    ints((Orders, 9, 99)).write
      .format("delta")
      .mode("overwrite")
      .option(Static._1, Static._2)
      .partitionBy("id")
      .option("txnAppId", OrdersSilver)
      .option("txnVersion", 1L)
      .option("userMetadata", "the rows, again")
      .save(path)
    snapshot(path).version shouldBe start + 3
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private var count = 0

  /** A table of its own with the rows given, partitioned by the source of each. */
  private def made(name: String, properties: (String, String)*)(rows: (String, Int, Int)*) = {
    count += 1
    val path = tablePath(s"$name-$count")
    ints(rows: _*).write.format("delta").partitionBy(Source).options(properties.toMap).save(path)
    path
  }

  /**
   * A table of its own with the rows given in one file, partitioned by the columns given: so
   * that, where it is partitioned by none or by a key, a file holds rows of several sources.
   */
  private def madeBy(name: String, by: Seq[String])(rows: (String, Int, Int)*): String = {
    count += 1
    val path = tablePath(s"$name-$count")
    ints(rows: _*).coalesce(1).write.format("delta").partitionBy(by: _*).save(path)
    path
  }

  /** Rows of a source, its key and a number, of 32 bits and of 64. */
  private def ints(rows: (String, Int, Int)*): DataFrame = {
    val session = spark
    import session.implicits._
    rows.toDF(Source, "id", "n")
  }

  private def longs(rows: (String, Int, Long)*): DataFrame = {
    val session = spark
    import session.implicits._
    rows.toDF(Source, "id", "n")
  }

  /**
   * An overwrite of the rows of a source by the ones given, as a write that would make the
   * table too: with its partitioning, and under a transaction if it names one.
   */
  private def replace(
      path: String,
      source: String,
      rows: DataFrame,
      transaction: Option[(String, Long)],
      options: (String, String)*
  ): Unit = {
    val writer = rows.write
      .format("delta")
      .mode("overwrite")
      .partitionBy(Source)
      .option("replaceWhere", s"$Source = '$source'")
      .options(options.toMap)
    transaction
      .fold(writer) { case (app, version) =>
        writer.option("txnAppId", app).option("txnVersion", version)
      }
      .save(path)
  }

  /** An overwrite of the rows of a source in a table partitioned by the columns given. */
  private def replaceIn(
      path: String,
      by: Seq[String],
      source: String,
      rows: DataFrame,
      transaction: Option[(String, Long)]
  ): Unit = {
    val writer = rows.write
      .format("delta")
      .mode("overwrite")
      .partitionBy(by: _*)
      .option("replaceWhere", s"$Source = '$source'")
    transaction
      .fold(writer) { case (app, version) =>
        writer.option("txnAppId", app).option("txnVersion", version)
      }
      .save(path)
  }

  /**
   * An overwrite of the whole table by the rows given, partitioned by the columns given, as the
   * rebuild of a table that one source writes would make it: under a transaction if it names one.
   */
  private def overwrite(
      path: String,
      rows: DataFrame,
      by: Seq[String],
      transaction: Option[(String, Long)],
      options: (String, String)*
  ): Unit = {
    val writer = rows.write
      .format("delta")
      .mode("overwrite")
      .partitionBy(by: _*)
      .options(options.toMap)
    transaction
      .fold(writer) { case (app, version) =>
        writer.option("txnAppId", app).option("txnVersion", version)
      }
      .save(path)
  }

  /**
   * `body`, in a session whose overwrites are dynamic, as a profile or spark-defaults.conf may
   * give every run of a platform.
   */
  private def dynamically[A](body: => A): A = {
    spark.conf.set(PartitionOverwrite, "dynamic")
    try body
    finally spark.conf.unset(PartitionOverwrite)
  }

  /** Widens the column `n` of a table with type widening, by an append of a number of 64 bits. */
  private def widen(path: String): Unit =
    longs((Orders, 2, Long.MaxValue)).write
      .format("delta")
      .mode("append")
      .option("mergeSchema", "true")
      .save(path)

  /** Whether the column `n` of a table records a widening (`delta.typeChanges`). */
  private def widenedIn(path: String): Boolean =
    snapshot(path).schema("n").metadata.contains(TypeChanges)

  /** Every file that a version of a table has. */
  private def allFilesAt(path: String, version: Long): Seq[String] =
    DeltaLog
      .forTable(spark, path)
      .getSnapshotAt(version)
      .allFiles
      .collect()
      .toSeq
      .map(_.path)
      .sorted

  /** The rows that a table has of a source, as a write that is made of them reads them. */
  private def ofTheSource(path: String, source: String): DataFrame =
    spark.read.format("delta").load(path).where(col(Source) === source)

  /** A `MERGE` of a row of a source, which names its partition in its condition. */
  private def merge(path: String, source: String, row: (String, Int, Int)): Unit = {
    val session = spark.newSession()
    DeltaTable
      .forPath(session, path)
      .as("t")
      .merge(
        ints(row).as("s"),
        s"t.$Source = s.$Source AND t.id = s.id AND t.$Source = '$source'"
      )
      .whenMatched()
      .updateAll()
      .whenNotMatched()
      .insertAll()
      .execute(): Unit
  }

  /** `ours`, held at the commit of the next version of a table while `theirs` commits. */
  private def under(path: String)(ours: => Unit)(theirs: => Unit): Try[Unit] =
    HeldCommit.under(snapshot(path).version + 1)(ours)(theirs)

  /** What a write that was to fail raised. */
  private def failureOf(outcome: Try[Unit]): Throwable =
    outcome.fold(identity, _ => fail("the write was taken"))

  private def snapshot(path: String): Snapshot = DeltaLog.forTable(spark, path).update()

  private def typeOf(path: String): String =
    spark.read.format("delta").load(path).schema("n").dataType.sql

  private def rowsOf(path: String): Seq[(String, Int, Long)] =
    numbersOf(spark.read.format("delta").load(path))

  private def rowsAt(path: String, version: Long): Seq[(String, Int, Long)] =
    numbersOf(spark.read.format("delta").option("versionAsOf", version).load(path))

  /** The files of the rows of a source that a table has now. */
  private def filesOf(path: String, source: String): Seq[String] =
    snapshot(path).allFiles
      .collect()
      .toSeq
      .map(_.path)
      .filter(_.startsWith(s"$Source=$source/"))
      .sorted

  /** Every file that a table has now. */
  private def allFilesOf(path: String): Seq[String] =
    snapshot(path).allFiles.collect().toSeq.map(_.path).sorted

  private def commitsOf(path: String): Seq[Commit] =
    DeltaLog
      .forTable(spark, path)
      .getChanges(0L)
      .toSeq
      .map { case (v, actions) => Commit(v, actions) }

  private def lastCommit(path: String): Commit = commitsOf(path).last

  /** The first line of the file of a commit, as Delta wrote it. */
  private def firstLineOf(path: String, version: Long): String =
    Files
      .readAllLines(
        Paths.get(URI.create(path)).resolve("_delta_log").resolve(f"$version%020d.json")
      )
      .get(0)
}

object DeltaReplaceWhereContractSpec {

  private val TypeWidening = "delta.enableTypeWidening"
  private val ChangeData = "delta.enableChangeDataFeed"
  private val LogRetention = "delta.logRetentionDuration"

  /** What the metadata of a column records of its widenings. */
  private val TypeChanges = "delta.typeChanges"

  /** A sequence of another writer, whose transaction the table has. */
  private val OtherSequence = "shop.other/bronze"

  /** Two sources that write one table, and the sequences of their batches of Silver. */
  private val Orders = "shop.orders"
  private val Returns = "shop.returns"
  private val OrdersSilver = "shop.orders/silver"

  /** What a guarded overwrite raises: no value of a row. */
  private val OfAnother = "the table has a row of another source"
  private val ReturnsSilver = "shop.returns/silver"

  private val Source = "_source_id"

  /** The setting of a session that an overwrite that does not say its mode follows. */
  private val PartitionOverwrite = "spark.sql.sources.partitionOverwriteMode"

  /** What an overwrite of the whole table says of its mode (`BatchWrite.inPlaceOfEveryRow`). */
  private val Static = "partitionOverwriteMode" -> "static"

  /** What refuses a dynamic overwrite that gives its table the schema of its rows. */
  private val DynamicWithSchema = "DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE"

  /** How a table that is not partitioned by the source of its rows is: by nothing, or by a key. */
  private val NotBySource: Seq[Seq[String]] = Seq(Nil, Seq("id"))

  private def numbersOf(rows: DataFrame): Seq[(String, Int, Long)] =
    rows
      .select(Source, "id", "n")
      .collect()
      .toSeq
      .map(row => (row.getString(0), row.getInt(1), row.getAs[Number](2).longValue))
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
    def metadata: Seq[Metadata] = actions.collect { case m: Metadata => m }
    def operation: Option[String] = actions.collectFirst { case c: CommitInfo => c.operation }

    /** What the commit says of itself, as the session or the writer of it told it to. */
    def userMetadata: Option[String] =
      actions.collectFirst { case c: CommitInfo => c.userMetadata }.flatten
  }
}
