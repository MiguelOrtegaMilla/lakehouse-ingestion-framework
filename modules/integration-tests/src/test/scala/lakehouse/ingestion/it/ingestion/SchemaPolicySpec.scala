package lakehouse.ingestion.it.ingestion

import io.delta.tables.DeltaTable
import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.FaultPoint
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.delta.TableShape.{TypeWideningProperty => TypeWidening}
import lakehouse.ingestion.it.support.Died
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.OptionValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField}

/**
 * The schema policy of a source through `IngestionService`, on real tables (ADR-0025): a batch
 * that its policy stops, and goes on once the policy is changed; a column of personal data that
 * its policy would rescue; and a batch whose records set apart were written before its run died,
 * replayed under another policy (§9).
 *
 * Each test ends with the ledger of the source.
 */
final class SchemaPolicySpec
    extends AnyFunSuite
    with Matchers
    with OptionValues
    with IngestionSuite {

  /** The same source, with another schema policy: as an operator changes its configuration. */
  private def withSchema(of: Source, schema: String, format: String, rejected: Option[String]) =
    fileSource(format = format, rejected = rejected, id = of.id.value, schema = Some(schema))

  private def columnsOf(of: Source): Seq[String] =
    spark.read.format("delta").load(bronze(of).uri).columns.toSeq

  /** The rows of Bronze under the columns given, by the first of them, as text. */
  private def bronzeOf(of: Source, columns: String*): Seq[Seq[String]] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select(columns.head, columns.tail: _*)
      .collect()
      .map(row => columns.indices.map(i => Option(row.getString(i)).orNull))
      .toSeq
      .sortBy(_.head)

  /** What the last commit of the Bronze table of a source says of itself. */
  private def lastCommitSays(of: Source): String =
    DeltaTable.forPath(spark, bronze(of).uri).history(1).select("userMetadata").head().getString(0)

  test("a batch that its policy refuses stays planned, and is written once the policy takes it") {
    val failing = fileSource(schema = Some("on_new_column: fail"))
    drop(failing, "a.csv", "id,name\n1,ann\n")
    ingested(launch(failing))

    drop(failing, "b.csv", "id,name,note\n2,bea,late\n")
    val refused = launch(failing) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"the new column was let through: $other")
    }
    // Named by its file (ADR-0025 §8).
    refused should include("the column note (STRING) of the file ")
    refused should include("b.csv is not in the table")
    refused should include("schema.on_new_column: fail")
    refused should include("schema.renames")
    refused should include("landing zone")
    batchOf(batchId(failing, 2)).status shouldBe BatchStatus.Planned
    tableVersion(failing) shouldBe rowsAt(failing, 1)

    // Changed by an operator, the policy is the run's, and the batch that was planned is taken.
    val adding = withSchema(failing, "on_new_column: add", "csv", rejected = None)
    val added = ingested(launch(adding))
    added.batch shouldBe batchId(failing, 2)
    // What the run says on its line (ADR-0025 §11).
    added.changed shouldBe Outcome.TableChanged(
      SchemaChange.Unchanged.copy(added = Vector(StructField("note", StringType))),
      typeWideningTurnedOn = false
    )
    columnsOf(adding).filterNot(_.startsWith("_")) shouldBe Seq("id", "name", "note")
    bronzeOf(adding, "id", "name", "note") shouldBe
      Seq(Seq("1", "ann", null), Seq("2", "bea", "late"))
    lastCommitSays(adding) should include(
      """"schema":{"added":[{"name":"note","type":"STRING"}]"""
    )
    assertLedger(adding, failing)
  }

  test("under rescue, a column that holds personal data stops its source, by its name") {
    val pii = Some("email: { pii: email }")
    val rescuing = fileSource(schema = Some("on_new_column: rescue"), columns = pii)
    drop(rescuing, "a.csv", "id,name\n1,ann\n")
    ingested(launch(rescuing))

    drop(rescuing, "b.csv", "id,name,email\n2,bea,bea@example.com\n")
    val refused = launch(rescuing) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"the column of personal data was rescued: $other")
    }
    refused should include("columns.email says that it holds personal data")
    refused should include("schema.on_new_column: add")
    refused should not include "bea@example.com"
    batchOf(batchId(rescuing, 2)).status shouldBe BatchStatus.Planned
    tableVersion(rescuing) shouldBe rowsAt(rescuing, 1)

    // Added, the column is one that a mask of Silver reaches by its name.
    val adding =
      fileSource(id = rescuing.id.value, schema = Some("on_new_column: add"), columns = pii)
    ingested(launch(adding)).batch shouldBe batchId(rescuing, 2)
    bronzeOf(adding, "id", "email", "_rescued_data") shouldBe
      Seq(Seq("1", null, null), Seq("2", "bea@example.com", null))
    assertLedger(adding, rescuing)
  }

  test(
    "a rename written in another form of Unicode than its column says so, and stops the source"
  ) {
    // The header in NFD, as some systems write the names of files; the rename in NFC, as a
    // keyboard writes it. The two are the same letters, and not the same name.
    val nfc = "ñandú"
    val nfd = "ñandú"
    def renaming(from: String, id: String) = fileSource(
      id = id,
      schema =
        Some(s"renames: ${io.circe.Json.obj(from -> io.circe.Json.fromString("nandu")).noSpaces}")
    )
    val first = renaming(nfc, newSourceId().value)
    drop(first, "a.csv", s"id,$nfd\n1,x\n")

    val refused = launch(first) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"the rename in another form was let through: $other")
    }
    refused should include(s"schema.renames has $nfc (in NFC, of 5 characters)")
    refused should include(s"the column $nfd (in NFD, of 7 characters)")
    refused should include("names are not normalized")
    batchOf(batchId(first, 1)).status shouldBe BatchStatus.Planned

    // Written as the source writes the name, the rename takes the column.
    val asWritten = renaming(nfd, first.id.value)
    ingested(launch(asWritten)).batch shouldBe batchId(first, 1)
    bronzeOf(asWritten, "id", "nandu") shouldBe Seq(Seq("1", "x"))
    assertLedger(asWritten, first)
  }

  test("a field of JSON in another case than its column of the table is written to that column") {
    // With a table, the spelling of the table is the column's (ADR-0025 §6): a batch whose
    // records have Email alone writes to email, and adds no column.
    val people = fileSource(format = "json")
    drop(people, "a.json", """{"id": "1", "email": "ann@example.com"}""" + "\n")
    ingested(launch(people))

    drop(people, "b.json", """{"id": "2", "Email": "bea@example.com"}""" + "\n")
    ingested(launch(people)).batch shouldBe batchId(people, 2)
    columnsOf(people).filterNot(_.startsWith("_")) shouldBe Seq("id", "email")
    bronzeOf(people, "id", "email") shouldBe
      Seq(Seq("1", "ann@example.com"), Seq("2", "bea@example.com"))
    lastCommitSays(people) should not include "schema"
    assertLedger(people)
  }

  test("a field of JSON in two cases, one the old name of a rename, goes to its new name once") {
    // Email in one file and email in the other are one column of the read (ADR-0025 §6). Up to
    // P9.11c the rename took email alone: a column Email had the values of both spellings, and
    // so had mail.
    val people = fileSource(format = "json", schema = Some("renames: { email: mail }"))
    drop(people, "a.json", """{"id": "1", "Email": "ann@example.com"}""" + "\n")
    drop(people, "b.json", """{"id": "2", "email": "bea@example.com"}""" + "\n")
    ingested(launch(people))

    columnsOf(people).filterNot(_.startsWith("_")) shouldBe Seq("id", "mail")
    bronzeOf(people, "id", "mail") shouldBe
      Seq(Seq("1", "ann@example.com"), Seq("2", "bea@example.com"))
    assertLedger(people)
  }

  test("a batch of CSV whose files have other headers is one batch, its columns joined by name") {
    val orders = fileSource()
    drop(orders, "a.csv", "id,name\n1,ann\n")
    ingested(launch(orders))

    // In one batch: a column more, the columns in another order, a name in another case.
    drop(orders, "b.csv", "id,name,note\n2,bea,late\n")
    drop(orders, "c.csv", "NAME,id\ncy,3\n")
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    columnsOf(orders).filterNot(_.startsWith("_")) shouldBe Seq("id", "name", "note")
    bronzeOf(orders, "id", "name", "note") shouldBe
      Seq(Seq("1", "ann", null), Seq("2", "bea", "late"), Seq("3", "cy", null))
    assertLedger(orders)
  }

  test("under fail, a file of CSV without a column of its table is refused, by its name") {
    val orders = fileSource(schema = Some("on_missing_column: fail"))
    drop(orders, "a.csv", "id,name\n1,ann\n")
    ingested(launch(orders))

    // Another file of the batch has the column: the file that does not is refused all the same.
    drop(orders, "b.csv", "id,name\n2,bea\n")
    drop(orders, "c.csv", "id\n3\n")
    val refused = launch(orders) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"a file without the column was let through: $other")
    }
    refused should include("the column name of the table is not in the file ")
    refused should include("c.csv, and the policy of the source takes no column missing")
    refused should not include "b.csv"
    batchOf(batchId(orders, 2)).status shouldBe BatchStatus.Planned
    tableVersion(orders) shouldBe rowsAt(orders, 1)

    // Under null, the batch is written, and the column of the file that lacks it has nothing.
    val padding = withSchema(orders, "on_missing_column: \"null\"", "csv", rejected = None)
    ingested(launch(padding)).batch shouldBe batchId(orders, 2)
    bronzeOf(padding, "id", "name") shouldBe
      Seq(Seq("1", "ann"), Seq("2", "bea"), Seq("3", null))
    assertLedger(padding, orders)
  }

  test("a file of no bytes is read with the files of CSV of a header, and is not named with them") {
    val failing = fileSource(schema = Some("on_new_column: fail"))
    drop(failing, "a.csv", "id,name\n1,ann\n")
    ingested(launch(failing))

    // The file of no bytes first in the plan: it has no header, and goes with the first group.
    drop(failing, "b-empty.csv", "")
    drop(failing, "c.csv", "id,name,note\n2,bea,late\n")
    val refused = launch(failing) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"the new column was let through: $other")
    }
    // What has the column is the file with it alone: the other has no column at all.
    val directory = failing.id.value.replace('.', '_')
    refused should include(s"the column note (STRING) of the file $directory/c.csv is not in")
    refused should not include "b-empty.csv"
    batchOf(batchId(failing, 2)).status shouldBe BatchStatus.Planned

    // Taken under add, the file of no bytes is taken with the batch, with no row.
    val adding = withSchema(failing, "on_new_column: add", "csv", rejected = None)
    ingested(launch(adding)).batch shouldBe batchId(failing, 2)
    bronzeOf(adding, "id", "name", "note") shouldBe
      Seq(Seq("1", "ann", null), Seq("2", "bea", "late"))
    takenOf(adding).map(_._1) shouldBe Seq("a.csv", "b-empty.csv", "c.csv")
    assertLedger(adding, failing)
  }

  test("under fail, files of CSV with no row are not refused for a column that they lack") {
    val orders = fileSource(schema = Some("on_missing_column: fail"))
    drop(orders, "a.csv", "id,name,note\n1,ann,early\n")
    ingested(launch(orders))

    // A header alone, without a column of the table, beside a file with rows that has them all:
    // no row would have nothing in it.
    drop(orders, "b.csv", "id,name\n")
    drop(orders, "c.csv", "id,name,note\n2,bea,late\n")
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    bronzeOf(orders, "id", "name", "note") shouldBe
      Seq(Seq("1", "ann", "early"), Seq("2", "bea", "late"))

    // A batch of files with no row, one of no bytes and one of a header alone: nothing to write.
    drop(orders, "d.csv", "")
    drop(orders, "e.csv", "id\n")
    ingested(launch(orders)).batch shouldBe batchId(orders, 3)
    takenOf(orders).map(_._1) shouldBe Seq("a.csv", "b.csv", "c.csv", "d.csv", "e.csv")

    // A file with a row that lacks the column is refused all the same.
    drop(orders, "f.csv", "id,name\n3,cy\n")
    launch(orders) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) =>
        message should include("the column note of the table is not in the file ")
      case other => fail(s"a file without the column was let through: $other")
    }
    assertLedger(orders)
  }

  test("under fail, a file of Parquet with no row is not refused for a column that it lacks") {
    val orders = fileSource(format = "parquet", schema = Some("on_missing_column: fail"))
    dropParquet(orders, "a.parquet", spark.sql("SELECT CAST(1 AS INT) AS id, 'ann' AS name"))
    ingested(launch(orders))

    // Its footer says no row: no row of it would have nothing in the name.
    dropParquet(orders, "b.parquet", spark.sql("SELECT CAST(9 AS INT) AS id WHERE false"))
    dropParquet(orders, "c.parquet", spark.sql("SELECT CAST(2 AS INT) AS id, 'bea' AS name"))
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    spark.read
      .format("delta")
      .load(bronze(orders).uri)
      .select("id", "name")
      .collect()
      .map(row => row.getInt(0) -> row.getString(1))
      .toSeq
      .sorted shouldBe Seq(1 -> "ann", 2 -> "bea")

    // One with a row is refused all the same.
    dropParquet(orders, "d.parquet", spark.sql("SELECT CAST(3 AS INT) AS id"))
    dropParquet(orders, "e.parquet", spark.sql("SELECT CAST(4 AS INT) AS id, 'cy' AS name"))
    launch(orders) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) =>
        message should include("the column name of the table is not in the file ")
        message should include("d.parquet")
      case other => fail(s"a file without the column was let through: $other")
    }
    assertLedger(orders)
  }

  test("a header alone with a column more is nothing to the table: not refused, nor added") {
    // Under on_new_column: fail, and under add with on_missing_column: fail. The column of a
    // file with no record is not the table's, and no file is held to it.
    Seq("on_new_column: fail", "on_missing_column: fail").foreach { schema =>
      withClue(s"$schema: ") {
        val orders = fileSource(schema = Some(schema))
        drop(orders, "a.csv", "id,name\n1,ann\n")
        ingested(launch(orders))

        drop(orders, "b.csv", "id,name,extra\n")
        drop(orders, "c.csv", "id,name\n2,bea\n")
        val done = ingested(launch(orders))
        done.batch shouldBe batchId(orders, 2)
        done.changed shouldBe Outcome.TableChanged.Nothing
        columnsOf(orders).filterNot(_.startsWith("_")) shouldBe Seq("id", "name")
        bronzeOf(orders, "id", "name") shouldBe Seq(Seq("1", "ann"), Seq("2", "bea"))
        lastCommitSays(orders) should not include "schema"
        takenOf(orders).map(_._1) shouldBe Seq("a.csv", "b.csv", "c.csv")
        assertLedger(orders)
      }
    }
  }

  /** What the table of a source says of type widening: none, if it says nothing. */
  private def typeWideningOf(of: Source): Option[String] =
    DeltaLog.forTable(spark, bronze(of).uri).update().metadata.configuration.get(TypeWidening)

  /** The ids of the table of a source, of int, in their order. */
  private def idsOf(of: Source): Seq[Int] =
    spark.read
      .format("delta")
      .load(bronze(of).uri)
      .select("id")
      .collect()
      .map(_.getInt(0))
      .toSeq
      .sorted

  test("a file of Parquet with no row, of a wider type, widens nothing and turns nothing on") {
    val orders = fileSource(format = "parquet", schema = Some("on_type_change: widen"))
    dropParquet(orders, "a.parquet", spark.sql("SELECT CAST(1 AS INT) AS id"))
    ingested(launch(orders))

    dropParquet(orders, "b.parquet", spark.sql("SELECT CAST(9 AS BIGINT) AS id WHERE false"))
    dropParquet(orders, "c.parquet", spark.sql("SELECT CAST(2 AS INT) AS id"))
    val done = ingested(launch(orders))
    done.batch shouldBe batchId(orders, 2)
    done.changed shouldBe Outcome.TableChanged.Nothing
    // The commit of the rows alone: no change of the table before it.
    (tableVersion(orders), rowsAt(orders, 2)) shouldBe ((
      rowsAt(orders, 1) + 1,
      rowsAt(orders, 1) + 1
    ))
    typeWideningOf(orders) shouldBe None
    spark.read.format("delta").load(bronze(orders).uri).schema("id").dataType shouldBe IntegerType
    idsOf(orders) shouldBe Seq(1, 2)
    assertLedger(orders)
  }

  test("a file of Parquet with no row, of a type that is not the others', stops nothing") {
    val orders = fileSource(format = "parquet")
    dropParquet(orders, "a.parquet", spark.sql("SELECT CAST(1 AS INT) AS id"))
    ingested(launch(orders))

    // A string and an int, which no read joins: the file of no row is not of the batch.
    dropParquet(orders, "b.parquet", spark.sql("SELECT 'x' AS id WHERE false"))
    dropParquet(orders, "c.parquet", spark.sql("SELECT CAST(2 AS INT) AS id"))
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)
    idsOf(orders) shouldBe Seq(1, 2)
    takenOf(orders).map(_._1) shouldBe Seq("a.parquet", "b.parquet", "c.parquet")
    assertLedger(orders)
  }

  test("a rename takes a column in another case, and its column of Bronze has nothing from then") {
    val contacts = fileSource()
    drop(contacts, "a.csv", "id,email\n1,a@x\n")
    ingested(launch(contacts))

    // A rename of the producer's first spelling takes the others, case aside: the column of the
    // table under another spelling of the old name has nothing in the rows written from then.
    val renamed = withSchema(contacts, "renames: { Email: mail }", "csv", rejected = None)
    drop(renamed, "b.csv", "id,Email\n2,b@x\n")
    drop(renamed, "c.csv", "id,email\n3,c@x\n")
    ingested(launch(renamed)).batch shouldBe batchId(contacts, 2)
    columnsOf(renamed).filterNot(_.startsWith("_")) shouldBe Seq("id", "email", "mail")
    bronzeOf(renamed, "id", "email", "mail") shouldBe
      Seq(Seq("1", "a@x", null), Seq("2", null, "b@x"), Seq("3", null, "c@x"))
    assertLedger(renamed, contacts)
  }

  /** A file of Parquet of a source, written by Spark, changed an hour ago. */
  private def dropParquet(of: Source, name: String, rows: org.apache.spark.sql.DataFrame): Unit = {
    val written = java.nio.file.Files.createTempDirectory("parquet-")
    rows.coalesce(1).write.mode("overwrite").parquet(written.toString)
    val part = java.nio.file.Files
      .list(written)
      .filter(_.toString.endsWith(".parquet"))
      .findFirst()
      .get
    val target = directoryOf(of).resolve(name)
    java.nio.file.Files.copy(part, target)
    java.nio.file.Files
      .setLastModifiedTime(target, java.nio.file.attribute.FileTime.from(anHourAgo))
    ()
  }

  test("a batch of Parquet of two types names the file of the wider type, under fail") {
    val orders = fileSource(format = "parquet", schema = Some("on_type_change: fail"))
    dropParquet(orders, "a.parquet", spark.sql("SELECT CAST(1 AS INT) AS id"))
    ingested(launch(orders))

    // An int and a long in one batch: the read has the wider, which the table refuses.
    dropParquet(orders, "b.parquet", spark.sql("SELECT CAST(9000000000 AS BIGINT) AS id"))
    dropParquet(orders, "c.parquet", spark.sql("SELECT CAST(3 AS INT) AS id"))
    val refused = launch(orders) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"the wider type was let through: $other")
    }
    refused should include("the column id is INT in the table and BIGINT in the file ")
    refused should include("b.parquet, a widening that the policy of the source does not make")

    // Under widen, the column is widened, and the files of the int are cast.
    val widening =
      fileSource(id = orders.id.value, format = "parquet", schema = Some("on_type_change: widen"))
    val widened = ingested(launch(widening))
    widened.batch shouldBe batchId(orders, 2)
    // The write turned type widening on for the table, and the run says so, with the widening.
    widened.changed shouldBe Outcome.TableChanged(
      SchemaChange.Unchanged
        .copy(widened = Vector(SchemaChange.Widening("id", IntegerType, LongType))),
      typeWideningTurnedOn = true
    )
    spark.read.format("delta").load(bronze(orders).uri).schema("id").dataType.sql shouldBe "BIGINT"
    spark.read
      .format("delta")
      .load(bronze(orders).uri)
      .select("id")
      .collect()
      .map(_.getLong(0))
      .sorted
      .toSeq shouldBe Seq(1L, 3L, 9000000000L)
    assertLedger(widening, orders)
  }

  /** A row of Parquet of `id`, and of a struct, an array of structs and a map of structs. */
  private def nested(id: Int, fields: String): org.apache.spark.sql.DataFrame =
    spark.sql(
      s"SELECT $id AS id, named_struct($fields) AS s, array(named_struct($fields)) AS l, " +
        s"map('k', named_struct($fields)) AS m"
    )

  test("a batch of Parquet whose structs have other fields is written, a field added within them") {
    val orders = fileSource(format = "parquet")
    dropParquet(orders, "a.parquet", nested(1, "'a', 1"))
    ingested(launch(orders))

    // In one batch: a file with a field more within each column, in another order, and one
    // without it.
    dropParquet(orders, "b.parquet", nested(2, "'b', 'x', 'a', 2"))
    dropParquet(orders, "c.parquet", nested(3, "'a', 3"))
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)

    val table = spark.read.format("delta").load(bronze(orders).uri)
    table.schema("s").dataType.sql shouldBe "STRUCT<a: INT, b: STRING>"
    table.schema("l").dataType.sql shouldBe "ARRAY<STRUCT<a: INT, b: STRING>>"
    table.schema("m").dataType.sql shouldBe "MAP<STRING, STRUCT<a: INT, b: STRING>>"
    table
      .selectExpr("id", "s.a", "s.b", "l[0].b", "m['k'].a", "m['k'].b")
      .orderBy("id")
      .collect()
      .map(_.toSeq)
      .toSeq shouldBe Seq(
      Seq[Any](1, 1, null, null, 1, null),
      Seq[Any](2, 2, "x", "x", 2, "x"),
      Seq[Any](3, 3, null, null, 3, null)
    )
    lastCommitSays(orders) should include(
      """"within":{"added":[{"name":"s","path":["b"],"type":"STRING"},{"name":"l","path":""" +
        """["{element}","b"],"type":"STRING"},{"name":"m","path":["{value}","b"],"type":""" +
        """"STRING"}]"""
    )
    assertLedger(orders)
  }

  test("under fail, a file of Parquet without a field that another file adds is refused, by path") {
    val orders = fileSource(format = "parquet", schema = Some("on_missing_column: fail"))
    dropParquet(orders, "a.parquet", nested(1, "'a', 1"))
    ingested(launch(orders))

    dropParquet(orders, "b.parquet", nested(2, "'a', 2, 'b', 'x'"))
    dropParquet(orders, "c.parquet", nested(3, "'a', 3"))
    val refused = launch(orders) match {
      case Outcome.Failed(_, FailureClass.Permanent, message) => message
      case other => fail(s"a file without the field was let through: $other")
    }
    refused should include("the field s.b of the file ")
    refused should include("b.parquet, which the table does not have yet, is not in the file ")
    refused should include("c.parquet, and the policy of the source takes no column missing")
    refused should include("the field l.{element}.b of the file ")
    batchOf(batchId(orders, 2)).status shouldBe BatchStatus.Planned
    tableVersion(orders) shouldBe rowsAt(orders, 1)
    assertLedger(orders)
  }

  test("under rescue, the leaves of Parquet that the table does not have go to _rescued_data") {
    val orders = fileSource(format = "parquet", schema = Some("on_new_column: rescue"))
    dropParquet(orders, "a.parquet", nested(1, "'a', 1"))
    ingested(launch(orders))

    dropParquet(orders, "b.parquet", nested(2, "'a', 2, 'x', 'p'"))
    ingested(launch(orders)).batch shouldBe batchId(orders, 2)

    val table = spark.read.format("delta").load(bronze(orders).uri)
    table.schema("s").dataType.sql shouldBe "STRUCT<a: INT>"
    table
      .selectExpr("id", "s.a", "_rescued_data")
      .orderBy("id")
      .collect()
      .map(_.toSeq)
      .toSeq shouldBe Seq(
      Seq[Any](1, 1, null),
      Seq[Any](2, 2, """{"s":{"x":"p"},"l":[{"x":"p"}],"m":{"k":{"x":"p"}}}""")
    )
    assertLedger(orders)
  }

  test("a batch whose records set apart were written is replayed under another policy (§9)") {
    // From add to rescue, and with a rename, as ADR-0025 §9 has it.
    val first = fileSource(format = "json", rejected = Some("0.5"))
    drop(first, "a.json", """{"id": "1", "customer": "ann"}""" + "\n")
    ingested(launch(first))

    // A field renamed by the producer, a field that is new, and a line that is no record. The
    // run, under the default add, dies once the quarantine of the batch is written, before its
    // rows are.
    drop(first, "b.json", """{"id": "2", "cust": "bea", "vip": "yes"}""" + "\nnot a record\n")
    intercept[Died](
      launch(first, service(hookAt(FaultPoint.AfterQuarantineWrite)(_ => throw new Died)))
    )
    expire(first)
    quarantinedOf(first) shouldBe Seq((2L, "b.json", "not a record"))

    // Under the new configuration, the field renamed is the column that Bronze has, and the new
    // one is rescued, where the policy of the first run would have added it.
    val renamed = withSchema(
      first,
      "on_new_column: rescue, renames: { cust: customer }",
      "json",
      Some("0.5")
    )
    val done = ingested(launch(renamed))
    done.batch shouldBe batchId(first, 2)

    // The quarantine is the one that was written, Bronze has the policy of the run that wrote
    // it, and what was read is what was written and what was set apart.
    quarantinedOf(renamed) shouldBe Seq((2L, "b.json", "not a record"))
    // In the order in which the records first have the fields (ADR-0025 §6).
    columnsOf(renamed).filterNot(_.startsWith("_")) shouldBe Seq("id", "customer")
    bronzeOf(renamed, "id", "customer", "_rescued_data") shouldBe
      Seq(Seq("1", "ann", null), Seq("2", "bea", """{"vip":"yes"}"""))
    lastCommitSays(renamed) should include(""""rescued":["vip"]""")
    done.counts.rowsRead shouldBe Some(2L)
    done.counts.rowsWritten shouldBe Some(1L)
    done.counts.rowsRejected shouldBe Some(1L)
    assertLedger(renamed, first)
  }
}
