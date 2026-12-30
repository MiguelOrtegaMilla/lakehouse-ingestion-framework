package lakehouse.ingestion.core.config

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.time.Instant

import scala.concurrent.duration._

import cats.syntax.all._
import lakehouse.ingestion.core.config.Read.{Obj, Result}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A source: its fields, its defaults, the rules about more than one field, and that everything
 * wrong in a file is said at once (ADR-0007, discovery §13.1).
 */
final class SourceSpec extends AnyFunSuite with Matchers with EitherValues {

  private val File = "conf/sources/test.yaml"

  private val repository: Path =
    Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(dir => Files.isDirectory(dir.resolve("conf/sources")))
      .getOrElse(fail("conf/sources was not found above the working directory"))

  private def example(name: String): Loaded[Source] = {
    val file = s"conf/sources/$name"
    val loaded = Source.load(file, new String(Files.readAllBytes(repository.resolve(file)), UTF_8))
    loaded.left.map(_.toChain.toVector.map(_.message)) shouldBe a[Right[_, _]]
    loaded.value
  }

  /** The least a JDBC source can say. */
  private val Jdbc =
    """id: sales.orders
      |connector:
      |  type: jdbc
      |  connection:
      |    url: "jdbc:postgresql://localhost:5432/sales"
      |    user: sales_ro
      |    password: { secretRef: "env:SALES_RO_PASSWORD" }
      |    tls: { mode: disable }
      |  table: public.orders
      |load: { mode: full }
      |targets:
      |  bronze: { table: bronze/sales/orders }
      |""".stripMargin

  private val Incremental = Jdbc
    .replace(
      "load: { mode: full }",
      "load: { mode: incremental, watermark: { column: updated_at } }"
    )

  private val Merged = Incremental +
    "  silver: { table: silver/sales/orders }\nkeys: [order_id]\n"

  private def errorsOf(text: String): Seq[String] =
    Source.load(File, text).left.value.toChain.toVector.map(_.message)

  private def id(name: String): SqlIdentifier = SqlIdentifier.parse(name).value

  test("the columns of a table that are read as text are names, and none unless they are said") {
    def textColumns(text: String): Vector[SqlIdentifier] =
      Source.load(File, text).value.value.connector.asInstanceOf[JdbcConnectorConfig].textColumns

    textColumns(Jdbc) shouldBe empty
    val named = Jdbc.replace(
      "  table: public.orders\n",
      "  table: public.orders\n  text_columns: [valid_to, Amount]\n"
    )
    textColumns(named) shouldBe Vector(id("valid_to"), id("Amount"))
    // As they are stored and hashed: in the order they were written, and an empty list.
    def stored(text: String) =
      Source
        .load(File, text)
        .value
        .value
        .connector
        .canonical
        .hcursor
        .downField("text_columns")
        .focus
    stored(named).map(_.noSpaces) shouldBe Some("""["valid_to","Amount"]""")
    stored(Jdbc).map(_.noSpaces) shouldBe Some("[]")

    def withColumns(columns: String): String =
      Jdbc.replace(
        "  table: public.orders\n",
        s"  table: public.orders\n  text_columns: $columns\n"
      )
    errorsOf(withColumns("valid_to")) shouldBe
      Seq(s"$File: connector.text_columns must be a list, and is text")
    errorsOf(withColumns("""["valid to", "x; DROP TABLE canary"]""")) shouldBe Seq(
      s"$File: connector.text_columns[0] has U+0020 SPACE at position 6: a name is letters of " +
        "ASCII, digits and underscores",
      s"$File: connector.text_columns[1] has ';' (U+003B) at position 2: a name is letters of " +
        "ASCII, digits and underscores"
    )
  }

  test("a column is read as text once, is the source's, and is not the watermark") {
    def withColumns(of: String, columns: String): Seq[String] =
      errorsOf(
        of.replace(
          "  table: public.orders\n",
          s"  table: public.orders\n  text_columns: $columns\n"
        )
      )

    withColumns(Jdbc, "[valid_to, amount, valid_to]") shouldBe Seq(
      s"$File: connector.text_columns[2] is valid_to again: it is connector.text_columns[0] already"
    )
    withColumns(Jdbc, "[_run_id, _Batch_Seq]") shouldBe Seq(
      s"$File: connector.text_columns[0] is _run_id, which is _run_id: a column that the " +
        "engine adds to every row, and not one of the source. A source that has a column of " +
        "that name renames it (schema.renames)",
      s"$File: connector.text_columns[1] is _Batch_Seq, which is _batch_seq, case aside: a " +
        "column that the engine adds to every row, and not one of the source. A source that " +
        "has a column of that name renames it (schema.renames)"
    )
    withColumns(Incremental, "[valid_to, updated_at]") shouldBe Seq(
      s"$File: connector.text_columns[1] is updated_at, which is load.watermark.column: a " +
        "watermark is read as the timestamp that it is, and the bounds of a batch reach the " +
        "source as times"
    )
    // Under a full load the same column is one like any other.
    Source
      .load(
        File,
        Jdbc.replace(
          "  table: public.orders\n",
          "  table: public.orders\n  text_columns: [updated_at]\n"
        )
      )
      .isRight shouldBe true
    // A name is the source's, with its case: under another it is another column, which a
    // table may have beside one that is read as text, or beside its watermark.
    Seq(Jdbc -> "[valid_to, Valid_To]", Incremental -> "[Updated_At]").foreach {
      case (of, columns) =>
        withClue(s"$columns: ") {
          Source
            .load(
              File,
              of.replace(
                "  table: public.orders\n",
                s"  table: public.orders\n  text_columns: $columns\n"
              )
            )
            .isRight shouldBe true
        }
    }
  }

  test("the example of a JDBC source is valid, and is read as it says") {
    val Loaded(source, warnings) = example("sales.orders.yaml")

    warnings shouldBe empty
    source.id.value shouldBe "sales.orders"
    source.enabled shouldBe true
    source.owner shouldBe Some("team-sales")
    val connector = source.connector.asInstanceOf[JdbcConnectorConfig]
    connector.kind shouldBe "jdbc"
    connector.table.toString shouldBe "public.orders"
    connector.connection.user shouldBe id("sales_ro")
    connector.connection.password shouldBe SecretRef.Env("SALES_RO_PASSWORD")
    source.load shouldBe Load.Incremental(
      Load.Watermark(
        id("updated_at"),
        lookback = Duration.Zero,
        safetyMargin = 1.minute,
        start = Some(Instant.parse("2026-01-01T00:00:00Z"))
      ),
      Some(28.days)
    )
    connector.connection.timeouts shouldBe Timeouts(connect = 5.seconds, statement = 30.minutes)
    source.keys shouldBe Vector(id("order_id"))
    source.deletes shouldBe Some(Deletes.KeyReconciliation)
    source.schema shouldBe SchemaPolicy.Default
    source.columns.toMap shouldBe
      Map("customer_email" -> ColumnSpec(Some("email"), Some(ColumnSpec.Mask.Hmac)))
    source.quality shouldBe Quality(0.01)
    source.targets.bronze.table.value shouldBe "bronze/sales/orders"
    source.targets.silver.map(_.table.value) shouldBe Some("silver/sales/orders")
    source.targets.silver.map(_.partitionBy) shouldBe Some(Vector(id("_source_id")))
    source.freshnessSla shouldBe Some(2.hours)
  }

  test("a source loaded by a watermark makes a moment into its watermark; any other has none") {
    val january = Instant.parse("2026-01-01T00:00:00Z")
    val incremental = example("sales.orders.yaml").value
    val reset = JdbcConnector.watermarkAt(incremental.load).getOrElse(fail("it has none"))
    reset(Instant.parse("2026-03-01T00:00:00Z")).value.noSpaces shouldBe
      """{"version":1,"value":"2026-03-01T00:00:00Z"}"""
    // Its start, 2026-01-01, bounds it.
    reset(january).value.noSpaces should include("2026-01-01T00:00:00Z")
    reset(january.minusSeconds(1)).left.value should include("is before load.watermark.start")

    JdbcConnector.watermarkAt(Load.Full) shouldBe None
    FileConnector.watermarkAt(example("sales.returns.yaml").value.load) shouldBe None
  }

  test("the example of a file source is valid, with the defaults for what it leaves out") {
    val Loaded(source, warnings) = example("sales.returns.yaml")

    warnings shouldBe empty
    val connector = source.connector.asInstanceOf[FileConnectorConfig]
    connector.path.value shouldBe "sales/returns"
    connector.format shouldBe FileConnectorConfig.Format.Csv
    connector.pattern.map(_.value) shouldBe Some("returns-*.csv")
    connector.minFileAge shouldBe 1.minute
    connector.maxFilesPerBatch shouldBe 1000
    source.load shouldBe Load.NewFiles
    source.enabled shouldBe true
    source.keys shouldBe empty
    source.deletes shouldBe None
    source.schema shouldBe SchemaPolicy.Default
    source.columns shouldBe empty
    source.quality shouldBe Quality(0.0)
    source.targets.silver shouldBe None
    source.freshnessSla shouldBe None
  }

  test("everything wrong in a file is said at once, each with its field") {
    val text =
      """id: Sales.Orders
        |enabled: yes
        |connector:
        |  type: jdbc
        |  connection:
        |    url: "jdbc:postgresql://localhost:5432/sales?password=hunter2"
        |    user: sales_ro
        |    password: hunter2
        |    tls: { mode: disable }
        |  table: "public.orders; DROP TABLE orders"
        |  fetch_size: 1000
        |load:
        |  mode: incremental
        |  watermak: { column: updated_at }
        |keys: [order_id, "order id", order_id]
        |deletes: { strategy: cdc }
        |schema: { on_new_column: ignore, on_missing_column: null, on_type_change: widen }
        |columns:
        |  customer_email: { pii: Email Address, silver: { mask: sha1 } }
        |  "customer name": { pii: name }
        |quality: { max_rejected_ratio: 5 }
        |targets:
        |  bronze: { table: /lake/bronze/orders }
        |  silver: { table: silver/../../orders, partition_by: source }
        |freshness_sla: 2
        |""".stripMargin

    errorsOf(text) shouldBe Seq(
      s"$File: id must be words of lower-case letters, digits and underscores, each starting with a letter and joined by dots, as sales.orders",
      s"$File: enabled must be true or false, and is text",
      s"$File: connector.connection.url has parameters: a URL is jdbc:postgresql://host:port/database and nothing more. TLS and timeouts are fields of their own, and a password is a reference",
      s"""$File: connector.connection.password must be a reference to a secret, as { secretRef: "env:NAME" } or { secretRef: "file:/run/secrets/name" }, and never the secret itself""",
      s"$File: connector.table has a table name that has ';' (U+003B) at position 7: a name is letters of ASCII, digits and underscores",
      s"$File: connector.fetch_size is not a field that is known here",
      s"$File: load.watermark is missing: an incremental load goes by a column that only grows",
      s"$File: load.watermak is not a field that is known here: did you mean 'watermark'?",
      s"$File: keys[1] has U+0020 SPACE at position 6: a name is letters of ASCII, digits and underscores",
      s"$File: deletes.strategy must be one of key_reconciliation, deleted_flag",
      s"$File: schema.on_new_column must be one of add, rescue, fail",
      s"$File: columns.customer_email.pii must be a word of lower-case letters, digits and underscores, as email or national_id",
      s"$File: columns.customer_email.silver.mask must be one of hmac, redact",
      s"$File: columns.customer\\u0020name is under a name that has U+0020 SPACE at position 9: a name is letters of ASCII, digits and underscores",
      s"$File: quality.max_rejected_ratio must be between 0 and 1",
      s"$File: targets.bronze.table is absolute: it must be relative to its root",
      s"$File: targets.silver.table has the segment '..': a path does not climb out of its root",
      s"$File: targets.silver.partition_by must be a list, and is text",
      s"$File: freshness_sla has no unit: write it as 500ms, 30s, 10m, 2h or 7d"
    )
    errorsOf(text).foreach(_ should not include "hunter2")
  }

  test("an incremental load has a watermark, and no other load has one") {
    errorsOf(Jdbc.replace("mode: full", "mode: incremental")) shouldBe
      Seq(s"$File: load.watermark is missing: an incremental load goes by a column that only grows")
    errorsOf(
      Jdbc.replace(
        "mode: full",
        "mode: full, watermark: { column: updated_at }, max_batch_range: 1d"
      )
    ) shouldBe Seq(
      s"$File: load.watermark is for mode incremental alone, and mode is full",
      s"$File: load.max_batch_range is for mode incremental alone, and mode is full"
    )

    val watermark = Source.load(File, Incremental).value.value.load
    watermark shouldBe Load.Incremental(
      Load.Watermark(id("updated_at"), Duration.Zero, Duration.Zero, start = None),
      None
    )
  }

  test("a watermark starts at a moment with its zone, kept to the microsecond, in UTC") {
    def startOf(text: String): Option[Instant] =
      Source
        .load(File, Incremental.replace("column: updated_at", s"column: updated_at, start: $text"))
        .value
        .value
        .load match {
        case Load.Incremental(watermark, _) => watermark.start
        case other => fail(s"not incremental: $other")
      }

    startOf("2026-01-01T00:00:00Z") shouldBe Some(Instant.parse("2026-01-01T00:00:00Z"))
    // Quoted or not, it is text, and an offset is the moment it says.
    startOf("\"2026-01-01T01:00:00+01:00\"") shouldBe Some(Instant.parse("2026-01-01T00:00:00Z"))
    startOf("2026-01-01T00:00:00.123456-03:00") shouldBe
      Some(Instant.parse("2026-01-01T03:00:00.123456Z"))

    def errorOf(text: String): Seq[String] =
      errorsOf(Incremental.replace("column: updated_at", s"column: updated_at, start: $text"))
    errorOf("\"2026-01-01T00:00:00\"") shouldBe Seq(
      s"$File: load.watermark.start has no zone: write it with Z or an offset, as " +
        "2026-01-01T00:00:00Z. Without one it would be read in the zone of whichever machine " +
        "reads it"
    )
    errorOf("2026-01-01") shouldBe Seq(
      s"$File: load.watermark.start is a date alone: write a moment, with its zone, as " +
        "2026-01-01T00:00:00Z"
    )
    errorOf("2026-01-01T00:00:00.1234567Z") shouldBe Seq(
      s"$File: load.watermark.start has more than six digits after the second: PostgreSQL " +
        "keeps a timestamp to the microsecond, and rounds the rest"
    )
    errorOf("2026") shouldBe Seq(s"$File: load.watermark.start must be text, and is a number")
  }

  test("a watermark that loses the rows of transactions still open is warned of") {
    def warningsOf(text: String): Seq[String] =
      Source.load(File, text).value.warnings.map(_.message)
    val lost =
      s"$File: load.watermark has safety_margin and lookback both at 0s: a row whose " +
        "transaction commits after the window that holds its time was read is never " +
        "ingested. safety_margin longer than the longest transaction that writes the table " +
        "loses none"

    warningsOf(Incremental) shouldBe Seq(lost)
    warningsOf(
      Incremental.replace(
        "column: updated_at",
        "column: updated_at, safety_margin: 0s, lookback: 0s"
      )
    ) shouldBe
      Seq(lost)
    warningsOf(
      Incremental.replace("column: updated_at", "column: updated_at, safety_margin: 1m")
    ) shouldBe
      empty
    // A lookback reads the rows again, which loses none of them either.
    warningsOf(
      Incremental.replace("column: updated_at", "column: updated_at, lookback: 10m")
    ) shouldBe
      empty
    // A full load has no watermark to lose rows by.
    warningsOf(Jdbc) shouldBe empty
  }

  test("a cut of batches that the first batch does not have is warned of") {
    def warningsOf(watermark: String, range: String): Seq[String] =
      Source
        .load(
          File,
          Incremental.replace(
            "watermark: { column: updated_at } }",
            s"watermark: { column: updated_at, safety_margin: 1m$watermark }$range }"
          )
        )
        .value
        .warnings
        .map(_.message)

    warningsOf("", ", max_batch_range: 7d") shouldBe Seq(
      s"$File: load.max_batch_range is set, and load.watermark.start is not: the first batch " +
        "reads the whole table up to the present in one statement, however long its history " +
        "is. max_batch_range cuts the batches after it, counted from the watermark"
    )
    warningsOf(", start: 2026-01-01T00:00:00Z", ", max_batch_range: 7d") shouldBe empty
    warningsOf("", "") shouldBe empty
    warningsOf(", start: 2026-01-01T00:00:00Z", "") shouldBe empty
  }

  test("a statement of a source may run 30m, and one of the control plane 10s, unless they say") {
    def timeoutsOf(text: String): Timeouts =
      Source.load(File, text).value.value.connector match {
        case jdbc: JdbcConnectorConfig => jdbc.connection.timeouts
        case other => fail(s"not jdbc: $other")
      }
    def withTimeouts(timeouts: String): String =
      Jdbc.replace("tls: { mode: disable }", s"tls: { mode: disable }\n    timeouts: $timeouts")

    timeoutsOf(Jdbc) shouldBe Timeouts(connect = 5.seconds, statement = 30.minutes)
    timeoutsOf(withTimeouts("{ connect: 2s }")) shouldBe
      Timeouts(connect = 2.seconds, statement = 30.minutes)
    timeoutsOf(withTimeouts("{ statement: 1h }")) shouldBe
      Timeouts(connect = 5.seconds, statement = 1.hour)
    errorsOf(withTimeouts("{ statement: 2h }")) shouldBe Seq(
      s"$File: connector.connection.timeouts.statement is 2h, and the longest it may be is 1h"
    )
    Timeouts.Default shouldBe Timeouts(connect = 5.seconds, statement = 10.seconds)
  }

  test("a kind of connector loads in its own ways") {
    errorsOf(Jdbc.replace("mode: full", "mode: new_files")) shouldBe
      Seq(
        s"$File: load.mode is new_files, and a connector of type jdbc loads by full or incremental"
      )

    val files =
      """id: sales.returns
        |connector: { type: file, path: sales/returns, format: csv }
        |load: { mode: full }
        |targets: { bronze: { table: bronze/sales/returns } }
        |""".stripMargin
    errorsOf(files) shouldBe
      Seq(s"$File: load.mode is full, and a connector of type file loads by new_files")
    Source.load(File, files.replace("mode: full", "mode: new_files")).isRight shouldBe true
  }

  test("a connector of a type that nobody registered is refused, with those that are") {
    errorsOf(Jdbc.replace("type: jdbc", "type: jdbs")) shouldBe
      Seq(s"$File: connector.type must be one of jdbc, file: did you mean 'jdbc'?")
    errorsOf(Jdbc.replace("  type: jdbc\n", "")) shouldBe Seq(s"$File: connector.type is missing")
  }

  test("a new kind of connector reads its own section, and the model of a source does not change") {
    final case class RestConfig(endpoint: String, pageSize: Int) extends ConnectorConfig {
      override def kind: String = "rest"
      override def canonical: io.circe.Json = io.circe.Json
        .obj(
          "endpoint" -> io.circe.Json.fromString(endpoint),
          "page_size" -> io.circe.Json.fromInt(pageSize)
        )
      override def origin: Seq[String] = Seq("endpoint")
    }
    object Rest extends ConnectorKind {
      override val name: String = "rest"
      override val loads: Set[Load.Mode] = Set(Load.Mode.Full)
      override def read(section: Obj): Result[ConnectorConfig] =
        (
          section.required("endpoint")(_.string),
          section.orElse("page_size", "100")(_.scalarText).map(_.toInt)
        ).mapN(RestConfig.apply)
    }
    val text =
      """id: crm.contacts
        |connector: { type: rest, endpoint: "https://crm.example/contacts", page_size: 50 }
        |load: { mode: full }
        |targets: { bronze: { table: bronze/crm/contacts } }
        |""".stripMargin

    val source = Source.load(File, text, ConnectorKind.BuiltIn :+ Rest).value.value
    source.connector shouldBe RestConfig("https://crm.example/contacts", 50)

    // Its fields are its own: a mistake in them is found as any other.
    Source
      .load(File, text.replace("page_size", "pagesize"), ConnectorKind.BuiltIn :+ Rest)
      .left
      .value
      .toChain
      .toVector
      .map(_.message) shouldBe Seq(
      s"$File: connector.pagesize is not a field that is known here: did you mean 'page_size'?"
    )
    // And without the kind, the type is one that nobody knows.
    errorsOf(text) shouldBe Seq(s"$File: connector.type must be one of jdbc, file")
  }

  test("Silver needs keys, a table of its own, and each key once") {
    errorsOf(Incremental + "  silver: { table: silver/sales/orders }\n") shouldBe Seq(
      s"$File: keys is empty, and targets.silver needs the columns that tell one row from another to merge by"
    )
    errorsOf(Merged.replace("silver/sales/orders", "bronze/sales/orders")).head should
      startWith(s"$File: targets.silver.table is the Bronze table, or inside it, or around it")
    errorsOf(Merged.replace("silver/sales/orders", "bronze/sales/orders/silver")) should have size 1
    errorsOf(Merged.replace("silver/sales/orders", "bronze/sales")) should have size 1
    Source
      .load(File, Merged.replace("silver/sales/orders", "bronze/sales/orders2"))
      .isRight shouldBe true

    errorsOf(Merged.replace("keys: [order_id]", "keys: [order_id, line, order_id]")) shouldBe
      Seq(s"$File: keys[2] is order_id again: it is keys[0] already")
    errorsOf(
      Merged.replace("silver/sales/orders }", "silver/sales/orders, partition_by: [day, day] }")
    ) shouldBe
      Seq(
        s"$File: targets.silver.partition_by[1] is day again: it is targets.silver.partition_by[0] already"
      )
  }

  test("how deletes are found goes with the load and with Silver") {
    val reconciled = Merged + "deletes: { strategy: key_reconciliation }\n"
    Source.load(File, reconciled).value.value.deletes shouldBe Some(Deletes.KeyReconciliation)

    val flagged = Merged + "deletes: { strategy: deleted_flag, column: is_deleted }\n"
    Source.load(File, flagged).value.value.deletes shouldBe Some(
      Deletes.DeletedFlag(id("is_deleted"))
    )

    errorsOf(Merged + "deletes: { strategy: deleted_flag }\n") shouldBe
      Seq(
        s"$File: deletes.column is missing: deleted_flag needs the column that marks a deleted row"
      )
    errorsOf(Merged + "deletes: { strategy: key_reconciliation, column: is_deleted }\n") shouldBe
      Seq(s"$File: deletes.column is for the strategy deleted_flag alone")
    // A full load sees what is gone by itself.
    val full = Jdbc + "  silver: { table: silver/sales/orders }\nkeys: [order_id]\n"
    errorsOf(full + "deletes: { strategy: key_reconciliation }\n") shouldBe Seq(
      s"$File: deletes.strategy is key_reconciliation, which is for incremental loads, and load.mode is full"
    )
    errorsOf(Incremental + "deletes: { strategy: deleted_flag, column: is_deleted }\n") shouldBe
      Seq(
        s"$File: deletes is set, and there is no targets.silver: deletes are marked in Silver (ADR-0009)"
      )
  }

  test("the policy for a schema that changed has defaults, and null must be quoted to be one") {
    def policy(text: String): SchemaPolicy = Source.load(File, Jdbc + text).value.value.schema
    import SchemaPolicy._

    policy("") shouldBe SchemaPolicy.Default
    policy(
      "schema: { on_new_column: rescue, on_missing_column: fail, on_type_change: widen }\n"
    ) shouldBe
      SchemaPolicy(
        OnNewColumn.Rescue,
        OnMissingColumn.Fail,
        OnTypeChange.Widen,
        scala.collection.immutable.SortedMap.empty
      )
    policy(
      "schema: { on_missing_column: \"null\" }\n"
    ).onMissingColumn shouldBe OnMissingColumn.Null
    // Without quotes it is no value: the default is taken, which is the same here.
    policy("schema: { on_missing_column: null }\n").onMissingColumn shouldBe OnMissingColumn.Null

    policy("schema: { renames: { cust_mail: customer_email } }\n").renames.toMap shouldBe
      Map("cust_mail" -> id("customer_email"))
    // The old name is the source's, and may hold a space; the new one is a name of Bronze.
    errorsOf(Jdbc + "schema: { renames: { \"cust mail\": \"customer-email\" } }\n") shouldBe Seq(
      s"$File: schema.renames.cust\\u0020mail has '-' (U+002D) at position 9: a name is letters of ASCII, digits and underscores"
    )
  }

  /** A source whose renames are these, written as JSON, which YAML 1.2 takes. */
  private def renamed(renames: (String, String)*): String =
    Jdbc + s"schema: { renames: ${io.circe.Json
        .obj(renames.map { case (old, to) =>
          old -> io.circe.Json.fromString(to)
        }: _*)
        .noSpaces} }\n"

  test("the old name of a rename is the column as the source writes it, whatever it holds") {
    // The names of the tests of injection of P6, the characters that a table of Delta cannot
    // have, a name of the engine's, one name in two forms of Unicode, and the longest name.
    val names = Seq(
      "cust mail",
      "a\"b",
      "it's",
      "t`ick",
      "a.b",
      "x--y",
      "p/*q",
      "'; DROP TABLE canary; --",
      "ñandú",
      "n\u0303andu\u0301",
      "a|b",
      "a\\b",
      "a=b, (c); {d}",
      "tab\there",
      "line\nfeed",
      "carriage\rreturn",
      "_run_id",
      "x" * SchemaPolicy.MaxNameOfTheSource
    )
    val renames = names.zipWithIndex.map { case (name, i) => name -> s"c$i" }
    Source.load(File, renamed(renames: _*)).value.value.schema.renames.toMap shouldBe
      renames.map { case (name, to) => name -> id(to) }.toMap
  }

  test("the old name of a rename has nothing that is not written, but a tab and line breaks") {
    def refused(name: String): Seq[String] = errorsOf(renamed(name -> "c"))
    refused("") shouldBe Seq(s"$File: schema.renames. is under a name that is empty")
    // A NUL, which the snapshot of a configuration cannot keep, an escape of a terminal, a
    // space of no width, a bidi override, a separator of lines: in the path, each is shown by
    // its code, as every character that ASCII does not print.
    Seq(
      "a\u0000b" -> "U+0000",
      "a\u001b[2Jb" -> "U+001B",
      "a\u200bb" -> "U+200B",
      "a\u202eb" -> "U+202E",
      "a\u2028b" -> "U+2028"
    ).foreach { case (name, code) =>
      withClue(code) {
        val said = refused(name)
        said should have size 1
        said.head should startWith(s"$File: schema.renames.a\\u${code.drop(2)}")
        said.head should include(s"is under a name that has $code")
        said.head should endWith(
          "at position 2: a name of a column of the source may have a tab, a line feed or a " +
            "carriage return, and no other character that is not written"
        )
      }
    }
    val long = "x" * (SchemaPolicy.MaxNameOfTheSource + 1)
    refused(long) shouldBe Seq(
      s"$File: schema.renames.$long is under a name of 256 characters, and a name of a column " +
        "of the source is 255 at most"
    )
  }

  test("a column is renamed once: the name that a rename gives is the old name of none") {
    errorsOf(Jdbc + "schema: { renames: { a: b, b: c } }\n") shouldBe Seq(
      s"$File: schema.renames.a gives the name b, which is the old name of another rename " +
        "(schema.renames.b): a column is renamed once, and a name that a rename gives is not " +
        "renamed again"
    )
    errorsOf(Jdbc + "schema: { renames: { a: a } }\n") shouldBe
      Seq(s"$File: schema.renames.a gives the column the name that it has")
    // Case aside, as a rename is matched: B would be renamed again by the rename of b.
    errorsOf(Jdbc + "schema: { renames: { a: B, b: c } }\n") shouldBe Seq(
      s"$File: schema.renames.a gives the name B, which is, case aside, the old name of another " +
        "rename (schema.renames.b): a column is renamed once, and a name that a rename gives is " +
        "not renamed again"
    )
    // A name in another case than the column's own is a name in Bronze, and no other rename's.
    Source
      .load(File, Jdbc + "schema: { renames: { Email: email } }\n")
      .value
      .value
      .schema
      .renames
      .toMap shouldBe Map("Email" -> id("email"))
    // Two old names may be one column of Bronze; a swap is two renames to new names.
    Source
      .load(File, Jdbc + "schema: { renames: { a: x, b: x, c: d } }\n")
      .value
      .value
      .schema
      .renames
      .toMap shouldBe Map("a" -> id("x"), "b" -> id("x"), "c" -> id("d"))
  }

  test("a column of personal data renamed keeps a declaration under its name in Bronze") {
    // columns names a column by its name in Bronze: the values of email go to contact.
    errorsOf(Jdbc + "columns: { email: { pii: email } }\nschema: { renames: { email: contact } }\n")
      .shouldBe(
        Seq(
          s"$File: schema.renames.email gives contact to a column that columns.email says " +
            "holds personal data or is masked, and columns does not say so of contact: its " +
            "values would be where no mask of a column reaches them. columns.contact says what " +
            "columns.email says"
        )
      )
    Source
      .load(
        File,
        Jdbc + "columns: { email: { pii: email }, contact: { pii: email } }\n" +
          "schema: { renames: { email: contact } }\n"
      )
      .isRight shouldBe true
    // A column that columns says nothing to hide of follows no rule.
    Source
      .load(File, Jdbc + "columns: { nick: {} }\nschema: { renames: { nick: alias } }\n")
      .isRight shouldBe true
  }

  test("a column of personal data is found in columns case aside, under its old name and its new") {
    // As the decision and Delta tell columns apart: columns.email is said of the column Email,
    // whose values the rename gives mail, which columns says nothing of.
    errorsOf(Jdbc + "columns: { email: { pii: email } }\nschema: { renames: { Email: mail } }\n")
      .shouldBe(
        Seq(
          s"$File: schema.renames.Email gives mail to a column that columns.email says holds " +
            "personal data or is masked, and columns does not say so of mail: its values would " +
            "be where no mask of a column reaches them. columns.mail says what columns.email says"
        )
      )
    // Said of the new name in another case, it is said of the column there.
    Source
      .load(
        File,
        Jdbc + "columns: { email: { pii: email }, Mail: { pii: email } }\n" +
          "schema: { renames: { Email: mail } }\n"
      )
      .isRight shouldBe true
  }

  test("a quarantine keeps a record for a week, or for what its source says, and never for ever") {
    // ADR-0035: a record that was rejected is kept as it came, and goes by its age.
    def policyOf(text: String): QuarantinePolicy = Source.load(File, text).value.value.quarantine
    policyOf(Jdbc) shouldBe QuarantinePolicy(7.days)
    policyOf(Jdbc) shouldBe QuarantinePolicy.Default
    policyOf(Jdbc + "quarantine: {}\n") shouldBe QuarantinePolicy.Default
    policyOf(Jdbc + "quarantine: { retention: 36h }\n") shouldBe QuarantinePolicy(36.hours)

    errorsOf(Jdbc + "quarantine: { retention: 0s }\n").map(_.take(File.length + 23)) shouldBe
      Seq(s"$File: quarantine.retention ")
    errorsOf(Jdbc + "quarantine: { retention: forever }\n").map(_.take(File.length + 23)) shouldBe
      Seq(s"$File: quarantine.retention ")
    errorsOf(Jdbc + "quarantine: { retention: 7d, keep: all }\n") shouldBe
      Seq(s"$File: quarantine.keep is not a field that is known here")
    an[IllegalArgumentException] should be thrownBy QuarantinePolicy(Duration.Zero)
  }

  test("a column keeps statistics where its source says so, and none of a person does") {
    // ADR-0035: said by whoever owns the source, of a column that is of no person.
    columnsOf(Jdbc + "columns:\n  amount: { statistics: true }\n  note: {}\n") shouldBe Map(
      "amount" -> ColumnSpec(None, None, statistics = true),
      "note" -> ColumnSpec(None, None)
    )
    columnsOf(Jdbc + "columns:\n  amount: { statistics: false }\n")("amount").statistics shouldBe
      false
    errorsOf(Jdbc + "columns:\n  amount: { statistics: yes please }\n") shouldBe
      Seq(s"$File: columns.amount.statistics must be true or false, and is text")

    // The least and greatest value of a column are two values of it, in the log of its table.
    errorsOf(Jdbc + "columns:\n  email: { pii: email, statistics: true }\n") shouldBe Seq(
      s"$File: columns.email.statistics is true, and the column holds personal data " +
        "(columns.email.pii is email): a table writes the least and greatest value of a " +
        "column that keeps statistics in its log, for each of its files, as they are"
    )
    // Nor one that Silver hides, whether it says what it holds or not: Bronze has it as it is.
    val hidden = errorsOf(
      Merged + "columns:\n  phone: { silver: { mask: hmac }, statistics: true }\n" +
        "  email: { pii: email, silver: { mask: redact }, statistics: true }\n"
    )
    hidden should have size 2
    hidden.head should startWith(
      s"$File: columns.email.statistics is true, and the column holds personal data (columns."
    )
    hidden.last should startWith(
      s"$File: columns.phone.statistics is true, and Silver hides the column " +
        "(columns.phone.silver.mask): a table writes"
    )
    // A type hides nothing.
    Source
      .load(File, Merged + "columns:\n  amount: { silver: { type: long }, statistics: true }\n")
      .isRight shouldBe true
  }

  test("a mask and a type need Silver to be applied in") {
    errorsOf(Jdbc + "columns:\n  email: { pii: email, silver: { mask: hmac } }\n") shouldBe
      Seq(s"$File: columns.email.silver.mask is set, and there is no targets.silver to mask it in")
    errorsOf(
      Jdbc + "columns:\n  day: { silver: { type: date, format: dd/MM/yyyy, mask: redact } }\n"
    ) shouldBe Seq(
      s"$File: columns.day.silver.mask is set, and there is no targets.silver to mask it in",
      s"$File: columns.day.silver.type is set, and there is no targets.silver for the column " +
        "to have it in"
    )
    // Every column that is masked is said, not the first alone.
    errorsOf(
      Jdbc + "columns:\n  phone: { silver: { mask: redact } }\n  email: { pii: email, silver: { mask: hmac } }\n"
    ) shouldBe Seq(
      s"$File: columns.email.silver.mask is set, and there is no targets.silver to mask it in",
      s"$File: columns.phone.silver.mask is set, and there is no targets.silver to mask it in"
    )
    // Tagging a column is not masking it: Bronze alone may say what it holds.
    Source
      .load(File, Jdbc + "columns:\n  email: { pii: email }\n")
      .value
      .value
      .columns
      .toMap shouldBe
      Map("email" -> ColumnSpec(Some("email"), None))
  }

  private def columnsOf(text: String): Map[String, ColumnSpec] =
    Source.load(File, text).value.value.columns.toMap

  private def format(pattern: String): TemporalFormat = TemporalFormat.parse(pattern).value

  test("a column has the type that its source declares for Silver, and none unless it says") {
    columnsOf(Merged + "columns:\n  email: { pii: email }\n") shouldBe
      Map("email" -> ColumnSpec(Some("email"), None, None))

    val typed = Merged +
      """columns:
        |  amount: { silver: { type: "decimal(12,2)" } }
        |  quantity: { silver: { type: int } }
        |  ordered_on: { silver: { type: date, format: dd/MM/yyyy } }
        |  shipped_at:
        |    silver:
        |      type: timestamp
        |      format: yyyy-MM-dd'T'HH:mm:ss.SSSXXX
        |  discount:
        |    silver:
        |      type: decimal(5, 4)
        |  email: { pii: email, silver: { mask: hmac, type: string } }
        |""".stripMargin
    columnsOf(typed) shouldBe Map(
      "amount" -> ColumnSpec(None, None, Some(SilverType.Decimal(12, 2))),
      "quantity" -> ColumnSpec(None, None, Some(SilverType.Int32)),
      "ordered_on" -> ColumnSpec(None, None, Some(SilverType.Date(Some(format("dd/MM/yyyy"))))),
      "shipped_at" -> ColumnSpec(
        None,
        None,
        Some(SilverType.Timestamp(Some(format("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))))
      ),
      "discount" -> ColumnSpec(None, None, Some(SilverType.Decimal(5, 4))),
      "email" -> ColumnSpec(Some("email"), Some(ColumnSpec.Mask.Hmac), Some(SilverType.Text))
    )
  }

  test("a type is one of the list, and a format goes with a date or a timestamp") {
    def amount(silver: String): String = Merged + s"columns:\n  amount: { silver: { $silver } }\n"
    val at = s"$File: columns.amount.silver"

    errorsOf(amount("type: varchar")) shouldBe Seq(
      s"$at.type must be one of string, boolean, int, long, double, decimal(p,s), date, timestamp"
    )
    errorsOf(amount("type: \"decimal(40,2)\"")) shouldBe
      Seq(s"$at.type has a precision of 40, and a decimal has 1 to 38 digits")
    errorsOf(amount("type: int, format: yyyy-MM-dd")) shouldBe Seq(
      s"$at.format is for the types date and timestamp alone, and columns.amount.silver.type is int"
    )
    errorsOf(amount("format: yyyy-MM-dd")) shouldBe Seq(
      s"$at.format is set, and columns.amount.silver.type is not: a format says how the text " +
        "of a date or of a timestamp is read"
    )
    errorsOf(amount("type: date, format: dd MMM yyyy")) shouldBe
      Seq(s"$at.format has MMM at position 4, and the month is written M or MM")
    // Both wrong, both said.
    errorsOf(amount("type: datetime, format: dd MMM yyyy, mask: sha1")) should have size 3
    // Between braces a comma parts two fields: a decimal goes between quotes there.
    Source.load(File, amount("type: decimal(12,2)")).isLeft shouldBe true
  }

  test("the watermark column is none that the source says is of a person, or hides") {
    // Its value is the order of a row, which the engine keeps as it is in a column of its own,
    // with its statistics, in Bronze and in Silver (ADR-0035): with Silver and without.
    Seq(Incremental, Merged).foreach { source =>
      errorsOf(source + "columns:\n  updated_at: { pii: last_seen }\n") shouldBe Seq(
        s"$File: columns.updated_at.pii is last_seen, and updated_at is the watermark column " +
          "(load.watermark.column): the engine keeps its value as it is in a column of its " +
          "own, the order of a row (_source_order), with its least and its greatest in the " +
          "log of the table for each file, in Bronze and in Silver. The mark would hide " +
          "nothing of it: take it from the column, or give the source another watermark column"
      )
    }
    // Case aside, as columns are told apart.
    errorsOf(Incremental + "columns:\n  UPDATED_AT: { pii: last_seen }\n").head should
      startWith(s"$File: columns.UPDATED_AT.pii is last_seen, and updated_at is the watermark")
    // A mask of it is refused already: where there is a Silver by what Silver needs of the
    // column (the test after this one), and where there is none for there being none.
    errorsOf(Incremental + "columns:\n  updated_at: { silver: { mask: hmac } }\n") shouldBe Seq(
      s"$File: columns.updated_at.silver.mask is set, and there is no targets.silver to mask it in"
    )
    // Under a rename, by the name that the column has in Bronze, which `columns` goes by.
    errorsOf(
      Incremental + "schema: { renames: { updated_at: changed_at } }\n" +
        "columns:\n  changed_at: { pii: last_seen }\n"
    ).head should startWith(
      s"$File: columns.changed_at.pii is last_seen, and updated_at is the watermark column"
    )
    // Another column of the source may be of a person.
    Source.load(File, Incremental + "columns:\n  email: { pii: email }\n").isRight shouldBe true
  }

  test("a key is not redacted, and the watermark column has no mask") {
    errorsOf(Merged + "columns:\n  order_id: { silver: { mask: redact } }\n") shouldBe Seq(
      s"$File: columns.order_id.silver.mask is redact, and order_id is a key (keys[0]): a key " +
        "with nothing in it tells no row from another. A key may be under hmac, which gives " +
        "the same text for the same value"
    )
    // Case aside, as columns are told apart.
    errorsOf(Merged + "columns:\n  ORDER_ID: { silver: { mask: redact } }\n").head should
      startWith(s"$File: columns.ORDER_ID.silver.mask is redact, and order_id is a key (keys[0])")
    Source
      .load(File, Merged + "columns:\n  order_id: { silver: { mask: hmac } }\n")
      .isRight shouldBe true

    Seq("hmac", "redact").foreach { mask =>
      errorsOf(Merged + s"columns:\n  updated_at: { silver: { mask: $mask } }\n") shouldBe Seq(
        s"$File: columns.updated_at.silver.mask is $mask, and updated_at is the watermark " +
          "column (load.watermark.column): its value is the order of a row in Silver, which " +
          "is kept as it is"
      )
    }
    // A type hides nothing: a key and the watermark column may have one.
    Source
      .load(
        File,
        Merged + "columns:\n  order_id: { silver: { type: long } }\n  updated_at: { silver: { type: timestamp } }\n"
      )
      .isRight shouldBe true
  }

  test("the column that marks a deleted row is a boolean, a date or a timestamp in Silver") {
    val flagged = Merged + "deletes: { strategy: deleted_flag, column: deleted }\n"
    def typed(silver: String): String = flagged + s"columns:\n  deleted: { silver: { $silver } }\n"

    // What a source does not declare is the type of Bronze, which a run sees.
    Source.load(File, flagged).isRight shouldBe true
    Seq("type: boolean", "type: date", "type: timestamp", "type: date, format: dd/MM/yyyy")
      .foreach(silver => withClue(silver)(Source.load(File, typed(silver)).isRight shouldBe true))
    Seq("string", "int", "long", "double", "decimal(1,0)").foreach { kind =>
      errorsOf(typed(s"type: \"$kind\"")) shouldBe Seq(
        s"$File: columns.deleted.silver.type is $kind, and deleted is the column that marks a " +
          "deleted row (deletes.column): in Silver it is a boolean, which marks by true, or a " +
          "date or a timestamp, which marks by having a value"
      )
    }
    // A column that marks nothing has the type that it likes.
    Source
      .load(File, flagged + "columns:\n  note: { silver: { type: string } }\n")
      .isRight shouldBe true
  }

  test("two columns that a source names do not come to one name in Silver, nor to the engine's") {
    val oneName = "two columns of one name. One of them is given another name in Bronze " +
      "(schema.renames)"
    errorsOf(Merged + "columns:\n  OrderId: { pii: internal }\n") shouldBe Seq(
      s"$File: keys[0] is order_id, which is order_id in Silver, and so is OrderId " +
        s"(columns.OrderId): $oneName",
      s"$File: columns.OrderId is OrderId, which is order_id in Silver, and so is order_id " +
        s"(keys[0]): $oneName"
    )
    // The new name of a rename is a column of Bronze like any other.
    errorsOf(Merged + "schema: { renames: { cust: OrderID } }\n") shouldBe Seq(
      s"$File: keys[0] is order_id, which is order_id in Silver, and so is OrderID " +
        s"(schema.renames.cust): $oneName",
      s"$File: schema.renames.cust is OrderID, which is order_id in Silver, and so is order_id " +
        s"(keys[0]): $oneName"
    )
    // One column under another case is one column, as Spark and Delta tell columns apart.
    Source.load(File, Merged + "columns:\n  ORDER_ID: { pii: internal }\n").isRight shouldBe true

    def engines(field: String, name: String, column: String): String =
      s"$File: $field is $name, which is $column in Silver: a column that the engine adds to " +
        "every row, and not one of the source. A source that has a column of that name " +
        "renames it (schema.renames)"
    errorsOf(Merged + "columns:\n  _isDeleted: { pii: internal }\n") shouldBe
      Seq(engines("columns._isDeleted", "_isDeleted", "_is_deleted"))
    errorsOf(Merged.replace("keys: [order_id]", "keys: [__run_id]")) shouldBe
      Seq(engines("keys[0]", "__run_id", "_run_id"))
    errorsOf(Merged.replace("column: updated_at", "column: _SourceOrder")) shouldBe
      Seq(engines("load.watermark.column", "_SourceOrder", "_source_order"))

    // With no Silver, a name is Bronze's alone.
    Source
      .load(
        File,
        Incremental + "columns:\n  _isDeleted: { pii: internal }\n  OrderId: { pii: internal }\n  order_id: { pii: internal }\n"
      )
      .isRight shouldBe true
  }

  test("Silver takes every column of its source, or the keys and those that are declared") {
    import Targets.Silver.Columns
    def taken(text: String): Option[Columns] =
      Source.load(File, text).value.value.targets.silver.map(_.columns)
    def silver(more: String): String =
      Merged.replace("silver/sales/orders }", s"silver/sales/orders, $more }")

    taken(Merged) shouldBe Some(Columns.All)
    taken(silver("columns: all")) shouldBe Some(Columns.All)
    taken(silver("columns: declared")) shouldBe Some(Columns.Declared)
    errorsOf(silver("columns: some")).head should
      startWith(s"$File: targets.silver.columns must be one of all, declared")

    // A table has the columns that it is partitioned by.
    val byDay = silver("partition_by: [order_day], columns: declared")
    errorsOf(byDay) shouldBe Seq(
      s"$File: targets.silver.partition_by[0] is order_day, which is neither a key nor a " +
        "column under columns, and targets.silver.columns is declared: Silver would not take " +
        "the column that its table is partitioned by"
    )
    Source.load(File, byDay + "columns:\n  Order_Day: {}\n").isRight shouldBe true
    Source
      .load(File, silver("partition_by: [_source_id, order_id], columns: declared"))
      .isRight shouldBe true
    // With every column taken, the one that it is partitioned by is among them.
    Source.load(File, silver("partition_by: [order_day]")).isRight shouldBe true
  }

  test("a connection of a source to another machine without TLS is warned of") {
    Source
      .load(File, Jdbc.replace("localhost", "db.sales.internal"))
      .value
      .warnings
      .map(_.message) shouldBe Seq(
      s"$File: connector.connection.tls.mode is disable, and the database is on another " +
        "machine: its traffic, the password included, is not encrypted"
    )
  }

  test("the id of a source is lower-case words joined by dots") {
    Seq("sales.orders", "orders", "crm.contacts_v2", "a.b.c", "s1.t2").foreach { text =>
      withClue(text)(SourceId.parse(text).value.value shouldBe text)
    }
    Seq(
      "",
      "Sales.Orders",
      "sales..orders",
      ".orders",
      "sales.",
      "sales orders",
      "sales/orders",
      "../orders",
      "sales.orders;rm",
      "1sales",
      "sales.1orders",
      "sales-orders",
      "sales.оrders",
      "a" * 101
    ).foreach(text => withClue(s"[$text]")(SourceId.parse(text).isLeft shouldBe true))
  }

  test("a pattern is for the name of a file, and never leads out of its directory") {
    Seq("*.csv", "returns-*.csv", "part-????.json", "data.parquet", "*").foreach { text =>
      withClue(text)(FileConnectorConfig.Pattern.parse(text).value.value shouldBe text)
    }
    Seq(
      "",
      "../*.csv",
      "sub/*.csv",
      "*.csv;rm",
      "{a,b}.csv",
      "[a-z].csv",
      "*.c sv",
      ".hidden*",
      "_SUCCESS",
      "*\u0000"
    )
      .foreach(text =>
        withClue(s"[$text]")(FileConnectorConfig.Pattern.parse(text).isLeft shouldBe true)
      )
  }

  /** The least a file source can say. */
  private val Files_ =
    """id: sales.returns
      |connector: { type: file, path: sales/returns, format: csv }
      |load: { mode: new_files }
      |targets:
      |  bronze: { table: bronze/sales/returns }
      |""".stripMargin

  private def fileConnector(fields: String): Loaded[FileConnectorConfig] = {
    val loaded =
      Source.load(File, Files_.replace("format: csv }", s"format: csv, $fields }")).value
    Loaded(loaded.value.connector.asInstanceOf[FileConnectorConfig], loaded.warnings)
  }

  private def fileErrors(fields: String): Seq[String] =
    errorsOf(Files_.replace("format: csv }", s"format: csv, $fields }"))

  test("how old a file must be to be taken, and how many one batch takes, have bounds") {
    fileConnector("min_file_age: 5m, max_files_per_batch: 50").value shouldBe
      FileConnectorConfig(
        RelativePath.parse("sales/returns").value,
        FileConnectorConfig.Format.Csv,
        None,
        minFileAge = 5.minutes,
        maxFilesPerBatch = 50
      )
    fileConnector("min_file_age: 1d, max_files_per_batch: 10000").value.maxFilesPerBatch shouldBe
      10000

    fileErrors("min_file_age: 2d") shouldBe
      Seq(s"$File: connector.min_file_age is 2d, and the longest it may be is 1d")
    fileErrors("min_file_age: 60") shouldBe
      Seq(s"$File: connector.min_file_age has no unit: write it as 500ms, 30s, 10m, 2h or 7d")
    Seq("0", "10001", "-1", "2.5").foreach { count =>
      withClue(count)(
        fileErrors(s"max_files_per_batch: $count") shouldBe
          Seq(s"$File: connector.max_files_per_batch must be a whole number from 1 to 10000")
      )
    }
    fileErrors("max_files_per_batch: \"50\"") shouldBe Seq(
      s"$File: connector.max_files_per_batch must be a whole number from 1 to 10000, and is text"
    )
  }

  test("a file that cannot be read fails its run, unless the source says to skip it") {
    fileConnector("min_file_age: 5m").value.onUnreadableFile shouldBe
      FileConnectorConfig.OnUnreadableFile.Fail
    fileConnector("on_unreadable_file: fail").value.onUnreadableFile shouldBe
      FileConnectorConfig.OnUnreadableFile.Fail
    fileConnector("on_unreadable_file: skip").value.onUnreadableFile shouldBe
      FileConnectorConfig.OnUnreadableFile.Skip

    fileErrors("on_unreadable_file: ignore") shouldBe
      Seq(s"$File: connector.on_unreadable_file must be one of fail, skip")
    fileErrors("on_unreadable_file: true") shouldBe
      Seq(s"$File: connector.on_unreadable_file must be one of fail, skip, and is true or false")
    // It is of the files of a source, and a table of a database has none.
    val jdbc = Jdbc.replace(
      "  table: public.orders\n",
      "  table: public.orders\n  on_unreadable_file: skip\n"
    )
    val refused = errorsOf(jdbc)
    refused should have size 1
    refused.head should startWith(
      s"$File: connector.on_unreadable_file is not a field that is known here"
    )
  }

  test("a source of files admits a codec that its format is not read in, and no other") {
    fileConnector("min_file_age: 5m").value.admitCodecs shouldBe empty
    fileConnector("admit_codecs: []").value.admitCodecs shouldBe empty
    fileConnector("admit_codecs: [lz4]").value.admitCodecs shouldBe
      Set(FileConnectorConfig.Codec.Lz4)
    fileConnector("admit_codecs: [zstd, lz4, snappy, lz4]").value.admitCodecs shouldBe
      FileConnectorConfig.Codec.All.toSet

    fileErrors("admit_codecs: [brotli]") shouldBe
      Seq(s"$File: connector.admit_codecs[0] must be one of lz4, snappy, zstd")
    fileErrors("admit_codecs: lz4") shouldBe
      Seq(s"$File: connector.admit_codecs must be a list, and is text")
    // A file of Parquet is read in snappy and in zstd already, by Parquet's own code.
    def ofParquet(fields: String): String =
      Files_.replace("format: csv }", s"format: parquet, $fields }")
    Source
      .load(File, ofParquet("admit_codecs: [lz4]"))
      .value
      .value
      .connector
      .asInstanceOf[FileConnectorConfig]
      .admitCodecs shouldBe Set(FileConnectorConfig.Codec.Lz4)
    errorsOf(ofParquet("admit_codecs: [lz4, snappy]")) shouldBe Seq(
      s"$File: connector.admit_codecs has snappy, which a file of parquet is read in already: " +
        "a source of parquet admits lz4, and nothing else"
    )
    // It is of the files of a source, and a table of a database has none.
    val refused = errorsOf(
      Jdbc.replace("  table: public.orders\n", "  table: public.orders\n  admit_codecs: [lz4]\n")
    )
    refused should have size 1
    refused.head should startWith(
      s"$File: connector.admit_codecs is not a field that is known here"
    )
  }

  test(
    "a source of CSV says its dialect and its encoding, and each field left out is its default"
  ) {
    fileConnector("min_file_age: 5m").value.csv shouldBe CsvDialect.Default
    fileConnector("csv: {}").value.csv shouldBe CsvDialect.Default
    fileConnector(
      """csv: { delimiter: ",", quote: "\"", escape: "\"", encoding: UTF-8 }"""
    ).value.csv shouldBe CsvDialect.Default

    val own = fileConnector(
      """csv: { delimiter: ";", quote: "'", escape: "\\", encoding: windows-1252 }"""
    ).value.csv
    (own.delimiter, own.quote, own.escape, own.encoding) shouldBe
      ((';', '\'', '\\', CsvDialect.Encoding.Windows1252))
    val tab = fileConnector("""csv: { delimiter: "\t" }""").value.csv
    (tab.delimiter, tab.quote, tab.escape, tab.encoding) shouldBe
      (('\t', '"', '"', CsvDialect.Encoding.Utf8))
    // A character of a control, or of two bytes of UTF-8, is one character.
    fileConnector("""csv: { delimiter: "\x01" }""").value.csv.delimiter shouldBe '\u0001'
    fileConnector("""csv: { delimiter: "§" }""").value.csv.delimiter shouldBe '§'
    // The quote may be the escape, whichever it is.
    fileConnector("""csv: { quote: "'", escape: "'" }""").value.csv.escape shouldBe '\''
    // An encoding of the list, whatever its case, is that encoding.
    fileConnector("csv: { encoding: iso-8859-1 }").value.csv.encoding shouldBe
      CsvDialect.Encoding.Iso88591
    fileConnector("csv: { encoding: WINDOWS-1252 }").value.csv.encoding shouldBe
      CsvDialect.Encoding.Windows1252
  }

  test("each character of a dialect is one that Spark's parser takes") {
    def csvErrors(fields: String): Seq[String] = fileErrors(s"csv: { $fields }")
    val delimiter = s"$File: connector.csv.delimiter"

    csvErrors("delimiter: \"\"") shouldBe Seq(s"$delimiter is empty: it is one character")
    csvErrors("delimiter: ';;'") shouldBe Seq(s"$delimiter is 2 characters, and is one")
    // `\t` between single quotes is a backslash and a t.
    csvErrors("""delimiter: '\t'""") shouldBe Seq(
      s"$delimiter is 2 characters, and is one: a character written with a backslash, as \\t " +
        "for a tab, is written between double quotes in YAML (\"\\t\"), and between single " +
        "quotes it is the backslash and what follows it"
    )
    csvErrors("""delimiter: "\n"""") shouldBe
      Seq(s"$delimiter is U+000A LINE FEED (LF): the end of a line ends a record")
    csvErrors("""escape: "\r"""") shouldBe Seq(
      s"$File: connector.csv.escape is U+000D CARRIAGE RETURN (CR): the end of a line ends a record"
    )
    csvErrors("""quote: "\0"""") shouldBe Seq(
      s"$File: connector.csv.quote is U+0000 NULL, which Spark's parser takes for no " +
        "character: as the quote, it turns quoting off"
    )
    csvErrors("delimiter: \"\uD83D\uDE00\"") shouldBe Seq(
      s"$delimiter is U+1F600 GRINNING FACE, which is outside the basic plane: Spark's parser " +
        "takes a character of 16 bits"
    )
    csvErrors("delimiter: 5") shouldBe Seq(s"$delimiter must be text, and is a number")
  }

  test("the delimiter of a dialect is neither its quote nor its escape, and each can be written") {
    def csvErrors(fields: String): Seq[String] = fileErrors(s"csv: { $fields }")
    val delimiter = s"$File: connector.csv.delimiter"

    csvErrors("""delimiter: "\""""") shouldBe Seq(
      s"$delimiter is the quote as well ('\"' (U+0022)): a value that starts with it could " +
        "not be told from one that is quoted"
    )
    csvErrors("""delimiter: "\\", escape: "\\"""") shouldBe Seq(
      s"$delimiter is the escape as well ('\\' (U+005C)): what it is written before could " +
        "not be told from the start of another value"
    )
    // A character that the encoding cannot write is in no file of the source.
    csvErrors("""delimiter: "€", encoding: ISO-8859-1""") shouldBe Seq(
      s"$delimiter is U+20AC EURO SIGN, which ISO-8859-1, the encoding of the source, cannot " +
        "write: no file of it has one"
    )
    fileConnector(
      """csv: { delimiter: "€", encoding: windows-1252 }"""
    ).value.csv.delimiter shouldBe
      '€'
    // Every mistake of the section is said at once.
    csvErrors("""delimiter: "", quote: "\n", encoding: EBCDIC""") should have size 3
  }

  test("an encoding is one of three, by its own name: another name of one of them is refused") {
    def encodingErrors(name: String): Seq[String] = fileErrors(s"csv: { encoding: $name }")
    val list = "is not an encoding that a source may say: one of UTF-8, ISO-8859-1, windows-1252"
    encodingErrors("latin1") shouldBe Seq(
      s"$File: connector.csv.encoding $list. 'latin1' is another name of ISO-8859-1: write that"
    )
    encodingErrors("utf8") shouldBe
      Seq(s"$File: connector.csv.encoding $list. 'utf8' is another name of UTF-8: write that")
    encodingErrors("cp1252") shouldBe Seq(
      s"$File: connector.csv.encoding $list. 'cp1252' is another name of windows-1252: write that"
    )
    // UTF-16 is not on the list (ADR-0024 §2), nor is what the JVM has beside it.
    encodingErrors("UTF-16") shouldBe Seq(s"$File: connector.csv.encoding $list")
    encodingErrors("ISO-8859-15") shouldBe Seq(s"$File: connector.csv.encoding $list")
  }

  test("connector.csv has four fields, and is for a source of CSV alone") {
    val misspelt = fileErrors("""csv: { delimter: ";" }""")
    misspelt shouldBe Seq(
      s"$File: connector.csv.delimter is not a field that is known here: did you mean 'delimiter'?"
    )
    fileErrors("csv: { multiLine: true }").head should startWith(
      s"$File: connector.csv.multiLine is not a field that is known here"
    )
    fileErrors("csv: ;") shouldBe Seq(
      s"$File: connector.csv must be a mapping of fields, and is text"
    )
    Seq("json", "parquet").foreach { format =>
      withClue(format)(
        errorsOf(
          Files_.replace("format: csv }", s"""format: $format, csv: { delimiter: ";" } }""")
        ) shouldBe Seq(
          s"$File: connector.csv is how a source of CSV writes its files, and the format is $format"
        )
      )
    }
    // An empty one is not one either, with another format.
    errorsOf(Files_.replace("format: csv }", "format: json, csv: {} }")) should have size 1
    // A table of a database has no dialect.
    val jdbc = Jdbc.replace("  table: public.orders\n", "  table: public.orders\n  csv: {}\n")
    errorsOf(jdbc).head should startWith(s"$File: connector.csv is not a field that is known here")
  }

  test("a source of JSON is read a record to a line: it has no field for records over several") {
    // Spark's own option, and the name that a field of this model would have: neither is one.
    Seq("multiLine", "multi_line").foreach { field =>
      withClue(field) {
        val refused = fileErrors(s"$field: true")
        refused should have size 1
        refused.head should startWith(
          s"$File: connector.$field is not a field that is known here"
        )
      }
    }
  }

  test("a file that may be taken the moment it appears is warned of") {
    val Loaded(connector, warnings) = fileConnector("min_file_age: 0s")
    connector.minFileAge shouldBe Duration.Zero
    warnings.map(_.message) shouldBe Seq(
      s"$File: connector.min_file_age is 0s: a file that is still being written may be taken, " +
        "and ingested cut short"
    )
  }

  test("how soon a file is taken, and how many at once, are not where the rows come from") {
    val connector = fileConnector("min_file_age: 5m").value
    connector.origin shouldBe Seq("path", "pattern")
    // A file source has its directory to itself, and a JDBC source shares its table.
    connector.exclusive shouldBe Some("path" -> "sales/returns")
    Source.load(File, Jdbc).value.value.connector.exclusive shouldBe None
  }

  test("a source never names a column of the engine where a column of its own goes") {
    val engine = "is _run_id, which is _run_id: a column that the engine adds to every row, " +
      "and not one of the source. A source that has a column of that name renames it " +
      "(schema.renames)"
    errorsOf(Merged.replace("keys: [order_id]", "keys: [order_id, _run_id]")) shouldBe
      Seq(s"$File: keys[1] $engine")
    errorsOf(Merged.replace("column: updated_at", "column: _run_id")) shouldBe
      Seq(s"$File: load.watermark.column $engine")
    errorsOf(Merged + "deletes: { strategy: deleted_flag, column: _run_id }\n") shouldBe
      Seq(s"$File: deletes.column $engine")
    errorsOf(Merged + "columns: { _run_id: { pii: email } }\n") shouldBe
      Seq(s"$File: columns._run_id $engine")
    errorsOf(Merged + "schema: { renames: { run_id: _run_id } }\n") shouldBe
      Seq(s"$File: schema.renames.run_id $engine")
    errorsOf(
      Merged.replace("silver/sales/orders }", "silver/sales/orders, partition_by: [_run_id] }")
    ) shouldBe Seq(s"$File: targets.silver.partition_by[0] $engine")
  }

  test("every column of the engine is reserved, case aside, and no other name is") {
    EngineColumns.All shouldBe Seq(
      "_run_id",
      "_batch_seq",
      "_ingested_at",
      "_source_file",
      "_source_file_size",
      "_source_file_modified_at",
      "_source_id",
      "_rescued_data"
    )
    EngineColumns.All.foreach { column =>
      withClue(column)(
        errorsOf(Merged.replace("keys: [order_id]", s"keys: [${column.toUpperCase}]")) shouldBe
          Seq(
            s"$File: keys[0] is ${column.toUpperCase}, which is $column, case aside: a column " +
              "that the engine adds to every row, and not one of the source. A source that has " +
              "a column of that name renames it (schema.renames)"
          )
      )
    }
    // Those that the engine adds to a row of Silver, which Bronze does not have (ADR-0028 §10):
    // a column of Bronze goes to Silver under its name, so a source has none of them either,
    // whether it goes to Silver or not.
    EngineColumns.OfSilver shouldBe
      Seq("_source_order", "_bronze_version", "_is_deleted", "_deleted_at")
    EngineColumns.OfSilver.foreach { column =>
      withClue(column) {
        val refused = "a column that the engine adds to every row of Silver, and not one of " +
          "the source. A source that has a column of that name renames it (schema.renames)"
        errorsOf(Merged.replace("keys: [order_id]", s"keys: [$column]")) shouldBe
          Seq(s"$File: keys[0] is $column, which is $column: $refused")
        errorsOf(Incremental + s"columns: { ${column.toUpperCase}: { pii: internal } }\n") shouldBe
          Seq(
            s"$File: columns.${column.toUpperCase} is ${column.toUpperCase}, which is $column, " +
              s"case aside: $refused"
          )
        EngineColumns.reserved(column) shouldBe Some(column)
        EngineColumns.ofBronze(column) shouldBe None
      }
    }
    EngineColumns.All.foreach(column => EngineColumns.ofBronze(column) shouldBe Some(column))
    // A name that starts with an underscore is a source's like any other.
    Seq("_id", "_run", "run_id", "_source_ids", "_deleted", "is_deleted").foreach { name =>
      withClue(name)(
        Source.load(File, Merged.replace("keys: [order_id]", s"keys: [$name]")).isRight shouldBe
          true
      )
    }
  }

  test("a column of the engine may be renamed away, and Silver is partitioned by _source_id") {
    // The source has a column _run_id of its own: the way out is to rename it.
    val renamed =
      Source.load(File, Merged + "schema: { renames: { _run_id: source_run_id } }\n").value.value
    renamed.schema.renames shouldBe Map("_run_id" -> id("source_run_id"))

    val byWriter = Merged.replace(
      "silver/sales/orders }",
      "silver/sales/orders, partition_by: [_source_id] }"
    )
    Source.load(File, byWriter).value.value.targets.silver.map(_.partitionBy) shouldBe
      Some(Vector(id("_source_id")))
    errorsOf(byWriter.replace("[_source_id]", "[_Source_Id]")) shouldBe Seq(
      s"$File: targets.silver.partition_by[0] is _Source_Id, which is the engine's _source_id: " +
        "it is written as the engine writes it"
    )
    // Not a key: it is part of every key without being written in one.
    errorsOf(Merged.replace("keys: [order_id]", "keys: [order_id, _source_id]")) shouldBe Seq(
      s"$File: keys[1] is _source_id, which is _source_id: a column that the engine adds to " +
        "every row, and not one of the source. A source that has a column of that name " +
        "renames it (schema.renames)"
    )
  }
}
