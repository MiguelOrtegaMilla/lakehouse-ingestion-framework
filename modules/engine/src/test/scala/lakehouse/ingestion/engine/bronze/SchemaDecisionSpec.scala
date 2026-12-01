package lakehouse.ingestion.engine.bronze

import scala.collection.immutable.SortedMap

import lakehouse.ingestion.core.config.SchemaPolicy.{OnMissingColumn, OnNewColumn, OnTypeChange}
import lakehouse.ingestion.core.config.{ColumnSpec, EngineColumns, SchemaPolicy, SqlIdentifier}
import lakehouse.ingestion.engine.bronze.SchemaDecision.Reason._
import lakehouse.ingestion.engine.bronze.SchemaDecision._
import lakehouse.ingestion.engine.connector.ReadResult.Part
import lakehouse.ingestion.engine.delta.SchemaChange
import lakehouse.ingestion.engine.delta.SchemaChange.{Inside, Step, Within}
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The schema policy of a source, decided with no I/O (ADR-0025), by a table of cases: the parts
 * of a read, the table, the policy, and the columns of the rows or the reasons of the refusal.
 */
final class SchemaDecisionSpec extends AnyFunSuite with Matchers {

  import SchemaDecisionSpec._

  Cases.foreach { c =>
    test(c.name) {
      decide(c.parts, c.table, c.policy, c.declared) shouldBe c.expected.left.map(Refusal(_))
    }
  }

  test("the widenings are those that Delta 4.4.1 makes, and no other (DeltaSchemaContractSpec)") {
    Taken.foreach { case (from, to) =>
      withClue(s"$from to $to: ")(widens(ddl(from), ddl(to)) shouldBe true)
    }
    NotTaken.foreach { case (from, to) =>
      withClue(s"$from to $to: ")(widens(ddl(from), ddl(to)) shouldBe false)
    }
  }

  test("a type is no widening of itself, whatever it says of nulls") {
    Seq("INT", "DECIMAL(10,2)", "STRUCT<a: INT>", "ARRAY<INT>", "MAP<STRING, INT>").foreach { t =>
      withClue(t) {
        widens(ddl(t), ddl(t)) shouldBe false
        sameType(ddl(t), ddl(t)) shouldBe true
      }
    }
    sameType(ArrayType(IntegerType, containsNull = false), ArrayType(IntegerType)) shouldBe true
    sameType(
      StructType(Seq(StructField("a", IntegerType, nullable = false))),
      StructType(Seq(StructField("a", IntegerType)))
    ) shouldBe true
    sameType(ddl("STRUCT<a: INT>"), ddl("STRUCT<b: INT>")) shouldBe false
  }

  test("a refusal says each reason, with the column, where it is and the setting that refuses it") {
    val refusal = decide(
      Seq(Part.Whole("the file landing/b.parquet", schema("id" -> IntegerType))),
      Some(table("id" -> ShortType)),
      SchemaPolicy.Default,
      Map.empty
    ).left.toOption.get

    refusal.message shouldBe
      "the column id is SMALLINT in the table and INT in the file landing/b.parquet, a widening " +
      "that the policy of the source does not make (schema.on_type_change: fail)"
  }

  test("the names of a read are refused by one rule, before anything of a table is compared") {
    val read = Seq(
      whole(A, "_run_id" -> StringType, "a b" -> StringType, "x" -> StringType, "X" -> StringType)
    )
    namesOf(read, SchemaPolicy.Default) shouldBe Vector(
      EngineName("_run_id", "_run_id"),
      NameRefused("a b"),
      OneNameTwice(Vector("x", "X"), A)
    )
    namesOf(read, policy(renames = Seq("_run_id" -> "run", "a b" -> "a_b", "X" -> "x2"))) shouldBe
      empty
  }

  test("a rename in another form of Unicode says both forms, and no name ends a line") {
    val refusal = decide(
      Seq(Part.Whole(A, schema("id" -> StringType, Nfd -> StringType))),
      Some(table("id" -> StringType)),
      policy(renames = Seq(Nfc -> "nandu")),
      Map.empty
    ).left.toOption.get
    refusal.message shouldBe
      s"schema.renames has $Nfc (in NFC, of 5 characters), which no column of $A is as it is " +
      s"written, nor case aside, and the column $Nfd (in NFD, of 7 characters) is that name in " +
      "another form of Unicode: a rename takes a column by its name as the source writes it, or " +
      "case aside, and names are not normalized. The rename is to be written as the source " +
      "writes the name"

    // In another form and in another case: refused as well, and not left undone.
    decide(
      Seq(Part.Whole(A, schema("id" -> StringType, NfdUpper -> StringType))),
      Some(table("id" -> StringType)),
      policy(renames = Seq(Nfc -> "nandu")),
      Map.empty
    ).left.toOption.get.reasons shouldBe Vector(RenameInAnotherForm(Nfc, NfdUpper, A))

    // A name of the source with a line feed, and what a part is: shown by their escapes.
    val forged = decide(
      Seq(Part.Whole("the file a\nINFO b.csv", schema("a\nERROR forged" -> StringType))),
      None,
      SchemaPolicy.Default,
      Map.empty
    ).left.toOption.get
    forged.message should not include "\n"
    forged.message should include("the column a\\nERROR forged of the source has a space")
  }

  test("a column missing says the parts that lack it, a few, and where a new column is from") {
    def refused(parts: Seq[Part], table: Option[StructType]): String =
      decide(parts, table, Fail, Map.empty).left.toOption.get.message
    val ids = (1 to 5).map(i => whole(s"the file f$i.csv", "id" -> StringType))

    refused(
      ids.take(1),
      Some(SchemaDecisionSpec.table("id" -> StringType, "total" -> StringType))
    ) shouldBe
      "the column total of the table is not in the file f1.csv, and the policy of the source " +
      "takes no column missing (schema.on_missing_column: fail)"
    refused(
      ids.take(3),
      Some(SchemaDecisionSpec.table("id" -> StringType, "total" -> StringType))
    ) should
      include("is not in the file f1.csv, the file f2.csv or the file f3.csv, and the policy")
    refused(ids :+ whole(A, "id" -> StringType, "note" -> StringType), None) shouldBe
      s"the column note of $A, which the table does not have yet, is not in the file f1.csv, " +
      "the file f2.csv, the file f3.csv or 2 more parts of the read, and the policy of the " +
      "source takes no column missing (schema.on_missing_column: fail)"
    refused(
      Seq(sparse(A, "id" -> StringType)),
      Some(SchemaDecisionSpec.table("id" -> StringType, "total" -> StringType))
    ) should
      startWith("the column total of the table is not in the read, and")
  }

  test("a field within a column is named by its path, and a name or a type ends no line") {
    val refusal = decide(
      Seq(whole(A, "s" -> ddl("STRUCT<items: ARRAY<STRUCT<sku: STRING>>>"))),
      Some(table("s" -> ddl("STRUCT<items: ARRAY<STRUCT<sku: STRING, qty: INT>>>"))),
      Fail,
      Map.empty
    ).left.toOption.get
    refusal.message shouldBe
      s"the field s.items.{element}.qty of the table is not in $A, and the policy of the source " +
      "takes no column missing (schema.on_missing_column: fail)"

    // A field of the source with a line feed in its name, and in the type that has it.
    val forged = StructType(Seq(StructField("x\nERROR forged", IntegerType)))
    val both = decide(
      Seq(
        whole(A, "s" -> forged),
        whole(B, "s" -> StructType(Seq(StructField("x\nERROR forged", StringType))))
      ),
      None,
      SchemaPolicy.Default,
      Map.empty
    ).left.toOption.get
    both.message should not include "\n"
    both.message should include("the field s.x\\nERROR forged of")
  }

  test("a value is cast to a type with each value in its field only where its structs match") {
    castsByPlace(
      ddl("STRUCT<a: INT, b: STRING>"),
      ddl("STRUCT<A: BIGINT, b: STRING>")
    ) shouldBe true
    castsByPlace(ddl("ARRAY<STRUCT<a: INT>>"), ddl("ARRAY<STRUCT<a: BIGINT>>")) shouldBe true
    castsByPlace(ddl("MAP<INT, STRING>"), ddl("MAP<BIGINT, STRING>")) shouldBe true
    castsByPlace(IntegerType, LongType) shouldBe true
    // Spark would give the value of a field to another, or refuse the cast.
    castsByPlace(ddl("STRUCT<a: INT, b: INT>"), ddl("STRUCT<b: INT, a: INT>")) shouldBe false
    castsByPlace(ddl("STRUCT<a: INT>"), ddl("STRUCT<a: INT, b: STRING>")) shouldBe false
    castsByPlace(
      ddl("ARRAY<STRUCT<a: INT, b: INT>>"),
      ddl("ARRAY<STRUCT<b: INT, a: INT>>")
    ) shouldBe
      false
    castsByPlace(
      ddl("MAP<STRING, STRUCT<a: INT>>"),
      ddl("MAP<STRING, STRUCT<b: INT>>")
    ) shouldBe false
    castsByPlace(IntegerType, ddl("STRUCT<a: INT>")) shouldBe false
  }

  test("a read none of whose parts has a record is not decided: its connector broke its contract") {
    // The engine writes a batch that has rows alone, and a row is of a part with a record.
    val failure = the[IllegalArgumentException] thrownBy decide(
      Seq(rowless(A, "id" -> StringType), rowless(B, "id" -> StringType)),
      None,
      SchemaPolicy.Default,
      Map.empty
    )
    failure.getMessage should include("a part with a record")
  }

  test("a column of personal data that would be rescued is refused, with the ways on") {
    val refusal = decide(
      Seq(Part.Whole(Orders, schema("id" -> IntegerType, "email" -> StringType))),
      Some(table("id" -> IntegerType)),
      policy(onNewColumn = OnNewColumn.Rescue),
      Map("email" -> ColumnSpec(Some("email"), None))
    ).left.toOption.get

    refusal.message shouldBe
      "the column email (STRING) of the table public.orders is not in the table, and " +
      "columns.email says that it holds personal data or is masked: rescued, its values would " +
      "be in _rescued_data, where no mask of a column reaches them " +
      "(schema.on_new_column: rescue). It is written once the policy of the source adds it " +
      "(schema.on_new_column: add), or a rename gives it a column of the table (schema.renames)"
  }
}

object SchemaDecisionSpec {

  final private case class Case(
      name: String,
      parts: Seq[Part],
      table: Option[StructType],
      policy: SchemaPolicy,
      expected: Either[Vector[Reason], Adjustment],
      declared: Map[String, ColumnSpec] = Map.empty
  )

  private def schema(fields: (String, DataType)*): StructType =
    StructType(fields.map { case (name, t) => StructField(name, t) })

  private def whole(label: String, fields: (String, DataType)*): Part =
    Part.Whole(label, schema(fields: _*))

  /** A part whose files have no record: a header alone, a file of Parquet of no row. */
  private def rowless(label: String, fields: (String, DataType)*): Part =
    Part.Whole(label, schema(fields: _*), rows = false)

  private def sparse(label: String, fields: (String, DataType)*): Part =
    Part.Sparse(label, schema(fields: _*))

  /** A table of Bronze: its columns, and those of the engine, which nothing compares. */
  private def table(fields: (String, DataType)*): StructType =
    schema(
      fields ++ Seq(
        EngineColumns.RunId -> StringType,
        EngineColumns.BatchSeq -> LongType,
        EngineColumns.IngestedAt -> TimestampType,
        EngineColumns.SourceId -> StringType
      ): _*
    )

  private def policy(
      onNewColumn: OnNewColumn = OnNewColumn.Add,
      onMissingColumn: OnMissingColumn = OnMissingColumn.Null,
      onTypeChange: OnTypeChange = OnTypeChange.Fail,
      renames: Seq[(String, String)] = Nil
  ): SchemaPolicy =
    SchemaPolicy(
      onNewColumn,
      onMissingColumn,
      onTypeChange,
      SortedMap.from(renames.map { case (from, to) =>
        from -> SqlIdentifier.parse(to).fold(e => throw new IllegalArgumentException(e), identity)
      })
    )

  private val Widen = policy(onTypeChange = OnTypeChange.Widen)

  private val Rescue = policy(onNewColumn = OnNewColumn.Rescue)

  private val Fail = policy(onMissingColumn = OnMissingColumn.Fail)

  /** A path within a column, by the texts of its steps. */
  private def path(steps: String*): Vector[Step] = steps.toVector.map {
    case "{element}" => Step.Element
    case "{key}" => Step.Key
    case "{value}" => Step.Value
    case name => Step.Field(name)
  }

  private def at(column: String, steps: String*): Inside = Inside(column, path(steps: _*))

  /** A change within columns alone. */
  private def changed(
      added: Vector[Within.Added] = Vector.empty,
      widened: Vector[Within.Widened] = Vector.empty,
      missing: Vector[Inside] = Vector.empty
  ): SchemaChange =
    SchemaChange.Unchanged.copy(within = Within(added, widened, Vector.empty, missing))

  /** One name in the two forms of Unicode: a character for each letter, or a letter and a mark. */
  private val Nfc = "\u00f1and\u00fa"
  private val Nfd = "n\u0303andu\u0301"
  private val NfdUpper = "N\u0303ANDU\u0301"

  /** What a configuration says of its columns: personal data, a mask, both, or nothing. */
  private val Declared: Map[String, ColumnSpec] = Map(
    "email" -> ColumnSpec(Some("email"), None),
    "phone" -> ColumnSpec(None, Some(ColumnSpec.Mask.Redact)),
    "national_id" -> ColumnSpec(Some("national_id"), Some(ColumnSpec.Mask.Hmac)),
    "nick" -> ColumnSpec(None, None)
  )

  private def column(name: String, t: DataType, read: String*): Column =
    Column(name, t, read.toVector)

  private def unchanged(columns: Column*): Either[Vector[Reason], Adjustment] =
    Right(Adjustment(columns.toVector, Vector.empty, SchemaChange.Unchanged))

  private def ddl(text: String): DataType = DataType.fromDDL(text)

  private val A = "the file landing/a.parquet"
  private val B = "the file landing/b.parquet"
  private val C = "the file landing/c.parquet"
  private val Orders = "the table public.orders"

  private val Cases = Seq(
    // --- A batch that makes its table -----------------------------------------------------------
    Case(
      "a batch with no table makes it as it is, whatever the policy says, of one part",
      Seq(whole(A, "id" -> StringType, "amount" -> StringType)),
      None,
      policy(OnNewColumn.Fail, OnMissingColumn.Fail, OnTypeChange.Fail),
      unchanged(column("id", StringType, "id"), column("amount", StringType, "amount"))
    ),
    Case(
      "files of Parquet of int and of bigint in one column make their table with bigint",
      Seq(whole(A, "v" -> IntegerType), whole(B, "v" -> LongType)),
      None,
      SchemaPolicy.Default,
      unchanged(column("v", LongType, "v"))
    ),
    Case(
      "a column of two types that neither widens to the other refuses its batch",
      Seq(whole(A, "v" -> IntegerType), whole(B, "v" -> StringType)),
      None,
      Widen,
      Left(Vector(TwoTypes("v", IntegerType, A, StringType, B)))
    ),
    Case(
      "with no table, a column has the first spelling met, in the order of the plan",
      Seq(whole(A, "Amount" -> StringType), whole(B, "amount" -> StringType)),
      None,
      SchemaPolicy.Default,
      unchanged(column("Amount", StringType, "Amount", "amount"))
    ),
    // --- Columns that the table has ---------------------------------------------------------------
    Case(
      "a read as its table is changes nothing",
      Seq(whole(Orders, "id" -> IntegerType, "total" -> DecimalType(10, 2))),
      Some(table("id" -> IntegerType, "total" -> DecimalType(10, 2))),
      policy(OnNewColumn.Fail, OnMissingColumn.Fail, OnTypeChange.Fail),
      unchanged(column("id", IntegerType, "id"), column("total", DecimalType(10, 2), "total"))
    ),
    Case(
      "the columns of a read are those of the table of their names, in its order and its spelling",
      Seq(whole(A, "AMOUNT" -> StringType, "ID" -> StringType)),
      Some(table("id" -> StringType, "Amount" -> StringType)),
      SchemaPolicy.Default,
      unchanged(column("id", StringType, "ID"), column("Amount", StringType, "AMOUNT"))
    ),
    Case(
      "a type narrower than its column is cast to it, and is no change, under fail",
      Seq(whole(Orders, "v" -> IntegerType, "total" -> DecimalType(10, 2), "ratio" -> FloatType)),
      Some(table("v" -> LongType, "total" -> DecimalType(12, 2), "ratio" -> DoubleType)),
      SchemaPolicy.Default,
      unchanged(
        column("v", LongType, "v"),
        column("total", DecimalType(12, 2), "total"),
        column("ratio", DoubleType, "ratio")
      )
    ),
    Case(
      "under fail, files of int and of bigint refuse a table of int",
      Seq(whole(A, "v" -> IntegerType), whole(B, "v" -> LongType)),
      Some(table("v" -> IntegerType)),
      SchemaPolicy.Default,
      Left(Vector(TypeChanged("v", IntegerType, LongType, B)))
    ),
    Case(
      "under fail, files of int and of bigint are taken by a table of bigint, the int cast",
      Seq(whole(A, "v" -> IntegerType), whole(B, "v" -> LongType)),
      Some(table("v" -> LongType)),
      SchemaPolicy.Default,
      unchanged(column("v", LongType, "v"))
    ),
    Case(
      "under widen, files of int and of bigint widen a table of int",
      Seq(whole(A, "v" -> IntegerType), whole(B, "v" -> LongType)),
      Some(table("v" -> IntegerType)),
      Widen,
      Right(
        Adjustment(
          Vector(column("v", LongType, "v")),
          Vector.empty,
          SchemaChange.Unchanged.copy(widened =
            Vector(SchemaChange.Widening("v", IntegerType, LongType))
          )
        )
      )
    ),
    Case(
      "under widen, a wider type of a table of a database widens its column",
      Seq(whole(Orders, "id" -> IntegerType, "total" -> DecimalType(14, 4))),
      Some(table("id" -> IntegerType, "total" -> DecimalType(10, 2))),
      Widen,
      Right(
        Adjustment(
          Vector(column("id", IntegerType, "id"), column("total", DecimalType(14, 4), "total")),
          Vector.empty,
          SchemaChange.Unchanged.copy(
            widened = Vector(SchemaChange.Widening("total", DecimalType(10, 2), DecimalType(14, 4)))
          )
        )
      )
    ),
    Case(
      "under fail, a wider type is refused",
      Seq(whole(Orders, "total" -> DecimalType(14, 4))),
      Some(table("total" -> DecimalType(10, 2))),
      SchemaPolicy.Default,
      Left(Vector(TypeChanged("total", DecimalType(10, 2), DecimalType(14, 4), Orders)))
    ),
    Case(
      "a short to an int is a widening as any other, which Delta would make by itself",
      Seq(whole(Orders, "qty" -> IntegerType)),
      Some(table("qty" -> ShortType)),
      SchemaPolicy.Default,
      Left(Vector(TypeChanged("qty", ShortType, IntegerType, Orders)))
    ),
    Case(
      "a change that is no widening is refused under widen: a long to a double",
      Seq(whole(Orders, "v" -> DoubleType)),
      Some(table("v" -> LongType)),
      Widen,
      Left(Vector(Incompatible("v", LongType, DoubleType, Orders)))
    ),
    Case(
      "a date to a timestamp without a zone is no widening of the engine's",
      Seq(whole(A, "day" -> TimestampNTZType)),
      Some(table("day" -> DateType)),
      Widen,
      Left(Vector(Incompatible("day", DateType, TimestampNTZType, A)))
    ),
    Case(
      "a change of kind is refused under widen",
      Seq(whole(A, "v" -> StringType)),
      Some(table("v" -> IntegerType)),
      Widen,
      Left(Vector(Incompatible("v", IntegerType, StringType, A)))
    ),
    Case(
      "under widen, a field of a struct widened is a change within its column, by its path",
      Seq(whole(A, "s" -> ddl("STRUCT<a: BIGINT, b: STRING>"))),
      Some(table("s" -> ddl("STRUCT<a: INT, b: STRING>"))),
      Widen,
      Right(
        Adjustment(
          Vector(column("s", ddl("STRUCT<a: BIGINT, b: STRING>"), "s")),
          Vector.empty,
          changed(widened = Vector(Within.Widened(at("s", "a"), IntegerType, LongType)))
        )
      )
    ),
    Case(
      // A limit (discovery §20): a field within a struct is matched case aside, and the key of a
      // map is compared whole, by its names as written.
      "the key of a map that is a struct with a field in another case is refused, under widen too",
      Seq(whole(A, "m" -> ddl("MAP<STRUCT<A: INT>, STRING>"))),
      Some(table("m" -> ddl("MAP<STRUCT<a: INT>, STRING>"))),
      Widen,
      Left(
        Vector(
          Incompatible("m", ddl("STRUCT<a: INT>"), ddl("STRUCT<A: INT>"), A, path("{key}"))
        )
      )
    ),
    Case(
      "under widen, the nulls that the table takes inside a column are kept, and those of the read",
      Seq(
        whole(
          A,
          "s" -> ddl("STRUCT<a: BIGINT NOT NULL, b: STRING>"),
          "l" -> ArrayType(LongType, containsNull = false),
          "m" -> MapType(StringType, LongType, valueContainsNull = true)
        )
      ),
      Some(
        table(
          "s" -> ddl("STRUCT<a: INT, b: STRING NOT NULL>"),
          "l" -> ArrayType(IntegerType, containsNull = true),
          "m" -> MapType(StringType, IntegerType, valueContainsNull = false)
        )
      ),
      Widen,
      Right(
        Adjustment(
          Vector(
            column("s", ddl("STRUCT<a: BIGINT, b: STRING>"), "s"),
            column("l", ArrayType(LongType, containsNull = true), "l"),
            column("m", MapType(StringType, LongType, valueContainsNull = true), "m")
          ),
          Vector.empty,
          changed(widened =
            Vector(
              Within.Widened(at("s", "a"), IntegerType, LongType),
              Within.Widened(at("l", "{element}"), IntegerType, LongType),
              Within.Widened(at("m", "{value}"), IntegerType, LongType)
            )
          )
        )
      )
    ),
    // --- Columns that the table does not have ----------------------------------------------------
    Case(
      "under add, new columns go at the end of the table, in the order of the read",
      Seq(whole(A, "b" -> StringType, "id" -> StringType, "c" -> StringType)),
      Some(table("id" -> StringType)),
      SchemaPolicy.Default,
      Right(
        Adjustment(
          Vector(
            column("id", StringType, "id"),
            column("b", StringType, "b"),
            column("c", StringType, "c")
          ),
          Vector.empty,
          SchemaChange.Unchanged.copy(added =
            Vector(StructField("b", StringType), StructField("c", StringType))
          )
        )
      )
    ),
    Case(
      "under rescue, a new column is rescued, and a table of types is given _rescued_data",
      Seq(whole(Orders, "id" -> IntegerType, "note" -> StringType)),
      Some(table("id" -> IntegerType)),
      policy(onNewColumn = OnNewColumn.Rescue),
      Right(
        Adjustment(
          Vector(column("id", IntegerType, "id")),
          Vector(column("note", StringType, "note")),
          SchemaChange.Unchanged.copy(rescued = Vector("note"), rescuedData = true)
        )
      )
    ),
    Case(
      "under rescue, a table that has _rescued_data already is given nothing",
      Seq(whole(A, "id" -> StringType, "note" -> StringType)),
      Some(
        table(
          "id" -> StringType,
          EngineColumns.SourceFile -> StringType,
          EngineColumns.RescuedData -> StringType
        )
      ),
      policy(onNewColumn = OnNewColumn.Rescue),
      Right(
        Adjustment(
          Vector(column("id", StringType, "id")),
          Vector(column("note", StringType, "note")),
          SchemaChange.Unchanged.copy(rescued = Vector("note"))
        )
      )
    ),
    Case(
      "under rescue, a column that holds personal data or is masked is refused, case aside",
      Seq(
        whole(A, "id" -> StringType, "Email" -> StringType, "phone" -> StringType),
        whole(B, "id" -> StringType, "national_id" -> StringType, "note" -> StringType)
      ),
      Some(table("id" -> StringType)),
      Rescue,
      Left(
        Vector(
          PersonalRescued("Email", StringType, A, "email"),
          PersonalRescued("phone", StringType, A, "phone"),
          PersonalRescued("national_id", StringType, B, "national_id")
        )
      ),
      Declared
    ),
    Case(
      "under rescue, a column renamed to one that is masked is refused under its name in Bronze",
      Seq(whole(Orders, "id" -> IntegerType, "tel" -> StringType, "email_old" -> StringType)),
      Some(table("id" -> IntegerType)),
      policy(onNewColumn = OnNewColumn.Rescue, renames = Seq("tel" -> "phone")),
      Left(Vector(PersonalRescued("phone", StringType, Orders, "phone"))),
      Declared
    ),
    Case(
      "under rescue, a column declared with nothing to hide is rescued, and one in the table kept",
      Seq(whole(Orders, "id" -> IntegerType, "email" -> StringType, "nick" -> StringType)),
      Some(table("id" -> IntegerType, "email" -> StringType)),
      Rescue,
      Right(
        Adjustment(
          Vector(column("id", IntegerType, "id"), column("email", StringType, "email")),
          Vector(column("nick", StringType, "nick")),
          SchemaChange.Unchanged.copy(rescued = Vector("nick"), rescuedData = true)
        )
      ),
      Declared
    ),
    Case(
      "under add, a column that holds personal data is added as any other",
      Seq(whole(Orders, "id" -> IntegerType, "email" -> StringType)),
      Some(table("id" -> IntegerType)),
      policy(),
      Right(
        Adjustment(
          Vector(column("id", IntegerType, "id"), column("email", StringType, "email")),
          Vector.empty,
          SchemaChange.Unchanged.copy(added = Vector(StructField("email", StringType)))
        )
      ),
      Declared
    ),
    Case(
      "a rename written in another form of Unicode than its column is refused",
      Seq(whole(A, "id" -> StringType, Nfd -> StringType)),
      Some(table("id" -> StringType)),
      policy(renames = Seq(Nfc -> "nandu")),
      Left(Vector(RenameInAnotherForm(Nfc, Nfd, A)))
    ),
    Case(
      "a rename in each form takes the column of its form, and the other says nothing",
      Seq(whole(A, "id" -> StringType, Nfd -> StringType)),
      Some(table("id" -> StringType)),
      policy(renames = Seq(Nfc -> "nandu", Nfd -> "nandu_d")),
      Right(
        Adjustment(
          Vector(column("id", StringType, "id"), column("nandu_d", StringType, Nfd)),
          Vector.empty,
          SchemaChange.Unchanged.copy(added = Vector(StructField("nandu_d", StringType)))
        )
      )
    ),
    Case(
      "under fail, a new column is refused, with the part that has it first",
      Seq(whole(A, "id" -> StringType), whole(B, "id" -> StringType, "note" -> StringType)),
      Some(table("id" -> StringType)),
      policy(onNewColumn = OnNewColumn.Fail),
      Left(Vector(NewColumn("note", StringType, B)))
    ),
    // --- Columns that the read does not have ------------------------------------------------------
    Case(
      "under null, a column that the read lacks is written with nothing in it",
      Seq(whole(Orders, "id" -> IntegerType)),
      Some(table("id" -> IntegerType, "total" -> DecimalType(10, 2))),
      SchemaPolicy.Default,
      Right(
        Adjustment(
          Vector(column("id", IntegerType, "id"), column("total", DecimalType(10, 2))),
          Vector.empty,
          SchemaChange.Unchanged.copy(missing = Vector("total"))
        )
      )
    ),
    Case(
      "under fail, a column that the read lacks is refused",
      Seq(whole(Orders, "id" -> IntegerType)),
      Some(table("id" -> IntegerType, "total" -> DecimalType(10, 2))),
      Fail,
      Left(Vector(MissingColumn("total", Vector(Orders))))
    ),
    Case(
      "under fail, each part is held to every column of the table, whatever the others have",
      Seq(
        whole(A, "id" -> StringType),
        whole(B, "id" -> StringType, "total" -> StringType),
        whole(C, "id" -> StringType)
      ),
      Some(table("id" -> StringType, "total" -> StringType)),
      Fail,
      Left(Vector(MissingColumn("total", Vector(A, C))))
    ),
    Case(
      "under fail, a column that a part adds is one that each other part is held to",
      Seq(whole(A, "id" -> StringType, "note" -> StringType), whole(B, "id" -> StringType)),
      Some(table("id" -> StringType)),
      Fail,
      Left(Vector(MissingColumn("note", Vector(B), Some(A))))
    ),
    Case(
      "under fail, a batch that makes its table is held to the columns that it makes it with",
      Seq(whole(A, "id" -> StringType), whole(B, "ID" -> StringType, "note" -> StringType)),
      None,
      Fail,
      Left(Vector(MissingColumn("note", Vector(A), Some(B))))
    ),
    Case(
      "under fail, a column rescued is not of the table, and no part is held to it",
      Seq(whole(A, "id" -> StringType, "note" -> StringType), whole(B, "id" -> StringType)),
      Some(table("id" -> StringType)),
      policy(onNewColumn = OnNewColumn.Rescue, onMissingColumn = OnMissingColumn.Fail),
      Right(
        Adjustment(
          Vector(column("id", StringType, "id")),
          Vector(column("note", StringType, "note")),
          SchemaChange.Unchanged.copy(rescued = Vector("note"), rescuedData = true)
        )
      )
    ),
    Case(
      "under fail, a part with no record is held to no column that it lacks",
      Seq(whole(A, "id" -> StringType, "total" -> StringType), rowless(B, "id" -> StringType)),
      Some(table("id" -> StringType, "total" -> StringType)),
      Fail,
      unchanged(column("id", StringType, "id"), column("total", StringType, "total"))
    ),
    Case(
      "under fail, a part with no record that has a column more holds no other part to it",
      Seq(whole(A, "id" -> StringType), rowless(B, "id" -> StringType, "note" -> StringType)),
      Some(table("id" -> StringType)),
      Fail,
      unchanged(column("id", StringType, "id"))
    ),
    Case(
      "under fail, a part with no record is held to no field within a column that it lacks",
      Seq(
        whole(A, "s" -> ddl("STRUCT<a: INT, b: STRING>")),
        rowless(B, "s" -> ddl("STRUCT<a: INT>"))
      ),
      Some(table("s" -> ddl("STRUCT<a: INT, b: STRING>"))),
      Fail,
      unchanged(column("s", ddl("STRUCT<a: INT, b: STRING>"), "s"))
    ),
    // --- A part with no record: what it has is no part of the decision ------------------------
    Case(
      "under add, a column that only a part with no record has is not added",
      Seq(whole(A, "id" -> StringType), rowless(B, "id" -> StringType, "note" -> StringType)),
      Some(table("id" -> StringType)),
      SchemaPolicy.Default,
      unchanged(column("id", StringType, "id"))
    ),
    Case(
      "under fail, a new column that only a part with no record has is not refused",
      Seq(whole(A, "id" -> StringType), rowless(B, "id" -> StringType, "note" -> StringType)),
      Some(table("id" -> StringType)),
      policy(onNewColumn = OnNewColumn.Fail),
      unchanged(column("id", StringType, "id"))
    ),
    Case(
      "under rescue, a column only a part with no record has is not rescued, nor _rescued_data made",
      Seq(whole(A, "id" -> IntegerType), rowless(B, "id" -> IntegerType, "note" -> StringType)),
      Some(table("id" -> IntegerType)),
      Rescue,
      unchanged(column("id", IntegerType, "id"))
    ),
    Case(
      "a field within a column that only a part with no record has is not added",
      Seq(
        whole(A, "s" -> ddl("STRUCT<a: INT>")),
        rowless(B, "s" -> ddl("STRUCT<a: INT, b: STRING>"))
      ),
      Some(table("s" -> ddl("STRUCT<a: INT>"))),
      SchemaPolicy.Default,
      unchanged(column("s", ddl("STRUCT<a: INT>"), "s"))
    ),
    Case(
      "under null, a column of the table that only a part with no record has is missing",
      Seq(whole(A, "id" -> StringType), rowless(B, "id" -> StringType, "total" -> StringType)),
      Some(table("id" -> StringType, "total" -> StringType)),
      SchemaPolicy.Default,
      Right(
        Adjustment(
          Vector(column("id", StringType, "id"), column("total", StringType)),
          Vector.empty,
          SchemaChange.Unchanged.copy(missing = Vector("total"))
        )
      )
    ),
    Case(
      "a type of a part with no record that neither widens to the other is not of the batch",
      Seq(whole(A, "v" -> IntegerType), rowless(B, "v" -> StringType)),
      Some(table("v" -> IntegerType)),
      Widen,
      unchanged(column("v", IntegerType, "v"))
    ),
    Case(
      "under widen, a wider type of a part with no record widens nothing",
      Seq(whole(A, "v" -> IntegerType), rowless(B, "v" -> LongType)),
      Some(table("v" -> IntegerType)),
      Widen,
      unchanged(column("v", IntegerType, "v"))
    ),
    Case(
      "names that Bronze cannot have, of a part with no record, refuse nothing",
      Seq(
        whole(A, "id" -> StringType),
        rowless(B, "id" -> StringType, "a b" -> StringType, "_run_id" -> StringType)
      ),
      Some(table("id" -> StringType)),
      SchemaPolicy.Default,
      unchanged(column("id", StringType, "id"))
    ),
    Case(
      "under fail, a batch makes its table without a column that only a part with no record has",
      Seq(rowless(A, "id" -> StringType, "note" -> StringType), whole(B, "id" -> StringType)),
      None,
      Fail,
      unchanged(column("id", StringType, "id"))
    ),
    Case(
      "with no table, a column has the spelling of the first part with a record",
      Seq(rowless(A, "ID" -> StringType), whole(B, "id" -> StringType)),
      None,
      SchemaPolicy.Default,
      unchanged(column("id", StringType, "id"))
    ),
    Case(
      "under fail, the records of JSON are held as one: a column that one of them has is there",
      Seq(sparse(A, "id" -> StringType, "total" -> StringType), sparse(B, "id" -> StringType)),
      Some(table("id" -> StringType, "total" -> StringType)),
      Fail,
      unchanged(column("id", StringType, "id"), column("total", StringType, "total"))
    ),
    Case(
      "under fail, a column that no record of JSON has is refused, as the read's",
      Seq(sparse(A, "id" -> StringType), sparse(B, "id" -> StringType)),
      Some(table("id" -> StringType, "total" -> StringType)),
      Fail,
      Left(Vector(MissingColumn("total", Vector.empty)))
    ),
    Case(
      "under null, a part without a column that another has is no change: missing is the batch's",
      Seq(whole(A, "id" -> StringType, "total" -> StringType), whole(B, "id" -> StringType)),
      Some(table("id" -> StringType, "total" -> StringType)),
      SchemaPolicy.Default,
      unchanged(column("id", StringType, "id"), column("total", StringType, "total"))
    ),
    // --- Names ------------------------------------------------------------------------------------
    Case(
      "a rename gives a column of the source its name in Bronze, matched exactly",
      Seq(whole(Orders, "cust_name" -> StringType, "CUST_NAME" -> StringType)),
      Some(table("customer" -> StringType)),
      policy(renames = Seq("cust_name" -> "customer")),
      Right(
        Adjustment(
          Vector(
            column("customer", StringType, "cust_name"),
            column("CUST_NAME", StringType, "CUST_NAME")
          ),
          Vector.empty,
          SchemaChange.Unchanged.copy(added = Vector(StructField("CUST_NAME", StringType)))
        )
      )
    ),
    Case(
      "two names of one rename in two files are one column",
      Seq(whole(A, "old" -> StringType), whole(B, "new" -> StringType)),
      Some(table("new" -> StringType)),
      policy(renames = Seq("old" -> "new")),
      unchanged(column("new", StringType, "old", "new"))
    ),
    Case(
      "two names of one rename in one row refuse the batch",
      Seq(whole(A, "old" -> StringType, "new" -> StringType)),
      Some(table("new" -> StringType)),
      policy(renames = Seq("old" -> "new")),
      Left(Vector(RenamedTogether(Vector("old", "new"), "new", A)))
    ),
    Case(
      "two names of one rename in records of JSON are left to the read, which knows each record",
      Seq(sparse(A, "old" -> StringType, "new" -> StringType)),
      Some(table("new" -> StringType)),
      policy(renames = Seq("old" -> "new")),
      unchanged(column("new", StringType, "old", "new"))
    ),
    Case(
      "two columns of one row that differ only in their case refuse the batch",
      Seq(whole(A, "id" -> StringType, "ID" -> StringType)),
      None,
      SchemaPolicy.Default,
      Left(Vector(OneNameTwice(Vector("id", "ID"), A)))
    ),
    Case(
      "fields of JSON that differ only in their case are one column, of the spelling of the table",
      Seq(sparse(A, "id" -> StringType, "ID" -> StringType)),
      Some(table("Id" -> StringType)),
      SchemaPolicy.Default,
      unchanged(column("Id", StringType, "id", "ID"))
    ),
    Case(
      "a column under a name of the engine's is refused, case aside",
      Seq(whole(A, "_run_id" -> StringType, "_SOURCE_FILE" -> StringType, "id" -> StringType)),
      Some(table("id" -> StringType)),
      SchemaPolicy.Default,
      Left(Vector(EngineName("_run_id", "_run_id"), EngineName("_SOURCE_FILE", "_source_file")))
    ),
    Case(
      "a column under a name of the engine's is taken under another, by a rename",
      Seq(whole(A, "_run_id" -> StringType)),
      Some(table("source_run" -> StringType)),
      policy(renames = Seq("_run_id" -> "source_run")),
      unchanged(column("source_run", StringType, "_run_id"))
    ),
    Case(
      "a name that a table of Delta cannot have is refused, and taken under another by a rename",
      Seq(whole(A, "first name" -> StringType, "last;name" -> StringType)),
      None,
      policy(renames = Seq("first name" -> "first_name")),
      Left(Vector(NameRefused("last;name")))
    ),
    Case(
      "names that a table of Delta takes are taken as they are",
      Seq(
        whole(
          A,
          "a\"b" -> StringType,
          "it's" -> StringType,
          "t`ick" -> StringType,
          "a.b" -> StringType,
          "ñandú" -> StringType
        )
      ),
      None,
      SchemaPolicy.Default,
      unchanged(
        column("a\"b", StringType, "a\"b"),
        column("it's", StringType, "it's"),
        column("t`ick", StringType, "t`ick"),
        column("a.b", StringType, "a.b"),
        column("ñandú", StringType, "ñandú")
      )
    ),
    Case(
      "a rename takes a column in another case, where its part has no column of the old name",
      Seq(
        whole(A, "id" -> StringType, "Email" -> StringType),
        whole(B, "id" -> StringType, "EMAIL" -> StringType)
      ),
      None,
      policy(renames = Seq("Email" -> "mail")),
      unchanged(column("id", StringType, "id"), column("mail", StringType, "Email", "EMAIL"))
    ),
    Case(
      "renames of one name, case aside, that give other names refuse a column written as neither",
      Seq(whole(A, "id" -> StringType, "EMAIL" -> StringType)),
      Some(table("id" -> StringType)),
      policy(renames = Seq("Email" -> "mail", "email" -> "contact")),
      Left(Vector(RenameUnclear("EMAIL", Vector("Email", "email"), A)))
    ),
    Case(
      "renames of one name, case aside, that give one name take a column written as neither",
      Seq(whole(A, "id" -> StringType, "EMAIL" -> StringType)),
      None,
      policy(renames = Seq("Email" -> "mail", "email" -> "mail")),
      unchanged(column("id", StringType, "id"), column("mail", StringType, "EMAIL"))
    ),
    Case(
      "the spellings of a field of JSON are one column over the read, and are renamed together",
      Seq(
        sparse(A, "id" -> StringType, "Email" -> StringType),
        sparse(B, "id" -> StringType, "email" -> StringType)
      ),
      None,
      policy(renames = Seq("Email" -> "mail")),
      unchanged(column("id", StringType, "id"), column("mail", StringType, "Email", "email"))
    ),
    Case(
      "the spellings of a field of JSON that renames give two names refuse the column, once",
      Seq(
        sparse(A, "id" -> StringType, "Email" -> StringType),
        sparse(B, "id" -> StringType, "email" -> StringType)
      ),
      None,
      policy(renames = Seq("Email" -> "mail", "email" -> "contact")),
      Left(Vector(RenameUnclear("Email", Vector("Email", "email"), A)))
    ),
    // --- Within a column (ADR-0027) --------------------------------------------------------------
    Case(
      "under add, a field that the table does not have is added at the end of its struct",
      Seq(whole(A, "s" -> ddl("STRUCT<b: STRING, a: INT>"))),
      Some(table("s" -> ddl("STRUCT<a: INT>"))),
      Widen,
      Right(
        Adjustment(
          Vector(column("s", ddl("STRUCT<a: INT, b: STRING>"), "s")),
          Vector.empty,
          changed(added = Vector(Within.Added(at("s", "b"), StringType)))
        )
      )
    ),
    Case(
      "under add, a field is added within the elements of an array and the values of a map",
      Seq(
        whole(
          A,
          "l" -> ddl("ARRAY<STRUCT<a: INT, b: STRING>>"),
          "m" -> ddl("MAP<STRING, STRUCT<a: INT, b: STRING>>")
        )
      ),
      Some(table("l" -> ddl("ARRAY<STRUCT<a: INT>>"), "m" -> ddl("MAP<STRING, STRUCT<a: INT>>"))),
      SchemaPolicy.Default,
      Right(
        Adjustment(
          Vector(
            column("l", ddl("ARRAY<STRUCT<a: INT, b: STRING>>"), "l"),
            column("m", ddl("MAP<STRING, STRUCT<a: INT, b: STRING>>"), "m")
          ),
          Vector.empty,
          changed(added =
            Vector(
              Within.Added(at("l", "{element}", "b"), StringType),
              Within.Added(at("m", "{value}", "b"), StringType)
            )
          )
        )
      )
    ),
    Case(
      "the fields of a struct are paired by name, in any order or case, under the table's spelling",
      Seq(whole(A, "s" -> ddl("STRUCT<B: STRING, A: INT>"))),
      Some(table("s" -> ddl("STRUCT<a: INT, b: STRING>"))),
      policy(OnNewColumn.Fail, OnMissingColumn.Fail, OnTypeChange.Fail),
      unchanged(column("s", ddl("STRUCT<a: INT, b: STRING>"), "s"))
    ),
    Case(
      "under null, a field of the table that the read lacks has nothing, and is said by its path",
      Seq(whole(A, "s" -> ddl("STRUCT<a: INT>"))),
      Some(table("s" -> ddl("STRUCT<a: INT, b: STRING>"))),
      SchemaPolicy.Default,
      Right(
        Adjustment(
          Vector(column("s", ddl("STRUCT<a: INT, b: STRING>"), "s")),
          Vector.empty,
          changed(missing = Vector(at("s", "b")))
        )
      )
    ),
    Case(
      "under fail, a field of the table that a part lacks is refused by the part, and its path",
      Seq(
        whole(A, "s" -> ddl("STRUCT<a: INT, b: STRING>")),
        whole(B, "s" -> ddl("STRUCT<a: INT>"))
      ),
      Some(table("s" -> ddl("STRUCT<a: INT, b: STRING>"))),
      Fail,
      Left(Vector(MissingColumn("s", Vector(B), None, path("b"))))
    ),
    Case(
      "under fail, a field that one part adds within a column is one that each other part needs",
      Seq(
        whole(A, "s" -> ddl("STRUCT<a: INT, b: STRING>")),
        whole(B, "s" -> ddl("STRUCT<a: INT>"))
      ),
      Some(table("s" -> ddl("STRUCT<a: INT>"))),
      Fail,
      Left(Vector(MissingColumn("s", Vector(B), Some(A), path("b"))))
    ),
    Case(
      "under fail, a part that lacks a struct is refused for it once, and not for its fields",
      Seq(whole(A, "s" -> ddl("STRUCT<a: INT>"))),
      Some(table("s" -> ddl("STRUCT<a: INT, t: STRUCT<x: INT, y: INT>>"))),
      Fail,
      Left(Vector(MissingColumn("s", Vector(A), None, path("t"))))
    ),
    Case(
      "under fail of on_new_column, a field that the table does not have is refused by its path",
      Seq(whole(A, "s" -> ddl("STRUCT<a: INT, b: STRING>"))),
      Some(table("s" -> ddl("STRUCT<a: INT>"))),
      policy(onNewColumn = OnNewColumn.Fail),
      Left(Vector(NewColumn("s", StringType, A, path("b"))))
    ),
    Case(
      "under rescue, the leaves that the table does not have are rescued by their path, alone",
      Seq(
        whole(
          A,
          "s" -> ddl("STRUCT<a: INT, b: STRING, t: STRUCT<x: INT, y: INT>>"),
          "l" -> ddl("ARRAY<STRUCT<a: INT, c: INT>>")
        )
      ),
      Some(
        table("s" -> ddl("STRUCT<a: INT, t: STRUCT<x: INT>>"), "l" -> ddl("ARRAY<STRUCT<a: INT>>"))
      ),
      Rescue,
      Right(
        Adjustment(
          Vector(
            column("s", ddl("STRUCT<a: INT, t: STRUCT<x: INT>>"), "s"),
            column("l", ddl("ARRAY<STRUCT<a: INT>>"), "l")
          ),
          Vector(
            column("s", ddl("STRUCT<b: STRING, t: STRUCT<y: INT>>"), "s"),
            column("l", ddl("ARRAY<STRUCT<c: INT>>"), "l")
          ),
          SchemaChange.Unchanged.copy(
            rescuedData = true,
            within = Within(
              Vector.empty,
              Vector.empty,
              Vector(at("s", "b"), at("s", "t", "y"), at("l", "{element}", "c")),
              Vector.empty
            )
          )
        )
      )
    ),
    Case(
      "under rescue, a column of personal data with a leaf that the table does not have is refused",
      Seq(whole(A, "email" -> ddl("STRUCT<address: STRING, note: STRING>"))),
      Some(table("email" -> ddl("STRUCT<address: STRING>"))),
      Rescue,
      Left(Vector(PersonalRescued("email", StringType, A, "email", path("note")))),
      Declared
    ),
    Case(
      "under widen, the key of a map is widened as a leaf is",
      Seq(whole(A, "m" -> ddl("MAP<BIGINT, STRING>"))),
      Some(table("m" -> ddl("MAP<INT, STRING>"))),
      Widen,
      Right(
        Adjustment(
          Vector(column("m", ddl("MAP<BIGINT, STRING>"), "m")),
          Vector.empty,
          changed(widened = Vector(Within.Widened(at("m", "{key}"), IntegerType, LongType)))
        )
      )
    ),
    Case(
      "under fail, the key of a map widened is refused as any widening is",
      Seq(whole(A, "m" -> ddl("MAP<BIGINT, STRING>"))),
      Some(table("m" -> ddl("MAP<INT, STRING>"))),
      SchemaPolicy.Default,
      Left(Vector(TypeChanged("m", IntegerType, LongType, A, path("{key}"))))
    ),
    Case(
      "a change of the key of a map that is no widening is refused under any policy",
      Seq(
        whole(
          A,
          "m" -> ddl("MAP<STRUCT<a: INT, b: INT>, STRING>"),
          "n" -> ddl("MAP<STRING, STRING>")
        )
      ),
      Some(table("m" -> ddl("MAP<STRUCT<a: INT>, STRING>"), "n" -> ddl("MAP<INT, STRING>"))),
      Widen,
      Left(
        Vector(
          Incompatible("m", ddl("STRUCT<a: INT>"), ddl("STRUCT<a: INT, b: INT>"), A, path("{key}")),
          Incompatible("n", IntegerType, StringType, A, path("{key}"))
        )
      )
    ),
    Case(
      "a change of kind within a column is refused by its path",
      Seq(whole(A, "s" -> ddl("STRUCT<a: STRUCT<x: INT>>"))),
      Some(table("s" -> ddl("STRUCT<a: INT>"))),
      Widen,
      Left(Vector(Incompatible("s", IntegerType, ddl("STRUCT<x: INT>"), A, path("a"))))
    ),
    Case(
      "within a batch, structs of other fields are one column, of the fields of all of them",
      Seq(
        whole(A, "s" -> ddl("STRUCT<a: INT>"), "l" -> ddl("ARRAY<STRUCT<a: INT>>")),
        whole(B, "S" -> ddl("STRUCT<A: INT, b: STRING>"), "l" -> ddl("ARRAY<STRUCT<c: INT>>"))
      ),
      None,
      SchemaPolicy.Default,
      unchanged(
        column("s", ddl("STRUCT<a: INT, b: STRING>"), "s", "S"),
        column("l", ddl("ARRAY<STRUCT<a: INT, c: INT>>"), "l")
      )
    ),
    Case(
      "within a batch, a leaf of a type and of its widening is of the wider",
      Seq(whole(A, "s" -> ddl("STRUCT<a: INT>")), whole(B, "s" -> ddl("STRUCT<a: BIGINT>"))),
      None,
      SchemaPolicy.Default,
      unchanged(column("s", ddl("STRUCT<a: BIGINT>"), "s"))
    ),
    Case(
      "within a batch, a leaf of two types that neither widens to the other is refused, by path",
      Seq(whole(A, "s" -> ddl("STRUCT<a: INT>")), whole(B, "s" -> ddl("STRUCT<a: STRING>"))),
      None,
      SchemaPolicy.Default,
      Left(Vector(TwoTypes("s", IntegerType, A, StringType, B, path("a"))))
    ),
    Case(
      "two fields of a struct whose names differ only in their case are refused, at any depth",
      Seq(whole(A, "s" -> ddl("STRUCT<t: STRUCT<x: INT, X: INT>>"))),
      None,
      SchemaPolicy.Default,
      Left(Vector(FieldTwice("s", path("t"), Vector("x", "X"), A)))
    ),
    Case(
      "a field whose name a table of Delta cannot have is refused, as no rename is of a field",
      Seq(whole(A, "s" -> StructType(Seq(StructField("a b", IntegerType))))),
      None,
      SchemaPolicy.Default,
      Left(Vector(FieldNameRefused("s", path("a b"), A)))
    ),
    // --- Every reason at once ---------------------------------------------------------------------
    Case(
      "every reason is given at once, in the order in which it is met",
      Seq(
        whole(A, "_batch_seq" -> LongType, "v" -> LongType, "note" -> StringType),
        whole(B, "v" -> StringType)
      ),
      Some(table("v" -> IntegerType, "total" -> DecimalType(10, 2))),
      policy(OnNewColumn.Fail, OnMissingColumn.Fail, OnTypeChange.Fail),
      Left(
        Vector(
          EngineName("_batch_seq", "_batch_seq"),
          TwoTypes("v", LongType, A, StringType, B),
          TypeChanged("v", IntegerType, LongType, A),
          MissingColumn("total", Vector(A, B)),
          NewColumn("note", StringType, A)
        )
      )
    ),
    // --- The names that the engine adds to a row of Silver (ADR-0028 §10) ------------------------
    Case(
      "a column under a name that the engine adds to a row of Silver is refused, however it is cased",
      Seq(
        whole(
          Orders,
          "id" -> IntegerType,
          "_is_deleted" -> BooleanType,
          "_Deleted_At" -> TimestampType,
          "_source_order" -> TimestampType,
          "_BRONZE_VERSION" -> LongType
        )
      ),
      None,
      SchemaPolicy.Default,
      Left(
        Vector(
          EngineName("_is_deleted", "_is_deleted"),
          EngineName("_Deleted_At", "_deleted_at"),
          EngineName("_source_order", "_source_order"),
          EngineName("_BRONZE_VERSION", "_bronze_version")
        )
      )
    ),
    Case(
      "a table with a column under a name of Silver's, from before it was one, refuses it too",
      Seq(whole(Orders, "id" -> IntegerType, "_is_deleted" -> BooleanType)),
      Some(table("id" -> IntegerType, "_is_deleted" -> BooleanType)),
      SchemaPolicy.Default,
      Left(Vector(EngineName("_is_deleted", "_is_deleted")))
    ),
    Case(
      "renamed, such a column goes to its new name, and the one of the table is a column that the read lacks",
      Seq(whole(Orders, "id" -> IntegerType, "_is_deleted" -> BooleanType)),
      Some(table("id" -> IntegerType, "_is_deleted" -> BooleanType)),
      policy(renames = Seq("_is_deleted" -> "is_deleted")),
      Right(
        Adjustment(
          Vector(
            column("id", IntegerType, "id"),
            column("_is_deleted", BooleanType),
            column("is_deleted", BooleanType, "_is_deleted")
          ),
          Vector.empty,
          SchemaChange.Unchanged.copy(
            added = Vector(StructField("is_deleted", BooleanType)),
            missing = Vector("_is_deleted")
          )
        )
      )
    ),
    Case(
      "and under fail the column of the table is held to, as any column of its source",
      Seq(whole(Orders, "id" -> IntegerType, "_is_deleted" -> BooleanType)),
      Some(table("id" -> IntegerType, "_is_deleted" -> BooleanType)),
      policy(onMissingColumn = OnMissingColumn.Fail, renames = Seq("_is_deleted" -> "is_deleted")),
      Left(Vector(MissingColumn("_is_deleted", Vector(Orders))))
    )
  )

  /** The widenings that `DeltaSchemaContractSpec` has Delta 4.4.1 make. */
  private val Taken = Seq(
    "TINYINT" -> "SMALLINT",
    "TINYINT" -> "INT",
    "TINYINT" -> "BIGINT",
    "SMALLINT" -> "INT",
    "SMALLINT" -> "BIGINT",
    "INT" -> "BIGINT",
    "FLOAT" -> "DOUBLE",
    "TINYINT" -> "DOUBLE",
    "SMALLINT" -> "DOUBLE",
    "INT" -> "DOUBLE",
    "TINYINT" -> "DECIMAL(10,0)",
    "SMALLINT" -> "DECIMAL(10,0)",
    "INT" -> "DECIMAL(10,0)",
    "INT" -> "DECIMAL(12,2)",
    "BIGINT" -> "DECIMAL(20,0)",
    "BIGINT" -> "DECIMAL(38,18)",
    "DECIMAL(10,2)" -> "DECIMAL(12,2)",
    "DECIMAL(10,2)" -> "DECIMAL(12,4)",
    "DECIMAL(10,2)" -> "DECIMAL(11,3)",
    "DECIMAL(10,2)" -> "DECIMAL(38,2)",
    "STRUCT<a: INT>" -> "STRUCT<a: BIGINT>",
    "ARRAY<INT>" -> "ARRAY<BIGINT>",
    "MAP<STRING, INT>" -> "MAP<STRING, BIGINT>"
  )

  /**
   * What it refuses, and a date to a timestamp without a zone, which it makes only where the
   * table has the feature of that type, and which the engine does not make (ADR-0025 §3).
   */
  private val NotTaken = Seq(
    "BIGINT" -> "DOUBLE",
    "INT" -> "FLOAT",
    "BIGINT" -> "FLOAT",
    "TINYINT" -> "FLOAT",
    "TINYINT" -> "DECIMAL(5,0)",
    "SMALLINT" -> "DECIMAL(5,0)",
    "INT" -> "DECIMAL(9,0)",
    "BIGINT" -> "DECIMAL(19,0)",
    "DECIMAL(10,2)" -> "DECIMAL(10,4)",
    "DECIMAL(10,2)" -> "DECIMAL(9,1)",
    "DECIMAL(10,2)" -> "DOUBLE",
    "DOUBLE" -> "DECIMAL(38,10)",
    "DATE" -> "TIMESTAMP",
    "DATE" -> "TIMESTAMP_NTZ",
    "TIMESTAMP" -> "TIMESTAMP_NTZ",
    "TIMESTAMP_NTZ" -> "TIMESTAMP",
    "BIGINT" -> "INT",
    "DOUBLE" -> "FLOAT",
    "DECIMAL(12,2)" -> "DECIMAL(10,2)",
    "TIMESTAMP_NTZ" -> "DATE",
    "INT" -> "STRING",
    "STRING" -> "INT",
    "BOOLEAN" -> "INT",
    "INT" -> "BOOLEAN",
    "DATE" -> "STRING",
    "STRING" -> "BINARY",
    "STRUCT<a: INT>" -> "STRUCT<a: INT, b: STRING>",
    "STRUCT<a: INT>" -> "STRUCT<b: BIGINT>",
    "MAP<INT, STRING>" -> "MAP<BIGINT, STRING>"
  )
}
