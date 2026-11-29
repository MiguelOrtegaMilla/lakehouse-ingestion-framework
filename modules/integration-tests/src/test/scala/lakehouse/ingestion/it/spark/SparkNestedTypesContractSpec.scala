package lakehouse.ingestion.it.spark

import lakehouse.ingestion.it.support.LocalSparkSuite
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * What Spark 4.1 does with a struct, the elements of an array and the values of a map whose
 * fields are not those of another: when rows of two shapes are joined by name, and when a value
 * is cast to another shape. The facts that the policy of a schema within a struct is built on
 * (discovery §17, P9.11; ADR-0027): what joins the groups of a batch of files, and what gives the
 * rows the shape of their table.
 *
 * Characterisation tests, as those of `SparkJsonLinesContractSpec` are, with no code of the
 * engine in them. An upgrade that changes one of these facts fails here, with the name of the
 * assumption that it breaks (ADR-0014, upgrade procedure).
 */
final class SparkNestedTypesContractSpec extends AnyFunSuite with Matchers with LocalSparkSuite {

  private def rows(sql: String): DataFrame = spark.sql(sql)

  /** The rows of two shapes joined by name, as the groups of a batch are, a missing field none. */
  private def joined(one: String, other: String): DataFrame =
    rows(one).unionByName(rows(other), allowMissingColumns = true)

  private def conditionOf(error: Throwable): Option[String] = error match {
    case spark: SparkThrowable => Option(spark.getCondition)
    case _ => None
  }

  // ---------------------------------------------------------------------------------------------
  // Rows of two shapes, joined by name
  // ---------------------------------------------------------------------------------------------

  test("rows joined by name have every field of a struct, a field that one lacks with nothing") {
    val both =
      joined("SELECT named_struct('a', 1) AS s", "SELECT named_struct('a', 2, 'b', 'x') AS s")

    both.schema.simpleString shouldBe "struct<s:struct<a:int,b:string>>"
    both.collect().toSeq shouldBe Seq(Row(Row(1, null)), Row(Row(2, "x")))
  }

  test("and so do the structs of the elements of an array") {
    val both = joined(
      "SELECT array(named_struct('a', 1)) AS s",
      "SELECT array(named_struct('a', 2, 'b', 'x')) AS s"
    )

    both.schema.simpleString shouldBe "struct<s:array<struct<a:int,b:string>>>"
    both.collect().toSeq shouldBe Seq(Row(Seq(Row(1, null))), Row(Seq(Row(2, "x"))))
  }

  test("but not those of the values of a map: rows of the two are refused") {
    val refused = intercept[AnalysisException] {
      joined(
        "SELECT map('k', named_struct('a', 1)) AS s",
        "SELECT map('k', named_struct('a', 2, 'b', 'x')) AS s"
      )
    }

    conditionOf(refused) shouldBe Some("INCOMPATIBLE_COLUMN_TYPE")
  }

  test("the fields of a struct are joined by their names, whatever their order or their case") {
    val reordered = joined(
      "SELECT named_struct('a', 'A1', 'b', 'B1') AS s",
      "SELECT named_struct('b', 'B2', 'a', 'A2') AS s"
    )
    reordered.schema.simpleString shouldBe "struct<s:struct<a:string,b:string>>"
    reordered.collect().toSeq shouldBe Seq(Row(Row("A1", "B1")), Row(Row("A2", "B2")))

    // Under the spelling of the first rows.
    val recased = joined("SELECT named_struct('a', 1) AS s", "SELECT named_struct('A', 2) AS s")
    recased.schema.simpleString shouldBe "struct<s:struct<a:int>>"
    recased.collect().toSeq shouldBe Seq(Row(Row(1)), Row(Row(2)))
  }

  test("a field of a struct of an int and of a long is joined as a long") {
    val both = joined(
      "SELECT named_struct('a', CAST(1 AS INT)) AS s",
      "SELECT named_struct('a', CAST(5000000000 AS BIGINT)) AS s"
    )

    both.schema.simpleString shouldBe "struct<s:struct<a:bigint>>"
    both.collect().toSeq shouldBe Seq(Row(Row(1L)), Row(Row(5000000000L)))
  }

  // ---------------------------------------------------------------------------------------------
  // A value cast to another shape
  // ---------------------------------------------------------------------------------------------

  test("a struct is not cast to one with a field more") {
    val refused = intercept[AnalysisException] {
      rows("SELECT named_struct('a', 1) AS s").selectExpr("CAST(s AS STRUCT<a: INT, b: STRING>)")
    }

    conditionOf(refused) shouldBe Some("DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION")
  }

  test("a struct is cast by the place of its fields, and not by their names") {
    // The value of a goes to b, and the other way round: nothing says so.
    rows("SELECT named_struct('a', 'A', 'b', 'B') AS s")
      .selectExpr("CAST(s AS STRUCT<b: STRING, a: STRING>) AS s")
      .selectExpr("s.a", "s.b")
      .head() shouldBe Row("B", "A")

    // Within the elements of an array too, and a field in another case takes the name cast to.
    rows("SELECT array(named_struct('a', 'A', 'b', 'B')) AS s")
      .selectExpr("CAST(s AS ARRAY<STRUCT<b: STRING, a: STRING>>) AS s")
      .selectExpr("s[0].a", "s[0].b")
      .head() shouldBe Row("B", "A")
    rows("SELECT named_struct('a', 1) AS s")
      .selectExpr("CAST(s AS STRUCT<A: INT>) AS s")
      .schema
      .simpleString shouldBe "struct<s:struct<A:int>>"
  }

  test("a field of a struct is cast to a wider type of the same place") {
    rows("SELECT named_struct('a', 1) AS s")
      .selectExpr("CAST(s AS STRUCT<a: BIGINT>) AS s")
      .collect()
      .toSeq shouldBe Seq(Row(Row(1L)))
  }
}
