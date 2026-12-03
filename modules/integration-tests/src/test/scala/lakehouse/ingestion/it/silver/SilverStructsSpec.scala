package lakehouse.ingestion.it.silver

import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.time.Instant

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.silver.SilverPlan.{Range, Rebuild, Unreadable}
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * A field that Bronze adds within a struct, end to end (ADR-0027, ADR-0028 §12): a source of
 * files of Parquet with a struct, an array of structs and a map of structs, run into Bronze and
 * then into Silver by the service, on real tables through the coordinated LogStore. Silver
 * follows what Bronze took, by the same rule: in the merge of a range, and in the rebuild of a
 * range that Bronze widened.
 */
final class SilverStructsSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private def later(seconds: Long): Instant = anHourAgo.plusSeconds(seconds)

  /** A row of Parquet of `id`, with a struct, an array of it and a map of it, of `fields`. */
  private def nested(id: Int, fields: String): DataFrame =
    spark.sql(
      s"SELECT $id AS id, named_struct($fields) AS s, array(named_struct($fields)) AS l, " +
        s"map('k', named_struct($fields)) AS m"
    )

  /** A batch of Bronze of one file of Parquet, and the version of the table that it is at. */
  private def parquetToBronze(of: Source, file: String, rows: DataFrame, at: Instant): Long = {
    val written = Files.createTempDirectory("parquet-")
    rows.coalesce(1).write.mode("overwrite").parquet(written.toString)
    val part = Files.list(written).filter(_.toString.endsWith(".parquet")).findFirst().get
    val target = directoryOf(of).resolve(file)
    Files.copy(part, target)
    Files.setLastModifiedTime(target, FileTime.from(at))
    val batch = ingested(launch(of, service(at = at.plusSeconds(3600))))
    batch.outputs.find(_.table == of.targets.bronze.table).value.version.value
  }

  private def silverOf(of: Source): DataFrame = spark.read.format("delta").load(silver(of).uri)

  /** By id: each field, as text, in the struct, in the array and in the map, field by field. */
  private def fieldsOf(of: Source, fields: String*): Seq[(Int, Seq[Option[String]])] = {
    val paths = fields.flatMap(f => Seq(s"s.$f", s"l[0].$f", s"m['k'].$f"))
    silverOf(of)
      .selectExpr("id" +: paths.map(path => s"CAST($path AS STRING)"): _*)
      .collect()
      .toSeq
      .map(row => row.getInt(0) -> (1 to paths.size).map(i => Option(row.getString(i))))
      .sortBy(_._1)
  }

  test("a field that Bronze adds within a struct is added by the merge of the range that has it") {
    val source = orders(format = "parquet")
    val first = parquetToBronze(source, "a.parquet", nested(1, "'a', 'one'"), anHourAgo)
    ingested(toSilver(source))

    // A file whose structs have a field more, before the field of the table: Bronze adds it, under
    // its policy (add), and so does the merge of the range that has it, in its one commit.
    val second = parquetToBronze(source, "b.parquet", nested(2, "'b', 'x', 'a', 'two'"), later(60))
    val done = ingested(toSilver(source))

    planOf(source, 2) shouldBe Range(first, second, None)
    done.changed.schema.within.added.map(_.at.shown) shouldBe
      Vector("s.b", "l.{element}.b", "m.{value}.b")
    done.changed.schema.changesTable shouldBe true
    versionAt(silver(source)) shouldBe 1L
    silverOf(source).schema("s").dataType.sql shouldBe "STRUCT<a: STRING, b: STRING>"
    silverOf(source).schema("l").dataType.sql shouldBe "ARRAY<STRUCT<a: STRING, b: STRING>>"
    silverOf(source).schema("m").dataType.sql shouldBe "MAP<STRING, STRUCT<a: STRING, b: STRING>>"
    // Each value in its own field, and nothing in it in the row of before.
    fieldsOf(source, "a", "b") shouldBe Seq(
      1 -> (Seq.fill(3)(Some("one")) ++ Seq.fill(3)(None)),
      2 -> (Seq.fill(3)(Some("two")) ++ Seq.fill(3)(Some("x")))
    )
    toSilver(source) shouldBe a[Outcome.NothingNew]
  }

  test("a field that Bronze widens within a struct, beside one it adds, is widened by a rebuild") {
    val source = orders(format = "parquet", more = "schema: { on_type_change: widen }")
    parquetToBronze(source, "a.parquet", nested(1, "'n', CAST(1 AS INT)"), anHourAgo)
    ingested(toSilver(source))

    // A long within each struct, and a field more: Bronze widens and adds.
    parquetToBronze(
      source,
      "b.parquet",
      nested(2, s"'n', CAST(${Long.MaxValue} AS BIGINT), 'x', 'y'"),
      later(60)
    )
    val done = ingested(toSilver(source))

    // A range within which a field was widened is not read as change data: the run reads
    // Bronze whole (§2), widens each leaf, with type widening turned on, and adds each field.
    planOf(source, 2) match {
      case rebuild: Rebuild => rebuild.why shouldBe Some(Unreadable.TypeChanged)
      case other => fail(s"the range was planned: $other")
    }
    done.changed.typeWideningTurnedOn shouldBe true
    done.changed.schema.widened shouldBe empty
    done.changed.schema.within.widened.map(_.at.shown) shouldBe
      Vector("s.n", "l.{element}.n", "m.{value}.n")
    done.changed.schema.within.added.map(_.at.shown) shouldBe
      Vector("s.x", "l.{element}.x", "m.{value}.x")
    silverOf(source).schema("l").dataType.sql shouldBe "ARRAY<STRUCT<n: BIGINT, x: STRING>>"
    fieldsOf(source, "n", "x") shouldBe Seq(
      1 -> (Seq.fill(3)(Some("1")) ++ Seq.fill(3)(None)),
      2 -> (Seq.fill(3)(Some(Long.MaxValue.toString)) ++ Seq.fill(3)(Some("y")))
    )
    toSilver(source) shouldBe a[Outcome.NothingNew]
  }
}
