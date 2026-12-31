package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{ConnectorKind, EngineColumns, Source}
import lakehouse.ingestion.core.control._
import lakehouse.ingestion.engine.IngestionService.Outcome
import lakehouse.ingestion.engine.delta.{BatchWrite, SchemaChange}
import lakehouse.ingestion.engine.operator.OperatorActions
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.scalatest.Assertion
import org.scalatest.exceptions.TestFailedException
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The table of Silver that the configuration gives to one source, end to end (ADR-0028 §9, §12,
 * §13): its rebuild overwrites the whole table, so a change of the configuration that no
 * overwrite of the rows of one source could follow, another type of a column or another
 * partitioning, is made by the rebuild after a reset; and the rebuild is refused where the table
 * has rows of another source, which it would take away. Each the same in a session whose
 * overwrites are dynamic, as the rebuild says its mode (P10.12). By the service, on real tables through
 * the coordinated LogStore, with a real control plane and the actions of an operator.
 */
final class SilverOneSourceSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  private val asked = OperatorRequest.of("ops.oncall", "the source changed in Silver").value

  /** A reset of the state of the source in Silver, done. */
  private def reset(of: Source): Assertion =
    actions.resetSilver(of, versionOf(of), asked) shouldBe a[OperatorActions.Outcome.Done]

  private def silverOf(of: Source): DataFrame = spark.read.format("delta").load(silver(of).uri)

  /** `body`, in a session whose overwrites are dynamic. */
  private def dynamically[A](body: => A): A = {
    spark.conf.set(PartitionOverwrite, "dynamic")
    try body
    finally spark.conf.unset(PartitionOverwrite)
  }

  private val PartitionOverwrite = "spark.sql.sources.partitionOverwriteMode"

  private def operations(of: Source): Seq[String] =
    DeltaLog.forTable(spark, silver(of).uri).getChanges(0L).toSeq.flatMap { case (_, actions) =>
      actions.collectFirst { case info: CommitInfo => info.operation }
    }

  test("a type that the configuration changes is given to the table by the rebuild after a reset") {
    val typed = orders(columns = "amount: { silver: { type: int } }")
    val first = toBronze(typed, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(typed))
    silverOf(typed).schema("amount").dataType shouldBe IntegerType

    // Text now, which no widening of a number gives: refused, as any change of the type of a
    // column is, until a reset; and the rebuild after it writes the table whole, with the type.
    val text = orders(id = typed.id.value, columns = "amount: { silver: { type: string } }")
    failed(toSilver(text)).failure shouldBe FailureClass.Permanent
    reset(text)
    // The reset says the state that it sets in the table, in a commit of its own
    // (ADR-0037 §9).
    val said = versionAt(silver(text))
    val rebuilt = ingested(toSilver(text))

    rebuilt.changed.schema.retyped shouldBe
      Vector(SchemaChange.Widening("amount", IntegerType, StringType))
    rebuilt.changed.typeWideningTurnedOn shouldBe false
    silverOf(text).schema("amount").dataType shouldBe StringType
    silverRows(text) shouldBe Seq(("1", "10", first, 2L), ("2", "20", first, 2L))
    // One commit, which overwrote the table.
    versionAt(silver(text)) shouldBe said + 1
    toSilver(text) shouldBe a[Outcome.NothingNew]
  }

  test("a partitioning that the configuration changes is given to the table first, after a reset") {
    val source = orders()
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))

    val byKey = orders(id = source.id.value, partitionBy = "[id]")
    failed(toSilver(byKey)).failure shouldBe FailureClass.Permanent
    reset(byKey)
    val said = versionAt(silver(byKey))
    val rebuilt = ingested(toSilver(byKey))

    // A commit that writes every row again with the partitioning of now, and then the rows of
    // the rebuild. And one before each, which has the table say other statistics (ADR-0035):
    // none of its key, which it is to be partitioned by and Delta lets no table say then, and
    // those of the column that it was partitioned by.
    DeltaLog.forTable(spark, silver(byKey).uri).update().metadata.partitionColumns shouldBe
      Seq("id")
    // (Before them, the commit of the first batch, and the one in which the reset said the
    // state that it set: ADR-0037 §9.)
    operations(byKey).drop(said.toInt + 1) shouldBe
      Seq("SET TBLPROPERTIES", "WRITE", "SET TBLPROPERTIES", "WRITE")
    operations(byKey).take(said.toInt) shouldBe Seq("WRITE")
    // The run says it, with what the table was partitioned by before.
    rebuilt.changed.repartitioned shouldBe
      Some(BatchWrite.Repartitioned(Seq(EngineColumns.SourceId), Seq("id")))
    rebuilt.changed.schema.isEmpty shouldBe true
    versionAt(silver(byKey)) shouldBe said + 4
    silverRows(byKey) shouldBe Seq(("1", "10", first, 2L), ("2", "20", first, 2L))
  }

  // A session whose overwrites are dynamic, which a profile or spark-defaults.conf may give every
  // run of a platform: an overwrite that does not say its mode then takes the place of the
  // partitions that its rows are of alone, and Delta refuses it the schema of its rows
  // (DeltaReplaceWhereContractSpec). The rebuild of a table of one source says its mode.

  test("the rebuild of a table of one source takes the place of every row, in any session") {
    val source = orders(partitionBy = "[amount]")
    val first = toBronze(source, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(source))
    val second = toBronze(source, "b.csv", "id,amount\n2,10\n", anHourAgo.plusSeconds(60))
    reset(source)

    dynamically(ingested(toSilver(source)))

    // No row of the batch before: the key 2 under the amount 20 is in a partition that the rows
    // of the rebuild have nothing in.
    silverRows(source) shouldBe Seq(("1", "10", first, 2L), ("2", "10", second, 2L))
  }

  test("a mask declared on the column that partitions the table is refused by the configuration") {
    // Until P12.4 it was taken, and the rebuild after it wrote the tokens in partitions of
    // their own: the addresses of before stayed in the names of the directories of the table,
    // and in its log, where no erasure reaches them (ADR-0035).
    val plain = orders(partitionBy = "[email]")
    toBronze(plain, "a.csv", "id,amount,email\n1,10,ana@example.com\n"): Unit
    ingested(toSilver(plain))

    val refused = intercept[TestFailedException] {
      orders(
        id = plain.id.value,
        columns = "email: { silver: { mask: hmac } }",
        partitionBy = "[email]"
      )
    }

    refused.getMessage should (include("targets.silver.partition_by[0] is email") and
      include("which is masked in Silver (columns.email.silver.mask)") and
      // How a lake that has such a table goes on, and how many vacuums take its directories
      // (`DeltaVacuumContractSpec`).
      include(
        "each one after it the directories that it finds with nothing in them: two, and one " +
          "more for each column more that the table was partitioned by"
      ))
  }

  test("a type and a partitioning that the configuration changes are given in any session") {
    val typed = orders(columns = "amount: { silver: { type: int } }")
    val first = toBronze(typed, "a.csv", "id,amount\n1,10\n2,20\n")
    ingested(toSilver(typed))
    val changed = orders(
      id = typed.id.value,
      columns = "amount: { silver: { type: string } }",
      partitionBy = "[id]"
    )
    failed(toSilver(changed)).failure shouldBe FailureClass.Permanent
    reset(changed)

    val rebuilt = dynamically(ingested(toSilver(changed)))

    // The commit that gives the table the partitioning of now, and the one of the rows, which
    // gives it their schema: neither refused.
    rebuilt.changed.repartitioned shouldBe
      Some(BatchWrite.Repartitioned(Seq(EngineColumns.SourceId), Seq("id")))
    rebuilt.changed.schema.retyped shouldBe
      Vector(SchemaChange.Widening("amount", IntegerType, StringType))
    DeltaLog.forTable(spark, silver(changed).uri).update().metadata.partitionColumns shouldBe
      Seq("id")
    silverOf(changed).schema("amount").dataType shouldBe StringType
    silverRows(changed) shouldBe Seq(("1", "10", first, 2L), ("2", "20", first, 2L))
  }

  test("the rebuild of a table of one source is refused where it has rows of another source") {
    val own = orders()
    val table = s"silver/${own.id.value.replace('.', '/')}"
    // Another source that wrote the table: one that the configuration had, and has no longer.
    val gone = orders(silverTable = Some(table))
    val theirs = toBronze(gone, "g.csv", "id,amount\n7,70\n")
    ingested(toSilver(gone, others = Seq(own.id)))

    toBronze(own, "a.csv", "id,amount\n1,10\n")
    val refused = failed(toSilver(own))

    refused.failure shouldBe FailureClass.Permanent
    refused.message should include(s"has a row of another source than ${own.id.value}")
    refused.message should include("name the table again in the configuration of the source")
    silverRows(gone) shouldBe Seq(("7", "70", theirs, 1L))
    silverOf(own).where(s"${EngineColumns.SourceId} = '${own.id.value}'").count() shouldBe 0L

    // Named again by the configuration, the table is shared: the rebuild overwrites the rows of
    // its source alone.
    ingested(toSilver(own, others = Seq(gone.id)))
    silverRows(gone) shouldBe Seq(("7", "70", theirs, 1L))
    silverRows(own).map(_._1) shouldBe Seq("1")
  }
}
