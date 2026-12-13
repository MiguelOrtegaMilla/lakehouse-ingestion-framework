package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.{ConnectorKind, Profile, Source}
import lakehouse.ingestion.core.control.{BatchOutput, Layer, OperatorRequest, Quarantine}
import lakehouse.ingestion.engine.compaction.Compactions
import lakehouse.ingestion.engine.operator.OperatorActions
import lakehouse.ingestion.engine.silver.{SilverCursor, SilverPlan}
import org.scalatest.Assertion
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The rebuild of a source in a table of Silver that other sources write too (ADR-0028 §7, §9):
 * an overwrite of the rows of the source, held at its commit to the changes that its run made of
 * Bronze (ADR-0032). By the service, on real tables through the coordinated LogStore, with a
 * real control plane.
 *
 * An overwrite of the rows of a source that writes none says no count of the rows that it
 * wrote, and adds no file (`DeltaCommitMetricsContractSpec`): a rebuild with no change is a
 * commit of its table all the same, which the cursor of its source moves by (§6). The first
 * batch of a source that shares its table of Bronze, before its rows reach it, is one; so is
 * the rebuild of a source whose every row Silver sets apart.
 *
 * And an overwrite of the rows of a source writes again the rows of another source that are in
 * a file with one of its own, and counts them as rows that it wrote: a table that is not
 * partitioned by the source is compacted whole, into such files. What the rebuild wrote is what
 * its commit says it wrote less what it says it copied.
 */
final class SilverSharedRebuildSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  /**
   * Two sources that write one table of Silver, partitioned by the source unless said, and one
   * table of Bronze too where said.
   */
  private def sharing(
      bronze: Boolean,
      rejected: String = "",
      partitionBy: String = "[_source_id]"
  ): (Source, Source) = {
    val name = newSourceId().value.replace('.', '_')
    val silverTable = Some(s"silver/shared/$name")
    val bronzeTable = Option.when(bronze)(s"bronze/shared/$name")
    def of(rejected: String): Source =
      orders(
        bronzeTable = bronzeTable,
        silverTable = silverTable,
        rejected = rejected,
        partitionBy = partitionBy
      )
    (of(rejected), of(""))
  }

  private lazy val actions =
    new OperatorActions(database, spark, lakeRoot, timing, retries, ConnectorKind.BuiltIn)

  /** A reset of the state of a source in Silver, done. */
  private def reset(of: Source): Assertion =
    actions.resetSilver(
      of,
      versionOf(of),
      OperatorRequest.of("ops.oncall", "the source is made again in Silver").value
    ) shouldBe a[OperatorActions.Outcome.Done]

  /** A compaction of the table of Silver of a source, which other sources write too. */
  private def compacted(of: Source, others: Seq[Source]): Assertion =
    new Compactions(database, spark, lakeRoot, timing, retries, Profile.Compaction.Default)
      .compact(of, versionOf(of), Layer.Silver, others = others.map(_.id)) shouldBe
      a[Compactions.Outcome.Done]

  private def filesOf(of: Source): Int =
    spark.read.format("delta").load(silver(of).uri).inputFiles.length

  private def ofTheTable(of: Source): Long =
    spark.read.format("delta").load(silver(of).uri).count()

  test("the first batch of a source whose rows are not in its table of Bronze yet makes Silver") {
    val (silent, other) = sharing(bronze = true)
    val head = toBronze(other, "a.csv", "id,amount\n1,70\n")

    val done = ingested(toSilver(silent, others = Seq(other.id)))

    // The table of Silver is made, with the columns that the rows of the source would have,
    // and no row; and the cursor is where Bronze was.
    versionAt(silver(silent)) shouldBe 0L
    ofTheTable(silent) shouldBe 0L
    delta.lastVersion(silver(silent), app(silent)) shouldBe Some(1L)
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(0L), Some(0L)))
    done.outputs shouldBe Vector(BatchOutput(silent.targets.silver.value.table, Some(0L)))
    cursorOf(silent).value shouldBe SilverCursor(head, None)

    // Its rows come to Bronze, and to Silver by a range; and those of the other by its rebuild.
    val second = toBronze(silent, "b.csv", "id,amount\n2,20\n", anHourAgo.plusSeconds(60))
    ingested(toSilver(silent, others = Seq(other.id)))
    planOf(silent, 2L) shouldBe a[SilverPlan.Range]
    silverRows(silent) shouldBe Seq(("2", "20", second, 2L))
    ingested(toSilver(other, others = Seq(silent.id)))
    silverRows(other) shouldBe Seq(("1", "70", head, 1L))
  }

  test("the first batch of such a source is a commit of the table of Silver that another made") {
    val (silent, other) = sharing(bronze = true)
    val head = toBronze(other, "a.csv", "id,amount\n1,70\n")
    ingested(toSilver(other, others = Seq(silent.id)))

    val done = ingested(toSilver(silent, others = Seq(other.id)))

    versionAt(silver(silent)) shouldBe 1L
    silverRows(silent) shouldBe empty
    silverRows(other) shouldBe Seq(("1", "70", head, 1L))
    (done.counts.rowsRead, done.counts.rowsWritten) shouldBe ((Some(0L), Some(0L)))
    done.outputs shouldBe Vector(BatchOutput(silent.targets.silver.value.table, Some(1L)))
    cursorOf(silent).value shouldBe SilverCursor(head, None)
  }

  test("a rebuild of a source whose every row Silver sets apart is a commit with no row of it") {
    val (apart, other) = sharing(bronze = false, rejected = "1")
    val theirs = toBronze(other, "a.csv", "id,amount\n1,70\n")
    ingested(toSilver(other, others = Seq(apart.id)))
    // Rows with nothing in their key, which Bronze takes, and Silver sets apart.
    val head = toBronze(apart, "b.csv", "id,amount\n,10\n,20\n")

    val done = ingested(toSilver(apart, others = Seq(other.id)))

    (done.counts.rowsRead, done.counts.rowsRejected, done.counts.rowsWritten) shouldBe
      ((Some(2L), Some(2L), Some(0L)))
    spark.read.format("delta").load(silverQuarantine(apart).uri).count() shouldBe 2L
    silverRows(apart) shouldBe empty
    silverRows(other) shouldBe Seq(("1", "70", theirs, 1L))
    done.outputs.map(_.table) shouldBe
      Vector(Quarantine.table(apart.id, Layer.Silver), apart.targets.silver.value.table)
    cursorOf(apart).value shouldBe SilverCursor(head, None)
  }

  test("the rebuild of a source in a table of several compacted whole writes its own rows alone") {
    val (one, two) = sharing(bronze = false, partitionBy = "[]")
    val first = toBronze(one, "a.csv", "id,amount\n1,10\n2,20\n")
    val theirs = toBronze(two, "b.csv", "id,amount\n7,70\n")
    ingested(toSilver(one, others = Seq(two.id)))
    ingested(toSilver(two, others = Seq(one.id)))
    // Not partitioned by the source: the compaction is of the whole table, into one file with
    // the rows of both.
    compacted(one, others = Seq(two))
    filesOf(one) shouldBe 1
    reset(one)

    val rebuilt = ingested(toSilver(one, others = Seq(two.id)))

    planOf(one, 2L) shouldBe a[SilverPlan.Rebuild]
    // Its two rows, and not the row of the other source that its overwrite wrote again.
    rebuilt.counts.rowsWritten shouldBe Some(2L)
    silverRows(one) shouldBe Seq(("1", "10", first, 2L), ("2", "20", first, 2L))
    silverRows(two) shouldBe Seq(("7", "70", theirs, 1L))
  }
}
