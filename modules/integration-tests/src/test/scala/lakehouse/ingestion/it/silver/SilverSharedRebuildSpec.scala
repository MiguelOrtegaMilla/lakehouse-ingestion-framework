package lakehouse.ingestion.it.silver

import lakehouse.ingestion.core.config.Source
import lakehouse.ingestion.core.control.{BatchOutput, Layer, Quarantine}
import lakehouse.ingestion.engine.silver.{SilverCursor, SilverPlan}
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
 */
final class SilverSharedRebuildSpec extends AnyFunSuite with Matchers with SilverRunsSuite {

  /**
   * Two sources that write one table of Silver, partitioned by the source, and one table of
   * Bronze too where said.
   */
  private def sharing(bronze: Boolean, rejected: String = ""): (Source, Source) = {
    val name = newSourceId().value.replace('.', '_')
    val silverTable = Some(s"silver/shared/$name")
    val bronzeTable = Option.when(bronze)(s"bronze/shared/$name")
    (
      orders(bronzeTable = bronzeTable, silverTable = silverTable, rejected = rejected),
      orders(bronzeTable = bronzeTable, silverTable = silverTable)
    )
  }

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
}
